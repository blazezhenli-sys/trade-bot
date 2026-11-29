#!/usr/bin/env python3
"""Offline greedy optimizer for Solana pool subscriptions by route coverage.

Reads the existing pool catalog and writes selected pool addresses as JSON.
No RPC calls are made. Account costs can be supplied as a JSON mapping from
pool address to its known account-address list (otherwise cost defaults to 1).
"""
from __future__ import annotations

import argparse
import heapq
import json
import math
import resource
import sqlite3
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from quant_research.dex_market_data import (  # noqa: E402
    DexMarketSnapshot, _catalog_route_candidates, LISTENER_MAX_ROUTE_HOPS,
)


def optimize(routes, dex_by_pool, monitored=(), budget=0, costs=None, exponent=2.0):
    """Greedy coverage optimizer; route weights are an extension point."""
    if exponent <= 0:
        raise ValueError("exponent must be positive")
    routes = tuple(sorted(set(tuple(sorted(route)) for route in routes)))
    monitored = set(monitored)
    costs = costs or {}
    reverse = defaultdict(list)
    missing = []
    weights = []
    for i, route in enumerate(routes):
        m = set(route) - monitored
        missing.append(len(m))
        weights.append(1.0)
        for pool in route:
            reverse[pool].append(i)
    scores = defaultdict(float)
    for pool, ids in reverse.items():
        for i in ids:
            if missing[i]:
                scores[pool] += weights[i] / missing[i] ** exponent
    heap = [(-score, pool) for pool, score in scores.items() if pool not in monitored]
    heapq.heapify(heap)
    selected = set(monitored)
    spent = 0
    unlocks = Counter()
    while heap:
        neg, pool = heapq.heappop(heap)
        score = -neg
        if pool in selected or abs(scores[pool] - score) > 1e-12:
            continue
        cost = max(1, int(costs.get(pool, 1)))
        if spent + cost > budget:
            continue
        selected.add(pool); spent += cost
        affected = reverse[pool]
        for i in affected:
            before = missing[i]
            if not before: continue
            missing[i] -= 1
            if missing[i] == 0: unlocks[len(routes[i])] += 1
            # The chosen pool's score is irrelevant now; remaining dependencies gain
            # the difference between their old and new route contribution.
            if missing[i]:
                delta = weights[i] * (1 / missing[i] ** exponent - 1 / before ** exponent)
                for other in routes[i]:
                    if other not in selected:
                        scores[other] += delta
                        heapq.heappush(heap, (-scores[other], other))
    covered = [not n for n in missing]
    return selected - monitored, sum(covered), Counter(len(r) for r, ok in zip(routes, covered) if ok), unlocks, spent


def route_starts_at(pool_set, mint, market_by_pool):
    """Whether this pool set forms a rooted cycle with no repeated root mint."""
    pools = frozenset(pool_set)
    if not pools:
        return False
    adjacency = defaultdict(list)
    for pool in pools:
        market = market_by_pool[pool]
        adjacency[market.base_mint].append((market.quote_mint, pool))
        adjacency[market.quote_mint].append((market.base_mint, pool))

    def walk(current, remaining):
        if not remaining:
            return current == mint
        for next_mint, pool in adjacency[current]:
            if pool not in remaining:
                continue
            pools_after = remaining - {pool}
            # The base mint may only be the first and final mint in the route.
            if next_mint == mint and pools_after:
                continue
            if walk(next_mint, pools_after):
                return True
        return False

    return walk(mint, pools) if mint in adjacency else False


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--catalog", type=Path, default=ROOT / "data/solana_dex_catalog.sqlite3")
    p.add_argument("--output", type=Path, default=ROOT / "data/optimized_pool_subscriptions.json")
    p.add_argument("--budget", type=int, required=True, help="additional account subscriptions")
    p.add_argument("--monitored", type=Path, help="JSON list of currently monitored pool addresses")
    p.add_argument("--account-costs", type=Path, help="JSON mapping pool address to account addresses or integer cost")
    p.add_argument("--exponent", type=float, default=2.0)
    p.add_argument("--base-mint", action="append", default=[],
                   help="restrict optimized routes to cycles rooted at mint")
    p.add_argument("--max-hops", type=int, default=LISTENER_MAX_ROUTE_HOPS,
                   help="phase 2: maximum route length")
    args = p.parse_args()
    started = time.perf_counter()
    def progress(message):
        print(f"[{time.perf_counter() - started:8.1f}s] {message}", file=sys.stderr, flush=True)

    progress(f"Reading pool candidates from {args.catalog}")
    markets = []
    with sqlite3.connect(f"file:{args.catalog.resolve()}?mode=ro", uri=True) as db:
        # The optimizer consumes only pools retained by finder graph filtering.
        rows = db.execute("SELECT market_json FROM pools").fetchall()
    progress(f"Read {len(rows):,} filtered pool records; decoding")
    for (raw,) in rows:
        try:
            d = json.loads(raw)
            markets.append(DexMarketSnapshot(**{k: d[k] for k in ("market_id", "chain_id", "dex_id", "pool_address", "base_mint", "quote_mint", "base_symbol", "quote_symbol", "price_usd", "price_native", "quote_price_usd", "liquidity_usd", "volume_24h_usd", "buys_24h", "sells_24h", "pool_fee_bps", "pair_created_at", "observed_at", "source", "source_url", "onchain_last_update_at", "pool_fee_source") if k in d}))
        except (ValueError, TypeError, KeyError):
            continue
    progress(f"Decoded {len(markets):,} pool records")
    # Finder-filtered pools are the optimizer's complete input set.
    by_pool = {m.pool_address: m for m in markets}
    filtered_pools = tuple(by_pool[p] for p in sorted(by_pool))
    progress(f"Generating routes from {len(filtered_pools):,} finder-filtered pools (maximum {args.max_hops} hops)")
    routes = _catalog_route_candidates(
        filtered_pools,
        max_hops=args.max_hops,
        allow_repeated_mints=True,
    )
    if args.base_mint:
        market_by_pool = {m.pool_address: m for m in filtered_pools}
        routes = tuple(route for route in routes if any(
            route_starts_at(route, mint, market_by_pool) for mint in args.base_mint
        ))
    progress(f"Generated {len(routes):,} routes; optimizing with budget {args.budget:,}")
    monitored = json.loads(args.monitored.read_text()) if args.monitored else []
    raw_costs = json.loads(args.account_costs.read_text()) if args.account_costs else {}
    costs = {k: (len(v) if isinstance(v, list) else int(v)) for k, v in raw_costs.items()}
    dex = {m.pool_address: m.dex_id for m in filtered_pools}
    _, initial, _, _, _ = optimize(routes, dex, monitored, 0, costs, args.exponent)
    chosen, final, hops, _, spent = optimize(routes, dex, monitored, args.budget, costs, args.exponent)
    args.output.write_text(json.dumps(sorted(chosen), indent=2) + "\n")
    progress(f"Finished; wrote {len(chosen):,} selected pools to {args.output}")
    print(json.dumps({"eligible_pools": len(filtered_pools), "valid_routes": len(routes), "initial_monitored_pools": len(monitored), "initial_covered_routes": initial, "selected_pool_count": len(chosen), "final_covered_routes": final, "additional_routes_unlocked": final-initial, "coverage_percent": 100*final/len(routes) if routes else 0, "coverage_by_hops": dict(sorted(hops.items())), "selection_by_dex": dict(Counter(dex[x] for x in chosen)), "subscriptions_spent": spent, "runtime_seconds": time.perf_counter()-started, "max_rss_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024, "output": str(args.output)}, indent=2))

if __name__ == "__main__":
    main()
