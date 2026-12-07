#!/usr/bin/env python3
"""Simulate graph eligibility over decoded finder candidates, without changing the catalog."""
from __future__ import annotations

import argparse
import json
import multiprocessing
import sqlite3
import sys
import time
from collections import defaultdict, deque
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from quant_research.dex_market_data import (  # noqa: E402
    DexMarketSnapshot, WRAPPED_SOL_MINT, _catalog_cycle_pool_addresses,
    _catalog_cycle_pools_for_mints,
)


def graph_diagnostics(markets, base_mint):
    """Summarize connectivity and cycle participation without route enumeration."""
    adjacency = defaultdict(list)
    endpoints = {}
    for market in markets:
        left, right, pool = market.base_mint, market.quote_mint, market.pool_address
        if left and right and left != right:
            endpoints[pool] = (left, right)
            adjacency[left].append((right, pool))
            adjacency[right].append((left, pool))

    component_by_mint = {}
    component_sizes = []
    for start in adjacency:
        if start in component_by_mint:
            continue
        component_id = len(component_sizes)
        component_by_mint[start] = component_id
        queue = deque([start])
        size = 0
        while queue:
            mint = queue.popleft()
            size += 1
            for neighbor, _ in adjacency[mint]:
                if neighbor not in component_by_mint:
                    component_by_mint[neighbor] = component_id
                    queue.append(neighbor)
        component_sizes.append(size)

    distances = {}
    if base_mint in adjacency:
        distances[base_mint] = 0
        queue = deque([base_mint])
        while queue:
            mint = queue.popleft()
            for neighbor, _ in adjacency[mint]:
                if neighbor not in distances:
                    distances[neighbor] = distances[mint] + 1
                    queue.append(neighbor)

    cyclic_pools = _catalog_cycle_pool_addresses(markets)
    bridge_pools = set(endpoints) - cyclic_pools
    base_component = component_by_mint.get(base_mint)
    base_pools = {
        pool for pool, (left, right) in endpoints.items()
        if component_by_mint[left] == base_component
    } if base_component is not None else set()
    return {
        "base_mint": base_mint,
        "mint_count": len(adjacency),
        "pool_count": len(endpoints),
        "connected_component_count": len(component_sizes),
        "largest_component_mints": max(component_sizes, default=0),
        "base_component_mints": component_sizes[base_component] if base_component is not None else 0,
        "base_component_pools": len(base_pools),
        "disconnected_from_base_pools": len(endpoints) - len(base_pools),
        "bridge_pools": len(bridge_pools),
        "pools_in_any_edge_simple_cycle": len(cyclic_pools),
        "pools_in_any_edge_simple_cycle_outside_base_component": len(cyclic_pools - base_pools),
        "base_reachable_mints_by_distance": {
            str(distance): sum(1 for value in distances.values() if value == distance)
            for distance in sorted(set(distances.values()))
        },
        "base_reachable_mints": len(distances),
        "unreachable_mints": len(adjacency) - len(distances),
        "extra_pools_in_parallel_pairs": sum(max(0, count - 1) for count in _pair_counts(endpoints).values()),
    }


def _pair_counts(endpoints):
    counts = defaultdict(int)
    for left, right in endpoints.values():
        counts[tuple(sorted((left, right)))] += 1
    return counts

_WORKER_ADJACENCY = {}


def _init_cycle_worker(candidates):
    global _WORKER_ADJACENCY
    from collections import defaultdict
    adjacency = defaultdict(list)
    for market in candidates:
        left, right, pool = market.base_mint, market.quote_mint, market.pool_address
        if left and right and left != right:
            adjacency[left].append((right, pool))
            adjacency[right].append((left, pool))
    _WORKER_ADJACENCY = dict(adjacency)


def _find_root_cycles(task):
    root, max_hops, step_cap, allow_pool_reuse, min_hops = task
    eligible = set()
    adjacency = _WORKER_ADJACENCY
    for depth in range(min_hops, max_hops + 1):
        expansions = 0
        truncated = False

        def walk(node, path):
            nonlocal expansions, truncated
            for neighbor, edge in adjacency.get(node, ()):
                if truncated:
                    return
                if allow_pool_reuse and path and path[-1] == edge:
                    continue
                if not allow_pool_reuse and edge in path:
                    continue
                if expansions >= step_cap:
                    truncated = True
                    return
                expansions += 1
                size = len(path) + 1
                if size == depth and neighbor == root:
                    eligible.update((*path, edge))
                elif size < depth and neighbor != root:
                    walk(neighbor, (*path, edge))

        walk(root, ())
    return root, eligible


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, default=ROOT / "data/solana_dex_catalog.sqlite3")
    parser.add_argument("--output", type=Path, default=ROOT / "data/pool_graph.json")
    parser.add_argument("--base-mint", action="append", default=None,
                        help="graph root mint; repeat to include multiple roots (default: wSOL)")
    parser.add_argument("--any-root", action="store_true",
                        help="analyze cycles rooted at every mint, irrespective of starting mint")
    parser.add_argument("--graph-analysis", action="store_true",
                        help="report linear-time connectivity, bridge, cycle, and BFS diagnostics; skip route enumeration")
    parser.add_argument("--max-hops", type=int, default=4)
    parser.add_argument("--exclude-2-hop", action="store_true",
                        help="skip two-pool cycles; begin searching at three hops")
    parser.add_argument("--step-cap", type=int, default=115_000,
                        help="maximum path expansions per root mint and hop length (default: 115000)")
    parser.add_argument("--workers", type=int, default=1,
                        help="parallel root searches (default: 1; serial)")
    parser.add_argument("--allow-pool-reuse", action="store_true",
                        help="allow non-consecutive pool reuse; immediate reversal over one pool is excluded")
    args = parser.parse_args()
    if args.any_root and args.base_mint:
        parser.error("--any-root cannot be combined with --base-mint")
    started = time.perf_counter()
    def progress(msg):
        print(f"[{time.perf_counter()-started:6.1f}s] {msg}", file=sys.stderr, flush=True)

    # An empty target set tells the graph helper to search from every mint.
    roots = [] if args.any_root else (args.base_mint or [WRAPPED_SOL_MINT])
    if args.step_cap < 1:
        parser.error("--step-cap must be at least 1")
    if args.workers < 1:
        parser.error("--workers must be at least 1")
    progress(f"Reading pre-filter candidates from {args.catalog}")
    with sqlite3.connect(f"file:{args.catalog.resolve()}?mode=ro", uri=True) as db:
        rows = db.execute(
            "SELECT market_json FROM pools UNION ALL SELECT market_json FROM pending_pools"
        ).fetchall()
    by_pool = {}
    for (raw,) in rows:
        try:
            d = json.loads(raw)
            market = DexMarketSnapshot(**{
                k: d[k] for k in (
                    "market_id", "chain_id", "dex_id", "pool_address", "base_mint", "quote_mint",
                    "base_symbol", "quote_symbol", "price_usd", "price_native", "quote_price_usd",
                    "liquidity_usd", "volume_24h_usd", "buys_24h", "sells_24h", "pool_fee_bps",
                    "pair_created_at", "observed_at", "source", "source_url",
                    "onchain_last_update_at", "pool_fee_source",
                ) if k in d
            })
            by_pool[market.pool_address] = market
        except (ValueError, TypeError, KeyError):
            continue
    candidates = tuple(by_pool[key] for key in sorted(by_pool))
    progress(f"Loaded {len(candidates):,} decoded candidate pools; applying graph rules")
    diagnostics = graph_diagnostics(candidates, roots[0] if roots else WRAPPED_SOL_MINT) if args.graph_analysis else None
    if diagnostics is not None:
        print(json.dumps(diagnostics, indent=2))
        return 0
    root_order = sorted({mint for market in candidates for mint in (market.base_mint, market.quote_mint)}) if args.any_root else roots
    root_indices = {root: i for i, root in enumerate(root_order, start=1)}

    min_hops = 3 if args.exclude_2_hop else 2
    eligible = set()
    routes_by_hop = defaultdict(int)
    if args.workers == 1:
        def search_complete(root, depth, expansions, added, capped):
            state = "CAPPED" if capped else "complete"
            progress(f"root {root_indices.get(root, 0):,}/{len(root_order):,}={root} hops={depth} expansions={expansions:,} routes={routes_by_hop[depth]:,} newly_eligible={added:,} {state}")
        def cycle_found(_root, depth):
            routes_by_hop[depth] += 1
        eligible = _catalog_cycle_pools_for_mints(
            candidates, set(roots), args.max_hops, on_search_complete=search_complete,
            on_cycle_found=cycle_found,
            allow_repeated_mints=True, allow_pool_reuse=args.allow_pool_reuse,
            search_step_cap=args.step_cap, min_depth=min_hops,
        )
    else:
        tasks = ((root, args.max_hops, args.step_cap, args.allow_pool_reuse, min_hops)
                 for root in root_order)
        # On macOS, the default spawn method serializes the full candidate
        # graph into every worker. Fork shares the already-loaded snapshot via
        # copy-on-write and avoids that large startup cost.
        context = (multiprocessing.get_context("fork")
                  if "fork" in multiprocessing.get_all_start_methods()
                  else multiprocessing.get_context())
        with context.Pool(args.workers, initializer=_init_cycle_worker,
                          initargs=(candidates,)) as pool:
            for done, (root, root_eligible) in enumerate(pool.imap_unordered(_find_root_cycles, tasks), start=1):
                added = len(root_eligible - eligible)
                eligible.update(root_eligible)
                progress(f"roots complete {done:,}/{len(root_order):,}; last={root} newly_eligible={added:,}; total_eligible={len(eligible):,}")
    graph = {
        "nodes": sorted({mint for market in candidates for mint in (market.base_mint, market.quote_mint)}),
        "edges": [{
            "pool_address": m.pool_address, "source": m.base_mint, "target": m.quote_mint,
            "dex_id": m.dex_id, "eligible": m.pool_address in eligible,
        } for m in candidates],
        "graph_rules": {"base_mints": roots or None, "any_root": args.any_root,
                        "min_hops": 3 if args.exclude_2_hop else 2,
                        "max_hops": args.max_hops,
                        "allow_repeated_mints": True,
                        "allow_pool_reuse": args.allow_pool_reuse,
                        "exclude_immediate_same_pool_reversal": True,
                        "base_mint_allowed_as_intermediate": False,
                        "search_cap_per_mint_and_hop": args.step_cap,
        "workers": args.workers},
    }
    args.output.write_text(json.dumps(graph, separators=(",", ":")) + "\n")
    progress(f"Exported {len(graph['nodes']):,} mints and {len(graph['edges']):,} pool edges; {len(eligible):,} eligible")
    print(json.dumps({"candidate_pools": len(candidates), "eligible_pools": len(eligible),
                      "ineligible_pools": len(candidates)-len(eligible), "mint_count": len(graph["nodes"]),
                      "rooted_cycle_walks_by_hop": dict(sorted(routes_by_hop.items())) if args.workers == 1 else None,
                      "output": str(args.output), "runtime_seconds": time.perf_counter()-started}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
