#!/usr/bin/env python3
"""Simulate graph eligibility over decoded finder candidates, without changing the catalog."""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from quant_research.dex_market_data import (  # noqa: E402
    DexMarketSnapshot, WRAPPED_SOL_MINT, _catalog_cycle_pools_for_mints,
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, default=ROOT / "data/solana_dex_catalog.sqlite3")
    parser.add_argument("--output", type=Path, default=ROOT / "data/pool_graph.json")
    parser.add_argument("--base-mint", action="append", default=None,
                        help="graph root mint; repeat to include multiple roots (default: wSOL)")
    parser.add_argument("--max-hops", type=int, default=4)
    parser.add_argument("--step-cap", type=int, default=103_000,
                        help="maximum path expansions per root mint and hop length (default: 103000)")
    parser.add_argument("--allow-pool-reuse", action="store_true",
                        help="allow non-consecutive pool reuse; immediate reversal over one pool is excluded")
    args = parser.parse_args()
    started = time.perf_counter()
    def progress(msg):
        print(f"[{time.perf_counter()-started:6.1f}s] {msg}", file=sys.stderr, flush=True)

    roots = args.base_mint or [WRAPPED_SOL_MINT]
    if args.step_cap < 1:
        parser.error("--step-cap must be at least 1")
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

    def search_complete(root, depth, expansions, added, capped):
        state = "CAPPED" if capped else "complete"
        progress(f"root={root} hops={depth} expansions={expansions:,} newly_eligible={added:,} {state}")

    eligible = _catalog_cycle_pools_for_mints(
        candidates, set(roots), args.max_hops, on_search_complete=search_complete,
        allow_repeated_mints=True,
        allow_pool_reuse=args.allow_pool_reuse,
        search_step_cap=args.step_cap,
    )
    graph = {
        "nodes": sorted({mint for market in candidates for mint in (market.base_mint, market.quote_mint)}),
        "edges": [{
            "pool_address": m.pool_address, "source": m.base_mint, "target": m.quote_mint,
            "dex_id": m.dex_id, "eligible": m.pool_address in eligible,
        } for m in candidates],
        "graph_rules": {"base_mints": roots, "max_hops": args.max_hops,
                        "allow_repeated_mints": True,
                        "allow_pool_reuse": args.allow_pool_reuse,
                        "exclude_immediate_same_pool_reversal": True,
                        "base_mint_allowed_as_intermediate": False,
                        "search_cap_per_mint_and_hop": args.step_cap},
    }
    args.output.write_text(json.dumps(graph, separators=(",", ":")) + "\n")
    progress(f"Exported {len(graph['nodes']):,} mints and {len(graph['edges']):,} pool edges; {len(eligible):,} eligible")
    print(json.dumps({"candidate_pools": len(candidates), "eligible_pools": len(eligible),
                      "ineligible_pools": len(candidates)-len(eligible), "mint_count": len(graph["nodes"]),
                      "output": str(args.output), "runtime_seconds": time.perf_counter()-started}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
