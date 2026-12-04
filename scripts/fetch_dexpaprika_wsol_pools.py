#!/usr/bin/env python3
"""Fetch filtered DexPaprika WSOL pools absent from the local pool graph."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WSOL = "So11111111111111111111111111111111111111112"
API = "https://api.dexpaprika.com/networks/solana/pools/search"


def get_json(url: str, headers: dict[str, str], timeout: float) -> dict:
    request = urllib.request.Request(url, headers=headers)
    for attempt in range(6):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                payload = json.load(response)
            if not isinstance(payload, dict):
                raise RuntimeError("DexPaprika returned an unexpected response")
            return payload
        except urllib.error.HTTPError as exc:
            if exc.code != 429 or attempt == 5:
                raise
            time.sleep(min(60, 2 ** (attempt + 1)))
    raise RuntimeError("DexPaprika request retries exhausted")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--graph", type=Path, default=ROOT / "data/pool_graph.json")
    parser.add_argument("--output", type=Path, default=ROOT / "data/dexpaprika_wsol_pools_not_in_graph.json")
    parser.add_argument("--max-pages", type=int, default=5, help="maximum WSOL result pages (100 pools per page)")
    parser.add_argument("--liquidity-min", type=float, default=10_000)
    parser.add_argument("--volume-24h-min", type=float, default=1_000)
    parser.add_argument("--timeout", type=float, default=30)
    args = parser.parse_args()
    if args.max_pages < 1:
        parser.error("--max-pages must be at least 1")

    api_key = os.environ.get("DEXPAPRIKA_API_KEY")
    if not api_key:
        parser.error("Set DEXPAPRIKA_API_KEY in the environment")
    graph = json.loads(args.graph.read_text())
    graph_mints = set(graph.get("nodes", []))
    graph_pools = {edge["pool_address"] for edge in graph.get("edges", []) if edge.get("pool_address")}
    headers = {"Authorization": f"Bearer {api_key}", "User-Agent": "wsol-pool-discovery/1.0"}
    params = {
        "token_address": WSOL,
        "limit": "100",
        "liquidity_usd_min": str(args.liquidity_min),
        "volume_usd_24h_min": str(args.volume_24h_min),
    }
    pools_by_id: dict[str, dict] = {}
    pages_fetched = 0
    for _ in range(args.max_pages):
        url = f"{API}?{urllib.parse.urlencode(params)}"
        print(f"Fetching page {pages_fetched+1}")
        page = get_json(url, headers, args.timeout)
        pages_fetched += 1
        for pool in page.get("results", []):
            if pool.get("id"):
                pools_by_id[pool["id"]] = pool
        cursor = page.get("next_cursor")
        if not page.get("has_next_page") or not cursor:
            break
        params["cursor"] = cursor
        time.sleep(0.25)

    output_pools = []
    for pool_id, pool in pools_by_id.items():
        if pool_id in graph_pools:
            continue
        tokens = pool.get("tokens", [])
        if len(tokens) < 2:
            continue
        mints = [token.get("id") for token in tokens[:2]]
        if not all(mints):
            continue
        other_mint = next((mint for mint in mints if mint != WSOL), None)
        output_pools.append({
            **pool,
            "mint_pair": sorted(mints),
            "other_mint_already_in_graph": other_mint in graph_mints if other_mint else None,
        })

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({
        "source": "DexPaprika",
        "query": {
            "network": "solana", "token_address": WSOL,
            "liquidity_usd_min": args.liquidity_min,
            "volume_usd_24h_min": args.volume_24h_min,
            "max_pages": args.max_pages, "pages_fetched": pages_fetched,
        },
        "pool_count": len(output_pools),
        "pools": output_pools,
    }, indent=2) + "\n")
    print(f"Fetched {len(pools_by_id)} unique pools; wrote {len(output_pools)} absent from graph to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
