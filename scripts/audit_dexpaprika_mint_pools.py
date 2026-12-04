#!/usr/bin/env python3
"""Count and save DexPaprika pools for mints found in a saved WSOL pool scan."""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WSOL = "So11111111111111111111111111111111111111112"
API = "https://api.dexpaprika.com/networks/solana/pools/search"


def get_json(url: str, headers: dict[str, str], timeout: float, request_slot) -> dict:
    request = urllib.request.Request(url, headers=headers)
    for attempt in range(6):
        try:
            request_slot()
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
    parser.add_argument("--input", type=Path, default=ROOT / "data/dexpaprika_wsol_pools_not_in_graph.json")
    parser.add_argument("--output", type=Path, default=ROOT / "data/dexpaprika_mint_pool_counts.json")
    parser.add_argument("--limit-mints", type=int, help="check only the first N sorted mints")
    parser.add_argument("--max-pages-per-mint", type=int, help="cap pages per mint; default fetches all pages")
    parser.add_argument("--workers", type=int, default=4, help="mints to scan concurrently (default: 4)")
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--request-interval", type=float, default=0.25)
    args = parser.parse_args()
    if args.limit_mints is not None and args.limit_mints < 1:
        parser.error("--limit-mints must be at least 1")
    if args.max_pages_per_mint is not None and args.max_pages_per_mint < 1:
        parser.error("--max-pages-per-mint must be at least 1")
    if args.request_interval < 0:
        parser.error("--request-interval cannot be negative")
    if args.workers < 1:
        parser.error("--workers must be at least 1")
    api_key = os.environ.get("DEXPAPRIKA_API_KEY")
    if not api_key:
        parser.error("Set DEXPAPRIKA_API_KEY in the environment")

    data = json.loads(args.input.read_text())
    mints = sorted({
        token["id"]
        for pool in data.get("pools", [])
        for token in pool.get("tokens", [])
        if token.get("id") and token["id"] != WSOL
    })
    if args.limit_mints is not None:
        mints = mints[:args.limit_mints]

    headers = {"Authorization": f"Bearer {api_key}", "User-Agent": "mint-pool-coverage-audit/1.0"}
    results: dict[str, dict] = {}

    # Pace request starts globally, including requests from concurrent mint scans.
    request_gate = threading.Lock()
    next_request_at = [0.0]

    def request_slot() -> None:
        with request_gate:
            now = time.monotonic()
            slot = max(now, next_request_at[0])
            next_request_at[0] = slot + args.request_interval
        delay = slot - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    def scan_mint(mint: str) -> tuple[str, dict]:
        cursor = None
        pools: dict[str, dict] = {}
        pages = 0
        while args.max_pages_per_mint is None or pages < args.max_pages_per_mint:
            params = {"token_address": mint, "limit": "100"}
            if cursor:
                params["cursor"] = cursor
            url = f"{API}?{urllib.parse.urlencode(params)}"
            page = get_json(url, headers, args.timeout, request_slot)
            pages += 1
            for pool in page.get("results", []):
                if pool.get("id"):
                    pools[pool["id"]] = pool
            cursor = page.get("next_cursor")
            if not page.get("has_next_page") or not cursor:
                break
        return mint, {
            "pool_count": len(pools),
            "pages": pages,
            "complete": not bool(cursor),
            "pools": list(pools.values()),
        }

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as executor:
        futures = {executor.submit(scan_mint, mint): mint for mint in mints}
        for index, future in enumerate(concurrent.futures.as_completed(futures), 1):
            mint, result = future.result()
            results[mint] = result
            print(f"{index}/{len(mints)}: {mint}\t{result['pool_count']} pools", flush=True)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({
        "source_file": str(args.input),
        "mint_count": len(mints),
        "results": results,
    }, indent=2) + "\n")
    print(f"Wrote pool details and counts for {len(mints)} mints to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
