#!/usr/bin/env python3
"""Check degree-one graph mints for additional indexed DEX pools."""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import sys
import threading
import time
from collections import Counter
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_GRAPH = ROOT / "data/pool_graph_repeated_mints.json"


def fetch_pairs(mints: list[str], timeout: float, request_slot) -> list[dict]:
    url = "https://api.dexscreener.com/tokens/v1/solana/" + ",".join(mints)
    request = Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
    for attempt in range(6):
        try:
            request_slot()
            with urlopen(request, timeout=timeout) as response:
                payload = json.load(response)
            return payload if isinstance(payload, list) else []
        except HTTPError as exc:
            if exc.code == 429 and attempt < 5:
                time.sleep(min(60, 2 ** (attempt + 1)))
                continue
            raise
        except URLError:
            if attempt == 5:
                raise
            time.sleep(min(30, 2 ** attempt))
    return []


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--graph", type=Path, default=DEFAULT_GRAPH)
    parser.add_argument("--limit", type=int, help="check only the first N mints (default: all)")
    parser.add_argument("--batch-size", type=int, default=30, help="maximum 30 token mints per request")
    parser.add_argument("--workers", type=int, default=8, help="concurrent requests (default: 8)")
    parser.add_argument("--request-interval", type=float, default=0.21,
                        help="minimum seconds between request starts (default: 0.21; about 285/minute)")
    parser.add_argument("--timeout", type=float, default=30)
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 30:
        parser.error("--batch-size must be between 1 and 30")
    if args.workers < 1:
        parser.error("--workers must be positive")
    if args.request_interval < 0.2:
        parser.error("--request-interval must be at least 0.2 seconds to stay within 300 requests/minute")

    with args.graph.open() as f:
        graph = json.load(f)
    edges = graph.get("edges", [])
    degree = Counter(mint for edge in edges for mint in (edge.get("source"), edge.get("target")) if mint)
    roots = set((graph.get("graph_rules") or {}).get("base_mints", ()))
    mints = sorted(mint for mint, count in degree.items() if count == 1 and mint not in roots)
    if args.limit is not None:
        if args.limit < 1:
            parser.error("--limit must be positive")
        mints = mints[:args.limit]
    known_pools = {edge.get("pool_address") for edge in edges}

    batches = [mints[i : i + args.batch_size] for i in range(0, len(mints), args.batch_size)]
    gate = threading.Lock()
    next_request_at = [0.0]
    def request_slot():
        with gate:
            now = time.monotonic()
            slot = max(now, next_request_at[0])
            next_request_at[0] = slot + args.request_interval
        delay = slot - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    queried = 0
    nonzero_mints = 0
    new_pool_addresses: set[str] = set()
    result_lock = threading.Lock()

    def process_batch(batch):
        pairs = fetch_pairs(batch, args.timeout, request_slot)
        by_mint: dict[str, dict[str, dict]] = {mint: {} for mint in batch}
        for pair in pairs:
            pool = pair.get("pairAddress")
            if not pool:
                continue
            token_addresses = {
                (pair.get("baseToken") or {}).get("address"),
                (pair.get("quoteToken") or {}).get("address"),
            }
            for mint in token_addresses.intersection(by_mint):
                by_mint[mint][pool] = pair
        return batch, by_mint

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as executor:
        futures = [executor.submit(process_batch, batch) for batch in batches]
        for future in concurrent.futures.as_completed(futures):
            batch, by_mint = future.result()
            found_rows = []
            added = set()
            for mint in batch:
                found = by_mint[mint]
                if not found:
                    continue
                new_pools = set(found) - known_pools
                added.update(new_pools)
                found_rows.append({
                    "mint": mint,
                    "dexscreener_pool_count": len(found),
                    "pools_not_in_graph": len(new_pools),
                })
            for row in found_rows:
                print(json.dumps(row), flush=True)
            with result_lock:
                queried += len(batch)
                nonzero_mints += len(found_rows)
                new_pool_addresses.update(added)
                if queried == len(mints) or queried // (args.batch_size * 100) > (queried - len(batch)) // (args.batch_size * 100):
                    print(f"queried {queried:,}/{len(mints):,} mints", file=sys.stderr, flush=True)
    print(json.dumps({
        "queried_mints": queried,
        "mints_with_pools": nonzero_mints,
        "unique_new_pool_addresses_not_in_graph": len(new_pool_addresses),
    }))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
