#!/usr/bin/env python3
"""Compare WSOL-free Raydium LaunchLab listings with the finder checkpoint."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CHECKPOINT = ROOT / "data/solana_dex_catalog.sqlite3.finder-checkpoint.jsonl"
WSOL = "So11111111111111111111111111111111111111112"
API = "https://launch-mint-v1.raydium.io/get/list"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pages", type=int, default=100, help="maximum pages to scan (default: 100)")
    parser.add_argument("--checkpoint", type=Path, default=DEFAULT_CHECKPOINT)
    parser.add_argument("--timeout", type=float, default=30)
    args = parser.parse_args()
    if args.pages < 1:
        parser.error("--pages must be positive")

    checkpoint_pools: set[str] = set()
    with args.checkpoint.open() as checkpoint:
        for line in checkpoint:
            row = json.loads(line)
            if row.get("type") == "provider" and row.get("provider") == "launchlab":
                checkpoint_pools.update((row.get("results") or {}).get("raydium-launchlab", []))

    remote_pools: set[str] = set()
    cursor: str | None = None
    pages_checked = 0
    for page in range(1, args.pages + 1):
        params = {
            "sort": "marketCap",
            "size": 100,
            "includeNsfw": "true",
            "platformId": "PlatformWhiteList",
        }
        if cursor:
            params["nextPageId"] = cursor
        url = f"{API}?{urlencode(params)}"
        print(f"Requesting LaunchLab page {page}/{args.pages}", file=sys.stderr, flush=True)
        request = Request(url, headers={"Accept": "application/json", "User-Agent": "pool-overlap-check/1.0"})
        try:
            with urlopen(request, timeout=args.timeout) as response:
                payload = json.load(response)
        except (HTTPError, URLError, TimeoutError) as exc:
            print(f"LaunchLab request failed on page {page}: {exc}", file=sys.stderr)
            return 1

        data = payload.get("data") or {}
        rows = data.get("rows")
        if not isinstance(rows, list):
            print(f"Unexpected LaunchLab response on page {page}: missing data.rows", file=sys.stderr)
            return 1
        pages_checked += 1
        for row in rows:
            if not isinstance(row, dict) or not row.get("poolId"):
                continue
            mint_a = row.get("mint")
            mint_b = (row.get("mintB") or {}).get("address")
            if mint_a and mint_b and mint_a != WSOL and mint_b != WSOL:
                remote_pools.add(row["poolId"])
        cursor = data.get("nextPageId")
        if not cursor or not rows:
            break

    overlap = len(remote_pools & checkpoint_pools)
    api_count = len(remote_pools)
    known_count = len(checkpoint_pools)
    print(json.dumps({
        "pages_checked": pages_checked,
        "api_pools_without_wsol": api_count,
        "discovered_pools": known_count,
        "overlap": overlap,
        "percent_of_api_results_in_discovery": overlap / api_count * 100 if api_count else 0,
        "percent_of_discovery_in_api_results": overlap / known_count * 100 if known_count else 0,
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
