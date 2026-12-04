#!/usr/bin/env python3
"""Compare DexPaprika pool coverage for mints in the active Solana route graph."""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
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
    parser.add_argument("--graph", type=Path, default=ROOT / "data/pool_graph.json")
    parser.add_argument("--catalog", type=Path, default=ROOT / "data/solana_dex_catalog.sqlite3")
    parser.add_argument("--checkpoint", type=Path, help="finder JSONL checkpoint (defaults beside --catalog)")
    parser.add_argument("--discovery-input", type=Path,
                        default=ROOT / "data/dexpaprika_mint_pool_counts.json",
                        help="saved DexPaprika candidates, including pools not yet decoded")
    parser.add_argument("--output", type=Path, default=ROOT / "data/dexpaprika_active_route_mint_coverage.json")
    parser.add_argument("--progress-file", type=Path,
                        help="JSONL checkpoint (default: <output>.progress.jsonl)")
    parser.add_argument("--fresh", action="store_true", help="discard an existing progress file and start over")
    parser.add_argument("--limit-mints", type=int, help="check only the first N sorted active-route mints")
    parser.add_argument("--max-pages-per-mint", type=int, help="cap pagination per mint; default fetches all pages")
    parser.add_argument("--workers", type=int, default=4, help="mints to scan concurrently (default: 4)")
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--request-interval", type=float, default=0.25,
                        help="minimum seconds between request starts across all workers")
    args = parser.parse_args()
    if args.limit_mints is not None and args.limit_mints < 1:
        parser.error("--limit-mints must be at least 1")
    if args.max_pages_per_mint is not None and args.max_pages_per_mint < 1:
        parser.error("--max-pages-per-mint must be at least 1")
    if args.workers < 1:
        parser.error("--workers must be at least 1")
    if args.request_interval < 0:
        parser.error("--request-interval cannot be negative")
    api_key = os.environ.get("DEXPAPRIKA_API_KEY")
    if not api_key:
        parser.error("Set DEXPAPRIKA_API_KEY in the environment")

    graph = json.loads(args.graph.read_text())
    edges = graph.get("edges", [])
    active_edges = [edge for edge in edges if edge.get("eligible") is True]
    active_mints = sorted({
        mint for edge in active_edges
        for mint in (edge.get("source"), edge.get("target"))
        if mint and mint != WSOL
    })
    if args.limit_mints is not None:
        active_mints = active_mints[:args.limit_mints]

    progress_file = args.progress_file or Path(str(args.output) + ".progress.jsonl")
    progress_file.parent.mkdir(parents=True, exist_ok=True)
    progress_meta = {"type": "meta", "graph": str(args.graph.resolve()), "active_mints": active_mints}
    completed_results = {}
    if args.fresh:
        progress_file.unlink(missing_ok=True)
    if progress_file.exists():
        with progress_file.open() as stream:
            first_line = stream.readline()
            if first_line and json.loads(first_line) != progress_meta:
                parser.error(f"Progress file {progress_file} has a different graph or mint list; use --fresh")
            for line in stream:
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if row.get("type") == "result" and row.get("mint") in active_mints:
                    completed_results[row["mint"]] = row["result"]
    else:
        progress_file.write_text(json.dumps(progress_meta) + "\n")

    # Include graph edges plus decoded catalog/pending pools, discovery candidates
    # from the saved DexPaprika audit, and addresses recorded by the finder before
    # pool decoding (provider indexes and completed pool-account batches).
    discovered_pool_ids: set[str] = set()
    local_pool_ids_by_mint: dict[str, set[str]] = defaultdict(set)
    active_pool_ids_by_mint: dict[str, set[str]] = defaultdict(set)
    for edge in edges:
        pool_id = edge.get("pool_address")
        if not pool_id:
            continue
        discovered_pool_ids.add(pool_id)
        for mint in (edge.get("source"), edge.get("target")):
            if mint:
                local_pool_ids_by_mint[mint].add(pool_id)
                if edge.get("eligible") is True:
                    active_pool_ids_by_mint[mint].add(pool_id)

    def add_market_record(record: dict) -> None:
        pool_id = record.get("pool_address") or record.get("id")
        if not pool_id:
            return
        discovered_pool_ids.add(pool_id)
        mints = [record.get("base_mint"), record.get("quote_mint")]
        if not all(mints):
            mints = [token.get("id") for token in record.get("tokens", [])[:2]]
        for mint in mints:
            if mint:
                local_pool_ids_by_mint[mint].add(pool_id)

    if args.catalog.exists():
        with sqlite3.connect(f"file:{args.catalog.resolve()}?mode=ro", uri=True) as db:
            for (raw,) in db.execute(
                "SELECT market_json FROM pools UNION ALL SELECT market_json FROM pending_pools"
            ):
                try:
                    add_market_record(json.loads(raw))
                except (json.JSONDecodeError, TypeError):
                    continue

    if args.discovery_input.exists():
        discovery_data = json.loads(args.discovery_input.read_text())
        for pool in discovery_data.get("pools", []):
            if isinstance(pool, dict):
                add_market_record(pool)
        for mint_result in discovery_data.get("results", {}).values():
            for pool in mint_result.get("pools", []):
                if isinstance(pool, dict):
                    add_market_record(pool)

    checkpoint = args.checkpoint or Path(str(args.catalog) + ".finder-checkpoint.jsonl")
    if checkpoint.exists():
        def collect_addresses(value) -> None:
            if isinstance(value, str):
                discovered_pool_ids.add(value)
            elif isinstance(value, list):
                for item in value:
                    collect_addresses(item)
            elif isinstance(value, dict):
                for item in value.values():
                    collect_addresses(item)

        with checkpoint.open() as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                collect_addresses(row.get("provider_results", {}))
                if row.get("type") == "provider":
                    collect_addresses(row.get("results", {}))
                if row.get("cache_kind", "pool") == "pool":
                    discovered_pool_ids.update(
                        address for address in row.get("completed", []) if isinstance(address, str)
                    )

    headers = {
        "Authorization": f"Bearer {api_key}",
        "User-Agent": "active-route-mint-pool-coverage/1.0",
    }
    gate = threading.Lock()
    next_request_at = [0.0]

    def request_slot() -> None:
        with gate:
            now = time.monotonic()
            slot = max(now, next_request_at[0])
            next_request_at[0] = slot + args.request_interval
        delay = slot - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    def scan_mint(mint: str) -> tuple[str, dict[str, dict], int, bool]:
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
        return mint, pools, pages, not bool(cursor)

    results = dict(completed_results)
    remaining_mints = [mint for mint in active_mints if mint not in results]
    if completed_results:
        print(f"Resuming: {len(completed_results)}/{len(active_mints)} mints already complete")
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as executor:
        futures = {executor.submit(scan_mint, mint): mint for mint in remaining_mints}
        for future in concurrent.futures.as_completed(futures):
            mint, dex_pools, pages, complete = future.result()
            dex_pool_ids = set(dex_pools)
            local_pool_ids = local_pool_ids_by_mint[mint]
            graph_pool_ids = {
                edge.get("pool_address") for edge in edges
                if mint in (edge.get("source"), edge.get("target")) and edge.get("pool_address")
            }
            overlap = dex_pool_ids & discovered_pool_ids
            results[mint] = {
                "dexpaprika_pool_count": len(dex_pool_ids),
                "pages": pages,
                "complete": complete,
                "graph_pool_count": len(graph_pool_ids),
                "discovered_pool_count": len(local_pool_ids),
                "active_route_pool_count": len(active_pool_ids_by_mint[mint]),
                "dexpaprika_pools_already_discovered": len(overlap),
                "dexpaprika_pools_not_yet_discovered": len(dex_pool_ids - discovered_pool_ids),
                "pools": list(dex_pools.values()),
            }
            with progress_file.open("a") as stream:
                stream.write(json.dumps({"type": "result", "mint": mint, "result": results[mint]}) + "\n")
                stream.flush()
                os.fsync(stream.fileno())
            print(
                f"{len(results)}/{len(active_mints)}: {mint}\tDexPaprika={len(dex_pool_ids)}"
                f"\tgraph={len(graph_pool_ids)}\tdiscovered={len(local_pool_ids)}"
                f"\toverlap={len(overlap)}",
                flush=True,
            )

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({
        "source_graph": str(args.graph),
        "active_mint_count": len(active_mints),
        "active_edge_count": len(active_edges),
        "results": {mint: results[mint] for mint in sorted(results)},
    }, indent=2) + "\n")
    print(f"Wrote coverage for {len(active_mints)} active-route mints to {args.output}")
    print(f"Progress checkpoint retained at {progress_file}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
