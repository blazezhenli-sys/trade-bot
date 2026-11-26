#!/usr/bin/env python3
"""Resolve catalog mint addresses to token metadata using GeckoTerminal's public API.

Usage: python scripts/export_solana_token_map.py [catalog.sqlite3] [output.json]
The catalog defaults to SOLANA_DEX_CATALOG_PATH or data/solana_dex_catalog.sqlite3.
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def cycle_pool_addresses(markets: list[dict[str, object]]) -> set[str]:
    """Find pool edges that are part of any cycle in the mint multigraph."""
    adjacency: dict[str, list[tuple[str, str]]] = {}
    for market in markets:
        left, right, pool = (market.get("base_mint"), market.get("quote_mint"),
                             market.get("pool_address"))
        if not left or not right or not pool or left == right:
            continue
        adjacency.setdefault(str(left), []).append((str(right), str(pool)))
        adjacency.setdefault(str(right), []).append((str(left), str(pool)))

    discovery: dict[str, int] = {}
    low: dict[str, int] = {}
    bridges: set[str] = set()
    parent: dict[str, tuple[str, str]] = {}
    clock = 0
    for root in adjacency:
        if root in discovery:
            continue
        clock += 1
        discovery[root] = low[root] = clock
        stack = [(root, None, iter(adjacency[root]))]
        while stack:
            node, parent_edge, neighbors = stack[-1]
            try:
                neighbor, edge = next(neighbors)
            except StopIteration:
                stack.pop()
                if parent_edge is not None:
                    parent_node, _ = parent[node]
                    low[parent_node] = min(low[parent_node], low[node])
                    if low[node] > discovery[parent_node]:
                        bridges.add(parent_edge)
                continue
            if edge == parent_edge:
                continue
            if neighbor not in discovery:
                clock += 1
                discovery[neighbor] = low[neighbor] = clock
                parent[neighbor] = (node, edge)
                stack.append((neighbor, edge, iter(adjacency[neighbor])))
            else:
                low[node] = min(low[node], discovery[neighbor])
    all_pools = {str(market["pool_address"]) for market in markets
                 if market.get("pool_address") and market.get("base_mint")
                 and market.get("quote_mint") and market["base_mint"] != market["quote_mint"]}
    return all_pools - bridges


def main() -> int:
    repo_root = Path(__file__).resolve().parents[1]
    catalog = Path(sys.argv[1] if len(sys.argv) > 1 else os.getenv(
        "SOLANA_DEX_CATALOG_PATH", str(repo_root / "data/solana_dex_catalog.sqlite3")
    ))
    output = Path(sys.argv[2] if len(sys.argv) > 2 else repo_root / "data/solana_token_map.json")
    if not catalog.is_file():
        raise SystemExit(f"Catalog not found: {catalog}")

    markets = []
    with sqlite3.connect(f"file:{catalog.resolve()}?mode=ro", uri=True) as connection:
        for (raw,) in connection.execute("SELECT market_json FROM pools"):
            try:
                market = json.loads(raw)
            except (TypeError, json.JSONDecodeError):
                continue
            markets.append(market)
    cycle_pools = cycle_pool_addresses(markets)
    mints = {
        str(mint)
        for market in markets
        if market.get("pool_address") in cycle_pools
        for mint in (market.get("base_mint"), market.get("quote_mint"))
        if mint
    }
    with sqlite3.connect(catalog) as connection:
        connection.execute("""CREATE TABLE IF NOT EXISTS token_metadata (
            mint TEXT PRIMARY KEY,
            symbol TEXT,
            name TEXT,
            source TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )""")
        cached = {
            row[0]: {"mint": row[0], "symbol": row[1], "name": row[2], "source": row[3]}
            for row in connection.execute(
                "SELECT mint, symbol, name, source FROM token_metadata"
            )
        }

    resolved: dict[str, dict[str, object]] = dict(cached)
    mint_list = sorted(mints - cached.keys())
    # GeckoTerminal's public API has no signup requirement and a low rate limit.
    batch_size = 20
    batch_count = (len(mint_list) + batch_size - 1) // batch_size
    print(f"Found {len(mints)} cycle-eligible mints; {len(cached.keys() & mints)} already known, looking up {len(mint_list)} in {batch_count} batches.", flush=True)
    for batch_number, start in enumerate(range(0, len(mint_list), batch_size), start=1):
        batch = mint_list[start:start + batch_size]
        print(f"Batch {batch_number}/{batch_count}: looking up mints {start + 1}–{start + len(batch)}...", flush=True)
        url = "https://api.geckoterminal.com/api/v2/networks/solana/tokens/multi/" + ",".join(batch)
        request = Request(url, headers={"accept": "application/json;version=20230302"})
        payload = None
        for attempt in range(1, 7):
            try:
                with urlopen(request, timeout=30) as response:
                    payload = json.loads(response.read())
                break
            except HTTPError as error:
                if error.code == 429 and attempt < 6:
                    retry_after = error.headers.get("Retry-After")
                    try:
                        delay = max(12, int(retry_after)) if retry_after else 15 * attempt
                    except ValueError:
                        delay = 15 * attempt
                    print(f"Rate limited; retrying batch {batch_number}/{batch_count} in {delay}s (attempt {attempt}/6).", flush=True)
                    time.sleep(delay)
                    continue
                print(f"Warning: GeckoTerminal lookup failed for batch starting at {start}: {error}", file=sys.stderr)
                break
            except (URLError, TimeoutError, json.JSONDecodeError) as error:
                print(f"Warning: GeckoTerminal lookup failed for batch starting at {start}: {error}", file=sys.stderr)
                break
        if payload is None:
            continue
        for token in payload.get("data", []):
            attributes = token.get("attributes", {})
            mint = attributes.get("address")
            if mint in batch:
                resolved[mint] = {"mint": mint, "symbol": attributes.get("symbol"),
                                  "name": attributes.get("name"), "source": "GeckoTerminal"}
        with sqlite3.connect(catalog) as connection:
            now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            connection.executemany(
                """INSERT INTO token_metadata (mint, symbol, name, source, updated_at)
                   VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(mint) DO UPDATE SET symbol=excluded.symbol,
                       name=excluded.name, source=excluded.source, updated_at=excluded.updated_at""",
                [(mint, str(token["symbol"] or ""), str(token["name"] or ""),
                  str(token["source"]), now)
                 for mint, token in resolved.items() if mint in batch and token.get("symbol")],
            )
        resolved_count = sum(bool(resolved.get(mint, {}).get("symbol")) for mint in mints)
        print(f"Batch {batch_number}/{batch_count} complete: {resolved_count}/{len(mints)} mints resolved.", flush=True)
        if start + batch_size < len(mint_list):
            time.sleep(12)  # Stay below the public endpoint's approximate 10 calls/min limit.

    result = {mint: resolved.get(mint, {"mint": mint, "symbol": None, "name": None,
                                        "source": None}) for mint in sorted(mints)}
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    found = sum(bool(token["symbol"]) for token in result.values())
    print(f"Resolved {found}/{len(result)} catalog mints; wrote {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
