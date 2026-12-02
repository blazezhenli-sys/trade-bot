#!/usr/bin/env python3
"""Resolve catalog mint addresses to token metadata.

Usage: python scripts/export_solana_token_map.py [catalog.sqlite3] [output.json]
The catalog follows SOLANA_CLUSTER and its cluster-scoped catalog setting by default.
Mainnet uses Carbium/Jupiter; Devnet reads metadata from the selected Solana RPC.
"""

from __future__ import annotations

import json
import os
import sqlite3
import struct
import sys
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from quant_research.solana_config import solana_catalog_path, solana_cluster, solana_http_rpc_url
from quant_research.solana_dex import SolanaRpcClient, SolanaRpcError


METAPLEX_TOKEN_METADATA_PROGRAM = "metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s"


def _read_borsh_string(data: bytes, offset: int) -> tuple[str, int]:
    if offset + 4 > len(data):
        raise ValueError("truncated string length")
    size = struct.unpack_from("<I", data, offset)[0]
    offset += 4
    if size > len(data) - offset:
        raise ValueError("truncated string")
    return data[offset:offset + size].decode("utf-8").strip("\x00 \t\r\n"), offset + size


def _decode_metaplex_metadata(data: bytes) -> tuple[str, str] | None:
    # MetadataV1: key, update authority, mint, then Borsh name/symbol/URI.
    if len(data) < 65 or data[0] != 4:
        return None
    try:
        name, offset = _read_borsh_string(data, 65)
        symbol, _ = _read_borsh_string(data, offset)
    except (UnicodeDecodeError, ValueError, struct.error):
        return None
    return (symbol, name) if symbol else None


def _decode_token_2022_metadata(data: bytes) -> tuple[str, str] | None:
    # Token-2022 mints place TLV data after the 82-byte mint plus padding/type.
    if len(data) < 166 or data[165] != 1:
        return None
    offset = 166
    while offset + 4 <= len(data):
        extension_type, size = struct.unpack_from("<HH", data, offset)
        if extension_type == 0 and size == 0:
            break
        offset += 4
        end = offset + size
        if end > len(data):
            return None
        if extension_type == 19:  # ExtensionType::TokenMetadata
            try:
                # TokenMetadata starts with update authority and mint pubkeys.
                name, cursor = _read_borsh_string(data[:end], offset + 64)
                symbol, _ = _read_borsh_string(data[:end], cursor)
            except (UnicodeDecodeError, ValueError, struct.error):
                return None
            return (symbol, name) if symbol else None
        offset = end
    return None


def onchain_token_metadata(mints: set[str]) -> dict[str, dict[str, str]]:
    """Read Devnet token labels from mint extensions and Metaplex metadata PDAs."""
    if not mints:
        return {}
    rpc = SolanaRpcClient(solana_http_rpc_url())
    try:
        from solders.pubkey import Pubkey
    except ImportError as error:
        raise RuntimeError("Devnet on-chain metadata lookup requires solders") from error

    found: dict[str, dict[str, str]] = {}
    mint_list = sorted(mints)
    for start in range(0, len(mint_list), 100):
        batch = mint_list[start:start + 100]
        accounts = rpc.get_multiple_accounts(batch).accounts
        unresolved = []
        for mint, account in zip(batch, accounts):
            if account is None:
                continue
            metadata = _decode_token_2022_metadata(account.data)
            if metadata:
                symbol, name = metadata
                found[mint] = {"mint": mint, "symbol": symbol, "name": name,
                               "source": "Solana Token-2022 metadata"}
            else:
                unresolved.append(mint)
        metadata_program = Pubkey.from_string(METAPLEX_TOKEN_METADATA_PROGRAM)
        metadata_addresses = [
            str(Pubkey.find_program_address(
                [b"metadata", bytes(metadata_program), bytes(Pubkey.from_string(mint))],
                metadata_program,
            )[0])
            for mint in unresolved
        ]
        for offset in range(0, len(unresolved), 100):
            mint_batch = unresolved[offset:offset + 100]
            address_batch = metadata_addresses[offset:offset + 100]
            accounts = rpc.get_multiple_accounts(address_batch).accounts
            for mint, account in zip(mint_batch, accounts):
                if account is None:
                    continue
                metadata = _decode_metaplex_metadata(account.data)
                if metadata:
                    symbol, name = metadata
                    found[mint] = {"mint": mint, "symbol": symbol, "name": name,
                                   "source": "Metaplex metadata"}
    return found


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
    cluster = solana_cluster()
    catalog = Path(sys.argv[1]) if len(sys.argv) > 1 else solana_catalog_path()
    default_output = "solana_token_map_devnet.json" if cluster == "devnet" else "solana_token_map.json"
    output = Path(sys.argv[2]) if len(sys.argv) > 2 else repo_root / "data" / default_output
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
            ) if cluster != "devnet" or row[3] in {
                "Solana Token-2022 metadata", "Metaplex metadata"
            }
        }

    resolved: dict[str, dict[str, object]] = dict(cached)
    if cluster == "devnet":
        print(f"Reading {len(mints)} Devnet mint records from Solana RPC ({solana_http_rpc_url()})...", flush=True)
        try:
            chain_metadata = onchain_token_metadata(mints)
        except (SolanaRpcError, RuntimeError, ValueError) as error:
            print(f"Warning: Devnet on-chain metadata lookup failed: {error}", file=sys.stderr)
            chain_metadata = {}
        resolved.update(chain_metadata)
        if chain_metadata:
            with sqlite3.connect(catalog) as connection:
                now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                connection.executemany(
                    """INSERT INTO token_metadata (mint, symbol, name, source, updated_at)
                       VALUES (?, ?, ?, ?, ?)
                       ON CONFLICT(mint) DO UPDATE SET symbol=excluded.symbol,
                           name=excluded.name, source=excluded.source, updated_at=excluded.updated_at""",
                    [(mint, token["symbol"], token["name"], token["source"], now)
                     for mint, token in chain_metadata.items()],
                )
    # Retry incomplete cached rows too; a provider may have returned an item
    # without usable display metadata on an earlier run.
    # External token registries index Mainnet. They cannot reliably identify
    # arbitrary Devnet test mints, so Devnet labels come only from its RPC.
    mint_list = (sorted(mint for mint in mints if not resolved.get(mint, {}).get("symbol"))
                 if cluster != "devnet" else [])
    # Carbium supports 500 mints per POST and documents a 20-request/minute limit.
    batch_size = min(500, max(1, int(os.getenv("SOLANA_TOKEN_MAP_BATCH_SIZE", "500"))))
    request_interval = max(3.05, float(os.getenv("SOLANA_TOKEN_MAP_REQUEST_INTERVAL", "3.1")))
    batch_count = (len(mint_list) + batch_size - 1) // batch_size
    if cluster == "devnet":
        print(f"Found {len(mints)} cycle-eligible mints; resolved {sum(bool(resolved.get(mint, {}).get('symbol')) for mint in mints)}/{len(mints)} from Devnet RPC.", flush=True)
    else:
        print(f"Found {len(mints)} cycle-eligible mints; {len(cached.keys() & mints)} already known, looking up {len(mint_list)} in {batch_count} batches of up to {batch_size}.", flush=True)
    resolved_count = sum(bool(resolved.get(mint, {}).get("symbol")) for mint in mints)
    for batch_number, start in enumerate(range(0, len(mint_list), batch_size), start=1):
        batch = mint_list[start:start + batch_size]
        batch_set = set(batch)
        print(f"Batch {batch_number}/{batch_count}: resolving {len(batch)} mints...", flush=True)
        request = Request(
            "https://tokens.carbium.io/tokens/batch",
            data=json.dumps({"mints": batch}).encode("utf-8"),
            headers={
                "accept": "application/json",
                "content-type": "application/json",
                "user-agent": "quant-research/0.1",
            },
            method="POST",
        )
        payload = None
        for attempt in range(1, 6):
            try:
                with urlopen(request, timeout=30) as response:
                    payload = json.loads(response.read())
                break
            except HTTPError as error:
                if error.code == 429 and attempt < 5:
                    retry_after = error.headers.get("Retry-After")
                    try:
                        delay = max(request_interval, float(retry_after)) if retry_after else request_interval * attempt
                    except ValueError:
                        delay = request_interval * attempt
                    print(f"Rate limited; retrying batch {batch_number}/{batch_count} in {delay:.1f}s (attempt {attempt}/5).", flush=True)
                    time.sleep(delay)
                    continue
                print(f"Warning: Carbium lookup failed for batch {batch_number}/{batch_count}: {error}", file=sys.stderr)
                break
            except (URLError, TimeoutError, json.JSONDecodeError) as error:
                print(f"Warning: Carbium lookup failed for batch {batch_number}/{batch_count}: {error}", file=sys.stderr)
                break
        if payload is None:
            continue
        items = payload.get("items")
        if not isinstance(items, list):
            print(f"Warning: Carbium returned an invalid batch response for batch {batch_number}/{batch_count}.", file=sys.stderr)
            continue
        batch_resolved: dict[str, dict[str, object]] = {}
        for token in items:
            if not isinstance(token, dict):
                continue
            mint = token.get("mint")
            if isinstance(mint, str) and mint in batch_set:
                row = {"mint": mint, "symbol": token.get("symbol"),
                       "name": token.get("name"), "source": "Carbium"}
                previous = batch_resolved.get(mint)
                if previous is None or (not previous.get("symbol") and row.get("symbol")):
                    batch_resolved[mint] = row
        resolved.update(batch_resolved)
        resolved_count += sum(bool(token.get("symbol")) for token in batch_resolved.values())
        with sqlite3.connect(catalog) as connection:
            now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            connection.executemany(
                """INSERT INTO token_metadata (mint, symbol, name, source, updated_at)
                   VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(mint) DO UPDATE SET symbol=excluded.symbol,
                       name=excluded.name, source=excluded.source, updated_at=excluded.updated_at""",
                [(mint, str(token["symbol"] or ""), str(token["name"] or ""),
                  str(token["source"]), now)
                 for mint, token in batch_resolved.items() if token.get("symbol")],
            )
        print(
            f"Carbium batch {batch_number}/{batch_count} complete: "
            f"{resolved_count}/{len(mints)} resolved so far; "
            f"unknown to Carbium={len(payload.get('unknown', []))}.",
            flush=True,
        )
        if start + batch_size < len(mint_list):
            time.sleep(request_interval)

    # Carbium can return a token row with an empty symbol. Use Jupiter's
    # exact-mint search as a second source for those rows (up to 100 per call).
    unresolved = sorted(mint for mint in mints if not resolved.get(mint, {}).get("symbol"))
    jupiter_batch_size = 100
    jupiter_batches = ([unresolved[i:i + jupiter_batch_size]
                        for i in range(0, len(unresolved), jupiter_batch_size)]
                       if cluster != "devnet" else [])
    jupiter_resolved: dict[str, dict[str, object]] = {}
    for batch_number, batch in enumerate(jupiter_batches, start=1):
        query = urlencode({"query": ",".join(batch)})
        request = Request(
            f"https://api.jup.ag/tokens/v2/search?{query}",
            headers={"accept": "application/json", "user-agent": "quant-research/0.1"},
        )
        try:
            with urlopen(request, timeout=30) as response:
                items = json.loads(response.read())
        except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as error:
            print(f"Warning: Jupiter lookup failed for batch {batch_number}/{len(jupiter_batches)}: {error}", file=sys.stderr)
            continue
        if not isinstance(items, list):
            print(f"Warning: Jupiter returned an invalid response for batch {batch_number}/{len(jupiter_batches)}.", file=sys.stderr)
            continue
        for token in items:
            if not isinstance(token, dict):
                continue
            mint = token.get("id")
            if mint in batch and token.get("symbol"):
                token_row = {
                    "mint": mint,
                    "symbol": token.get("symbol"),
                    "name": token.get("name"),
                    "source": "Jupiter",
                }
                resolved[mint] = token_row
                jupiter_resolved[mint] = token_row
        print(f"Jupiter batch {batch_number}/{len(jupiter_batches)}: resolved "
              f"{sum(bool(resolved.get(mint, {}).get('symbol')) for mint in batch)}/{len(batch)} unresolved mints.",
              flush=True)

    if jupiter_resolved:
        with sqlite3.connect(catalog) as connection:
            now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            connection.executemany(
                """INSERT INTO token_metadata (mint, symbol, name, source, updated_at)
                   VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(mint) DO UPDATE SET symbol=excluded.symbol,
                       name=excluded.name, source=excluded.source, updated_at=excluded.updated_at""",
                [(mint, str(token["symbol"] or ""), str(token["name"] or ""),
                  "Jupiter", now)
                 for mint, token in jupiter_resolved.items()],
            )

    result = {mint: resolved.get(mint, {"mint": mint, "symbol": None, "name": None,
                                        "source": None}) for mint in sorted(mints)}
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    found = sum(bool(token["symbol"]) for token in result.values())
    print(f"Resolved {found}/{len(result)} catalog mints; wrote {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
