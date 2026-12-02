#!/usr/bin/env python3
"""Export address-to-symbol metadata for the configured chain provider.

Usage: uv run python scripts/export_token_map.py [catalog.sqlite3] [output.json]
Set CHAIN_PROVIDER=solana or base (defaults to solana).
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any



def _base_token_metadata(mint: str, rpc: Any) -> dict[str, Any] | None:
    def call(selector: str) -> str:
        return rpc.call("eth_call", [{"to": mint, "data": selector}, "latest"])

    def decode_string(result: str) -> str:
        raw = bytes.fromhex(result[2:])
        if len(raw) < 64:
            return ""
        offset = int.from_bytes(raw[:32], "big")
        if offset + 32 > len(raw):
            return ""
        size = int.from_bytes(raw[offset:offset + 32], "big")
        return raw[offset + 32:offset + 32 + size].decode("utf-8", "replace").strip("\x00 \t\r\n")

    values: dict[str, str] = {}
    for field, selector in (("symbol", "0x95d89b41"), ("name", "0x06fdde03")):
        try:
            value = decode_string(call(selector))
            if not value:
                # Some older ERC-20 contracts expose bytes32 instead of string.
                value = bytes.fromhex(call(selector)[2:])[-32:].rstrip(b"\0").decode("utf-8", "replace").strip()
            if value:
                values[field] = value
        except Exception:
            continue
    if not values.get("symbol"):
        return None
    return {"mint": mint, "symbol": values["symbol"], "name": values.get("name"), "source": "Base ERC-20 contract"}


def _base_cycle_mints(markets: list[dict[str, Any]]) -> set[str]:
    # The pools table is already the finder's canonical filtered graph.
    # Export its vertices directly instead of applying another graph filter.
    mints: set[str] = set()
    for market in markets:
        left, right = str(market.get("token0", "")).lower(), str(market.get("token1", "")).lower()
        if left and right and left != right:
            mints.update((left, right))
    return mints


def _export_base(repo_root: Path, catalog_arg: str | None, output_arg: str | None) -> int:
    catalog = Path(catalog_arg) if catalog_arg else Path(os.getenv("BASE_EVM_CATALOG_PATH", repo_root / "data/base_evm_catalog.sqlite3"))
    output = Path(output_arg) if output_arg else repo_root / "data/base_token_map.json"
    if not catalog.is_file():
        raise SystemExit(f"Catalog not found: {catalog}")
    with sqlite3.connect(f"file:{catalog.resolve()}?mode=ro", uri=True) as connection:
        markets = [json.loads(row[0]) for row in connection.execute("SELECT payload FROM pools")]
    mints = _base_cycle_mints(markets)
    with sqlite3.connect(catalog) as connection:
        connection.execute("""CREATE TABLE IF NOT EXISTS token_metadata (
            mint TEXT PRIMARY KEY, symbol TEXT, name TEXT, source TEXT NOT NULL, updated_at TEXT NOT NULL
        )""")
        cached = {row[0]: {"mint": row[0], "symbol": row[1], "name": row[2], "source": row[3]}
                  for row in connection.execute("SELECT mint,symbol,name,source FROM token_metadata")}
    rpc_url = os.getenv("BASE_EVM_RPC_URL")
    if not rpc_url:
        raise SystemExit("BASE_EVM_RPC_URL is required for Base token metadata lookup")
    from quant_research.providers.evm.provider import JsonRpcClient

    rpc = JsonRpcClient(rpc_url, timeout=float(os.getenv("EVM_RPC_TIMEOUT", "15")))
    resolved = dict(cached)
    for mint in sorted(mints):
        if resolved.get(mint, {}).get("symbol"):
            continue
        token = _base_token_metadata(mint, rpc)
        if token:
            resolved[mint] = token
            with sqlite3.connect(catalog) as connection:
                connection.execute("""INSERT INTO token_metadata(mint,symbol,name,source,updated_at)
                    VALUES(?,?,?,?,?) ON CONFLICT(mint) DO UPDATE SET symbol=excluded.symbol,
                    name=excluded.name,source=excluded.source,updated_at=excluded.updated_at""",
                    (mint, token["symbol"], token.get("name") or "", token["source"], time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())))
    result = {mint: resolved.get(mint, {"mint": mint, "symbol": None, "name": None, "source": None}) for mint in sorted(mints)}
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Resolved {sum(bool(row.get('symbol')) for row in result.values())}/{len(result)} Base mints; wrote {output}")
    return 0


def main() -> int:
    repo_root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(repo_root / "src"))
    args = sys.argv[1:]
    chain = os.getenv("CHAIN_PROVIDER", "solana").strip().lower()
    if chain == "base":
        return _export_base(repo_root, args[0] if args else None, args[1] if len(args) > 1 else None)
    if chain != "solana":
        raise SystemExit(f"Unsupported CHAIN_PROVIDER: {chain}")
    from export_solana_token_map import main as export_solana_main
    return export_solana_main()


if __name__ == "__main__":
    raise SystemExit(main())
