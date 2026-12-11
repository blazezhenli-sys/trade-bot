"""Dedicated real-time browser dashboard for public crypto market research."""

from __future__ import annotations

import asyncio
from contextvars import ContextVar
import heapq
import http.client
import json
import logging
import math
import os
import re
import resource
import sqlite3
import ssl
import urllib.request
import threading
import queue as thread_queue
from collections import defaultdict
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from threading import Lock
from time import monotonic, perf_counter, sleep, time
from typing import Any
from urllib.parse import urlsplit

# The route graph is useful for exploration, but the number of simple paths can
# grow combinatorially as the DEX catalog gains pools. Keep the connect frame
# bounded even when the in-memory catalog has been running for a long time.
_INITIAL_WEBSOCKET_MAX_CYCLES = 5000

import pandas as pd
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from .crypto_data import (
    CryptoQuoteSnapshot,
    CryptoWebSocketManager,
    fetch_crypto_ohlcv,
    fetch_crypto_symbol_coverage,
    fetch_crypto_trading_fees,
)
from .dex_market_data import (
    LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES,
    SOLANA_DEX_PROGRAM_OWNERS,
    SOLANA_DEX_PROGRAMS,
    WRAPPED_SOL_MINT,
    DexMarketSnapshot,
    SolanaDexCatalog,
    SolanaDexMarketMonitor,
    _catalog_cycle_pool_addresses,
    normalize_dex_id,
)
from .redis_store import RedisQuoteStore
from .solana_config import (
    solana_http_rpc_url,
    solana_cluster,
    solana_route_executor_program_id,
    solana_websocket_rpc_url,
    solana_websocket_rpc_urls,
)
from .providers import get_provider

load_dotenv()

logger = logging.getLogger(__name__)

SUPPORTED_EXCHANGES = {
    "binance": "Binance",
    "kraken": "Kraken",
    "okx": "OKX",
    "coinbase": "Coinbase",
    "bybit": "Bybit",
    "bitfinex": "Bitfinex",
    "kucoin": "KuCoin",
    "coinex": "CoinEx",
    "mexc": "MEXC",
    "lbank": "LBank",
    "bitmart": "BitMart",
    "xt": "XT.COM",
    "bitget": "Bitget",
    "phemex": "Phemex",
}
EXCHANGE_TYPES = {exchange_id: "centralized" for exchange_id in SUPPORTED_EXCHANGES}
FRESHNESS_SECONDS = 30.0
VISIBLE_PAYLOAD_CACHE_SECONDS = 0.5
OFFSCREEN_PAYLOAD_CACHE_SECONDS = 2.0
MINIMUM_MARKET_COVERAGE = 2
DEX_FRESHNESS_SECONDS = 90.0
MIN_DEX_ROUTE_LIQUIDITY_USD = 1_000.0
DEX_OUTLIER_SPREAD_BPS = 500.0
def _env_flag(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() not in {"0", "false", "no", "off"}


def _load_solana_signer_keypair() -> Any:
    """Load the configured Solana CLI keypair without logging its secret bytes."""
    from solders.keypair import Keypair

    cluster = solana_cluster()
    prefix = "SOLANA_MAINNET" if cluster == "mainnet-beta" else "SOLANA_DEVNET"
    configured_path = os.getenv(f"{prefix}_SIGNER_KEYPAIR") or os.getenv("SOLANA_SIGNER_KEYPAIR")
    keypair_path = (
        Path(configured_path).expanduser()
        if configured_path
        else (Path.home() / ".config/solana/id.json")
    )
    try:
        raw = json.loads(keypair_path.read_text(encoding="utf-8"))
        if not isinstance(raw, list) or any(
            type(value) is not int or not 0 <= value <= 255 for value in raw
        ):
            raise ValueError("keypair file must contain a JSON byte array")
        return Keypair.from_bytes(bytes(raw))
    except (OSError, json.JSONDecodeError, ValueError, TypeError) as exc:
        raise ValueError(f"could not load Solana keypair from {keypair_path}: {exc}") from exc


def _sol_env_lamports(name: str, default_sol: str) -> int:
    value = os.getenv(name)
    try:
        amount = Decimal(value) if value is not None else Decimal(default_sol)
        if not amount.is_finite() or amount < 0:
            raise InvalidOperation
        return int(amount * Decimal(1_000_000_000))
    except (InvalidOperation, ValueError):
        logger.warning("Invalid %s=%r; using %s SOL", name, value, default_sol)
        return int(Decimal(default_sol) * Decimal(1_000_000_000))


def _positive_int_env(name: str, default: int) -> int:
    value = os.getenv(name)
    try:
        parsed = int(value) if value is not None else default
        if parsed <= 0:
            raise ValueError
        return parsed
    except ValueError:
        logger.warning("Invalid %s=%r; using %s", name, value, default)
        return default


def _positive_float_env(name: str, default: float) -> float:
    value = os.getenv(name)
    try:
        parsed = float(value) if value is not None else default
        if not math.isfinite(parsed) or parsed <= 0:
            raise ValueError
        return parsed
    except ValueError:
        logger.warning("Invalid %s=%r; using %s", name, value, default)
        return default


def _nonnegative_int_env(name: str, default: int) -> int:
    value = os.getenv(name)
    try:
        parsed = int(value) if value is not None else default
        if parsed < 0:
            raise ValueError
        return parsed
    except ValueError:
        logger.warning("Invalid %s=%r; using %s", name, value, default)
        return default


def _route_hops_env() -> int:
    raw = os.getenv("SOLANA_ROUTE_MAX_HOPS", "4")
    try:
        value = int(raw)
    except ValueError:
        logger.warning("Invalid SOLANA_ROUTE_MAX_HOPS=%r; using 4", raw)
        return 4
    if value < 2 or value > 4:
        logger.warning("SOLANA_ROUTE_MAX_HOPS must be between 2 and 4; clamping %d", value)
    return max(2, min(4, value))


class _AutoExecutionLedger:
    """Persist auto-execution reservations so restarts cannot reset trade caps."""

    def __init__(self, path: Path) -> None:
        self.path = path.expanduser()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connection() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS auto_executions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    started_at REAL NOT NULL,
                    route_id TEXT NOT NULL,
                    input_lamports INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    signature TEXT,
                    quoted_output_lamports INTEGER,
                    estimated_net_profit_lamports INTEGER,
                    compute_units INTEGER,
                    rent_lamports INTEGER NOT NULL DEFAULT 0,
                    error TEXT
                )
                """
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS auto_executions_started_at "
                "ON auto_executions(started_at)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS auto_executions_route_started_at "
                "ON auto_executions(route_id, started_at)"
            )
            connection.execute(
                """CREATE TABLE IF NOT EXISTS wallet_balance_snapshots (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    recorded_at REAL NOT NULL,
                    wallet TEXT NOT NULL,
                    cluster TEXT NOT NULL,
                    wsol_balance_raw INTEGER NOT NULL
                )"""
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS wallet_balance_snapshots_recorded_at "
                "ON wallet_balance_snapshots(recorded_at)"
            )
            columns = {
                row["name"] for row in connection.execute("PRAGMA table_info(auto_executions)")
            }
            if "rent_lamports" not in columns:
                connection.execute(
                    "ALTER TABLE auto_executions ADD COLUMN "
                    "rent_lamports INTEGER NOT NULL DEFAULT 0"
                )
            if "estimated_network_fee_lamports" not in columns:
                connection.execute(
                    "ALTER TABLE auto_executions ADD COLUMN "
                    "estimated_network_fee_lamports INTEGER NOT NULL DEFAULT 0"
                )
                # Recover fee estimates from older completed rows using the
                # equation used to persist estimated net profit.
                connection.execute(
                    "UPDATE auto_executions SET estimated_network_fee_lamports = "
                    "MAX(0, quoted_output_lamports - input_lamports - rent_lamports "
                    "- estimated_net_profit_lamports) "
                    "WHERE quoted_output_lamports IS NOT NULL "
                    "AND estimated_net_profit_lamports IS NOT NULL"
                )
            chain_columns = {
                "actual_status": "TEXT",
                "actual_fee_lamports": "INTEGER",
                "actual_priority_fee_lamports": "INTEGER",
                "actual_burned_fee_lamports": "INTEGER",
                "actual_wsol_delta_raw": "INTEGER",
                "actual_native_delta_lamports": "INTEGER",
                "actual_output_lamports": "INTEGER",
                "actual_net_profit_lamports": "INTEGER",
                "actual_wallet": "TEXT",
                "chain_transaction_json": "TEXT",
                "chain_synced_at": "REAL",
                "chain_metrics_version": "INTEGER NOT NULL DEFAULT 0",
                "slot": "INTEGER",
                "block_time": "REAL",
            }
            for column, column_type in chain_columns.items():
                if column not in columns:
                    connection.execute(
                        f"ALTER TABLE auto_executions ADD COLUMN {column} {column_type}"
                    )

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=30.0)
        connection.row_factory = sqlite3.Row
        return connection

    @contextmanager
    def _connection(self):
        connection = self._connect()
        try:
            yield connection
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def reserve(
        self,
        route_id: str,
        input_lamports: int,
        *,
        min_interval_seconds: int,
        route_cooldown_seconds: int,
    ) -> tuple[int | None, str | None]:
        now = time()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            last_global = connection.execute(
                "SELECT MAX(started_at) AS at FROM auto_executions"
            ).fetchone()["at"]
            if last_global is not None and now - float(last_global) < min_interval_seconds:
                connection.rollback()
                return None, "minimum interval between trades has not elapsed"
            last_route = connection.execute(
                "SELECT MAX(started_at) AS at FROM auto_executions WHERE route_id = ?",
                (route_id,),
            ).fetchone()["at"]
            if last_route is not None and now - float(last_route) < route_cooldown_seconds:
                connection.rollback()
                return None, "route cooldown has not elapsed"
            cursor = connection.execute(
                "INSERT INTO auto_executions "
                "(started_at, route_id, input_lamports, status) VALUES (?, ?, ?, 'submitting')",
                (now, route_id, input_lamports),
            )
            return int(cursor.lastrowid), None

    def check_available(
        self,
        route_id: str,
        *,
        min_interval_seconds: int,
        route_cooldown_seconds: int,
    ) -> str | None:
        """Check execution cooldowns without reserving a real trade."""
        now = time()
        with self._connection() as connection:
            last_global = connection.execute(
                "SELECT MAX(started_at) AS at FROM auto_executions"
            ).fetchone()["at"]
            if last_global is not None and now - float(last_global) < min_interval_seconds:
                return "minimum interval between trades has not elapsed"
            last_route = connection.execute(
                "SELECT MAX(started_at) AS at FROM auto_executions WHERE route_id = ?",
                (route_id,),
            ).fetchone()["at"]
            if last_route is not None and now - float(last_route) < route_cooldown_seconds:
                return "route cooldown has not elapsed"
        return None

    def finish(self, execution_id: int, *, result: dict[str, Any]) -> None:
        output = result.get("amount_out_raw")
        fee = result.get("estimated_network_fee_lamports")
        rent = result.get("account_rent_lamports")
        profit = (
            int(output) - int(result["amount_in_raw"]) - int(fee or 0)
            if output is not None
            else None
        )
        chain_transaction = result.get("chain_transaction")
        with self._connection() as connection:
            connection.execute(
                "UPDATE auto_executions SET status = ?, signature = ?, quoted_output_lamports = ?, "
                "estimated_net_profit_lamports = ?, estimated_network_fee_lamports = ?, "
                "compute_units = ?, chain_transaction_json = ?, error = NULL WHERE id = ?",
                (
                    str(result.get("confirmation") or "submitted"),
                    result.get("signature"),
                    output,
                    profit,
                    int(result.get("estimated_network_fee_lamports") or 0),
                    result.get("units_consumed"),
                    json.dumps(chain_transaction) if isinstance(chain_transaction, dict) else None,
                    execution_id,
                ),
            )

    def reserve_rent(
        self,
        execution_id: int,
        rent_lamports: int,
    ) -> tuple[bool, str | None]:
        with self._connection() as connection:
            connection.execute(
                "UPDATE auto_executions SET rent_lamports = ? WHERE id = ?",
                (rent_lamports, execution_id),
            )
            return True, None

    def fail(self, execution_id: int, error: str) -> None:
        signature_match = re.search(r"[1-9A-HJ-NP-Za-km-z]{80,90}", error)
        with self._connection() as connection:
            connection.execute(
                "UPDATE auto_executions SET status = 'failed', error = ?, signature = ? WHERE id = ?",
                (error[:1000], signature_match.group(0) if signature_match else None, execution_id),
            )

    @staticmethod
    def _rpc_call(rpc_url: str, method: str, params: list[Any]) -> Any:
        request_params = json.loads(json.dumps(params))
        for attempt in range(4):
            request = urllib.request.Request(
                rpc_url,
                data=json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": method,
                        "params": request_params,
                    }
                ).encode(),
                headers={"Content-Type": "application/json"},
            )
            try:
                with urllib.request.urlopen(request, timeout=12) as response:
                    payload = json.loads(response.read())
            except urllib.error.HTTPError as exc:
                if exc.code == 429 and attempt < 3:
                    try:
                        delay = float(exc.headers.get("Retry-After", "0.5"))
                    except (TypeError, ValueError):
                        delay = 0.5
                    sleep(min(2.0, max(0.1, delay)))
                    continue
                raise
            error = payload.get("error")
            if error:
                required_version = re.search(
                    r'maxSupportedTransactionVersion"\s*:\s*(\d+)',
                    str(error.get("message", "")),
                )
                if method == "getTransaction" and error.get("code") == -32015 and required_version:
                    request_params[1]["maxSupportedTransactionVersion"] = int(
                        required_version.group(1)
                    )
                    continue
                raise RuntimeError(f"{method}: {error}")
            return payload.get("result")
        raise RuntimeError(f"{method}: retry limit exceeded")

    def reconcile_chain_transactions(self, rpc_url: str, wallet: str) -> None:
        """Fill transaction facts from RPC; chain metadata wins over estimates."""
        with self._connection() as connection:
            rows = connection.execute(
                "SELECT id, signature, input_lamports, rent_lamports, chain_transaction_json "
                "FROM auto_executions "
                "WHERE signature IS NOT NULL AND status != 'failed' "
                "AND (chain_synced_at IS NULL OR "
                "(chain_transaction_json IS NOT NULL AND chain_metrics_version < 2))"
            ).fetchall()
        if not rows:
            return
        for row in rows:
            signature = str(row["signature"])
            try:
                transaction = (
                    json.loads(row["chain_transaction_json"])
                    if row["chain_transaction_json"]
                    else self._rpc_call(
                        rpc_url,
                        "getTransaction",
                        [
                            signature,
                            {
                                "encoding": "json",
                                "commitment": "finalized",
                                "maxSupportedTransactionVersion": 1,
                            },
                        ],
                    )
                )
                if not isinstance(transaction, dict) or not isinstance(
                    transaction.get("meta"), dict
                ):
                    status_rows = self._rpc_call(
                        rpc_url,
                        "getSignatureStatuses",
                        [[signature], {"searchTransactionHistory": True}],
                    )
                    chain_status = (status_rows or {}).get("value", [None])[0]
                    if chain_status and chain_status.get("confirmationStatus") == "finalized":
                        with self._connection() as connection:
                            connection.execute(
                                "UPDATE auto_executions SET actual_status = ?, "
                                "chain_synced_at = ?, chain_metrics_version = 2 WHERE id = ?",
                                ("finalized_metadata_unavailable", time(), row["id"]),
                            )
                    continue
                meta = transaction["meta"]
                fee_lamports = int(meta.get("fee") or 0)
                tx = transaction.get("transaction") or {}
                message = tx.get("message") or {}
                signatures = tx.get("signatures") or ()
                base_fee_lamports = 5_000 * max(1, len(signatures))
                priority_fee_lamports = max(0, fee_lamports - base_fee_lamports)
                key_rows = message.get("accountKeys") or ()
                account_keys = [
                    str(key.get("pubkey")) if isinstance(key, dict) else str(key)
                    for key in key_rows
                ]
                loaded = meta.get("loadedAddresses") or {}
                account_keys.extend(loaded.get("writable") or ())
                account_keys.extend(loaded.get("readonly") or ())
                # Use the signer recorded in this transaction. The configured
                # wallet may have changed since the transaction was submitted.
                transaction_wallet = (
                    wallet
                    if wallet in account_keys
                    else (account_keys[0] if account_keys else wallet)
                )
                known_wsol_accounts: set[str] = set()
                all_token_rows = (meta.get("preTokenBalances") or []) + (
                    meta.get("postTokenBalances") or []
                )
                if any(
                    item.get("mint") == WRAPPED_SOL_MINT and item.get("owner") is None
                    for item in all_token_rows
                ):
                    try:
                        token_accounts = self._rpc_call(
                            rpc_url,
                            "getTokenAccountsByOwner",
                            [
                                transaction_wallet,
                                {"mint": WRAPPED_SOL_MINT},
                                {"encoding": "jsonParsed", "commitment": "confirmed"},
                            ],
                        )
                        known_wsol_accounts = {
                            item.get("pubkey")
                            for item in (token_accounts or {}).get("value", ())
                            if item.get("pubkey")
                        }
                    except Exception:
                        pass

                def wsol_total(balance_rows: Any) -> int | None:
                    if not isinstance(balance_rows, list):
                        return None
                    total = 0
                    for balance in balance_rows:
                        if balance.get("mint") != WRAPPED_SOL_MINT:
                            continue
                        owner = balance.get("owner")
                        index = balance.get("accountIndex")
                        account_key = (
                            account_keys[int(index)]
                            if index is not None and 0 <= int(index) < len(account_keys)
                            else None
                        )
                        if owner == transaction_wallet or (
                            owner is None and account_key in known_wsol_accounts
                        ):
                            amount = (balance.get("uiTokenAmount") or {}).get("amount")
                            if amount is not None:
                                total += int(amount)
                    return total

                pre_wsol = wsol_total(meta.get("preTokenBalances"))
                post_wsol = wsol_total(meta.get("postTokenBalances"))
                wsol_delta = (
                    post_wsol - pre_wsol if pre_wsol is not None and post_wsol is not None else None
                )
                pre_native = meta.get("preBalances") or ()
                post_native = meta.get("postBalances") or ()
                wallet_index = (
                    account_keys.index(transaction_wallet)
                    if transaction_wallet in account_keys
                    else None
                )
                native_delta = (
                    int(post_native[wallet_index]) - int(pre_native[wallet_index])
                    if wallet_index is not None
                    and wallet_index < len(pre_native)
                    and wallet_index < len(post_native)
                    else None
                )
                failed = meta.get("err") is not None
                actual_net_profit = (
                    wsol_delta + native_delta + int(row["rent_lamports"] or 0)
                    if wsol_delta is not None and native_delta is not None
                    else -fee_lamports
                    if failed
                    else None
                )
                actual_output = (
                    max(0, wsol_delta) if not failed and wsol_delta is not None else None
                )
                # This request uses finalized commitment, so a returned
                # transaction is final regardless of an older cached status.
                status_name = "failed" if failed else "finalized"
                with self._connection() as connection:
                    connection.execute(
                        "UPDATE auto_executions SET status = ?, actual_status = ?, "
                        "actual_fee_lamports = ?, actual_priority_fee_lamports = ?, "
                        "actual_burned_fee_lamports = ?, actual_wsol_delta_raw = ?, "
                        "actual_native_delta_lamports = ?, actual_output_lamports = ?, "
                        "actual_net_profit_lamports = ?, actual_wallet = ?, "
                        "slot = ?, block_time = ?, chain_transaction_json = ?, "
                        "chain_synced_at = ?, chain_metrics_version = 2 WHERE id = ?",
                        (
                            status_name,
                            status_name,
                            fee_lamports,
                            priority_fee_lamports,
                            base_fee_lamports // 2,
                            wsol_delta,
                            native_delta,
                            actual_output,
                            actual_net_profit,
                            transaction_wallet,
                            transaction.get("slot"),
                            transaction.get("blockTime"),
                            json.dumps(transaction),
                            time(),
                            row["id"],
                        ),
                    )
            except Exception:
                logger.warning(
                    "Could not reconcile auto-execution transaction %s from %s RPC",
                    signature,
                    urlsplit(rpc_url).hostname or "configured",
                    exc_info=True,
                )

    def record_wallet_balance(
        self, wallet: str, cluster: str, balance_raw: int, min_interval_seconds: int = 300
    ) -> None:
        """Persist periodic wSOL balance samples, limiting repeat polls."""
        recorded_at = time()
        with self._connection() as connection:
            latest = connection.execute(
                "SELECT recorded_at FROM wallet_balance_snapshots "
                "WHERE wallet = ? AND cluster = ? ORDER BY recorded_at DESC LIMIT 1",
                (wallet, cluster),
            ).fetchone()
            if latest and recorded_at - float(latest["recorded_at"]) < min_interval_seconds:
                return
            connection.execute(
                "INSERT INTO wallet_balance_snapshots "
                "(recorded_at, wallet, cluster, wsol_balance_raw) VALUES (?, ?, ?, ?)",
                (recorded_at, wallet, cluster, int(balance_raw)),
            )

    def wallet_balance_history(
        self, wallet: str | None = None, cluster: str | None = None, days: int = 30
    ) -> list[dict[str, Any]]:
        cutoff = time() - max(1, min(int(days), 365)) * 86400
        clauses = ["recorded_at >= ?"]
        params: list[Any] = [cutoff]
        if wallet:
            clauses.append("wallet = ?")
            params.append(wallet)
        if cluster:
            clauses.append("cluster = ?")
            params.append(cluster)
        with self._connection() as connection:
            rows = connection.execute(
                "SELECT recorded_at, wallet, cluster, wsol_balance_raw "
                "FROM wallet_balance_snapshots WHERE " + " AND ".join(clauses)
                + " ORDER BY recorded_at ASC LIMIT 2000",
                params,
            ).fetchall()
        return [{"at": datetime.fromtimestamp(row["recorded_at"], timezone.utc).isoformat(),
                 "wallet": row["wallet"], "cluster": row["cluster"],
                 "balance_raw": int(row["wsol_balance_raw"]),
                 "balance_wsol": int(row["wsol_balance_raw"]) / 1_000_000_000}
                for row in rows]

    def snapshot(self) -> dict[str, Any]:
        now = time()
        success_statuses = "'submitted', 'confirmed', 'finalized'"
        with self._connection() as connection:
            hour = connection.execute(
                "SELECT COUNT(*) AS trades, COALESCE(SUM(input_lamports), 0) AS input "
                "FROM auto_executions WHERE started_at >= ?",
                (now - 3600,),
            ).fetchone()
            day = connection.execute(
                "SELECT COUNT(*) AS trades, COALESCE(SUM(input_lamports), 0) AS input, "
                "COALESCE(SUM(rent_lamports), 0) AS rent "
                "FROM auto_executions WHERE started_at >= ?",
                (now - 86400,),
            ).fetchone()
            total = connection.execute(
                "SELECT COUNT(*) AS trades, "
                f"COALESCE(SUM(CASE WHEN status IN ({success_statuses}) THEN input_lamports ELSE 0 END), 0) AS input, "
                f"COALESCE(SUM(CASE WHEN status IN ({success_statuses}) THEN 1 ELSE 0 END), 0) AS submitted "
                "FROM auto_executions"
            ).fetchone()

            def period_metrics(start: float, end: float | None = None) -> dict[str, int]:
                end_clause = "" if end is None else " AND started_at < ?"
                params = (start,) if end is None else (start, end)
                row = connection.execute(
                    "SELECT COUNT(*) AS attempts, "
                    f"SUM(CASE WHEN status IN ({success_statuses}) THEN 1 ELSE 0 END) AS submitted, "
                    "SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed, "
                    f"SUM(CASE WHEN status IN ({success_statuses}) THEN input_lamports ELSE 0 END) AS input, "
                    f"SUM(CASE WHEN status IN ({success_statuses}) THEN COALESCE(actual_output_lamports, quoted_output_lamports) ELSE 0 END) AS output, "
                    f"SUM(CASE WHEN status IN ({success_statuses}) THEN COALESCE(actual_net_profit_lamports, estimated_net_profit_lamports) ELSE 0 END) AS net_profit, "
                    f"SUM(CASE WHEN status IN ({success_statuses}) THEN COALESCE(actual_fee_lamports, estimated_network_fee_lamports) ELSE 0 END) AS network_fees, "
                    "SUM(CASE WHEN status = 'failed' THEN COALESCE(actual_fee_lamports, 0) ELSE 0 END) AS failed_fees, "
                    "SUM(COALESCE(actual_burned_fee_lamports, 0)) AS burned_fees, "
                    "SUM(CASE WHEN actual_net_profit_lamports IS NOT NULL THEN 1 ELSE 0 END) AS chain_net_count, "
                    "SUM(CASE WHEN chain_synced_at IS NOT NULL THEN 1 ELSE 0 END) AS chain_synced "
                    "FROM auto_executions WHERE started_at >= ?" + end_clause,
                    params,
                ).fetchone()
                return {
                    key: int(row[key] or 0)
                    for key in (
                        "attempts",
                        "submitted",
                        "failed",
                        "input",
                        "output",
                        "net_profit",
                        "network_fees",
                        "failed_fees",
                        "burned_fees",
                        "chain_net_count",
                        "chain_synced",
                    )
                }

            last_24_hours = period_metrics(now - 86400)
            last_5_minutes = period_metrics(now - 300)
            previous_5_minutes = period_metrics(now - 600, now - 300)
            rows = connection.execute(
                "SELECT started_at, route_id, input_lamports, status, signature, "
                "quoted_output_lamports, estimated_net_profit_lamports, compute_units, "
                "rent_lamports, error, actual_status, actual_fee_lamports, "
                "actual_wsol_delta_raw, actual_native_delta_lamports, actual_output_lamports, "
                "actual_net_profit_lamports, "
                "actual_burned_fee_lamports, actual_wallet, slot, block_time "
                "FROM auto_executions ORDER BY id DESC LIMIT 20"
            ).fetchall()
        return {
            "cumulative": {
                "attempts": int(total["trades"]),
                "submitted": int(total["submitted"]),
                "input_lamports": int(total["input"]),
            },
            "last_hour": {"trades": int(hour["trades"]), "input_lamports": int(hour["input"])},
            "last_24_hours": {
                "trades": int(day["trades"]),
                "input_lamports": int(day["input"]),
                "account_rent_lamports": int(day["rent"]),
            },
            "performance": {
                "last_24_hours": last_24_hours,
                "last_5_minutes": last_5_minutes,
                "previous_5_minutes": previous_5_minutes,
                "tips_lamports": 0,
                "burned_tips_lamports": 0,
                "chain_is_authoritative": True,
            },
            "recent": [
                {
                    "at": datetime.fromtimestamp(row["started_at"], timezone.utc).isoformat(),
                    "route_id": row["route_id"],
                    "input_lamports": row["input_lamports"],
                    "status": row["status"],
                    "signature": row["signature"],
                    "quoted_output_lamports": row["quoted_output_lamports"],
                    "estimated_net_profit_lamports": row["estimated_net_profit_lamports"],
                    "compute_units": row["compute_units"],
                    "account_rent_lamports": row["rent_lamports"],
                    "error": row["error"],
                    "actual_status": row["actual_status"],
                    "actual_fee_lamports": row["actual_fee_lamports"],
                    "actual_wsol_delta_raw": row["actual_wsol_delta_raw"],
                    "actual_native_delta_lamports": row["actual_native_delta_lamports"],
                    "actual_output_lamports": row["actual_output_lamports"],
                    "actual_net_profit_lamports": row["actual_net_profit_lamports"],
                    "actual_burned_fee_lamports": row["actual_burned_fee_lamports"],
                    "actual_wallet": row["actual_wallet"],
                    "slot": row["slot"],
                    "block_time": row["block_time"],
                }
                for row in rows
            ],
        }


class _AutoExecutionSkipped(RuntimeError):
    """A normal eligibility or rate-limit decision, not an execution failure."""


def _cached_rooted_routes(
    routes: Iterable[Iterable[str]], markets: Iterable[DexMarketSnapshot], root: str, max_depth: int
) -> list[dict[str, Any]]:
    """Render the finder templates in their stored leg order from the root mint."""
    endpoints = {
        market.pool_address: (market.base_mint, market.quote_mint)
        for market in markets
        if market.base_mint and market.quote_mint and market.base_mint != market.quote_mint
    }
    result: list[dict[str, Any]] = []
    for route in routes:
        route_items = tuple(route)
        template_candidates = bool(route_items and isinstance(route_items[0], (tuple, list)))
        legs = tuple(tuple(str(pool) for pool in leg) for leg in route_items) if template_candidates else tuple((str(pool),) for pool in route_items)
        if not 2 <= len(legs) <= max_depth:
            continue
        current = root
        selected_pools: list[str] = []
        mint_path = [root]
        valid = True
        for leg in legs:
            selected = next((pool for pool in leg if pool in endpoints and pool not in selected_pools and current in endpoints[pool]), None)
            if selected is None:
                valid = False
                break
            left, right = endpoints[selected]
            current = right if left == current else left
            selected_pools.append(selected)
            mint_path.append(current)
        if not valid or current != root:
            continue
        result.append({
            "pools": selected_pools,
            "mints": mint_path,
            **({"candidate_pools": [list(leg) for leg in legs]} if template_candidates else {}),
        })
    result.sort(key=lambda cycle: tuple(cycle["pools"]))
    for index, cycle in enumerate(result, 1):
        cycle["id"] = f"cycle-{index}"
    return result


def _env_float(name: str, default: float) -> float:
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return float(value)
    except ValueError:
        return default


def _net_edge(buy_ask: float, sell_bid: float, buy_fee: float, sell_fee: float) -> float:
    return (sell_bid * (1.0 - sell_fee)) / (buy_ask * (1.0 + buy_fee)) - 1.0


def _opportunity_rows(
    snapshots: list[CryptoQuoteSnapshot],
    fees: dict[str, float],
    *,
    connected_quotes: set[tuple[str, str]] | None = None,
) -> list[dict[str, Any]]:
    now = pd.Timestamp.now(tz="UTC")
    connected_quotes = connected_quotes or set()
    grouped: dict[str, list[CryptoQuoteSnapshot]] = defaultdict(list)
    for snapshot in snapshots:
        grouped[snapshot.symbol].append(snapshot)

    rows: list[dict[str, Any]] = []
    for symbol, quotes in grouped.items():
        ages = {
            id(quote): max(0.0, (now - quote.freshness_timestamp).total_seconds())
            for quote in quotes
        }
        fresh_quotes = [quote for quote in quotes if ages[id(quote)] <= FRESHNESS_SECONDS]
        usable_quotes = [
            quote
            for quote in quotes
            if (quote.exchange_id, quote.symbol) in connected_quotes
            or ages[id(quote)] <= FRESHNESS_SECONDS
        ]
        selection_quotes = usable_quotes or fresh_quotes or quotes
        known_fee_quotes = [quote for quote in selection_quotes if quote.exchange_id in fees]
        best_sell_pool = known_fee_quotes or selection_quotes
        best_sell = max(
            best_sell_pool,
            key=lambda quote: quote.bid * (1.0 - fees.get(quote.exchange_id, 0.0)),
        )
        best_sell_fee = fees.get(best_sell.exchange_id)
        for quote in sorted(quotes, key=lambda item: item.exchange_id):
            age_seconds = ages[id(quote)]
            if quote.exchange_id == best_sell.exchange_id:
                gross = 0.0
                net = 0.0
                direction = "Best sell market"
            else:
                gross = best_sell.bid / quote.ask - 1.0 if quote.ask > 0 else None
                buy_fee = fees.get(quote.exchange_id)
                net = (
                    _net_edge(quote.ask, best_sell.bid, buy_fee, best_sell_fee)
                    if gross is not None and buy_fee is not None and best_sell_fee is not None
                    else None
                )
                direction = (
                    f"Buy {SUPPORTED_EXCHANGES.get(quote.exchange_id, quote.exchange_id)} → "
                    f"sell {SUPPORTED_EXCHANGES.get(best_sell.exchange_id, best_sell.exchange_id)}"
                )
            rows.append(
                {
                    "symbol": symbol,
                    "exchange": SUPPORTED_EXCHANGES.get(quote.exchange_id, quote.exchange_id),
                    "exchange_id": quote.exchange_id,
                    "market_type": EXCHANGE_TYPES.get(quote.exchange_id, "centralized"),
                    "direction": direction,
                    "gross_pct": gross * 100.0 if gross is not None else None,
                    "net_pct": net * 100.0 if net is not None else None,
                    "age_seconds": age_seconds,
                    "fresh": age_seconds <= FRESHNESS_SECONDS,
                    "usable": (quote.exchange_id, quote.symbol) in connected_quotes
                    or age_seconds <= FRESHNESS_SECONDS,
                    "best_sell": SUPPORTED_EXCHANGES.get(
                        best_sell.exchange_id, best_sell.exchange_id
                    ),
                }
            )
    return sorted(rows, key=lambda row: (row["symbol"], row["exchange"]))


def _dex_discrepancy_rows(
    markets: list[DexMarketSnapshot],
    centralized_quotes: list[CryptoQuoteSnapshot],
) -> list[dict[str, Any]]:
    """Compare pool prices with a matching CEX midpoint and same-mint pool median."""
    by_mint: dict[str, list[tuple[DexMarketSnapshot, float, str]]] = defaultdict(list)
    quote_midpoints: dict[str, float] = {}
    for quote in centralized_quotes:
        if quote.bid > 0 and quote.ask > 0:
            base, quote_symbol = quote.symbol.split("/", 1)
            quote_midpoints[base.upper()] = (quote.bid + quote.ask) / 2
            quote_midpoints.setdefault(quote_symbol.upper(), 1.0)
    for market in markets:
        if market.price_usd is not None and market.price_usd > 0:
            by_mint[market.base_mint].append((market, market.price_usd, market.base_symbol))
        if market.quote_price_usd is not None and market.quote_price_usd > 0:
            by_mint[market.quote_mint].append((market, market.quote_price_usd, market.quote_symbol))
    rows = []
    for mint, observations in by_mint.items():
        if not observations:
            continue
        median = sorted(item[1] for item in observations)[len(observations) // 2]
        symbol = observations[0][2]
        if not quote_midpoints.get(symbol.upper()):
            for pool, price, symbol in observations:
                rows.append({"base_mint": mint, "token": symbol, "dex_id": pool.dex_id,
                             "price_usd": price, "comparison": "dex-pool median",
                             "discrepancy_pct": (price / median - 1) * 100 if median else None})
        for pool, price, symbol in observations:
            cex_mid = quote_midpoints.get(symbol.upper())
            if cex_mid:
                rows.append(
                    {
                        "base_mint": mint,
                        "token": symbol,
                        "dex_id": pool.dex_id,
                        "price_usd": price,
                        "comparison": "pool vs centralized midpoint",
                        "discrepancy_pct": (price / cex_mid - 1) * 100,
                    }
                )
    return sorted(rows, key=lambda row: abs(row.get("discrepancy_pct") or 0), reverse=True)


def _dex_opportunity_rows(markets: list[DexMarketSnapshot]) -> list[dict[str, Any]]:
    """Build indicative cross-pool spreads for the same token pair."""
    grouped: dict[tuple[str, str], list[DexMarketSnapshot]] = defaultdict(list)
    for market in markets:
        if market.price_usd is not None and market.price_usd > 0:
            grouped[tuple(sorted((market.base_mint, market.quote_mint)))].append(market)
    rows = []
    for pools in grouped.values():
        if len(pools) < 2:
            continue
        for buy in pools:
            for sell in pools:
                if buy is sell:
                    continue
                buy_price, sell_price = buy.price_usd, sell.price_usd
                if not buy_price or not sell_price or buy_price <= 0:
                    continue
                gross = (sell_price / buy_price - 1) * 100
                if gross <= 0:
                    continue
                buy_fee = buy.pool_fee_bps
                sell_fee = sell.pool_fee_bps
                complete = buy_fee is not None and sell_fee is not None
                net = (
                    (
                        (sell_price / buy_price) * (1 - buy_fee / 10_000) * (1 - sell_fee / 10_000)
                        - 1
                    )
                    * 100
                    if complete
                    else None
                )
                rows.append(
                    {
                        "token": buy.base_symbol,
                        "buy_dex_id": buy.dex_id,
                        "sell_dex_id": sell.dex_id,
                        "gross_spread_pct": gross,
                        "indicative_net_spread_pct": net,
                        "fee_data_complete": complete,
                        "buy_fee_bps": buy_fee,
                        "sell_fee_bps": sell_fee,
                        "buy_fee_source": buy.pool_fee_source,
                        "sell_fee_source": sell.pool_fee_source,
                        "confidence": "medium" if complete else "low",
                    }
                )
    return sorted(
        rows,
        key=lambda row: (
            row["indicative_net_spread_pct"]
            if row["indicative_net_spread_pct"] is not None
            else row["gross_spread_pct"]
        ),
        reverse=True,
    )


def _serialize_quotes(snapshots: list[CryptoQuoteSnapshot]) -> list[dict[str, Any]]:
    return [
        {
            "exchange_id": snapshot.exchange_id,
            "symbol": snapshot.symbol,
            "timestamp": snapshot.timestamp.isoformat(),
            "bid": snapshot.bid,
            "ask": snapshot.ask,
            "bid_size": snapshot.bid_size,
            "ask_size": snapshot.ask_size,
            "quote_currency": snapshot.quote_currency,
            "received_at": snapshot.received_at.isoformat()
            if snapshot.received_at is not None
            else None,
        }
        for snapshot in snapshots
    ]


def _deserialize_quotes(rows: list[dict[str, Any]]) -> list[CryptoQuoteSnapshot]:
    return [
        CryptoQuoteSnapshot(
            row["exchange_id"],
            row["symbol"],
            pd.Timestamp(row["timestamp"]),
            float(row["bid"]),
            float(row["ask"]),
            float(row.get("bid_size", 0.0)),
            float(row.get("ask_size", 0.0)),
            row.get("quote_currency", row["symbol"].split("/", 1)[1]),
            pd.Timestamp(row["received_at"]) if row.get("received_at") else None,
        )
        for row in rows
    ]


class _DashboardState:
    def __init__(self, *, centralized_enabled: bool = True) -> None:
        self.centralized_enabled = centralized_enabled
        self.exchanges = list(SUPPORTED_EXCHANGES)
        self.manager = CryptoWebSocketManager()
        self.available_exchanges: list[str] = []
        self.symbols: list[str] = []
        self.symbol_exchanges: dict[str, list[str]] = {}
        self.fees: dict[str, float] = {}
        self.discovery_errors: list[dict[str, str]] = []
        self.fee_errors: list[dict[str, str]] = []
        self.initialized = False
        self._init_lock = Lock()
        self.redis_store = RedisQuoteStore()
        self.publisher_task: asyncio.Task[None] | None = None
        self._full_payload: dict[str, Any] | None = None
        self._full_payload_at = 0.0
        self._visible_cache_key: tuple[str, ...] | None = None
        self._visible_cache_payload: dict[str, Any] | None = None
        self._visible_cache_at = 0.0
        self._last_redis_write_ms: float | None = None
        self._last_redis_read_ms: float | None = None
        self._last_payload_build_ms: float | None = None
        self._websocket_loop: asyncio.AbstractEventLoop | None = None
        self._websocket_clients: set[asyncio.Queue[Any]] = set()
        self._websocket_pending_markets: dict[asyncio.Queue[Any], dict[str, dict[str, Any]]] = {}
        self._websocket_pending_routes: dict[asyncio.Queue[Any], dict[str, dict[str, Any]]] = {}
        self._websocket_pending_account_status: dict[asyncio.Queue[Any], dict[str, dict[str, Any]]] = {}
        self._websocket_pending_route_stats: set[asyncio.Queue[Any]] = set()
        self._auto_simulation_queue: thread_queue.PriorityQueue[tuple[int, int, str, tuple[Any, ...]]] | None = None
        self._auto_simulation_task: threading.Thread | None = None
        self._auto_simulation_signatures: dict[str, tuple[Any, ...]] = {}
        self._latest_execution_candidates: tuple[dict[str, Any], ...] = ()
        self._auto_simulation_queued: set[str] = set()
        self._auto_route_enqueued_at: dict[str, float] = {}
        self._auto_route_retry_after: dict[str, float] = {}
        self._auto_route_retry_handles: dict[str, asyncio.TimerHandle] = {}
        self._last_simulation_started_at = 0.0
        self._simulation_route_started_at: dict[str, float] = {}
        self._auto_execution_busy = False
        self._auto_execution_shutdown = threading.Event()
        self._auto_queue_lock = threading.RLock()
        self._last_auto_route_scan_log_at = 0.0
        self._auto_route_scan_stats: dict[str, Any] = {
            "scanned_at": None,
            "dashboard_routes": 0,
            "wsol_cycles": 0,
            "profitable_after_fees": 0,
            "above_minimum_profit": 0,
            "supported_route_shapes": 0,
            "would_attempt_if_enabled": 0,
            "execution_enabled": False,
            "best_route_id": None,
            "best_estimated_net_profit_lamports": None,
        }
        self._auto_route_scan_totals: dict[str, Any] = {
            "positive_after_priority_fee": 0,
            "wsol_cycles": 0,
            "all_in_quotes": 0,
            "positive_after_fees": 0,
            "above_minimum_profit": 0,
            "supported_route_shapes": 0,
            "would_queue_if_enabled": 0,
            "drop_not_wsol_cycle": 0,
            "drop_stale_route_result": 0,
            "drop_no_all_in_quote": 0,
            "all_in_unavailable_reasons": {},
            "drop_no_positive_all_in_trade": 0,
            "drop_missing_net_fee_data": 0,
            "drop_below_profit_minimum": 0,
            "drop_unsupported_route_shape": 0,
        }
        self._route_estimate_events_received = 0
        self._last_route_estimate_event_at: str | None = None
        cluster = solana_cluster()
        auto_prefix = "SOLANA_MAINNET_AUTO" if cluster == "mainnet-beta" else "SOLANA_DEVNET_AUTO"
        self.auto_min_profit_fee_multiple = _positive_float_env(
            f"{auto_prefix}_MIN_NET_PROFIT_FEE_MULTIPLE", 2.0
        )
        self.auto_max_input_lamports = _sol_env_lamports(
            f"{auto_prefix}_MAX_INPUT_SOL", "0.01" if cluster == "mainnet-beta" else "1"
        )
        self.auto_min_interval_seconds = _nonnegative_int_env(
            f"{auto_prefix}_MIN_INTERVAL_SECONDS", 60
        )
        self.auto_route_cooldown_seconds = _nonnegative_int_env(
            f"{auto_prefix}_ROUTE_COOLDOWN_SECONDS", 300
        )
        self.auto_max_priority_fee_age_seconds = max(
            15.0,
            _positive_float_env("SOLANA_NETWORK_FEE_CACHE_SECONDS", 14_400.0),
        )
        self.auto_max_ata_rent_per_trade_lamports = _sol_env_lamports(
            f"{auto_prefix}_MAX_ATA_RENT_PER_TRADE_SOL", "0.01"
        )
        executor_program_id = solana_route_executor_program_id()
        execute_env = f"{auto_prefix}_EXECUTE"
        default_auto_execute = False
        requested_auto_execute = _env_flag(
            execute_env, default=default_auto_execute
        )
        self.auto_execute_enabled = (
            requested_auto_execute and bool(executor_program_id)
        )
        self.auto_execute_available = bool(executor_program_id)
        if requested_auto_execute and not executor_program_id:
            logger.error(
                "Automatic route submission is disabled: "
                "cluster-specific route executor program ID is not configured"
            )
        ledger_path = Path(os.getenv(
            f"{auto_prefix}_EXECUTION_LEDGER_PATH",
            f"data/solana_{cluster.replace('-', '_')}_auto_executions.sqlite3",
        ))
        self.auto_execution_ledger: _AutoExecutionLedger | None = _AutoExecutionLedger(ledger_path)
        self._auto_ledger_reconcile_lock = Lock()
        self._auto_ledger_reconcile_last_started = 0.0
        self.manager.event_callback = self.notify_websocket_clients
        configured_chain = os.getenv("CHAIN_PROVIDER", "solana").strip().lower()
        if configured_chain == "base":
            self._default_chain_provider = get_provider(
                "base",
                rpc_url=os.getenv("BASE_EVM_RPC_URL"),
                timeout=float(os.getenv("EVM_RPC_TIMEOUT", "15")),
                from_block=int(os.getenv("EVM_DISCOVERY_FROM_BLOCK", "0")) or None,
                max_blocks=int(os.getenv("EVM_DISCOVERY_MAX_BLOCKS", "20000")),
                log_block_chunk=int(os.getenv("EVM_LOG_BLOCK_CHUNK", "2000")),
                refresh_interval=float(os.getenv("EVM_REFRESH_SECONDS", "5")),
                event_callback=self.notify_websocket_clients,
            )
            self.dex_monitor = None
        elif configured_chain == "solana":
            ws_urls = solana_websocket_rpc_urls()
            try:
                provider_config = json.loads(os.getenv("SOLANA_WS_PROVIDER_CONFIG", "{}"))
                if not isinstance(provider_config, dict):
                    raise ValueError("must be a JSON object keyed by provider hostname")
            except (json.JSONDecodeError, ValueError) as exc:
                logger.warning("Ignoring invalid SOLANA_WS_PROVIDER_CONFIG: %s", exc)
                provider_config = {}
            self._default_chain_provider = get_provider(
                "solana",
                monitor=SolanaDexMarketMonitor(
                    catalog=SolanaDexCatalog(),
                    websocket_url=ws_urls[0],
                    websocket_urls=ws_urls,
                    websocket_provider_config=provider_config,
                    refresh_interval=float(os.getenv("SOLANA_DEX_REFRESH_SECONDS", "5")),
                    rpc_discovery_enabled=False,
                    route_calculations_enabled=True,
                    route_base_mints={WRAPPED_SOL_MINT},
                    route_graph_max_depth=_route_hops_env(),
                    event_callback=self.notify_websocket_clients,
                ),
            )
            self.dex_monitor = self._default_chain_provider.monitor
            self.dex_monitor.set_route_max_trade_input(self.auto_max_input_lamports)
            try:
                configured_wallet = str(_load_solana_signer_keypair().pubkey())
            except (ImportError, ValueError):
                configured_wallet = None
            self.dex_monitor.set_route_wallet_accounts(configured_wallet)
        else:
            raise ValueError(f"Unsupported CHAIN_PROVIDER: {configured_chain}")
        self._request_chain_provider = ContextVar(f"chain_provider_{id(self)}", default=None)
        self.chain_providers = {self._default_chain_provider.chain_id: self._default_chain_provider}
        self.dex_task: asyncio.Task[None] | None = None
        if self.auto_execute_enabled:
            logger.warning(
                "Automatic route execution is ENABLED on %s: "
                "min_net_profit_fee_multiple=%.3fx "
                "max_ata_rent_per_trade=%.9f SOL",
                cluster,
                self.auto_min_profit_fee_multiple,
                self.auto_max_ata_rent_per_trade_lamports / 1_000_000_000,
            )
        else:
            logger.info("Automatic route execution is disabled")

    @property
    def chain_provider(self):
        selected = getattr(self, "_request_chain_provider", None)
        return (selected.get() if selected else None) or self._default_chain_provider

    def notify_websocket_clients(self, event: dict[str, Any] | None = None) -> None:
        """Wake browser feeds from socket or quote events, including worker threads."""
        loop = self._websocket_loop
        if loop is not None and loop.is_running():
            try:
                loop.call_soon_threadsafe(self._wake_websocket_clients, event)
            except RuntimeError:
                pass

    def _wake_websocket_clients(self, event: dict[str, Any] | None = None) -> None:
        if event is None:
            # Payload-free callbacks carry no incremental data. In particular,
            # do not turn them into a full dashboard snapshot for every client.
            return
        elif event.get("type") == "route_estimates":
            self._route_estimate_events_received += 1
            self._last_route_estimate_event_at = datetime.now(timezone.utc).isoformat()
            candidates = tuple(event.get("execution_funnel_candidates", ()))
            self._accumulate_execution_funnel(candidates)
            if self.auto_execute_enabled:
                # Route refreshes with no dirty rows emit an empty candidate
                # batch. Preserve the last known candidates in that case;
                # replace/remove only routes explicitly updated by this event.
                latest_by_id = {
                    route.get("route_id"): route
                    for route in self._latest_execution_candidates
                    if route.get("route_id")
                }
                updated_ids = {
                    route.get("route_id")
                    for route in event.get("routes", ())
                    if route.get("route_id")
                }
                for route_id in updated_ids:
                    latest_by_id.pop(route_id, None)
                for route in candidates:
                    route_id = route.get("route_id")
                    if route_id:
                        latest_by_id[route_id] = route
                self._latest_execution_candidates = list(latest_by_id.values())
                # A route update only invalidates that route's queued item.
                # Routes absent from this incremental event are unchanged and
                # must remain queued.
                candidate_ids = {
                    route.get("route_id") for route in candidates
                    if route.get("route_id")
                }
                self._prune_auto_execution_queue(updated_ids - candidate_ids)
                routes = self._latest_execution_candidates
            else:
                routes = event.get("routes", ())
            if routes:
                self._queue_profitable_route_simulations(routes)
        elif event.get("type") == "account_subscription_status":
            statuses = event.get("account_subscription_status")
            if not isinstance(statuses, dict):
                pool = event.get("pool")
                statuses = ({
                    pool: {
                        "live": bool(event.get("live")),
                        "quote_blocker": event.get("quote_blocker"),
                    }
                } if pool else {})
            if not statuses:
                return
            for queue in tuple(self._websocket_clients):
                self._websocket_pending_account_status.setdefault(queue, {}).update(statuses)
        for queue in tuple(self._websocket_clients):
            if event.get("type") == "route_estimates":
                self._websocket_pending_route_stats.add(queue)
                pending_routes = self._websocket_pending_routes[queue]
                for route in event.get("routes", ()):
                    route_id = route.get("route_id")
                    if route_id:
                        pending_routes[route_id] = route
            else:
                market = event.get("market") or {}
                market_id = market.get("market_id")
                if market_id:
                    pending = self._websocket_pending_markets[queue]
                    pending[market_id] = {
                        "market": market,
                    }
            if queue.empty():
                queue.put_nowait(None)

    def _accumulate_execution_funnel(self, candidates: Any) -> None:
        """Count each positive-after-priority evaluation through executor queue gates."""
        supported_kinds = {
            "pumpswap:cpmm",
            "raydium:cpmm",
            "raydium:clmm",
            "meteora:dlmm",
            "meteora:dynamic_amm",
            "meteora:dynamic_bonding_curve",
        }
        candidates = tuple(candidates or ())
        if not candidates:
            return
        for route in candidates:
            totals = self._auto_route_scan_totals
            totals["positive_after_priority_fee"] += 1
            # A stale result was not published as a current quote and cannot
            # be queued. Keep the displayed funnel aligned with queue gates.
            if route.get("stale"):
                totals["drop_stale_route_result"] += 1
                reason = str(route.get("all_in_unavailable_reason") or "route result became stale during evaluation")
                reasons = totals["all_in_unavailable_reasons"]
                reasons[reason] = reasons.get(reason, 0) + 1
                continue

            if route.get("start_mint") != WRAPPED_SOL_MINT or route.get("end_mint") != WRAPPED_SOL_MINT:
                totals["drop_not_wsol_cycle"] += 1
                continue
            totals["wsol_cycles"] += 1

            profit_raw = int(route.get("profit_raw") or 0)
            if profit_raw <= 0:
                totals["drop_no_positive_all_in_trade"] += 1
                continue
            if (
                route.get("network_fee_lamports") is None
                or route.get("network_costs_excluded")
            ):
                totals["drop_missing_net_fee_data"] += 1
                continue
            totals["positive_after_fees"] += 1

            minimum_profit = math.ceil(
                int(route["network_fee_lamports"]) * self.auto_min_profit_fee_multiple
            )
            if profit_raw < minimum_profit:
                totals["drop_below_profit_minimum"] += 1
                continue
            totals["above_minimum_profit"] += 1

            legs = route.get("legs") or ()
            supported = 2 <= len(legs) <= 4 and all(
                f"{str(leg.get('dex_id') or '').lower()}:{str(leg.get('kind') or '').lower()}"
                in supported_kinds
                for leg in legs
            )
            if not supported:
                totals["drop_unsupported_route_shape"] += 1
                continue
            totals["supported_route_shapes"] += 1
        # Full snapshots cache these counters, which update independently of
        # whether the browser received a changed route row.
        self._full_payload = None
        self._visible_cache_payload = None

    def _queue_profitable_route_simulations(
        self, routes: Any, *, queue_candidates: bool = True
    ) -> None:
        queue = self._auto_simulation_queue
        supported_kinds = {
            "pumpswap:cpmm",
            "raydium:cpmm",
            "raydium:clmm",
            "meteora:dlmm",
            "meteora:dynamic_amm",
            "meteora:dynamic_bonding_curve",
        }
        routes = tuple(routes)
        current = [
            route
            for route in routes
            if not route.get("stale")
            and route.get("start_mint") == WRAPPED_SOL_MINT
            and route.get("end_mint") == WRAPPED_SOL_MINT
        ]
        profitable = [route for route in current if int(route.get("profit_raw") or 0) > 0]
        above_minimum = [
            route
            for route in profitable
            if route.get("network_fee_lamports") is not None
            and not route.get("network_costs_excluded")
            and int(route.get("profit_raw") or 0) >= math.ceil(
                int(route["network_fee_lamports"]) * self.auto_min_profit_fee_multiple
            )
        ]
        supported_shapes = [
            route
            for route in above_minimum
            if 2 <= len(route.get("legs") or ()) <= 4
            and all(
                f"{str(leg.get('dex_id') or '').lower()}:{str(leg.get('kind') or '').lower()}"
                in supported_kinds
                for leg in route.get("legs") or ()
            )
        ]
        # In one evaluation batch, routes that use the same pools except at
        # one hop are alternatives for that hop. Only queue the best estimated
        # return from each connected set of such alternatives.
        route_pool_sequences = [
            tuple(route.get("pool_addresses") or ()) for route in supported_shapes
        ]
        parents = list(range(len(supported_shapes)))

        def find_group(index: int) -> int:
            while parents[index] != index:
                parents[index] = parents[parents[index]]
                index = parents[index]
            return index

        for left in range(len(supported_shapes)):
            left_pools = route_pool_sequences[left]
            if not left_pools:
                continue
            for right in range(left + 1, len(supported_shapes)):
                right_pools = route_pool_sequences[right]
                if len(left_pools) != len(right_pools):
                    continue
                if sum(a != b for a, b in zip(left_pools, right_pools)) != 1:
                    continue
                left_root, right_root = find_group(left), find_group(right)
                if left_root != right_root:
                    parents[right_root] = left_root

        best_by_group: dict[int, Any] = {}
        for index, route in enumerate(supported_shapes):
            root = find_group(index)
            previous = best_by_group.get(root)
            rank = (
                int(route.get("profit_raw") or 0),
                float(route.get("return_bps") or 0),
            )
            previous_rank = (
                int(previous.get("profit_raw") or 0),
                float(previous.get("return_bps") or 0),
            ) if previous is not None else None
            if previous is None or rank > previous_rank:
                best_by_group[root] = route
        selected_route_ids = {
            route.get("route_id") for route in best_by_group.values()
        }
        supported_shapes = [
            route for route in supported_shapes
            if route.get("route_id") in selected_route_ids
        ]
        would_execute_ids = {
            route.get("route_id") for route in supported_shapes if route.get("route_id")
        }
        if queue is None:
            for route in supported_shapes:
                logger.warning(
                    "Automatic route not queued: route=%s reason=worker queue is not initialized",
                    route.get("route_id") or "missing",
                )
            return
        if self.auto_execute_enabled and self._auto_execution_shutdown.is_set():
            for route in supported_shapes:
                logger.warning(
                    "Automatic route not queued: route=%s reason=execution is shutting down",
                    route.get("route_id") or "missing",
                )
            return
        best = max(
            supported_shapes,
            key=lambda route: int(route.get("profit_raw") or 0),
            default=None,
        )
        now_monotonic = monotonic()
        self._auto_route_scan_stats = {
            "scanned_at": datetime.now(timezone.utc).isoformat(),
            "dashboard_routes": len(routes),
            "wsol_cycles": len(current),
            "profitable_after_fees": len(profitable),
            "above_minimum_profit": len(above_minimum),
            "supported_route_shapes": len(supported_shapes),
            # Counts successful queue insertions, not routes that merely pass
            # the static eligibility checks above.
            "would_attempt_if_enabled": 0,
            "execution_enabled": self.auto_execute_enabled,
            "best_route_id": best.get("route_id") if best else None,
            "best_estimated_net_profit_lamports": (
                int(best.get("profit_raw") or 0) if best else None
            ),
        }
        if now_monotonic - self._last_auto_route_scan_log_at >= 60.0:
            self._last_auto_route_scan_log_at = now_monotonic
            logger.info(
                "Route execution preflight: dashboard_routes=%d wsol_cycles=%d "
                "profitable_after_fees=%d above_minimum=%d executor_route_shapes=%d "
                "best_route=%s best_net_profit=%.9f SOL",
                len(routes),
                len(current),
                len(profitable),
                len(above_minimum),
                len(supported_shapes),
                best.get("route_id") if best else "none",
                int(best.get("profit_raw") or 0) / 1_000_000_000 if best else 0.0,
            )
        if not queue_candidates:
            for route in supported_shapes:
                logger.warning(
                    "Automatic route not queued: route=%s reason=queue insertion disabled for this call",
                    route.get("route_id") or "missing",
                )
            return
        execution_candidates: list[tuple[int, str, tuple[Any, ...]]] = []
        now_monotonic = monotonic()
        for route in routes:
            route_id = route.get("route_id")
            # Keep background simulations in lockstep with the funnel's
            # execution eligibility. A simulation is useful only for a route
            # that would pass the same static gates if execution were enabled.
            if not route_id or route_id not in would_execute_ids:
                if route_id:
                    # An updated route can remain in the candidate batch while
                    # losing profitability or another execution requirement.
                    # Remove its old waiting item so stale economics cannot run.
                    self._remove_queued_auto_route(
                        route_id, reason="updated evaluation no longer meets execution eligibility"
                    )
                    self._auto_simulation_signatures.pop(route_id, None)
                elif route in supported_shapes:
                    logger.warning(
                        "Automatic route not queued: route_id=missing reason=eligible route has no route ID"
                    )
                continue
            retry_after = self._auto_route_retry_after.get(route_id)
            if retry_after is not None:
                if now_monotonic < retry_after:
                    logger.warning(
                        "Automatic route not queued: route=%s reason=retry cooldown remaining_seconds=%.1f",
                        route_id,
                        retry_after - now_monotonic,
                    )
                    continue
                self._auto_route_retry_after.pop(route_id, None)
            profit_raw = int(route.get("profit_raw") or 0)
            if profit_raw <= 0:
                self._auto_simulation_signatures.pop(route_id, None)
                continue
            legs = route.get("legs") or ()
            if not legs or any(
                f"{str(leg.get('dex_id') or '').lower()}:{str(leg.get('kind') or '').lower()}"
                not in supported_kinds
                for leg in legs
            ):
                logger.warning(
                    "Automatic route not queued: route=%s reason=queue candidate has invalid legs swap_count=%d",
                    route_id,
                    len(legs),
                )
                continue
            signature = (
                tuple(route.get("pool_addresses") or ()),
                route.get("amount_in_raw"),
                route.get("amount_out_raw"),
                route.get("profit_raw"),
                route.get("network_fee_lamports"),
                tuple((leg.get("pool_address"), leg.get("slot")) for leg in legs),
            )
            if self._auto_simulation_signatures.get(route_id) == signature:
                logger.warning(
                    "Automatic route not queued: route=%s reason=unchanged quote already processed",
                    route_id,
                )
                continue
            if route_id in self._auto_simulation_queued:
                # A queued route may have a newer, more profitable quote. Move
                # its waiting entry to the new priority; leave in-flight work
                # alone because it is no longer present in the queue.
                if not self._remove_queued_auto_route(
                    route_id, reason="replacing queued quote with updated quote"
                ):
                    logger.warning(
                        "Automatic route not queued: route=%s reason=already queued or in flight",
                        route_id,
                    )
                    continue
            return_bps = int(route.get("return_bps") or 0)
            if self.auto_execute_enabled:
                execution_candidates.append((return_bps, profit_raw, route_id, signature))
                continue
            if not self._enqueue_priority_route(
                queue, return_bps, profit_raw, route_id, signature
            ):
                logger.warning(
                    "Automatic route simulation queue is full; skipped route %s", route_id
                )
                continue
            logger.warning(
                "Automatic route simulation queued: route=%s return_bps=%d estimated_net_profit_lamports=%d",
                route_id,
                return_bps,
                profit_raw,
            )
            self._auto_route_scan_stats["would_attempt_if_enabled"] = (
                int(self._auto_route_scan_stats.get("would_attempt_if_enabled") or 0) + 1
            )
            self._auto_route_scan_totals["would_queue_if_enabled"] += 1
        if self.auto_execute_enabled and execution_candidates:
            for return_bps, profit_raw, route_id, signature in sorted(execution_candidates):
                if not self._enqueue_priority_route(
                    queue, return_bps, profit_raw, route_id, signature
                ):
                    logger.warning(
                        "Automatic route execution not queued: route=%s reason=queue rejected candidate",
                        route_id,
                    )
                    continue
                logger.warning(
                    "Automatic route execution queued: route=%s return_bps=%d estimated_net_profit_lamports=%d",
                    route_id,
                    return_bps,
                    profit_raw,
                )
                self._auto_route_scan_stats["would_attempt_if_enabled"] = (
                    int(self._auto_route_scan_stats.get("would_attempt_if_enabled") or 0) + 1
                )
                self._auto_route_scan_totals["would_queue_if_enabled"] += 1
                # Queue every eligible candidate. The worker executes serially;
                # busy state must not discard routes that passed the funnel.

    def _enqueue_priority_route(
        self,
        queue: thread_queue.PriorityQueue,
        return_bps: int,
        profit_raw: int,
        route_id: str,
        signature: tuple[Any, ...],
    ) -> bool:
        """Queue highest absolute-profit routes first, evicting the lowest when full."""
        item = (-int(profit_raw), -int(return_bps), route_id, signature)
        try:
            queue.put_nowait(item)
        except thread_queue.Full:
            items = queue._queue
            if not items:
                logger.warning(
                    "Automatic route queue insertion failed: route=%s reason=queue full with no evictable item",
                    route_id,
                )
                return False
            worst_index = max(
                range(len(items)),
                key=lambda index: items[index][:3],
            )
            worst = items[worst_index]
            if item[:3] >= worst[:3]:
                logger.warning(
                    "Automatic route queue insertion failed: route=%s reason=queue full and candidate priority did not exceed queued route=%s",
                    route_id,
                    worst[2],
                )
                return False
            items.pop(worst_index)
            heapq.heapify(items)
            queue.task_done()
            evicted_route_id = worst[2]
            self._auto_simulation_queued.discard(evicted_route_id)
            self._auto_simulation_signatures.pop(evicted_route_id, None)
            logger.warning(
                "Automatic route queue entry removed: route=%s reason=higher-priority candidate %s displaced it",
                evicted_route_id,
                route_id,
            )
            queue.put_nowait(item)
            logger.warning(
                "Automatic route queue reprioritized: added=%s estimated_net_profit_lamports=%d displaced=%s estimated_net_profit_lamports=%d",
                route_id,
                profit_raw,
                evicted_route_id,
                -worst[0],
            )
        self._auto_simulation_queued.add(route_id)
        self._auto_route_enqueued_at[route_id] = monotonic()
        self._auto_simulation_signatures[route_id] = signature
        return True

    def _remove_queued_auto_route(self, route_id: str, *, reason: str) -> bool:
        """Remove a waiting route so its updated quote can be reprioritized."""
        queue = self._auto_simulation_queue
        if queue is None:
            return False
        items = queue._queue
        for index, item in enumerate(items):
            if item[2] == route_id:
                items.pop(index)
                heapq.heapify(items)
                queue.task_done()
                self._auto_simulation_queued.discard(route_id)
                self._auto_simulation_signatures.pop(route_id, None)
                logger.warning(
                    "Automatic route queue entry removed: route=%s reason=%s", route_id, reason
                )
                return True
        return False

    def _prune_auto_execution_queue(self, invalidated_route_ids: set[str]) -> None:
        """Drop queued routes whose own updated evaluation no longer qualifies."""
        queue = self._auto_simulation_queue
        if queue is None or not self.auto_execute_enabled or not invalidated_route_ids:
            return
        retained: list[tuple[int, int, str, tuple[Any, ...]]] = []
        while True:
            try:
                item = queue.get_nowait()
            except thread_queue.Empty:
                break
            route_id = item[2]
            queue.task_done()
            if route_id in invalidated_route_ids:
                self._auto_simulation_queued.discard(route_id)
                self._auto_simulation_signatures.pop(route_id, None)
                logger.warning(
                    "Automatic route queue entry removed: route=%s reason=route evaluation was invalidated",
                    route_id,
                )
            else:
                retained.append(item)
        for item in retained:
            queue.put_nowait(item)

    def _schedule_auto_route_retry(self, route_id: str) -> None:
        """Retry a failed route after its ledger cooldown, using current quotes."""
        if self._auto_execution_shutdown.is_set():
            return
        delay = max(5, self.auto_min_interval_seconds, self.auto_route_cooldown_seconds)
        self._auto_route_retry_after[route_id] = monotonic() + delay
        previous = self._auto_route_retry_handles.pop(route_id, None)
        if previous is not None:
            previous.cancel()

        def enqueue_latest() -> None:
            self._auto_route_retry_handles.pop(route_id, None)
            self._auto_route_retry_after.pop(route_id, None)
            if not self._auto_execution_shutdown.is_set():
                self._queue_profitable_route_simulations(self._latest_execution_candidates)

        loop = self._websocket_loop
        if loop is None or loop.is_closed():
            return
        def schedule_retry() -> None:
            self._auto_route_retry_handles[route_id] = loop.call_later(delay, enqueue_latest)
        loop.call_soon_threadsafe(schedule_retry)

    def auto_simulation_loop(self) -> None:
        queue = self._auto_simulation_queue
        if queue is None:
            logger.error("Automatic route execution worker failed to start: queue is not initialized")
            return
        logger.warning(
            "Automatic route execution worker started: enabled=%s queue_maxsize=%d",
            self.auto_execute_enabled,
            queue.maxsize,
        )
        while True:
            try:
                _negative_profit_raw, _negative_return_bps, route_id, _signature = queue.get(timeout=0.5)
            except thread_queue.Empty:
                if self._auto_execution_shutdown.is_set():
                    return
                continue
            operation_started_at = monotonic()
            enqueued_at = self._auto_route_enqueued_at.pop(route_id, None)
            logger.warning(
                "Automatic route worker dequeued: route=%s queue_wait_ms=%.0f queue_depth=%d",
                route_id,
                (operation_started_at - enqueued_at) * 1000.0 if enqueued_at is not None else -1.0,
                queue.qsize(),
            )
            try:
                if self.auto_execute_enabled:
                    self._auto_execution_busy = True
                    logger.warning("Automatic route transaction attempt: route=%s", route_id)
                    result = self._auto_execute_route(route_id)
                    logger.warning(
                        "Automatic route transaction confirmed: route=%s signature=%s "
                        "input=%.9f SOL quoted_output=%.9f SOL estimated_net_profit=%.9f SOL "
                        "account_rent=%.9f SOL units=%s",
                        route_id,
                        result.get("signature"),
                        int(result.get("amount_in_raw") or 0) / 1_000_000_000,
                        int(result.get("amount_out_raw") or 0) / 1_000_000_000,
                        int(result.get("estimated_net_profit_lamports") or 0) / 1_000_000_000,
                        int(result.get("account_rent_lamports") or 0) / 1_000_000_000,
                        result.get("compute_units_estimated"),
                    )
                    closed_accounts = result.get("closed_route_accounts") or ()
                    if closed_accounts:
                        logger.warning(
                            "Automatic route cleanup confirmed: route=%s accounts=%d "
                            "rent_reclaimed=%.9f SOL cleanup_signature=%s",
                            route_id,
                            len(closed_accounts),
                            int(result.get("rent_reclaimed_lamports") or 0) / 1_000_000_000,
                            result.get("cleanup_signature"),
                        )
                    if result.get("skipped_route_account_count"):
                        logger.warning(
                            "Automatic route cleanup left accounts open because they "
                            "could not be safely closed: "
                            "route=%s accounts=%d",
                            route_id,
                            result["skipped_route_account_count"],
                        )
                else:
                    logger.warning("Automatic route simulation started: route=%s", route_id)
                    result = self._auto_execute_route(route_id, simulate_only=True)
                    if result.get("simulated"):
                        logger.warning(
                            "Automatic route simulation completed: route=%s elapsed_ms=%.0f "
                            "simulated_wsol_output=%s SOL units=%s",
                            route_id,
                            (monotonic() - operation_started_at) * 1000.0,
                            (
                                f"{int(result['simulated_final_wsol_balance_raw']) / 1_000_000_000:.9f}"
                                if result.get("simulated_final_wsol_balance_raw") is not None
                                else "unavailable"
                            ),
                            result.get("units_consumed"),
                        )
            except _AutoExecutionSkipped as exc:
                if self.auto_execute_enabled:
                    # Clearing the quote signature without a delay causes the
                    # same cooldown-blocked route to be queued in a tight loop.
                    self._auto_simulation_signatures.pop(route_id, None)
                    self._schedule_auto_route_retry(route_id)
                logger.warning(
                    "Automatic route skipped: route=%s elapsed_ms=%.0f reason=%s",
                    route_id,
                    (monotonic() - operation_started_at) * 1000.0,
                    exc,
                )
            except Exception as exc:
                # The route can become stale after it is queued but before the
                # worker resolves its live transaction context. Allow the next
                # route estimate to enqueue it again, even when its economics
                # are unchanged.
                if self.auto_execute_enabled:
                    self._auto_simulation_signatures.pop(route_id, None)
                    self._schedule_auto_route_retry(route_id)
                action = "execution" if self.auto_execute_enabled else "simulation"
                logger.warning(
                    "Automatic route %s could not run: route=%s elapsed_ms=%.0f error=%s",
                    action,
                    route_id,
                    (monotonic() - operation_started_at) * 1000.0,
                    exc,
                )
            finally:
                self._auto_simulation_queued.discard(route_id)
                queue.task_done()
                if self.auto_execute_enabled:
                    self._auto_execution_busy = False
                    loop = self._websocket_loop
                    if loop is not None and not loop.is_closed():
                        loop.call_soon_threadsafe(
                            self._queue_profitable_route_simulations,
                            self._latest_execution_candidates,
                        )

    def _auto_execute_route(
        self, route_id: str, *, simulate_only: bool = False
    ) -> dict[str, Any]:
        route_started = perf_counter()
        if (not self.auto_execute_enabled and not simulate_only) or self.auto_execution_ledger is None:
            raise _AutoExecutionSkipped("automatic execution is disabled")
        if self._auto_execution_shutdown.is_set():
            raise _AutoExecutionSkipped("dashboard is shutting down")
        if not solana_route_executor_program_id():
            raise _AutoExecutionSkipped("active cluster route executor program ID is not configured")

        # Queue membership records that this route passed the execution
        # prefilter. Do not gate it on the moving dashboard candidate list:
        # fetch the monitor's current route, then refresh its capped quote
        # below before any transaction is built or sent.
        lookup_started = perf_counter()
        opportunity = self.dex_monitor.route_opportunity_snapshot(route_id)
        route_lookup_ms = (perf_counter() - lookup_started) * 1000.0
        logger.warning(
            "Automatic route precheck timing: route=%s stage=route_lookup elapsed_ms=%.1f found=%s",
            route_id, route_lookup_ms, opportunity is not None,
        )
        if opportunity is None:
            raise _AutoExecutionSkipped("route is no longer current")
        stage_started = perf_counter()
        if (
            opportunity.get("start_mint") != WRAPPED_SOL_MINT
            or opportunity.get("end_mint") != WRAPPED_SOL_MINT
        ):
            raise _AutoExecutionSkipped("route is not a wSOL cycle")
        input_amount_raw = int(opportunity.get("amount_in_raw") or 0)
        legs = opportunity.get("legs") or ()
        if not 2 <= len(legs) <= 4:
            raise _AutoExecutionSkipped(
                "route executor supports cycles with 2 to 4 swaps; "
                f"current_legs={len(legs)} "
                f"current_pools={len(opportunity.get('pool_addresses') or ())} "
                f"profit_raw={opportunity.get('profit_raw')} "
                f"return_bps={opportunity.get('return_bps')} "
                f"quote_stage={opportunity.get('_quote_stage', 'unknown')} "
                f"quote_search_skipped={opportunity.get('quote_search_skipped', 'unknown')} "
                f"all_in_available={opportunity.get('all_in_available', 'unknown')} "
                f"unavailable_reason={opportunity.get('all_in_unavailable_reason') or 'none'}"
            )
        logger.warning(
            "Automatic route precheck timing: route=%s stage=route_shape elapsed_ms=%.1f legs=%d pools=%d",
            route_id, (perf_counter() - stage_started) * 1000.0, len(legs),
            len(opportunity.get("pool_addresses") or ()),
        )
        pool_addresses = tuple(opportunity.get("pool_addresses") or ())
        if len(pool_addresses) != len(legs):
            raise _AutoExecutionSkipped("route pool list does not match its quote legs")
        context_started = perf_counter()
        transaction_context = self.dex_monitor.transaction_context_snapshot(pool_addresses)
        transaction_context_ms = (perf_counter() - context_started) * 1000.0
        logger.warning(
            "Automatic route precheck timing: route=%s stage=transaction_context elapsed_ms=%.1f",
            route_id, transaction_context_ms,
        )
        pool_states = transaction_context.get("pool_states") or {}
        if len(pool_states) != len(pool_addresses):
            raise _AutoExecutionSkipped("route pool state is unavailable")

        input_amount_raw = int(opportunity.get("amount_in_raw") or 0)
        maximum_input = int(opportunity.get("maximum_input_raw") or 0)
        if input_amount_raw <= 0 or maximum_input <= 0:
            raise _AutoExecutionSkipped("route has no positive executable quote size")
        if input_amount_raw > maximum_input or input_amount_raw > self.auto_max_input_lamports:
            raise _AutoExecutionSkipped("queued quote exceeds the current executable input cap")
        preflight_started = perf_counter()
        priority_fee_status = self.dex_monitor.recent_priority_fee_status(
            pool_addresses,
            max_age_seconds=self.auto_max_priority_fee_age_seconds,
        )
        priority_fee_microlamports = priority_fee_status.get(
            "micro_lamports_per_compute_unit"
        )
        priority_fee_age = priority_fee_status.get("age_seconds")
        if (
            not priority_fee_status.get("available")
            or priority_fee_microlamports is None
            or priority_fee_age is None
            or float(priority_fee_age) > self.auto_max_priority_fee_age_seconds
        ):
            if priority_fee_age is None:
                reason = "no priority-fee sample is cached for this route's pool set"
            elif float(priority_fee_age) > self.auto_max_priority_fee_age_seconds:
                reason = (
                    f"route-specific priority-fee sample is {float(priority_fee_age):.0f}s old; "
                    f"maximum is {self.auto_max_priority_fee_age_seconds}s"
                )
            elif priority_fee_microlamports is None:
                reason = "route-specific priority-fee sample is unavailable"
            else:
                reason = "route-specific priority-fee sample is unavailable"
            raise _AutoExecutionSkipped(reason)
        sized_output = int(opportunity.get("amount_out_raw") or 0)
        sized_network_fee = opportunity.get("network_fee_lamports")
        if sized_network_fee is None:
            raise _AutoExecutionSkipped("queued quote has no network-fee estimate")
        sized_net_profit = sized_output - input_amount_raw - int(sized_network_fee)
        minimum_profit_lamports = math.ceil(
            int(sized_network_fee) * self.auto_min_profit_fee_multiple
        )
        if sized_net_profit < minimum_profit_lamports:
            raise _AutoExecutionSkipped(
                "capped trade quote is below the configured net-profit minimum"
            )

        signer = _load_solana_signer_keypair()
        execution_id = None
        if simulate_only:
            now = time()
            if now - self._last_simulation_started_at < self.auto_min_interval_seconds:
                raise _AutoExecutionSkipped("minimum interval between simulations has not elapsed")
            last_route_simulation = self._simulation_route_started_at.get(route_id)
            if (
                last_route_simulation is not None
                and now - last_route_simulation < self.auto_route_cooldown_seconds
            ):
                raise _AutoExecutionSkipped("route simulation cooldown has not elapsed")
            limit_reason = self.auto_execution_ledger.check_available(
                route_id,
                min_interval_seconds=self.auto_min_interval_seconds,
                route_cooldown_seconds=self.auto_route_cooldown_seconds,
            )
            if limit_reason is None:
                self._last_simulation_started_at = now
                self._simulation_route_started_at[route_id] = now
        else:
            execution_id, limit_reason = self.auto_execution_ledger.reserve(
                route_id,
                input_amount_raw,
                min_interval_seconds=self.auto_min_interval_seconds,
                route_cooldown_seconds=self.auto_route_cooldown_seconds,
            )
        if limit_reason or (not simulate_only and execution_id is None):
            raise _AutoExecutionSkipped(limit_reason or "trade limit reached")
        preflight_ms = (perf_counter() - preflight_started) * 1000.0
        try:
            logger.warning(
                "Automatic route simulation worker-preparation timings: route=%s "
                "route_lookup_ms=%.0f transaction_context_ms=%.0f remaining_preflight_ms=%.0f "
                "worker_preparation_total_ms=%.0f",
                route_id, route_lookup_ms, transaction_context_ms, preflight_ms,
                (perf_counter() - route_started) * 1000.0,
            )
            result = self.dex_monitor.execute_route_transaction(
                route_id,
                payer_keypair=signer,
                input_amount_raw=input_amount_raw,
                slippage_bps=0,
                minimum_net_profit_lamports=minimum_profit_lamports,
                require_network_fee_estimate=True,
                max_account_rent_lamports=self.auto_max_ata_rent_per_trade_lamports,
                reserve_account_rent=(
                    (lambda rent: self._reserve_auto_account_rent(execution_id, rent))
                    if execution_id is not None else None
                ),
                abort_before_send=lambda: (
                    self._auto_execution_shutdown.is_set()
                    or (not simulate_only and not self.auto_execute_enabled)
                ),
                simulate_only=simulate_only,
                opportunity_snapshot=opportunity,
                transaction_context_snapshot=transaction_context,
                profit_floor_only=True,
            )
            logger.warning(
                "Automatic route simulation pre-RPC total: route=%s elapsed_ms=%.0f",
                route_id, (perf_counter() - route_started) * 1000.0,
            )
            if execution_id is not None:
                self.auto_execution_ledger.finish(execution_id, result=result)
                self.auto_execution_ledger.reconcile_chain_transactions(
                    solana_http_rpc_url(), str(signer.pubkey())
                )
        except Exception as exc:
            if execution_id is not None:
                self.auto_execution_ledger.fail(execution_id, str(exc))
            raise
        return result

    def _reserve_auto_account_rent(self, execution_id: int, rent_lamports: int) -> None:
        if self.auto_execution_ledger is None:
            raise ValueError("automatic execution ledger is unavailable")
        allowed, reason = self.auto_execution_ledger.reserve_rent(
            execution_id,
            rent_lamports,
        )
        if not allowed:
            raise ValueError(reason or "token-account rent limit reached")

    def auto_execution_status(self) -> dict[str, Any]:
        if self.auto_execution_ledger is not None:
            now_monotonic = monotonic()
            if (
                now_monotonic - self._auto_ledger_reconcile_last_started >= 30.0
                and self._auto_ledger_reconcile_lock.acquire(blocking=False)
            ):
                self._auto_ledger_reconcile_last_started = now_monotonic

                def reconcile_in_background() -> None:
                    try:
                        signer = _load_solana_signer_keypair()
                        self.auto_execution_ledger.reconcile_chain_transactions(
                            solana_http_rpc_url(), str(signer.pubkey())
                        )
                    except Exception as exc:
                        logger.warning("Background chain reconciliation failed: %s", exc)
                    finally:
                        self._auto_ledger_reconcile_lock.release()

                threading.Thread(
                    target=reconcile_in_background,
                    name="auto-ledger-reconcile",
                    daemon=True,
                ).start()
        ledger = self.auto_execution_ledger.snapshot() if self.auto_execution_ledger else None
        priority_fee_status = (
            self.dex_monitor.recent_priority_fee_status()
            if self.dex_monitor is not None
            else {"available": False}
        )
        return {
            "enabled": self.auto_execute_enabled,
            "cluster": solana_cluster(),
            "priority_fee": priority_fee_status,
            "limits": {
                "minimum_net_profit_fee_multiple": self.auto_min_profit_fee_multiple,
                "minimum_interval_seconds": self.auto_min_interval_seconds,
                "route_cooldown_seconds": self.auto_route_cooldown_seconds,
                "max_priority_fee_age_seconds": self.auto_max_priority_fee_age_seconds,
                "max_input_lamports": self.auto_max_input_lamports,
                "max_ata_rent_per_trade_lamports": self.auto_max_ata_rent_per_trade_lamports,
            },
            "ledger": ledger,
            "route_updates_received": self._route_estimate_events_received,
            "last_route_update_at": self._last_route_estimate_event_at,
            "route_scan": dict(self._auto_route_scan_stats),
        }

    def set_auto_execution_enabled(self, enabled: bool) -> dict[str, Any]:
        """Toggle automatic sends, aborting unsent work when turned off."""
        if enabled and not self.auto_execute_available:
            raise ValueError("automatic execution is unavailable: executor program is not configured")
        self.auto_execute_enabled = bool(enabled)
        if not enabled:
            self._latest_execution_candidates = ()
            queue = self._auto_simulation_queue
            if queue is not None:
                while True:
                    try:
                        _route_id, _signature = queue.get_nowait()
                        queue.task_done()
                    except thread_queue.Empty:
                        break
        else:
            self._queue_profitable_route_simulations(self._latest_execution_candidates)
        self.notify_websocket_clients({"type": "auto_execution_status"})
        return {"enabled": self.auto_execute_enabled}

    def _register_websocket_client(self) -> asyncio.Queue[Any]:
        self._websocket_loop = asyncio.get_running_loop()
        queue: asyncio.Queue[None] = asyncio.Queue()
        self._websocket_clients.add(queue)
        self._websocket_pending_markets[queue] = {}
        self._websocket_pending_routes[queue] = {}
        self._websocket_pending_account_status[queue] = {}
        return queue

    def _remove_websocket_client(self, queue: asyncio.Queue[None]) -> None:
        self._websocket_clients.discard(queue)
        self._websocket_pending_markets.pop(queue, None)
        self._websocket_pending_routes.pop(queue, None)
        self._websocket_pending_account_status.pop(queue, None)
        self._websocket_pending_route_stats.discard(queue)

    def initialize(self) -> None:
        if self.initialized:
            return
        with self._init_lock:
            if self.initialized:
                return
            if not self.centralized_enabled:
                self.initialized = True
                return
            self.symbols, self.symbol_exchanges, self.discovery_errors = (
                fetch_crypto_symbol_coverage(
                    self.exchanges, min_market_coverage=MINIMUM_MARKET_COVERAGE
                )
            )
            self.fees, self.fee_errors = fetch_crypto_trading_fees(self.exchanges)
            unavailable = {
                error.get("exchange_id")
                for error in self.discovery_errors
                if error.get("exchange_id")
            }
            self.available_exchanges = [
                exchange for exchange in self.exchanges if exchange not in unavailable
            ]
            if self.symbols:
                symbols_by_exchange = {
                    exchange: [
                        symbol
                        for symbol in self.symbols
                        if exchange in self.symbol_exchanges.get(symbol, [])
                    ]
                    for exchange in self.available_exchanges
                }
                self.manager.configure(
                    self.available_exchanges,
                    self.symbols,
                    symbols_by_exchange=symbols_by_exchange,
                )
            self.initialized = True

    def _dex_payload(self, snapshots: list[DexMarketSnapshot]) -> dict[str, Any]:
        markets, health = self.chain_provider.get_markets()
        if self.chain_provider.chain_id != "solana":
            routes = self.chain_provider.get_routes()
            evm_token_metadata: dict[str, dict[str, str]] = {}
            catalog_path = getattr(self.chain_provider, "catalog_path", None)
            if catalog_path:
                try:
                    with sqlite3.connect(f"file:{Path(catalog_path).resolve()}?mode=ro", uri=True) as connection:
                        evm_token_metadata = {
                            mint.lower(): {"symbol": symbol, "name": name}
                            for mint, symbol, name in connection.execute(
                                "SELECT mint, symbol, name FROM token_metadata WHERE symbol IS NOT NULL AND symbol != ''"
                            )
                        }
                except sqlite3.OperationalError:
                    pass
            pools_by_id = {market.get("id"): market for market in markets}
            graph_nodes = {}
            graph_edges = []
            for market in markets:
                token0, token1 = market.get("token0"), market.get("token1")
                if not token0 or not token1:
                    continue
                for token, symbol in (
                    (token0, market.get("token0_symbol")),
                    (token1, market.get("token1_symbol")),
                ):
                    metadata = evm_token_metadata.get(token.lower(), {})
                    graph_nodes[token] = {"mint": token, "symbol": metadata.get("symbol") or symbol or token[:8]}
                graph_edges.append(
                    {
                        "pool": market.get("address"),
                        "source": token0,
                        "target": token1,
                        "dex": market.get("protocol"),
                        "pool_fee_bps": (market.get("fee") or 0) / 100,
                        "selected": True,
                        "live": True,
                        "quote_ready": True,
                    }
                )
            base_mint = (
                "0x4200000000000000000000000000000000000006"
                if self.chain_provider.chain_id == "base" else None
            )
            if base_mint:
                graph_nodes.setdefault(base_mint, {"mint": base_mint, "symbol": "wETH"})
            route_graph = {
                "nodes": list(graph_nodes.values()),
                "edges": graph_edges,
                "base_mint": base_mint,
                "base_symbol": "wETH" if self.chain_provider.chain_id == "base" else None,
                "cycles": [
                    {
                        "id": route["id"],
                        "pools": [
                            pools_by_id[pool_id]["address"]
                            for pool_id in route["pool_ids"]
                            if pool_id in pools_by_id
                        ],
                        "mints": route["tokens"],
                    }
                    for route in routes
                    if route.get("route_type") == "cycle"
                ],
            }
            estimates = self.chain_provider.quote_cycle_samples(limit=100)
            evm_markets = []
            for market in markets:
                tokens = market.get("tokens") or [{}, {}]
                reserve0 = tokens[0].get("balance") if len(tokens) > 0 else None
                reserve1 = tokens[1].get("balance") if len(tokens) > 1 else None
                price_native = market.get("price_token1_per_token0")
                fee = market.get("fee")
                evm_markets.append(
                    {
                        **market,
                        "pool_address": market.get("address"),
                        "base_mint": market.get("token0"),
                        "quote_mint": market.get("token1"),
                        "base_symbol": evm_token_metadata.get(str(market.get("token0", "")).lower(), {}).get("symbol") or market.get("token0_symbol", "TOKEN"),
                        "quote_symbol": evm_token_metadata.get(str(market.get("token1", "")).lower(), {}).get("symbol") or market.get("token1_symbol", "TOKEN"),
                        "dex_id": market.get("protocol"),
                        "price_native": price_native,
                        "observed_at": market.get("observed_at"),
                        "observed_block": market.get("observed_block"),
                        "freshness_seconds": (
                            max(0.0, time() - market["observed_at"])
                            if market.get("observed_at") is not None else None
                        ),
                        "price_native_unit_mint": market.get("token1"),
                        "price_native_unit_symbol": market.get("token1_symbol"),
                        "pool_fee_bps": fee / 100 if fee is not None else None,
                        "pool_fee_source": "factory fee tier" if fee is not None else None,
                        "liquidity_validation": {
                            "status": "valid" if market.get("validation", {}).get("valid") else "invalid",
                            "reasons": market.get("validation", {}).get("reasons", []),
                            "reserve_a_amount": reserve0,
                            "reserve_b_amount": reserve1,
                            "reserve_a_symbol": market.get("token0_symbol"),
                            "reserve_b_symbol": market.get("token1_symbol"),
                        },
                        "source": market.get("protocol"),
                        "reserves": market.get("liquidity"),
                    }
                )
            return {
                "markets": evm_markets,
                "opportunities": estimates,
                "routes": routes,
                "route_graph": route_graph,
                "health": {"provider": health, "ready": health.get("ready", False)},
                "chain_id": self.chain_provider.chain_id,
                "source": "EVM JSON-RPC factory logs",
            }
        catalog_markets = self.dex_monitor.catalog_markets_snapshot()
        catalog_token_count = len(
            {mint for market in catalog_markets for mint in (market.base_mint, market.quote_mint)}
        )
        executable_opportunities = self.chain_provider.get_routes()
        # The map is based on the full finder catalog. Listener selection and live
        # observations are annotations, not filters on graph membership.
        cycle_pool_addresses = _catalog_cycle_pool_addresses(catalog_markets)
        selected_addresses = set(getattr(self.dex_monitor, "_listener_selected_pool_addresses", ()))
        acknowledged_accounts = {
            address
            for watcher in getattr(self.dex_monitor, "account_watchers", ())
            for address in watcher.accepted_addresses
        }
        # The map's intermediate "live" stage means the RPC accepted the
        # pool-state subscription. Quote readiness remains a separate, stricter
        # stage that requires the account snapshot and all other quote inputs.
        live_addresses = selected_addresses & acknowledged_accounts
        route_estimate_addresses = {
            address
            for route in executable_opportunities
            if route.get("all_in_available")
            for address in route.get("pool_addresses", ())
        }
        quote_ready_addresses = getattr(self.dex_monitor, "_last_pool_quote_ready_addresses", set())
        all_graph_pools = [
            market for market in catalog_markets if market.pool_address in cycle_pool_addresses
        ]
        all_graph_mints = sorted(
            {mint for market in all_graph_pools for mint in (market.base_mint, market.quote_mint)}
        )
        selected_base_mints = {WRAPPED_SOL_MINT}
        cycle_depth = int(getattr(self.dex_monitor, "route_graph_max_depth", 4))
        if LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES:
            # The listener may add selected novel four-hop templates while
            # route_graph_max_depth remains 3. Expand those candidates for the
            # map too; _listener_route_candidates already limits which four-hop
            # templates qualify, so this does not enable every four-hop route.
            cycle_depth = max(cycle_depth, 4)
        listener_eligible_markets = self.dex_monitor._listener_eligible_markets()
        visible_cycle_pools = {market.pool_address for market in listener_eligible_markets}
        graph_pools = [
            market for market in all_graph_pools if market.pool_address in visible_cycle_pools
        ]
        graph_mints = sorted(
            {mint for market in graph_pools for mint in (market.base_mint, market.quote_mint)}
        )
        route_cycles = _cached_rooted_routes(
            getattr(self.dex_monitor, "_listener_route_candidates", ()),
            all_graph_pools,
            WRAPPED_SOL_MINT,
            cycle_depth,
        )
        edge_status = {
            market.pool_address: {
                "selected": market.pool_address in selected_addresses,
                "live": market.pool_address in live_addresses,
                "quote_ready": market.pool_address in quote_ready_addresses,
                "blocker": getattr(self.dex_monitor, "_last_pool_quote_blockers", {}).get(market.pool_address),
            }
            for market in all_graph_pools
        }
        executable_by_pools = {
            tuple(route.get("pool_addresses", ())): route
            for route in executable_opportunities
        }
        for cycle in route_cycles:
            statuses = [edge_status.get(pool, {}) for pool in cycle["pools"]]
            ready_count = sum(bool(item.get("quote_ready")) for item in statuses)
            live_count = sum(bool(item.get("live")) for item in statuses)
            selected_count = sum(bool(item.get("selected")) for item in statuses)
            candidate = executable_by_pools.get(tuple(cycle["pools"]))
            cycle.update({
                "selected_pool_count": selected_count,
                "live_pool_count": live_count,
                "quote_ready_pool_count": ready_count,
                "readiness": "quote-ready" if ready_count == len(statuses) else "subscribed" if live_count == len(statuses) else "partial" if selected_count else "unmonitored",
                "confidence": "high" if candidate and candidate.get("all_in_available") else "medium" if ready_count == len(statuses) else "low",
                "route_id": (candidate or {}).get("route_id"),
                "return_bps": (candidate or {}).get("return_bps"),
                "all_in_available": bool((candidate or {}).get("all_in_available")),
                "blockers": sorted({str(item["blocker"]) for item in statuses if item.get("blocker")}),
            })
        graph_snapshot = {
            "nodes": [
                {
                    "mint": mint,
                }
                for mint in graph_mints
            ],
            "mint_options": [
                {"mint": mint}
                for mint in all_graph_mints
            ],
            "edges": [
                {
                    "pool": market.pool_address,
                    "dex": market.dex_id,
                    "source": market.base_mint,
                    "target": market.quote_mint,
                    "pool_fee_bps": market.pool_fee_bps if market.pool_fee_source else None,
                    "pool_fee_source": market.pool_fee_source,
                    "selected": market.pool_address in selected_addresses,
                    "live": market.pool_address in live_addresses,
                    "quote_ready": market.pool_address in quote_ready_addresses,
                    "route_estimate_available": market.pool_address in route_estimate_addresses,
                    "quote_blocker": getattr(self.dex_monitor, "_last_pool_quote_blockers", {}).get(
                        market.pool_address
                    ),
                }
                for market in graph_pools
            ],
            "cycles": route_cycles,
        }
        fee_known_count = sum(market.pool_fee_bps is not None for market in markets)
        fee_reported_count = sum(market.pool_fee_source == "geckoterminal" for market in markets)
        fee_protocol_count = sum(
            market.pool_fee_source is not None and market.pool_fee_source != "geckoterminal"
            for market in markets
        )
        token_fee_states = getattr(self.dex_monitor, "_mint_transfer_fee_known", {})
        token_programs = getattr(self.dex_monitor, "_mint_programs", {})
        token_2022_mints = {
            mint
            for mint, owner in token_programs.items()
            if owner == "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
        }
        transfer_fee_known = sum(token_fee_states.get(mint, False) for mint in token_2022_mints)
        all_in_available_count = sum(
            route.get("all_in_available", False) for route in executable_opportunities
        )
        pool_program_owners = getattr(self.dex_monitor, "_pool_program_owners", {})
        account_roles = getattr(self.dex_monitor, "_account_roles", {})
        pool_states = getattr(self.dex_monitor, "_pool_states", {})
        account_descriptors = getattr(self.dex_monitor, "_account_descriptors", {})
        market_dex_by_pool = {market.pool_address: market.dex_id for market in catalog_markets}
        feed_counts: dict[str, int] = {}
        feed_dex_counts: dict[str, dict[str, int]] = {}
        classified_addresses: set[str] = set()
        for address, (kind, related) in account_roles.items():
            if address not in account_descriptors:
                continue
            classified_addresses.add(address)
            feed_counts[kind] = feed_counts.get(kind, 0) + 1
            dex_id = market_dex_by_pool.get(related)
            if dex_id is None:
                state = pool_states.get(related) or next(
                    (
                        candidate
                        for candidate in pool_states.values()
                        if candidate.curve_config == related
                        or candidate.fee_config_address == related
                    ),
                    None,
                )
                dex_id = state.dex_id if state is not None else "shared / config"
            per_dex = feed_dex_counts.setdefault(dex_id, {})
            per_dex[kind] = per_dex.get(kind, 0) + 1
        unclassified_count = len(set(account_descriptors) - classified_addresses)
        if unclassified_count:
            feed_counts["unclassified"] = unclassified_count
        catalog_pool_addresses = getattr(self.dex_monitor, "_catalog_pool_addresses", None)
        monitored_addresses = (
            set(catalog_pool_addresses())
            if callable(catalog_pool_addresses)
            else {market.pool_address for market in markets}
        )
        owner_resolved_count = sum(
            market.pool_address in pool_program_owners
            for market in markets
            if market.pool_address in monitored_addresses
        )
        now = pd.Timestamp.now(tz="UTC")
        ages = [max(0.0, (now - market.observed_at).total_seconds()) for market in markets]
        health.update(
            {
                "route_base_mints": [WRAPPED_SOL_MINT],
                "route_base_mints_restricted": True,
                "route_graph_max_depth": cycle_depth,
                "configured": True,
                "discovered_pools": len(catalog_markets),
                "catalog_pool_count": len(catalog_markets),
                "catalog_token_count": catalog_token_count,
                "eligible_pools": self.dex_monitor.stats.eligible_pools,
                "listener_eligible_pools": self.dex_monitor.stats.eligible_pools,
                "listener_pool_count": len(markets),
                "selected_pool_count": len(markets),
                "qualifying_mint_count": len(self.dex_monitor.listener_qualified_mints_snapshot()),
                "eligible_tokens": len(
                    {mint for market in markets for mint in (market.base_mint, market.quote_mint)}
                ),
                "unique_tokens": len(self.dex_monitor.listener_qualified_mints_snapshot()),
                "rpc_pools_discovered": self.dex_monitor.stats.onchain_catalog_pools,
                "account_feeds_by_type": feed_counts,
                "account_feeds_by_dex": feed_dex_counts,
                "account_feed_descriptor_count": len(account_descriptors),
                "account_feed_unclassified_count": unclassified_count,
                "account_provider_status": self.dex_monitor.account_provider_status(),
                "account_data_coverage": self.dex_monitor.account_data_coverage(),
                "route_blocker_counts": self.dex_monitor.route_blocker_counts(),
                "route_calculations_enabled": self.dex_monitor.route_calculations_enabled,
                "auto_route_scan": dict(self._auto_route_scan_stats),
                "auto_route_scan_totals": dict(self._auto_route_scan_totals),
                "listener_cycle_candidate_count": len(
                    getattr(self.dex_monitor, "_listener_route_candidates", ())
                ),
                "route_quote_ready_pool_count": self.dex_monitor.stats.route_quote_ready_pool_count_last,
                "route_quote_ready_mint_count": self.dex_monitor.stats.route_quote_ready_mint_count_last,
                "route_cycles_checked": self.dex_monitor.stats.route_calculation_count_last,
                "route_estimates_found": self.dex_monitor.stats.route_opportunity_count_last,
                "route_calculation_count_total": self.dex_monitor.stats.route_calculation_count_total,
                "route_calculation_count_last": self.dex_monitor.stats.route_calculation_count_last,
                "route_matrix_rebuild_count": self.dex_monitor.stats.route_matrix_rebuild_count,
                "route_dirty_count_last": self.dex_monitor.stats.route_dirty_count_last,
                "route_evaluated_count_total": self.dex_monitor.stats.route_evaluated_count_total,
                "route_evaluated_count_last": self.dex_monitor.stats.route_evaluated_count_last,
                "route_stale_count": self.dex_monitor.stats.route_stale_count,
                "route_profitability_funnel_total": dict(
                    self.dex_monitor.stats.route_profitability_funnel_total
                ),
                "route_base_fee_telemetry": dict(
                    self.dex_monitor.stats.route_base_fee_telemetry
                ),
                "route_quoteability_blockers_total": dict(
                    self.dex_monitor.stats.route_quoteability_blockers_total
                ),
                "route_opportunity_count_last": self.dex_monitor.stats.route_opportunity_count_last,
                "route_quote_ready_pool_count_last": self.dex_monitor.stats.route_quote_ready_pool_count_last,
                "route_quote_ready_mint_count_last": self.dex_monitor.stats.route_quote_ready_mint_count_last,
                "route_recompute_count": self.dex_monitor.stats.route_recompute_count,
                "route_refresh_failure_count": self.dex_monitor.stats.route_refresh_failure_count,
                "route_refresh_last_error": self.dex_monitor.stats.route_refresh_last_error,
                "stage_ms_total": dict(self.dex_monitor.stats.stage_ms_total),
                "stage_ms_max": dict(self.dex_monitor.stats.stage_ms_max),
                "stage_call_count": dict(self.dex_monitor.stats.stage_call_count),
                "account_handler_ms_total": self.dex_monitor.stats.account_handler_ms_total,
                "account_handler_count": self.dex_monitor.stats.account_handler_count,
                "recent_handler": self.dex_monitor.stats.recent_handler_summary(),
                "slow_route_evaluations": self.dex_monitor.slow_route_evaluations(),
                "liquidity_validated_pools": self.dex_monitor.stats.liquidity_validated_pools,
                "liquidity_pending_pools": self.dex_monitor.stats.liquidity_pending_pools,
                "liquidity_unsupported_pools": self.dex_monitor.stats.liquidity_unsupported_pools,
                "liquidity_stale_pools": self.dex_monitor.stats.liquidity_stale_pools,
                "liquidity_oldest_validation_age_seconds": self.dex_monitor.stats.liquidity_oldest_validation_age_seconds,
                "native_price_pools": sum(
                    market.source == "solana-account-notification" for market in markets
                ),
                "fresh_pools": sum(age <= DEX_FRESHNESS_SECONDS for age in ages),
                "stale_pools": sum(age > DEX_FRESHNESS_SECONDS for age in ages),
                "oldest_pool_age_seconds": max(ages, default=None),
                "api_refresh_interval_seconds": self.dex_monitor.refresh_interval,
                "discovery_interval_seconds": self.dex_monitor.discovery_interval,
                "websocket_url": urlsplit(self.dex_monitor.websocket_url).hostname,
                "executable_route_opportunities": len(executable_opportunities),
                "all_in_optimized_routes": all_in_available_count,
                "all_in_unavailable_routes": (
                    len(executable_opportunities) - all_in_available_count
                ),
                "pool_fee_known": fee_known_count,
                "pool_fee_reported": fee_reported_count,
                "pool_fee_protocol_decoded": fee_protocol_count,
                "pool_fee_unknown": len(markets) - fee_known_count,
                "pool_program_owner_resolved": owner_resolved_count,
                "pool_program_owner_unknown": len(monitored_addresses) - owner_resolved_count,
                "registered_pool_program_families": sorted(SOLANA_DEX_PROGRAM_OWNERS),
                "programs_with_live_account_decoders": sorted(SOLANA_DEX_PROGRAMS),
                "protocols_with_exact_quote_adapters": ["pumpswap", "raydium-cpmm"],
                "token_2022_mints": len(token_2022_mints),
                "token_2022_transfer_fee_known": transfer_fee_known,
                "token_2022_transfer_fee_unknown": (len(token_2022_mints) - transfer_fee_known),
            }
        )
        dex_counts: dict[str, int] = defaultdict(int)
        dex_fee_coverage: dict[str, dict[str, int]] = {}
        for market in markets:
            dex_counts[market.dex_id] += 1
            coverage = dex_fee_coverage.setdefault(
                market.dex_id,
                {"pools": 0, "known": 0, "protocol_decoded": 0, "reported": 0, "unknown": 0},
            )
            coverage["pools"] += 1
            if market.pool_fee_bps is not None:
                coverage["known"] += 1
                if market.pool_fee_source == "geckoterminal":
                    coverage["reported"] += 1
                elif market.pool_fee_source is not None:
                    coverage["protocol_decoded"] += 1
            else:
                coverage["unknown"] += 1
        health["dexes"] = dict(dex_counts)
        health["pool_fee_coverage_by_dex"] = dex_fee_coverage
        health["price_source"] = "Solana WebSocket account updates for catalog pools"
        health["discovery_sources"] = {
            "geckoterminal": {
                "requests": health.get("api_requests", 0),
                "successes": health.get("api_successes", 0),
                "failures": health.get("api_failures", 0),
            },
            "dexscreener": {
                "requests": health.get("dexscreener_requests", 0),
                "successes": health.get("dexscreener_successes", 0),
                "failures": health.get("dexscreener_failures", 0),
            },
        }
        serialized = [self.dex_monitor._market_payload(market) for market in markets]
        for row in serialized:
            for field in ("base_symbol", "quote_symbol", "symbol", "price_native_unit_symbol"):
                row.pop(field, None)
            validation = row.get("liquidity_validation")
            if isinstance(validation, dict):
                validation.pop("reserve_a_symbol", None)
                validation.pop("reserve_b_symbol", None)
        serialized.sort(key=lambda row: row.get("onchain_last_update_at") or "", reverse=True)
        max_display = max(100, int(os.getenv("SOLANA_DEX_MAX_DISPLAY_POOLS", "1000")))
        return {
            "markets": serialized[:max_display],
            "opportunities": executable_opportunities,
            "route_graph": graph_snapshot,
            "health": health,
        }

    def _payload(
        self,
        snapshots: list[CryptoQuoteSnapshot],
        errors: list[dict[str, str]],
        source: str,
        *,
        opportunities: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        now = pd.Timestamp.now(tz="UTC")
        ages = [
            max(0.0, (now - snapshot.freshness_timestamp).total_seconds())
            for snapshot in snapshots
            if snapshot.freshness_timestamp is not None
            and not pd.isna(snapshot.freshness_timestamp)
        ]
        grouped_errors: dict[tuple[str, str], dict[str, Any]] = {}
        for error in errors:
            key = (error.get("exchange_id", ""), error.get("error", ""))
            grouped_errors.setdefault(
                key,
                {
                    "exchange_id": error.get("exchange_id", ""),
                    "error": error.get("error", ""),
                    "symbols": 0,
                },
            )["symbols"] += 1
        market_health: dict[str, dict[str, Any]] = {}
        for snapshot in snapshots:
            age = max(0.0, (now - snapshot.freshness_timestamp).total_seconds())
            health = market_health.setdefault(
                snapshot.exchange_id,
                {
                    "exchange_id": snapshot.exchange_id,
                    "quotes": 0,
                    "fresh": 0,
                    "oldest_age_seconds": 0.0,
                    "errors": 0,
                },
            )
            health["quotes"] += 1
            health["fresh"] += age <= FRESHNESS_SECONDS
            health["oldest_age_seconds"] = max(health["oldest_age_seconds"], age)
        for error in errors:
            exchange_id = error.get("exchange_id", "")
            if exchange_id:
                health = market_health.setdefault(
                    exchange_id,
                    {
                        "exchange_id": exchange_id,
                        "quotes": 0,
                        "fresh": 0,
                        "oldest_age_seconds": None,
                        "errors": 0,
                    },
                )
                health["errors"] += 1
        connected_quotes = self.manager.connected_quote_keys()
        dex = self._dex_payload(snapshots)
        return {
            "opportunities": (
                _opportunity_rows(snapshots, self.fees, connected_quotes=connected_quotes)
                if opportunities is None
                else opportunities
            ),
            "quote_count": len(snapshots),
            "market_count": len({snapshot.exchange_id for snapshot in snapshots}),
            "pair_count": len({snapshot.symbol for snapshot in snapshots}),
            "fresh_quote_count": sum(age <= FRESHNESS_SECONDS for age in ages),
            "stale_quote_count": sum(age > FRESHNESS_SECONDS for age in ages),
            "oldest_quote_age_seconds": max(ages, default=None),
            "errors": list(grouped_errors.values()),
            "dex_markets": dex["markets"],
            "dex_opportunities": dex["opportunities"],
            "dex": dex,
            "storage": source,
            "redis_error": self.redis_store.last_error,
            "diagnostics": {
                "redis_read_ms": self._last_redis_read_ms,
                "redis_write_ms": self._last_redis_write_ms,
                "payload_build_ms": self._last_payload_build_ms,
                "market_health": sorted(
                    market_health.values(), key=lambda item: item["exchange_id"]
                ),
                "stream_health": self.manager.stream_health(),
                "dex": dex["health"],
            },
        }

    async def publish_loop(self) -> None:
        await asyncio.to_thread(self.initialize)
        if self.dex_task is None:
            self.dex_task = asyncio.create_task(
                self.chain_provider.start(
                    onchain=(
                        os.getenv("SOLANA_DEX_ONCHAIN", "1").strip().lower()
                        not in {"0", "false", "no"}
                        if self.chain_provider.family_id == "solana"
                        else False
                    )
                )
            )
        while True:
            snapshots, errors = self.manager.snapshot()
            started = monotonic()
            await asyncio.sleep(0.25)

    async def snapshot(
        self,
        visible_symbols: set[str] | None = None,
        *,
        prefer_memory_quotes: bool = False,
    ) -> dict[str, Any]:
        now = monotonic()
        if self.centralized_enabled:
            if prefer_memory_quotes:
                snapshots, errors = self.manager.snapshot()
                self._last_redis_read_ms = None
                source = "memory"
            else:
                read_started = monotonic()
                stored = await self.redis_store.read()
                self._last_redis_read_ms = (monotonic() - read_started) * 1000.0
                if stored is not None:
                    snapshots = _deserialize_quotes(stored.get("quotes", []))
                    errors = stored.get("errors", [])
                    source = "redis"
                else:
                    snapshots, errors = self.manager.snapshot()
                    source = "memory-fallback"
        else:
            snapshots = []
            errors = []
            self._last_redis_read_ms = None
            source = "centralized-disabled"

        if (
            self._full_payload is None
            or now - self._full_payload_at >= OFFSCREEN_PAYLOAD_CACHE_SECONDS
        ):
            build_started = monotonic()
            self._full_payload = self._payload(snapshots, errors, source)
            self._full_payload_at = now
            self._last_payload_build_ms = (monotonic() - build_started) * 1000.0

        if not visible_symbols:
            return self._full_payload

        visible_key = tuple(sorted(visible_symbols))
        visible_cache_key = getattr(self, "_visible_cache_key", None)
        if (
            getattr(self, "_visible_cache_payload", None) is not None
            and visible_cache_key == visible_key
            and now - getattr(self, "_visible_cache_at", 0.0) < VISIBLE_PAYLOAD_CACHE_SECONDS
        ):
            return self._visible_cache_payload

        build_started = monotonic()
        visible_quotes = [snapshot for snapshot in snapshots if snapshot.symbol in visible_symbols]
        visible_opportunities = _opportunity_rows(
            visible_quotes,
            self.fees,
            connected_quotes=self.manager.connected_quote_keys(),
        )
        visible_rows_by_symbol = {symbol: [] for symbol in visible_symbols}
        for row in visible_opportunities:
            visible_rows_by_symbol.setdefault(row["symbol"], []).append(row)
        merged_opportunities = [
            row
            for row in self._full_payload["opportunities"]
            if row["symbol"] not in visible_symbols
        ]
        for symbol in visible_key:
            merged_opportunities.extend(visible_rows_by_symbol.get(symbol, []))
        payload = self._payload(
            snapshots,
            errors,
            source,
            opportunities=merged_opportunities,
        )
        self._last_payload_build_ms = (monotonic() - build_started) * 1000.0
        payload["diagnostics"]["redis_read_ms"] = self._last_redis_read_ms
        payload["diagnostics"]["payload_build_ms"] = self._last_payload_build_ms
        self._visible_cache_key = visible_key
        self._visible_cache_payload = payload
        self._visible_cache_at = now
        return payload

    async def shutdown(self) -> None:
        self._auto_execution_shutdown.set()
        if self._auto_simulation_task is not None:
            self._auto_execution_shutdown.set()
            await asyncio.to_thread(self._auto_simulation_task.join, 10.0)
            self._auto_simulation_task = None
        if self.dex_task is not None:
            self.dex_task.cancel()
            await asyncio.gather(self.dex_task, return_exceptions=True)
            self.dex_task = None
        for provider in self.chain_providers.values():
            await provider.stop()
        if self.dex_monitor is not None and self.dex_monitor.catalog is not None:
            self.dex_monitor.catalog.close()
        if self.publisher_task is not None:
            self.publisher_task.cancel()
            await asyncio.gather(self.publisher_task, return_exceptions=True)
        if self.centralized_enabled:
            await asyncio.to_thread(self.manager.stop)
        await self.redis_store.close()


state = _DashboardState(centralized_enabled=False)
app = FastAPI(title="Crypto Market Explorer", docs_url="/api/docs")


class _KeepAliveJsonRpcClient:
    """Serialize JSON-RPC calls over one reusable HTTP/1.1 connection."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._connection: http.client.HTTPConnection | None = None
        self._origin: tuple[str, str, int] | None = None

    def post(self, url: str, payload: dict[str, Any], timeout: float = 8.0) -> dict[str, Any]:
        parsed = urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("Solana RPC URL must use http or https")
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        origin = (parsed.scheme, parsed.hostname, port)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"
        body = json.dumps(payload).encode()
        with self._lock:
            if self._origin != origin:
                self.close()
                self._origin = origin
            for attempt in range(2):
                if self._connection is None:
                    if parsed.scheme == "https":
                        self._connection = http.client.HTTPSConnection(
                            parsed.hostname, port, timeout=timeout,
                            context=ssl.create_default_context(),
                        )
                    else:
                        self._connection = http.client.HTTPConnection(
                            parsed.hostname, port, timeout=timeout
                        )
                try:
                    self._connection.timeout = timeout
                    self._connection.request(
                        "POST", path, body=body,
                        headers={"Content-Type": "application/json"},
                    )
                    response = self._connection.getresponse()
                    response_body = response.read()
                    if response.status != 200:
                        raise RuntimeError(f"Solana RPC returned HTTP {response.status}")
                    return json.loads(response_body)
                except (OSError, http.client.HTTPException):
                    self.close()
                    if attempt:
                        raise
            raise RuntimeError("Solana RPC request failed")

    def close(self) -> None:
        connection, self._connection = self._connection, None
        if connection is not None:
            connection.close()


_wallet_rpc_client = _KeepAliveJsonRpcClient()
_wallet_token_rent_cache_lock = Lock()
_wallet_token_rent_cache: dict[str, Any] = {
    "key": None,
    "checked_at": 0.0,
    "result": None,
}
_SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


def _wallet_token_account_rent_snapshot(
    rpc_url: str, wallet: str, cluster: str
) -> dict[str, Any]:
    """Estimate rent held by standard SPL token accounts, cached for five minutes."""
    cache_key = f"{cluster}:{wallet}:{rpc_url}"
    now = monotonic()
    with _wallet_token_rent_cache_lock:
        if (
            _wallet_token_rent_cache["key"] == cache_key
            and _wallet_token_rent_cache["result"] is not None
            and now - _wallet_token_rent_cache["checked_at"] < 300
        ):
            return dict(_wallet_token_rent_cache["result"])
        accounts_payload = _wallet_rpc_client.post(
            rpc_url,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getTokenAccountsByOwner",
                "params": [
                    wallet,
                    {"programId": _SPL_TOKEN_PROGRAM_ID},
                    {"encoding": "jsonParsed", "commitment": "confirmed"},
                ],
            },
        )
        if "error" in accounts_payload:
            raise RuntimeError(str(accounts_payload["error"].get("message", "RPC error")))
        account_count = len(accounts_payload["result"]["value"])
        rent_payload = _wallet_rpc_client.post(
            rpc_url,
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "getMinimumBalanceForRentExemption",
                "params": [165, {"commitment": "confirmed"}],
            },
        )
        if "error" in rent_payload:
            raise RuntimeError(str(rent_payload["error"].get("message", "RPC error")))
        rent_per_account = int(rent_payload["result"])
        result = {
            "lamports": account_count * rent_per_account,
            "account_count": account_count,
            "rent_per_account_lamports": rent_per_account,
            "estimated_at": datetime.now(timezone.utc).isoformat(),
        }
        _wallet_token_rent_cache.update(
            key=cache_key,
            checked_at=now,
            result=result,
        )
        return dict(result)


_frontend_origins = [
    value.strip() for value in os.getenv("FRONTEND_ORIGINS", "").split(",") if value.strip()
]
if _frontend_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=_frontend_origins,
        allow_methods=["GET", "POST"],
        allow_headers=["Content-Type"],
    )


async def _ensure_initialized() -> None:
    await asyncio.to_thread(state.initialize)


@app.on_event("shutdown")
async def shutdown() -> None:
    _wallet_rpc_client.close()
    await state.shutdown()


@app.on_event("startup")
async def startup() -> None:
    state._websocket_loop = asyncio.get_running_loop()
    state._auto_simulation_queue = thread_queue.PriorityQueue(maxsize=256)
    state._auto_simulation_task = threading.Thread(
        target=state.auto_simulation_loop, name="automatic-route-transaction-worker", daemon=True
    )
    state._auto_simulation_task.start()
    logger.warning(
        "Automatic route execution worker thread started: thread=%s enabled=%s",
        state._auto_simulation_task.name,
        state.auto_execute_enabled,
    )
    if state.centralized_enabled:
        state.publisher_task = asyncio.create_task(state.publish_loop())
    else:

        async def run_dex_monitor() -> None:
            try:
                await state.chain_provider.start(
                    onchain=(
                        _env_flag("SOLANA_DEX_ONCHAIN", default=True)
                        if state.chain_provider.family_id == "solana"
                        else False
                    )
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Solana DEX monitor task stopped with an error")

        state.dex_task = asyncio.create_task(run_dex_monitor())
    for provider in state.chain_providers.values():
        if provider is not state.chain_provider:
            asyncio.create_task(provider.start(onchain=True))


@app.get("/api/chains")
async def chains() -> dict[str, Any]:
    """Chain-neutral discovery endpoint; adapters advertise supported features."""
    from .chain_adapters import BASE_ADAPTER, SOLANA_ADAPTER

    return {
        "default_chain": state.chain_provider.chain_id,
        "chains": [
            SOLANA_ADAPTER.metadata() if chain_id == "solana" else BASE_ADAPTER.metadata()
            for chain_id in state.chain_providers
        ],
    }


@app.get("/api/health")
async def api_health(chain_id: str | None = None) -> dict[str, Any]:
    await _ensure_initialized()
    provider = state.chain_providers.get(chain_id, state.chain_provider)
    _, health = provider.get_markets()
    return {
        "chain_id": provider.chain_id,
        "status": "ok" if health.get("ready", True) else "degraded",
        "chain": health,
    }


@app.get("/api/config")
async def config(chain_id: str | None = None) -> dict[str, Any]:
    await _ensure_initialized()
    from .chain_adapters import BASE_ADAPTER, SOLANA_ADAPTER

    provider = state.chain_providers.get(chain_id, state.chain_provider)
    adapter = SOLANA_ADAPTER if provider.family_id == "solana" else BASE_ADAPTER
    auto_execution = await asyncio.to_thread(state.auto_execution_status)
    return {
        "centralized_enabled": state.centralized_enabled,
        "markets": [
            {
                "id": exchange_id,
                "label": label,
                "type": EXCHANGE_TYPES.get(exchange_id, "centralized"),
                "available": exchange_id in state.available_exchanges,
            }
            for exchange_id, label in SUPPORTED_EXCHANGES.items()
        ]
        if state.centralized_enabled
        else [],
        "symbols": state.symbols,
        "minimum_market_coverage": MINIMUM_MARKET_COVERAGE,
        "fees": state.fees,
        "discovery_errors": state.discovery_errors,
        "fee_errors": state.fee_errors,
        "dex": {
            "configured": True,
            "chain_id": provider.chain_id,
            "capabilities": adapter.metadata()["capabilities"],
            "cluster": solana_cluster() if provider.family_id == "solana" else None,
            "catalog_path": str(
                getattr(
                    getattr(getattr(provider, "monitor", None), "catalog", None),
                    "path",
                    getattr(provider, "catalog_path", ""),
                )
            ),
            "source": "Solana WebSocket account updates"
            if provider.family_id == "solana"
            else "EVM JSON-RPC factory logs",
            "websocket_rpc_default": solana_websocket_rpc_url()
            if provider.family_id == "solana"
            else None,
            "monitor_onchain": os.getenv("SOLANA_DEX_ONCHAIN", "1")
            if provider.family_id == "solana"
            else True,
            "auto_execution": auto_execution,
        },
        "redis": {"connected": False, "disabled": True},
    }


@app.get("/api/dex/auto-execution")
async def dex_auto_execution_status() -> dict[str, Any]:
    return await asyncio.to_thread(state.auto_execution_status)


@app.post("/api/dex/auto-execution")
async def set_dex_auto_execution(payload: dict[str, Any]) -> dict[str, Any]:
    enabled = payload.get("enabled")
    if not isinstance(enabled, bool):
        raise HTTPException(status_code=400, detail="enabled must be a boolean")
    try:
        return await asyncio.to_thread(state.set_auto_execution_enabled, enabled)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.get("/api/dex/routes/{route_id:path}/quote")
async def quote_evm_route(
    route_id: str, token_in: str, amount_in: int, chain_id: str | None = None
) -> dict[str, Any]:
    provider = state.chain_providers.get(chain_id, state.chain_provider)
    if provider.family_id != "evm":
        raise HTTPException(
            status_code=400, detail="Route quotes are available for EVM providers only"
        )
    try:
        return await asyncio.to_thread(provider.quote_route, route_id, token_in, amount_in)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="Route pool not found") from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Route quote failed: {exc}") from exc


@app.get("/api/dex/wallet/history")
async def dex_wallet_history(days: int = 30) -> dict[str, Any]:
    ledger = state.auto_execution_ledger
    if ledger is None:
        return {"snapshots": []}
    try:
        wallet = str(_load_solana_signer_keypair().pubkey())
    except (ImportError, ValueError):
        wallet = None
    snapshots = await asyncio.to_thread(
        ledger.wallet_balance_history, wallet, solana_cluster(), days
    )
    return {"snapshots": snapshots, "interval_seconds": 300}


@app.get("/api/dex/wallet")
async def dex_wallet_status() -> dict[str, Any]:
    """Return the configured signer address and its wrapped SOL token balance."""
    if state.chain_provider.family_id != "solana" or state.dex_monitor is None:
        return {"configured": False, "error": "Wallet status is only available in Solana mode"}
    try:
        keypair = _load_solana_signer_keypair()
    except (ImportError, ValueError) as exc:
        state.dex_monitor.set_route_wallet_wsol_balance(None)
        return {"configured": False, "error": str(exc), "cluster": solana_cluster()}
    address = str(keypair.pubkey())
    try:
        rpc_url = (
            solana_websocket_rpc_url()
            .replace("wss://", "https://")
            .replace("ws://", "http://")
        )
        payload = await asyncio.to_thread(
            _wallet_rpc_client.post,
            rpc_url,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getTokenAccountsByOwner",
                "params": [
                    address,
                    {"mint": WRAPPED_SOL_MINT},
                    {"encoding": "jsonParsed", "commitment": "confirmed"},
                ],
            },
        )
        if "error" in payload:
            raise RuntimeError(str(payload["error"].get("message", "RPC error")))
        token_accounts = payload["result"]["value"]
        balance_raw = sum(
            int(account["account"]["data"]["parsed"]["info"]["tokenAmount"]["amount"])
            for account in token_accounts
        )
        state.dex_monitor.set_route_wallet_wsol_balance(balance_raw)
        if state.auto_execution_ledger is not None:
            await asyncio.to_thread(
                state.auto_execution_ledger.record_wallet_balance,
                address, solana_cluster(), balance_raw,
            )
        try:
            token_account_rent = await asyncio.to_thread(
                _wallet_token_account_rent_snapshot,
                rpc_url,
                address,
                solana_cluster(),
            )
            token_account_rent_error = None
        except Exception as rent_exc:
            token_account_rent = None
            token_account_rent_error = str(rent_exc)
        return {
            "configured": True,
            "address": address,
            "balance_raw": balance_raw,
            "balance_wsol": balance_raw / 1_000_000_000,
            "cluster": solana_cluster(),
            "token_account_rent": token_account_rent,
            "token_account_rent_error": token_account_rent_error,
        }
    except Exception as exc:
        state.dex_monitor.set_route_wallet_wsol_balance(None)
        return {
            "configured": True,
            "address": address,
            "error": str(exc),
            "cluster": solana_cluster(),
        }


@app.post("/api/dex/routes/simulate")
async def simulate_dex_route(
    payload: dict[str, Any], chain_id: str | None = None
) -> dict[str, Any]:
    """Simulate a current profitable DEX route without signing or submitting it."""
    await _ensure_initialized()
    route_id = payload.get("route_id")
    if not isinstance(route_id, str) or not route_id:
        raise HTTPException(status_code=422, detail="route_id is required")
    provider = state.chain_providers.get(chain_id, state.chain_provider)
    if provider.family_id == "evm":
        try:
            result = await asyncio.to_thread(
                provider.simulate_route,
                route_id,
                token_in=payload.get("token_in", ""),
                amount_in_raw=int(payload.get("amount_in_raw", 0)),
                slippage_bps=int(payload.get("slippage_bps", 50)),
            )
        except (ValueError, TypeError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"route simulation failed: {exc}") from exc
        return {"route_id": route_id, "success": result.get("success", False), "simulation": result}
    if provider.family_id != "solana" or state.dex_monitor is None:
        raise HTTPException(status_code=409, detail="Solana DEX monitor is unavailable")
    opportunity_snapshot = payload.get("opportunity_snapshot")
    if opportunity_snapshot is not None and not isinstance(opportunity_snapshot, dict):
        raise HTTPException(status_code=422, detail="opportunity_snapshot must be an object")
    if opportunity_snapshot is not None and opportunity_snapshot.get("route_id") != route_id:
        raise HTTPException(status_code=422, detail="snapshot route_id must match route_id")
    try:
        result = await asyncio.to_thread(
            state.dex_monitor.simulate_route_transaction,
            route_id,
            payer=payload.get("payer"),
            slippage_bps=int(payload.get("slippage_bps", 50)),
            require_profitable=False,
            opportunity_snapshot=opportunity_snapshot,
        )
    except (ValueError, TypeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"route simulation failed: {exc}") from exc
    return {
        "route_id": route_id,
        "success": result.get("err") is None,
        "simulation": result,
    }


@app.post("/api/dex/routes/prepare-execution")
async def prepare_dex_route_execution(payload: dict[str, Any]) -> dict[str, Any]:
    """Quote and simulate one explicit route using the configured wallet."""
    if solana_cluster() not in {"devnet", "mainnet-beta"}:
        raise HTTPException(status_code=403, detail="route execution preparation is unsupported on this cluster")
    if not solana_route_executor_program_id():
        raise HTTPException(
            status_code=409,
            detail="A route executor program ID for the selected cluster must be configured",
        )
    await _ensure_initialized()
    if state.dex_monitor is None:
        raise HTTPException(status_code=409, detail="Solana DEX monitor is unavailable")
    route_id = payload.get("route_id")
    if not isinstance(route_id, str) or not route_id:
        raise HTTPException(status_code=422, detail="route_id is required")
    try:
        input_amount_raw = int(payload["input_amount_raw"])
        slippage_bps = int(payload.get("slippage_bps", 50))
        if input_amount_raw <= 0:
            raise ValueError("input_amount_raw must be positive")
        if not 0 <= slippage_bps < 10_000:
            raise ValueError("slippage_bps must be between 0 and 9999")
        signer = _load_solana_signer_keypair()
        wallet = str(signer.pubkey())
        result = await asyncio.to_thread(
            state.dex_monitor.simulate_route_transaction,
            route_id,
            payer=wallet,
            slippage_bps=slippage_bps,
            require_profitable=False,
            input_amount_raw=input_amount_raw,
        )
    except (KeyError, ValueError, TypeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"route preview failed: {exc}") from exc
    amount_out_raw = int(result.get("amountOutRaw") or 0)
    minimum_output_raw = amount_out_raw * (10_000 - slippage_bps) // 10_000
    if minimum_output_raw <= 0:
        raise HTTPException(status_code=409, detail="quoted minimum output rounds down to zero")
    return {
        "route_id": route_id,
        "success": result.get("err") is None,
        "wallet": wallet,
        "slippage_bps": slippage_bps,
        "minimum_output_raw": minimum_output_raw,
        "simulation": result,
    }


@app.post("/api/dex/routes/execute")
async def execute_dex_route(payload: dict[str, Any]) -> dict[str, Any]:
    """Sign, simulate, submit, and confirm one explicitly approved route."""
    if solana_cluster() not in {"devnet", "mainnet-beta"}:
        raise HTTPException(status_code=403, detail="route execution is unsupported on this cluster")
    if payload.get("confirm") is not True:
        raise HTTPException(status_code=400, detail="explicit confirm=true is required")
    await _ensure_initialized()
    if state.dex_monitor is None:
        raise HTTPException(status_code=409, detail="Solana DEX monitor is unavailable")
    route_id = payload.get("route_id")
    if not isinstance(route_id, str) or not route_id:
        raise HTTPException(status_code=422, detail="route_id is required")
    try:
        input_amount_raw = int(payload["input_amount_raw"])
        expected_minimum_output_raw = int(payload["minimum_output_raw"])
        slippage_bps = int(payload.get("slippage_bps", 50))
        if input_amount_raw <= 0 or expected_minimum_output_raw <= 0:
            raise ValueError("input and minimum output amounts must be positive")
        if not 0 <= slippage_bps < 10_000:
            raise ValueError("slippage_bps must be between 0 and 9999")
        signer = _load_solana_signer_keypair()
        expected_wallet = payload.get("wallet")
        if expected_wallet and expected_wallet != str(signer.pubkey()):
            raise ValueError("configured wallet changed after preview; prepare the route again")
        result = await asyncio.to_thread(
            state.chain_provider.execute_route,
            route_id,
            payer_keypair=signer,
            input_amount_raw=input_amount_raw,
            slippage_bps=slippage_bps,
            expected_minimum_output_raw=expected_minimum_output_raw,
        )
    except (KeyError, ValueError, TypeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"route execution failed: {exc}") from exc
    return result


@app.websocket("/ws/quotes")
async def quotes(websocket: WebSocket) -> None:
    requested_chain = websocket.query_params.get("chain_id")
    if requested_chain in state.chain_providers:
        state._request_chain_provider.set(state.chain_providers[requested_chain])
    await websocket.accept()
    visible_symbols: set[str] = set()
    updates = state._register_websocket_client()

    async def receive_preferences() -> None:
        nonlocal visible_symbols
        while True:
            message = await websocket.receive_json()
            if message.get("type") == "route_page_request":
                # The sender task owns all websocket writes; queue requests for
                # it to answer after the initial frame has been sent.
                requested_offset = max(0, int(message.get("offset", 0)))
                sort_mode = str(message.get("sort", "route"))
                if sort_mode not in {"route", "quoted", "profit", "hops"}:
                    sort_mode = "route"
                route_page_requests.put_nowait((requested_offset, sort_mode))
                continue
            if message.get("type") == "route_base_mints":
                if state.chain_provider.chain_id != "solana" or state.dex_monitor is None:
                    continue
                changed = state.dex_monitor.set_route_base_mints({WRAPPED_SOL_MINT})
                if changed:
                    state.notify_websocket_clients()
                continue
            if message.get("type") == "route_cycle_depth":
                depth = max(2, min(4, int(message.get("depth", 4))))
                if state.chain_provider.family_id == "solana" and state.dex_monitor is not None:
                    changed = state.dex_monitor.set_route_graph_max_depth(depth)
                elif state.chain_provider.family_id == "evm":
                    changed = state.chain_provider.set_route_graph_max_depth(depth)
                else:
                    continue
                if changed:
                    state.notify_websocket_clients()
                continue
            if message.get("type") != "visible_symbols":
                continue
            next_visible_symbols = {
                str(symbol).strip().upper().replace("-", "/")
                for symbol in message.get("symbols", [])
                if str(symbol).strip()
            }
            if next_visible_symbols != visible_symbols:
                visible_symbols = next_visible_symbols

    receiver = asyncio.create_task(receive_preferences())
    route_page_requests: asyncio.Queue[tuple[int, str]] = asyncio.Queue()
    route_page_cycles: list[dict[str, Any]] = []
    diagnostics_cache: dict[str, Any] | None = None
    diagnostics_cache_at = 0.0

    def route_update_for_browser(row: dict[str, Any]) -> dict[str, Any]:
        """Drop per-sample leg copies; the displayed route needs only one leg list."""
        update = {key: value for key, value in row.items() if not key.startswith("_")}
        samples = update.get("sample_quotes") or ()
        if samples:
            if not update.get("legs"):
                update["legs"] = next(
                    (sample.get("legs") for sample in samples if sample.get("legs")),
                    [],
                )
            update["sample_quotes"] = [
                {key: value for key, value in sample.items() if key != "legs"}
                for sample in samples
            ]
        return update

    def market_snapshot_for_browser(row: dict[str, Any]) -> dict[str, Any]:
        """Keep the market fields used by the dashboard's initial DEX view."""
        fields = (
            "market_id",
            "pool_address",
            "dex_id",
            "base_mint",
            "quote_mint",
            "price_usd",
            "price_native",
            "quote_price_usd",
            "liquidity_usd",
            "volume_24h_usd",
            "pool_fee_bps",
            "pool_fee_source",
            "onchain_last_update_at",
            "observed_at",
            "source",
            "price_native_unit_mint",
            "quote_unavailable_reason",
            "selected",
            "live",
            "quote_ready",
        )
        result = {key: row[key] for key in fields if key in row}
        validation = row.get("liquidity_validation")
        if isinstance(validation, dict):
            validation_fields = (
                "status",
                "reserve_a",
                "reserve_b",
                "reserve_a_mint",
                "reserve_b_mint",
                "reserve_a_amount",
                "reserve_b_amount",
                "age_seconds",
                "reason",
            )
            result["liquidity_validation"] = {
                key: validation[key] for key in validation_fields if key in validation
            }
        return result

    def encode_route_estimates_for_browser(rows: list[dict[str, Any]]) -> dict[str, Any]:
        """Encode route deltas with interned addresses and positional row fields."""
        pools: dict[str, int] = {}
        mints: dict[str, int] = {}
        reasons: dict[str, int] = {}
        encoded_rows = []

        def intern(table: dict[str, int], value: str | None) -> int | None:
            if not value:
                return None
            if value not in table:
                table[value] = len(table)
            return table[value]

        def browser_reason(reason: str | None) -> str | None:
            if not reason:
                return None
            if reason.startswith("route pool state is not quote-ready:"):
                return "one or more route pools are not quote-ready"
            if reason.startswith("DAMM v2 direction is unquoteable:"):
                return "a DAMM v2 route direction is unquoteable"
            if reason.startswith("cached quote failure until pool state changes:"):
                return "cached quote failure until pool state changes"
            if len(reason) > 160:
                return "quote unavailable; inspect route pool blockers"
            return reason

        for row in rows:
            sample_available = any(
                bool(sample.get("available"))
                for sample in row.get("sample_quotes", ())
                if isinstance(sample, dict)
            )
            unavailable_reason = row.get("all_in_unavailable_reason")
            # The graph already carries quote readiness for each pool. Don't
            # resend one unavailable row for every route when its only blocker
            # is an unready pool; the browser derives that state from edges.
            if (
                not row.get("all_in_available")
                and row.get("amount_in_raw") is None
                and not sample_available
                and isinstance(unavailable_reason, str)
                and unavailable_reason.startswith("route pool state is not quote-ready:")
            ):
                continue
            pool_ids = [intern(pools, pool) for pool in row.get("pool_addresses", ())]
            mint_id = intern(mints, row.get("start_mint"))
            reason_id = intern(reasons, browser_reason(unavailable_reason))
            # [pool ids, start mint id, all-in, reason id, input raw, best size,
            # output, net profit, return bps, fee SOL, priority fee lamports,
            # priority micro-lamports/CU, priority CU, has sample quote]
            encoded_rows.append(
                [
                    pool_ids,
                    mint_id,
                    row.get("all_in_available"),
                    reason_id,
                    row.get("amount_in_raw"),
                    row.get("best_size"),
                    row.get("amount_out"),
                    row.get("net_profit_sol"),
                    row.get("return_bps"),
                    row.get("network_fee_sol"),
                    row.get("network_priority_fee_lamports"),
                    row.get("priority_fee_micro_lamports_per_cu"),
                    row.get("priority_fee_compute_units"),
                    sample_available,
                ]
            )

        def values_by_index(table: dict[str, int]) -> list[str]:
            values = [""] * len(table)
            for value, index in table.items():
                values[index] = value
            return values

        return {
            "route_pool_addresses": values_by_index(pools),
            "route_start_mints": values_by_index(mints),
            "route_unavailable_reasons": values_by_index(reasons),
            "routes": encoded_rows,
        }

    try:
        await _ensure_initialized()
        logger.info("Building initial dashboard WebSocket frame")
        snapshot_started = monotonic()
        initial_snapshot = dict(
            await state.snapshot(visible_symbols, prefer_memory_quotes=True)
        )
        # Keep the legacy aliases in HTTP payloads, but avoid transmitting the
        # same large DEX arrays twice in the initial browser WebSocket frame.
        initial_snapshot.pop("dex_markets", None)
        initial_snapshot.pop("dex_opportunities", None)
        dex_snapshot = initial_snapshot.get("dex")
        if isinstance(dex_snapshot, dict):
            # Route estimates can grow to tens of thousands of rows. The
            # browser receives them incrementally over dashboard_update, so
            # do not duplicate the full route list in every connection's
            # initial snapshot.
            dex_snapshot.pop("opportunities", None)
            dex_markets = dex_snapshot.get("markets")
            if isinstance(dex_markets, list):
                dex_snapshot["markets"] = [
                    market_snapshot_for_browser(row)
                    for row in dex_markets
                    if isinstance(row, dict)
                ]
            dex_opportunities = dex_snapshot.get("opportunities")
            if isinstance(dex_opportunities, list):
                dex_snapshot["opportunities"] = [
                    route_update_for_browser(row)
                    for row in dex_opportunities
                    if isinstance(row, dict)
                ]
            route_graph = dex_snapshot.get("route_graph")
            if isinstance(route_graph, dict):
                cycles = route_graph.get("cycles")
                if isinstance(cycles, list):
                    route_page_cycles = cycles
                    route_graph["cycle_total"] = len(cycles)
                    route_graph["cycle_pool_total"] = len({
                        pool
                        for cycle in cycles
                        if isinstance(cycle, dict)
                        for pool in (
                            pool
                            for leg in cycle.get("candidate_pools", ())
                            for pool in leg
                        ) if cycle.get("candidate_pools")
                    } | {
                        pool
                        for cycle in cycles
                        if isinstance(cycle, dict) and not cycle.get("candidate_pools")
                        for pool in cycle.get("pools", ())
                    })
                    cycles = cycles[:100]
                    # Addresses repeat across thousands of route paths. Send
                    # each pool and mint once, then encode each path with small
                    # integer indexes. The browser expands this before render.
                    pool_ids: dict[str, int] = {}
                    mint_ids: dict[str, int] = {}
                    pool_endpoints: dict[str, tuple[str, str]] = {}
                    for edge in route_graph.get("edges", ()):
                        if edge.get("pool") and edge.get("source") and edge.get("target"):
                            pool_endpoints[edge["pool"]] = (edge["source"], edge["target"])
                    compact_cycles = []
                    for cycle in cycles:
                        if not isinstance(cycle, dict):
                            continue
                        pool_indexes = []
                        for pool in cycle.get("pools", ()):
                            if pool not in pool_ids:
                                pool_ids[pool] = len(pool_ids)
                            pool_indexes.append(pool_ids[pool])
                        mint_indexes = []
                        for mint in cycle.get("mints", ()):
                            if mint not in mint_ids:
                                mint_ids[mint] = len(mint_ids)
                            mint_indexes.append(mint_ids[mint])
                        path_mints = cycle.get("mints", ())
                        current_mint = path_mints[0] if path_mints else None
                        inferred_mints = [current_mint] if current_mint else []
                        for pool in cycle.get("pools", ()):
                            endpoints = pool_endpoints.get(pool)
                            if not endpoints or current_mint not in endpoints:
                                inferred_mints = []
                                break
                            current_mint = endpoints[1] if endpoints[0] == current_mint else endpoints[0]
                            inferred_mints.append(current_mint)
                        if inferred_mints == list(path_mints):
                            compact = [pool_indexes, mint_indexes[0]]
                        else:
                            compact = [pool_indexes, mint_indexes]
                        candidate_sets = cycle.get("candidate_pools")
                        if candidate_sets:
                            candidate_indexes = []
                            for candidates in candidate_sets:
                                leg_indexes = []
                                for pool in candidates:
                                    if pool not in pool_ids:
                                        pool_ids[pool] = len(pool_ids)
                                    leg_indexes.append(pool_ids[pool])
                                candidate_indexes.append(leg_indexes)
                            compact.append(candidate_indexes)
                        compact_cycles.append(compact)
                    route_graph["cycle_pool_addresses"] = [
                        pool for pool, _index in sorted(pool_ids.items(), key=lambda item: item[1])
                    ]
                    for pool, _index in pool_ids.items():
                        for mint in pool_endpoints.get(pool, ()):
                            if mint not in mint_ids:
                                mint_ids[mint] = len(mint_ids)
                    route_graph["cycle_mint_addresses"] = [
                        mint for mint, _index in sorted(mint_ids.items(), key=lambda item: item[1])
                    ]
                    route_graph["cycle_pool_mints"] = [
                        [mint_ids.get(endpoint) for endpoint in pool_endpoints[pool]]
                        if pool in pool_endpoints else None
                        for pool, _index in sorted(pool_ids.items(), key=lambda item: item[1])
                    ]
                    route_graph["cycles"] = compact_cycles
        cycle_count = len(initial_snapshot.get("dex", {}).get("route_graph", {}).get("cycles", ()))
        logger.info(
            "Built initial dashboard WebSocket frame in %.1fs: markets=%d routes=%d route_rows=%d",
            monotonic() - snapshot_started,
            len(initial_snapshot.get("dex", {}).get("markets", ())),
            cycle_count,
            len(dex_snapshot.get("opportunities", ())) if isinstance(dex_snapshot, dict) else 0,
        )
        send_started = monotonic()
        await websocket.send_json(initial_snapshot)
        logger.info(
            "Sent initial dashboard WebSocket frame in %.1fs",
            monotonic() - send_started,
        )
        while True:
            while not route_page_requests.empty():
                offset, sort_mode = route_page_requests.get_nowait()
                if sort_mode == "profit":
                    ordered_cycles = sorted(route_page_cycles, key=lambda row: (
                        not bool(row.get("all_in_available")),
                        -(float(row.get("net_profit_sol") or row.get("return_bps") or 0)),
                    ))
                elif sort_mode == "quoted":
                    ordered_cycles = sorted(route_page_cycles, key=lambda row: not bool(row.get("all_in_available")))
                elif sort_mode == "hops":
                    ordered_cycles = sorted(route_page_cycles, key=lambda row: len(row.get("pools", ())))
                else:
                    ordered_cycles = route_page_cycles
                page = ordered_cycles[offset:offset + 100]
                await websocket.send_json({"type": "route_page", "offset": offset,
                    "sort": sort_mode, "total": len(ordered_cycles), "cycles": page})
            # Coalesce incoming updates and flush at a fixed 4 Hz cadence.
            # The per-client pending maps retain only the latest value per market/route.
            await asyncio.sleep(0.25)
            if receiver.done():
                await receiver
                break
            while not updates.empty():
                updates.get_nowait()
            pending = state._websocket_pending_markets.get(updates, {})
            queued_markets = list(pending.values())
            pending.clear()
            pending_routes = state._websocket_pending_routes.get(updates, {})
            route_rows = list(pending_routes.values())
            pending_routes.clear()
            route_stats_pending = updates in state._websocket_pending_route_stats
            state._websocket_pending_route_stats.discard(updates)
            pending_account_status = state._websocket_pending_account_status.get(updates, {})
            account_status = dict(pending_account_status)
            pending_account_status.clear()
            diagnostics = diagnostics_cache
            if queued_markets and monotonic() - diagnostics_cache_at >= 1.0:
                dex_stats = state.dex_monitor.stats
                catalog_markets = state.dex_monitor.catalog_markets_snapshot()
                qualifying_mints = state.dex_monitor.listener_qualified_mints_snapshot()
                listener_eligible_markets = state.dex_monitor._listener_eligible_markets()
                listener_eligible_addresses = {
                    market.pool_address for market in listener_eligible_markets
                }
                listener_eligible_pool_count = len(listener_eligible_markets)
                selected_pool_count = len(state.dex_monitor._listener_selected_pool_addresses)
                feed_descriptors = state.dex_monitor._account_descriptors
                feed_roles = state.dex_monitor._account_roles
                feed_states = state.dex_monitor._pool_states
                feed_dex_by_config: dict[str, str] = {}
                for pool_state in feed_states.values():
                    if pool_state.curve_config:
                        feed_dex_by_config.setdefault(pool_state.curve_config, pool_state.dex_id)
                    if pool_state.fee_config_address:
                        feed_dex_by_config.setdefault(pool_state.fee_config_address, pool_state.dex_id)
                selected_addresses = set(state.dex_monitor._listener_selected_pool_addresses)
                accepted_addresses, _notified_addresses = (
                    state.dex_monitor._live_account_feed_addresses()
                )
                quote_ready_addresses = set(state.dex_monitor._last_pool_quote_ready_addresses)
                feed_dex_by_pool = {
                    market.pool_address: market.dex_id for market in catalog_markets
                }
                feed_counts: dict[str, int] = defaultdict(int)
                feed_dex_counts: dict[str, dict[str, int]] = {}
                classified = set()
                for address, (kind, related) in feed_roles.items():
                    if address not in feed_descriptors:
                        continue
                    classified.add(address)
                    feed_counts[kind] += 1
                    dex_id = feed_dex_by_pool.get(related)
                    if dex_id is None:
                        dex_id = feed_dex_by_config.get(related, "shared / config")
                    by_dex = feed_dex_counts.setdefault(dex_id, {})
                    by_dex[kind] = by_dex.get(kind, 0) + 1
                unclassified = len(set(feed_descriptors) - classified)
                if unclassified:
                    feed_counts["unclassified"] += unclassified
                diagnostics = {
                    "account_messages_per_second": dex_stats.account_messages_per_second,
                    "account_notification_bytes_per_second": dex_stats.account_notification_bytes_per_second,
                    "account_feeds_by_type": dict(feed_counts),
                    "account_feeds_by_dex": feed_dex_counts,
                    "account_feed_descriptor_count": len(feed_descriptors),
                    "account_feed_unclassified_count": unclassified,
                    "account_provider_status": state.dex_monitor.account_provider_status(),
                    "account_data_coverage": state.dex_monitor.account_data_coverage(),
                    "route_blocker_counts": state.dex_monitor.route_blocker_counts(),
                    "route_profitability_funnel_total": dict(
                        dex_stats.route_profitability_funnel_total
                    ),
                    "route_base_fee_telemetry": dict(
                        dex_stats.route_base_fee_telemetry
                    ),
                    "route_quoteability_blockers_total": dict(
                        dex_stats.route_quoteability_blockers_total
                    ),
                    "auto_route_scan_totals": dict(state._auto_route_scan_totals),
                    "healthy_account_subscriptions": dex_stats.healthy_account_subscriptions,
                    "account_subscriptions": dex_stats.account_subscriptions,
                    "desired_account_subscriptions": dex_stats.desired_account_subscriptions,
                    "route_graph_edge_status": {
                        market.pool_address: {
                            "selected": market.pool_address in selected_addresses,
                            "live": market.pool_address in selected_addresses & accepted_addresses,
                            "quote_ready": market.pool_address in quote_ready_addresses,
                        }
                        for market in catalog_markets
                        if market.pool_address in listener_eligible_addresses
                    },
                    "listener_eligible_pool_count": listener_eligible_pool_count,
                    "selected_pool_count": selected_pool_count,
                    "qualifying_mint_count": len(qualifying_mints),
                    "route_calculations_enabled": state.dex_monitor.route_calculations_enabled,
                    "route_calculation_count_last": dex_stats.route_calculation_count_last,
                    "route_evaluated_count_total": dex_stats.route_evaluated_count_total,
                    "route_evaluated_count_last": dex_stats.route_evaluated_count_last,
                    "route_opportunity_count_last": dex_stats.route_opportunity_count_last,
                    "route_quote_ready_pool_count_last": dex_stats.route_quote_ready_pool_count_last,
                    "route_quote_ready_mint_count_last": dex_stats.route_quote_ready_mint_count_last,
                }
                diagnostics_cache = diagnostics
                diagnostics_cache_at = monotonic()
            if queued_markets or route_rows or route_stats_pending or account_status:
                message = {
                    "type": "dashboard_update",
                    "markets": [item["market"] for item in queued_markets],
                }
                message.update(encode_route_estimates_for_browser(route_rows))
                if account_status:
                    message["account_subscription_status"] = account_status
                if diagnostics is not None:
                    message["diagnostics"] = diagnostics
                if route_stats_pending:
                    message.update(
                        route_profitability_funnel_total=dict(
                            state.dex_monitor.stats.route_profitability_funnel_total
                        ),
                        route_base_fee_telemetry=dict(
                            state.dex_monitor.stats.route_base_fee_telemetry
                        ),
                        route_quoteability_blockers_total=dict(
                            state.dex_monitor.stats.route_quoteability_blockers_total
                        ),
                        auto_route_scan_totals=dict(state._auto_route_scan_totals),
                    )
                # Route-only refreshes must update the dashboard even when no
                # pool market row changed; otherwise the client can keep showing
                # the initial route counters indefinitely.
                if diagnostics is None:
                    dex_stats = state.dex_monitor.stats
                    diagnostics = {
                        "route_calculations_enabled": state.dex_monitor.route_calculations_enabled,
                        "healthy_account_subscriptions": dex_stats.healthy_account_subscriptions,
                        "account_subscriptions": dex_stats.account_subscriptions,
                        "desired_account_subscriptions": dex_stats.desired_account_subscriptions,
                        "account_provider_status": state.dex_monitor.account_provider_status(),
                        "route_calculation_count_last": dex_stats.route_calculation_count_last,
                        "route_evaluated_count_total": dex_stats.route_evaluated_count_total,
                        "route_evaluated_count_last": dex_stats.route_evaluated_count_last,
                        "route_opportunity_count_last": dex_stats.route_opportunity_count_last,
                    }
                message["diagnostics"] = diagnostics
                await websocket.send_json(message)
    except WebSocketDisconnect:
        return
    except RuntimeError as exc:
        # A client can close while a snapshot is being serialized or sent.
        # Starlette raises RuntimeError when a websocket.send follows close,
        # rather than raising WebSocketDisconnect from send_json().
        if "after sending 'websocket.close'" not in str(exc):
            raise
        return
    finally:
        state._remove_websocket_client(updates)
        receiver.cancel()
        await asyncio.gather(receiver, return_exceptions=True)


def _history_for_exchange(
    exchange_id: str, symbol: str, start: date, end: date, timeframe: str
) -> tuple[pd.DataFrame, dict[str, str] | None]:
    try:
        frame = fetch_crypto_ohlcv(
            [exchange_id], symbol, start, end + timedelta(days=1), timeframe=timeframe
        )
        return frame, None
    except Exception as exc:
        return pd.DataFrame(), {
            "market": SUPPORTED_EXCHANGES.get(exchange_id, exchange_id),
            "exchange_id": exchange_id,
            "error": str(exc),
        }


@app.get("/api/history")
async def history(
    symbol: str,
    start: date,
    end: date,
    timeframe: str = Query("1h"),
    exchanges: str = Query(""),
) -> dict[str, Any]:
    await _ensure_initialized()
    if not state.centralized_enabled:
        return {
            "rows": [],
            "errors": [{"error": "Centralized market data is disabled."}],
        }
    if end <= start:
        return {"rows": [], "errors": [{"error": "End date must be after start date."}]}
    requested = [item.strip().lower() for item in exchanges.split(",") if item.strip()]
    normalized_symbol = symbol.strip().upper().replace("-", "/")
    supported_for_symbol = set(state.symbol_exchanges.get(normalized_symbol, []))
    selected = [
        item
        for item in requested
        if item in state.available_exchanges and item in supported_for_symbol
    ]
    if not selected:
        selected = [item for item in state.available_exchanges if item in supported_for_symbol]
    if normalized_symbol not in state.symbols:
        return {
            "rows": [],
            "errors": [{"error": "That coin pair is not in the discovered market set."}],
        }
    results = await asyncio.gather(
        *(
            asyncio.to_thread(
                _history_for_exchange, exchange, normalized_symbol, start, end, timeframe
            )
            for exchange in selected
        )
    )
    frames = [frame for frame, error in results if not frame.empty]
    errors = [error for _, error in results if error is not None]
    unavailable_requested = [
        item
        for item in requested
        if item in SUPPORTED_EXCHANGES and item not in state.available_exchanges
    ]
    errors.extend(
        error
        for error in state.discovery_errors
        if error.get("exchange_id") in unavailable_requested
    )
    if not frames:
        return {"rows": [], "errors": errors or [{"error": "No historical candles were returned."}]}
    combined = pd.concat(frames, ignore_index=True)
    rows = [
        {
            "timestamp": row.timestamp.isoformat(),
            "exchange": SUPPORTED_EXCHANGES.get(row.exchange_id, row.exchange_id),
            "exchange_id": row.exchange_id,
            "close": float(row.close),
        }
        for row in combined.itertuples()
    ]
    return {"rows": rows, "errors": errors}


