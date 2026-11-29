"""Dedicated real-time browser dashboard for public crypto market research."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import resource
import threading
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path
from threading import Lock
from time import monotonic, time
from typing import Any
from urllib.parse import urlsplit

import pandas as pd
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

from .crypto_data import (
    CryptoQuoteSnapshot,
    CryptoWebSocketManager,
    fetch_crypto_ohlcv,
    fetch_crypto_symbol_coverage,
    fetch_crypto_trading_fees,
)
from .dex_market_data import (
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
WEB_DIRECTORY = Path(__file__).with_name("web_dashboard")
FRESHNESS_SECONDS = 30.0
VISIBLE_PAYLOAD_CACHE_SECONDS = 0.5
OFFSCREEN_PAYLOAD_CACHE_SECONDS = 2.0
MINIMUM_MARKET_COVERAGE = 2
DEX_FRESHNESS_SECONDS = 90.0
DEX_OPPORTUNITY_MAX_AGE_SECONDS = 90.0
MIN_DEX_ROUTE_LIQUIDITY_USD = 1_000.0
DEX_OUTLIER_SPREAD_BPS = 500.0
SOLANA_MINTS = {
    "So11111111111111111111111111111111111111112": "SOL",
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v": "USDC",
    "Es9vMFrzaCERmJfrF4H2FYD4qv8fXfYt4JxY8D9uJc5": "USDT",
}


def _env_flag(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() not in {"0", "false", "no", "off"}


def _cached_rooted_routes(
    routes: Iterable[Iterable[str]], markets: Iterable[DexMarketSnapshot], root: str, max_depth: int
) -> list[dict[str, Any]]:
    """Order cached route pool sets into display paths rooted at one mint."""
    endpoints = {
        market.pool_address: (market.base_mint, market.quote_mint)
        for market in markets
        if market.base_mint and market.quote_mint and market.base_mint != market.quote_mint
    }
    result: list[dict[str, Any]] = []
    for route in routes:
        pools = tuple(route)
        if not 2 <= len(pools) <= max_depth or any(pool not in endpoints for pool in pools):
            continue
        ordered: tuple[str, ...] | None = None
        mint_path: tuple[str, ...] | None = None
        # Cached route candidates contain pool identities, not traversal order.
        # Reconstruct only their display order; do not search the catalog graph.
        for first in pools:
            left, right = endpoints[first]
            if root not in (left, right):
                continue
            next_mint = right if left == root else left

            def follow(current: str, remaining: tuple[str, ...], path: tuple[str, ...], mints: tuple[str, ...]):
                if not remaining:
                    return (path, mints) if current == root else None
                for pool in remaining:
                    a, b = endpoints[pool]
                    if current not in (a, b):
                        continue
                    following = b if current == a else a
                    found = follow(following, tuple(item for item in remaining if item != pool), (*path, pool), (*mints, following))
                    if found:
                        return found
                return None

            found = follow(next_mint, tuple(pool for pool in pools if pool != first), (first,), (root, next_mint))
            if found:
                ordered, mint_path = found
                break
        if ordered and mint_path:
            result.append({"pools": list(ordered), "mints": list(mint_path)})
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
        self._websocket_pending_snapshots: set[asyncio.Queue[Any]] = set()
        self._auto_simulation_queue: asyncio.Queue[tuple[str, tuple[Any, ...]]] | None = None
        self._auto_simulation_task: asyncio.Task[None] | None = None
        self._auto_simulation_signatures: dict[str, tuple[Any, ...]] = {}
        self._auto_simulation_queued: set[str] = set()
        self._ws_pool_rows_received = 0
        self._ws_pool_rows_coalesced = 0
        self._ws_pool_rows_sent = 0
        self.manager.event_callback = self.notify_websocket_clients
        ws_urls = tuple(
            value.strip()
            for value in os.getenv("SOLANA_WS_URLS", "").split(",")
            if value.strip()
        ) or (os.getenv("SOLANA_WS_URL", "wss://api.mainnet-beta.solana.com"),)
        try:
            provider_config = json.loads(os.getenv("SOLANA_WS_PROVIDER_CONFIG", "{}"))
            if not isinstance(provider_config, dict):
                raise ValueError("must be a JSON object keyed by provider hostname")
        except (json.JSONDecodeError, ValueError) as exc:
            logger.warning("Ignoring invalid SOLANA_WS_PROVIDER_CONFIG: %s", exc)
            provider_config = {}
        self.dex_monitor = SolanaDexMarketMonitor(
            catalog=SolanaDexCatalog(),
            websocket_url=ws_urls[0],
            websocket_urls=ws_urls,
            websocket_provider_config=provider_config,
            refresh_interval=float(os.getenv("SOLANA_DEX_REFRESH_SECONDS", "30")),
            rpc_discovery_enabled=False,
            route_calculations_enabled=True,
            event_callback=self.notify_websocket_clients,
        )
        self.dex_monitor.route_base_mints = {WRAPPED_SOL_MINT}
        self.dex_task: asyncio.Task[None] | None = None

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
            self._full_payload = None
            self._visible_cache_payload = None
        elif event.get("market", {}).get("market_id"):
            self._ws_pool_rows_received += 1
        elif event.get("type") == "route_estimates":
            self._queue_profitable_route_simulations(event.get("routes", ()))
        for queue in tuple(self._websocket_clients):
            if event is None:
                self._websocket_pending_snapshots.add(queue)
                self._websocket_pending_markets[queue].clear()
                self._websocket_pending_routes[queue].clear()
            elif event.get("type") == "route_estimates":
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
                    if market_id in pending:
                        self._ws_pool_rows_coalesced += 1
                    pending[market_id] = {
                        "market": market,
                        "source": event.get("source"),
                        "received_at_epoch_ms": event.get("received_at_epoch_ms"),
                        "queued_at": monotonic(),
                        "queued_at_epoch_ms": int(time() * 1000),
                    }
            if queue.empty():
                queue.put_nowait(None)

    def _queue_profitable_route_simulations(self, routes: Any) -> None:
        queue = self._auto_simulation_queue
        if queue is None:
            return
        supported_kinds = {
            "pumpswap:cpmm",
            "raydium:cpmm",
            "raydium:clmm",
            "meteora:dlmm",
            "meteora:dynamic_amm",
            "meteora:dynamic_bonding_curve",
        }
        for route in routes:
            route_id = route.get("route_id")
            if not route_id:
                continue
            if (
                not route.get("all_in_available")
                or route.get("stale")
                or route.get("no_trade")
                or int(route.get("profit_raw") or 0) <= 0
            ):
                self._auto_simulation_signatures.pop(route_id, None)
                continue
            legs = route.get("legs") or ()
            if not legs or any(
                f"{str(leg.get('dex_id') or '').lower()}:{str(leg.get('kind') or '').lower()}"
                not in supported_kinds
                for leg in legs
            ):
                continue
            signature = (
                tuple(route.get("pool_addresses") or ()),
                route.get("amount_in_raw"),
                route.get("amount_out_raw"),
                route.get("profit_raw"),
                route.get("network_fee_lamports"),
                tuple((leg.get("pool_address"), leg.get("slot")) for leg in legs),
            )
            if (
                self._auto_simulation_signatures.get(route_id) == signature
                or route_id in self._auto_simulation_queued
            ):
                continue
            try:
                queue.put_nowait((route_id, signature))
            except asyncio.QueueFull:
                logger.warning("Automatic route simulation queue is full; skipped route %s", route_id)
                continue
            self._auto_simulation_queued.add(route_id)
            self._auto_simulation_signatures[route_id] = signature

    async def auto_simulation_loop(self) -> None:
        queue = self._auto_simulation_queue
        if queue is None:
            return
        while True:
            route_id, _signature = await queue.get()
            try:
                result = await asyncio.to_thread(
                    self.dex_monitor.simulate_route_transaction,
                    route_id,
                )
                if result.get("err") is None:
                    logger.info(
                        "Automatic route transaction simulation succeeded: route=%s units=%s",
                        route_id,
                        result.get("unitsConsumed"),
                    )
                else:
                    logger.warning(
                        "Automatic route transaction simulation failed: route=%s err=%s logs=%s",
                        route_id,
                        result.get("err"),
                        result.get("logs"),
                    )
            except Exception as exc:
                # The route can become stale after it is queued but before the
                # worker resolves its live transaction context. Allow the next
                # route estimate to enqueue it again, even when its economics
                # are unchanged.
                if "stale pool quotes" in str(exc):
                    self._auto_simulation_signatures.pop(route_id, None)
                logger.warning(
                    "Automatic route transaction simulation could not run: route=%s error=%s",
                    route_id,
                    exc,
                )
            finally:
                self._auto_simulation_queued.discard(route_id)
                queue.task_done()

    def _register_websocket_client(self) -> asyncio.Queue[Any]:
        self._websocket_loop = asyncio.get_running_loop()
        queue: asyncio.Queue[None] = asyncio.Queue()
        self._websocket_clients.add(queue)
        self._websocket_pending_markets[queue] = {}
        self._websocket_pending_routes[queue] = {}
        return queue

    def _remove_websocket_client(self, queue: asyncio.Queue[None]) -> None:
        self._websocket_clients.discard(queue)
        self._websocket_pending_markets.pop(queue, None)
        self._websocket_pending_routes.pop(queue, None)
        self._websocket_pending_snapshots.discard(queue)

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
        markets, health = self.dex_monitor.snapshot()
        catalog_markets = self.dex_monitor.catalog_markets_snapshot()
        catalog_token_count = len(
            {mint for market in catalog_markets for mint in (market.base_mint, market.quote_mint)}
        )
        executable_opportunities = self.dex_monitor.route_opportunities_snapshot()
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
            address for route in executable_opportunities
            if route.get("all_in_available")
            for address in route.get("pool_addresses", ())
        }
        quote_ready_addresses = getattr(
            self.dex_monitor, "_last_pool_quote_ready_addresses", set()
        )
        all_graph_pools = [market for market in catalog_markets if market.pool_address in cycle_pool_addresses]
        all_graph_mints = sorted({mint for market in all_graph_pools for mint in (market.base_mint, market.quote_mint)})
        selected_base_mints = {WRAPPED_SOL_MINT}
        cycle_depth = int(getattr(self.dex_monitor, "route_graph_max_depth", 4))
        listener_eligible_markets = self.dex_monitor._listener_eligible_markets()
        visible_cycle_pools = {
            market.pool_address for market in listener_eligible_markets
        }
        graph_pools = [market for market in all_graph_pools if market.pool_address in visible_cycle_pools]
        graph_mints = sorted({mint for market in graph_pools for mint in (market.base_mint, market.quote_mint)})
        mint_symbols = {}
        for market in all_graph_pools:
            mint_symbols.setdefault(market.base_mint, market.base_symbol)
            mint_symbols.setdefault(market.quote_mint, market.quote_symbol)
        mint_symbols.update({mint: symbol for mint, symbol in SOLANA_MINTS.items() if mint in all_graph_mints})
        catalog = getattr(self.dex_monitor, "catalog", None)
        load_token_metadata = getattr(catalog, "load_token_metadata", None)
        token_metadata = load_token_metadata() if callable(load_token_metadata) else {}

        def ticker_for(mint: str | None, fallback: str | None = None) -> str:
            if not mint:
                return fallback or "unknown"
            mapped = token_metadata.get(mint, {}).get("symbol")
            return str(mapped or SOLANA_MINTS.get(mint) or fallback or mint[:8])

        for mint in all_graph_mints:
            metadata = token_metadata.get(mint, {})
            if metadata.get("symbol"):
                mint_symbols[mint] = metadata["symbol"]
        graph_snapshot = {
            "nodes": [{"mint": mint, "symbol": token_metadata.get(mint, {}).get("symbol") or mint_symbols.get(mint) or mint[:8],
                       "name": token_metadata.get(mint, {}).get("name")} for mint in graph_mints],
            "mint_options": [{"mint": mint,
                              "symbol": token_metadata.get(mint, {}).get("symbol") or mint_symbols.get(mint) or mint[:8]}
                             for mint in all_graph_mints],
            "edges": [{"pool": market.pool_address, "dex": market.dex_id,
                       "source": market.base_mint, "target": market.quote_mint,
                       "pool_fee_bps": market.pool_fee_bps if market.pool_fee_source else None,
                       "pool_fee_source": market.pool_fee_source,
                       "selected": market.pool_address in selected_addresses,
                       "live": market.pool_address in live_addresses,
                       "quote_ready": market.pool_address in quote_ready_addresses,
                       "route_estimate_available": market.pool_address in route_estimate_addresses,
                       "quote_blocker": getattr(self.dex_monitor, "_last_pool_quote_blockers", {}).get(market.pool_address)}
                      for market in graph_pools],
            "cycles": _cached_rooted_routes(
                getattr(self.dex_monitor, "_listener_route_candidates", ()),
                all_graph_pools,
                WRAPPED_SOL_MINT,
                cycle_depth,
            ),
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
                    (candidate for candidate in pool_states.values()
                     if candidate.curve_config == related or candidate.fee_config_address == related),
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
                "route_opportunity_count_last": self.dex_monitor.stats.route_opportunity_count_last,
                "route_quote_ready_pool_count_last": self.dex_monitor.stats.route_quote_ready_pool_count_last,
                "route_quote_ready_mint_count_last": self.dex_monitor.stats.route_quote_ready_mint_count_last,
                "route_recompute_count": self.dex_monitor.stats.route_recompute_count,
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
            row["base_symbol"] = ticker_for(row.get("base_mint"), row.get("base_symbol"))
            row["quote_symbol"] = ticker_for(row.get("quote_mint"), row.get("quote_symbol"))
            native_unit_mint = (
                WRAPPED_SOL_MINT
                if row.get("source") == "geckoterminal"
                else row.get("quote_mint")
            )
            row["price_native_unit_mint"] = native_unit_mint
            row["price_native_unit_symbol"] = ticker_for(
                native_unit_mint,
                "SOL" if native_unit_mint == WRAPPED_SOL_MINT else row.get("quote_symbol"),
            )
            validation = row.get("liquidity_validation") or {}
            validation["reserve_a_symbol"] = ticker_for(
                validation.get("reserve_a_mint"), validation.get("reserve_a_symbol")
            )
            validation["reserve_b_symbol"] = ticker_for(
                validation.get("reserve_b_mint"), validation.get("reserve_b_symbol")
            )
            row["liquidity_validation"] = validation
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
                self.dex_monitor.start(
                    onchain=os.getenv("SOLANA_DEX_ONCHAIN", "1").strip().lower()
                    not in {"0", "false", "no"}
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
        if self._auto_simulation_task is not None:
            self._auto_simulation_task.cancel()
            await asyncio.gather(self._auto_simulation_task, return_exceptions=True)
            self._auto_simulation_task = None
        if self.dex_task is not None:
            self.dex_task.cancel()
            await asyncio.gather(self.dex_task, return_exceptions=True)
            self.dex_task = None
        await self.dex_monitor.stop()
        if self.dex_monitor.catalog is not None:
            self.dex_monitor.catalog.close()
        if self.publisher_task is not None:
            self.publisher_task.cancel()
            await asyncio.gather(self.publisher_task, return_exceptions=True)
        if self.centralized_enabled:
            await asyncio.to_thread(self.manager.stop)
        await self.redis_store.close()

state = _DashboardState(centralized_enabled=False)
app = FastAPI(title="Crypto Market Explorer", docs_url="/api/docs")


async def _ensure_initialized() -> None:
    await asyncio.to_thread(state.initialize)


@app.on_event("shutdown")
async def shutdown() -> None:
    await state.shutdown()


@app.on_event("startup")
async def startup() -> None:
    state._websocket_loop = asyncio.get_running_loop()
    state._auto_simulation_queue = asyncio.Queue(maxsize=256)
    state._auto_simulation_task = asyncio.create_task(state.auto_simulation_loop())
    if state.centralized_enabled:
        state.publisher_task = asyncio.create_task(state.publish_loop())
    else:
        state.dex_task = asyncio.create_task(
            state.dex_monitor.start(onchain=_env_flag("SOLANA_DEX_ONCHAIN", default=True))
        )


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(WEB_DIRECTORY / "index.html")


@app.get("/diagnostics")
async def websocket_diagnostics() -> FileResponse:
    return FileResponse(WEB_DIRECTORY / "diagnostics.html")


@app.get("/api/config")
async def config() -> dict[str, Any]:
    await _ensure_initialized()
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
            "source": "Solana WebSocket account updates",
            "websocket_rpc_default": "wss://api.mainnet-beta.solana.com",
            "monitor_onchain": os.getenv("SOLANA_DEX_ONCHAIN", "1"),
        },
        "redis": {"connected": False, "disabled": True},
    }


@app.post("/api/dex/routes/simulate")
async def simulate_dex_route(payload: dict[str, Any]) -> dict[str, Any]:
    """Simulate a current profitable DEX route without signing or submitting it."""
    await _ensure_initialized()
    route_id = payload.get("route_id")
    if not isinstance(route_id, str) or not route_id:
        raise HTTPException(status_code=422, detail="route_id is required")
    if state.dex_monitor is None:
        raise HTTPException(status_code=409, detail="Solana DEX monitor is unavailable")
    try:
        result = await asyncio.to_thread(
            state.dex_monitor.simulate_route_transaction,
            route_id,
            payer=payload.get("payer"),
            slippage_bps=int(payload.get("slippage_bps", 50)),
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


@app.websocket("/ws/quotes")
async def quotes(websocket: WebSocket) -> None:
    await websocket.accept()
    visible_symbols: set[str] = set()
    updates = state._register_websocket_client()

    async def receive_preferences() -> None:
        nonlocal visible_symbols
        while True:
            message = await websocket.receive_json()
            if message.get("type") == "route_base_mints":
                changed = state.dex_monitor.set_route_base_mints(
                    {WRAPPED_SOL_MINT}
                )
                if changed:
                    state.notify_websocket_clients()
                continue
            if message.get("type") == "route_cycle_depth":
                depth = max(2, min(4, int(message.get("depth", 4))))
                changed = state.dex_monitor.set_route_graph_max_depth(depth)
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
    try:
        await _ensure_initialized()
        await websocket.send_json(
            await state.snapshot(visible_symbols, prefer_memory_quotes=True)
        )
        previous_send_ms: float | None = None
        while True:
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
            snapshot_pending = updates in state._websocket_pending_snapshots
            state._websocket_pending_snapshots.discard(updates)
            if snapshot_pending:
                await websocket.send_json(
                    await state.snapshot(visible_symbols, prefer_memory_quotes=True)
                )
                state._websocket_pending_routes[updates].clear()
            if queued_markets:
                send_started = monotonic()
                oldest = min(item["queued_at"] for item in queued_markets)
                state._ws_pool_rows_sent += len(queued_markets)
                dex_stats = state.dex_monitor.stats
                recent_handler = dex_stats.recent_handler_summary()
                catalog_markets = state.dex_monitor.catalog_markets_snapshot()
                active_mints = {
                    mint
                    for market in catalog_markets
                    if state.dex_monitor._pool_is_active(market)
                    for mint in (market.base_mint, market.quote_mint)
                }
                active_pool_count = sum(
                    state.dex_monitor._pool_is_active(market)
                    for market in catalog_markets
                )
                qualifying_mints = state.dex_monitor.listener_qualified_mints_snapshot()
                listener_eligible_pool_count = len(
                    state.dex_monitor._listener_eligible_markets()
                )
                selected_pool_count = len(state.dex_monitor._listener_selected_pool_addresses)
                catalog_dexes_by_mint: dict[str, set[str]] = defaultdict(set)
                for market in catalog_markets:
                    dex_id = normalize_dex_id(market.dex_id)
                    for mint in {market.base_mint, market.quote_mint}:
                        if mint:
                            catalog_dexes_by_mint[mint].add(dex_id)
                feed_descriptors = state.dex_monitor._account_descriptors
                feed_roles = state.dex_monitor._account_roles
                feed_states = state.dex_monitor._pool_states
                feed_dex_by_pool = {market.pool_address: market.dex_id for market in catalog_markets}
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
                        related_state = feed_states.get(related) or next(
                            (candidate for candidate in feed_states.values()
                             if candidate.curve_config == related or candidate.fee_config_address == related),
                            None,
                        )
                        dex_id = related_state.dex_id if related_state is not None else "shared / config"
                    by_dex = feed_dex_counts.setdefault(dex_id, {})
                    by_dex[kind] = by_dex.get(kind, 0) + 1
                unclassified = len(set(feed_descriptors) - classified)
                if unclassified:
                    feed_counts["unclassified"] += unclassified
                await websocket.send_json({
                    "type": "dex_markets",
                    "markets": [item["market"] for item in queued_markets],
                    "diagnostics": {
                        "queued_at_epoch_ms": min(item["queued_at_epoch_ms"] for item in queued_markets),
                        "queue_ms": max(0.0, (send_started - oldest) * 1000),
                        "pending_pools": len(queued_markets),
                        "previous_send_ms": previous_send_ms,
                        "sources": sorted({item["source"] for item in queued_markets if item["source"]}),
                        "oldest_received_at_epoch_ms": min(
                            (item["received_at_epoch_ms"] for item in queued_markets if item["received_at_epoch_ms"] is not None),
                            default=None,
                        ),
                        "sent_at_epoch_ms": int(time() * 1000),
                        "pool_rows_received": state._ws_pool_rows_received,
                        "pool_rows_coalesced": state._ws_pool_rows_coalesced,
                        "pool_rows_sent": state._ws_pool_rows_sent,
                        "onchain_updates": dex_stats.onchain_updates,
                        "account_messages_per_second": dex_stats.account_messages_per_second,
                        "account_notification_bytes_per_second": dex_stats.account_notification_bytes_per_second,
                        "account_feeds_by_type": dict(feed_counts),
                        "account_feeds_by_dex": feed_dex_counts,
                        "account_feed_descriptor_count": len(feed_descriptors),
                        "account_feed_unclassified_count": unclassified,
                        "account_provider_status": state.dex_monitor.account_provider_status(),
                        "account_data_coverage": state.dex_monitor.account_data_coverage(),
                        "state_lock": state.dex_monitor.state_lock_diagnostics(),
                        "route_blocker_counts": state.dex_monitor.route_blocker_counts(),
                        "program_messages_per_second": 0,
                        "healthy_subscriptions": dex_stats.healthy_subscriptions,
                        "subscriptions": dex_stats.subscriptions,
                        "healthy_account_subscriptions": dex_stats.healthy_account_subscriptions,
                        "account_subscriptions": dex_stats.account_subscriptions,
                        "last_error": dex_stats.last_error,
                        "program_handler_ms_total": dex_stats.program_handler_ms_total,
                        "program_handler_count": dex_stats.program_handler_count,
                        "account_handler_ms_total": dex_stats.account_handler_ms_total,
                        "account_handler_count": dex_stats.account_handler_count,
                        "account_role_ms_total": dex_stats.account_role_ms_total,
                        "account_role_count": dex_stats.account_role_count,
                        "monitor_uptime_seconds": max(
                            0.0, monotonic() - state.dex_monitor.started_monotonic
                        ),
                        "program_decode_ms_total": dex_stats.program_decode_ms_total,
                        "program_decode_count": dex_stats.program_decode_count,
                        "program_decoded_pool_count": dex_stats.program_decoded_pool_count,
                        "program_non_pool_notifications_skipped": dex_stats.program_non_pool_notifications_skipped,
                        "program_unmonitored_skipped": dex_stats.program_unmonitored_skipped,
                        "program_distinct_pools_seen": len(dex_stats.program_pool_addresses_seen),
                        "eligible_pool_count": listener_eligible_pool_count,
                        "listener_eligible_pool_count": listener_eligible_pool_count,
                        "listener_pool_count": selected_pool_count,
                        "selected_pool_count": selected_pool_count,
                        "qualifying_mint_count": len(qualifying_mints),
                        "catalog_pool_count": len(catalog_markets),
                        "active_pool_count": active_pool_count,
                        "active_token_count": len(active_mints),
                        "cycle_mint_count": len(qualifying_mints),
                        "catalog_token_count": len(catalog_dexes_by_mint),
                        "rpc_discovered_pool_count": dex_stats.onchain_catalog_pools,
                        "rpc_discovery_enabled": state.dex_monitor.rpc_discovery_enabled,
                        "rpc_requests": state.dex_monitor.onchain_discovery.rpc_requests,
                        "rpc_failures": state.dex_monitor.onchain_discovery.rpc_failures,
                        "rpc_last_error": state.dex_monitor.onchain_discovery.last_error,
                        "liquidity_validated_pools": dex_stats.liquidity_validated_pools,
                        "liquidity_pending_pools": dex_stats.liquidity_pending_pools,
                        "liquidity_unsupported_pools": dex_stats.liquidity_unsupported_pools,
                        "liquidity_stale_pools": dex_stats.liquidity_stale_pools,
                        "liquidity_oldest_validation_age_seconds": dex_stats.liquidity_oldest_validation_age_seconds,
                        "route_calculations_enabled": state.dex_monitor.route_calculations_enabled,
                        "route_base_mints": [WRAPPED_SOL_MINT],
                        "route_graph_max_depth": state.dex_monitor.route_graph_max_depth,
                        "program_apply_ms_total": dex_stats.program_apply_ms_total,
                        "program_apply_count": dex_stats.program_apply_count,
                        "program_market_rows_published": dex_stats.program_market_rows_published,
                        "route_recompute_ms_total": dex_stats.route_recompute_ms_total,
                        "route_recompute_lock_wait_ms_total": dex_stats.route_recompute_lock_wait_ms_total,
                        "route_recompute_count": dex_stats.route_recompute_count,
                        "route_calculation_count_total": dex_stats.route_calculation_count_total,
                        "route_calculation_count_last": dex_stats.route_calculation_count_last,
                        "route_matrix_rebuild_count": dex_stats.route_matrix_rebuild_count,
                        "route_dirty_count_last": dex_stats.route_dirty_count_last,
                        "route_evaluated_count_total": dex_stats.route_evaluated_count_total,
                        "route_evaluated_count_last": dex_stats.route_evaluated_count_last,
                        "route_stale_count": dex_stats.route_stale_count,
                        "route_opportunity_count_last": dex_stats.route_opportunity_count_last,
                        "route_quote_ready_pool_count_last": dex_stats.route_quote_ready_pool_count_last,
                        "route_quote_ready_mint_count_last": dex_stats.route_quote_ready_mint_count_last,
                        "route_calculations_enabled": state.dex_monitor.route_calculations_enabled,
                        "stage_ms_total": dex_stats.stage_ms_total,
                        "stage_ms_max": dex_stats.stage_ms_max,
                        "stage_call_count": dex_stats.stage_call_count,
                        "slow_route_evaluations": state.dex_monitor.slow_route_evaluations(),
                        "recent_handler": recent_handler,
                    },
                })
            pending_routes = state._websocket_pending_routes.get(updates, {})
            if pending_routes:
                route_rows = list(pending_routes.values())
                pending_routes.clear()
                send_started = monotonic()
                await websocket.send_json({"type": "route_estimates", "routes": route_rows})
                previous_send_ms = (monotonic() - send_started) * 1000
                continue
    except WebSocketDisconnect:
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


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    uvicorn.run(
        "quant_research.web_dashboard:app",
        host="127.0.0.1",
        port=8501,
        reload=False,
        access_log=False,
        # Route snapshots can contain thousands of estimates. The Activity
        # Monitor sample showed zlib deflate dominating the event-loop CPU;
        # this dashboard is localhost-only, so avoid per-message compression.
        ws_per_message_deflate=False,
    )
