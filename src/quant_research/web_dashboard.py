"""Dedicated real-time browser dashboard for public crypto market research."""

from __future__ import annotations

import asyncio
import math
import os
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path
from threading import Lock
from time import monotonic
from typing import Any

import pandas as pd
import uvicorn
from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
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
    DexMarketSnapshot,
    DexScreenerClient,
    GeckoTerminalClient,
    SolanaDexMarketMonitor,
)
from .redis_store import RedisQuoteStore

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


def _dex_discrepancy_rows(
    markets: list[DexMarketSnapshot], snapshots: list[CryptoQuoteSnapshot]
) -> list[dict[str, Any]]:
    """Compare indicative pool prices without turning them into order books."""

    by_mint: dict[str, list[tuple[DexMarketSnapshot, float, str]]] = defaultdict(list)
    for market in markets:
        for mint, price, symbol in (
            (market.base_mint, market.price_usd, market.base_symbol),
            (market.quote_mint, market.quote_price_usd, market.quote_symbol),
        ):
            if price is not None and price > 0:
                by_mint[mint].append((market, price, symbol))

    cex_by_symbol: dict[str, list[float]] = defaultdict(list)
    for snapshot in snapshots:
        quote_currency = snapshot.quote_currency.upper()
        if quote_currency not in {"USD", "USDT", "USDC"}:
            continue
        if snapshot.bid > 0 and snapshot.ask > 0:
            base_symbol = snapshot.symbol.split("/", 1)[0].upper()
            cex_by_symbol[base_symbol].append((snapshot.bid + snapshot.ask) / 2.0)

    rows: list[dict[str, Any]] = []
    for mint, pool_rows in by_mint.items():
        if len(pool_rows) < 2:
            continue
        pool_prices = sorted(price for _, price, _ in pool_rows)
        reference = float(pd.Series(pool_prices).median())
        low = pool_prices[0]
        high = pool_prices[-1]
        pool_spread = (high / low - 1.0) * 100.0 if low else None
        canonical_symbol = SOLANA_MINTS.get(mint) or pool_rows[0][2]
        cex_prices = cex_by_symbol.get((canonical_symbol or "").upper(), [])
        cex_reference = float(pd.Series(cex_prices).median()) if cex_prices else None
        for market, price, symbol in pool_rows:
            comparison = "dex-pool median"
            comparison_reference = reference
            if cex_reference is not None:
                comparison = "pool vs centralized midpoint"
                comparison_reference = cex_reference
            rows.append(
                {
                    "token": canonical_symbol or symbol,
                    "base_mint": mint,
                    "pool_address": market.pool_address,
                    "dex_id": market.dex_id,
                    "symbol": market.symbol,
                    "price_usd": price,
                    "reference_price_usd": comparison_reference,
                    "discrepancy_pct": (
                        (price / comparison_reference - 1.0) * 100.0
                        if comparison_reference
                        else None
                    ),
                    "pool_spread_pct": pool_spread,
                    "comparison": comparison,
                    "liquidity_usd": market.liquidity_usd,
                    "volume_24h_usd": market.volume_24h_usd,
                    "freshness_seconds": market.freshness_seconds,
                    "source": market.source,
                }
            )
    return sorted(
        rows,
        key=lambda row: abs(row["discrepancy_pct"] or 0.0),
        reverse=True,
    )[:500]


def _dex_opportunity_rows(markets: list[DexMarketSnapshot]) -> list[dict[str, Any]]:
    """Build directional, fee-aware routes from indicative pool prices."""

    max_age_seconds = max(
        0.0,
        _env_float(
            "SOLANA_DEX_OPPORTUNITY_MAX_AGE_SECONDS",
            DEX_OPPORTUNITY_MAX_AGE_SECONDS,
        ),
    )
    minimum_liquidity_usd = max(
        0.0,
        _env_float(
            "SOLANA_DEX_MIN_ROUTE_LIQUIDITY_USD",
            MIN_DEX_ROUTE_LIQUIDITY_USD,
        ),
    )
    by_mint: dict[str, list[tuple[DexMarketSnapshot, float, str]]] = defaultdict(list)
    for market in markets:
        for mint, price, symbol in (
            (market.base_mint, market.price_usd, market.base_symbol),
            (market.quote_mint, market.quote_price_usd, market.quote_symbol),
        ):
            if price is not None and price > 0:
                by_mint[mint].append((market, price, symbol))

    routes: list[dict[str, Any]] = []
    for mint, pool_rows in by_mint.items():
        cross_dex_pairs = [
            (buy, sell)
            for buy in pool_rows
            for sell in pool_rows
            if buy[0].dex_id != sell[0].dex_id and sell[1] > buy[1]
        ]
        if not cross_dex_pairs:
            continue
        (buy_market, buy_price, buy_symbol), (sell_market, sell_price, _) = max(
            cross_dex_pairs,
            key=lambda pair: pair[1][1] / pair[0][1],
        )
        liquidity_values = [
            value
            for value in (buy_market.liquidity_usd, sell_market.liquidity_usd)
            if value is not None and value > 0
        ]
        route_liquidity_usd = min(liquidity_values) if len(liquidity_values) == 2 else None
        route_age_seconds = max(
            buy_market.freshness_seconds,
            sell_market.freshness_seconds,
        )
        if (
            route_liquidity_usd is None
            or route_liquidity_usd < minimum_liquidity_usd
            or route_age_seconds > max_age_seconds
        ):
            continue
        buy_fee_bps = buy_market.pool_fee_bps
        sell_fee_bps = sell_market.pool_fee_bps
        gross_spread_pct = (sell_price / buy_price - 1.0) * 100.0
        indicative_net_spread_pct = None
        if buy_fee_bps is not None and sell_fee_bps is not None:
            buy_fee = max(0.0, float(buy_fee_bps)) / 10_000.0
            sell_fee = max(0.0, float(sell_fee_bps)) / 10_000.0
            indicative_net_spread_pct = (
                (sell_price / buy_price) * (1.0 - buy_fee) * (1.0 - sell_fee) - 1.0
            ) * 100.0
        effective_spread_pct = (
            indicative_net_spread_pct if indicative_net_spread_pct is not None else gross_spread_pct
        )
        outlier = gross_spread_pct * 100.0 > DEX_OUTLIER_SPREAD_BPS
        routes.append(
            {
                "token": SOLANA_MINTS.get(mint) or buy_symbol,
                "base_mint": mint,
                "buy_dex_id": buy_market.dex_id,
                "buy_pool_address": buy_market.pool_address,
                "buy_price_usd": buy_price,
                "buy_liquidity_usd": buy_market.liquidity_usd,
                "buy_fee_bps": buy_fee_bps,
                "buy_fee_source": buy_market.pool_fee_source,
                "sell_dex_id": sell_market.dex_id,
                "sell_pool_address": sell_market.pool_address,
                "sell_price_usd": sell_price,
                "sell_liquidity_usd": sell_market.liquidity_usd,
                "sell_fee_bps": sell_fee_bps,
                "sell_fee_source": sell_market.pool_fee_source,
                "gross_spread_pct": gross_spread_pct,
                "indicative_net_spread_pct": indicative_net_spread_pct,
                "route_liquidity_usd": route_liquidity_usd,
                "freshness_seconds": route_age_seconds,
                "fee_data_complete": buy_fee_bps is not None and sell_fee_bps is not None,
                "outlier": outlier,
                "confidence": (
                    "low"
                    if outlier or indicative_net_spread_pct is None
                    else "high"
                    if route_age_seconds <= 30.0 and route_liquidity_usd >= 10_000.0
                    else "medium"
                ),
                "rank_score": effective_spread_pct
                * min(1.0, math.sqrt(route_liquidity_usd / 10_000.0)),
                "status": "indicative pool-price route",
            }
        )
    return sorted(
        routes,
        key=lambda row: (not row["outlier"], row["rank_score"]),
        reverse=True,
    )[:500]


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
        self._websocket_clients: set[asyncio.Queue[None]] = set()
        self.manager.event_callback = self.notify_websocket_clients
        self.dex_monitor = SolanaDexMarketMonitor(
            GeckoTerminalClient(
                discovery_pages=max(1, int(os.getenv("SOLANA_DEX_DISCOVERY_PAGES", "2"))),
                min_request_interval=max(
                    1.0,
                    float(os.getenv("SOLANA_DEX_API_MIN_REQUEST_SECONDS", "2")),
                ),
            ),
            websocket_url=os.getenv("SOLANA_WS_URL", "wss://api.mainnet-beta.solana.com"),
            protocol_fee_rpc_url=os.getenv(
                "SOLANA_RPC_HTTP", "https://api.mainnet-beta.solana.com"
            ),
            refresh_interval=float(os.getenv("SOLANA_DEX_REFRESH_SECONDS", "30")),
            discovery_interval=float(os.getenv("SOLANA_DEX_DISCOVERY_SECONDS", "60")),
            secondary_client=DexScreenerClient(
                profile_limit=max(1, int(os.getenv("SOLANA_DEX_SCREENER_PROFILE_LIMIT", "20")))
            ),
            max_monitored_pools=max(1, int(os.getenv("SOLANA_DEX_MAX_MONITORED_POOLS", "25"))),
            max_account_subscriptions=max(
                1, int(os.getenv("SOLANA_DEX_MAX_ACCOUNT_SUBSCRIPTIONS", "80"))
            ),
            event_callback=self.notify_websocket_clients,
        )
        self.dex_task: asyncio.Task[None] | None = None

    def notify_websocket_clients(self) -> None:
        """Wake browser feeds from socket or quote events, including worker threads."""
        loop = self._websocket_loop
        if loop is not None and loop.is_running():
            try:
                loop.call_soon_threadsafe(self._wake_websocket_clients)
            except RuntimeError:
                pass

    def _wake_websocket_clients(self) -> None:
        self._full_payload = None
        self._visible_cache_payload = None
        for queue in tuple(self._websocket_clients):
            queue.put_nowait(None)

    def _register_websocket_client(self) -> asyncio.Queue[None]:
        self._websocket_loop = asyncio.get_running_loop()
        queue: asyncio.Queue[None] = asyncio.Queue()
        self._websocket_clients.add(queue)
        return queue

    def _remove_websocket_client(self, queue: asyncio.Queue[None]) -> None:
        self._websocket_clients.discard(queue)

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
        executable_opportunities = self.dex_monitor.route_opportunities_snapshot()
        indicative_opportunities = _dex_opportunity_rows(markets)
        routes_by_pool_pair = {
            frozenset(route.get("pool_addresses", [])): route
            for route in executable_opportunities
            if len(route.get("pool_addresses", [])) == 2
        }
        for row in indicative_opportunities:
            key = frozenset((row["buy_pool_address"], row["sell_pool_address"]))
            exact = routes_by_pool_pair.get(key)
            if exact is not None:
                row["all_in_available"] = exact["all_in_available"]
                row["best_size"] = exact["best_size"]
                row["estimated_net_profit"] = exact["profit"]
                row["network_fee_usd"] = exact["network_fee_usd"]
                row["all_in_unavailable_reason"] = exact["all_in_unavailable_reason"]
            else:
                row["all_in_available"] = False
                row["best_size"] = None
                row["estimated_net_profit"] = None
                row["network_fee_usd"] = None
                row["all_in_unavailable_reason"] = (
                    "fresh exact quote state is unavailable for one or both pools"
                )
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
        prioritized_addresses = getattr(self.dex_monitor, "_prioritized_addresses", None)
        monitored_addresses = (
            set(prioritized_addresses())
            if callable(prioritized_addresses)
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
                "configured": True,
                "discovered_pools": len(markets),
                "eligible_pools": len(markets),
                "native_price_pools": sum(
                    market.source == "solana-account-notification" for market in markets
                ),
                "fresh_pools": sum(age <= DEX_FRESHNESS_SECONDS for age in ages),
                "stale_pools": sum(age > DEX_FRESHNESS_SECONDS for age in ages),
                "oldest_pool_age_seconds": max(ages, default=None),
                "api_refresh_interval_seconds": self.dex_monitor.refresh_interval,
                "discovery_interval_seconds": self.dex_monitor.discovery_interval,
                "websocket_url": self.dex_monitor.websocket_url,
                "executable_route_opportunities": len(executable_opportunities),
                "all_in_optimized_routes": all_in_available_count,
                "all_in_unavailable_routes": (
                    len(executable_opportunities) - all_in_available_count
                ),
                "indicative_price_gap_routes": len(indicative_opportunities),
                "indicative_route_max_age_seconds": max(
                    0.0,
                    _env_float(
                        "SOLANA_DEX_OPPORTUNITY_MAX_AGE_SECONDS",
                        DEX_OPPORTUNITY_MAX_AGE_SECONDS,
                    ),
                ),
                "indicative_route_min_liquidity_usd": max(
                    0.0,
                    _env_float(
                        "SOLANA_DEX_MIN_ROUTE_LIQUIDITY_USD",
                        MIN_DEX_ROUTE_LIQUIDITY_USD,
                    ),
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
        health["price_source"] = (
            "Solana account notifications + GeckoTerminal/DEX Screener quote metadata"
        )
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
        serialized = [market.as_dict() for market in markets]
        serialized.sort(
            key=lambda row: (
                row["liquidity_usd"] is not None,
                row["liquidity_usd"] or 0.0,
                row["volume_24h_usd"] or 0.0,
            ),
            reverse=True,
        )
        max_display = max(100, int(os.getenv("SOLANA_DEX_MAX_DISPLAY_POOLS", "1000")))
        return {
            "markets": serialized[:max_display],
            "discrepancies": _dex_discrepancy_rows(markets, snapshots),
            "opportunities": executable_opportunities,
            "indicative_opportunities": indicative_opportunities,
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
            "dex_discrepancies": dex["discrepancies"],
            "dex_opportunities": dex["opportunities"],
            "dex_indicative_opportunities": dex["indicative_opportunities"],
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
            await self.redis_store.write({"quotes": _serialize_quotes(snapshots), "errors": errors})
            self._last_redis_write_ms = (monotonic() - started) * 1000.0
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
        if self.dex_task is not None:
            self.dex_task.cancel()
            await asyncio.gather(self.dex_task, return_exceptions=True)
            self.dex_task = None
        await self.dex_monitor.stop()
        if self.publisher_task is not None:
            self.publisher_task.cancel()
            await asyncio.gather(self.publisher_task, return_exceptions=True)
        if self.centralized_enabled:
            await asyncio.to_thread(self.manager.stop)
        await self.redis_store.close()


state = _DashboardState(centralized_enabled=_env_flag("CENTRALIZED_MARKETS_ENABLED", default=False))
app = FastAPI(title="Crypto Market Explorer", docs_url="/api/docs")


async def _ensure_initialized() -> None:
    await asyncio.to_thread(state.initialize)


@app.on_event("shutdown")
async def shutdown() -> None:
    await state.shutdown()


@app.on_event("startup")
async def startup() -> None:
    state._websocket_loop = asyncio.get_running_loop()
    if state.centralized_enabled:
        state.publisher_task = asyncio.create_task(state.publish_loop())
    else:
        state.dex_task = asyncio.create_task(
            state.dex_monitor.start(onchain=_env_flag("SOLANA_DEX_ONCHAIN", default=True))
        )


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(WEB_DIRECTORY / "index.html")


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
            "source": "GeckoTerminal public API",
            "http_rpc_default": "https://api.mainnet-beta.solana.com",
            "websocket_rpc_default": "wss://api.mainnet-beta.solana.com",
            "monitor_onchain": os.getenv("SOLANA_DEX_ONCHAIN", "1"),
        },
        "redis": (
            {"connected": await state.redis_store.ping()}
            if state.centralized_enabled
            else {"connected": False, "disabled": True}
        ),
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
        while True:
            update_task = asyncio.create_task(updates.get())
            done, _ = await asyncio.wait(
                (receiver, update_task), return_when=asyncio.FIRST_COMPLETED
            )
            if receiver in done:
                update_task.cancel()
                await asyncio.gather(update_task, return_exceptions=True)
                await receiver
                break
            await update_task
            await websocket.send_json(
                await state.snapshot(visible_symbols, prefer_memory_quotes=True)
            )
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
    uvicorn.run("quant_research.web_dashboard:app", host="127.0.0.1", port=8501, reload=False)
