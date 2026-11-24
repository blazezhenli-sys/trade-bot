"""Read-only public crypto market data through CCXT REST and WebSockets."""

from __future__ import annotations

import asyncio
import inspect
import logging
import math
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from threading import Event, Lock, Thread
from typing import Any, Callable, Iterable, List

import ccxt
import ccxt.pro as ccxt_pro
import pandas as pd

from .events import QuoteEvent

_EXCHANGE_CLIENTS: dict[str, Any] = {}
_MAX_SYMBOLS_PER_STREAM = 100
_MAX_STREAM_SHARDS = 4
_STREAM_CALL_TIMEOUT_SECONDS = 45.0
_EVENT_LOOP_HEARTBEAT_SECONDS = 0.5
_EVENT_LOOP_LOG_THRESHOLD_MS = 250.0
_EVENT_LOOP_LOG_INTERVAL_SECONDS = 10.0
_INITIAL_RECONNECT_DELAY_SECONDS = 1.0
_MAX_RECONNECT_DELAY_SECONDS = 15.0
_SUBSCRIPTION_LIMITS = {"kucoin": 400}
_EXCHANGE_STREAM_CONFIG = {
    # Binance supports many streams per socket, but smaller batches are more
    # resilient when a connection is busy or the network is intermittent.
    "binance": {
        "max_shards": 8,
        "symbols_per_stream": 50,
        # Keep each ~85-symbol shard on one watch call. Splitting it into two
        # calls lets a quiet half trigger the shard timeout unnecessarily.
        "batch_size": 100,
        "batch_delay": 0.25,
        "stagger": 0.5,
        # CCXT's Binance bookTicker path can stop resolving its per-symbol
        # futures after an initial burst while the underlying socket remains
        # open.  The ticker channel also includes bid/ask and remains live.
        "use_bid_ask_batch": False,
        "ticker_params": {"name": "ticker"},
    },
    # Kraken's regular ticker channel includes bid/ask and avoids the BBO
    # subscription path, which is more prone to keepalive failures at scale.
    "kraken": {"use_bid_ask_batch": False},
    "bybit": {"batch_size": 10},
    "kucoin": {"max_shards": 4, "symbols_per_stream": 50, "batch_delay": 1.1, "stagger": 1.1},
    "mexc": {
        "max_shards": 8,
        "symbols_per_stream": 50,
        "batch_delay": 0.3,
        "stagger": 0.5,
        "use_bid_ask_batch": False,
        "use_ticker_batch": False,
    },
    "lbank": {
        "max_shards": 8,
        "symbols_per_stream": 50,
        "batch_delay": 0.3,
        "stagger": 0.5,
        "use_order_book": True,
    },
    "phemex": {"max_shards": 8, "symbols_per_stream": 50, "batch_delay": 0.3, "stagger": 0.5},
    # XT ticker messages contain last price but not bid/ask; subscribe to the
    # order-book feed directly instead of serializing the fallback path.
    "xt": {
        "max_shards": 4,
        "symbols_per_stream": 100,
        "stagger": 0.5,
        "use_bid_ask_batch": False,
        "use_ticker_batch": False,
        "use_order_book": True,
    },
}
_LOGGER = logging.getLogger(__name__)


class _StreamUpdateTimeout(TimeoutError):
    """No market-data update arrived before our watchdog deadline."""


class _BatchStreamTimeout(_StreamUpdateTimeout):
    """A whole batched stream went silent and should be reconnected."""


def _compact_error(error: str, limit: int = 320) -> str:
    """Keep exchange errors useful without storing giant HTML responses in Redis."""
    compact = " ".join(str(error).split())
    compact = re.sub(
        r"([?&](?:token|connectId|apiKey|signature|secret)=)[^&\s]+",
        r"\1<redacted>",
        compact,
        flags=re.IGNORECASE,
    )
    return compact if len(compact) <= limit else f"{compact[: limit - 3]}..."


def _is_transport_error(error: BaseException) -> bool:
    if isinstance(error, _BatchStreamTimeout):
        return True
    if isinstance(error, _StreamUpdateTimeout):
        return False
    text = str(error).lower()
    return isinstance(error, (ccxt.NetworkError, asyncio.TimeoutError)) or any(
        marker in text
        for marker in ("timed out", "keepalive", "closing transport", "connection reset")
    )


async def _with_stream_timeout(awaitable: Any) -> Any:
    try:
        return await asyncio.wait_for(awaitable, timeout=_STREAM_CALL_TIMEOUT_SECONDS)
    except asyncio.TimeoutError as exc:
        raise _StreamUpdateTimeout(
            f"No market-data update received within {_STREAM_CALL_TIMEOUT_SECONDS:.0f}s"
        ) from exc


def _cached_exchange(exchange_name: str) -> Any:
    """Reuse a CCXT client so repeated quote refreshes do not reload markets."""
    exchange = _EXCHANGE_CLIENTS.get(exchange_name)
    if exchange is not None:
        return exchange
    exchange_class = getattr(ccxt, exchange_name, None)
    if exchange_class is None:
        raise ValueError(f"CCXT does not have an exchange named {exchange_name}")
    exchange = exchange_class({"enableRateLimit": True})
    exchange.load_markets()
    _EXCHANGE_CLIENTS[exchange_name] = exchange
    return exchange


def _order_book_limit(exchange_id: str, requested: int) -> int:
    """Use a valid public order-book depth for exchanges with restricted choices."""
    if exchange_id == "bitfinex" and requested not in {1, 25, 100}:
        return 25
    if exchange_id == "kucoin" and requested not in {20, 100}:
        return 20
    if exchange_id == "kraken" and requested not in {10, 25, 100, 500, 1000}:
        return 10
    return requested


def _configure_websocket_endpoint(exchange_id: str, exchange: Any) -> None:
    """Apply current exchange endpoint overrides missing from older CCXT builds."""
    if exchange_id != "okx":
        return
    api_urls = getattr(exchange, "urls", {}).get("api", {})
    websocket_url = api_urls.get("ws")
    if isinstance(websocket_url, str):
        api_urls["ws"] = websocket_url.replace(":8443", "")


def _market_metadata(exchange: Any) -> dict[str, Any]:
    """Capture CCXT market metadata so WebSocket shards do not reload it."""
    return {
        name: getattr(exchange, name, None)
        for name in ("markets", "markets_by_id", "symbols", "currencies", "currencies_by_id")
    }


def _apply_market_metadata(exchange: Any, metadata: dict[str, Any]) -> None:
    for name, value in metadata.items():
        if value is not None:
            setattr(exchange, name, value)


async def _close_exchange(exchange: Any) -> None:
    """Close a CCXT client even when its owner is being cancelled.

    CCXT Pro owns an aiohttp session, and cancelling a supervisor while it is
    awaiting ``close`` can leave that session alive. Run the close operation in
    its own task and keep waiting for it after cancellation so the event loop
    does not get closed with the client still holding resources.
    """
    close = getattr(exchange, "close", None)
    if close is None:
        return

    async def close_client() -> None:
        try:
            try:
                result = close(clean_instance_data=True)
            except TypeError:
                result = close()
            if inspect.isawaitable(result):
                await result
        except Exception:
            # Cleanup must not hide the original stream or shutdown error.
            pass

    close_task = asyncio.create_task(close_client())
    cancelled = False
    try:
        while not close_task.done():
            try:
                await asyncio.shield(close_task)
            except asyncio.CancelledError:
                cancelled = True
        await close_task
    except asyncio.CancelledError:
        cancelled = True
        # A cancellation from the close coroutine itself is also consumed here;
        # the caller still receives cancellation below.
        if not close_task.done():
            await close_task
    if cancelled:
        raise asyncio.CancelledError


@dataclass(frozen=True)
class CryptoQuoteSnapshot:
    exchange_id: str
    symbol: str
    timestamp: pd.Timestamp
    bid: float
    ask: float
    bid_size: float
    ask_size: float
    quote_currency: str
    received_at: pd.Timestamp | None = None

    @property
    def instrument_id(self) -> str:
        return f"{self.exchange_id}:{self.symbol}"

    @property
    def freshness_timestamp(self) -> pd.Timestamp:
        """Use local receipt time for freshness; retain exchange time for auditability."""
        return self.received_at if self.received_at is not None else self.timestamp

    def as_event(self) -> QuoteEvent:
        return QuoteEvent(
            self.timestamp,
            self.instrument_id,
            bid=self.bid,
            ask=self.ask,
            bid_size=self.bid_size,
            ask_size=self.ask_size,
            currency=self.quote_currency,
        )


def _snapshot_from_ticker(
    exchange_id: str, symbol: str, ticker: dict[str, Any]
) -> CryptoQuoteSnapshot:
    bid = ticker.get("bid")
    ask = ticker.get("ask")
    if bid is None or ask is None:
        raise ValueError("ticker did not include both bid and ask")
    observed = ticker.get("timestamp")
    timestamp = (
        pd.to_datetime(observed, unit="ms", utc=True)
        if observed is not None
        else pd.Timestamp(datetime.now(timezone.utc))
    )
    return CryptoQuoteSnapshot(
        exchange_id,
        symbol,
        timestamp,
        float(bid),
        float(ask),
        float(ticker.get("bidVolume") or 0.0),
        float(ticker.get("askVolume") or 0.0),
        symbol.split("/", 1)[1],
        pd.Timestamp.now(tz="UTC"),
    )


def _snapshot_from_order_book(
    exchange_id: str, symbol: str, order_book: dict[str, Any]
) -> CryptoQuoteSnapshot:
    bids = order_book.get("bids") or []
    asks = order_book.get("asks") or []
    if not bids or not asks:
        raise ValueError("empty live order book")
    return CryptoQuoteSnapshot(
        exchange_id,
        symbol,
        pd.to_datetime(order_book.get("timestamp"), unit="ms", utc=True)
        if order_book.get("timestamp") is not None
        else pd.Timestamp(datetime.now(timezone.utc)),
        float(bids[0][0]),
        float(asks[0][0]),
        float(bids[0][1]),
        float(asks[0][1]),
        symbol.split("/", 1)[1],
        pd.Timestamp.now(tz="UTC"),
    )


class CryptoWebSocketManager:
    """Maintain public ticker streams for a dashboard session."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._stop_event = Event()
        self._threads: list[Thread] = []
        self._key: tuple[tuple[str, ...], tuple[str, ...]] | None = None
        self._symbols_by_exchange: dict[str, tuple[str, ...]] | None = None
        self._market_metadata: dict[str, dict[str, Any]] = {}
        self._latest: dict[tuple[str, str], CryptoQuoteSnapshot] = {}
        self._errors: dict[tuple[str, str], str] = {}
        self._symbol_shards: dict[tuple[str, str], int] = {}
        self._stream_stats: dict[str, dict[str, Any]] = {}
        self.event_callback: Callable[[], None] | None = None

    def configure(
        self,
        exchanges: Iterable[str],
        symbols: Iterable[str],
        *,
        symbols_by_exchange: dict[str, Iterable[str]] | None = None,
    ) -> None:
        exchange_list = tuple(
            dict.fromkeys(item.strip().lower() for item in exchanges if item.strip())
        )
        symbol_list = tuple(
            dict.fromkeys(item.strip().upper().replace("-", "/") for item in symbols)
        )
        key = (exchange_list, symbol_list)
        if not exchange_list or not symbol_list:
            raise ValueError("at least one exchange and one symbol are required")
        if self._key == key and any(thread.is_alive() for thread in self._threads):
            return
        self.stop()
        with self._lock:
            self._key = key
            self._latest = {}
            self._errors = {}
            self._symbol_shards = {}
            self._symbols_by_exchange = (
                {
                    exchange_id: tuple(
                        dict.fromkeys(
                            symbol.strip().upper().replace("-", "/") for symbol in exchange_symbols
                        )
                    )
                    for exchange_id, exchange_symbols in symbols_by_exchange.items()
                }
                if symbols_by_exchange is not None
                else None
            )
            self._market_metadata = {
                exchange_id: _market_metadata(exchange)
                for exchange_id in self._symbols_by_exchange or {}
                if (exchange := _EXCHANGE_CLIENTS.get(exchange_id)) is not None
                and getattr(exchange, "markets", None)
            }
            self._stream_stats = {}
            for exchange_id in exchange_list:
                exchange_symbols = (
                    self._symbols_by_exchange.get(exchange_id, ())
                    if self._symbols_by_exchange is not None
                    else symbol_list
                )
                if exchange_symbols:
                    self._stream_stats[exchange_id] = {
                        "exchange_id": exchange_id,
                        "state": "starting",
                        "configured_symbols": len(exchange_symbols),
                        "shards": 0,
                        "healthy_shards": 0,
                        "reconnecting_shards": 0,
                        "shard_states": {},
                        "subscriptions": 0,
                        "max_shard_symbols": 0,
                        "subscription_limit": _SUBSCRIPTION_LIMITS.get(exchange_id),
                        "connection_attempts": 0,
                        "reconnects": 0,
                        "batch_timeouts": 0,
                        "transport_failures": 0,
                        "last_reconnect_reason": None,
                        "last_reconnect_at": None,
                        "last_update_at": None,
                        "last_error": None,
                        "event_loop_lag_ms": None,
                        "event_loop_lag_max_ms": None,
                        "event_loop_lag_avg_ms": None,
                        "event_loop_samples": 0,
                        "event_loop_last_checked_at": None,
                    }
        self._stop_event = Event()
        self._threads = []
        for exchange_id in exchange_list:
            exchange_symbols = (
                self._symbols_by_exchange.get(exchange_id, ())
                if self._symbols_by_exchange is not None
                else symbol_list
            )
            if not exchange_symbols:
                continue
            thread = Thread(
                target=self._run_thread,
                args=((exchange_id,), symbol_list, self._stop_event),
                name=f"crypto-websocket-{exchange_id}",
                daemon=True,
            )
            self._threads.append(thread)
            thread.start()

    def stop(self) -> None:
        threads = self._threads
        if not threads:
            return
        self._stop_event.set()
        for thread in threads:
            if thread is not threading.current_thread():
                thread.join(timeout=10)
        self._threads = []

    def snapshot(self) -> tuple[list[CryptoQuoteSnapshot], list[dict[str, str]]]:
        with self._lock:
            snapshots = list(self._latest.values())
            errors = [
                {"exchange_id": exchange_id, "symbol": symbol, "error": error}
                for (exchange_id, symbol), error in self._errors.items()
            ]
        return snapshots, errors

    def stream_health(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {
                    **stats,
                    "shard_states": {
                        key: dict(value) for key, value in stats.get("shard_states", {}).items()
                    },
                }
                for stats in self._stream_stats.values()
            ]

    def connected_quote_keys(self) -> set[tuple[str, str]]:
        """Return quotes whose assigned shard currently has a live connection."""
        with self._lock:
            return {
                key
                for key, shard_index in self._symbol_shards.items()
                if self._stream_stats.get(key[0], {})
                .get("shard_states", {})
                .get(str(shard_index), {})
                .get("state")
                == "connected"
            }

    def _update_shard_state(self, exchange_id: str, shard_index: int, **updates: Any) -> None:
        with self._lock:
            stats = self._stream_stats.setdefault(exchange_id, {})
            shard_states = stats.setdefault("shard_states", {})
            shard_state = shard_states.setdefault(str(shard_index), {"state": "starting"})
            shard_state.update(updates)
            stats["healthy_shards"] = sum(
                item.get("state") == "connected" for item in shard_states.values()
            )
            stats["reconnecting_shards"] = sum(
                item.get("state") == "reconnecting" for item in shard_states.values()
            )
            total_shards = stats.get("shards") or len(shard_states)
            if stats["healthy_shards"] == total_shards and total_shards:
                stats["state"] = "connected"
            elif stats["healthy_shards"]:
                stats["state"] = "degraded"
            elif stats["reconnecting_shards"]:
                stats["state"] = "reconnecting"
            elif total_shards:
                stats["state"] = "connecting"
        if "state" in updates and self.event_callback is not None:
            self.event_callback()

    def _update_shard_runtime(
        self,
        exchange_id: str,
        shard_index: int,
        *,
        pending_delta: int = 0,
        messages_delta: int = 0,
        processed_delta: int = 0,
        processing_ms: float | None = None,
    ) -> None:
        """Record application-side stream pressure without CCXT internals."""
        with self._lock:
            stats = self._stream_stats.setdefault(exchange_id, {})
            shard_state = stats.setdefault("shard_states", {}).setdefault(
                str(shard_index), {"state": "starting"}
            )
            shard_state["watch_calls_inflight"] = max(
                0, shard_state.get("watch_calls_inflight", 0) + pending_delta
            )
            shard_state["watch_messages"] = shard_state.get("watch_messages", 0) + messages_delta
            shard_state["processed_updates"] = (
                shard_state.get("processed_updates", 0) + processed_delta
            )
            if processing_ms is not None:
                samples = shard_state.get("processing_samples", 0) + 1
                average = shard_state.get("processing_ms_avg") or 0.0
                shard_state.update(
                    processing_ms=processing_ms,
                    processing_ms_max=max(
                        processing_ms, shard_state.get("processing_ms_max") or 0.0
                    ),
                    processing_ms_avg=average + (processing_ms - average) / samples,
                    processing_samples=samples,
                )
            if messages_delta:
                shard_state["last_message_at"] = datetime.now(timezone.utc).isoformat()

    async def _monitor_socket_health(
        self,
        exchange_id: str,
        shard_index: int,
        exchange: Any,
        stop_event: Event,
    ) -> None:
        """Expose low-level CCXT socket health without depending on feed updates."""
        while not stop_event.is_set():
            clients = list(getattr(exchange, "clients", {}).values())
            now_ms = time.time() * 1000.0
            connected = 0
            pong_ages: list[float] = []
            buffered_frames = 0
            for client in clients:
                try:
                    if not client.closed():
                        connected += 1
                    if client.lastPong is not None:
                        pong_ages.append(max(0.0, now_ms - client.lastPong))
                    buffer = client.buffer
                    if buffer is not None:
                        buffered_frames += len(buffer)
                except Exception:
                    continue
            self._update_shard_state(
                exchange_id,
                shard_index,
                socket_clients=len(clients),
                socket_connected=connected,
                socket_pong_age_ms=max(pong_ages, default=None),
                socket_buffered_frames=buffered_frames,
            )
            await asyncio.sleep(1.0)

    def _update_stream_stats(self, exchange_id: str, **updates: Any) -> None:
        with self._lock:
            stats = self._stream_stats.setdefault(
                exchange_id,
                {
                    "exchange_id": exchange_id,
                    "state": "starting",
                    "configured_symbols": 0,
                    "shards": 0,
                    "healthy_shards": 0,
                    "reconnecting_shards": 0,
                    "shard_states": {},
                    "subscriptions": 0,
                    "max_shard_symbols": 0,
                    "subscription_limit": _SUBSCRIPTION_LIMITS.get(exchange_id),
                    "connection_attempts": 0,
                    "reconnects": 0,
                    "batch_timeouts": 0,
                    "transport_failures": 0,
                    "last_reconnect_reason": None,
                    "last_reconnect_at": None,
                    "last_update_at": None,
                    "last_error": None,
                    "event_loop_lag_ms": None,
                    "event_loop_lag_max_ms": None,
                    "event_loop_lag_avg_ms": None,
                    "event_loop_samples": 0,
                    "event_loop_last_checked_at": None,
                },
            )
            stats.update(updates)
        if ("state" in updates or "last_error" in updates) and self.event_callback is not None:
            self.event_callback()

    def _run_thread(
        self,
        exchanges: tuple[str, ...],
        symbols: tuple[str, ...],
        stop_event: Event,
    ) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.set_exception_handler(self._asyncio_exception_handler)
        try:
            loop.run_until_complete(self._run(exchanges, symbols, stop_event))
        finally:
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            loop.close()

    @staticmethod
    def _asyncio_exception_handler(
        loop: asyncio.AbstractEventLoop, context: dict[str, Any]
    ) -> None:
        exception = context.get("exception")
        if isinstance(exception, asyncio.CancelledError):
            return
        if isinstance(exception, ccxt.NetworkError):
            return
        if isinstance(exception, ccxt.ExchangeError) and any(
            text in str(exception).lower()
            for text in ("max permits per second", "closing transport")
        ):
            return
        loop.default_exception_handler(context)

    async def _run(
        self,
        exchanges: tuple[str, ...],
        symbols: tuple[str, ...],
        stop_event: Event,
    ) -> None:
        tasks = []
        for exchange_id in exchanges:
            exchange_symbols = (
                self._symbols_by_exchange.get(exchange_id, ())
                if self._symbols_by_exchange is not None
                else symbols
            )
            if not exchange_symbols:
                continue
            tasks.append(
                asyncio.create_task(
                    self._exchange_supervisor(exchange_id, exchange_symbols, stop_event)
                )
            )
            tasks.append(asyncio.create_task(self._monitor_event_loop(exchange_id, stop_event)))
        try:
            while not stop_event.is_set():
                await asyncio.sleep(0.25)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _monitor_event_loop(self, exchange_id: str, stop_event: Event) -> None:
        """Measure scheduling delay on the asyncio loop serving one exchange."""
        loop = asyncio.get_running_loop()
        interval = _EVENT_LOOP_HEARTBEAT_SECONDS
        expected = loop.time() + interval
        last_logged_at = 0.0
        while not stop_event.is_set():
            await asyncio.sleep(interval)
            checked_at = loop.time()
            lag_ms = max(0.0, (checked_at - expected) * 1000.0)
            with self._lock:
                stats = self._stream_stats.setdefault(exchange_id, {})
                samples = stats.get("event_loop_samples", 0) + 1
                previous_average = stats.get("event_loop_lag_avg_ms") or 0.0
                stats.update(
                    event_loop_lag_ms=lag_ms,
                    event_loop_lag_max_ms=max(lag_ms, stats.get("event_loop_lag_max_ms") or 0.0),
                    event_loop_lag_avg_ms=previous_average + (lag_ms - previous_average) / samples,
                    event_loop_samples=samples,
                    event_loop_last_checked_at=datetime.now(timezone.utc).isoformat(),
                )
                max_lag_ms = stats["event_loop_lag_max_ms"]
            if (
                lag_ms >= _EVENT_LOOP_LOG_THRESHOLD_MS
                and checked_at - last_logged_at >= _EVENT_LOOP_LOG_INTERVAL_SECONDS
            ):
                _LOGGER.warning(
                    "event loop lag exchange=%s current_ms=%.1f max_ms=%.1f samples=%s",
                    exchange_id,
                    lag_ms,
                    max_lag_ms,
                    samples,
                )
                last_logged_at = checked_at
            expected = checked_at + interval

    async def _exchange_supervisor(
        self,
        exchange_id: str,
        symbols: tuple[str, ...],
        stop_event: Event,
    ) -> None:
        """Load market metadata once, then supervise each stream shard independently."""
        retry_delay = _INITIAL_RECONNECT_DELAY_SECONDS
        while not stop_event.is_set():
            exchange = None
            shard_tasks: list[asyncio.Task[Any]] = []
            retry_after: float | None = None
            try:
                with self._lock:
                    stats = self._stream_stats.setdefault(exchange_id, {})
                    stats["state"] = "connecting"
                exchange_class = getattr(ccxt_pro, exchange_id, None)
                if exchange_class is None:
                    raise ValueError(f"CCXT Pro does not have an exchange named {exchange_id}")
                loop = asyncio.get_running_loop()
                exchange = exchange_class({"enableRateLimit": True, "asyncio_loop": loop})
                _configure_websocket_endpoint(exchange_id, exchange)
                metadata = self._market_metadata.get(exchange_id)
                if metadata and metadata.get("markets"):
                    _apply_market_metadata(exchange, metadata)
                    loaded_markets = metadata["markets"]
                else:
                    loaded_markets = await exchange.load_markets()
                    metadata = _market_metadata(exchange)
                markets = getattr(exchange, "markets", None) or loaded_markets or {}
                available_symbols = tuple(symbol for symbol in symbols if symbol in markets)
                if not markets:
                    available_symbols = symbols
                if not available_symbols:
                    return

                stream_config = _EXCHANGE_STREAM_CONFIG.get(exchange_id, {})
                max_shards = stream_config.get("max_shards", _MAX_STREAM_SHARDS)
                symbols_per_stream = stream_config.get(
                    "symbols_per_stream", _MAX_SYMBOLS_PER_STREAM
                )
                shard_count = min(
                    max_shards,
                    max(1, math.ceil(len(available_symbols) / symbols_per_stream)),
                )
                shards = tuple(
                    tuple(available_symbols[index::shard_count]) for index in range(shard_count)
                )
                with self._lock:
                    self._symbol_shards.update(
                        {
                            (exchange_id, symbol): shard_index
                            for shard_index, shard_symbols in enumerate(shards)
                            for symbol in shard_symbols
                        }
                    )
                self._update_stream_stats(
                    exchange_id,
                    state="connected",
                    shards=len(shards),
                    subscriptions=len(available_symbols),
                    max_shard_symbols=max((len(shard) for shard in shards), default=0),
                    last_error=None,
                )
                # The metadata client is only needed for market discovery. Each
                # shard supervisor owns its own live WebSocket client.
                await _close_exchange(exchange)
                exchange = None
                for shard_index, shard_symbols in enumerate(shards):
                    if not shard_symbols:
                        continue
                    initial_delay = stream_config.get("stagger", 0.0) * shard_index
                    shard_tasks.append(
                        asyncio.create_task(
                            self._stream_shard_supervisor(
                                exchange_id,
                                exchange_class,
                                metadata,
                                shard_symbols,
                                stop_event,
                                shard_index=shard_index,
                                initial_delay=initial_delay,
                            )
                        )
                    )
                await asyncio.gather(*shard_tasks)
                retry_delay = _INITIAL_RECONNECT_DELAY_SECONDS
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not isinstance(exc, _BatchStreamTimeout):
                    for symbol in symbols:
                        self._record_error(exchange_id, symbol, str(exc))
                self._update_stream_stats(
                    exchange_id,
                    reconnects=self._stream_stats.get(exchange_id, {}).get("reconnects", 0) + 1,
                    last_error=_compact_error(str(exc)),
                )
                if not stop_event.is_set():
                    retry_after = retry_delay
                    retry_delay = min(retry_delay * 2.0, _MAX_RECONNECT_DELAY_SECONDS)
            finally:
                for task in shard_tasks:
                    if not task.done():
                        task.cancel()
                if shard_tasks:
                    await asyncio.gather(*shard_tasks, return_exceptions=True)
                if exchange is not None:
                    await _close_exchange(exchange)
                if stop_event.is_set():
                    self._update_stream_stats(exchange_id, state="stopped")
            if retry_after is not None and not stop_event.is_set():
                await asyncio.sleep(retry_after)

    async def _stream_shard_supervisor(
        self,
        exchange_id: str,
        exchange_class: Any,
        metadata: dict[str, Any],
        symbols: tuple[str, ...],
        stop_event: Event,
        *,
        shard_index: int,
        initial_delay: float = 0.0,
    ) -> None:
        """Reconnect one stream shard without interrupting its exchange peers."""
        if initial_delay:
            await asyncio.sleep(initial_delay)
        retry_delay = _INITIAL_RECONNECT_DELAY_SECONDS
        loop = asyncio.get_running_loop()
        while not stop_event.is_set():
            shard_exchange = None
            socket_monitor = None
            try:
                self._update_shard_state(exchange_id, shard_index, state="connecting")
                with self._lock:
                    stats = self._stream_stats.setdefault(exchange_id, {})
                    stats["connection_attempts"] = stats.get("connection_attempts", 0) + 1
                shard_exchange = exchange_class({"enableRateLimit": True, "asyncio_loop": loop})
                _configure_websocket_endpoint(exchange_id, shard_exchange)
                _apply_market_metadata(shard_exchange, metadata)
                self._update_shard_state(
                    exchange_id, shard_index, state="connected", last_error=None
                )
                socket_monitor = asyncio.create_task(
                    self._monitor_socket_health(
                        exchange_id, shard_index, shard_exchange, stop_event
                    )
                )
                await self._stream_shard(
                    exchange_id,
                    shard_exchange,
                    symbols,
                    stop_event,
                    shard_index=shard_index,
                    initial_delay=0.0,
                )
                retry_delay = _INITIAL_RECONNECT_DELAY_SECONDS
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                batch_timeout = isinstance(exc, _BatchStreamTimeout)
                transport_failure = _is_transport_error(exc) and not batch_timeout
                reason = (
                    "batch silent past watchdog"
                    if batch_timeout
                    else "transport/keepalive failure"
                    if transport_failure
                    else "exchange or stream error"
                )
                if not batch_timeout:
                    for symbol in symbols:
                        self._record_error(exchange_id, symbol, str(exc))
                self._update_stream_stats(
                    exchange_id,
                    state="reconnecting",
                    reconnects=self._stream_stats.get(exchange_id, {}).get("reconnects", 0) + 1,
                    batch_timeouts=self._stream_stats.get(exchange_id, {}).get("batch_timeouts", 0)
                    + int(batch_timeout),
                    transport_failures=self._stream_stats.get(exchange_id, {}).get(
                        "transport_failures", 0
                    )
                    + int(transport_failure),
                    last_reconnect_reason=reason,
                    last_reconnect_at=datetime.now(timezone.utc).isoformat(),
                    last_error=_compact_error(str(exc)),
                )
                self._update_shard_state(
                    exchange_id,
                    shard_index,
                    state="reconnecting",
                    last_error=_compact_error(str(exc)),
                )
                if not stop_event.is_set():
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2.0, _MAX_RECONNECT_DELAY_SECONDS)
            finally:
                if socket_monitor is not None:
                    socket_monitor.cancel()
                    await asyncio.gather(socket_monitor, return_exceptions=True)
                if shard_exchange is not None:
                    await _close_exchange(shard_exchange)
                if stop_event.is_set():
                    self._update_shard_state(exchange_id, shard_index, state="stopped")

    async def _stream_shard(
        self,
        exchange_id: str,
        exchange: Any,
        symbols: tuple[str, ...],
        stop_event: Event,
        *,
        shard_index: int | None = None,
        initial_delay: float = 0.0,
    ) -> None:
        if initial_delay:
            await asyncio.sleep(initial_delay)
        exchange_has = getattr(exchange, "has", {}) or {}
        stream_config = _EXCHANGE_STREAM_CONFIG.get(exchange_id, {})
        use_bid_ask_batch = bool(exchange_has.get("watchBidsAsks")) and stream_config.get(
            "use_bid_ask_batch", True
        )
        use_ticker_batch = bool(exchange_has.get("watchTickers")) and stream_config.get(
            "use_ticker_batch", True
        )
        batch_size = stream_config.get("batch_size", 100)
        symbol_batches = tuple(
            symbols[index : index + batch_size] for index in range(0, len(symbols), batch_size)
        )
        batch_delay = _EXCHANGE_STREAM_CONFIG.get(exchange_id, {}).get("batch_delay", 0.0)
        retry_delay = _INITIAL_RECONNECT_DELAY_SECONDS

        async def watch_batch(
            method: Any,
            symbol_batch: tuple[str, ...],
            index: int,
            params: dict[str, Any] | None = None,
        ) -> tuple[int, Any]:
            try:
                if index and batch_delay:
                    await asyncio.sleep(batch_delay * index)
                result = await _with_stream_timeout(
                    method(list(symbol_batch), params) if params else method(list(symbol_batch))
                )
                if shard_index is not None:
                    self._update_shard_runtime(exchange_id, shard_index, messages_delta=1)
                return index, result
            except asyncio.CancelledError:
                raise
            except _StreamUpdateTimeout as exc:
                return index, _BatchStreamTimeout(str(exc))
            except Exception as exc:
                return index, exc
            finally:
                if shard_index is not None:
                    self._update_shard_runtime(exchange_id, shard_index, pending_delta=-1)

        while not stop_event.is_set():
            try:
                if use_bid_ask_batch:
                    try:
                        if shard_index is not None:
                            self._update_shard_runtime(
                                exchange_id,
                                shard_index,
                                pending_delta=len(symbol_batches),
                            )
                        batch_tasks = [
                            asyncio.create_task(
                                watch_batch(exchange.watch_bids_asks, symbol_batch, batch_index)
                            )
                            for batch_index, symbol_batch in enumerate(symbol_batches)
                        ]
                        try:
                            for task in asyncio.as_completed(batch_tasks):
                                batch_index, tickers = await task
                                symbol_batch = symbol_batches[batch_index]
                                if isinstance(tickers, BaseException):
                                    raise tickers
                                for symbol in symbol_batch:
                                    ticker = tickers.get(symbol) or {}
                                    if ticker:
                                        await self._record_ticker(
                                            exchange,
                                            exchange_id,
                                            symbol,
                                            ticker,
                                            shard_index=shard_index,
                                        )
                        finally:
                            for task in batch_tasks:
                                if not task.done():
                                    task.cancel()
                            await asyncio.gather(*batch_tasks, return_exceptions=True)
                        retry_delay = _INITIAL_RECONNECT_DELAY_SECONDS
                        continue
                    except Exception as exc:
                        # Some exchanges report batch support but reject it for spot markets.
                        if isinstance(exc, _BatchStreamTimeout):
                            raise
                        if isinstance(exc, _StreamUpdateTimeout):
                            retry_delay = _INITIAL_RECONNECT_DELAY_SECONDS
                            continue
                        if _is_transport_error(exc):
                            raise
                        use_bid_ask_batch = False

                if use_ticker_batch:
                    try:
                        if shard_index is not None:
                            self._update_shard_runtime(
                                exchange_id,
                                shard_index,
                                pending_delta=len(symbol_batches),
                            )
                        batch_tasks = [
                            asyncio.create_task(
                                watch_batch(
                                    exchange.watch_tickers,
                                    symbol_batch,
                                    batch_index,
                                    stream_config.get("ticker_params"),
                                )
                            )
                            for batch_index, symbol_batch in enumerate(symbol_batches)
                        ]
                        try:
                            for task in asyncio.as_completed(batch_tasks):
                                batch_index, tickers = await task
                                symbol_batch = symbol_batches[batch_index]
                                if isinstance(tickers, BaseException):
                                    raise tickers
                                for symbol in symbol_batch:
                                    ticker = tickers.get(symbol) or {}
                                    if ticker:
                                        await self._record_ticker(
                                            exchange,
                                            exchange_id,
                                            symbol,
                                            ticker,
                                            shard_index=shard_index,
                                        )
                        finally:
                            for task in batch_tasks:
                                if not task.done():
                                    task.cancel()
                            await asyncio.gather(*batch_tasks, return_exceptions=True)
                        retry_delay = _INITIAL_RECONNECT_DELAY_SECONDS
                        continue
                    except Exception as exc:
                        # Some exchanges advertise batch support but reject it for spot markets.
                        if isinstance(exc, _BatchStreamTimeout):
                            raise
                        if isinstance(exc, _StreamUpdateTimeout):
                            retry_delay = _INITIAL_RECONNECT_DELAY_SECONDS
                            continue
                        if _is_transport_error(exc):
                            raise
                        use_ticker_batch = False

                async def watch_symbol(symbol: str) -> tuple[str, Any]:
                    try:
                        if stream_config.get("use_order_book"):
                            ticker = {
                                "_order_book": await _with_stream_timeout(
                                    exchange.watch_order_book(
                                        symbol, limit=_order_book_limit(exchange_id, 5)
                                    )
                                )
                            }
                        else:
                            ticker = await _with_stream_timeout(exchange.watch_ticker(symbol))
                        if shard_index is not None:
                            self._update_shard_runtime(exchange_id, shard_index, messages_delta=1)
                        return symbol, ticker
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        return symbol, exc
                    finally:
                        if shard_index is not None:
                            self._update_shard_runtime(exchange_id, shard_index, pending_delta=-1)

                if shard_index is not None:
                    self._update_shard_runtime(exchange_id, shard_index, pending_delta=len(symbols))
                symbol_tasks = [asyncio.create_task(watch_symbol(symbol)) for symbol in symbols]
                transport_errors: list[BaseException] = []
                successful_updates = 0
                try:
                    for task in asyncio.as_completed(symbol_tasks):
                        symbol, ticker = await task
                        if isinstance(ticker, BaseException):
                            if _is_transport_error(ticker):
                                transport_errors.append(ticker)
                            if not isinstance(ticker, _StreamUpdateTimeout):
                                self._record_error(exchange_id, symbol, str(ticker))
                        else:
                            successful_updates += 1
                            await self._record_ticker(
                                exchange,
                                exchange_id,
                                symbol,
                                ticker,
                                shard_index=shard_index,
                            )
                finally:
                    for task in symbol_tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*symbol_tasks, return_exceptions=True)
                if transport_errors and not successful_updates:
                    raise transport_errors[0]
                retry_delay = _INITIAL_RECONNECT_DELAY_SECONDS
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not isinstance(exc, _BatchStreamTimeout):
                    for symbol in symbols:
                        self._record_error(exchange_id, symbol, str(exc))
                if _is_transport_error(exc):
                    raise
                if not stop_event.is_set():
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2.0, _MAX_RECONNECT_DELAY_SECONDS)

    async def _record_ticker(
        self,
        exchange: Any,
        exchange_id: str,
        symbol: str,
        ticker: dict[str, Any],
        *,
        shard_index: int | None = None,
    ) -> None:
        processing_started = time.perf_counter()
        try:
            order_book = ticker.get("_order_book")
            if order_book is not None:
                snapshot = _snapshot_from_order_book(exchange_id, symbol, order_book)
            else:
                snapshot = _snapshot_from_ticker(exchange_id, symbol, ticker)
        except ValueError:
            order_book = await _with_stream_timeout(
                exchange.watch_order_book(symbol, limit=_order_book_limit(exchange_id, 5))
            )
            snapshot = _snapshot_from_order_book(exchange_id, symbol, order_book)
        with self._lock:
            self._latest[(exchange_id, symbol)] = snapshot
            self._errors.pop((exchange_id, symbol), None)
            stats = self._stream_stats.setdefault(exchange_id, {})
            stats["last_update_at"] = snapshot.received_at.isoformat()
            stats["last_error"] = None
            if shard_index is not None:
                shard_state = stats.setdefault("shard_states", {}).setdefault(
                    str(shard_index), {"state": "connected"}
                )
                shard_state.update(
                    state="connected",
                    last_update_at=snapshot.received_at.isoformat(),
                    last_error=None,
                )
                stats["healthy_shards"] = sum(
                    item.get("state") == "connected" for item in stats["shard_states"].values()
                )
                stats["reconnecting_shards"] = sum(
                    item.get("state") == "reconnecting" for item in stats["shard_states"].values()
                )
        if shard_index is not None:
            self._update_shard_runtime(
                exchange_id,
                shard_index,
                processed_delta=1,
                processing_ms=(time.perf_counter() - processing_started) * 1000.0,
            )
        if self.event_callback is not None:
            self.event_callback()

    def _record_error(self, exchange_id: str, symbol: str, error: str) -> None:
        compact = _compact_error(error)
        with self._lock:
            self._errors[(exchange_id, symbol)] = compact
            stats = self._stream_stats.setdefault(exchange_id, {})
            stats["last_error"] = compact
        if self.event_callback is not None:
            self.event_callback()


def fetch_crypto_quotes(
    exchanges: Iterable[str], symbol: str = "BTC/USDT", *, limit: int = 5
) -> List[CryptoQuoteSnapshot]:
    """Fetch current public best bid/ask quotes; no API keys or trading calls are used.

    One exchange is enough for a market-price lookup. Callers that want to compare
    venues should pass two or more exchanges and compare the returned snapshots.
    """
    normalized_symbol = symbol.strip().upper().replace("-", "/")
    if "/" not in normalized_symbol:
        raise ValueError("crypto symbols should look like BTC/USDT")
    quote_currency = normalized_symbol.split("/", 1)[1]
    snapshots: List[CryptoQuoteSnapshot] = []
    for exchange_id in exchanges:
        exchange_name = exchange_id.strip().lower()
        if not exchange_name:
            continue
        exchange = _cached_exchange(exchange_name)
        if normalized_symbol not in exchange.markets:
            raise ValueError(f"{normalized_symbol} is not available on {exchange_name}")
        order_book = exchange.fetch_order_book(
            normalized_symbol, limit=_order_book_limit(exchange_name, limit)
        )
        bids = order_book.get("bids") or []
        asks = order_book.get("asks") or []
        if not bids or not asks:
            raise ValueError(
                f"{exchange_name} returned an empty order book for {normalized_symbol}"
            )
        observed = order_book.get("timestamp")
        timestamp = (
            pd.to_datetime(observed, unit="ms", utc=True)
            if observed is not None
            else pd.Timestamp(datetime.now(timezone.utc))
        )
        snapshots.append(
            CryptoQuoteSnapshot(
                exchange_name,
                normalized_symbol,
                timestamp,
                float(bids[0][0]),
                float(asks[0][0]),
                float(bids[0][1]),
                float(asks[0][1]),
                quote_currency,
            )
        )
    if not snapshots:
        raise ValueError("at least one exchange is required")
    return snapshots


def fetch_crypto_quotes_many(
    exchanges: Iterable[str],
    symbols: Iterable[str],
    *,
    limit: int = 5,
) -> tuple[List[CryptoQuoteSnapshot], List[dict[str, str]]]:
    """Fetch a current quote grid while keeping individual lookup errors visible.

    Exchange clients and market metadata are reused between refreshes. When a venue
    supports batch tickers, one request covers all selected pairs; individual order
    books remain the fallback. The first return value contains successful snapshots.
    The second contains non-fatal errors with
    ``exchange_id``, ``symbol``, and ``error`` keys so a single unsupported pair
    does not hide all other prices.
    """
    normalized_symbols = []
    for symbol in symbols:
        normalized = symbol.strip().upper().replace("-", "/")
        if "/" not in normalized:
            normalized = f"{normalized}/USDT"
        if normalized == "/USDT":
            raise ValueError(f"crypto symbols should look like BTC/USDT: {symbol}")
        if normalized not in normalized_symbols:
            normalized_symbols.append(normalized)
    if not normalized_symbols:
        raise ValueError("at least one crypto symbol is required")

    snapshots: List[CryptoQuoteSnapshot] = []
    errors: List[dict[str, str]] = []
    for exchange_id in exchanges:
        exchange_name = exchange_id.strip().lower()
        if not exchange_name:
            continue
        try:
            exchange = _cached_exchange(exchange_name)
            ticker_rows = {}
            if (getattr(exchange, "has", {}) or {}).get("fetchTickers"):
                try:
                    ticker_rows = exchange.fetch_tickers(normalized_symbols)
                except Exception:
                    # Some venues advertise fetchTickers but reject a symbol list.
                    # Fall back to individual order books for those venues.
                    ticker_rows = {}
            for symbol in normalized_symbols:
                try:
                    if symbol not in exchange.markets:
                        raise ValueError(f"{symbol} is not available")
                    ticker = ticker_rows.get(symbol) or {}
                    bid = ticker.get("bid")
                    ask = ticker.get("ask")
                    if bid is None or ask is None:
                        order_book = exchange.fetch_order_book(
                            symbol, limit=_order_book_limit(exchange_name, limit)
                        )
                        bids = order_book.get("bids") or []
                        asks = order_book.get("asks") or []
                        if not bids or not asks:
                            raise ValueError("empty order book")
                        bid = bids[0][0]
                        ask = asks[0][0]
                        bid_size = bids[0][1]
                        ask_size = asks[0][1]
                        observed = order_book.get("timestamp")
                    else:
                        bid_size = ticker.get("bidVolume") or 0.0
                        ask_size = ticker.get("askVolume") or 0.0
                        observed = ticker.get("timestamp")
                    timestamp = (
                        pd.to_datetime(observed, unit="ms", utc=True)
                        if observed is not None
                        else pd.Timestamp(datetime.now(timezone.utc))
                    )
                    snapshots.append(
                        CryptoQuoteSnapshot(
                            exchange_name,
                            symbol,
                            timestamp,
                            float(bid),
                            float(ask),
                            float(bid_size),
                            float(ask_size),
                            symbol.split("/", 1)[1],
                        )
                    )
                except Exception as exc:
                    errors.append(
                        {"exchange_id": exchange_name, "symbol": symbol, "error": str(exc)}
                    )
        except Exception as exc:
            for symbol in normalized_symbols:
                errors.append({"exchange_id": exchange_name, "symbol": symbol, "error": str(exc)})
    return snapshots, errors


def fetch_crypto_symbol_coverage(
    exchanges: Iterable[str],
    *,
    quote_currencies: Iterable[str] = ("USDT", "USDC", "USD"),
    min_market_coverage: int | None = None,
) -> tuple[List[str], dict[str, List[str]], List[dict[str, str]]]:
    """Find active spot pairs and the exchanges where each pair is available.

    Market metadata changes much less often than prices, so the dashboard caches
    this result. ``min_market_coverage`` allows a pair to be shown when it is
    available on at least that many markets. ``None`` preserves the old
    all-markets intersection behavior. Exchange metadata failures are returned
    separately.
    """
    quotes = {quote.strip().upper() for quote in quote_currencies if quote.strip()}
    symbol_sets: dict[str, set[str]] = {}
    errors: List[dict[str, str]] = []
    for exchange_id in exchanges:
        exchange_name = exchange_id.strip().lower()
        if not exchange_name:
            continue
        try:
            exchange = _cached_exchange(exchange_name)
            markets = exchange.markets
            symbols = set()
            for market_key, market in markets.items():
                is_spot = market.get("spot", market.get("type") == "spot")
                if not is_spot or market.get("active", True) is False:
                    continue
                symbol = str(market.get("symbol", market_key)).upper().replace("-", "/")
                if "/" not in symbol:
                    continue
                quote = str(market.get("quote", symbol.split("/", 1)[1])).upper()
                if quote in quotes:
                    symbols.add(symbol)
            symbol_sets[exchange_name] = symbols
        except Exception as exc:
            errors.append({"exchange_id": exchange_name, "error": str(exc)})

    if not symbol_sets:
        return [], {}, errors
    required = len(symbol_sets) if min_market_coverage is None else max(1, min_market_coverage)
    coverage: dict[str, List[str]] = {}
    for exchange_name, symbols in symbol_sets.items():
        for symbol in symbols:
            coverage.setdefault(symbol, []).append(exchange_name)
    eligible = {
        symbol: sorted(exchange_names)
        for symbol, exchange_names in coverage.items()
        if len(exchange_names) >= required
    }
    symbols = sorted(eligible, key=lambda symbol: (symbol.split("/", 1)[0], symbol))
    return symbols, eligible, errors


def fetch_common_crypto_symbols(
    exchanges: Iterable[str],
    *,
    quote_currencies: Iterable[str] = ("USDT", "USDC", "USD"),
) -> tuple[List[str], List[dict[str, str]]]:
    """Find active spot pairs common to every successfully loaded exchange."""
    symbols, _, errors = fetch_crypto_symbol_coverage(exchanges, quote_currencies=quote_currencies)
    return symbols, errors


def fetch_crypto_trading_fees(
    exchanges: Iterable[str],
) -> tuple[dict[str, float], list[dict[str, str]]]:
    """Read each exchange's public default spot taker fee.

    These are exchange defaults, not account-specific VIP, token-discount, or
    negotiated rates. A taker fee is appropriate here because crossing the
    displayed best ask and bid would normally take liquidity.
    """
    fees: dict[str, float] = {}
    errors: list[dict[str, str]] = []
    for exchange_id in exchanges:
        exchange_name = exchange_id.strip().lower()
        if not exchange_name:
            continue
        try:
            exchange = _cached_exchange(exchange_name)
            trading_fees = getattr(exchange, "fees", {}).get("trading", {})
            fee = trading_fees.get("taker")
            if fee is None:
                spot_fees = getattr(exchange, "fees", {}).get("spot", {})
                fee = spot_fees.get("taker")
            if fee is None:
                fee = next(
                    (
                        market.get("taker")
                        for market in exchange.markets.values()
                        if market.get("spot") and market.get("taker") is not None
                    ),
                    None,
                )
            if fee is None:
                raise ValueError("the public taker fee was not provided")
            fee = float(fee)
            if not 0.0 <= fee < 1.0:
                raise ValueError(f"invalid taker fee returned: {fee}")
            fees[exchange_name] = fee
        except Exception as exc:
            errors.append({"exchange_id": exchange_name, "error": str(exc)})
    return fees, errors


def record_crypto_quotes(
    exchanges: Iterable[str],
    symbol: str = "BTC/USDT",
    *,
    samples: int = 5,
    interval_seconds: float = 2.0,
) -> pd.DataFrame:
    """Collect a short, read-only quote history for a spread chart."""
    if samples < 1 or interval_seconds < 0:
        raise ValueError("samples must be positive and interval_seconds cannot be negative")
    rows = []
    exchange_list = list(exchanges)
    for sample in range(samples):
        for quote in fetch_crypto_quotes(exchange_list, symbol):
            rows.append(
                {
                    "timestamp": quote.timestamp,
                    "exchange_id": quote.exchange_id,
                    "symbol": quote.symbol,
                    "bid": quote.bid,
                    "ask": quote.ask,
                    "bid_size": quote.bid_size,
                    "ask_size": quote.ask_size,
                    "currency": quote.quote_currency,
                }
            )
        if sample + 1 < samples and interval_seconds:
            time.sleep(interval_seconds)
    return pd.DataFrame(rows).sort_values(["timestamp", "exchange_id"]).reset_index(drop=True)


def fetch_crypto_ohlcv(
    exchanges: Iterable[str],
    symbol: str,
    start: object,
    end: object,
    *,
    timeframe: str = "1h",
    limit: int = 1000,
) -> pd.DataFrame:
    """Fetch exchange candle history for a theoretical cross-market comparison."""
    normalized_symbol = symbol.strip().upper().replace("-", "/")
    start_timestamp = pd.Timestamp(start)
    end_timestamp = pd.Timestamp(end)
    if start_timestamp.tzinfo is None:
        start_timestamp = start_timestamp.tz_localize("UTC")
    else:
        start_timestamp = start_timestamp.tz_convert("UTC")
    if end_timestamp.tzinfo is None:
        end_timestamp = end_timestamp.tz_localize("UTC")
    else:
        end_timestamp = end_timestamp.tz_convert("UTC")
    if end_timestamp <= start_timestamp:
        raise ValueError("end must be after start")
    rows = []
    for exchange_id in exchanges:
        exchange_name = exchange_id.strip().lower()
        exchange_class = getattr(ccxt, exchange_name, None)
        if exchange_class is None:
            raise ValueError(f"CCXT does not have an exchange named {exchange_name}")
        exchange = exchange_class({"enableRateLimit": True})
        try:
            exchange.load_markets()
            if normalized_symbol not in exchange.markets:
                raise ValueError(f"{normalized_symbol} is not available on {exchange_name}")
            since_ms = int(start_timestamp.timestamp() * 1000)
            end_ms = int(end_timestamp.timestamp() * 1000)
            for _ in range(100):
                candles = exchange.fetch_ohlcv(
                    normalized_symbol, timeframe=timeframe, since=since_ms, limit=limit
                )
                if not candles:
                    break
                for candle in candles:
                    if len(candle) < 6:
                        continue
                    timestamp_ms, open_price, high, low, close, volume = candle[:6]
                    if timestamp_ms >= end_ms:
                        continue
                    rows.append(
                        {
                            "timestamp": pd.to_datetime(timestamp_ms, unit="ms", utc=True),
                            "exchange_id": exchange_name,
                            "symbol": normalized_symbol,
                            "open": float(open_price),
                            "high": float(high),
                            "low": float(low),
                            "close": float(close),
                            "volume": float(volume),
                        }
                    )
                last_timestamp = candles[-1][0]
                if last_timestamp < since_ms or len(candles) < limit:
                    break
                since_ms = last_timestamp + 1
                if since_ms >= end_ms:
                    break
        finally:
            close = getattr(exchange, "close", None)
            if close is not None:
                close()
    frame = pd.DataFrame(rows)
    if frame.empty:
        raise ValueError("No historical crypto candles were returned")
    return (
        frame.drop_duplicates(["timestamp", "exchange_id"])
        .sort_values(["timestamp", "exchange_id"])
        .reset_index(drop=True)
    )
