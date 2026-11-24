import asyncio
import time

import pandas as pd

from quant_research import crypto_data


class FakeExchange:
    fees = {"trading": {"taker": 0.001}}

    def __init__(self, _config):
        self.markets = {}

    def load_markets(self):
        self.markets = {
            "BTC/USDT": {"symbol": "BTC/USDT", "spot": True, "active": True, "quote": "USDT"},
            "ETH/USDT": {"symbol": "ETH/USDT", "spot": True, "active": True, "quote": "USDT"},
        }
        return self.markets

    def fetch_order_book(self, symbol, limit=5):
        assert limit == 5
        prices = {"BTC/USDT": (100.0, 101.0), "ETH/USDT": (10.0, 10.5)}
        bid, ask = prices[symbol]
        return {
            "timestamp": 1_700_000_000_000,
            "bids": [[bid, 2.0]],
            "asks": [[ask, 3.0]],
        }

    def close(self):
        pass


class FakeProExchange:
    has = {"watchTickers": True}

    def __init__(self, _config):
        pass

    async def load_markets(self):
        return {"BTC/USDT": {}}

    async def watch_tickers(self, symbols):
        await asyncio.sleep(0.01)
        return {
            symbol: {
                "bid": 100.0,
                "ask": 101.0,
                "bidVolume": 2.0,
                "askVolume": 3.0,
                "timestamp": 1_700_000_000_000,
            }
            for symbol in symbols
        }

    async def close(self):
        pass


class SlowCloseExchange:
    def __init__(self) -> None:
        self.close_started = asyncio.Event()
        self.close_finished = asyncio.Event()

    async def close(self, clean_instance_data=False):
        self.close_started.set()
        await asyncio.sleep(0.01)
        self.close_finished.set()


def test_exchange_specific_order_book_depths_are_valid() -> None:
    assert crypto_data._order_book_limit("bitfinex", 5) == 25
    assert crypto_data._order_book_limit("kucoin", 5) == 20
    assert crypto_data._order_book_limit("kraken", 5) == 10
    assert crypto_data._order_book_limit("binance", 5) == 5


def test_market_data_watchdog_timeout_is_not_transport_failure() -> None:
    timeout = crypto_data._StreamUpdateTimeout("quiet market")
    batch_timeout = crypto_data._BatchStreamTimeout("silent batch")

    assert not crypto_data._is_transport_error(timeout)
    assert crypto_data._is_transport_error(batch_timeout)


def test_close_exchange_finishes_when_owner_is_cancelled() -> None:
    async def exercise() -> None:
        exchange = SlowCloseExchange()
        close_task = asyncio.create_task(crypto_data._close_exchange(exchange))
        await exchange.close_started.wait()
        close_task.cancel()
        try:
            await close_task
        except asyncio.CancelledError:
            pass
        assert exchange.close_finished.is_set()

    asyncio.run(exercise())


def test_binance_streams_use_small_staggered_shards() -> None:
    config = crypto_data._EXCHANGE_STREAM_CONFIG["binance"]

    assert config["max_shards"] == 8
    assert config["symbols_per_stream"] == 50
    assert config["batch_size"] == 100
    assert config["stagger"] > 0
    assert config["use_bid_ask_batch"] is False
    assert config["ticker_params"] == {"name": "ticker"}

    kraken_config = crypto_data._EXCHANGE_STREAM_CONFIG["kraken"]
    assert kraken_config["use_bid_ask_batch"] is False

    lbank_config = crypto_data._EXCHANGE_STREAM_CONFIG["lbank"]
    assert lbank_config["use_order_book"] is True

    xt_config = crypto_data._EXCHANGE_STREAM_CONFIG["xt"]
    assert xt_config["use_order_book"] is True


def test_okx_websocket_uses_port_443() -> None:
    exchange = type("Exchange", (), {"urls": {"api": {"ws": "wss://ws.okx.com:8443/ws/v5"}}})()

    crypto_data._configure_websocket_endpoint("okx", exchange)

    assert exchange.urls["api"]["ws"] == "wss://ws.okx.com/ws/v5"


def test_fetch_common_crypto_symbols_uses_active_spot_pairs(monkeypatch) -> None:
    monkeypatch.setattr(crypto_data.ccxt, "fakeexchange", FakeExchange, raising=False)

    symbols, errors = crypto_data.fetch_common_crypto_symbols(["fakeexchange"])

    assert symbols == ["BTC/USDT", "ETH/USDT"]
    assert errors == []


def test_symbol_coverage_can_require_two_markets(monkeypatch) -> None:
    monkeypatch.setattr(crypto_data.ccxt, "fakeexchange", FakeExchange, raising=False)
    monkeypatch.setattr(crypto_data.ccxt, "fakeexchange2", FakeExchange, raising=False)

    symbols, coverage, errors = crypto_data.fetch_crypto_symbol_coverage(
        ["fakeexchange", "fakeexchange2"], min_market_coverage=2
    )

    assert symbols == ["BTC/USDT", "ETH/USDT"]
    assert coverage["BTC/USDT"] == ["fakeexchange", "fakeexchange2"]
    assert errors == []


def test_fetch_crypto_trading_fees_returns_public_taker_fee(monkeypatch) -> None:
    monkeypatch.setattr(crypto_data.ccxt, "fakeexchange", FakeExchange, raising=False)

    fees, errors = crypto_data.fetch_crypto_trading_fees(["fakeexchange"])

    assert fees == {"fakeexchange": 0.001}
    assert errors == []


def test_fetch_crypto_quotes_many_returns_successes_and_pair_errors(monkeypatch) -> None:
    monkeypatch.setattr(crypto_data.ccxt, "fakeexchange", FakeExchange, raising=False)

    snapshots, errors = crypto_data.fetch_crypto_quotes_many(
        ["fakeexchange"], ["BTC", "ETH/USDT", "MISSING/USDT"]
    )

    assert {(item.exchange_id, item.symbol) for item in snapshots} == {
        ("fakeexchange", "BTC/USDT"),
        ("fakeexchange", "ETH/USDT"),
    }
    assert len(errors) == 1
    assert errors[0]["symbol"] == "MISSING/USDT"
    assert snapshots[0].timestamp == pd.Timestamp("2023-11-14 22:13:20+00:00")


def test_websocket_manager_receives_ticker_updates(monkeypatch) -> None:
    monkeypatch.setattr(crypto_data.ccxt_pro, "fakepro", FakeProExchange, raising=False)
    manager = crypto_data.CryptoWebSocketManager()
    manager.configure(["fakepro"], ["BTC/USDT"])
    try:
        deadline = time.time() + 2
        snapshots = []
        while time.time() < deadline and not snapshots:
            time.sleep(0.02)
            snapshots, _ = manager.snapshot()
        assert len(snapshots) == 1
        assert snapshots[0].bid == 100.0
        assert snapshots[0].ask == 101.0
    finally:
        manager.stop()


def test_exchange_errors_are_compacted_before_storage() -> None:
    compact = crypto_data._compact_error("429 " + ("<html>rate limited</html> " * 100))

    assert len(compact) <= 320
    assert compact.startswith("429")
