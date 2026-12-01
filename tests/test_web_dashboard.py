from types import SimpleNamespace

import pandas as pd
import pytest

from quant_research.crypto_data import CryptoQuoteSnapshot
from quant_research.dex_market_data import DexMarketSnapshot
from quant_research.web_dashboard import (
    _DashboardState,
    _dex_discrepancy_rows,
    _dex_opportunity_rows,
    _opportunity_rows,
)
from quant_research.chain_adapters import SOLANA_ADAPTER
from quant_research.providers import get_provider, list_families, list_providers, register_chain, register_family


def _quote(timestamp: pd.Timestamp, received_at: pd.Timestamp) -> CryptoQuoteSnapshot:
    return CryptoQuoteSnapshot(
        "binance",
        "BTC/USDT",
        timestamp,
        100.0,
        101.0,
        1.0,
        1.0,
        "USDT",
        received_at,
    )


def test_solana_adapter_advertises_chain_contract() -> None:
    metadata = SOLANA_ADAPTER.metadata()

    assert metadata["id"] == "solana"
    assert metadata["family"] == "solana"
    assert metadata["interfaces"] == ["lifecycle", "market_data", "discovery"]
    assert metadata["base_asset"]["symbol"] == "SOL"
    assert metadata["capabilities"] == {
        "markets": True,
        "route_quotes": True,
        "wallet": True,
        "execution": True,
    }


def test_solana_provider_uses_standard_market_and_route_methods() -> None:
    class Monitor:
        def snapshot(self):
            return [], {"ready": True}

        def route_opportunities_snapshot(self):
            return [{"id": "route-1"}]

    provider = get_provider("solana", monitor=Monitor())

    assert "solana" in list_providers()
    assert provider.get_markets() == ([], {"ready": True})
    assert provider.get_routes() == [{"id": "route-1"}]
    assert provider.chain_id == "solana"
    assert provider.family_id == "solana"


def test_family_factory_can_serve_multiple_network_ids() -> None:
    class FakeEvmProvider:
        def __init__(self, *, chain_id: str, rpc_url: str) -> None:
            self.chain_id = chain_id
            self.rpc_url = rpc_url

    register_family("test-evm", FakeEvmProvider)
    register_chain("test-ethereum", "test-evm")
    register_chain("test-base", "test-evm")

    ethereum = get_provider("test-ethereum", rpc_url="https://ethereum.invalid")
    base = get_provider("test-base", rpc_url="https://base.invalid")

    assert ethereum.chain_id == "test-ethereum"
    assert base.chain_id == "test-base"
    assert type(ethereum) is type(base)
    assert ethereum.rpc_url != base.rpc_url
    assert "evm" in list_families()


def test_unimplemented_family_reports_clear_error() -> None:
    register_chain("test-future-network", "evm")

    with pytest.raises(ValueError, match="No provider implementation registered for family: evm"):
        get_provider("test-future-network")


def test_opportunity_uses_connected_quiet_quote() -> None:
    received_at = pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=2)
    rows = _opportunity_rows(
        [_quote(pd.NaT, received_at)],
        {"binance": 0.001},
        connected_quotes={("binance", "BTC/USDT")},
    )

    assert rows[0]["fresh"] is False
    assert rows[0]["usable"] is True


def test_dashboard_fresh_count_uses_local_receipt_time() -> None:
    state = _DashboardState()
    now = pd.Timestamp.now(tz="UTC")
    payload = state._payload(
        [_quote(pd.NaT, now)],
        [],
        "memory-fallback",
    )

    assert payload["fresh_quote_count"] == 1


def test_dashboard_keeps_dex_markets_separate_from_cex_opportunities() -> None:
    state = _DashboardState()
    now = pd.Timestamp.now(tz="UTC")
    payload = state._payload([_quote(pd.NaT, now)], [], "memory-fallback")

    assert payload["dex_markets"] == []
    assert payload["dex_discrepancies"] == []
    assert payload["dex_opportunities"] == []
    assert payload["dex"]["health"]["configured"] is True
    assert payload["opportunities"][0]["market_type"] == "centralized"


def test_dex_discrepancies_use_mint_identity_and_cex_midpoint() -> None:
    now = pd.Timestamp.now(tz="UTC")
    sol_mint = "So11111111111111111111111111111111111111112"
    markets = [
        DexMarketSnapshot(
            "solana:raydium:a",
            "solana",
            "raydium",
            "pool-a",
            sol_mint,
            "usdc",
            "SOL",
            "USDC",
            100.0,
            1.0,
            1.0,
            1000.0,
            5000.0,
            10,
            8,
            None,
            None,
            now,
            "geckoterminal",
        ),
        DexMarketSnapshot(
            "solana:orca:b",
            "solana",
            "orca",
            "pool-b",
            sol_mint,
            "usdc",
            "SOL",
            "USDC",
            102.0,
            1.0,
            1.0,
            900.0,
            4000.0,
            8,
            7,
            None,
            None,
            now,
            "geckoterminal",
        ),
    ]
    cex = [CryptoQuoteSnapshot("binance", "SOL/USDT", now, 101.0, 103.0, 1, 1, "USDT", now)]

    rows = _dex_discrepancy_rows(markets, cex)

    assert len(rows) == 4
    assert {row["base_mint"] for row in rows} == {sol_mint, "usdc"}
    assert {row["comparison"] for row in rows} == {
        "pool vs centralized midpoint",
        "dex-pool median",
    }
    assert {row["comparison"] for row in rows if row["base_mint"] == sol_mint} == {
        "pool vs centralized midpoint"
    }


def test_dex_payload_uses_backend_exact_route_opportunities() -> None:
    route = {
        "route_id": "pool-a>pool-b",
        "amount_in": 10.0,
        "amount_out": 10.2,
        "profit": 0.2,
        "return_bps": 200.0,
        "legs": [{"pool_address": "pool-a"}, {"pool_address": "pool-b"}],
        "network_costs_excluded": True,
    }
    monitor = SimpleNamespace(
        snapshot=lambda: ([], {}),
        route_opportunities_snapshot=lambda: [route],
        refresh_interval=30.0,
        discovery_interval=60.0,
        websocket_url="wss://example.invalid",
    )
    state = object.__new__(_DashboardState)
    state.dex_monitor = monitor

    payload = state._dex_payload([])

    assert payload["opportunities"] == [route]
    assert payload["health"]["executable_route_opportunities"] == 1


def test_dex_payload_includes_fee_aware_indicative_routes() -> None:
    now = pd.Timestamp.now(tz="UTC")
    markets = [
        DexMarketSnapshot(
            "solana:raydium:a",
            "solana",
            "raydium",
            "pool-a",
            "token",
            "usdc",
            "TOKEN",
            "USDC",
            100.0,
            1.0,
            1.0,
            5_000.0,
            1_000.0,
            1,
            1,
            30.0,
            None,
            now,
            "geckoterminal",
            pool_fee_source="geckoterminal",
        ),
        DexMarketSnapshot(
            "solana:pumpswap:b",
            "solana",
            "pumpswap",
            "pool-b",
            "token",
            "usdc",
            "TOKEN",
            "USDC",
            102.0,
            1.0,
            1.0,
            5_000.0,
            1_000.0,
            1,
            1,
            20.0,
            None,
            now,
            "solana-account-notification",
            pool_fee_source="pumpswap-global-config",
        ),
    ]
    monitor = SimpleNamespace(
        snapshot=lambda: (markets, {}),
        route_opportunities_snapshot=lambda: [],
        refresh_interval=30.0,
        discovery_interval=60.0,
        websocket_url="wss://example.invalid",
    )
    state = object.__new__(_DashboardState)
    state.dex_monitor = monitor

    payload = state._dex_payload([])

    assert len(payload["indicative_opportunities"]) == 1
    assert payload["health"]["indicative_price_gap_routes"] == 1
    assert payload["health"]["pool_fee_known"] == 2
    assert payload["health"]["pool_fee_reported"] == 1
    assert payload["health"]["pool_fee_protocol_decoded"] == 1
    assert payload["health"]["pool_fee_coverage_by_dex"] == {
        "raydium": {
            "pools": 1,
            "known": 1,
            "protocol_decoded": 0,
            "reported": 1,
            "unknown": 0,
        },
        "pumpswap": {
            "pools": 1,
            "known": 1,
            "protocol_decoded": 1,
            "reported": 0,
            "unknown": 0,
        },
    }


def test_launchlab_fee_is_present_in_dashboard_row_and_dex_coverage() -> None:
    now = pd.Timestamp.now(tz="UTC")
    market = DexMarketSnapshot(
        "solana:raydium-launchlab:pool",
        "solana",
        "raydium-launchlab",
        "pool",
        "token",
        "quote",
        "TOKEN",
        "QUOTE",
        1.0,
        1.0,
        1.0,
        5_000.0,
        1_000.0,
        1,
        1,
        123.45,
        None,
        now,
        "solana-account-notification",
        pool_fee_source="launchlab-config-account",
    )
    monitor = SimpleNamespace(
        snapshot=lambda: ([market], {}),
        route_opportunities_snapshot=lambda: [],
        refresh_interval=30.0,
        discovery_interval=60.0,
        websocket_url="wss://example.invalid",
    )
    state = object.__new__(_DashboardState)
    state.dex_monitor = monitor

    payload = state._dex_payload([])

    row = next(item for item in payload["markets"] if item["dex_id"] == "raydium-launchlab")
    assert row["pool_fee_bps"] == 123.45
    assert row["pool_fee_source"] == "launchlab-config-account"
    assert payload["health"]["pool_fee_coverage_by_dex"]["raydium-launchlab"] == {
        "pools": 1,
        "known": 1,
        "protocol_decoded": 1,
        "reported": 0,
        "unknown": 0,
    }


def test_pancakeswap_dashboard_row_and_per_dex_fee_coverage() -> None:
    now = pd.Timestamp.now(tz="UTC")
    market = DexMarketSnapshot(
        "solana:pancakeswap-clmm:pool-address",
        "solana",
        "pancakeswap-clmm",
        "pool-address",
        "token",
        "usdc",
        "TOKEN",
        "USDC",
        1.0,
        1.0,
        1.0,
        5_000.0,
        1_000.0,
        1,
        1,
        1.0,
        None,
        now,
        "solana-account-notification",
        pool_fee_source="pancakeswap-clmm-amm-config",
    )
    monitor = SimpleNamespace(
        snapshot=lambda: ([market], {}),
        route_opportunities_snapshot=lambda: [],
        refresh_interval=30.0,
        discovery_interval=60.0,
        websocket_url="wss://example.invalid",
    )
    state = object.__new__(_DashboardState)
    state.dex_monitor = monitor

    payload = state._dex_payload([])

    assert payload["markets"][0]["pool_fee_bps"] == 1.0
    assert payload["markets"][0]["pool_fee_source"] == "pancakeswap-clmm-amm-config"
    assert payload["health"]["pool_fee_coverage_by_dex"]["pancakeswap-clmm"] == {
        "pools": 1,
        "known": 1,
        "protocol_decoded": 1,
        "reported": 0,
        "unknown": 0,
    }


def test_meteora_dbc_dashboard_row_and_per_dex_fee_coverage() -> None:
    now = pd.Timestamp.now(tz="UTC")
    market = DexMarketSnapshot(
        "solana:meteora-dbc:dbc-pool",
        "solana",
        "meteora-dbc",
        "dbc-pool",
        "dbc-token",
        "usdc",
        "DBC",
        "USDC",
        1.0,
        1.0,
        1.0,
        None,
        0.0,
        0,
        0,
        300.0,
        None,
        now,
        "solana-program-discovery",
        pool_fee_source="meteora-dbc-active-config",
    )
    monitor = SimpleNamespace(
        snapshot=lambda: ([market], {}),
        route_opportunities_snapshot=lambda: [],
        refresh_interval=30.0,
        discovery_interval=60.0,
        websocket_url="wss://example.invalid",
    )
    state = object.__new__(_DashboardState)
    state.dex_monitor = monitor

    payload = state._dex_payload([])

    assert payload["markets"][0]["pool_fee_bps"] == 300.0
    assert payload["markets"][0]["pool_fee_source"] == "meteora-dbc-active-config"
    assert payload["health"]["pool_fee_coverage_by_dex"]["meteora-dbc"] == {
        "pools": 1,
        "known": 1,
        "protocol_decoded": 1,
        "reported": 0,
        "unknown": 0,
    }


def test_raydium_cpmm_dashboard_row_and_per_dex_fee_coverage() -> None:
    now = pd.Timestamp.now(tz="UTC")
    market = DexMarketSnapshot(
        "solana:raydium-cpmm:pool",
        "solana",
        "raydium-cpmm",
        "pool",
        "token",
        "usdc",
        "TOKEN",
        "USDC",
        1.0,
        1.0,
        1.0,
        5_000.0,
        1_000.0,
        1,
        1,
        25.0,
        None,
        now,
        "solana-account-notification",
        pool_fee_source="raydium-cpmm-amm-config",
    )
    monitor = SimpleNamespace(
        snapshot=lambda: ([market], {}),
        route_opportunities_snapshot=lambda: [],
        refresh_interval=30.0,
        discovery_interval=60.0,
        websocket_url="wss://example.invalid",
    )
    state = object.__new__(_DashboardState)
    state.dex_monitor = monitor

    payload = state._dex_payload([])

    assert payload["markets"][0]["pool_fee_bps"] == 25.0
    assert payload["markets"][0]["pool_fee_source"] == "raydium-cpmm-amm-config"
    assert payload["health"]["pool_fee_coverage_by_dex"]["raydium-cpmm"] == {
        "pools": 1,
        "known": 1,
        "protocol_decoded": 1,
        "reported": 0,
        "unknown": 0,
    }


def test_indicative_route_applies_both_known_pool_fees() -> None:
    now = pd.Timestamp.now(tz="UTC")
    markets = [
        DexMarketSnapshot(
            "solana:raydium:a",
            "solana",
            "raydium",
            "pool-a",
            "token",
            "usdc",
            "TOKEN",
            "USDC",
            100.0,
            1.0,
            1.0,
            5_000.0,
            1_000.0,
            1,
            1,
            30.0,
            None,
            now,
            "geckoterminal",
            pool_fee_source="geckoterminal",
        ),
        DexMarketSnapshot(
            "solana:pumpswap:b",
            "solana",
            "pumpswap",
            "pool-b",
            "token",
            "usdc",
            "TOKEN",
            "USDC",
            102.0,
            1.0,
            1.0,
            5_000.0,
            1_000.0,
            1,
            1,
            20.0,
            None,
            now,
            "solana-account-notification",
            pool_fee_source="pumpswap-global-config",
        ),
    ]

    rows = _dex_opportunity_rows(markets)

    assert len(rows) == 1
    row = rows[0]
    expected = ((102.0 / 100.0) * (1 - 0.003) * (1 - 0.002) - 1) * 100
    assert row["indicative_net_spread_pct"] == pytest.approx(expected)
    assert row["fee_data_complete"] is True
    assert row["buy_fee_source"] == "geckoterminal"
    assert row["sell_fee_source"] == "pumpswap-global-config"


def test_indicative_route_keeps_gross_only_when_fee_is_unknown() -> None:
    now = pd.Timestamp.now(tz="UTC")
    markets = [
        DexMarketSnapshot(
            "solana:raydium:a",
            "solana",
            "raydium",
            "pool-a",
            "token",
            "usdc",
            "TOKEN",
            "USDC",
            100.0,
            1.0,
            1.0,
            5_000.0,
            1_000.0,
            1,
            1,
            None,
            None,
            now,
            "dexscreener",
        ),
        DexMarketSnapshot(
            "solana:pumpswap:b",
            "solana",
            "pumpswap",
            "pool-b",
            "token",
            "usdc",
            "TOKEN",
            "USDC",
            102.0,
            1.0,
            1.0,
            5_000.0,
            1_000.0,
            1,
            1,
            20.0,
            None,
            now,
            "geckoterminal",
            pool_fee_source="geckoterminal",
        ),
    ]

    rows = _dex_opportunity_rows(markets)

    assert len(rows) == 1
    assert rows[0]["indicative_net_spread_pct"] is None
    assert rows[0]["fee_data_complete"] is False
    assert rows[0]["confidence"] == "low"
