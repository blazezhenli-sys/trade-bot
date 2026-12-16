import asyncio
import base64
import hashlib
import json
import time
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

import pandas as pd
import pytest

from quant_research.dex import (
    ConcentratedLiquidityQuoteAdapter,
    DexProtocol,
    DynamicBondingCurveQuoteAdapter,
    DynamicBondingCurveState,
    MeteoraDammV2CompoundingState,
    MeteoraDammV2QuoteAdapter,
    NetworkFeeEstimate,
    PoolKind,
    PoolMetadata,
    PoolStateSnapshot,
    SolanaToken,
    UnsupportedPoolState,
    meteora_damm_v2_fee_numerator,
)
from quant_research.dex_market_data import (
    METEORA_BIN_ARRAY_HEADER_SIZE,
    METEORA_BIN_ARRAY_SIZE,
    ONCHAIN_DISCOVERY_SLICES,
    SOLANA_DEX_PROGRAM_OWNERS,
    SPL_TOKEN_PROGRAM_ID,
    USDC_MINT,
    WRAPPED_SOL_MINT,
    ConcentratedTickArray,
    DexMarketDataError,
    DexMarketSnapshot,
    DexScreenerClient,
    GeckoTerminalClient,
    GeckoTerminalRateLimitError,
    PoolLiquidityObservation,
    SolanaDexCatalog,
    OnchainPoolDiscovery,
    OnchainPoolState,
    SolanaDexMarketMonitor,
    SolanaProgramPoolDiscovery,
    _anchor_discriminator,
    _base58_encode,
    _byreal_array_ticks,
    _concentrated_state_from_arrays,
    _decode_concentrated_tick_array,
    _decode_dbc_config,
    _decode_launchlab_config,
    _route_network_fee_reserve_lamports,
    _route_priority_fee_lamports,
    _decode_meteora_dynamic_vault_token_account,
    _decode_meteora_bin_array,
    _decode_onchain_pool,
    _decode_pancakeswap_clmm_amm_config,
    _decode_raydium_clmm_fee_rate,
    _decode_raydium_cpmm_fee_rate,
    normalize_dex_id,
)
from quant_research.solana_dex import (
    PUMP_PROGRAM_ID,
    PUMPSWAP_GLOBAL_CONFIG,
    RAYDIUM_CPMM_PROGRAM_ID,
    MultipleAccountsResult,
    PumpFeeTier,
    PumpSwapDiscovery,
    PumpSwapFeeConfig,
    RaydiumCpmmDiscovery,
    SolanaAccount,
    SolanaRpcClient,
    _base58_decode,
    find_program_address,
)


def test_route_priority_fee_reserve_uses_full_compute_unit_limit():
    assert _route_priority_fee_lamports(
        {"priority_fee_micro_lamports_per_cu": 100}
    ) == 140
    assert _route_network_fee_reserve_lamports(
        {
            "network_fee_lamports": 6_000,
            "network_base_fee_lamports": 5_000,
            "priority_fee_micro_lamports_per_cu": 100,
        }
    ) == 6_000
    assert _route_network_fee_reserve_lamports(
        {
            "network_fee_lamports": 5_010,
            "network_base_fee_lamports": 5_000,
            "priority_fee_micro_lamports_per_cu": 100,
        }
    ) == 5_140


def test_route_priority_fee_reserve_defaults_missing_samples_to_zero():
    assert _route_priority_fee_lamports({}) == 0
    assert _route_network_fee_reserve_lamports(
        {"network_fee_lamports": 5_000, "network_base_fee_lamports": 5_000}
    ) == 5_000


def _pool_row() -> dict:
    return {
        "id": "solana_pool",
        "type": "pool",
        "attributes": {
            "address": "PoolAddress",
            "name": "OBSCURE / SOL",
            "base_token_price_usd": "1.25",
            "base_token_price_native_currency": "0.02",
            "quote_token_price_usd": "62.5",
            "reserve_in_usd": "12345.6",
            "volume_usd": {"h24": "987.6"},
            "transactions": {"h24": {"buys": 12, "sells": 9}},
            "pool_created_at": "2026-11-24T00:00:00Z",
        },
        "relationships": {
            "base_token": {"data": {"id": "solana_BaseMint", "type": "token"}},
            "quote_token": {"data": {"id": "solana_QuoteMint", "type": "token"}},
            "dex": {"data": {"id": "meteora-dlmm", "type": "dex"}},
        },
    }


def test_gecko_pool_parser_preserves_pool_and_mint_identity() -> None:
    client = GeckoTerminalClient(min_request_interval=0)
    snapshot = client._parse_pool(_pool_row())

    assert snapshot is not None
    assert snapshot.market_id == "solana:meteora-dlmm:PoolAddress"
    assert snapshot.base_mint == "BaseMint"
    assert snapshot.quote_mint == "QuoteMint"
    assert snapshot.symbol == "OBSCURE/SOL"
    assert snapshot.price_usd == 1.25
    assert snapshot.liquidity_usd == 12345.6
    assert snapshot.volume_24h_usd == 987.6
    assert snapshot.buys_24h == 12
    assert snapshot.sells_24h == 9


def test_gecko_pool_parser_converts_fee_percent_to_bps() -> None:
    row = _pool_row()
    row["attributes"]["fee_percent"] = "0.25"

    snapshot = GeckoTerminalClient(min_request_interval=0)._parse_pool(row)

    assert snapshot is not None
    assert snapshot.pool_fee_bps == 25.0
    assert snapshot.pool_fee_source == "geckoterminal"


def test_pumpswap_global_fee_decoder_returns_lp_plus_protocol_fee() -> None:
    data = bytearray(56)
    data[:8] = hashlib.sha256(b"account:GlobalConfig").digest()[:8]
    data[40:48] = (20).to_bytes(8, "little")
    data[48:56] = (5).to_bytes(8, "little")

    class FakeRpc:
        def get_multiple_accounts(self, addresses):
            assert addresses == (PUMPSWAP_GLOBAL_CONFIG,)
            return MultipleAccountsResult(
                1,
                (SolanaAccount(PUMPSWAP_GLOBAL_CONFIG, "owner", bytes(data), 0),),
            )

    assert PumpSwapDiscovery(FakeRpc()).fee_bps() == 25


def test_raydium_fee_rates_reads_cpmm_and_clmm_fee_rate_metadata(monkeypatch) -> None:
    client = RaydiumCpmmDiscovery(SolanaRpcClient("https://example.invalid"))
    monkeypatch.setattr(
        client,
        "_api_ids",
        lambda addresses: [
            {
                "id": "raydium-pool",
                "programId": RAYDIUM_CPMM_PROGRAM_ID,
                "pooltype": ["cpmm"],
                "feeRate": 0.0025,
            },
            {
                "id": "raydium-clmm-pool",
                "programId": "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK",
                "pooltype": ["clmm"],
                "feeRate": 0.0001,
            },
        ],
    )

    assert client.fee_rates(["raydium-pool", "raydium-clmm-pool"]) == {
        "raydium-pool": 25,
        "raydium-clmm-pool": 1,
    }


def test_dex_aliases_normalize_to_one_protocol_family() -> None:
    assert normalize_dex_id("Raydium") == "raydium-cpmm"
    assert normalize_dex_id("orca_whirlpool") == "orca-whirlpool"
    assert normalize_dex_id("a-new-dex") == "a-new-dex"


def test_program_owner_canonicalization_deduplicates_pool_aliases() -> None:
    monitor = SolanaDexMarketMonitor()
    now = pd.Timestamp.now(tz="UTC")
    snapshot = DexMarketSnapshot(
        "solana:raydium:shared-pool",
        "solana",
        "raydium",
        "shared-pool",
        "base-mint",
        "quote-mint",
        "BASE",
        "QUOTE",
        1.0,
        1.0,
        1.0,
        1000.0,
        100.0,
        1,
        1,
        None,
        None,
        now,
        "geckoterminal",
    )
    monitor.markets[snapshot.market_id] = snapshot
    monitor._pool_program_owners["shared-pool"] = SOLANA_DEX_PROGRAM_OWNERS["raydium-clmm"]

    monitor._canonicalize_market_program_owners()

    assert tuple(monitor.markets) == ("solana:raydium-clmm:shared-pool",)


def test_pumpswap_canonical_fee_refresh_tracks_market_cap_tiers() -> None:
    monitor = SolanaDexMarketMonitor()
    base_mint = _base58_encode(bytes(range(1, 33)))
    quote_mint = "So11111111111111111111111111111111111111112"
    creator = find_program_address([b"pool-authority", _base58_decode(base_mint)], PUMP_PROGRAM_ID)
    now = pd.Timestamp.now(tz="UTC")
    snapshot = DexMarketSnapshot(
        "solana:pumpswap:pump-pool",
        "solana",
        "pumpswap",
        "pump-pool",
        base_mint,
        quote_mint,
        "PUMP",
        "SOL",
        1.0,
        1.0,
        1.0,
        1000.0,
        1000.0,
        1,
        1,
        None,
        None,
        now,
        "geckoterminal",
    )
    monitor.markets[snapshot.market_id] = snapshot
    monitor._pool_states["pump-pool"] = OnchainPoolState(
        "pumpswap", base_mint, quote_mint, "base-vault", "quote-vault", creator=creator
    )
    monitor._vault_raw_amounts.update({"base-vault": 100, "quote-vault": 100})
    monitor._mint_supplies[base_mint] = 100
    config = PumpSwapFeeConfig(
        flat_fees=(20, 5, 0),
        fee_tiers=(
            PumpFeeTier(0, 100, 20, 5),
            PumpFeeTier(200, 50, 5, 0),
        ),
        stable_fee_tiers=(),
    )

    first = monitor._pumpswap_fee_updates(config, {"pump-pool"})
    monitor._apply_protocol_fee_updates(first)
    assert first == {"pump-pool": (125.0, "pumpswap-fee-config")}
    assert monitor._pumpswap_fee_components_by_pool["pump-pool"] == {
        "lp": 100,
        "protocol": 20,
        "creator": 5,
    }

    monitor._vault_raw_amounts["quote-vault"] = 300
    second = monitor._pumpswap_fee_updates(config, {"pump-pool"})
    monitor._apply_protocol_fee_updates(second)
    assert second == {"pump-pool": (55.0, "pumpswap-fee-config")}
    assert monitor.markets[snapshot.market_id].pool_fee_bps == 55.0


def test_market_snapshot_reports_local_data_freshness() -> None:
    snapshot = DexMarketSnapshot(
        "solana:raydium:pool",
        "solana",
        "raydium",
        "pool",
        "base",
        "quote",
        "BASE",
        "SOL",
        1.0,
        0.01,
        100.0,
        1000.0,
        2000.0,
        1,
        2,
        None,
        None,
        pd.Timestamp.now(tz="UTC"),
        "geckoterminal",
    )

    assert snapshot.freshness_seconds < 2
    assert snapshot.as_dict()["base_mint"] == "base"


def test_merge_preserves_known_fee_when_later_source_has_no_fee() -> None:
    now = pd.Timestamp.now(tz="UTC")
    known = DexMarketSnapshot(
        "solana:raydium:pool",
        "solana",
        "raydium",
        "pool",
        "base",
        "quote",
        "BASE",
        "QUOTE",
        1.0,
        1.0,
        1.0,
        1000.0,
        100.0,
        1,
        1,
        30.0,
        None,
        now,
        "geckoterminal",
        pool_fee_source="geckoterminal",
    )
    unknown = DexMarketSnapshot(
        **{
            **known.__dict__,
            "pool_fee_bps": None,
            "pool_fee_source": None,
            "source": "dexscreener",
        }
    )
    monitor = SolanaDexMarketMonitor()

    monitor._merge([known, unknown])

    market = monitor.markets[known.market_id]
    assert market.pool_fee_bps == 30.0
    assert market.pool_fee_source == "geckoterminal"


def test_merge_replaces_known_fee_with_new_known_fee() -> None:
    now = pd.Timestamp.now(tz="UTC")
    previous = DexMarketSnapshot(
        "solana:raydium:pool",
        "solana",
        "raydium",
        "pool",
        "base",
        "quote",
        "BASE",
        "QUOTE",
        1.0,
        1.0,
        1.0,
        1000.0,
        100.0,
        1,
        1,
        30.0,
        None,
        now,
        "geckoterminal",
        pool_fee_source="geckoterminal",
    )
    updated = DexMarketSnapshot(
        **{
            **previous.__dict__,
            "pool_fee_bps": 25.0,
            "pool_fee_source": "raydium-api-v3",
            "source": "raydium-api-v3",
        }
    )
    monitor = SolanaDexMarketMonitor()

    monitor._merge([previous, updated])

    market = monitor.markets[previous.market_id]
    assert market.pool_fee_bps == 25.0
    assert market.pool_fee_source == "raydium-api-v3"


def test_onchain_price_update_preserves_fee_provenance() -> None:
    now = pd.Timestamp.now(tz="UTC")
    market = DexMarketSnapshot(
        "solana:pumpswap:pool",
        "solana",
        "pumpswap",
        "pool",
        "base",
        "quote",
        "BASE",
        "QUOTE",
        1.0,
        1.0,
        1.0,
        1000.0,
        100.0,
        1,
        1,
        25.0,
        None,
        now,
        "geckoterminal",
        pool_fee_source="pumpswap-global-config",
    )
    monitor = SolanaDexMarketMonitor()
    monitor.markets[market.market_id] = market

    monitor._apply_onchain_price(market.market_id, 2.0, now)

    updated = monitor.markets[market.market_id]
    assert updated.pool_fee_bps == 25.0
    assert updated.pool_fee_source == "pumpswap-global-config"
    assert updated.source == "solana-account-notification"


def test_unsupported_onchain_protocol_has_unknown_fee() -> None:
    snapshot = SolanaDexMarketMonitor()._snapshot_from_onchain_state(
        "pool",
        OnchainPoolState("raydium-clmm", "base", "quote"),
    )

    assert snapshot.pool_fee_bps is None
    assert snapshot.pool_fee_source is None


def test_meteora_dlmm_current_fee_is_visible_and_updates_with_pool_state() -> None:
    monitor = SolanaDexMarketMonitor()
    first = OnchainPoolState("meteora-dlmm", "base", "quote", pool_fee_bps=2.5)
    monitor._apply_pool_state("pool", first)

    snapshot = monitor.markets["solana:meteora-dlmm:pool"]
    assert snapshot.pool_fee_bps == 2.5
    assert snapshot.pool_fee_source == "meteora-dlmm-account"

    monitor._apply_pool_state(
        "pool", OnchainPoolState("meteora-dlmm", "base", "quote", pool_fee_bps=4.0)
    )
    updated = monitor.markets["solana:meteora-dlmm:pool"]
    assert updated.pool_fee_bps == 4.0
    assert updated.pool_fee_source == "meteora-dlmm-account"


def test_pump_fun_market_cap_fee_refreshes_from_curve_and_mint_state() -> None:
    base_mint = _base58_encode(bytes(range(1, 33)))
    pool_address = find_program_address(
        [b"bonding-curve", _base58_decode(base_mint)], PUMP_PROGRAM_ID
    )
    now = pd.Timestamp.now(tz="UTC")
    snapshot = DexMarketSnapshot(
        f"solana:pump-fun:{pool_address}",
        "solana",
        "pump-fun",
        pool_address,
        base_mint,
        WRAPPED_SOL_MINT,
        "BASE",
        "SOL",
        0.01,
        0.0001,
        100.0,
        10_000.0,
        1_000.0,
        1,
        1,
        None,
        None,
        now,
        "geckoterminal",
    )
    monitor = SolanaDexMarketMonitor()
    monitor.markets[snapshot.market_id] = snapshot
    monitor._mint_supplies[base_mint] = 1_000
    monitor._account_roles[pool_address] = ("pool_state", pool_address)
    monitor._pumpswap_fee_config = PumpSwapFeeConfig(
        flat_fees=(100, 100, 100),
        fee_tiers=(PumpFeeTier(0, 0, 20, 5), PumpFeeTier(100, 0, 40, 10)),
        stable_fee_tiers=(),
    )
    curve = bytearray(125)
    curve[:8] = _anchor_discriminator("BondingCurve")
    curve[8:16] = (1_000).to_bytes(8, "little")
    curve[16:24] = (10).to_bytes(8, "little")
    asyncio.run(
        monitor._account_update(
            pool_address,
            1,
            {
                "owner": PUMP_PROGRAM_ID,
                "data": [base64.b64encode(curve).decode(), "base64"],
            },
        )
    )
    first_snapshot = monitor.markets[snapshot.market_id]
    assert first_snapshot.pool_fee_bps == 25.0
    assert first_snapshot.pool_fee_source == "pump-fun-fee-config"

    curve[16:24] = (200).to_bytes(8, "little")
    asyncio.run(
        monitor._account_update(
            pool_address,
            2,
            {
                "owner": PUMP_PROGRAM_ID,
                "data": [base64.b64encode(curve).decode(), "base64"],
            },
        )
    )
    updated = monitor.markets[snapshot.market_id]
    assert updated.pool_fee_bps == 50.0
    assert updated.pool_fee_source == "pump-fun-fee-config"


def test_pump_fun_pool_state_subscription_is_bounded_to_selected_markets() -> None:
    now = pd.Timestamp.now(tz="UTC")

    def snapshot(dex_id: str, address: str, quote_mint: str) -> DexMarketSnapshot:
        return DexMarketSnapshot(
            f"solana:{dex_id}:{address}",
            "solana",
            dex_id,
            address,
            "shared-base",
            quote_mint,
            "BASE",
            "QUOTE",
            1.0,
            1.0,
            1.0,
            10_000.0,
            1_000.0,
            1,
            1,
            None,
            None,
            now,
            "geckoterminal",
        )

    monitor = SolanaDexMarketMonitor()
    monitor.markets["solana:pump-fun:curve"] = snapshot("pump-fun", "curve", WRAPPED_SOL_MINT)
    monitor.markets["solana:raydium-cpmm:other"] = snapshot("raydium-cpmm", "other", "other-quote")
    for address in ("curve", "other"):
        monitor._liquidity_observations[address] = PoolLiquidityObservation(
            1, 1, None, now, "valid"
        )
    monitor._sync_liquidity_stats()

    monitor._refresh_account_descriptors()

    assert monitor._account_descriptors["curve"] == "base64"
    assert monitor._account_roles["curve"] == ("pool_state", "curve")


def test_monitor_requires_onchain_reserves_and_two_distinct_dexes() -> None:
    now = pd.Timestamp.now(tz="UTC")

    def pool(
        pool_address: str, dex_id: str, base_mint: str, quote_mint: str
    ) -> DexMarketSnapshot:
        return DexMarketSnapshot(
            f"solana:{dex_id}:{pool_address}",
            "solana",
            dex_id,
            pool_address,
            base_mint,
            quote_mint,
            "BASE",
            "SOL",
            1.0,
            0.01,
            100.0,
            0.0,
            100.0,
            1,
            1,
            None,
            None,
            now,
            "geckoterminal",
        )

    monitor = SolanaDexMarketMonitor(max_monitored_pools=10)
    monitor._merge(
        [
            pool("shared-1", "raydium-cpmm", "shared", "quote-a"),
            pool("shared-2", "orca-whirlpool", "shared", "quote-b"),
            pool("single-1", "raydium-cpmm", "single", "quote-c"),
            pool("single-2", "raydium-cpmm", "single", "quote-d"),
            pool("empty-1", "raydium-cpmm", "empty", "quote-e"),
            pool("empty-2", "orca-whirlpool", "empty", "quote-f"),
        ]
    )
    for address in ("shared-1", "shared-2", "single-1", "single-2"):
        monitor._liquidity_observations[address] = PoolLiquidityObservation(
            100,
            200,
            1 if address == "shared-2" else None,
            now,
            "valid",
        )
    for address in ("empty-1", "empty-2"):
        monitor._liquidity_observations[address] = PoolLiquidityObservation(
            0, 200, None, now, "empty"
        )
    monitor._sync_liquidity_stats()

    markets, stats = monitor.snapshot()

    assert {market.pool_address for market in markets} == {"shared-1", "shared-2"}
    assert stats["eligible_pools"] == 2
    assert stats["eligible_tokens"] == 1


def test_unknown_api_dex_ids_remain_pending_until_onchain_owner_check() -> None:
    now = pd.Timestamp.now(tz="UTC")
    market = DexMarketSnapshot(
        "solana:meteora:pool", "solana", "meteora", "pool", "mint-a", "mint-b",
        "A", "B", None, None, None, None, None, 0, 0, None, None, now,
        "dexscreener",
    )
    monitor = SolanaDexMarketMonitor()
    monitor._merge([market])

    monitor._sync_liquidity_stats()

    # Validation accounts are subscribed only for pools in the selected route
    # graph; an isolated catalog row remains pending until it becomes relevant.
    assert "pool" not in monitor._listener_selected_pool_addresses
    assert monitor.stats.liquidity_pending_pools == 1
    assert monitor.stats.liquidity_unsupported_pools == 0
    assert monitor._market_payload(market)["liquidity_validation"]["status"] == "pending"


def test_monitor_qualifies_a_token_when_it_is_the_quote_side() -> None:
    now = pd.Timestamp.now(tz="UTC")

    def pool(pool_address: str, dex_id: str, base_mint: str) -> DexMarketSnapshot:
        return DexMarketSnapshot(
            f"solana:{dex_id}:{pool_address}",
            "solana",
            dex_id,
            pool_address,
            base_mint,
            "shared-quote",
            "BASE",
            "QUOTE",
            1.0,
            0.01,
            100.0,
            0.0,
            100.0,
            1,
            1,
            None,
            None,
            now,
            "geckoterminal",
        )

    monitor = SolanaDexMarketMonitor(max_monitored_pools=10)
    monitor._merge(
        [pool("quote-1", "raydium-cpmm", "base-a"), pool("quote-2", "orca-whirlpool", "base-b")]
    )
    for address in ("quote-1", "quote-2"):
        monitor._liquidity_observations[address] = PoolLiquidityObservation(
            1, 1, 1 if address == "quote-2" else None, now, "valid"
        )
    monitor._sync_liquidity_stats()

    markets, stats = monitor.snapshot()

    assert {market.pool_address for market in markets} == {"quote-1", "quote-2"}
    assert stats["eligible_tokens"] == 1


def test_concentrated_pool_needs_positive_active_liquidity() -> None:
    now = pd.Timestamp.now(tz="UTC")
    monitor = SolanaDexMarketMonitor()

    def market(address: str, dex_id: str) -> DexMarketSnapshot:
        return DexMarketSnapshot(
            f"solana:{dex_id}:{address}", "solana", dex_id, address,
            "shared-token", f"quote-{address}", "TOKEN", "QUOTE",
            1.0, 1.0, 1.0, 0.0, 0.0, 0, 0, None, None, now, "geckoterminal",
        )

    monitor._merge([market("clmm", "raydium-clmm"), market("cpmm", "raydium-cpmm")])
    monitor._liquidity_observations["clmm"] = PoolLiquidityObservation(100, 100, 0, now, "empty")
    monitor._liquidity_observations["cpmm"] = PoolLiquidityObservation(100, 100, None, now, "valid")
    assert monitor.snapshot()[0] == []
    monitor._liquidity_observations["clmm"] = PoolLiquidityObservation(100, 100, 10, now, "valid")
    assert {row.pool_address for row in monitor.snapshot()[0]} == {"clmm", "cpmm"}


def test_catalog_persists_pools_observations_and_crawl_checkpoint(tmp_path: Path) -> None:
    now = pd.Timestamp.now(tz="UTC")
    path = tmp_path / "catalog.sqlite3"
    catalog = SolanaDexCatalog(path)
    markets = [
        DexMarketSnapshot(
            f"solana:{dex}:{address}", "solana", dex, address, "mint", f"quote-{address}",
            "MINT", "QUOTE", None, None, None, 0.0, None, 0, 0, None, None, now, "geckoterminal",
        )
        for dex, address in (("raydium-cpmm", "one"), ("orca-whirlpool", "two"))
    ]
    for market in markets:
        catalog.save_market(
            market,
            PoolLiquidityObservation(
                5, 7, 1 if market.dex_id == "orca-whirlpool" else None, now, "valid"
            ),
        )
    catalog.checkpoint("gecko_cursor", "12")
    catalog.close()

    reopened = SolanaDexCatalog(path)
    restored, observations, checkpoints = reopened.load()
    assert {market.pool_address for market in restored} == {"one", "two"}
    assert observations["one"].reserve_a == 5
    assert checkpoints["gecko_cursor"] == "12"
    monitor = SolanaDexMarketMonitor(catalog=reopened)
    assert {market.pool_address for market in monitor.snapshot()[0]} == {"one", "two"}
    reopened.close()


def test_incremental_gecko_crawl_fetches_one_page_and_retries_rate_limited_cursor(monkeypatch) -> None:
    client = GeckoTerminalClient(min_request_interval=0, discovery_pages=1)
    calls: list[str] = []

    def fake_get(path: str):
        calls.append(path)
        if len(calls) == 2:
            raise GeckoTerminalRateLimitError(path, 30)
        return {"data": [_pool_row()]}

    monkeypatch.setattr(client, "_get", fake_get)
    first, cursor, path = client.discover_page(0)
    assert len(first) == 1
    assert path == "/networks/solana/new_pools?page=1"
    assert cursor == 1
    retry, next_cursor, retry_path = client.discover_page(cursor)
    assert retry == ()
    assert next_cursor == cursor
    assert retry_path == "/networks/solana/pools?page=1"
    assert calls == [
        "/networks/solana/new_pools?page=1",
        "/networks/solana/pools?page=1",
    ]


def test_monitor_discovery_accepts_tuple_results_from_both_api_clients(monkeypatch) -> None:
    monitor = SolanaDexMarketMonitor()
    monitor.onchain_discovery = None
    monkeypatch.setattr(
        monitor.client,
        "discover_page",
        lambda cursor: ((), cursor + 1, "/networks/solana/new_pools?page=1"),
    )
    monkeypatch.setattr(monitor.secondary_client, "discover", lambda: ())
    monkeypatch.setattr(monitor, "_resolve_protocol_fees", lambda: None)

    monitor._crawl_catalog_page()
    monitor._discover()

    assert monitor.stats.catalog_cursor == 1


def test_discovery_interval_is_at_least_the_refresh_interval() -> None:
    client = GeckoTerminalClient(min_request_interval=6.0)
    monitor = SolanaDexMarketMonitor(client, refresh_interval=30.0, discovery_interval=10.0)

    assert monitor.discovery_interval == 30.0


def test_catalog_merge_can_run_while_monitor_snapshots_are_read() -> None:
    monitor = SolanaDexMarketMonitor(route_calculations_enabled=False)
    now = pd.Timestamp.now(tz="UTC")

    def write_catalog() -> None:
        for index in range(100):
            monitor._merge(
                [
                    DexMarketSnapshot(
                        f"solana:raydium-cpmm:pool-{index}", "solana", "raydium-cpmm",
                        f"pool-{index}", f"mint-{index}", "quote", "TOKEN", "QUOTE",
                        None, None, None, None, None, 0, 0, None, None, now, "geckoterminal",
                    )
                ]
            )

    def read_snapshots() -> None:
        for _ in range(100):
            monitor._eligible_mints()
            monitor._eligible_markets()
            monitor._sync_liquidity_stats()

    with ThreadPoolExecutor(max_workers=2) as executor:
        writer = executor.submit(write_catalog)
        reader = executor.submit(read_snapshots)
        writer.result()
        reader.result()


def test_refresh_rotates_onchain_validation_without_waiting_for_catalog_page(monkeypatch) -> None:
    monitor = SolanaDexMarketMonitor()
    monitor._refresh()

    # Refresh now reports current websocket-backed state; discovery runs in its
    # own scheduled task and is not performed by this lightweight refresh.
    assert monitor.stats.liquidity_pending_pools == 0


def test_validation_batch_scales_to_keep_large_catalogs_fresh() -> None:
    monitor = SolanaDexMarketMonitor(refresh_interval=30.0)

    assert monitor._validation_batch_size(100) == 20
    assert monitor._validation_batch_size(391) == 49
    assert monitor._validation_batch_size(2_000) == 250


def test_damm_v1_pool_decoder_reads_mints_and_vaults() -> None:
    raw = bytearray(168)
    raw[:8] = _anchor_discriminator("Pool")
    raw[40:72] = bytes([1]) * 32
    raw[72:104] = bytes([2]) * 32
    raw[104:136] = bytes([3]) * 32
    raw[136:168] = bytes([4]) * 32

    state = _decode_onchain_pool("meteora-damm-v1", bytes(raw))

    assert state is not None
    assert state.mint_a == _base58_encode(bytes([1]) * 32)
    assert state.mint_b == _base58_encode(bytes([2]) * 32)
    assert state.vault_a == _base58_encode(bytes([3]) * 32)
    assert state.vault_b == _base58_encode(bytes([4]) * 32)


def test_meteora_dynamic_vault_decoder_resolves_spl_token_vault() -> None:
    raw = bytearray(51)
    raw[:8] = _anchor_discriminator("Vault")
    raw[19:51] = bytes([5]) * 32

    assert _decode_meteora_dynamic_vault_token_account(bytes(raw)) == _base58_encode(
        bytes([5]) * 32
    )
    assert _decode_meteora_dynamic_vault_token_account(b"not a vault") is None


def test_reserve_validation_uses_both_raw_vault_balances() -> None:
    now = pd.Timestamp.now(tz="UTC")
    monitor = SolanaDexMarketMonitor()
    market = DexMarketSnapshot(
        "solana:raydium-cpmm:pool", "solana", "raydium-cpmm", "pool",
        "mint-a", "mint-b", "A", "B", None, None, None, 0.0, None,
        0, 0, None, None, now, "geckoterminal",
    )
    monitor._merge([market])
    monitor._pool_states["pool"] = OnchainPoolState(
        "raydium-cpmm", "mint-a", "mint-b", "vault-a", "vault-b"
    )
    monitor._vault_raw_amounts.update({"vault-a": 10, "vault-b": 20})
    monitor._vault_updated_at.update({"vault-a": now, "vault-b": now})

    monitor._refresh_pool_liquidity_observation("pool")
    assert monitor._pool_is_active(market)
    monitor._vault_raw_amounts["vault-b"] = 0
    monitor._refresh_pool_liquidity_observation("pool")
    assert not monitor._pool_is_active(market)
    assert monitor._liquidity_observations["pool"].status == "empty"


def test_discovery_keeps_successful_pages_when_gecko_rate_limits(monkeypatch) -> None:
    client = GeckoTerminalClient(min_request_interval=0, discovery_pages=2)
    calls = []

    def fake_get(path: str):
        calls.append(path)
        if path.endswith("new_pools?page=1"):
            return {"data": [_pool_row()]}
        raise GeckoTerminalRateLimitError(path, 30)

    monkeypatch.setattr(client, "_get", fake_get)

    snapshots = client.discover()

    assert len(snapshots) == 1
    assert calls == [
        "/networks/solana/new_pools?page=1",
        "/networks/solana/new_pools?page=2",
    ]
    assert "rate limited" in (client.last_error or "")


def test_discovery_continues_other_endpoints_after_non_rate_limit_failure(monkeypatch) -> None:
    client = GeckoTerminalClient(min_request_interval=0, discovery_pages=1)
    calls = []

    def fake_get(path: str):
        calls.append(path)
        if path.endswith("new_pools?page=1"):
            raise DexMarketDataError("temporary discovery failure")
        return {"data": [_pool_row()]}

    monkeypatch.setattr(client, "_get", fake_get)

    snapshots = client.discover()

    assert len(snapshots) == 1
    assert calls == [
        "/networks/solana/new_pools?page=1",
        "/networks/solana/pools?page=1",
        "/networks/solana/trending_pools?page=1",
    ]


def test_dexscreener_pair_parser_preserves_pool_metadata() -> None:
    snapshot = DexScreenerClient._parse_pair(
        {
            "chainId": "solana",
            "dexId": "orca",
            "url": "https://dexscreener.com/solana/pool",
            "pairAddress": "pool",
            "baseToken": {"address": "base", "symbol": "BASE"},
            "quoteToken": {"address": "quote", "symbol": "USDC"},
            "priceNative": "2.5",
            "priceUsd": "5.0",
            "txns": {"h24": {"buys": 4, "sells": 3}},
            "volume": {"h24": 123.0},
            "liquidity": {"usd": 456.0},
            "pairCreatedAt": 1763942400000,
        }
    )

    assert snapshot is not None
    assert snapshot.market_id == "solana:orca-whirlpool:pool"
    assert snapshot.quote_price_usd == 2.0
    assert snapshot.liquidity_usd == 456.0
    assert snapshot.volume_24h_usd == 123.0
    assert snapshot.source == "dexscreener"


def test_native_pool_decoders_extract_protocol_state_fields() -> None:
    mint_a = bytes(range(1, 33))
    mint_b = bytes(range(33, 65))
    vault_a = bytes(range(65, 97))
    vault_b = bytes(range(97, 129))

    raydium = bytearray(333)
    raydium[:8] = _anchor_discriminator("PoolState")
    raydium[72:104] = vault_a
    raydium[104:136] = vault_b
    raydium[168:200] = mint_a
    raydium[200:232] = mint_b
    raydium[331] = 6
    raydium[332] = 9
    decoded = _decode_onchain_pool("raydium-cpmm", bytes(raydium))

    assert decoded is not None
    assert decoded.mint_a == _base58_encode(mint_a)
    assert decoded.vault_b == _base58_encode(vault_b)
    assert decoded.decimals_a == 6
    assert decoded.decimals_b == 9

    raydium_clmm = bytearray(273)
    raydium_clmm[:8] = _anchor_discriminator("PoolState")
    raydium_clmm[73:105] = mint_a
    raydium_clmm[105:137] = mint_b
    raydium_clmm[137:169] = vault_a
    raydium_clmm[169:201] = vault_b
    raydium_clmm[233] = 6
    raydium_clmm[234] = 9
    raydium_clmm[253:269] = (2**64).to_bytes(16, "little")
    decoded = _decode_onchain_pool("raydium-clmm", bytes(raydium_clmm))

    assert decoded is not None
    assert decoded.sqrt_price_x64 == 2**64
    assert decoded.decimals_a == 6
    assert decoded.decimals_b == 9

    whirlpool = bytearray(245)
    whirlpool[:8] = _anchor_discriminator("Whirlpool")
    whirlpool[41:43] = (64).to_bytes(2, "little")
    whirlpool[43:45] = (64).to_bytes(2, "little")
    whirlpool[45:47] = (1234).to_bytes(2, "little")
    whirlpool[65:81] = (2**64).to_bytes(16, "little")
    whirlpool[101:133] = mint_a
    whirlpool[181:213] = mint_b
    decoded = _decode_onchain_pool("orca-whirlpool", bytes(whirlpool))

    assert decoded is not None
    assert decoded.sqrt_price_x64 == 2**64
    assert decoded.mint_b == _base58_encode(mint_b)
    assert decoded.pool_fee_bps == 12.34

    whirlpool[43:45] = (128).to_bytes(2, "little")
    decoded = _decode_onchain_pool("orca-whirlpool", bytes(whirlpool))
    assert decoded is not None
    assert decoded.pool_fee_bps is None

    pumpswap = bytearray(261)
    pumpswap[:8] = _anchor_discriminator("Pool")
    pumpswap[11:43] = mint_a
    pumpswap[43:75] = mint_a
    pumpswap[75:107] = mint_b
    pumpswap[139:171] = vault_a
    pumpswap[171:203] = vault_b
    pumpswap[211:243] = mint_b
    pumpswap[245:261] = (-123).to_bytes(16, "little", signed=True)
    decoded = _decode_onchain_pool("pumpswap", bytes(pumpswap))

    assert decoded is not None
    assert decoded.creator == _base58_encode(mint_a)
    assert decoded.coin_creator == _base58_encode(mint_b)
    assert decoded.virtual_quote_reserves == -123

    bonding_curve = bytearray(125)
    bonding_curve[:8] = _anchor_discriminator("BondingCurve")
    bonding_curve[8:16] = (1_000).to_bytes(8, "little")
    bonding_curve[16:24] = (10).to_bytes(8, "little")
    decoded = _decode_onchain_pool("pump-fun", bytes(bonding_curve))

    assert decoded is not None
    assert decoded.mint_a == ""
    assert decoded.virtual_token_reserves == 1_000
    assert decoded.virtual_quote_reserves == 10
    assert decoded.curve_quote_mint == WRAPPED_SOL_MINT

    launchlab = bytearray(429)
    launchlab[:8] = _anchor_discriminator("PoolState")
    launchlab[17] = 0  # active curve
    launchlab[18:20] = bytes((6, 9))
    launchlab[37:45] = (1_000).to_bytes(8, "little")
    launchlab[45:53] = (2_000).to_bytes(8, "little")
    launchlab[53:61] = (500).to_bytes(8, "little")
    launchlab[141:173] = bytes(range(129, 161))
    launchlab[205:237] = mint_a
    launchlab[237:269] = mint_b
    launchlab[269:301] = vault_a
    launchlab[301:333] = vault_b
    decoded_launchlab = _decode_onchain_pool("raydium-launchlab", bytes(launchlab))
    assert decoded_launchlab is not None
    assert decoded_launchlab.mint_a == _base58_encode(mint_a)
    assert decoded_launchlab.curve_config == _base58_encode(bytes(range(129, 161)))
    assert decoded_launchlab.virtual_token_reserves == 1_000
    assert decoded_launchlab.real_token_reserves == 500

    byreal = bytearray(1097)
    byreal[:8] = _anchor_discriminator("PoolState")
    byreal[9:41] = bytes(range(1, 33))  # amm config
    byreal[73:105] = mint_a
    byreal[105:137] = mint_b
    byreal[137:169] = vault_a
    byreal[169:201] = vault_b
    byreal[233:235] = bytes((6, 9))
    byreal[235:237] = (10).to_bytes(2, "little")
    byreal[237:253] = (1_000_000).to_bytes(16, "little")
    byreal[253:269] = (1 << 64).to_bytes(16, "little")
    byreal[269:273] = (0).to_bytes(4, "little", signed=True)
    byreal[389] = 0
    byreal[393:397] = (2500).to_bytes(4, "little")
    byreal[1096] = 0  # no decay or dynamic fee
    decoded_byreal = _decode_onchain_pool("byreal", bytes(byreal))
    assert decoded_byreal is not None
    assert decoded_byreal.fee_config == _base58_encode(bytes(range(1, 33)))
    assert decoded_byreal.sqrt_price_x64 == 1 << 64
    assert decoded_byreal.pool_trade_fee_rate == 2500
    assert decoded_byreal.decay_fee_flag == 0

    tick_array = bytearray(10_240)
    tick_array[:8] = _anchor_discriminator("TickArrayState")
    tick_array[40:44] = (-600).to_bytes(4, "little", signed=True)
    tick_array[44:48] = (-600).to_bytes(4, "little", signed=True)
    tick_array[48:64] = (-123).to_bytes(16, "little", signed=True)
    tick_array[64:80] = (456).to_bytes(16, "little")
    parsed_array = _byreal_array_ticks(bytes(tick_array))
    assert parsed_array == (-600, ((-600, -123),))


def test_clmm_pool_decoders_include_verified_tick_and_fee_state() -> None:
    mint_a = bytes([1]) * 32
    mint_b = bytes([2]) * 32
    vault_a = bytes([3]) * 32
    vault_b = bytes([4]) * 32
    config = bytes([5]) * 32

    raydium = bytearray(1_176)
    raydium[:8] = _anchor_discriminator("PoolState")
    raydium[9:41] = config
    raydium[73:105] = mint_a
    raydium[105:137] = mint_b
    raydium[137:169] = vault_a
    raydium[169:201] = vault_b
    raydium[233:235] = bytes((6, 9))
    raydium[235:237] = (8).to_bytes(2, "little")
    raydium[237:253] = (1_000_000).to_bytes(16, "little")
    raydium[253:269] = (2**64).to_bytes(16, "little")
    raydium[269:273] = (0).to_bytes(4, "little", signed=True)

    decoded = _decode_onchain_pool("raydium-clmm", bytes(raydium))

    assert decoded is not None
    assert decoded.tick_spacing == 8
    assert decoded.tick_current_index == 0
    assert decoded.liquidity == 1_000_000
    assert decoded.fee_config_address == _base58_encode(config)
    assert decoded.dynamic_fee_active is False
    assert decoded.fee_rate_numerator is None
    assert decoded.swaps_enabled is True
    assert decoded.fee_mode == 0

    raydium[389] = 1 << 4
    disabled = _decode_onchain_pool("raydium-clmm", bytes(raydium))
    assert disabled is not None
    assert disabled.swaps_enabled is False
    raydium[389] = 0
    config_data = bytearray(117)
    config_data[:8] = _anchor_discriminator("AmmConfig")
    config_data[47:51] = (2_500).to_bytes(4, "little")
    assert _decode_raydium_clmm_fee_rate(bytes(config_data)) == 2_500


def test_pancakeswap_fee_resolver_uses_mainnet_pool_and_config_fixtures() -> None:
    fixture_dir = Path(__file__).parent / "fixtures"
    manifest = json.loads((fixture_dir / "pancakeswap_clmm_accounts.json").read_text())
    pool_data = (fixture_dir / "pancakeswap_clmm_pool_state.bin").read_bytes()
    config_data = (fixture_dir / "pancakeswap_clmm_amm_config.bin").read_bytes()

    assert manifest["program_owner"] == SOLANA_DEX_PROGRAM_OWNERS["pancakeswap-clmm"]
    assert len(pool_data) == manifest["pool_length"] == 1544
    assert len(config_data) == manifest["config_length"] == 117
    pool = _decode_onchain_pool("pancakeswap-clmm", pool_data)
    config = _decode_pancakeswap_clmm_amm_config(config_data)

    assert pool is not None
    assert pool.fee_config_address == manifest["config_address"]
    assert pool.tick_spacing == manifest["pool_tick_spacing"] == 10
    assert config is not None
    assert config.trade_fee_rate == manifest["config_trade_fee_rate"] == 100
    assert config.tick_spacing == pool.tick_spacing

    invalid_rate = bytearray(config_data)
    invalid_rate[47:51] = (1_000_000).to_bytes(4, "little")
    assert _decode_pancakeswap_clmm_amm_config(bytes(invalid_rate)) is None
    invalid_config_layout = bytearray(config_data)
    invalid_config_layout[0] ^= 1
    assert _decode_pancakeswap_clmm_amm_config(bytes(invalid_config_layout)) is None
    assert _decode_pancakeswap_clmm_amm_config(config_data[:-1]) is None
    invalid_pool_layout = _decode_onchain_pool("pancakeswap-clmm", pool_data[:-1])
    assert invalid_pool_layout is None


def test_pancakeswap_config_account_refresh_requires_owner_layout_and_matching_pool() -> None:
    fixture_dir = Path(__file__).parent / "fixtures"
    manifest = json.loads((fixture_dir / "pancakeswap_clmm_accounts.json").read_text())
    config_data = (fixture_dir / "pancakeswap_clmm_amm_config.bin").read_bytes()
    pool = _decode_onchain_pool(
        "pancakeswap-clmm",
        (fixture_dir / "pancakeswap_clmm_pool_state.bin").read_bytes(),
    )
    assert pool is not None
    monitor = SolanaDexMarketMonitor()
    monitor._pool_states[manifest["pool_address"]] = pool
    monitor._apply_pool_state(
        manifest["pool_address"],
        replace(pool, fee_rate_numerator=100, pool_fee_bps=1.0),
    )
    shared_pool = "shared-pancakeswap-pool"
    monitor._apply_pool_state(
        shared_pool,
        replace(pool, fee_rate_numerator=100, pool_fee_bps=1.0),
    )
    monitor._account_roles[manifest["config_address"]] = (
        "clmm_fee_config",
        manifest["config_address"],
    )

    def notify(raw: bytes, owner: str, slot: int) -> None:
        asyncio.run(
            monitor._account_update(
                manifest["config_address"],
                slot,
                {"owner": owner, "data": [base64.b64encode(raw).decode(), "base64"]},
            )
        )

    updated = bytearray(config_data)
    updated[47:51] = (250).to_bytes(4, "little")
    notify(bytes(updated), manifest["program_owner"], 10)
    market = monitor.markets[f"solana:pancakeswap-clmm:{manifest['pool_address']}"]
    assert market.pool_fee_bps == 2.5
    assert market.pool_fee_source == "pancakeswap-clmm-amm-config"
    shared_market = monitor.markets[f"solana:pancakeswap-clmm:{shared_pool}"]
    assert shared_market.pool_fee_bps == 2.5

    notify(bytes(updated), "wrong-owner", 11)
    market = monitor.markets[f"solana:pancakeswap-clmm:{manifest['pool_address']}"]
    assert monitor._pool_states[manifest["pool_address"]].pool_fee_bps is None
    assert market.pool_fee_bps is None
    assert market.pool_fee_source is None
    assert monitor._pool_states[shared_pool].pool_fee_bps is None
    assert monitor.markets[f"solana:pancakeswap-clmm:{shared_pool}"].pool_fee_bps is None

    mismatched_spacing = bytearray(config_data)
    mismatched_spacing[51:53] = (8).to_bytes(2, "little")
    notify(bytes(mismatched_spacing), manifest["program_owner"], 12)
    assert monitor._pool_states[manifest["pool_address"]].fee_rate_numerator is None


def test_pancakeswap_pool_account_rejects_wrong_discriminator_and_length() -> None:
    fixture_dir = Path(__file__).parent / "fixtures"
    fixture = (fixture_dir / "pancakeswap_clmm_pool_state.bin").read_bytes()
    invalid_discriminator = bytearray(fixture)
    invalid_discriminator[0] ^= 1
    assert _decode_onchain_pool("pancakeswap-clmm", bytes(invalid_discriminator)) is None
    assert _decode_onchain_pool("pancakeswap-clmm", fixture[:-1]) is None


def _launchlab_config_fixture(curve_type: int, fee_rate: int) -> bytes:
    config = bytearray(43)
    config[:8] = _anchor_discriminator("LaunchpadConfig")
    config[24] = curve_type
    config[35:43] = fee_rate.to_bytes(8, "little")
    return bytes(config)


def _launchlab_pool_fixture(mint_a: bytes, mint_b: bytes, config: bytes) -> bytes:
    pool = bytearray(429)
    pool[:8] = _anchor_discriminator("PoolState")
    pool[17] = 0
    pool[18:20] = bytes((6, 9))
    pool[37:45] = (1_000_000).to_bytes(8, "little")
    pool[45:53] = (2_000_000).to_bytes(8, "little")
    pool[53:61] = (500_000).to_bytes(8, "little")
    pool[141:173] = config
    pool[205:237] = mint_a
    pool[237:269] = mint_b
    return bytes(pool)


def test_launchlab_supported_curve_configs_refresh_pool_fee_and_quote_rows() -> None:
    now = pd.Timestamp.now(tz="UTC")
    rate = 12_345
    decoded_configs = [
        _decode_launchlab_config(_launchlab_config_fixture(curve, rate)) for curve in (0, 1, 2)
    ]
    assert decoded_configs == [
        (0, rate),
        (1, rate),
        (2, rate),
    ]
    assert _decode_launchlab_config(_launchlab_config_fixture(3, rate)) is None
    assert _decode_launchlab_config(_launchlab_config_fixture(1, 1_000_000)) is None

    for curve_type in (0, 1, 2):
        monitor = SolanaDexMarketMonitor()
        pool_address = f"launchlab-{curve_type}"
        config_bytes = bytes([30 + curve_type]) * 32
        config_address = _base58_encode(config_bytes)
        mint_a = _base58_encode(bytes([40 + curve_type]) * 32)
        mint_b = _base58_encode(bytes([50 + curve_type]) * 32)
        pool_fixture = _launchlab_pool_fixture(
            _base58_decode(mint_a), _base58_decode(mint_b), config_bytes
        )
        decoded_pool = _decode_onchain_pool("raydium-launchlab", pool_fixture)
        assert decoded_pool is not None
        assert decoded_pool.curve_config == config_address
        market_id = f"solana:raydium-launchlab:{pool_address}"
        monitor.markets[market_id] = DexMarketSnapshot(
            market_id,
            "solana",
            "raydium-launchlab",
            pool_address,
            mint_a,
            mint_b,
            "BASE",
            "QUOTE",
            1.0,
            1.0,
            1.0,
            5_000.0,
            1_000.0,
            1,
            1,
            None,
            None,
            now,
            "fixture",
        )
        monitor.markets[f"solana:other:{pool_address}"] = DexMarketSnapshot(
            f"solana:other:{pool_address}",
            "solana",
            "other",
            f"other-{pool_address}",
            mint_a,
            f"other-quote-{curve_type}",
            "BASE",
            "QUOTE",
            1.0,
            1.0,
            1.0,
            5_000.0,
            1_000.0,
            1,
            1,
            None,
            None,
            now,
            "fixture",
        )
        state = decoded_pool
        monitor._launchlab_config_fees[config_address] = (curve_type, rate)
        monitor._pool_states[pool_address] = state
        monitor._vault_raw_amounts[state.vault_a] = 100
        monitor._vault_raw_amounts[state.vault_b] = 100
        monitor._vault_updated_at[state.vault_a] = now
        monitor._vault_updated_at[state.vault_b] = now
        monitor._liquidity_observations[pool_address] = PoolLiquidityObservation(
            100, 100, None, now, "valid"
        )
        monitor._liquidity_observations[f"other-{pool_address}"] = PoolLiquidityObservation(
            100, 100, None, now, "valid"
        )
        monitor._sync_liquidity_stats()
        monitor._apply_pool_state(pool_address, state)

        row = monitor.markets[market_id]
        assert row.pool_fee_bps == rate / 100
        assert row.pool_fee_source == "launchlab-config-account"
        pool_markets = monitor._executable_pool_markets(now)
        launchlab_market = next(
            pool for pool in pool_markets if pool.metadata.address == pool_address
        )
        assert launchlab_market.metadata.fee_bps == round(rate / 100)
        assert launchlab_market.metadata.metadata["fee_source"] == "launchlab-config-account"

        monitor._refresh_account_descriptors()
        assert monitor._account_descriptors[config_address] == "base64"
        assert monitor._account_roles[config_address] == ("launchlab_config", config_address)
        asyncio.run(
            monitor._account_update(
                config_address,
                200,
                {
                    "owner": SOLANA_DEX_PROGRAM_OWNERS["raydium-launchlab"],
                    "data": [
                        base64.b64encode(
                            _launchlab_config_fixture(curve_type, rate + 100)
                        ).decode(),
                        "base64",
                    ],
                },
            )
        )
        assert monitor._pool_states[pool_address].curve_fee_rate == rate + 100
        assert monitor.markets[market_id].pool_fee_bps == (rate + 100) / 100

        # A subsequent pool update with no config fields keeps the last known config fee.
        monitor._apply_pool_state(pool_address, state, 201)
        assert monitor._pool_states[pool_address].curve_fee_rate == rate + 100

        asyncio.run(
            monitor._account_update(
                config_address,
                202,
                {
                    "owner": SOLANA_DEX_PROGRAM_OWNERS["raydium-launchlab"],
                    "data": [
                        base64.b64encode(_launchlab_config_fixture(3, rate)).decode(),
                        "base64",
                    ],
                },
            )
        )
        assert monitor._pool_states[pool_address].curve_fee_rate is None
        assert monitor.markets[market_id].pool_fee_bps is None
        assert pool_address not in {
            pool.metadata.address for pool in monitor._executable_pool_markets(now)
        }


def test_ray_clmm_and_pancakeswap_tick_array_layouts_decode_initialized_ticks() -> None:
    pool_address = _base58_encode(bytes([7]) * 32)
    for dex_id in ("raydium-clmm", "pancakeswap-clmm"):
        data = bytearray(44 + 60 * 168)
        data[:8] = _anchor_discriminator("TickArrayState")
        data[8:40] = bytes([7]) * 32
        data[40:44] = (-60).to_bytes(4, "little", signed=True)
        tick_offset = 44 + 2 * 168
        data[tick_offset : tick_offset + 4] = (-58).to_bytes(4, "little", signed=True)
        data[tick_offset + 4 : tick_offset + 20] = (-123).to_bytes(
            16, "little", signed=True
        )
        data[tick_offset + 20 : tick_offset + 36] = (123).to_bytes(16, "little")

        decoded = _decode_concentrated_tick_array(dex_id, bytes(data), pool_address, 1)

        assert decoded is not None
        assert decoded.start_tick_index == -60
        assert decoded.ticks == ((-58, -123),)


def test_orca_fixed_and_dynamic_tick_array_layouts_decode_liquidity_net() -> None:
    pool_address = _base58_encode(bytes([8]) * 32)
    fixed = bytearray(12 + 88 * 113 + 32)
    fixed[:8] = _anchor_discriminator("FixedTickArray")
    fixed[8:12] = (-88).to_bytes(4, "little", signed=True)
    fixed_tick = 12 + 3 * 113
    fixed[fixed_tick] = 1
    fixed[fixed_tick + 1 : fixed_tick + 17] = (-44).to_bytes(
        16, "little", signed=True
    )
    fixed[12 + 88 * 113 :] = bytes([8]) * 32

    decoded_fixed = _decode_concentrated_tick_array(
        "orca-whirlpool", bytes(fixed), pool_address, 1
    )
    assert decoded_fixed is not None
    assert decoded_fixed.start_tick_index == -88
    assert decoded_fixed.ticks == ((-85, -44),)

    dynamic = bytearray(60 + 88)
    dynamic[:8] = _anchor_discriminator("DynamicTickArray")
    dynamic[8:12] = (0).to_bytes(4, "little", signed=True)
    dynamic[12:44] = bytes([8]) * 32
    dynamic[44:60] = (1 << 2).to_bytes(16, "little")
    dynamic[60 + 2] = 1
    dynamic[60 + 3 : 60 + 19] = (55).to_bytes(16, "little", signed=True)
    dynamic.extend(bytes(112))

    decoded_dynamic = _decode_concentrated_tick_array(
        "orca-whirlpool", bytes(dynamic), pool_address, 1
    )
    assert decoded_dynamic is not None
    assert decoded_dynamic.start_tick_index == 0
    assert decoded_dynamic.ticks == ((2, 55),)


def test_concentrated_state_applies_liquidity_net_at_crossed_ticks() -> None:
    state = OnchainPoolState(
        "raydium-clmm",
        "mint-a",
        "mint-b",
        sqrt_price_x64=2**64,
        tick_spacing=1,
        tick_current_index=0,
        liquidity=100,
    )

    concentrated = _concentrated_state_from_arrays(
        "raydium-clmm",
        state,
        (
            ConcentratedTickArray(-60, ((-1, -100),)),
            ConcentratedTickArray(0, ((1, 100),)),
        ),
    )

    assert concentrated is not None
    assert any(
        segment.lower_sqrt_price_x64 < 2**64 <= segment.upper_sqrt_price_x64
        and segment.liquidity == 100
        for segment in concentrated.segments
    )
    assert any(segment.liquidity == 200 for segment in concentrated.segments)


def test_tick_array_account_refresh_is_owner_checked_and_rejects_older_slots() -> None:
    pool_bytes = bytes([9]) * 32
    pool_address = _base58_encode(pool_bytes)
    tick_array_address = _base58_encode(bytes([10]) * 32)
    monitor = SolanaDexMarketMonitor()
    monitor._pool_states[pool_address] = OnchainPoolState(
        "raydium-clmm",
        "mint-a",
        "mint-b",
        tick_spacing=1,
        tick_current_index=0,
        liquidity=100,
        sqrt_price_x64=2**64,
        dynamic_fee_active=False,
    )
    monitor._tick_array_expected_starts[tick_array_address] = (pool_address, 0)
    monitor._account_roles[tick_array_address] = ("tick_array", pool_address)

    def notification(net: int) -> dict:
        raw = bytearray(44 + 60 * 168)
        raw[:8] = _anchor_discriminator("TickArrayState")
        raw[8:40] = pool_bytes
        raw[40:44] = (0).to_bytes(4, "little", signed=True)
        offset = 44 + 168
        raw[offset : offset + 4] = (1).to_bytes(4, "little", signed=True)
        raw[offset + 4 : offset + 20] = net.to_bytes(16, "little", signed=True)
        raw[offset + 20 : offset + 36] = (1).to_bytes(16, "little")
        return {
            "owner": SOLANA_DEX_PROGRAM_OWNERS["raydium-clmm"],
            "data": [base64.b64encode(raw).decode(), "base64"],
        }

    asyncio.run(monitor._account_update(tick_array_address, 200, notification(10)))
    asyncio.run(monitor._account_update(tick_array_address, 199, notification(20)))

    assert monitor._tick_array_slots[tick_array_address] == 200
    assert monitor._tick_arrays[tick_array_address].ticks == ((1, 10),)

    asyncio.run(monitor._account_update(tick_array_address, 201, None))
    assert tick_array_address not in monitor._tick_arrays
    assert monitor._tick_array_slots[tick_array_address] == 201


def test_multiple_account_snapshots_retain_each_accounts_context_slot(monkeypatch) -> None:
    discovery = SolanaProgramPoolDiscovery(max_account_batch=1)
    slots = {"pool-a": 300, "pool-b": 305}

    def fake_rpc(method, params, **_kwargs):
        address = params[0][0]
        return {
            "context": {"slot": slots[address]},
            "value": [
                {
                    "owner": "program",
                    "lamports": 1,
                    "data": [base64.b64encode(b"fixture").decode(), "base64"],
                }
            ],
        }

    monkeypatch.setattr(discovery, "_rpc", fake_rpc)

    accounts = discovery.get_multiple_accounts(("pool-a", "pool-b"))

    assert set(accounts) == {"pool-a", "pool-b"}
    assert discovery.last_multiple_accounts_slot == 305
    assert discovery.last_account_slots == slots


def test_partitioned_program_scan_covers_all_first_byte_prefixes(monkeypatch) -> None:
    discovery = SolanaProgramPoolDiscovery()
    seen: set[bytes] = set()
    from threading import Lock

    seen_lock = Lock()

    def fake_rpc(method, params):
        assert method == "getProgramAccounts"
        partition = params[1]["filters"][-1]["memcmp"]
        prefix = partition["bytes"]
        # The leading-zero partition is base58 "1"; other one-byte
        # partitions decode to one byte as well.
        from quant_research.dex_market_data import _base58_decode
        with seen_lock:
            seen.add(_base58_decode(prefix))
        return []

    monkeypatch.setattr(discovery, "_rpc", fake_rpc)
    rows = list(discovery.iter_program_accounts_partitioned(
        "program",
        [{"memcmp": {"offset": 0, "bytes": "discriminator"}}],
        partition_offset=72,
        field_length=32,
        slice_offset=8,
        slice_length=325,
        concurrency=4,
        request_budget=256,
    ))

    assert rows == []
    assert seen == {bytes([value]) for value in range(256)}


def test_concentrated_pool_state_refresh_rejects_older_slots() -> None:
    monitor = SolanaDexMarketMonitor()
    pool_address = "clmm-pool"
    monitor._apply_pool_state(
        pool_address,
        OnchainPoolState(
            "raydium-clmm", "mint-a", "mint-b", tick_current_index=1
        ),
        slot=200,
    )
    monitor._apply_pool_state(
        pool_address,
        OnchainPoolState(
            "raydium-clmm", "mint-a", "mint-b", tick_current_index=2
        ),
        slot=199,
    )

    assert monitor._pool_slots[pool_address] == 200
    assert monitor._pool_states[pool_address].tick_current_index == 1


def test_verified_clmm_states_enter_executable_pool_registry() -> None:
    monitor = SolanaDexMarketMonitor()
    now = pd.Timestamp.now(tz="UTC")
    q64 = 1 << 64
    expected_protocols = {
        "raydium-clmm": DexProtocol.RAYDIUM,
        "orca-whirlpool": DexProtocol.ORCA,
        "pancakeswap-clmm": DexProtocol.PANCAKESWAP,
    }
    for index, (dex_id, protocol) in enumerate(expected_protocols.items()):
        pool_address = f"pool-{dex_id}"
        token_mint = f"token-{dex_id}"
        tick_array_address = f"tick-array-{dex_id}"
        fee_on = 0 if dex_id != "orca-whirlpool" else None
        state = OnchainPoolState(
            dex_id,
            USDC_MINT,
            token_mint,
            decimals_a=6,
            decimals_b=6,
            sqrt_price_x64=q64,
            tick_spacing=1,
            tick_current_index=0,
            liquidity=100_000,
            pool_fee_bps=30,
            fee_rate_numerator=3_000,
            fee_rate_denominator=1_000_000,
            fee_config_address=("fee-config" if fee_on == 0 else None),
            dynamic_fee_active=False if fee_on == 0 else None,
            fee_mode=fee_on,
            swaps_enabled=True if fee_on == 0 else None,
        )
        monitor._pool_states[pool_address] = state
        monitor._pool_state_updated_at[pool_address] = now
        monitor._pool_slots[pool_address] = 100 + index
        monitor._tick_arrays[tick_array_address] = ConcentratedTickArray(0, ())
        monitor._tick_array_expected_starts[tick_array_address] = (pool_address, 0)
        monitor._account_roles[tick_array_address] = ("tick_array", pool_address)
        monitor.markets[f"solana:{dex_id}:{pool_address}"] = DexMarketSnapshot(
            f"solana:{dex_id}:{pool_address}",
            "solana",
            dex_id,
            pool_address,
            USDC_MINT,
            token_mint,
            "USDC",
            dex_id,
            1.0,
            1.0,
            1.0,
            10_000.0,
            1_000.0,
            1,
            1,
            30.0,
            None,
            now,
            "fixture",
        )
        monitor._mint_programs[USDC_MINT] = SPL_TOKEN_PROGRAM_ID
        monitor._mint_programs[token_mint] = SPL_TOKEN_PROGRAM_ID

    pools = monitor._executable_pool_markets(now)

    assert {market.metadata.protocol for market in pools} == set(expected_protocols.values())
    assert all(isinstance(market.adapter, ConcentratedLiquidityQuoteAdapter) for market in pools)
    assert {market.metadata.kind for market in pools} == {PoolKind.CLMM, PoolKind.WHIRLPOOL}
    for market in pools:
        quote = market.adapter.quote_exact_in(
            market.metadata,
            market.state,
            market.metadata.token_b.mint,
            100,
        )
        assert quote.amount_out > 0
        assert quote.pool_fee_amount > 0

    raydium_pool = "pool-raydium-clmm"
    raydium_tick_array = "tick-array-raydium-clmm"
    monitor._tick_arrays.pop(raydium_tick_array)
    assert raydium_pool not in {
        market.metadata.address for market in monitor._executable_pool_markets(now)
    }

    monitor._tick_arrays[raydium_tick_array] = ConcentratedTickArray(0, ())
    monitor._pool_state_updated_at[raydium_pool] = now - pd.Timedelta(seconds=10)
    assert raydium_pool not in {
        market.metadata.address for market in monitor._executable_pool_markets(now)
    }


def test_clmm_pool_registry_rejects_unverified_fee_and_disabled_swap_modes() -> None:
    monitor = SolanaDexMarketMonitor()
    now = pd.Timestamp.now(tz="UTC")
    cases = (
        ("dynamic", OnchainPoolState(
            "raydium-clmm", USDC_MINT, "dynamic-token", decimals_a=6, decimals_b=6,
            sqrt_price_x64=1 << 64, tick_spacing=1, tick_current_index=0,
            liquidity=100_000, pool_fee_bps=30, fee_rate_numerator=3_000,
            fee_config_address="dynamic-config", dynamic_fee_active=True,
            fee_mode=0, swaps_enabled=True,
        )),
        ("unknown-fee", OnchainPoolState(
            "pancakeswap-clmm", USDC_MINT, "unknown-fee-token", decimals_a=6,
            decimals_b=6, sqrt_price_x64=1 << 64, tick_spacing=1,
            tick_current_index=0, liquidity=100_000, pool_fee_bps=None,
            fee_rate_numerator=None, fee_config_address="unknown-config",
            dynamic_fee_active=False, fee_mode=0, swaps_enabled=True,
        )),
        ("disabled", OnchainPoolState(
            "raydium-clmm", USDC_MINT, "disabled-token", decimals_a=6, decimals_b=6,
            sqrt_price_x64=1 << 64, tick_spacing=1, tick_current_index=0,
            liquidity=100_000, pool_fee_bps=30, fee_rate_numerator=3_000,
            fee_config_address="disabled-config", dynamic_fee_active=False,
            fee_mode=0, swaps_enabled=False,
        )),
    )
    for index, (label, state) in enumerate(cases):
        pool_address = f"pool-{label}"
        token_mint = state.mint_b
        tick_array_address = f"tick-array-{label}"
        monitor._pool_states[pool_address] = state
        monitor._pool_state_updated_at[pool_address] = now
        monitor._pool_slots[pool_address] = 100 + index
        monitor._tick_arrays[tick_array_address] = ConcentratedTickArray(0, ())
        monitor._tick_array_expected_starts[tick_array_address] = (pool_address, 0)
        monitor._account_roles[tick_array_address] = ("tick_array", pool_address)
        monitor.markets[f"solana:{state.dex_id}:{pool_address}"] = DexMarketSnapshot(
            f"solana:{state.dex_id}:{pool_address}", "solana", state.dex_id,
            pool_address, USDC_MINT, token_mint, "USDC", label, 1.0, 1.0, 1.0,
            10_000.0, 1_000.0, 1, 1, None, None, now, "fixture",
        )
        monitor._mint_programs[USDC_MINT] = SPL_TOKEN_PROGRAM_ID
        monitor._mint_programs[token_mint] = SPL_TOKEN_PROGRAM_ID

    assert monitor._executable_pool_markets(now) == ()


def test_meteora_damm_v2_compounding_account_decodes_verified_flat_fee_state() -> None:
    mint_a = bytes(range(1, 33))
    mint_b = bytes(range(33, 65))
    vault_a = bytes(range(65, 97))
    vault_b = bytes(range(97, 129))
    data = bytearray(1112)
    data[:8] = _anchor_discriminator("Pool")
    data[8:16] = (2_500_000).to_bytes(8, "little")
    data[16] = 2  # RateLimiter base fee mode; verified flat cliff fee path.
    data[56] = 0  # Dynamic fee disabled.
    data[168:200] = mint_a
    data[200:232] = mint_b
    data[232:264] = vault_a
    data[264:296] = vault_b
    data[456:472] = (1 << 64).to_bytes(16, "little")
    data[484] = 2  # CollectFeeMode::Compounding.
    data[680:688] = (10_000_000).to_bytes(8, "little")
    data[688:696] = (20_000_000).to_bytes(8, "little")
    data[696] = 1  # Layout V1 tracks token_a_amount/token_b_amount.

    decoded = _decode_onchain_pool("meteora-damm-v2", bytes(data))
    assert decoded is not None
    assert decoded.mint_a == _base58_encode(mint_a)
    assert decoded.vault_b == _base58_encode(vault_b)
    assert decoded.sqrt_price_x64 == 1 << 64
    assert decoded.reserve_a == 10_000_000
    assert decoded.reserve_b == 20_000_000
    assert decoded.damm_layout_version == 1
    assert decoded.pool_fee_numerator == 2_500_000
    assert decoded.collect_fee_mode == 2

    # Layout V0 leaves these bytes untracked, so they cannot be treated as
    # compounding reserves even though the offsets contain nonzero bytes.
    v0 = bytearray(data)
    v0[696] = 0
    decoded_v0 = _decode_onchain_pool("meteora-damm-v2", bytes(v0))
    assert decoded_v0 is not None
    assert decoded_v0.damm_layout_version == 0
    assert decoded_v0.collect_fee_mode == 2
    assert decoded_v0.reserve_a is None
    assert decoded_v0.reserve_b is None

    data[16] = 0
    data[22:24] = (3).to_bytes(2, "little")
    data[24:32] = (10).to_bytes(8, "little")
    data[32:40] = (1_000).to_bytes(8, "little")
    data[480] = 1
    scheduled = _decode_onchain_pool("meteora-damm-v2", bytes(data))
    assert scheduled is not None
    assert scheduled.damm_base_fee_mode == 0
    assert scheduled.damm_fee_period_frequency == 10
    data[16] = 2
    data[56] = 1
    data[64:68] = (1_000_000).to_bytes(4, "little")
    data[68:72] = (1_000).to_bytes(4, "little")
    data[72:74] = (10).to_bytes(2, "little")
    data[120:136] = (100_000).to_bytes(16, "little")
    dynamic = _decode_onchain_pool("meteora-damm-v2", bytes(data))
    assert dynamic is not None
    assert dynamic.damm_variable_fee_control == 1_000
    assert dynamic.damm_volatility_accumulator == 100_000

    data[56] = 1
    data[72:74] = b"\x00\x00"
    assert _decode_onchain_pool("meteora-damm-v2", bytes(data)) is None
    assert _decode_onchain_pool("meteora-damm-v2", bytes(data[:1111])) is None


@pytest.mark.parametrize("mode", [3, 4])
def test_meteora_damm_v2_decodes_market_cap_scheduler_modes(mode: int) -> None:
    fixture = (
        "market_cap_linear" if mode == 3 else "market_cap_exponential"
    )
    data = (Path(__file__).parent / "fixtures" / f"meteora_damm_v2_{fixture}.bin").read_bytes()
    decoded = _decode_onchain_pool("meteora-damm-v2", data)

    assert decoded is not None
    assert decoded.damm_base_fee_mode == mode
    assert decoded.damm_sqrt_price_step_bps == 100
    assert decoded.damm_scheduler_expiration_duration == 1_000
    assert decoded.damm_init_sqrt_price_x64 == 1 << 64
    assert decoded.damm_current_sqrt_price_x64 == (1 << 64) * 103 // 100
    assert decoded.pool_fee_numerator == 2_500_000
    missing_price = bytearray(data)
    missing_price[456:472] = b"\x00" * 16
    assert _decode_onchain_pool("meteora-damm-v2", bytes(missing_price)) is None

    fee_state = MeteoraDammV2CompoundingState(
        10_000_000,
        20_000_000,
        decoded.pool_fee_numerator,
        base_fee_mode=mode,
        activation_point=decoded.damm_activation_point,
        activation_type=decoded.damm_activation_type,
        fee_number_of_periods=decoded.damm_fee_number_of_periods,
        fee_reduction_factor=decoded.damm_fee_reduction_factor,
        sqrt_price_step_bps=decoded.damm_sqrt_price_step_bps,
        scheduler_expiration_duration=decoded.damm_scheduler_expiration_duration,
        init_sqrt_price_x64=decoded.damm_init_sqrt_price_x64,
        current_sqrt_price_x64=decoded.damm_current_sqrt_price_x64,
        current_slot=150,
    )
    fee = meteora_damm_v2_fee_numerator(fee_state, 150)
    assert fee < decoded.pool_fee_numerator
    assert meteora_damm_v2_fee_numerator(fee_state, 1_101) < decoded.pool_fee_numerator
    quote_pool = PoolMetadata(
        "market-cap-pool",
        DexProtocol.METEORA,
        PoolKind.DYNAMIC_AMM,
        SolanaToken(decoded.mint_a, 6),
        SolanaToken(decoded.mint_b, 6),
        25,
    )
    quote = MeteoraDammV2QuoteAdapter().quote_exact_in(
        quote_pool,
        PoolStateSnapshot(150, pd.Timestamp.now(tz="UTC"), fee_state),
        decoded.mint_a,
        100_000,
    )
    assert quote.pool_fee_bps == round(fee * 10_000 / 1_000_000_000)

    now = pd.Timestamp.now(tz="UTC")
    monitor = SolanaDexMarketMonitor()
    market_id = f"solana:meteora-damm-v2:market-cap-{mode}"
    monitor.markets[market_id] = DexMarketSnapshot(
        market_id,
        "solana",
        "meteora-damm-v2",
        f"market-cap-{mode}",
        decoded.mint_a,
        decoded.mint_b,
        "A",
        "B",
        1.0,
        1.0,
        1.0,
        1_000.0,
        100.0,
        1,
        1,
        None,
        None,
        now,
        "fixture",
    )
    monitor._current_slot = 150
    monitor._current_slot_updated_at = now
    monitor._apply_pool_state(f"market-cap-{mode}", decoded, 150)

    dashboard_row = monitor.markets[market_id]
    assert dashboard_row.pool_fee_bps == pytest.approx(fee * 10_000 / 1_000_000_000)
    assert dashboard_row.pool_fee_source == "meteora-damm-v2-pool-account"


@pytest.mark.parametrize(
    ("mode", "fixture"),
    [(0, "slot_linear"), (1, "slot_exponential")],
)
def test_meteora_damm_v2_decodes_slot_activated_schedule_fixtures(
    mode: int, fixture: str
) -> None:
    data = (Path(__file__).parent / "fixtures" / f"meteora_damm_v2_{fixture}.bin").read_bytes()

    decoded = _decode_onchain_pool("meteora-damm-v2", data)

    assert decoded is not None
    assert decoded.damm_base_fee_mode == mode
    assert decoded.damm_activation_type == 0
    assert decoded.damm_fee_period_frequency == 10
    assert decoded.damm_fee_number_of_periods == 3


def test_live_meteora_damm_v2_only_b_account_resolves_dashboard_fee() -> None:
    pool_address = "FNnkNmRSxUTPqy7cEiRGT1CaWx2Y4o1SYTQKu266woiB"
    data = (
        Path(__file__).parent / "fixtures" / "meteora_damm_v2_only_b_flat_pool.bin"
    ).read_bytes()
    state = _decode_onchain_pool("meteora-damm-v2", data)

    assert state is not None
    assert state.collect_fee_mode == 1  # Meteora CollectFeeMode::OnlyB
    assert state.pool_fee_numerator == 100_000
    assert state.damm_base_fee_mode == 0
    assert state.pool_fee_bps == 1.0

    now = pd.Timestamp.now(tz="UTC")
    market_id = f"solana:meteora-damm-v2:{pool_address}"
    monitor = SolanaDexMarketMonitor()
    monitor.markets[market_id] = DexMarketSnapshot(
        market_id,
        "solana",
        "meteora-damm-v2",
        pool_address,
        state.mint_a,
        state.mint_b,
        "SOL",
        "TOKEN",
        1.0,
        1.0,
        1.0,
        30_000.0,
        1_000.0,
        1,
        1,
        None,
        None,
        now,
        "fixture",
    )
    live_slot = state.damm_activation_point + 100
    monitor._current_slot = live_slot
    monitor._current_slot_updated_at = now
    monitor._apply_pool_state(pool_address, state, live_slot)

    dashboard_row = monitor.markets[market_id]
    assert dashboard_row.pool_fee_bps == 1.0
    assert dashboard_row.pool_fee_source == "meteora-damm-v2-pool-account"


def test_meteora_damm_v2_slot_scheduler_uses_live_slot_and_current_dynamic_fee() -> None:
    state = MeteoraDammV2CompoundingState(
        1_000_000,
        2_000_000,
        2_500_000,
        base_fee_mode=0,
        activation_point=1_000,
        activation_type=0,
        fee_period_frequency=10,
        fee_number_of_periods=3,
        fee_reduction_factor=100_000,
        variable_fee_control=1_000,
        bin_step=10,
        volatility_accumulator=100_000,
        max_volatility_accumulator=1_000_000,
        current_slot=1_020,
    )
    expected_base = 2_300_000
    dynamic_fee = (100_000 * 10) ** 2 * 1_000
    expected_dynamic = (dynamic_fee + 100_000_000_000 - 1) // 100_000_000_000

    assert meteora_damm_v2_fee_numerator(state, state.current_slot) == (
        expected_base + expected_dynamic
    )
    with pytest.raises(UnsupportedPoolState, match="current slot"):
        meteora_damm_v2_fee_numerator(state, None)


def test_meteora_damm_v2_slot_updates_refresh_dashboard_fee_row() -> None:
    now = pd.Timestamp.now(tz="UTC")
    monitor = SolanaDexMarketMonitor()
    market_id = "solana:meteora-damm-v2:slot-scheduled-pool"
    monitor.markets[market_id] = DexMarketSnapshot(
        market_id,
        "solana",
        "meteora-damm-v2",
        "slot-scheduled-pool",
        "mint-a",
        "mint-b",
        "A",
        "B",
        1.0,
        1.0,
        1.0,
        1_000.0,
        100.0,
        1,
        1,
        None,
        None,
        now,
        "fixture",
    )
    state = OnchainPoolState(
        "meteora-damm-v2",
        "mint-a",
        "mint-b",
        reserve_a=1_000_000,
        reserve_b=2_000_000,
        pool_fee_bps=25.0,
        pool_fee_numerator=2_500_000,
        collect_fee_mode=2,
        damm_base_fee_mode=0,
        damm_activation_type=0,
        damm_activation_point=1_000,
        damm_fee_period_frequency=10,
        damm_fee_number_of_periods=3,
        damm_fee_reduction_factor=100_000,
    )

    monitor._apply_pool_state("slot-scheduled-pool", state, 1_000)
    assert monitor.markets[market_id].pool_fee_bps == 25.0

    asyncio.run(monitor._slot_update(1_020))

    assert monitor.markets[market_id].pool_fee_bps == 23.0


def test_meteora_damm_v2_compounding_quote_handles_both_directions_and_fee_rounding() -> None:
    pool = PoolMetadata(
        "pool",
        DexProtocol.METEORA,
        PoolKind.DYNAMIC_AMM,
        SolanaToken("a", 6),
        SolanaToken("b", 6),
        25,
    )
    state = PoolStateSnapshot(
        10,
        pd.Timestamp("2026-11-24T00:00:00Z"),
        MeteoraDammV2CompoundingState(1_000_000, 2_000_000, 2_500_000),
    )
    adapter = MeteoraDammV2QuoteAdapter()
    a_to_b = adapter.quote_exact_in(pool, state, "a", 100_000)
    b_to_a = adapter.quote_exact_in(pool, state, "b", 100_000)
    assert a_to_b.amount_out == 181_363
    assert a_to_b.pool_fee_amount == 455
    assert a_to_b.pool_fee_mint == "b"
    assert dict(a_to_b.pool_fee_components_bps) == {
        "protocol": 5,
        "compounding": 0,
        "claiming": 20,
    }
    assert b_to_a.amount_out == 47_255
    assert b_to_a.pool_fee_amount == 250
    assert b_to_a.pool_fee_mint == "b"
    scheduler_state = MeteoraDammV2CompoundingState(
        1_000_000,
        2_000_000,
        2_500_000,
        base_fee_mode=0,
        activation_point=1_000,
        fee_period_frequency=10,
        fee_number_of_periods=3,
        fee_reduction_factor=100_000,
    )
    scheduled = adapter.quote_exact_in(
        pool,
        PoolStateSnapshot(10, state.observed_at, scheduler_state),
        "a",
        100_000,
        now=pd.Timestamp(1_020, unit="s", tz="UTC"),
    )
    assert scheduled.pool_fee_amount < a_to_b.pool_fee_amount


def test_meteora_dbc_decodes_pool_and_active_fee_config() -> None:
    base_mint = bytes(range(1, 33))
    config_key = bytes(range(33, 65))
    virtual_pool = bytearray(424)
    virtual_pool[:8] = _anchor_discriminator("VirtualPool")
    virtual_pool[72:104] = config_key
    virtual_pool[136:168] = base_mint
    virtual_pool[232:240] = (2_000_000).to_bytes(8, "little")
    virtual_pool[240:248] = (1_000_000).to_bytes(8, "little")
    virtual_pool[280:296] = (2**64).to_bytes(16, "little")
    decoded_pool = _decode_onchain_pool("meteora-dbc", bytes(virtual_pool))
    assert decoded_pool is not None
    assert decoded_pool.config_address == _base58_encode(config_key)
    assert decoded_pool.mint_a == _base58_encode(base_mint)

    quote_mint = bytes(range(129, 161))
    config = bytearray(1048)
    config[:8] = _anchor_discriminator("PoolConfig")
    config[8:40] = quote_mint
    config[104:112] = (2_500_000).to_bytes(8, "little")
    config[130] = 2
    config[232] = 0
    config[234] = 1
    config[280:296] = (2 * 2**64).to_bytes(16, "little")
    config[392:408] = (2**64).to_bytes(16, "little")
    config[408:424] = (2**64).to_bytes(16, "little")
    config[424:440] = (1_000_000).to_bytes(16, "little")
    config[440:456] = (2 * 2**64).to_bytes(16, "little")
    config[456:472] = (1_000_000).to_bytes(16, "little")
    decoded_config = _decode_dbc_config(bytes(config))
    assert decoded_config is not None
    assert decoded_config.quote_mint == _base58_encode(quote_mint)
    assert len(decoded_config.curve) == 2
    config[112:114] = (3).to_bytes(2, "little")
    config[114:122] = (10).to_bytes(8, "little")
    config[122:130] = (100).to_bytes(8, "little")
    config[130] = 0
    scheduled_config = _decode_dbc_config(bytes(config))
    assert scheduled_config is not None
    assert scheduled_config.fee_mode == 0
    assert scheduled_config.number_of_periods == 3
    config[136] = 1
    config[144:148] = (500_000).to_bytes(4, "little")
    config[148:152] = (1_000).to_bytes(4, "little")
    config[152:154] = (10).to_bytes(2, "little")
    assert _decode_dbc_config(bytes(config)) is not None
    config[234] = 0
    slot_activated_config = _decode_dbc_config(bytes(config))
    assert slot_activated_config is not None
    assert slot_activated_config.activation_type == 0
    config[234] = 1
    config[152:154] = b"\x00\x00"
    assert _decode_dbc_config(bytes(config)) is None


def test_meteora_dbc_decodes_known_mainnet_pool_and_config_fixtures() -> None:
    # Captured from ANT / ANT pool 7WxV5Ujc7rz4ftX5pqavXPqhTQ5VqMJW8AnYh3pSFkP9
    # and its PoolConfig on Solana mainnet on 2026-11-24.
    fixture_dir = Path(__file__).parent / "fixtures"
    pool_raw = (fixture_dir / "meteora_dbc_virtual_pool.bin").read_bytes()
    config_raw = (fixture_dir / "meteora_dbc_pool_config.bin").read_bytes()
    pool = _decode_onchain_pool("meteora-dbc", pool_raw)
    config = _decode_dbc_config(config_raw)

    assert pool is not None
    assert pool.config_address == "3TVrMyu2gKge4UUWV7QBSQZi8etYWoEK2S8AutmQgWkr"
    assert config is not None
    assert config.quote_mint == "ANTBTZQ1EUuTxUs3tfeampxdqTWPHmwyJmcWj4xoAyNe"
    assert config.fee_numerator == 30_000_000
    assert config.fee_mode == 0


def test_meteora_dbc_market_fee_tracks_live_pool_slot_and_config_schedule() -> None:
    fixture_dir = Path(__file__).parent / "fixtures"
    pool_address = "7WxV5Ujc7rz4ftX5pqavXPqhTQ5VqMJW8AnYh3pSFkP9"
    pool = _decode_onchain_pool(
        "meteora-dbc", (fixture_dir / "meteora_dbc_virtual_pool.bin").read_bytes()
    )
    assert pool is not None
    config_raw = bytearray((fixture_dir / "meteora_dbc_pool_config.bin").read_bytes())
    config_raw[112:114] = (3).to_bytes(2, "little")
    config_raw[114:122] = (10).to_bytes(8, "little")
    config_raw[122:130] = (5_000_000).to_bytes(8, "little")
    config_raw[130] = 0
    config_raw[136] = 1
    config_raw[144:148] = (500_000).to_bytes(4, "little")
    config_raw[148:152] = (1_000_000).to_bytes(4, "little")
    config_raw[152:154] = (10).to_bytes(2, "little")
    config_raw[234] = 0
    config = _decode_dbc_config(bytes(config_raw))
    assert config is not None

    monitor = SolanaDexMarketMonitor()
    monitor._dbc_configs[pool.config_address] = config
    monitor._apply_pool_state(
        pool_address,
        replace(pool, dbc_activation_point=0, dbc_volatility_accumulator=100),
        slot=1,
    )
    first = monitor.markets[f"solana:meteora-dbc:{pool_address}"]
    assert first.pool_fee_bps == pytest.approx(300.0001)
    assert first.pool_fee_source == "meteora-dbc-active-config"
    assert monitor._pool_states[pool_address].pool_fee_numerator == 30_000_010

    monitor._apply_pool_state(
        pool_address,
        replace(pool, dbc_activation_point=0, dbc_volatility_accumulator=200),
        slot=21,
    )
    updated = monitor.markets[f"solana:meteora-dbc:{pool_address}"]
    assert updated.pool_fee_bps == pytest.approx(200.0004)
    assert updated.pool_fee_source == "meteora-dbc-active-config"
    assert monitor._pool_states[pool_address].pool_fee_numerator == 20_000_040

    invalid_config = bytearray(config_raw)
    invalid_config[130] = 9
    monitor._account_roles[pool.config_address] = ("dbc_config", pool_address)
    asyncio.run(
        monitor._account_update(
            pool.config_address,
            22,
            {
                "owner": SOLANA_DEX_PROGRAM_OWNERS["meteora-dbc"],
                "data": [base64.b64encode(invalid_config).decode(), "base64"],
            },
        )
    )
    invalidated = monitor.markets[f"solana:meteora-dbc:{pool_address}"]
    assert invalidated.pool_fee_bps is None
    assert invalidated.pool_fee_source is None


def test_meteora_dbc_quote_walks_curve_in_both_directions() -> None:
    pool = PoolMetadata(
        "dbc-pool", DexProtocol.METEORA, PoolKind.DYNAMIC_BONDING_CURVE,
        SolanaToken("base", 6), SolanaToken("quote", 6), 25,
    )
    state = PoolStateSnapshot(
        10, pd.Timestamp("2026-11-24T00:00:00Z"),
        DynamicBondingCurveState(
            3 * (2**63),
            ((2**64, 1_000_000), (2 * (2**64), 1_000_000)),
            2_500_000, 10,
        ),
    )
    adapter = DynamicBondingCurveQuoteAdapter()
    base_to_quote = adapter.quote_exact_in(pool, state, "base", 10_000)
    quote_to_base = adapter.quote_exact_in(pool, state, "quote", 10_000)
    assert base_to_quote.amount_out > 0
    assert quote_to_base.amount_out > 0
    assert base_to_quote.pool_fee_mint == "quote"
    assert quote_to_base.pool_fee_mint == "quote"
    assert dict(quote_to_base.pool_fee_components_bps) == {"protocol": 5, "partner_and_lp": 20}

    scheduled = DynamicBondingCurveState(
        3 * (2**63),
        ((2**64, 1_000_000_000), (2 * (2**64), 1_000_000_000)),
        2_500_000,
        1_000,
        fee_mode=0,
        fee_period_frequency=10,
        fee_number_of_periods=3,
        fee_reduction_factor=100_000,
    )
    scheduled_snapshot = PoolStateSnapshot(state.slot, state.observed_at, scheduled)
    early = adapter.quote_exact_in(
        pool, scheduled_snapshot, "quote", 1_000_000,
        now=pd.Timestamp(1_020, unit="s", tz="UTC"),
    )
    later = adapter.quote_exact_in(
        pool, scheduled_snapshot, "quote", 1_000_000,
        now=pd.Timestamp(1_030, unit="s", tz="UTC"),
    )
    assert early.pool_fee_amount == 2_300
    assert later.pool_fee_amount == 2_200
    dynamic_state = DynamicBondingCurveState(
        3 * (2**63),
        ((2**64, 1_000_000_000), (2 * (2**64), 1_000_000_000)),
        2_500_000,
        1_000,
        volatility_accumulator=100_000,
        variable_fee_control=1_000,
        bin_step=10,
    )
    dynamic_quote = adapter.quote_exact_in(
        pool,
        PoolStateSnapshot(state.slot, state.observed_at, dynamic_state),
        "quote",
        1_000_000,
    )
    assert dynamic_quote.pool_fee_amount == 2_510
    with pytest.raises(ValueError, match="insufficient quote depth"):
        adapter.quote_exact_in(pool, state, "base", 1_000_000_000)



def test_meteora_dlmm_fee_uses_live_volatility_state_and_time_decay() -> None:
    data = bytearray(216)
    data[:8] = _anchor_discriminator("LbPair")
    data[8:10] = (100).to_bytes(2, "little")  # base factor
    data[10:12] = (10).to_bytes(2, "little")  # filter period
    data[12:14] = (100).to_bytes(2, "little")  # decay period
    data[14:16] = (5_000).to_bytes(2, "little")  # 50% reduction
    data[16:20] = (1_000_000).to_bytes(4, "little")  # variable fee control
    data[20:24] = (100_000).to_bytes(4, "little")  # volatility cap
    data[40:44] = (1_000).to_bytes(4, "little")  # volatility accumulator
    data[44:48] = (1_000).to_bytes(4, "little")  # volatility reference
    data[48:52] = (77).to_bytes(4, "little", signed=True)  # index reference
    data[56:64] = (1_000).to_bytes(8, "little", signed=True)  # last update
    data[76:80] = (77).to_bytes(4, "little", signed=True)  # active bin
    data[80:82] = (10).to_bytes(2, "little")  # bin step

    assert ONCHAIN_DISCOVERY_SLICES["meteora-dlmm"] == (8, 208, 216)
    fresh = _decode_onchain_pool(
        "meteora-dlmm", bytes(data), pd.Timestamp(1_005, unit="s", tz="UTC")
    )
    decayed = _decode_onchain_pool(
        "meteora-dlmm", bytes(data), pd.Timestamp(1_015, unit="s", tz="UTC")
    )
    expired = _decode_onchain_pool(
        "meteora-dlmm", bytes(data), pd.Timestamp(1_100, unit="s", tz="UTC")
    )

    assert fresh is not None and decayed is not None and expired is not None
    assert fresh.pool_fee_bps == 0.11
    assert decayed.pool_fee_bps == 0.1025
    assert expired.pool_fee_bps == 0.1


def test_meteora_dlmm_fee_rejects_future_or_malformed_pool_state() -> None:
    data = bytearray(216)
    data[:8] = _anchor_discriminator("LbPair")
    data[80:82] = (10).to_bytes(2, "little")
    data[56:64] = (2_000).to_bytes(8, "little", signed=True)

    future_state = _decode_onchain_pool(
        "meteora-dlmm", bytes(data), pd.Timestamp(1_000, unit="s", tz="UTC")
    )
    assert future_state is not None
    assert future_state.pool_fee_bps is None
    assert _decode_onchain_pool("meteora-dlmm", bytes(data[:215])) is None


def test_meteora_bin_array_decoder_checks_owner_pair_and_decodes_inventory() -> None:
    pool = _base58_encode(bytes(range(32)))
    data = bytearray(METEORA_BIN_ARRAY_SIZE)
    data[:8] = _anchor_discriminator("BinArray")
    data[8:16] = (2).to_bytes(8, "little", signed=True)
    data[24:56] = bytes(range(32))
    first_bin = METEORA_BIN_ARRAY_HEADER_SIZE
    data[first_bin : first_bin + 8] = (123).to_bytes(8, "little")
    data[first_bin + 8 : first_bin + 16] = (456).to_bytes(8, "little")
    data[first_bin + 16 : first_bin + 32] = (1 << 64).to_bytes(16, "little")

    decoded = _decode_meteora_bin_array(
        bytes(data),
        owner=SOLANA_DEX_PROGRAM_OWNERS["meteora-dlmm"],
        expected_pool=pool,
        slot=50,
    )

    assert decoded is not None
    assert decoded.index == 2
    assert decoded.slot == 50
    assert decoded.bins == ((140, 123, 456, 1 << 64),)
    assert (
        _decode_meteora_bin_array(bytes(data), owner="wrong-owner", expected_pool=pool, slot=50)
        is None
    )


def test_native_spot_price_converts_raw_units_using_mint_decimals() -> None:
    monitor = SolanaDexMarketMonitor()
    market = DexMarketSnapshot(
        "solana:raydium:pool",
        "solana",
        "raydium",
        "pool",
        "mint-a",
        "mint-b",
        "BASE",
        "QUOTE",
        1.0,
        1.0,
        1.0,
        1000.0,
        100.0,
        1,
        1,
        None,
        None,
        pd.Timestamp.now(tz="UTC"),
        "geckoterminal",
    )
    state = OnchainPoolState(
        "raydium-cpmm",
        "mint-a",
        "mint-b",
        "vault-a",
        "vault-b",
        decimals_a=6,
        decimals_b=9,
    )
    monitor._vault_amounts = {"vault-a": 1_000_000, "vault-b": 2_000_000_000}

    assert monitor._spot_price(market, state) == 2.0


def _seed_executable_route_monitor(*, stale: bool = False, missing_fee: bool = False):
    monitor = SolanaDexMarketMonitor()
    now = pd.Timestamp.now(tz="UTC")
    monitor._network_fee_estimator = lambda compute_units: NetworkFeeEstimate(
        5_000, 1_000, compute_units, 1, 100.0, now, "fixture"
    )
    sol_mint = "So11111111111111111111111111111111111111112"
    token_mints = (USDC_MINT, "token-mint", sol_mint)
    decimals = {USDC_MINT: 6, "token-mint": 6, sol_mint: 9}
    monitor._mint_decimals.update(decimals)
    monitor._mint_programs.update({mint: SPL_TOKEN_PROGRAM_ID for mint in token_mints})
    pool_rows = (
        (
            "pool-usdc-token",
            "raydium-cpmm",
            USDC_MINT,
            "token-mint",
            200_000_000_000,
            200_000_000_000,
        ),
        (
            "pool-token-sol",
            "pumpswap",
            "token-mint",
            sol_mint,
            200_000_000_000,
            300_000_000_000_000,
        ),
        (
            "pool-sol-usdc",
            "raydium-cpmm",
            sol_mint,
            USDC_MINT,
            300_000_000_000_000,
            210_000_000_000,
        ),
    )
    for index, (address, dex_id, mint_a, mint_b, reserve_a, reserve_b) in enumerate(pool_rows):
        vault_a, vault_b = f"{address}-a", f"{address}-b"
        monitor._account_roles[vault_a] = ("vault", address)
        monitor._account_roles[vault_b] = ("vault", address)
        monitor._pool_states[address] = OnchainPoolState(
            dex_id,
            mint_a,
            mint_b,
            vault_a,
            vault_b,
            decimals[mint_a],
            decimals[mint_b],
        )
        monitor._vault_raw_amounts[vault_a] = reserve_a
        monitor._vault_raw_amounts[vault_b] = reserve_b
        monitor._vault_slots[vault_a] = 100 + index
        monitor._vault_slots[vault_b] = 100 + index
        vault_time = now - pd.Timedelta(seconds=10) if stale else now
        monitor._vault_updated_at[vault_a] = vault_time
        monitor._vault_updated_at[vault_b] = vault_time
        monitor.markets[f"solana:{dex_id}:{address}"] = DexMarketSnapshot(
            f"solana:{dex_id}:{address}",
            "solana",
            dex_id,
            address,
            mint_a,
            mint_b,
            mint_a[:8],
            mint_b[:8],
            1.0,
            1.0,
            1.0,
            100_000.0,
            1_000.0,
            1,
            1,
            None if missing_fee else 30.0,
            None,
            now,
            "solana-account-notification",
        )
        if dex_id == "pumpswap" and not missing_fee:
            monitor._pumpswap_fee_components_by_pool[address] = {
                "lp": 20,
                "protocol": 5,
                "creator": 0,
            }
    monitor._listener_selected_pool_addresses = set(monitor._pool_states)
    monitor._pool_account_data_blocker = (
        lambda pool_address, state: "fixture pool state is stale" if stale else None
    )
    return monitor


def _wait_for_route_refresh(monitor: SolanaDexMarketMonitor) -> None:
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        with monitor._route_schedule_lock:
            running = monitor._route_calculating or monitor._route_pending
        if monitor.stats.route_recompute_count and not running:
            return
        time.sleep(0.01)
    raise AssertionError("debounced route refresh did not finish")


def test_exact_input_cycle_quotes_rank_three_hops_at_all_sample_sizes() -> None:
    monitor = _seed_executable_route_monitor()

    monitor._refresh_route_opportunities()
    _wait_for_route_refresh(monitor)
    opportunities = monitor.route_opportunities_snapshot()

    assert opportunities
    fee_available = [row for row in opportunities if row["all_in_available"]]
    assert fee_available
    assert all(row["best_size_raw"] is not None for row in fee_available)
    assert all(row["network_fee_usd"] > 0 for row in fee_available)
    assert all(
        {sample["amount_in"] for sample in row["sample_quotes"]}
        == {0.1, 0.5, 1.0}
        for row in fee_available
    )
    assert all(
        len(sample["legs"]) == 3
        for row in opportunities
        for sample in row["sample_quotes"]
        if sample["available"]
    )
    assert all(
        leg["pool_fee_raw"] > 0
        for row in opportunities
        for sample in row["sample_quotes"]
        for leg in sample.get("legs", [])
    )
    assert all(row["network_costs_excluded"] is False for row in fee_available)


def test_exact_route_quotes_skip_stale_or_fee_unknown_pool_state() -> None:
    stale_monitor = _seed_executable_route_monitor(stale=True)
    stale_monitor._refresh_route_opportunities()
    _wait_for_route_refresh(stale_monitor)
    assert stale_monitor.route_opportunities_snapshot() == []

    unknown_fee_monitor = _seed_executable_route_monitor(missing_fee=True)
    unknown_fee_monitor._refresh_route_opportunities()
    _wait_for_route_refresh(unknown_fee_monitor)
    unknown_fee_routes = unknown_fee_monitor.route_opportunities_snapshot()
    assert unknown_fee_routes
    assert all(not row["all_in_available"] for row in unknown_fee_routes)
    assert any("fee is unknown" in row["all_in_unavailable_reason"] for row in unknown_fee_routes)


def test_account_reserve_updates_recompute_route_opportunity() -> None:
    monitor = _seed_executable_route_monitor()
    monitor._refresh_route_opportunities()
    _wait_for_route_refresh(monitor)
    before = next(row for row in monitor.route_opportunities_snapshot() if row["all_in_available"])
    before_sample = next(
        sample for sample in before["sample_quotes"] if sample["amount_in"] == 0.1
    )

    asyncio.run(
        monitor._account_update(
            "pool-usdc-token-a",
            100,
            {"parsed": {"info": {"tokenAmount": {"amount": "150000000000"}}}},
        )
    )
    _wait_for_route_refresh(monitor)

    after = next(
        row
        for row in monitor.route_opportunities_snapshot()
        if row["route_id"] == before["route_id"]
    )
    after_sample = next(sample for sample in after["sample_quotes"] if sample["amount_in"] == 0.1)
    assert after_sample["amount_out_before_network"] != before_sample["amount_out_before_network"]


def test_route_matrix_is_cached_and_pool_updates_only_evaluate_dependent_routes() -> None:
    monitor = _seed_executable_route_monitor()
    monitor._refresh_route_opportunities()
    _wait_for_route_refresh(monitor)

    matrix_rebuilds = monitor.stats.route_matrix_rebuild_count
    old_rows = dict(monitor._route_result_cache)
    affected_ids = set(monitor._route_pool_to_ids["pool-usdc-token"])
    assert affected_ids

    asyncio.run(
        monitor._account_update(
            "pool-usdc-token-a",
            200,
            {"parsed": {"info": {"tokenAmount": {"amount": "125000000000"}}}},
        )
    )
    _wait_for_route_refresh(monitor)

    assert monitor.stats.route_matrix_rebuild_count == matrix_rebuilds
    assert monitor.stats.route_evaluated_count_last == len(affected_ids)
    assert all(
        monitor._route_result_cache[route_id] is old_rows[route_id]
        for route_id in old_rows.keys() - affected_ids
    )
    assert monitor.stats.route_stale_count == 0

    incremental_results = {
        route_id: (
            row["best_size_raw"],
            row["amount_out_raw"],
            row["profit_raw"],
            tuple(
                (sample["amount_in_raw"], sample.get("amount_out_before_network_raw"))
                for sample in row["sample_quotes"]
            ),
        )
        for route_id, row in monitor._route_result_cache.items()
    }
    monitor._refresh_route_opportunities(force_all=True)
    _wait_for_route_refresh(monitor)
    assert {
        route_id: (
            row["best_size_raw"],
            row["amount_out_raw"],
            row["profit_raw"],
            tuple(
                (sample["amount_in_raw"], sample.get("amount_out_before_network_raw"))
                for sample in row["sample_quotes"]
            ),
        )
        for route_id, row in monitor._route_result_cache.items()
    } == incremental_results

    monitor._listener_selected_pool_addresses.remove("pool-usdc-token")
    monitor._refresh_route_opportunities(pool_addresses=())
    _wait_for_route_refresh(monitor)
    assert monitor.stats.route_matrix_rebuild_count == matrix_rebuilds + 1
    assert all(
        "pool-usdc-token" not in route.pool_addresses
        for route in monitor._route_matrix.values()
    )


def test_route_fee_refresh_rescores_cached_quotes_without_pool_quote_work() -> None:
    monitor = _seed_executable_route_monitor()
    monitor._refresh_route_opportunities()
    _wait_for_route_refresh(monitor)
    evaluated_before = monitor.stats.route_evaluated_count_total
    cached_quotes = {
        route_id: row["_gross_candidate_quotes"]
        for route_id, row in monitor._route_result_cache.items()
    }
    prior_profit = next(
        row["profit_raw"]
        for row in monitor._route_result_cache.values()
        if row["all_in_available"]
    )

    now = pd.Timestamp.now(tz="UTC")
    for route in monitor._route_matrix.values():
        compute_units = 50_000 + 120_000 * len(route.pool_addresses)
        monitor._network_fee_cache[compute_units] = (
            time.monotonic(),
            NetworkFeeEstimate(5_000_000_000, 0, compute_units, 0, 100.0, now, "fixture fee update"),
            None,
        )
    monitor._refresh_route_opportunities(fee_rescore=True)
    _wait_for_route_refresh(monitor)

    assert monitor.stats.route_evaluated_count_total == evaluated_before
    assert all(
        row["_gross_candidate_quotes"] is cached_quotes[route_id]
        for route_id, row in monitor._route_result_cache.items()
    )
    assert any(row["profit_raw"] != prior_profit for row in monitor._route_result_cache.values())
    assert monitor.stats.route_stale_count == 0


def test_route_matrix_rebuild_preserves_results_for_unchanged_paths() -> None:
    monitor = _seed_executable_route_monitor()
    monitor._refresh_route_opportunities()
    _wait_for_route_refresh(monitor)
    cached_rows = dict(monitor._route_result_cache)
    original_routes = set(monitor._route_matrix)
    rebuilds = monitor.stats.route_matrix_rebuild_count

    address = "disconnected-pool"
    vault_a, vault_b = f"{address}-a", f"{address}-b"
    state = OnchainPoolState(
        "raydium-cpmm", "unconnected-a", "unconnected-b", vault_a, vault_b,
        decimals_a=6, decimals_b=6,
    )
    monitor._pool_states[address] = state
    monitor._listener_selected_pool_addresses.add(address)
    monitor._mint_decimals.update({"unconnected-a": 6, "unconnected-b": 6})
    monitor._vault_raw_amounts.update({vault_a: 1_000_000, vault_b: 1_000_000})
    monitor._vault_updated_at.update({vault_a: pd.Timestamp.now(tz="UTC"), vault_b: pd.Timestamp.now(tz="UTC")})
    monitor._vault_slots.update({vault_a: 200, vault_b: 200})
    now = pd.Timestamp.now(tz="UTC")
    monitor.markets[f"solana:raydium-cpmm:{address}"] = DexMarketSnapshot(
        f"solana:raydium-cpmm:{address}", "solana", "raydium-cpmm", address,
        "unconnected-a", "unconnected-b", "A", "B", 1.0, 1.0, 1.0,
        1_000.0, 1_000.0, 1, 1, 30.0, None, now, "fixture",
    )
    monitor._refresh_route_opportunities(pool_addresses=(), topology_changed=True)
    _wait_for_route_refresh(monitor)

    assert monitor.stats.route_matrix_rebuild_count == rebuilds + 1
    assert set(monitor._route_matrix) == original_routes
    assert all(monitor._route_result_cache[route_id] is row for route_id, row in cached_rows.items())
    assert monitor.stats.route_evaluated_count_last == 0


def test_mint_account_update_dirties_routes_through_all_matching_pools() -> None:
    monitor = _seed_executable_route_monitor()
    monitor._refresh_route_opportunities()
    _wait_for_route_refresh(monitor)
    usdc_pools = {
        address
        for address, state in monitor._pool_states.items()
        if USDC_MINT in {state.mint_a, state.mint_b}
    }
    affected_routes = set().union(
        *(monitor._route_pool_to_ids[address] for address in usdc_pools)
    )
    monitor._account_roles[USDC_MINT] = ("mint", USDC_MINT)
    mint_data = bytearray(82)
    mint_data[36:44] = (1_000_000).to_bytes(8, "little")
    mint_data[44] = 6

    asyncio.run(
        monitor._account_update(
            USDC_MINT,
            300,
            {"owner": SPL_TOKEN_PROGRAM_ID, "data": [base64.b64encode(mint_data).decode(), "base64"]},
        )
    )
    _wait_for_route_refresh(monitor)

    assert monitor.stats.route_evaluated_count_last == len(affected_routes)


def test_pool_change_during_route_evaluation_discards_and_retries_stale_result() -> None:
    monitor = _seed_executable_route_monitor()
    monitor._refresh_route_opportunities()
    _wait_for_route_refresh(monitor)

    entered = threading.Event()
    release = threading.Event()
    evaluate = monitor._evaluate_route_opportunities
    first = True

    def block_first_evaluation(snapshot):
        nonlocal first
        if first:
            first = False
            entered.set()
            assert release.wait(5.0)
        return evaluate(snapshot)

    monitor._evaluate_route_opportunities = block_first_evaluation
    pool_address = "pool-usdc-token"
    monitor._refresh_route_opportunities({pool_address})
    assert entered.wait(5.0)
    monitor._refresh_route_opportunities({pool_address})
    assert all(
        row["stale"]
        for row in monitor.route_opportunities_snapshot()
        if row["route_id"] in monitor._route_pool_to_ids[pool_address]
    )
    release.set()
    _wait_for_route_refresh(monitor)

    assert monitor.stats.route_evaluated_count_last == len(
        monitor._route_pool_to_ids[pool_address]
    )
    assert monitor.stats.route_stale_count == 0
    assert not any(row["stale"] for row in monitor.route_opportunities_snapshot())


def test_token_account_raw_amount_parser_preserves_integer_precision() -> None:
    amount = 9_007_199_254_740_993

    parsed = SolanaDexMarketMonitor._parsed_token_raw_amount(
        {"data": {"parsed": {"info": {"tokenAmount": {"amount": str(amount)}}}}}
    )

    assert parsed == amount


def test_raydium_cpmm_and_clmm_config_fixtures_provide_live_fee_fallbacks() -> None:
    pool_address = "raydium-cpmm-pool"
    config_address = _base58_encode(bytes([5]) * 32)
    pool_data = bytearray(333)
    pool_data[:8] = _anchor_discriminator("PoolState")
    pool_data[8:40] = _base58_decode(config_address)
    pool_data[72:104] = bytes([1]) * 32
    pool_data[104:136] = bytes([2]) * 32
    pool_data[168:200] = bytes([3]) * 32
    pool_data[200:232] = bytes([4]) * 32
    pool_data[331:333] = bytes((6, 9))
    state = _decode_onchain_pool("raydium-cpmm", bytes(pool_data))

    assert state is not None
    assert state.fee_config_address == config_address
    assert ONCHAIN_DISCOVERY_SLICES["raydium-cpmm"] == (8, 325, 333)

    cpmm_config = bytearray(236)
    cpmm_config[:8] = _anchor_discriminator("AmmConfig")
    cpmm_config[12:20] = (2_500).to_bytes(8, "little")
    assert _decode_raydium_cpmm_fee_rate(bytes(cpmm_config)) == 2_500
    assert _decode_raydium_cpmm_fee_rate(bytes(cpmm_config[:235])) is None

    clmm_config = bytearray(117)
    clmm_config[:8] = _anchor_discriminator("AmmConfig")
    clmm_config[47:51] = (1_250).to_bytes(4, "little")
    assert _decode_raydium_clmm_fee_rate(bytes(clmm_config)) == 1_250
    assert _decode_raydium_clmm_fee_rate(bytes(clmm_config[:116])) is None

    market = DexMarketSnapshot(
        f"solana:raydium-cpmm:{pool_address}",
        "solana",
        "raydium-cpmm",
        pool_address,
        state.mint_a,
        state.mint_b,
        "BASE",
        "QUOTE",
        1.0,
        1.0,
        1.0,
        1000.0,
        100.0,
        1,
        1,
        None,
        None,
        pd.Timestamp.now(tz="UTC"),
        "geckoterminal",
    )
    monitor = SolanaDexMarketMonitor()
    monitor.markets[market.market_id] = market
    monitor._pool_states[pool_address] = state
    monitor._onchain_candidates[pool_address] = state
    monitor._refresh_account_descriptors()
    assert monitor._account_roles[pool_address] == ("pool_state", pool_address)
    assert monitor._account_roles[config_address] == ("clmm_fee_config", config_address)

    notification = {
        "owner": SOLANA_DEX_PROGRAM_OWNERS["raydium-cpmm"],
        "data": [base64.b64encode(cpmm_config).decode(), "base64"],
    }
    asyncio.run(monitor._account_update(config_address, 100, notification))
    assert monitor.markets[market.market_id].pool_fee_bps == 25.0
    assert monitor.markets[market.market_id].pool_fee_source == "raydium-cpmm-amm-config"

    wrong_owner = dict(notification, owner=SOLANA_DEX_PROGRAM_OWNERS["raydium-clmm"])
    asyncio.run(monitor._account_update(config_address, 101, wrong_owner))
    assert monitor.markets[market.market_id].pool_fee_bps == 25.0

    clmm_pool = "raydium-clmm-pool"
    clmm_market = DexMarketSnapshot(
        f"solana:raydium-clmm:{clmm_pool}",
        "solana",
        "raydium-clmm",
        clmm_pool,
        "clmm-base",
        "clmm-quote",
        "BASE",
        "QUOTE",
        1.0,
        1.0,
        1.0,
        1000.0,
        100.0,
        1,
        1,
        None,
        None,
        pd.Timestamp.now(tz="UTC"),
        "geckoterminal",
    )
    clmm_config_address = "raydium-clmm-config"
    monitor.markets[clmm_market.market_id] = clmm_market
    monitor._pool_states[clmm_pool] = OnchainPoolState(
        "raydium-clmm",
        "clmm-base",
        "clmm-quote",
        fee_config_address=clmm_config_address,
        dynamic_fee_active=False,
    )
    monitor._account_roles[clmm_config_address] = (
        "clmm_fee_config",
        clmm_config_address,
    )
    asyncio.run(
        monitor._account_update(
            clmm_config_address,
            102,
            {
                "owner": SOLANA_DEX_PROGRAM_OWNERS["raydium-clmm"],
                "data": [base64.b64encode(clmm_config).decode(), "base64"],
            },
        )
    )
    assert monitor.markets[clmm_market.market_id].pool_fee_bps == 12.5


def test_raydium_cpmm_discovery_resolves_fee_from_owned_config_account() -> None:
    pool_address = "raydium-cpmm-discovery-pool"
    config_address = _base58_encode(bytes([8]) * 32)
    pool_data = bytearray(333)
    pool_data[:8] = _anchor_discriminator("PoolState")
    pool_data[8:40] = _base58_decode(config_address)
    pool_data[72:104] = bytes([1]) * 32
    pool_data[104:136] = bytes([2]) * 32
    pool_data[168:200] = bytes([3]) * 32
    pool_data[200:232] = bytes([4]) * 32
    state = _decode_onchain_pool("raydium-cpmm", bytes(pool_data))
    assert state is not None
    config_data = bytearray(236)
    config_data[:8] = _anchor_discriminator("AmmConfig")
    config_data[12:20] = (3_500).to_bytes(8, "little")

    class FakeDiscovery:
        rpc_url = "https://example.invalid"
        rpc_requests = 0
        rpc_failures = 0
        last_multiple_accounts_slot = 100
        last_account_slots = {config_address: 100}

        def discover(self):
            return (OnchainPoolDiscovery("raydium-cpmm", pool_address, state),)

        def get_multiple_accounts(self, addresses):
            result = {}
            if pool_address in addresses:
                result[pool_address] = SolanaAccount(
                    pool_address,
                    SOLANA_DEX_PROGRAM_OWNERS["raydium-cpmm"],
                    bytes(pool_data),
                    1,
                )
            if config_address in addresses:
                result[config_address] = SolanaAccount(
                    config_address,
                    SOLANA_DEX_PROGRAM_OWNERS["raydium-cpmm"],
                    bytes(config_data),
                    1,
                )
            return result

    market = DexMarketSnapshot(
        f"solana:raydium-cpmm:{pool_address}",
        "solana",
        "raydium-cpmm",
        pool_address,
        state.mint_a,
        state.mint_b,
        "BASE",
        "QUOTE",
        1.0,
        1.0,
        1.0,
        1000.0,
        100.0,
        1,
        1,
        None,
        None,
        pd.Timestamp.now(tz="UTC"),
        "geckoterminal",
    )
    monitor = SolanaDexMarketMonitor(onchain_discovery=FakeDiscovery())
    monitor._protocol_fee_rpc.current_epoch = lambda: 1
    monitor.markets[market.market_id] = market

    monitor._discover_onchain()

    assert monitor._pool_states[pool_address].fee_rate_numerator == 3_500
    assert monitor._pool_states[pool_address].pool_fee_bps == 35.0
    assert monitor.markets[market.market_id].pool_fee_bps == 35.0
