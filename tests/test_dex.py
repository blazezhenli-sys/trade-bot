import pandas as pd
import pytest

from quant_research.dex import (
    BinLiquidityQuoteAdapter,
    BinLiquidityState,
    BondingCurveQuoteAdapter,
    BondingCurveState,
    ConcentratedLiquidityQuoteAdapter,
    ConcentratedLiquiditySegment,
    ConcentratedLiquidityState,
    ConstantProductQuoteAdapter,
    ConstantProductState,
    DexPoolRegistry,
    DexProtocol,
    LiquidityBin,
    MeteoraRustQuoteAdapter,
    MeteoraSdkQuoteState,
    PoolFeeTier,
    PoolKind,
    PoolMarket,
    PoolMetadata,
    PoolStateSnapshot,
    PumpSwapQuoteAdapter,
    RouteCostModel,
    RouteEvaluator,
    SolanaToken,
    StalePoolState,
    SwapRoute,
    TokenTransferFeeConfig,
    TransferFeeSchedule,
    UnsupportedPoolState,
    find_cycles,
    route_templates,
    optimize_route_template,
    RouteTemplate,
    template_pool_index,
    maximum_quoteable_input,
    optimize_route,
)

NOW = pd.Timestamp("2026-11-24 00:00:00Z")
USDC = SolanaToken("usdc-mint", 6)
SOL = SolanaToken("sol-mint", 9)
TOKEN = SolanaToken("token-mint", 6, transfer_fee_bps=25)


def market(address, token_a, token_b, reserve_a, reserve_b):
    metadata = PoolMetadata(
        address,
        DexProtocol.RAYDIUM,
        PoolKind.CPMM,
        token_a,
        token_b,
        fee_bps=30,
    )
    state = PoolStateSnapshot(100, NOW, ConstantProductState(reserve_a, reserve_b))
    return PoolMarket(metadata, state, ConstantProductQuoteAdapter())


def test_constant_product_quote_accounts_for_fees_and_price_impact() -> None:
    pool = market("pool-a", USDC, TOKEN, 1_000_000, 1_000_000)
    quote = pool.adapter.quote_exact_in(pool.metadata, pool.state, USDC.mint, 100_000)

    assert quote.amount_out < 100_000
    assert quote.pool_fee_amount == 300
    assert quote.input_transfer_fee == 0
    assert quote.output_transfer_fee > 0
    assert quote.price_impact_bps > 0


def test_route_evaluation_composes_complete_multi_hop_output() -> None:
    registry = DexPoolRegistry()
    registry.upsert(market("pool-usdc-token", USDC, TOKEN, 2_000_000, 2_000_000))
    registry.upsert(market("pool-token-sol", TOKEN, SOL, 2_000_000, 3_000_000_000))
    registry.upsert(market("pool-sol-usdc", SOL, USDC, 3_000_000_000, 2_100_000))
    route = SwapRoute(USDC.mint, USDC.mint, ("pool-usdc-token", "pool-token-sol", "pool-sol-usdc"))

    quote = RouteEvaluator(registry).quote(
        route, 100_000, now=NOW, costs=RouteCostModel(network_fee=10, priority_fee=20)
    )

    assert len(quote.legs) == 3
    assert quote.legs[0].token_out == TOKEN.mint
    assert quote.legs[1].token_out == SOL.mint
    assert quote.legs[2].token_out == USDC.mint
    assert quote.net_amount_out == quote.amount_out - 30


def test_route_evaluator_reuses_identical_legs_across_routes() -> None:
    other = SolanaToken("other-mint", 6)
    registry = DexPoolRegistry()
    shared = market("shared-usdc-token", USDC, TOKEN, 2_000_000, 2_000_000)
    registry.upsert(shared)
    registry.upsert(market("token-sol", TOKEN, SOL, 2_000_000, 3_000_000_000))
    registry.upsert(market("sol-usdc", SOL, USDC, 3_000_000_000, 2_100_000))
    registry.upsert(market("token-other", TOKEN, other, 2_000_000, 2_000_000))
    registry.upsert(market("other-usdc", other, USDC, 2_000_000, 2_100_000))
    evaluator = RouteEvaluator(registry)

    evaluator.quote(
        SwapRoute(
            USDC.mint,
            USDC.mint,
            ("shared-usdc-token", "token-sol", "sol-usdc"),
        ),
        100_000,
        now=NOW,
    )
    evaluator.quote(
        SwapRoute(
            USDC.mint,
            USDC.mint,
            ("shared-usdc-token", "token-other", "other-usdc"),
        ),
        100_000,
        now=NOW,
    )

    assert evaluator.quote_leg_cache_hits == 1
    assert evaluator.quote_leg_cache_misses == 5


def test_route_evaluator_leg_cache_invalidates_when_pool_snapshot_changes() -> None:
    registry = DexPoolRegistry()
    original = market("pool-usdc-token", USDC, TOKEN, 2_000_000, 2_000_000)
    registry.upsert(original)
    evaluator = RouteEvaluator(registry)
    route = SwapRoute(USDC.mint, TOKEN.mint, ("pool-usdc-token",))

    evaluator.quote(route, 100_000, now=NOW)
    updated = market("pool-usdc-token", USDC, TOKEN, 3_000_000, 2_000_000)
    registry.upsert(updated)
    evaluator.quote(route, 100_000, now=NOW)

    assert evaluator.quote_leg_cache_hits == 0
    assert evaluator.quote_leg_cache_misses == 2


def test_route_evaluator_rejects_pool_states_with_excess_slot_skew() -> None:
    registry = DexPoolRegistry()
    first = market("pool-usdc-token", USDC, TOKEN, 2_000_000, 2_000_000)
    second = market("pool-token-sol", TOKEN, SOL, 2_000_000, 3_000_000_000)
    second = PoolMarket(
        second.metadata,
        PoolStateSnapshot(133, NOW, second.state.state),
        second.adapter,
    )
    registry.upsert(first)
    registry.upsert(second)
    route = SwapRoute(
        USDC.mint,
        SOL.mint,
        ("pool-usdc-token", "pool-token-sol"),
    )

    with pytest.raises(StalePoolState, match="too far apart in slot height"):
        RouteEvaluator(registry, max_slot_skew=32).quote(route, 100_000, now=NOW)


def test_token_2022_fee_selects_epoch_schedule_and_applies_cap() -> None:
    config = TokenTransferFeeConfig(
        TransferFeeSchedule(epoch=1, maximum_fee=7, basis_points=100),
        TransferFeeSchedule(epoch=5, maximum_fee=2, basis_points=1_000),
    )
    older = SolanaToken("fee-token-old", 6, transfer_fee_config=config, transfer_fee_epoch=4)
    newer = SolanaToken("fee-token-new", 6, transfer_fee_config=config, transfer_fee_epoch=5)

    assert older.transfer_fee_for(1_001) == (7, 100, "token-2022-mint")
    assert newer.transfer_fee_for(1_001) == (2, 1_000, "token-2022-mint")


def test_unknown_transfer_fee_is_not_assumed_zero() -> None:
    token = SolanaToken("unknown-token", 6, transfer_fee_known=False)

    with pytest.raises(ValueError, match="transfer fee is unknown"):
        token.transfer_fee_for(100_000)


def test_pool_fee_tiers_change_exact_quote_by_trade_size() -> None:
    metadata = PoolMetadata(
        "tiered-pool",
        DexProtocol.RAYDIUM,
        PoolKind.CPMM,
        USDC,
        SolanaToken("plain-token", 6),
        30,
        fee_tiers=(PoolFeeTier(0, 30), PoolFeeTier(100_000, 100)),
        metadata={"fee_source": "fixture-config"},
    )
    state = PoolStateSnapshot(100, NOW, ConstantProductState(1_000_000, 1_000_000))
    adapter = ConstantProductQuoteAdapter()

    small = adapter.quote_exact_in(metadata, state, USDC.mint, 10_000)
    large = adapter.quote_exact_in(metadata, state, USDC.mint, 100_000)

    assert small.pool_fee_bps == 30
    assert large.pool_fee_bps == 100
    assert large.pool_fee_source == "fixture-config"


def test_pumpswap_quote_uses_effective_reserve_and_component_rounding() -> None:
    quote_token = SolanaToken("wsol", 9)
    base_token = SolanaToken("pump-coin", 6)
    metadata = PoolMetadata(
        "pump-pool",
        DexProtocol.PUMPSWAP,
        PoolKind.CPMM,
        base_token,
        quote_token,
        25,
        metadata={
            "fee_source": "pumpswap-fee-config",
            "fee_components_bps": {"lp": 20, "protocol": 5, "creator": 0},
        },
    )
    state = PoolStateSnapshot(
        100,
        NOW,
        ConstantProductState(1_000_000, 100_000_000, -1_000),
    )
    adapter = PumpSwapQuoteAdapter()

    buy = adapter.quote_exact_in(metadata, state, quote_token.mint, 1_000_000)
    sell = adapter.quote_exact_in(metadata, state, base_token.mint, 10_000)
    effective_quote = 99_999_000
    charged = 1_000_000 * 10_000 // 10_025
    buy_fee = (charged * 20 + 9_999) // 10_000 + (charged * 5 + 9_999) // 10_000
    curve_input = 1_000_000 - buy_fee - 1
    assert buy.amount_out == 1_000_000 * curve_input // (effective_quote + curve_input)
    assert buy.pool_fee_amount == buy_fee
    assert buy.pool_fee_mint == quote_token.mint
    assert buy.pool_fee_components_bps == (("lp", 20), ("protocol", 5), ("creator", 0))

    gross_sell = effective_quote * 10_000 // (1_000_000 + 10_000)
    sell_fee = (gross_sell * 20 + 9_999) // 10_000 + (gross_sell * 5 + 9_999) // 10_000
    assert sell.amount_out == gross_sell - sell_fee
    assert sell.pool_fee_mint == quote_token.mint


def test_optimizer_uses_net_dollar_profit_and_checks_sample_sizes() -> None:
    registry = DexPoolRegistry()
    registry.upsert(market("buy", USDC, TOKEN, 1_000_000_000, 20_000_000_000))
    registry.upsert(market("sell", TOKEN, USDC, 20_000_000_000, 1_200_000_000))
    route = SwapRoute(USDC.mint, USDC.mint, ("buy", "sell"))
    evaluator = RouteEvaluator(registry)
    costs = RouteCostModel(network_fee=10_000)

    result = optimize_route(
        evaluator,
        route,
        minimum_input=1_000_000,
        maximum_input=500_000_000,
        sample_inputs=(10_000_000, 100_000_000, 1_000_000_000),
        costs=costs,
        now=NOW,
    )

    assert result.best_quote is not None
    assert result.best_quote.costs.total == 10_000
    assert {quote.amount_in for quote in result.sample_quotes} == {
        10_000_000,
        100_000_000,
    }
    assert result.best_quote.net_profit == max(
        evaluator.quote(route, amount, now=NOW, costs=costs).net_profit
        for amount in result.evaluated_inputs
    )


def test_cycle_discovery_keeps_parallel_pools_distinct() -> None:
    registry = DexPoolRegistry()
    registry.upsert(market("a", USDC, TOKEN, 1_000_000, 1_000_000))
    registry.upsert(market("b", TOKEN, USDC, 1_000_000, 1_000_000))
    registry.upsert(market("c", USDC, TOKEN, 1_100_000, 1_000_000))
    registry.upsert(market("d", TOKEN, USDC, 1_000_000, 1_100_000))

    routes = find_cycles(registry, USDC.mint, max_hops=2)

    expected = {
        (first, second)
        for first in ("a", "b", "c", "d")
        for second in ("a", "b", "c", "d")
        if first != second
    }
    assert {route.pool_addresses for route in routes} == expected


def test_route_templates_collapse_parallel_legs_and_select_per_input() -> None:
    registry = DexPoolRegistry()
    registry.upsert(market("a1", USDC, TOKEN, 1_000_000, 1_000_000))
    registry.upsert(market("a2", USDC, TOKEN, 1_100_000, 1_000_000))
    registry.upsert(market("b1", TOKEN, USDC, 1_000_000, 1_100_000))
    registry.upsert(market("b2", TOKEN, USDC, 1_100_000, 1_000_000))
    templates = route_templates(registry, USDC.mint, max_hops=2)
    assert templates
    assert len(templates) < len(find_cycles(registry, USDC.mint, max_hops=2))
    assert len(template_pool_index(templates)) == 4
    result = optimize_route_template(
        RouteEvaluator(registry), templates[0], minimum_input=10, maximum_input=10_000,
        sample_inputs=(100, 1_000), now=NOW,
    )
    assert result.best_quote is not None
    assert len(result.best_quote.route.pool_addresses) == 2
    assert len(set(result.best_quote.route.pool_addresses)) == 2


def test_repeated_pair_template_never_reuses_pool() -> None:
    token_a = SolanaToken("repeat-a", 6)
    token_b = SolanaToken("repeat-b", 6)
    registry = DexPoolRegistry()
    for address, left, right in (
        ("ab-1", token_a, token_b), ("ab-2", token_a, token_b),
        ("ba-1", token_b, token_a), ("ba-2", token_b, token_a),
    ):
        registry.upsert(market(address, left, right, 1_000_000, 1_000_000))
    template = RouteTemplate(
        (token_a.mint, token_b.mint, token_a.mint, token_b.mint, token_a.mint),
        (("ab-1", "ab-2"), ("ba-1", "ba-2"), ("ab-1", "ab-2"), ("ba-1", "ba-2")),
    )
    quote = RouteEvaluator(registry).quote_template(template, 100, now=NOW)
    assert len(quote.route.pool_addresses) == 4
    assert len(set(quote.route.pool_addresses)) == 4


def test_cycle_discovery_supports_four_hops_without_reusing_pool_or_token() -> None:
    token_a = SolanaToken("token-a", 6)
    token_b = SolanaToken("token-b", 6)
    token_c = SolanaToken("token-c", 6)
    registry = DexPoolRegistry()
    registry.upsert(market("usdc-a", USDC, token_a, 1_000_000, 1_000_000))
    registry.upsert(market("a-b", token_a, token_b, 1_000_000, 1_000_000))
    registry.upsert(market("b-c", token_b, token_c, 1_000_000, 1_000_000))
    registry.upsert(market("c-usdc", token_c, USDC, 1_000_000, 1_000_000))

    routes = find_cycles(registry, USDC.mint, max_hops=4)

    four_hop_routes = [route for route in routes if len(route.pool_addresses) == 4]
    assert four_hop_routes
    assert all(len(set(route.pool_addresses)) == 4 for route in four_hop_routes)


def test_stale_pool_state_cannot_be_quoted_as_live() -> None:
    registry = DexPoolRegistry()
    stale = market("stale", USDC, TOKEN, 1_000_000, 1_000_000)
    registry.upsert(
        PoolMarket(
            stale.metadata,
            PoolStateSnapshot(100, NOW - pd.Timedelta(seconds=6), stale.state.state),
            stale.adapter,
        )
    )

    with pytest.raises(StalePoolState):
        RouteEvaluator(registry).quote(
            SwapRoute(USDC.mint, TOKEN.mint, ("stale", "stale")), 100, now=NOW
        )


def test_registry_does_not_rewind_to_an_older_slot() -> None:
    registry = DexPoolRegistry()
    current = market("pool", USDC, TOKEN, 1_000_000, 1_000_000)
    older = PoolMarket(
        current.metadata,
        PoolStateSnapshot(99, NOW, current.state.state),
        current.adapter,
    )

    assert registry.upsert(current) is True
    assert registry.upsert(older) is False
    assert registry.get("pool").state.slot == 100


def test_concentrated_quote_walks_explicit_range_without_midpoint() -> None:
    pool = PoolMetadata(
        "clmm",
        DexProtocol.RAYDIUM,
        PoolKind.CLMM,
        USDC,
        TOKEN,
        0,
    )
    q64 = 1 << 64
    state = PoolStateSnapshot(
        100,
        NOW,
        ConcentratedLiquidityState(
            q64,
            (ConcentratedLiquiditySegment(q64 // 2, q64 * 2, 1_000_000),),
        ),
    )

    quote = ConcentratedLiquidityQuoteAdapter().quote_exact_in(pool, state, USDC.mint, 1_000)

    assert quote.amount_out > 0
    assert quote.pool_kind is PoolKind.CLMM
    assert quote.price_impact_bps >= 0


def test_byreal_static_clmm_quotes_both_directions_and_stops_at_tick_boundary() -> None:
    pool = PoolMetadata(
        "byreal",
        DexProtocol.BYREAL,
        PoolKind.CLMM,
        USDC,
        TOKEN,
        25,
        metadata={"fee_source": "byreal-amm-config-account"},
    )
    q64 = 1 << 64
    state = PoolStateSnapshot(
        123,
        NOW,
        ConcentratedLiquidityState(
            q64, (ConcentratedLiquiditySegment(q64 // 2, q64 * 2, 1_000_000),)
        ),
    )
    adapter = ConcentratedLiquidityQuoteAdapter()
    a_to_b = adapter.quote_exact_in(pool, state, USDC.mint, 1_000)
    b_to_a = adapter.quote_exact_in(pool, state, TOKEN.mint, 1_000)
    assert a_to_b.amount_out > 0 and b_to_a.amount_out > 0
    assert a_to_b.pool_fee_bps == 25
    assert a_to_b.pool_fee_source == "byreal-amm-config-account"
    assert a_to_b.slot == 123 and a_to_b.state_observed_at == NOW
    with pytest.raises(ValueError, match="insufficient range"):
        adapter.quote_exact_in(pool, state, USDC.mint, 10_000_000)

def test_concentrated_quote_crosses_ticks_and_charges_fee_per_step_both_directions() -> None:
    token_b = SolanaToken("token-without-transfer-fee", 6)
    pool = PoolMetadata(
        "clmm-tick-crossing",
        DexProtocol.RAYDIUM,
        PoolKind.CLMM,
        USDC,
        token_b,
        30,
        metadata={"fee_source": "raydium-clmm-amm-config"},
        fee_rate_numerator=3_000,
        fee_rate_denominator=1_000_000,
    )
    q64 = 1 << 64
    lower_tick = q64 * 99 // 100
    lower_tick_2 = q64 * 98 // 100
    upper_tick = q64 * 101 // 100
    upper_tick_2 = q64 * 102 // 100
    adapter = ConcentratedLiquidityQuoteAdapter()

    down_state = PoolStateSnapshot(
        110,
        NOW,
        ConcentratedLiquidityState(
            q64,
            (
                ConcentratedLiquiditySegment(lower_tick, q64, 1_000_000),
                ConcentratedLiquiditySegment(lower_tick_2, lower_tick, 1_200_000),
            ),
        ),
    )
    down_quote = adapter.quote_exact_in(pool, down_state, USDC.mint, 15_000)

    up_state = PoolStateSnapshot(
        111,
        NOW,
        ConcentratedLiquidityState(
            q64,
            (
                ConcentratedLiquiditySegment(q64, upper_tick, 1_000_000),
                ConcentratedLiquiditySegment(upper_tick, upper_tick_2, 1_200_000),
            ),
        ),
    )
    up_quote = adapter.quote_exact_in(pool, up_state, token_b.mint, 15_000)

    assert down_quote.amount_out > 0
    assert up_quote.amount_out > 0
    assert down_quote.pool_fee_amount == 46
    assert up_quote.pool_fee_amount == 46
    assert down_quote.pool_fee_source == "raydium-clmm-amm-config"
    assert down_quote.slot == 110
    assert down_quote.state_observed_at == NOW


def test_concentrated_quote_rejects_trade_beyond_loaded_tick_depth() -> None:
    token_b = SolanaToken("token-without-transfer-fee", 6)
    pool = PoolMetadata(
        "clmm-limited",
        DexProtocol.ORCA,
        PoolKind.WHIRLPOOL,
        USDC,
        token_b,
        0,
        fee_rate_numerator=0,
        fee_rate_denominator=1_000_000,
    )
    q64 = 1 << 64
    state = PoolStateSnapshot(
        112,
        NOW,
        ConcentratedLiquidityState(
            q64,
            (ConcentratedLiquiditySegment(q64 * 99 // 100, q64, 1_000_000),),
        ),
    )

    with pytest.raises(ValueError, match="insufficient range"):
        ConcentratedLiquidityQuoteAdapter().quote_exact_in(
            pool, state, USDC.mint, 15_000
        )


def test_maximum_quoteable_input_uses_the_shallowest_route_leg() -> None:
    bridge = SolanaToken("bridge-mint", 6)
    destination = SolanaToken("destination-mint", 6)
    registry = DexPoolRegistry()
    first = PoolMarket(
        PoolMetadata(
            "wide-first-pool",
            DexProtocol.RAYDIUM,
            PoolKind.CPMM,
            USDC,
            bridge,
            0,
        ),
        PoolStateSnapshot(100, NOW, ConstantProductState(1_000_000, 1_000_000)),
        ConstantProductQuoteAdapter(),
    )
    q64 = 1 << 64
    second = PoolMarket(
        PoolMetadata(
            "shallow-second-pool",
            DexProtocol.ORCA,
            PoolKind.WHIRLPOOL,
            destination,
            bridge,
            0,
            fee_rate_numerator=0,
            fee_rate_denominator=1_000_000,
        ),
        PoolStateSnapshot(
            100,
            NOW,
            ConcentratedLiquidityState(
                q64,
                (ConcentratedLiquiditySegment(q64, q64 * 101 // 100, 10_000),),
            ),
        ),
        ConcentratedLiquidityQuoteAdapter(),
    )
    registry.upsert(first)
    registry.upsert(second)
    evaluator = RouteEvaluator(registry)
    route = SwapRoute(
        USDC.mint,
        destination.mint,
        ("wide-first-pool", "shallow-second-pool"),
    )

    maximum = maximum_quoteable_input(
        evaluator,
        route,
        minimum_input=10,
        maximum_input=1_000,
        sample_inputs=(10, 100, 500),
        now=NOW,
    )

    assert 10 <= maximum < 1_000
    evaluator.quote(route, maximum, now=NOW)
    with pytest.raises(ValueError):
        evaluator.quote(route, maximum + 1, now=NOW)



def test_dlmm_quote_consumes_multiple_on_chain_bins() -> None:
    pool = PoolMetadata(
        "dlmm",
        DexProtocol.METEORA,
        PoolKind.DLMM,
        USDC,
        TOKEN,
        0,
    )
    state = PoolStateSnapshot(
        100,
        NOW,
        BinLiquidityState(
            (
                LiquidityBin(100, 200, 2, 1),
                LiquidityBin(100, 100, 1, 1),
            ),
            (LiquidityBin(100, 100, 1, 1),),
        ),
    )

    quote = BinLiquidityQuoteAdapter().quote_exact_in(pool, state, USDC.mint, 150)

    assert quote.amount_out == 250
    assert quote.amount_in == 150


def test_dlmm_quote_applies_each_bin_fee_and_reports_aggregate_fee() -> None:
    pool = PoolMetadata("dlmm-fees", DexProtocol.METEORA, PoolKind.DLMM, USDC, TOKEN, None)
    state = PoolStateSnapshot(
        100,
        NOW,
        BinLiquidityState(
            (LiquidityBin(100, 100, 1, 1, 100), LiquidityBin(100, 100, 1, 1, 200)),
            (LiquidityBin(100, 100, 1, 1, 100),),
        ),
    )

    quote = BinLiquidityQuoteAdapter().quote_exact_in(pool, state, USDC.mint, 150)

    assert quote.pool_fee_amount == 3
    assert quote.amount_out == 147
    assert quote.pool_fee_source == "meteora-dlmm-bin-state"


def test_official_meteora_adapter_uses_sdk_output_and_fee_components() -> None:
    array = bytearray(56 + 70 * 144)
    array[56 + 16 : 56 + 32] = (1 << 64).to_bytes(16, "little")
    state = PoolStateSnapshot(
        100,
        NOW,
        MeteoraSdkQuoteState(
            b"pair",
            ((100, 0, bytes(array)),),
            None,
            b"mint-x",
            b"mint-y",
            "token-program",
            "token-2022",
            7,
            0,
        ),
    )
    pool = PoolMetadata("sdk-dlmm", DexProtocol.METEORA, PoolKind.DLMM, USDC, TOKEN, None)
    calls = []

    def quote(**kwargs):
        calls.append(kwargs)
        return {
            "amount_out": 9_975,
            "fee": 12,
            "protocol_fee": 3,
            "fee_on_input": True,
        }

    result = MeteoraRustQuoteAdapter(quote).quote_exact_in(pool, state, USDC.mint, 10_000)

    assert result.amount_out == 9_975
    assert result.output_transfer_fee == 24
    assert result.pool_fee_amount == 12
    assert result.protocol_fee_amount == 3
    assert result.pool_fee_mint == USDC.mint
    assert calls[0]["swap_for_y"] is True
    stale_state = PoolStateSnapshot(
        100,
        NOW,
        MeteoraSdkQuoteState(
            b"pair",
            ((1, 0, bytes(array)),),
            None,
            b"mint-x",
            b"mint-y",
            "token-program",
            "token-2022",
            7,
            0,
        ),
    )
    with pytest.raises(UnsupportedPoolState, match="slot-mismatched"):
        MeteoraRustQuoteAdapter(quote).quote_exact_in(pool, stale_state, USDC.mint, 10_000)


def test_bonding_curve_quote_both_directions_and_inventory_limit() -> None:
    metadata = PoolMetadata(
        "curve",
        DexProtocol.PUMP_FUN,
        PoolKind.CPMM,
        SolanaToken("base", 0),
        SolanaToken("quote", 0),
        125,
        metadata={"fee_source": "fixture", "fee_components_bps": {"protocol": 100, "creator": 25}},
    )
    snapshot = PoolStateSnapshot(9, NOW, BondingCurveState(1_000_000, 1_000_000, 100_000))
    adapter = BondingCurveQuoteAdapter()
    buy = adapter.quote_exact_in(metadata, snapshot, "quote", 10_000)
    sell = adapter.quote_exact_in(metadata, snapshot, "base", 10_000)
    assert 0 < buy.amount_out < 10_000
    assert 0 < sell.amount_out < 10_000
    assert buy.pool_fee_mint == "base"
    assert sell.pool_fee_mint == "quote"
    exhausted = PoolStateSnapshot(9, NOW, BondingCurveState(1_000_000, 1_000_000, 1))
    with pytest.raises(ValueError, match="remaining curve inventory"):
        adapter.quote_exact_in(metadata, exhausted, "quote", 1_000_000)


def test_launchlab_quote_uses_config_fee_denominator_and_real_reserve() -> None:
    metadata = PoolMetadata(
        "launchlab",
        DexProtocol.RAYDIUM,
        PoolKind.CPMM,
        SolanaToken("base", 0),
        SolanaToken("quote", 0),
        100,
        metadata={
            "fee_source": "launchlab-config-account",
            "fee_denominator": 1_000_000,
            "fee_components_bps": {"trade": 10_000},
        },
    )
    state = PoolStateSnapshot(
        11, NOW, BondingCurveState(1_000_000, 1_000_000, 500_000, add_real_reserve=True)
    )
    quote = BondingCurveQuoteAdapter().quote_exact_in(metadata, state, "quote", 10_000)
    assert quote.amount_out == 14_704
    assert quote.pool_fee_bps == 100
    assert quote.pool_fee_source == "launchlab-config-account"
