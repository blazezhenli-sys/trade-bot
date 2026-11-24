"""Route-aware DEX market primitives.

DEX liquidity is deliberately not represented as a synthetic bid/ask quote.
Pool adapters return exact-input swap results, and route evaluation composes
those results across complete pool paths.  Protocol-specific adapters can be
added without changing discovery, routing, or profitability code.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Callable, Iterable, Mapping, Protocol

import pandas as pd

BASIS_POINTS = 10_000


class DexProtocol(str, Enum):
    RAYDIUM = "raydium"
    METEORA = "meteora"
    ORCA = "orca"
    PUMPSWAP = "pumpswap"


class PoolKind(str, Enum):
    CPMM = "cpmm"
    CLMM = "clmm"
    DLMM = "dlmm"
    DYNAMIC_AMM = "dynamic_amm"
    DYNAMIC_BONDING_CURVE = "dynamic_bonding_curve"
    WHIRLPOOL = "whirlpool"


@dataclass(frozen=True)
class TransferFeeSchedule:
    """One Token-2022 transfer-fee schedule, in raw token units."""

    epoch: int
    maximum_fee: int
    basis_points: int

    def __post_init__(self) -> None:
        if self.epoch < 0 or self.maximum_fee < 0:
            raise ValueError("transfer-fee schedule values cannot be negative")
        if not 0 <= self.basis_points <= BASIS_POINTS:
            raise ValueError("transfer fee must be between 0 and 10000 bps")


@dataclass(frozen=True)
class TokenTransferFeeConfig:
    """The old and new schedules stored in a Token-2022 mint extension."""

    older: TransferFeeSchedule
    newer: TransferFeeSchedule

    def active(self, epoch: int) -> TransferFeeSchedule:
        if epoch < 0:
            raise ValueError("current epoch cannot be negative")
        return self.newer if epoch >= self.newer.epoch else self.older


@dataclass(frozen=True)
class SolanaToken:
    """A token identified by its Solana mint, never by a ticker symbol."""

    mint: str
    decimals: int
    symbol: str | None = None
    transfer_fee_bps: int | None = 0
    transfer_fee_maximum: int | None = None
    transfer_fee_config: TokenTransferFeeConfig | None = None
    transfer_fee_epoch: int | None = None
    transfer_fee_known: bool = True

    def __post_init__(self) -> None:
        if not self.mint:
            raise ValueError("token mint is required")
        if self.decimals < 0:
            raise ValueError("token decimals cannot be negative")
        if self.transfer_fee_bps is not None and not 0 <= self.transfer_fee_bps <= BASIS_POINTS:
            raise ValueError("token transfer fee must be between 0 and 10000 bps")
        if self.transfer_fee_maximum is not None and self.transfer_fee_maximum < 0:
            raise ValueError("token transfer fee cap cannot be negative")
        if self.transfer_fee_config is not None and self.transfer_fee_epoch is None:
            raise ValueError("Token-2022 transfer-fee config requires the current epoch")

    def transfer_fee_for(self, amount: int) -> tuple[int, int, str]:
        if not self.transfer_fee_known:
            raise UnsupportedPoolState(f"transfer fee is unknown for mint {self.mint}")
        if amount < 0:
            raise ValueError("transfer amount cannot be negative")
        if self.transfer_fee_config is not None:
            schedule = self.transfer_fee_config.active(self.transfer_fee_epoch or 0)
            bps = schedule.basis_points
            cap = schedule.maximum_fee
            source = "token-2022-mint"
            fee = _ceil_div(amount * bps, BASIS_POINTS) if bps else 0
        else:
            bps = self.transfer_fee_bps or 0
            cap = self.transfer_fee_maximum
            source = "token-mint" if bps or cap is not None else "no-transfer-fee"
            fee = amount * bps // BASIS_POINTS
        if cap is not None:
            fee = min(fee, cap)
        return fee, bps, source


@dataclass(frozen=True)
class PoolFeeTier:
    """Input-size threshold for a verified size-dependent pool fee."""

    minimum_input: int
    fee_bps: int

    def __post_init__(self) -> None:
        if self.minimum_input < 0 or not 0 <= self.fee_bps < BASIS_POINTS:
            raise ValueError("invalid pool fee tier")


@dataclass(frozen=True)
class PoolMetadata:
    """Identity and static metadata for one independently tradable pool."""

    address: str
    protocol: DexProtocol
    kind: PoolKind
    token_a: SolanaToken
    token_b: SolanaToken
    fee_bps: int | None
    liquidity_usd: float | None = None
    active: bool = True
    metadata: Mapping[str, object] | None = None
    fee_tiers: tuple[PoolFeeTier, ...] = ()

    def __post_init__(self) -> None:
        if not self.address:
            raise ValueError("pool address is required")
        if self.token_a.mint == self.token_b.mint:
            raise ValueError("pool tokens must be different")
        if self.fee_bps is not None and not 0 <= self.fee_bps < BASIS_POINTS:
            raise ValueError("pool fee must be between 0 and 9999 bps")
        thresholds = [tier.minimum_input for tier in self.fee_tiers]
        if thresholds != sorted(set(thresholds)):
            raise ValueError("pool fee tiers must have unique ascending input thresholds")
        if self.liquidity_usd is not None and self.liquidity_usd < 0:
            raise ValueError("pool liquidity cannot be negative")

    @property
    def mints(self) -> frozenset[str]:
        return frozenset((self.token_a.mint, self.token_b.mint))

    def other_token(self, mint: str) -> SolanaToken:
        if mint == self.token_a.mint:
            return self.token_b
        if mint == self.token_b.mint:
            return self.token_a
        raise ValueError(f"mint {mint} is not present in pool {self.address}")

    def token(self, mint: str) -> SolanaToken:
        if mint == self.token_a.mint:
            return self.token_a
        if mint == self.token_b.mint:
            return self.token_b
        raise ValueError(f"mint {mint} is not present in pool {self.address}")

    def fee_for_input(self, amount_in: int) -> tuple[int, str]:
        tier = None
        for candidate in self.fee_tiers:
            if candidate.minimum_input > amount_in:
                break
            tier = candidate
        if tier is not None:
            source = str((self.metadata or {}).get("fee_source") or "protocol-fee-tier")
            return tier.fee_bps, source
        if self.fee_bps is None:
            raise UnsupportedPoolState(f"pool fee is unknown for {self.address}")
        return self.fee_bps, str((self.metadata or {}).get("fee_source") or "unknown")


@dataclass(frozen=True)
class PoolStateSnapshot:
    """A versioned pool state used for executable quote calculations."""

    slot: int
    observed_at: pd.Timestamp
    state: object

    def __post_init__(self) -> None:
        if self.slot < 0:
            raise ValueError("Solana slot cannot be negative")
        object.__setattr__(self, "observed_at", _utc(self.observed_at))


@dataclass(frozen=True)
class ConstantProductState:
    """Raw reserves for a constant-product pool, in token base units."""

    reserve_a: int
    reserve_b: int
    virtual_quote_reserves: int = 0

    def __post_init__(self) -> None:
        if self.reserve_a <= 0 or self.reserve_b <= 0:
            raise ValueError("constant-product reserves must be positive")


@dataclass(frozen=True)
class MeteoraDammV2CompoundingState:
    """Verified DAMM v2 compounding-pool reserves and fee for one quote point.

    DAMM v2 compounding pools use the constant-product liquidity handler. Fee
    resolution is deliberately done by the account decoder for the quote's
    current slot/time; unknown scheduler or dynamic-fee state must not be
    represented by this state.
    """

    reserve_a: int
    reserve_b: int
    fee_numerator: int
    fee_denominator: int = 1_000_000_000
    fee_in_token_b: bool = True
    protocol_fee_percent: int = 20
    compounding_fee_bps: int = 0
    volatility_accumulator: int = 0
    variable_fee_control: int = 0
    bin_step: int = 0
    max_volatility_accumulator: int = 0
    maximum_fee_numerator: int = 990_000_000
    base_fee_mode: int = 2
    activation_point: int = 0
    activation_type: int = 1
    fee_period_frequency: int = 0
    fee_number_of_periods: int = 0
    fee_reduction_factor: int = 0

    def __post_init__(self) -> None:
        if self.reserve_a <= 0 or self.reserve_b <= 0:
            raise ValueError("DAMM v2 reserves must be positive")
        if not 0 <= self.fee_numerator < self.fee_denominator:
            raise ValueError("DAMM v2 fee numerator is invalid")
        if (
            not 0 <= self.protocol_fee_percent <= 100
            or not 0 <= self.compounding_fee_bps <= BASIS_POINTS
        ):
            raise ValueError("DAMM v2 fee split is invalid")


@dataclass(frozen=True)
class DynamicBondingCurveState:
    """DBC curve points and the verified flat fee for one exact-in quote."""

    sqrt_price_x64: int
    curve: tuple[tuple[int, int], ...]
    fee_numerator: int
    activation_point: int
    quote_to_base_fee: bool = True
    fee_denominator: int = 1_000_000_000
    maximum_base_input: int = 0
    maximum_quote_input: int = 0
    fee_mode: int = 2
    fee_period_frequency: int = 0
    fee_number_of_periods: int = 0
    fee_reduction_factor: int = 0
    volatility_accumulator: int = 0
    variable_fee_control: int = 0
    bin_step: int = 0
    activation_type: int = 1
    migration_sqrt_price_x64: int = 0
    sqrt_start_price_x64: int = 0
    max_volatility_accumulator: int = 0

    def __post_init__(self) -> None:
        if self.sqrt_price_x64 <= 0 or not self.curve:
            raise ValueError("DBC curve state is incomplete")
        if any(price <= 0 or liquidity <= 0 for price, liquidity in self.curve):
            raise ValueError("DBC curve contains an invalid price or liquidity")
        prices = [price for price, _ in self.curve]
        if prices != sorted(set(prices)):
            raise ValueError("DBC curve prices must be strictly ascending")
        if not 0 <= self.fee_numerator < self.fee_denominator:
            raise ValueError("DBC fee numerator is invalid")
        if self.activation_type not in (0, 1):
            raise ValueError("DBC activation type is invalid")
        if self.migration_sqrt_price_x64 and self.sqrt_start_price_x64:
            if self.migration_sqrt_price_x64 <= self.sqrt_start_price_x64:
                raise ValueError("DBC price bounds are invalid")


@dataclass(frozen=True)
class ConcentratedLiquiditySegment:
    """One initialized-liquidity range, with Q64 square-root prices."""

    lower_sqrt_price_x64: int
    upper_sqrt_price_x64: int
    liquidity: int

    def __post_init__(self) -> None:
        if (
            self.lower_sqrt_price_x64 <= 0
            or self.upper_sqrt_price_x64 <= self.lower_sqrt_price_x64
            or self.liquidity <= 0
        ):
            raise ValueError("invalid concentrated-liquidity segment")


@dataclass(frozen=True)
class ConcentratedLiquidityState:
    """Exact quote state for a CLMM/Whirlpool tick walk.

    ``segments`` must contain every initialized range the requested trade can
    cross, ordered by range rather than by a display price.  A loader is
    responsible for decoding pool, tick-array, and fee-account bytes into this
    state before the adapter is allowed to quote it.
    """

    sqrt_price_x64: int
    segments: tuple[ConcentratedLiquiditySegment, ...]

    def __post_init__(self) -> None:
        if self.sqrt_price_x64 <= 0 or not self.segments:
            raise ValueError("concentrated-liquidity state is empty")


@dataclass(frozen=True)
class LiquidityBin:
    """A DLMM bin's remaining input/output inventory at its fixed price."""

    input_capacity: int
    output_capacity: int
    price_numerator: int
    price_denominator: int

    def __post_init__(self) -> None:
        if (
            self.input_capacity <= 0
            or self.output_capacity <= 0
            or self.price_numerator <= 0
            or self.price_denominator <= 0
        ):
            raise ValueError("invalid liquidity bin")


@dataclass(frozen=True)
class BinLiquidityState:
    """Direction-specific bin inventories decoded from Meteora bin arrays."""

    a_to_b: tuple[LiquidityBin, ...]
    b_to_a: tuple[LiquidityBin, ...]

    def __post_init__(self) -> None:
        if not self.a_to_b or not self.b_to_a:
            raise ValueError("bin liquidity state needs both swap directions")


@dataclass(frozen=True)
class SwapQuote:
    """The executable result of one exact-input swap leg."""

    pool_address: str
    protocol: DexProtocol
    pool_kind: PoolKind
    token_in: str
    token_out: str
    amount_in: int
    amount_out: int
    amount_out_before_transfer_fee: int
    pool_fee_amount: int
    input_transfer_fee: int
    output_transfer_fee: int
    price_impact_bps: float
    slot: int
    pool_fee_bps: int | None = None
    pool_fee_source: str | None = None
    transfer_fee_in_bps: int = 0
    transfer_fee_out_bps: int = 0
    transfer_fee_in_source: str = "no-transfer-fee"
    transfer_fee_out_source: str = "no-transfer-fee"
    state_observed_at: pd.Timestamp | None = None
    pool_fee_mint: str | None = None
    pool_fee_components_bps: tuple[tuple[str, int], ...] = ()

    def __post_init__(self) -> None:
        if self.amount_in <= 0 or self.amount_out < 0:
            raise ValueError("swap amounts are invalid")
        if self.amount_out_before_transfer_fee < self.amount_out:
            raise ValueError("final output cannot exceed pre-transfer output")
        if self.price_impact_bps < 0:
            raise ValueError("price impact cannot be negative")


class UnsupportedPoolState(ValueError):
    """Raised when a protocol state cannot be quoted safely."""


class StalePoolState(ValueError):
    """Raised when a route contains state older than the configured limit."""


class PoolQuoteAdapter(Protocol):
    """Protocol-specific exact-input quote adapter."""

    def quote_exact_in(
        self,
        pool: PoolMetadata,
        state: PoolStateSnapshot,
        token_in: str,
        amount_in: int,
    ) -> SwapQuote:
        """Return the final output amount for one pool swap."""


def _utc(timestamp: object) -> pd.Timestamp:
    value = pd.Timestamp(timestamp)
    if value.tzinfo is None:
        return value.tz_localize("UTC")
    return value.tz_convert("UTC")


def _fee_amount(amount: int, fee_bps: int) -> int:
    return amount * fee_bps // BASIS_POINTS


class ConstantProductQuoteAdapter:
    """Exact-input CPMM quoting for Raydium/PumpSwap-style reserves.

    This adapter only accepts an explicit ``ConstantProductState``.  It does
    not infer reserves from a price, midpoint, ticker, or liquidity estimate.
    """

    def quote_exact_in(
        self,
        pool: PoolMetadata,
        state: PoolStateSnapshot,
        token_in: str,
        amount_in: int,
    ) -> SwapQuote:
        if amount_in <= 0:
            raise ValueError("swap input must be positive")
        if not isinstance(state.state, ConstantProductState):
            raise UnsupportedPoolState(
                f"pool {pool.address} does not contain constant-product reserves"
            )
        if pool.kind != PoolKind.CPMM:
            raise UnsupportedPoolState(
                f"constant-product adapter cannot quote {pool.kind.value} pool {pool.address}"
            )
        if token_in not in pool.mints:
            raise ValueError(f"mint {token_in} is not present in pool {pool.address}")

        reserves = state.state
        if token_in == pool.token_a.mint:
            reserve_in, reserve_out = reserves.reserve_a, reserves.reserve_b
            token_out = pool.token_b
        else:
            reserve_in, reserve_out = reserves.reserve_b, reserves.reserve_a
            token_out = pool.token_a
        input_token = pool.token(token_in)
        input_transfer_fee, input_transfer_bps, input_transfer_source = (
            input_token.transfer_fee_for(amount_in)
        )
        amount_after_transfer = amount_in - input_transfer_fee
        pool_fee_bps, pool_fee_source = pool.fee_for_input(amount_after_transfer)
        pool_fee_amount = _fee_amount(amount_after_transfer, pool_fee_bps)
        effective_input = amount_after_transfer - pool_fee_amount
        if effective_input <= 0:
            raise ValueError("swap input is consumed by transfer/pool fees")

        amount_out_before_transfer_fee = (
            reserve_out * effective_input // (reserve_in + effective_input)
        )
        if amount_out_before_transfer_fee <= 0:
            raise ValueError("swap output rounds to zero")
        output_transfer_fee, output_transfer_bps, output_transfer_source = (
            token_out.transfer_fee_for(amount_out_before_transfer_fee)
        )
        amount_out = amount_out_before_transfer_fee - output_transfer_fee
        spot_price = reserve_out / reserve_in
        execution_price = amount_out_before_transfer_fee / effective_input
        price_impact_bps = max(0.0, (1.0 - execution_price / spot_price) * BASIS_POINTS)
        return SwapQuote(
            pool.address,
            pool.protocol,
            pool.kind,
            token_in,
            token_out.mint,
            amount_in,
            amount_out,
            amount_out_before_transfer_fee,
            pool_fee_amount,
            input_transfer_fee,
            output_transfer_fee,
            price_impact_bps,
            state.slot,
            pool_fee_bps,
            pool_fee_source,
            input_transfer_bps,
            output_transfer_bps,
            input_transfer_source,
            output_transfer_source,
            state.observed_at,
        )


class MeteoraDammV2QuoteAdapter:
    """Quote DAMM v2 compounding pools using Meteora's exact-in invariant."""

    def quote_exact_in(
        self,
        pool: PoolMetadata,
        state: PoolStateSnapshot,
        token_in: str,
        amount_in: int,
        *,
        now: object | None = None,
    ) -> SwapQuote:
        if amount_in <= 0:
            raise ValueError("swap input must be positive")
        if pool.protocol != DexProtocol.METEORA or pool.kind != PoolKind.DYNAMIC_AMM:
            raise UnsupportedPoolState("DAMM v2 adapter requires a Meteora dynamic AMM pool")
        if not isinstance(state.state, MeteoraDammV2CompoundingState):
            raise UnsupportedPoolState(f"DAMM v2 quote state is unavailable for {pool.address}")
        if token_in not in pool.mints:
            raise ValueError(f"mint {token_in} is not present in pool {pool.address}")

        s = state.state
        fee_numerator = s.fee_numerator
        if s.base_fee_mode in (0, 1) and s.fee_period_frequency:
            current_point = (
                int((_utc(now) if now is not None else state.observed_at).timestamp())
                if s.activation_type == 1
                else state.slot
            )
            elapsed = max(0, current_point - s.activation_point)
            period = min(s.fee_number_of_periods, elapsed // s.fee_period_frequency)
            if s.base_fee_mode == 0:
                fee_numerator = max(0, fee_numerator - period * s.fee_reduction_factor)
            else:
                q64 = 1 << 64
                factor = q64 - s.fee_reduction_factor * q64 // 10_000
                result = q64
                exponent = int(period)
                while exponent:
                    if exponent & 1:
                        result = result * factor >> 64
                    factor = factor * factor >> 64
                    exponent >>= 1
                fee_numerator = fee_numerator * result >> 64
        if s.variable_fee_control:
            volatility = min(
                s.volatility_accumulator,
                s.max_volatility_accumulator or s.volatility_accumulator,
            )
            volatility_step = volatility * s.bin_step
            fee_numerator = min(
                s.maximum_fee_numerator,
                fee_numerator
                + _ceil_div(
                    volatility_step * volatility_step * s.variable_fee_control,
                    100_000_000_000,
                ),
            )
        token_a_to_b = token_in == pool.token_a.mint
        reserve_in, reserve_out = (
            (s.reserve_a, s.reserve_b) if token_a_to_b else (s.reserve_b, s.reserve_a)
        )
        token_out = pool.other_token(token_in)
        input_token = pool.token(token_in)
        input_fee, input_bps, input_source = input_token.transfer_fee_for(amount_in)
        net_input = amount_in - input_fee
        # DAMM v2 rounds each fee up. Depending on fee collection mode the
        # fee may be taken from input or output; Only-B/compounding pools
        # always collect in token B.
        fees_on_input = not s.fee_in_token_b or token_a_to_b is False
        fee = (
            (net_input * fee_numerator + s.fee_denominator - 1) // s.fee_denominator
            if fees_on_input
            else 0
        )
        curve_input = net_input - fee
        if curve_input <= 0:
            raise ValueError("swap input is consumed by DAMM v2 fees")
        gross_out = reserve_out * curve_input // (reserve_in + curve_input)
        if gross_out <= 0:
            raise ValueError("swap output rounds to zero")
        if not fees_on_input:
            fee = (gross_out * fee_numerator + s.fee_denominator - 1) // s.fee_denominator
        raw_out = gross_out - fee
        if raw_out <= 0:
            raise ValueError("DAMM v2 fee consumes the swap output")
        out_fee, out_bps, out_source = token_out.transfer_fee_for(raw_out)
        price_impact = max(
            0.0,
            (1.0 - (raw_out / curve_input) / (reserve_out / reserve_in)) * BASIS_POINTS,
        )
        total_fee_bps = fee_numerator * BASIS_POINTS / s.fee_denominator
        fee_mint = token_in if fees_on_input else token_out.mint
        protocol_bps = int(total_fee_bps * s.protocol_fee_percent / 100)
        distributable_bps = max(0, total_fee_bps - protocol_bps)
        compounding_bps = int(distributable_bps * s.compounding_fee_bps / BASIS_POINTS)
        claiming_bps = max(0, distributable_bps - compounding_bps)
        return SwapQuote(
            pool.address, pool.protocol, pool.kind, token_in, token_out.mint,
            amount_in, raw_out - out_fee, raw_out, fee, input_fee, out_fee,
            price_impact, state.slot, round(total_fee_bps),
            "meteora-damm-v2-pool-fee-state", input_bps, out_bps,
            input_source, out_source, state.observed_at, fee_mint,
            (
                ("protocol", protocol_bps),
                ("compounding", compounding_bps),
                ("claiming", claiming_bps),
            ),
        )


class DynamicBondingCurveQuoteAdapter:
    """Meteora DBC exact-input walker over verified Q64 liquidity points."""

    _Q64 = 1 << 64

    def quote_exact_in(
        self,
        pool: PoolMetadata,
        state: PoolStateSnapshot,
        token_in: str,
        amount_in: int,
        *,
        now: object | None = None,
    ) -> SwapQuote:
        if amount_in <= 0:
            raise ValueError("swap input must be positive")
        if pool.protocol != DexProtocol.METEORA or pool.kind != PoolKind.DYNAMIC_BONDING_CURVE:
            raise UnsupportedPoolState("DBC adapter requires a Meteora bonding-curve pool")
        if not isinstance(state.state, DynamicBondingCurveState):
            raise UnsupportedPoolState(f"DBC quote state is unavailable for {pool.address}")
        if token_in not in pool.mints:
            raise ValueError(f"mint {token_in} is not present in pool {pool.address}")

        curve_state = state.state
        fee_numerator = curve_state.fee_numerator
        if curve_state.fee_mode in (0, 1) and curve_state.fee_period_frequency:
            current_point = (
                state.slot
                if curve_state.activation_type == 0
                else int((_utc(now) if now is not None else state.observed_at).timestamp())
            )
            elapsed = max(0, current_point - curve_state.activation_point)
            period = min(
                curve_state.fee_number_of_periods,
                elapsed // curve_state.fee_period_frequency,
            )
            if curve_state.fee_mode == 0:
                fee_numerator = max(
                    0,
                    fee_numerator - period * curve_state.fee_reduction_factor,
                )
            else:
                q64 = 1 << 64
                factor = q64 - curve_state.fee_reduction_factor * q64 // 10_000
                result = q64
                exponent = int(period)
                while exponent:
                    if exponent & 1:
                        result = result * factor >> 64
                    factor = factor * factor >> 64
                    exponent >>= 1
                fee_numerator = fee_numerator * result >> 64
        if curve_state.variable_fee_control:
            volatility = min(
                curve_state.volatility_accumulator,
                curve_state.max_volatility_accumulator
                or curve_state.volatility_accumulator,
            )
            volatility_step = volatility * curve_state.bin_step
            variable_fee = _ceil_div(
                volatility_step * volatility_step * curve_state.variable_fee_control,
                100_000_000_000,
            )
            fee_numerator = min(990_000_000, fee_numerator + variable_fee)
        base_to_quote = token_in == pool.token_a.mint
        token_out = pool.other_token(token_in)
        input_token = pool.token(token_in)
        input_transfer_fee, input_transfer_bps, input_transfer_source = (
            input_token.transfer_fee_for(amount_in)
        )
        amount_after_transfer = amount_in - input_transfer_fee
        fee_on_input = curve_state.quote_to_base_fee and not base_to_quote
        fee = (
            _ceil_div(
                amount_after_transfer * fee_numerator,
                curve_state.fee_denominator,
            )
            if fee_on_input
            else 0
        )
        amount_left = amount_after_transfer - fee
        sqrt_price = curve_state.sqrt_price_x64
        output_before_fee = 0

        if base_to_quote:
            for index in range(len(curve_state.curve) - 2, -1, -1):
                target_price, _ = curve_state.curve[index]
                liquidity = curve_state.curve[index + 1][1]
                if not target_price or not liquidity or target_price >= sqrt_price:
                    continue
                maximum = _ceil_div(
                    liquidity * (sqrt_price - target_price) * self._Q64,
                    sqrt_price * target_price,
                )
                if amount_left < maximum:
                    next_price = (
                        liquidity * sqrt_price * self._Q64
                        // (liquidity * self._Q64 + amount_left * sqrt_price)
                    )
                    output_before_fee += liquidity * (sqrt_price - next_price) // self._Q64
                    sqrt_price = next_price
                    amount_left = 0
                    break
                output_before_fee += liquidity * (sqrt_price - target_price) // self._Q64
                sqrt_price = target_price
                amount_left -= maximum
            if amount_left:
                target_price = curve_state.sqrt_start_price_x64 or curve_state.curve[0][0]
                liquidity = curve_state.curve[0][1]
                next_price = liquidity * sqrt_price * self._Q64 // (
                    liquidity * self._Q64 + amount_left * sqrt_price
                )
                if next_price < target_price:
                    next_price = target_price
                    consumed = _ceil_div(
                        liquidity * (sqrt_price - next_price) * self._Q64,
                        sqrt_price * next_price,
                    )
                    amount_left -= consumed
                else:
                    amount_left = 0
                output_before_fee += liquidity * (sqrt_price - next_price) // self._Q64
                sqrt_price = next_price
        else:
            for target_price, liquidity in curve_state.curve:
                if not target_price or not liquidity:
                    break
                if target_price <= sqrt_price:
                    continue
                if curve_state.migration_sqrt_price_x64:
                    target_price = min(target_price, curve_state.migration_sqrt_price_x64)
                maximum = _ceil_div(liquidity * (target_price - sqrt_price), self._Q64)
                if amount_left < maximum:
                    next_price = sqrt_price + amount_left * self._Q64 // liquidity
                    output_before_fee += (
                        liquidity * (next_price - sqrt_price) * self._Q64
                        // (next_price * sqrt_price)
                    )
                    sqrt_price = next_price
                    amount_left = 0
                    break
                output_before_fee += (
                    liquidity * (target_price - sqrt_price) * self._Q64
                    // (target_price * sqrt_price)
                )
                sqrt_price = target_price
                amount_left -= maximum
                if (
                    curve_state.migration_sqrt_price_x64
                    and sqrt_price == curve_state.migration_sqrt_price_x64
                ):
                    break
        if amount_left or output_before_fee <= 0:
            raise ValueError("DBC curve has insufficient quote depth")
        if not fee_on_input:
            fee = _ceil_div(
                output_before_fee * fee_numerator,
                curve_state.fee_denominator,
            )
        curve_output = output_before_fee - fee
        if curve_output <= 0:
            raise ValueError("DBC fee consumes the swap output")
        output_transfer_fee, output_transfer_bps, output_transfer_source = (
            token_out.transfer_fee_for(curve_output)
        )
        spot_price = (curve_state.sqrt_price_x64 / self._Q64) ** 2
        curve_input = amount_after_transfer - (fee if fee_on_input else 0)
        execution_price = curve_output / max(1, curve_input)
        if not base_to_quote:
            spot_price = 1 / spot_price
        price_impact_bps = max(
            0.0, (1 - execution_price / spot_price) * BASIS_POINTS
        )
        fee_mint = token_in if fee_on_input else token_out.mint
        fee_bps = round(fee_numerator * BASIS_POINTS / curve_state.fee_denominator)
        protocol_fee_bps = fee_bps * 20 // 100
        return SwapQuote(
            pool.address, pool.protocol, pool.kind, token_in, token_out.mint,
            amount_in, curve_output - output_transfer_fee, curve_output, fee,
            input_transfer_fee, output_transfer_fee, price_impact_bps, state.slot,
            fee_bps, "meteora-dbc-pool-config", input_transfer_bps,
            output_transfer_bps, input_transfer_source, output_transfer_source,
            state.observed_at,
            fee_mint,
            (("protocol", protocol_fee_bps), ("partner_and_lp", fee_bps - protocol_fee_bps)),
        )


class PumpSwapQuoteAdapter:
    """PumpSwap exact-input math using current fee components and quote reserves."""

    @staticmethod
    def _component_rates(pool: PoolMetadata) -> tuple[tuple[str, int], ...]:
        raw = (pool.metadata or {}).get("fee_components_bps")
        if not isinstance(raw, Mapping):
            raise UnsupportedPoolState(f"pool fee is unknown for PumpSwap pool {pool.address}")
        components = tuple((str(name), int(rate)) for name, rate in raw.items())
        if not components or any(not 0 <= rate < BASIS_POINTS for _, rate in components):
            raise UnsupportedPoolState(f"PumpSwap fee components are invalid for {pool.address}")
        return components

    @staticmethod
    def _fee_on(amount: int, components: tuple[tuple[str, int], ...]) -> int:
        return sum(_ceil_div(amount * rate, BASIS_POINTS) for _, rate in components if rate)

    def quote_exact_in(
        self,
        pool: PoolMetadata,
        state: PoolStateSnapshot,
        token_in: str,
        amount_in: int,
    ) -> SwapQuote:
        if amount_in <= 0:
            raise ValueError("swap input must be positive")
        if not isinstance(state.state, ConstantProductState):
            raise UnsupportedPoolState(f"pool {pool.address} has no exact PumpSwap reserves")
        if pool.kind != PoolKind.CPMM or token_in not in pool.mints:
            raise UnsupportedPoolState(f"pool {pool.address} is not a supported PumpSwap pool")

        reserves = state.state
        quote_reserve = reserves.reserve_b + reserves.virtual_quote_reserves
        if quote_reserve <= 0:
            raise UnsupportedPoolState(
                f"PumpSwap effective quote reserve is invalid for {pool.address}"
            )
        components = self._component_rates(pool)
        total_bps = sum(rate for _, rate in components)
        if total_bps >= BASIS_POINTS:
            raise UnsupportedPoolState(f"PumpSwap total fee is invalid for {pool.address}")

        token_a_in = token_in == pool.token_a.mint
        reserve_in, reserve_out = (
            (reserves.reserve_a, quote_reserve)
            if token_a_in
            else (quote_reserve, reserves.reserve_a)
        )
        token_out = pool.other_token(token_in)
        input_token = pool.token(token_in)
        input_transfer_fee, input_transfer_bps, input_transfer_source = (
            input_token.transfer_fee_for(amount_in)
        )
        amount_after_transfer = amount_in - input_transfer_fee
        if amount_after_transfer <= 0:
            raise ValueError("swap input is consumed by the token transfer fee")

        if token_a_in:
            amount_out_before_transfer_fee = (
                reserve_out * amount_after_transfer // (reserve_in + amount_after_transfer)
            )
            pool_fee_amount = self._fee_on(amount_out_before_transfer_fee, components)
            effective_input = amount_after_transfer
            amount_out_before_transfer_fee = max(
                0, amount_out_before_transfer_fee - pool_fee_amount
            )
            pool_fee_mint = token_out.mint
        else:
            charged = amount_after_transfer * BASIS_POINTS // (BASIS_POINTS + total_bps)
            pool_fee_amount = self._fee_on(charged, components)
            curve_input = max(0, amount_after_transfer - pool_fee_amount - 1)
            if curve_input <= 0:
                raise ValueError("swap input is consumed by PumpSwap fees and rounding")
            amount_out_before_transfer_fee = (
                reserves.reserve_a * curve_input // (quote_reserve + curve_input)
            )
            effective_input = curve_input
            pool_fee_mint = token_in

        if amount_out_before_transfer_fee <= 0:
            raise ValueError("swap output rounds to zero")
        output_transfer_fee, output_transfer_bps, output_transfer_source = (
            token_out.transfer_fee_for(amount_out_before_transfer_fee)
        )
        amount_out = amount_out_before_transfer_fee - output_transfer_fee
        spot_price = reserve_out / reserve_in
        execution_price = amount_out_before_transfer_fee / effective_input
        price_impact_bps = max(0.0, (1.0 - execution_price / spot_price) * BASIS_POINTS)
        return SwapQuote(
            pool_address=pool.address,
            protocol=pool.protocol,
            pool_kind=pool.kind,
            token_in=token_in,
            token_out=token_out.mint,
            amount_in=amount_in,
            amount_out=amount_out,
            amount_out_before_transfer_fee=amount_out_before_transfer_fee,
            pool_fee_amount=pool_fee_amount,
            input_transfer_fee=input_transfer_fee,
            output_transfer_fee=output_transfer_fee,
            price_impact_bps=price_impact_bps,
            slot=state.slot,
            pool_fee_bps=total_bps,
            pool_fee_source=str((pool.metadata or {}).get("fee_source") or "unknown"),
            pool_fee_mint=pool_fee_mint,
            pool_fee_components_bps=components,
            transfer_fee_in_bps=input_transfer_bps,
            transfer_fee_out_bps=output_transfer_bps,
            transfer_fee_in_source=input_transfer_source,
            transfer_fee_out_source=output_transfer_source,
            state_observed_at=state.observed_at,
        )


def _ceil_div(numerator: int, denominator: int) -> int:
    return (numerator + denominator - 1) // denominator


class ConcentratedLiquidityQuoteAdapter:
    """Exact-input quote walker for explicit CLMM/Whirlpool ranges."""

    _Q64 = 1 << 64

    def quote_exact_in(
        self,
        pool: PoolMetadata,
        state: PoolStateSnapshot,
        token_in: str,
        amount_in: int,
    ) -> SwapQuote:
        if amount_in <= 0:
            raise ValueError("swap input must be positive")
        if not isinstance(state.state, ConcentratedLiquidityState):
            raise UnsupportedPoolState(
                f"pool {pool.address} does not contain concentrated-liquidity ranges"
            )
        if token_in not in pool.mints:
            raise ValueError(f"mint {token_in} is not present in pool {pool.address}")
        if pool.kind not in {PoolKind.CLMM, PoolKind.WHIRLPOOL}:
            raise ValueError("concentrated adapter requires a CLMM or Whirlpool pool")

        input_token = pool.token(token_in)
        input_transfer_fee, input_transfer_bps, input_transfer_source = (
            input_token.transfer_fee_for(amount_in)
        )
        after_transfer = amount_in - input_transfer_fee
        pool_fee_bps, pool_fee_source = pool.fee_for_input(after_transfer)
        pool_fee_amount = _fee_amount(after_transfer, pool_fee_bps)
        remaining = after_transfer - pool_fee_amount
        if remaining <= 0:
            raise ValueError("swap input is consumed by transfer/pool fees")

        zero_for_one = token_in == pool.token_a.mint
        current = state.state.sqrt_price_x64
        output_before_fee = 0
        first_price: float | None = None
        for segment in self._segments_for_walk(state.state.segments, current, zero_for_one):
            if zero_for_one:
                if not segment.lower_sqrt_price_x64 < current <= segment.upper_sqrt_price_x64:
                    continue
            elif not segment.lower_sqrt_price_x64 <= current < segment.upper_sqrt_price_x64:
                continue
            target = segment.lower_sqrt_price_x64 if zero_for_one else segment.upper_sqrt_price_x64
            if zero_for_one:
                capacity = _ceil_div(
                    segment.liquidity * (current - target) * self._Q64,
                    current * target,
                )
                output_capacity = segment.liquidity * (current - target) // self._Q64
            else:
                capacity = segment.liquidity * (target - current) // self._Q64
                output_capacity = _ceil_div(
                    segment.liquidity * (target - current) * self._Q64,
                    target * current,
                )
            if capacity <= 0 or output_capacity <= 0:
                continue
            if first_price is None:
                first_price = output_capacity / capacity
            consumed = min(remaining, capacity)
            if zero_for_one:
                output = (
                    segment.liquidity
                    * (current - target if consumed == capacity else 0)
                    // self._Q64
                    if consumed == capacity
                    else self._amount1_from_amount0(segment.liquidity, current, consumed)
                )
            else:
                output = (
                    output_capacity
                    if consumed == capacity
                    else self._amount0_from_amount1(segment.liquidity, current, consumed)
                )
            output = min(output, output_capacity)
            if output <= 0:
                raise ValueError("concentrated-liquidity output rounds to zero")
            output_before_fee += output
            remaining -= consumed
            current = (
                target
                if consumed == capacity
                else self._next_price(segment.liquidity, current, consumed, zero_for_one)
            )
            if remaining == 0:
                break
        if remaining:
            raise ValueError("concentrated-liquidity state has insufficient range")
        if first_price is None or output_before_fee <= 0:
            raise ValueError("concentrated-liquidity state has no active range")
        output_token = pool.other_token(token_in)
        output_transfer_fee, output_transfer_bps, output_transfer_source = (
            output_token.transfer_fee_for(output_before_fee)
        )
        execution_price = output_before_fee / (after_transfer - pool_fee_amount)
        price_impact_bps = max(0.0, (1.0 - execution_price / first_price) * BASIS_POINTS)
        return SwapQuote(
            pool.address,
            pool.protocol,
            pool.kind,
            token_in,
            output_token.mint,
            amount_in,
            output_before_fee - output_transfer_fee,
            output_before_fee,
            pool_fee_amount,
            input_transfer_fee,
            output_transfer_fee,
            price_impact_bps,
            state.slot,
            pool_fee_bps,
            pool_fee_source,
            input_transfer_bps,
            output_transfer_bps,
            input_transfer_source,
            output_transfer_source,
            state.observed_at,
        )

    @staticmethod
    def _segments_for_walk(
        segments: tuple[ConcentratedLiquiditySegment, ...],
        current: int,
        zero_for_one: bool,
    ) -> tuple[ConcentratedLiquiditySegment, ...]:
        ordered = sorted(segments, key=lambda item: item.lower_sqrt_price_x64)
        return tuple(reversed(ordered) if zero_for_one else ordered)

    def _amount1_from_amount0(self, liquidity: int, current: int, amount0: int) -> int:
        numerator = liquidity * current * self._Q64
        target = _ceil_div(
            numerator,
            liquidity * self._Q64 + amount0 * current,
        )
        return liquidity * (current - target) // self._Q64

    def _amount0_from_amount1(self, liquidity: int, current: int, amount1: int) -> int:
        target = current + amount1 * self._Q64 // liquidity
        return liquidity * (target - current) * self._Q64 // (target * current)

    def _next_price(self, liquidity: int, current: int, amount: int, zero_for_one: bool) -> int:
        if zero_for_one:
            return (liquidity * current * self._Q64) // (liquidity * self._Q64 + amount * current)
        return current + amount * self._Q64 // liquidity


class BinLiquidityQuoteAdapter:
    """Exact-input walker over explicit Meteora DLMM bin inventories."""

    def quote_exact_in(
        self,
        pool: PoolMetadata,
        state: PoolStateSnapshot,
        token_in: str,
        amount_in: int,
    ) -> SwapQuote:
        if amount_in <= 0:
            raise ValueError("swap input must be positive")
        if not isinstance(state.state, BinLiquidityState):
            raise UnsupportedPoolState(f"pool {pool.address} has no bin liquidity state")
        if pool.kind != PoolKind.DLMM:
            raise ValueError("bin adapter requires a DLMM pool")
        if token_in not in pool.mints:
            raise ValueError(f"mint {token_in} is not present in pool {pool.address}")
        input_token = pool.token(token_in)
        input_transfer_fee, input_transfer_bps, input_transfer_source = (
            input_token.transfer_fee_for(amount_in)
        )
        after_transfer = amount_in - input_transfer_fee
        pool_fee_bps, pool_fee_source = pool.fee_for_input(after_transfer)
        pool_fee_amount = _fee_amount(after_transfer, pool_fee_bps)
        remaining = after_transfer - pool_fee_amount
        bins = state.state.a_to_b if token_in == pool.token_a.mint else state.state.b_to_a
        output_before_fee = 0
        first_price: float | None = None
        for bin_state in bins:
            if remaining <= 0:
                break
            if first_price is None:
                first_price = bin_state.price_numerator / bin_state.price_denominator
            consumed = min(remaining, bin_state.input_capacity)
            output = min(
                bin_state.output_capacity,
                consumed * bin_state.price_numerator // bin_state.price_denominator,
            )
            if output <= 0:
                continue
            output_before_fee += output
            remaining -= consumed
        if remaining or output_before_fee <= 0 or first_price is None:
            raise ValueError("DLMM bin state has insufficient executable liquidity")
        output_token = pool.other_token(token_in)
        output_transfer_fee, output_transfer_bps, output_transfer_source = (
            output_token.transfer_fee_for(output_before_fee)
        )
        execution_price = output_before_fee / (after_transfer - pool_fee_amount)
        price_impact_bps = max(0.0, (1.0 - execution_price / first_price) * BASIS_POINTS)
        return SwapQuote(
            pool.address,
            pool.protocol,
            pool.kind,
            token_in,
            output_token.mint,
            amount_in,
            output_before_fee - output_transfer_fee,
            output_before_fee,
            pool_fee_amount,
            input_transfer_fee,
            output_transfer_fee,
            price_impact_bps,
            state.slot,
            pool_fee_bps,
            pool_fee_source,
            input_transfer_bps,
            output_transfer_bps,
            input_transfer_source,
            output_transfer_source,
            state.observed_at,
        )


@dataclass(frozen=True)
class PoolMarket:
    metadata: PoolMetadata
    state: PoolStateSnapshot
    adapter: PoolQuoteAdapter


class DexPoolRegistry:
    """Pool metadata/state registry shared by discovery and route evaluation."""

    def __init__(self) -> None:
        self._pools: dict[str, PoolMarket] = {}

    def upsert(self, market: PoolMarket) -> bool:
        if market.metadata.address != market.metadata.address.strip():
            raise ValueError("pool address cannot contain surrounding whitespace")
        previous = self._pools.get(market.metadata.address)
        if previous is not None and market.state.slot < previous.state.slot:
            return False
        self._pools[market.metadata.address] = market
        return True

    def get(self, address: str) -> PoolMarket:
        try:
            return self._pools[address]
        except KeyError as exc:
            raise KeyError(f"unknown DEX pool {address}") from exc

    def markets(self) -> tuple[PoolMarket, ...]:
        return tuple(self._pools.values())

    def markets_for_mint(self, mint: str) -> tuple[PoolMarket, ...]:
        return tuple(market for market in self._pools.values() if mint in market.metadata.mints)


@dataclass(frozen=True)
class SwapRoute:
    """An ordered sequence of pool addresses beginning and ending at mints."""

    start_mint: str
    end_mint: str
    pool_addresses: tuple[str, ...]

    def __post_init__(self) -> None:
        if not self.start_mint or not self.end_mint:
            raise ValueError("route start and end mints are required")
        if len(self.pool_addresses) < 2:
            raise ValueError("a round-trip route requires at least two pools")


@dataclass(frozen=True)
class RouteCostModel:
    """Costs denominated in the route's starting token base units."""

    network_fee: int = 0
    priority_fee: int = 0

    def __post_init__(self) -> None:
        if self.network_fee < 0 or self.priority_fee < 0:
            raise ValueError("route costs cannot be negative")

    @property
    def total(self) -> int:
        return self.network_fee + self.priority_fee


@dataclass(frozen=True)
class RouteQuote:
    route: SwapRoute
    amount_in: int
    amount_out: int
    net_amount_out: int
    legs: tuple[SwapQuote, ...]
    costs: RouteCostModel

    @property
    def gross_profit(self) -> int:
        return self.amount_out - self.amount_in

    @property
    def net_profit(self) -> int:
        return self.net_amount_out - self.amount_in

    @property
    def net_return_bps(self) -> float:
        return self.net_profit / self.amount_in * BASIS_POINTS

    @property
    def total_price_impact_bps(self) -> float:
        return sum(leg.price_impact_bps for leg in self.legs)


@dataclass(frozen=True)
class NetworkFeeEstimate:
    """One estimated Solana network charge for a complete route transaction."""

    base_fee_lamports: int
    priority_fee_lamports: int
    compute_units: int
    micro_lamports_per_compute_unit: int
    sol_price_usd: float
    observed_at: pd.Timestamp
    source: str

    def __post_init__(self) -> None:
        if (
            min(
                self.base_fee_lamports,
                self.priority_fee_lamports,
                self.compute_units,
                self.micro_lamports_per_compute_unit,
            )
            < 0
        ):
            raise ValueError("network fee estimate values cannot be negative")
        if self.sol_price_usd <= 0 or not self.source:
            raise ValueError("network fee estimate needs a positive SOL price and source")
        object.__setattr__(self, "observed_at", _utc(self.observed_at))

    @property
    def lamports(self) -> int:
        return self.base_fee_lamports + self.priority_fee_lamports

    @property
    def usd(self) -> float:
        return self.lamports / 1_000_000_000 * self.sol_price_usd


@dataclass(frozen=True)
class RouteOptimizationResult:
    """Sample quotes and the highest-net-dollar quote found within quote depth."""

    best_quote: RouteQuote | None
    sample_quotes: tuple[RouteQuote, ...]
    maximum_input: int
    evaluated_inputs: tuple[int, ...]
    unavailable_reason: str | None = None


def optimize_route(
    evaluator: RouteEvaluator,
    route: SwapRoute,
    *,
    minimum_input: int,
    maximum_input: int,
    sample_inputs: Iterable[int],
    fee_tier_boundaries: Iterable[int] = (),
    costs: RouteCostModel,
    now: object | None = None,
    score: Callable[[RouteQuote], float] | None = None,
) -> RouteOptimizationResult:
    """Search exact quotes from the minimum to available depth.

    The coarse search is logarithmic so it sees useful small and large sizes;
    each refinement narrows around the best candidate. Explicit fee-tier
    boundaries are evaluated on both sides because a fee step can move the
    optimum abruptly. Network cost is passed once to RouteEvaluator for the
    entire route.
    """

    if minimum_input <= 0 or maximum_input < minimum_input:
        raise ValueError("invalid route optimization input bounds")
    scorer = score or (lambda quote: float(quote.net_profit))
    sample_values = tuple(sample_inputs)
    candidates: set[int] = {minimum_input, maximum_input}
    if maximum_input > minimum_input:
        steps = 64
        ratio = (maximum_input / minimum_input) ** (1.0 / steps)
        candidates.update(
            min(maximum_input, max(minimum_input, round(minimum_input * ratio**i)))
            for i in range(steps + 1)
        )
    candidates.update(
        amount for amount in sample_values if minimum_input <= amount <= maximum_input
    )
    boundaries = set(fee_tier_boundaries)
    current_mint = route.start_mint
    for leg_index, pool_address in enumerate(route.pool_addresses):
        market = evaluator.registry.get(pool_address)
        for tier in market.metadata.fee_tiers:
            if leg_index == 0:
                boundaries.add(tier.minimum_input)
                continue
            prefix = SwapRoute(
                route.start_mint,
                current_mint,
                route.pool_addresses[:leg_index],
            )
            try:
                max_prefix_output = evaluator.quote(prefix, maximum_input, now=now).amount_out
            except (KeyError, ValueError):
                continue
            if max_prefix_output < tier.minimum_input:
                continue
            low, high = minimum_input, maximum_input
            while low < high:
                midpoint = (low + high) // 2
                try:
                    output = evaluator.quote(prefix, midpoint, now=now).amount_out
                except (KeyError, ValueError):
                    output = 0
                if output >= tier.minimum_input:
                    high = midpoint
                else:
                    low = midpoint + 1
            boundaries.add(low)
        current_mint = market.metadata.other_token(current_mint).mint
    for boundary in boundaries:
        for value in (boundary - 1, boundary, boundary + 1):
            if minimum_input <= value <= maximum_input:
                candidates.add(value)

    quotes: dict[int, RouteQuote] = {}
    attempted: set[int] = set()

    def evaluate(amount: int) -> RouteQuote | None:
        if amount not in attempted:
            attempted.add(amount)
            try:
                quotes[amount] = evaluator.quote(route, amount, now=now, costs=costs)
            except (KeyError, ValueError):
                return None
        return quotes[amount]

    for amount in sorted(candidates):
        evaluate(amount)

    for _ in range(5):
        viable = sorted(quotes)
        if not viable:
            break
        best_input = max(viable, key=lambda amount: (scorer(quotes[amount]), amount))
        index = viable.index(best_input)
        low = viable[index - 1] if index else minimum_input
        high = viable[index + 1] if index + 1 < len(viable) else maximum_input
        if high - low <= 2:
            break
        candidates.update(low + (high - low) * step // 32 for step in range(1, 32))
        for amount in sorted(candidates):
            evaluate(amount)

    valid_samples = tuple(
        quotes[amount] for amount in sorted(set(sample_values)) if amount in quotes
    )
    if not quotes:
        return RouteOptimizationResult(
            None,
            valid_samples,
            maximum_input,
            tuple(sorted(candidates)),
            "no candidate size could be quoted from current pool state",
        )
    best_amount = max(quotes, key=lambda amount: (scorer(quotes[amount]), amount))
    return RouteOptimizationResult(
        quotes[best_amount],
        valid_samples,
        maximum_input,
        tuple(sorted(quotes)),
    )


class RouteEvaluator:
    """Compose exact-input pool quotes into complete executable routes."""

    def __init__(
        self,
        registry: DexPoolRegistry,
        *,
        max_state_age: pd.Timedelta = pd.Timedelta(seconds=5),
    ) -> None:
        if max_state_age <= pd.Timedelta(0):
            raise ValueError("max_state_age must be positive")
        self.registry = registry
        self.max_state_age = max_state_age

    def quote(
        self,
        route: SwapRoute,
        amount_in: int,
        *,
        now: object | None = None,
        costs: RouteCostModel | None = None,
    ) -> RouteQuote:
        if amount_in <= 0:
            raise ValueError("route input must be positive")
        timestamp = _utc(now if now is not None else pd.Timestamp.now(tz="UTC"))
        current_mint = route.start_mint
        current_amount = amount_in
        legs: list[SwapQuote] = []
        for pool_address in route.pool_addresses:
            market = self.registry.get(pool_address)
            if not market.metadata.active:
                raise ValueError(f"pool {pool_address} is inactive")
            age = timestamp - market.state.observed_at
            if age > self.max_state_age:
                raise StalePoolState(f"pool {pool_address} state is {age.total_seconds():.3f}s old")
            if isinstance(
                market.adapter,
                (DynamicBondingCurveQuoteAdapter, MeteoraDammV2QuoteAdapter),
            ):
                leg = market.adapter.quote_exact_in(
                    market.metadata,
                    market.state,
                    current_mint,
                    current_amount,
                    now=timestamp,
                )
            else:
                leg = market.adapter.quote_exact_in(
                    market.metadata, market.state, current_mint, current_amount
                )
            legs.append(leg)
            current_mint = leg.token_out
            current_amount = leg.amount_out
        if current_mint != route.end_mint:
            raise ValueError(f"route ends at {current_mint}, expected {route.end_mint}")
        route_costs = costs or RouteCostModel()
        return RouteQuote(
            route,
            amount_in,
            current_amount,
            max(0, current_amount - route_costs.total),
            tuple(legs),
            route_costs,
        )


def find_cycles(
    registry: DexPoolRegistry,
    start_mint: str,
    *,
    max_hops: int = 4,
) -> tuple[SwapRoute, ...]:
    """Enumerate simple pool cycles without collapsing distinct pools.

    Pools remain separate graph edges, so two pools with the same token pair
    are not merged or double-counted as one market.
    """

    if max_hops < 2:
        raise ValueError("max_hops must be at least 2")
    routes: list[SwapRoute] = []

    def visit(current_mint: str, addresses: tuple[str, ...], seen_mints: frozenset[str]) -> None:
        if len(addresses) >= 2 and current_mint == start_mint:
            routes.append(SwapRoute(start_mint, start_mint, addresses))
            return
        if len(addresses) >= max_hops:
            return
        for market in registry.markets_for_mint(current_mint):
            address = market.metadata.address
            if address in addresses:
                continue
            next_mint = market.metadata.other_token(current_mint).mint
            if next_mint != start_mint and next_mint in seen_mints:
                continue
            visit(next_mint, addresses + (address,), seen_mints | {next_mint})

    visit(start_mint, (), frozenset({start_mint}))
    return tuple(routes)


def profitable_routes(
    evaluator: RouteEvaluator,
    routes: Iterable[SwapRoute],
    amounts_in: Iterable[int],
    *,
    now: object | None = None,
    costs: RouteCostModel | None = None,
) -> tuple[RouteQuote, ...]:
    """Return only routes whose complete final output clears all costs."""

    opportunities: list[RouteQuote] = []
    for route in routes:
        for amount_in in amounts_in:
            quote = evaluator.quote(route, amount_in, now=now, costs=costs)
            if quote.net_profit > 0:
                opportunities.append(quote)
    return tuple(opportunities)
