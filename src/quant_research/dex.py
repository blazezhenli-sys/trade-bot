"""Route-aware DEX market primitives.

DEX liquidity is deliberately not represented as a synthetic bid/ask quote.
Pool adapters return exact-input swap results, and route evaluation composes
those results across complete pool paths.  Protocol-specific adapters can be
added without changing discovery, routing, or profitability code.
"""

from __future__ import annotations

import math
from collections import OrderedDict
from dataclasses import dataclass
from datetime import timezone
from enum import Enum
from functools import cached_property, lru_cache
from time import perf_counter, thread_time
from typing import Callable, Iterable, Mapping, Protocol

import pandas as pd

BASIS_POINTS = 10_000
ROUTE_LEG_QUOTE_CACHE_MAX_ENTRIES = 100_000


class DexProtocol(str, Enum):
    RAYDIUM = "raydium"
    METEORA = "meteora"
    ORCA = "orca"
    PUMPSWAP = "pumpswap"
    PUMP_FUN = "pump-fun"
    BYREAL = "byreal"
    PANCAKESWAP = "pancakeswap"

class PoolKind(str, Enum):
    CPMM = "cpmm"
    CLMM = "clmm"
    DLMM = "dlmm"
    DYNAMIC_AMM = "dynamic_amm"
    DYNAMIC_BONDING_CURVE = "dynamic_bonding_curve"
    WHIRLPOOL = "whirlpool"


def meteora_dbc_fee_numerator(
    *,
    cliff_fee_numerator: int,
    fee_mode: int,
    activation_point: int,
    current_point: int,
    period_frequency: int,
    number_of_periods: int,
    reduction_factor: int,
    volatility_accumulator: int = 0,
    variable_fee_control: int = 0,
    bin_step: int = 0,
    max_volatility_accumulator: int = 0,
) -> int:
    """Resolve DBC's active fee numerator from pool and config account state."""

    if not 0 <= cliff_fee_numerator <= 990_000_000:
        raise ValueError("DBC cliff fee is invalid")
    if fee_mode == 2:
        fee_numerator = cliff_fee_numerator
    elif fee_mode in (0, 1):
        if number_of_periods == period_frequency == reduction_factor == 0:
            fee_numerator = cliff_fee_numerator
        elif period_frequency <= 0 or number_of_periods <= 0 or reduction_factor <= 0:
            raise ValueError("DBC fee scheduler is invalid")
        else:
            elapsed = max(0, current_point - activation_point)
            period = min(number_of_periods, elapsed // period_frequency)
            if fee_mode == 0:
                fee_numerator = max(0, cliff_fee_numerator - period * reduction_factor)
            else:
                q64 = 1 << 64
                factor = q64 - reduction_factor * q64 // 10_000
                result = q64
                exponent = period
                while exponent:
                    if exponent & 1:
                        result = result * factor >> 64
                    factor = factor * factor >> 64
                    exponent >>= 1
                fee_numerator = cliff_fee_numerator * result >> 64
    else:
        raise ValueError("DBC fee mode is unsupported")

    if variable_fee_control:
        volatility = min(
            volatility_accumulator,
            max_volatility_accumulator or volatility_accumulator,
        )
        volatility_step = volatility * bin_step
        variable_fee = _ceil_div(
            volatility_step * volatility_step * variable_fee_control,
            100_000_000_000,
        )
        fee_numerator = min(990_000_000, fee_numerator + variable_fee)
    return fee_numerator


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
    token_program: str | None = None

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
    fee_rate_numerator: int | None = None
    fee_rate_denominator: int = BASIS_POINTS

    def __post_init__(self) -> None:
        if not self.address:
            raise ValueError("pool address is required")
        if self.token_a.mint == self.token_b.mint:
            raise ValueError("pool tokens must be different")
        if self.fee_bps is not None and not 0 <= self.fee_bps < BASIS_POINTS:
            raise ValueError("pool fee must be between 0 and 9999 bps")
        if self.fee_rate_denominator <= 0 or (
            self.fee_rate_numerator is not None
            and not 0 <= self.fee_rate_numerator < self.fee_rate_denominator
        ):
            raise ValueError("pool fee fraction is invalid")
        if self.fee_tiers:
            thresholds = [tier.minimum_input for tier in self.fee_tiers]
            if thresholds != sorted(set(thresholds)):
                raise ValueError("pool fee tiers must have unique ascending input thresholds")
        if self.liquidity_usd is not None and self.liquidity_usd < 0:
            raise ValueError("pool liquidity cannot be negative")

    @cached_property
    def mints(self) -> frozenset[str]:
        return frozenset((self.token_a.mint, self.token_b.mint))

    def has_mint(self, mint: str) -> bool:
        return mint == self.token_a.mint or mint == self.token_b.mint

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
class RaydiumCpmmQuoteState:
    """Raydium CP-Swap's tradable reserves and exact fee inputs."""

    reserve_a: int
    reserve_b: int
    trade_fee_rate: int
    creator_fee_rate: int
    creator_fee_mode: int
    creator_fee_enabled: bool
    fee_denominator: int = 1_000_000

    def __post_init__(self) -> None:
        if self.reserve_a <= 0 or self.reserve_b <= 0:
            raise ValueError("Raydium CP-Swap tradable reserves must be positive")
        if self.fee_denominator <= 0:
            raise ValueError("Raydium CP-Swap fee denominator must be positive")
        if not 0 <= self.trade_fee_rate < self.fee_denominator:
            raise ValueError("Raydium CP-Swap trade fee rate is invalid")
        if not 0 <= self.creator_fee_rate < self.fee_denominator:
            raise ValueError("Raydium CP-Swap creator fee rate is invalid")
        if self.creator_fee_mode not in (0, 1, 2):
            raise ValueError("Raydium CP-Swap creator fee mode is invalid")


@dataclass(frozen=True)
class MeteoraDammV2CompoundingState:
    """Verified DAMM v2 pool reserves and fee inputs for one quote point.

    The state carries live inputs needed to resolve scheduled and dynamic fees;
    incomplete inputs must remain unquotable.
    """

    reserve_a: int | None
    reserve_b: int | None
    fee_numerator: int
    fee_denominator: int = 1_000_000_000
    fee_in_token_b: bool = True  # retained for compatibility with older callers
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
    sqrt_price_step_bps: int = 0
    scheduler_expiration_duration: int = 0
    init_sqrt_price_x64: int = 0
    current_sqrt_price_x64: int = 0
    liquidity: int = 0
    sqrt_min_price_x64: int = 0
    sqrt_max_price_x64: int = 0
    current_slot: int | None = None
    collect_fee_mode: int = 2
    reserve_layout_version: int | None = None

    def __post_init__(self) -> None:
        if self.collect_fee_mode == 2 and (
            self.reserve_a is None or self.reserve_b is None
            or self.reserve_a <= 0 or self.reserve_b <= 0
        ):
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
class BondingCurveState:
    """Pump-style curve reserves and remaining real token inventory."""

    virtual_token_reserves: int
    virtual_quote_reserves: int
    real_token_reserves: int
    complete: bool = False
    add_real_reserve: bool = False

    def __post_init__(self) -> None:
        if min(self.virtual_token_reserves, self.virtual_quote_reserves) <= 0:
            raise ValueError("bonding-curve virtual reserves must be positive")
        if self.real_token_reserves < 0:
            raise ValueError("bonding-curve real token reserve cannot be negative")


class BondingCurveQuoteAdapter:
    """Exact-input constant-product quote for verified Pump bonding curves."""

    def quote_exact_in(
        self, pool: PoolMetadata, state: PoolStateSnapshot, token_in: str, amount_in: int
    ) -> SwapQuote:
        if amount_in <= 0 or not pool.has_mint(token_in):
            raise ValueError("invalid bonding-curve swap input")
        curve = state.state
        if not isinstance(curve, BondingCurveState) or curve.complete:
            raise UnsupportedPoolState(f"curve {pool.address} is unavailable or graduated")
        components = (pool.metadata or {}).get("fee_components_bps")
        if not isinstance(components, Mapping) or not components:
            raise UnsupportedPoolState(f"bonding-curve fee schedule is unknown for {pool.address}")
        rates = tuple(int(rate) for rate in components.values())
        denominator = int((pool.metadata or {}).get("fee_denominator", BASIS_POINTS))
        if denominator <= 0 or any(rate < 0 for rate in rates) or sum(rates) >= denominator:
            raise UnsupportedPoolState(f"bonding-curve fee schedule is invalid for {pool.address}")
        token_in_base = token_in == pool.token_a.mint
        token_in_obj = pool.token(token_in)
        token_out = pool.other_token(token_in)
        transfer_in, transfer_in_bps, transfer_in_source = token_in_obj.transfer_fee_for(amount_in)
        net = amount_in - transfer_in
        vt = curve.virtual_token_reserves + (
            curve.real_token_reserves if curve.add_real_reserve else 0
        )
        vq = curve.virtual_quote_reserves
        if token_in_base:
            # Selling curve tokens: fee is withheld from the quote proceeds.
            gross_quote = vq * net // (vt + net)
            fee = sum(_ceil_div(gross_quote * rate, denominator) for rate in rates if rate)
            out_before_transfer = gross_quote - fee
            effective = net
            impact_spot_in, impact_spot_out = vt, vq
        else:
            # Buying: quote input includes the fee, so solve for net curve input.
            fee = sum(_ceil_div(net * rate, denominator) for rate in rates if rate)
            effective = net - fee
            if effective <= 0:
                raise ValueError("input is consumed by transfer and curve fees")
            out_before_transfer = vt * effective // (vq + effective)
            if out_before_transfer > curve.real_token_reserves:
                raise UnsupportedPoolState("requested buy exceeds remaining curve inventory")
            impact_spot_in, impact_spot_out = vq, vt
        if out_before_transfer <= 0:
            raise ValueError("curve output rounds to zero")
        transfer_out, transfer_out_bps, transfer_out_source = token_out.transfer_fee_for(
            out_before_transfer
        )
        amount_out = out_before_transfer - transfer_out
        spot = impact_spot_out / impact_spot_in
        execution = out_before_transfer / effective
        impact = max(0.0, (1.0 - execution / spot) * BASIS_POINTS)
        return SwapQuote(
            pool.address,
            pool.protocol,
            pool.kind,
            token_in,
            token_out.mint,
            amount_in,
            amount_out,
            out_before_transfer,
            fee,
            transfer_in,
            transfer_out,
            impact,
            state.slot,
            (sum(rates) * BASIS_POINTS // denominator),
            str((pool.metadata or {}).get("fee_source") or "verified-config"),
            transfer_in_bps,
            transfer_out_bps,
            transfer_in_source,
            transfer_out_source,
            state.observed_at,
            token_out.mint,
            tuple(
                (str(name), int(rate) * BASIS_POINTS // denominator)
                for name, rate in components.items()
            ),
        )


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
            or self.liquidity < 0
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
    # Meteora's variable fee can change after every crossed bin. When present,
    # this is the verified fee for this bin; None retains the legacy flat-pool
    # fee behavior used by synthetic fixtures.
    fee_bps: int | None = None

    def __post_init__(self) -> None:
        if (
            self.input_capacity <= 0
            or self.output_capacity <= 0
            or self.price_numerator <= 0
            or self.price_denominator <= 0
        ):
            raise ValueError("invalid liquidity bin")
        if self.fee_bps is not None and not 0 <= self.fee_bps < BASIS_POINTS:
            raise ValueError("bin fee must be between 0 and 9999 bps")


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
    protocol_fee_amount: int = 0
    creator_fee_amount: int = 0
    creator_fee_mint: str | None = None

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

    def swap_coefficients(
        self, pool: PoolMetadata, state: PoolStateSnapshot, token_in: str,
        *, now: object | None = None,
    ) -> tuple[float, float, float] | None:
        """Return A, B, C for q(a)=A*a/(B+C*a), or None when unsupported."""


@dataclass(frozen=True)
class MeteoraSdkQuoteState:
    """Raw, slot-bound account bundle passed to Meteora's official SDK bridge."""

    pool_data: bytes
    bin_arrays: tuple[tuple[int, int, bytes], ...]
    bitmap_extension: bytes | None
    mint_x_data: bytes
    mint_y_data: bytes
    mint_x_owner: str
    mint_y_owner: str
    epoch: int
    active_id: int


class MeteoraRustQuoteAdapter:
    """Exact-input adapter backed by Meteora's official Rust commons crate."""

    def __init__(self, quote_fn: Callable[..., Mapping[str, object]]) -> None:
        self.quote_fn = quote_fn

    def maximum_input(self, pool: PoolMetadata, state: PoolStateSnapshot, token_in: str) -> int:
        if not isinstance(state.state, MeteoraSdkQuoteState):
            raise UnsupportedPoolState("Meteora SDK account bundle is unavailable")
        sdk_state = state.state
        if not sdk_state.bin_arrays:
            raise UnsupportedPoolState("Meteora bin arrays are unavailable")
        result = self.quote_fn(
            pool=pool.address,
            amount_in=0,
            swap_for_y=token_in == pool.token_a.mint,
            timestamp=int(state.observed_at.timestamp()),
            slot=state.slot,
            epoch=sdk_state.epoch,
            lb_pair=sdk_state.pool_data,
            bin_arrays=tuple(item[2] for item in sdk_state.bin_arrays),
            bitmap_extension=sdk_state.bitmap_extension,
            mint_x=sdk_state.mint_x_data,
            mint_y=sdk_state.mint_y_data,
            mint_x_owner=sdk_state.mint_x_owner,
            mint_y_owner=sdk_state.mint_y_owner,
            find_max_input=True,
        )
        maximum_input = int(result["maximum_input"])
        if maximum_input <= 0:
            raise UnsupportedPoolState("Meteora has no executable bin depth")
        return maximum_input

    def quote_exact_in(
        self, pool: PoolMetadata, state: PoolStateSnapshot, token_in: str, amount_in: int
    ) -> SwapQuote:
        if not isinstance(state.state, MeteoraSdkQuoteState):
            raise UnsupportedPoolState("Meteora SDK account bundle is unavailable")
        sdk_state = state.state
        if not sdk_state.bin_arrays:
            raise UnsupportedPoolState("Meteora bin arrays are unavailable")
        swap_for_y = token_in == pool.token_a.mint
        result = self.quote_fn(
            pool=pool.address,
            amount_in=amount_in,
            swap_for_y=swap_for_y,
            timestamp=int(state.observed_at.timestamp()),
            slot=state.slot,
            epoch=sdk_state.epoch,
            lb_pair=sdk_state.pool_data,
            bin_arrays=tuple(item[2] for item in sdk_state.bin_arrays),
            bitmap_extension=sdk_state.bitmap_extension,
            mint_x=sdk_state.mint_x_data,
            mint_y=sdk_state.mint_y_data,
            mint_x_owner=sdk_state.mint_x_owner,
            mint_y_owner=sdk_state.mint_y_owner,
        )
        amount_out = int(result["amount_out"])
        fee = int(result["fee"])
        fee_on_input = bool(result.get("fee_on_input", True))
        output_token = pool.other_token(token_in)
        input_token = pool.token(token_in)
        input_transfer_fee, input_transfer_bps, input_transfer_source = (
            input_token.transfer_fee_for(amount_in)
        )
        # Invert the active Token-2022 output schedule to recover the SDK's
        # pre-transfer output so route legs can expose the transfer component.
        output_fee_cap = output_token.transfer_fee_maximum or 0
        output_fee_bps = output_token.transfer_fee_bps or 0
        if output_token.transfer_fee_config is not None:
            schedule = output_token.transfer_fee_config.active(output_token.transfer_fee_epoch or 0)
            output_fee_cap = schedule.maximum_fee
            output_fee_bps = schedule.basis_points
        if output_fee_bps >= BASIS_POINTS:
            raise UnsupportedPoolState("Token-2022 output fee leaves no transferable amount")
        fee_bound = _ceil_div(amount_out * output_fee_bps, BASIS_POINTS - output_fee_bps)
        low, high = amount_out, amount_out + max(output_fee_cap, fee_bound) + 2
        while high - low > 1:
            mid = (low + high) // 2
            if mid - output_token.transfer_fee_for(mid)[0] >= amount_out:
                high = mid
            else:
                low = mid
        amount_before_transfer = high if amount_out else 0
        output_transfer_fee = amount_before_transfer - amount_out
        _, output_transfer_bps, output_transfer_source = output_token.transfer_fee_for(
            amount_before_transfer
        )
        active_price = None
        for _, index, raw in sdk_state.bin_arrays:
            if index != sdk_state.active_id // 70:
                continue
            bin_offset = sdk_state.active_id - index * 70
            start = 56 + bin_offset * 144
            q64 = int.from_bytes(raw[start + 16 : start + 32], "little")
            if q64 > 0:
                active_price = q64 / (1 << 64)
            break
        if active_price is not None and not swap_for_y:
            active_price = 1.0 / active_price
        execution_input = amount_in - input_transfer_fee - (fee if fee_on_input else 0)
        execution_price = amount_before_transfer / max(1, execution_input)
        impact = (
            max(0.0, (1.0 - execution_price / active_price) * BASIS_POINTS) if active_price else 0.0
        )
        return SwapQuote(
            pool.address,
            pool.protocol,
            pool.kind,
            token_in,
            output_token.mint,
            amount_in,
            amount_out,
            amount_before_transfer,
            fee,
            input_transfer_fee,
            output_transfer_fee,
            impact,
            state.slot,
            None,
            "meteora-sdk",
            input_transfer_bps,
            output_transfer_bps,
            input_transfer_source,
            output_transfer_source,
            state.observed_at,
            pool_fee_mint=token_in if fee_on_input else output_token.mint,
            protocol_fee_amount=int(result.get("protocol_fee", 0)),
        )


def _utc(timestamp: object) -> pd.Timestamp:
    if (
        isinstance(timestamp, pd.Timestamp)
        and timestamp.tzinfo is not None
        and timestamp.tz == timezone.utc
    ):
        return timestamp
    value = pd.Timestamp(timestamp)
    if value.tzinfo is None:
        return value.tz_localize("UTC")
    return value.tz_convert("UTC")


def _fee_amount(amount: int, fee_bps: int) -> int:
    return amount * fee_bps // BASIS_POINTS


def _has_zero_transfer_fees(pool: PoolMetadata) -> bool:
    return all(
        token.transfer_fee_known
        and token.transfer_fee_bps == 0
        and token.transfer_fee_config is None
        for token in (pool.token_a, pool.token_b)
    )


class ConstantProductQuoteAdapter:
    """Exact-input CPMM quoting for Raydium/PumpSwap-style reserves.

    This adapter only accepts an explicit ``ConstantProductState``.  It does
    not infer reserves from a price, midpoint, ticker, or liquidity estimate.
    """

    def swap_coefficients(
        self, pool: PoolMetadata, state: PoolStateSnapshot, token_in: str,
        *, now: object | None = None,
    ) -> tuple[float, float, float] | None:
        if (pool.kind != PoolKind.CPMM or not isinstance(state.state, ConstantProductState)
                or pool.fee_tiers or not pool.has_mint(token_in)
                or not _has_zero_transfer_fees(pool)):
            return None
        try:
            fee_bps, _ = pool.fee_for_input(1)
        except UnsupportedPoolState:
            return None
        fee_factor = 1.0 - fee_bps / BASIS_POINTS
        if token_in == pool.token_a.mint:
            reserve_in, reserve_out = state.state.reserve_a, state.state.reserve_b
        else:
            reserve_in, reserve_out = state.state.reserve_b, state.state.reserve_a
        return reserve_out * fee_factor, reserve_in, fee_factor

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
        if not pool.has_mint(token_in):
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


class RaydiumCpmmQuoteAdapter:
    """Exact-input quote math matching Raydium CP-Swap's current program."""

    def swap_coefficients(
        self,
        pool: PoolMetadata,
        state: PoolStateSnapshot,
        token_in: str,
        *,
        now: object | None = None,
    ) -> tuple[float, float, float] | None:
        del now
        if (
            pool.protocol != DexProtocol.RAYDIUM
            or pool.kind != PoolKind.CPMM
            or not isinstance(state.state, RaydiumCpmmQuoteState)
            or not pool.has_mint(token_in)
            or not _has_zero_transfer_fees(pool)
        ):
            return None
        quote_state = state.state
        zero_for_one = token_in == pool.token_a.mint
        creator_fee_on_input = (
            quote_state.creator_fee_enabled
            and (
                quote_state.creator_fee_mode == 0
                or (quote_state.creator_fee_mode == 1 and zero_for_one)
                or (quote_state.creator_fee_mode == 2 and not zero_for_one)
            )
        )
        creator_rate = quote_state.creator_fee_rate if quote_state.creator_fee_enabled else 0
        trade_factor = 1.0 - quote_state.trade_fee_rate / quote_state.fee_denominator
        if creator_fee_on_input:
            input_factor = 1.0 - (
                quote_state.trade_fee_rate + creator_rate
            ) / quote_state.fee_denominator
            output_factor = 1.0
        else:
            input_factor = trade_factor
            output_factor = 1.0 - creator_rate / quote_state.fee_denominator
        reserve_in, reserve_out = (
            (quote_state.reserve_a, quote_state.reserve_b)
            if zero_for_one
            else (quote_state.reserve_b, quote_state.reserve_a)
        )
        return (
            reserve_out * input_factor * output_factor,
            reserve_in,
            input_factor,
        )

    def quote_exact_in(
        self,
        pool: PoolMetadata,
        state: PoolStateSnapshot,
        token_in: str,
        amount_in: int,
    ) -> SwapQuote:
        if amount_in <= 0:
            raise ValueError("swap input must be positive")
        quote_state = state.state
        if not isinstance(quote_state, RaydiumCpmmQuoteState):
            raise UnsupportedPoolState(
                f"pool {pool.address} does not contain Raydium CP-Swap state"
            )
        if pool.protocol != DexProtocol.RAYDIUM or pool.kind != PoolKind.CPMM:
            raise UnsupportedPoolState(f"pool {pool.address} is not a Raydium CP-Swap pool")
        if not pool.has_mint(token_in):
            raise ValueError(f"mint {token_in} is not present in pool {pool.address}")

        zero_for_one = token_in == pool.token_a.mint
        reserve_in, reserve_out = (
            (quote_state.reserve_a, quote_state.reserve_b)
            if zero_for_one
            else (quote_state.reserve_b, quote_state.reserve_a)
        )
        token_in_meta = pool.token(token_in)
        token_out = pool.other_token(token_in)
        input_transfer_fee, input_transfer_bps, input_transfer_source = (
            token_in_meta.transfer_fee_for(amount_in)
        )
        after_transfer = amount_in - input_transfer_fee
        if after_transfer <= 0:
            raise ValueError("swap input is consumed by the token transfer fee")

        creator_rate = quote_state.creator_fee_rate if quote_state.creator_fee_enabled else 0
        creator_fee_on_input = (
            quote_state.creator_fee_enabled
            and (
                quote_state.creator_fee_mode == 0
                or (quote_state.creator_fee_mode == 1 and zero_for_one)
                or (quote_state.creator_fee_mode == 2 and not zero_for_one)
            )
        )
        denominator = quote_state.fee_denominator
        if creator_fee_on_input:
            combined_rate = quote_state.trade_fee_rate + creator_rate
            total_input_fee = (
                _ceil_div(after_transfer * combined_rate, denominator)
                if combined_rate
                else 0
            )
            creator_fee_amount = (
                total_input_fee * creator_rate // combined_rate
                if combined_rate
                else 0
            )
            trade_fee_amount = total_input_fee - creator_fee_amount
            effective_input = after_transfer - total_input_fee
        else:
            trade_fee_amount = _ceil_div(
                after_transfer * quote_state.trade_fee_rate, denominator
            ) if quote_state.trade_fee_rate else 0
            effective_input = after_transfer - trade_fee_amount
            creator_fee_amount = 0
        if effective_input <= 0:
            raise ValueError("swap input is consumed by Raydium pool fees")

        curve_output = reserve_out * effective_input // (reserve_in + effective_input)
        if curve_output <= 0:
            raise ValueError("swap output rounds to zero")
        if not creator_fee_on_input and creator_rate:
            creator_fee_amount = _ceil_div(curve_output * creator_rate, denominator)
        amount_before_transfer_fee = curve_output - (
            0 if creator_fee_on_input else creator_fee_amount
        )
        if amount_before_transfer_fee <= 0:
            raise ValueError("Raydium creator fee consumes the swap output")
        output_transfer_fee, output_transfer_bps, output_transfer_source = (
            token_out.transfer_fee_for(amount_before_transfer_fee)
        )
        amount_out = amount_before_transfer_fee - output_transfer_fee
        spot_price = reserve_out / reserve_in
        execution_price = curve_output / effective_input
        price_impact_bps = max(
            0.0, (1.0 - execution_price / spot_price) * BASIS_POINTS
        )
        trade_fee_bps = int(round(quote_state.trade_fee_rate * BASIS_POINTS / denominator))
        creator_fee_bps = int(round(creator_rate * BASIS_POINTS / denominator))
        return SwapQuote(
            pool_address=pool.address,
            protocol=pool.protocol,
            pool_kind=pool.kind,
            token_in=token_in,
            token_out=token_out.mint,
            amount_in=amount_in,
            amount_out=amount_out,
            amount_out_before_transfer_fee=amount_before_transfer_fee,
            pool_fee_amount=(
                trade_fee_amount + creator_fee_amount
                if creator_fee_on_input
                else trade_fee_amount
            ),
            input_transfer_fee=input_transfer_fee,
            output_transfer_fee=output_transfer_fee,
            price_impact_bps=price_impact_bps,
            slot=state.slot,
            pool_fee_bps=trade_fee_bps + creator_fee_bps,
            pool_fee_source=str((pool.metadata or {}).get("fee_source") or "raydium-amm-config"),
            transfer_fee_in_bps=input_transfer_bps,
            transfer_fee_out_bps=output_transfer_bps,
            transfer_fee_in_source=input_transfer_source,
            transfer_fee_out_source=output_transfer_source,
            state_observed_at=state.observed_at,
            pool_fee_mint=token_in,
            pool_fee_components_bps=tuple(
                (name, rate)
                for name, rate in (("trade", trade_fee_bps), ("creator", creator_fee_bps))
                if rate
            ),
            creator_fee_amount=creator_fee_amount,
            creator_fee_mint=token_in if creator_fee_on_input else token_out.mint,
        )


class MeteoraDammV2QuoteAdapter:
    """Quote DAMM v2 pools using their compounding or concentrated invariant."""

    def swap_coefficients(
        self, pool: PoolMetadata, state: PoolStateSnapshot, token_in: str,
        *, now: object | None = None,
    ) -> tuple[float, float, float] | None:
        if (pool.protocol != DexProtocol.METEORA or pool.kind != PoolKind.DYNAMIC_AMM
                or not isinstance(state.state, MeteoraDammV2CompoundingState)
                or not pool.has_mint(token_in) or not _has_zero_transfer_fees(pool)):
            return None
        s = state.state
        current_point = (int((_utc(now) if now is not None else state.observed_at).timestamp())
                         if s.activation_type == 1 else
                         (s.current_slot if s.current_slot is not None else state.slot))
        try:
            fee = meteora_damm_v2_fee_numerator(s, current_point) / s.fee_denominator
        except UnsupportedPoolState:
            return None
        if not 0 <= fee < 1:
            return None
        token_a_to_b = token_in == pool.token_a.mint
        if s.collect_fee_mode in (0, 1):
            if s.liquidity <= 0 or s.current_sqrt_price_x64 <= 0:
                return None
            # Within the active price range, concentrated liquidity is exactly
            # constant product with virtual reserves x=L/sqrt(p), y=L*sqrt(p).
            q64 = 1 << 64
            virtual_a = s.liquidity * q64 / s.current_sqrt_price_x64
            virtual_b = s.liquidity * s.current_sqrt_price_x64 / q64
            reserve_in, reserve_out = (
                (virtual_a, virtual_b) if token_a_to_b else (virtual_b, virtual_a)
            )
        elif s.collect_fee_mode == 2:
            if s.reserve_a is None or s.reserve_b is None:
                return None
            reserve_in, reserve_out = ((s.reserve_a, s.reserve_b) if token_a_to_b
                                       else (s.reserve_b, s.reserve_a))
        else:
            return None
        fee_on_input = s.collect_fee_mode != 0 and not token_a_to_b
        curve_factor = 1.0 - fee if fee_on_input else 1.0
        output_factor = 1.0 if fee_on_input else 1.0 - fee
        return reserve_out * curve_factor * output_factor, reserve_in, curve_factor

    def fee_free_marginal_rate(
        self, pool: PoolMetadata, state: PoolStateSnapshot, token_in: str,
    ) -> float | None:
        """Conservative fee-free spot bound for supported DAMM v2 curves."""
        if (pool.protocol != DexProtocol.METEORA or pool.kind != PoolKind.DYNAMIC_AMM
                or not isinstance(state.state, MeteoraDammV2CompoundingState)
                or not pool.has_mint(token_in)):
            return None
        s = state.state
        a_to_b = token_in == pool.token_a.mint
        if s.collect_fee_mode in (0, 1):
            if s.liquidity <= 0 or s.current_sqrt_price_x64 <= 0:
                return None
            q64 = 1 << 64
            # Exact spot ratio from the protocol's active sqrt price. Use a
            # nextafter-up bound so float rounding cannot reject a route.
            rate = ((s.current_sqrt_price_x64 / q64) ** 2
                    if a_to_b else (q64 / s.current_sqrt_price_x64) ** 2)
        elif s.collect_fee_mode == 2:
            if s.reserve_a is None or s.reserve_b is None:
                return None
            rin, rout = ((s.reserve_a, s.reserve_b) if a_to_b
                         else (s.reserve_b, s.reserve_a))
            if rin <= 0 or rout <= 0:
                return None
            rate = rout / rin
        else:
            return None
        return math.nextafter(rate, math.inf) if math.isfinite(rate) and rate > 0 else None

    def maximum_input(
        self, pool: PoolMetadata, state: PoolStateSnapshot, token_in: str,
    ) -> int:
        if (not isinstance(state.state, MeteoraDammV2CompoundingState)
                or not pool.has_mint(token_in)):
            return 0
        s = state.state
        if s.collect_fee_mode == 2:
            if s.reserve_a is None or s.reserve_b is None:
                return 0
            return s.reserve_a if token_in == pool.token_a.mint else s.reserve_b
        if s.collect_fee_mode not in (0, 1) or s.liquidity <= 0:
            return 0
        sqrt_price = s.current_sqrt_price_x64
        sqrt_bound = s.sqrt_min_price_x64 if token_in == pool.token_a.mint else s.sqrt_max_price_x64
        if sqrt_price <= 0 or sqrt_bound <= 0:
            return 0
        curve_capacity = (
            _damm_delta_a(sqrt_bound, sqrt_price, s.liquidity, round_up=True)
            if token_in == pool.token_a.mint
            else _damm_delta_b(sqrt_price, sqrt_bound, s.liquidity, round_up=True)
        )
        # Return a conservative gross cap. Input fees are collected only for
        # token B -> A in OnlyB mode; exact quote validation still enforces it.
        if s.collect_fee_mode == 1 and token_in == pool.token_b.mint:
            fee = s.fee_numerator
            if fee >= s.fee_denominator:
                return 0
            curve_capacity = curve_capacity * s.fee_denominator // (s.fee_denominator - fee)
        return curve_capacity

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
        if not pool.has_mint(token_in):
            raise ValueError(f"mint {token_in} is not present in pool {pool.address}")

        s = state.state
        current_point = (
            int((_utc(now) if now is not None else state.observed_at).timestamp())
            if s.activation_type == 1
            else (s.current_slot if s.current_slot is not None else state.slot)
        )
        fee_numerator = meteora_damm_v2_fee_numerator(s, current_point)
        token_a_to_b = token_in == pool.token_a.mint
        token_out = pool.other_token(token_in)
        input_token = pool.token(token_in)
        input_fee, input_bps, input_source = input_token.transfer_fee_for(amount_in)
        net_input = amount_in - input_fee
        if s.collect_fee_mode not in (0, 1, 2):
            raise UnsupportedPoolState("unsupported DAMM v2 fee collection mode")
        fees_on_input = s.collect_fee_mode != 0 and token_a_to_b is False
        fee = (
            (net_input * fee_numerator + s.fee_denominator - 1) // s.fee_denominator
            if fees_on_input
            else 0
        )
        curve_input = net_input - fee
        if curve_input <= 0:
            raise ValueError("swap input is consumed by DAMM v2 fees")
        if s.collect_fee_mode in (0, 1):
            if (s.liquidity <= 0 or s.current_sqrt_price_x64 <= 0
                    or s.sqrt_min_price_x64 <= 0 or s.sqrt_max_price_x64 <= 0):
                raise UnsupportedPoolState("DAMM v2 concentrated liquidity bounds unavailable")
            gross_out = _damm_concentrated_exact_in(
                s.current_sqrt_price_x64, s.liquidity,
                s.sqrt_min_price_x64, s.sqrt_max_price_x64,
                curve_input, token_a_to_b,
            )
        else:
            if s.reserve_a is None or s.reserve_b is None:
                raise UnsupportedPoolState(
                    "DAMM v2 compounding reserves are not tracked by this pool layout"
                )
            reserve_in, reserve_out = (
                (s.reserve_a, s.reserve_b) if token_a_to_b
                else (s.reserve_b, s.reserve_a)
            )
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
            (1.0 - (raw_out / curve_input) / (
                ((s.reserve_b / s.reserve_a) if token_a_to_b else (s.reserve_a / s.reserve_b))
                if s.collect_fee_mode == 2 else
                ((s.current_sqrt_price_x64 / 2**64) ** 2 if token_a_to_b
                 else 1 / ((s.current_sqrt_price_x64 / 2**64) ** 2))
            )) * BASIS_POINTS,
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


def _damm_delta_a(
    lower_sqrt: int, upper_sqrt: int, liquidity: int, *, round_up: bool,
) -> int:
    if lower_sqrt <= 0 or upper_sqrt < lower_sqrt or liquidity <= 0:
        raise ValueError("invalid DAMM v2 concentrated liquidity state")
    numerator = liquidity * (upper_sqrt - lower_sqrt)
    denominator = lower_sqrt * upper_sqrt
    return (numerator + denominator - 1) // denominator if round_up else numerator // denominator


def _damm_delta_b(
    lower_sqrt: int, upper_sqrt: int, liquidity: int, *, round_up: bool,
) -> int:
    if lower_sqrt <= 0 or upper_sqrt < lower_sqrt or liquidity <= 0:
        raise ValueError("invalid DAMM v2 concentrated liquidity state")
    numerator = liquidity * (upper_sqrt - lower_sqrt)
    denominator = 1 << 128
    return (numerator + denominator - 1) // denominator if round_up else numerator // denominator


def _damm_concentrated_exact_in(
    sqrt_price: int,
    liquidity: int,
    sqrt_min: int,
    sqrt_max: int,
    amount_in: int,
    a_to_b: bool,
) -> int:
    """Meteora concentrated-handler exact-in output, with range checks."""
    if amount_in <= 0 or liquidity <= 0 or sqrt_price <= 0:
        raise ValueError("invalid DAMM v2 concentrated swap input")
    if a_to_b:
        # sqrt' = L*sqrt / (L + amount*sqrt), rounded up.
        numerator = liquidity * sqrt_price
        denominator = liquidity + amount_in * sqrt_price
        next_sqrt = (numerator + denominator - 1) // denominator
        if next_sqrt < sqrt_min:
            raise ValueError("DAMM v2 swap exceeds the lower price boundary")
        return _damm_delta_b(next_sqrt, sqrt_price, liquidity, round_up=False)
    next_sqrt = sqrt_price + (amount_in << 128) // liquidity
    if next_sqrt > sqrt_max:
        raise ValueError("DAMM v2 swap exceeds the upper price boundary")
    return _damm_delta_a(sqrt_price, next_sqrt, liquidity, round_up=False)


def meteora_damm_v2_fee_numerator(
    state: MeteoraDammV2CompoundingState, current_point: int | None
) -> int:
    """Resolve DAMM v2 base, dynamic, and version-capped fees from live state."""

    fee_numerator = state.fee_numerator
    if state.base_fee_mode in (0, 1):
        schedule_values = (
            state.fee_period_frequency,
            state.fee_number_of_periods,
            state.fee_reduction_factor,
        )
        if any(schedule_values) and any(value <= 0 for value in schedule_values):
            raise UnsupportedPoolState("DAMM v2 time scheduler parameters are incomplete")
        period = 0
        if any(schedule_values):
            if current_point is None:
                raise UnsupportedPoolState("DAMM v2 current slot is unavailable")
            period = (
                state.fee_number_of_periods
                if current_point < state.activation_point
                else min(
                    state.fee_number_of_periods,
                    (current_point - state.activation_point) // state.fee_period_frequency,
                )
            )
        if state.base_fee_mode == 0:
            if (
                state.fee_reduction_factor * state.fee_number_of_periods
                > state.fee_numerator
            ):
                raise UnsupportedPoolState("DAMM v2 linear time scheduler underflows its fee")
            fee_numerator = state.fee_numerator - period * state.fee_reduction_factor
        else:
            if not 0 <= state.fee_reduction_factor < 10_000:
                raise UnsupportedPoolState("DAMM v2 exponential time scheduler is invalid")
            q64 = 1 << 64
            factor = q64 - state.fee_reduction_factor * q64 // 10_000
            result = q64
            exponent = int(period)
            while exponent:
                if exponent & 1:
                    result = result * factor >> 64
                factor = factor * factor >> 64
                exponent >>= 1
            fee_numerator = state.fee_numerator * result >> 64
        fee_numerator = max(0, fee_numerator)
    elif state.base_fee_mode in (3, 4):
        if (
            current_point is None
            or state.sqrt_price_step_bps <= 0
            or state.scheduler_expiration_duration <= 0
            or state.fee_number_of_periods <= 0
            or state.init_sqrt_price_x64 <= 0
            or state.current_sqrt_price_x64 <= 0
        ):
            raise UnsupportedPoolState("DAMM v2 market cap scheduler state is unavailable")
        expired_at = state.activation_point + state.scheduler_expiration_duration
        if current_point > expired_at or current_point < state.activation_point:
            period = state.fee_number_of_periods
        elif state.current_sqrt_price_x64 <= state.init_sqrt_price_x64:
            period = 0
        else:
            period = (
                (state.current_sqrt_price_x64 - state.init_sqrt_price_x64)
                * 10_000
                // state.init_sqrt_price_x64
                // state.sqrt_price_step_bps
            )
            period = min(state.fee_number_of_periods, period)
        if state.base_fee_mode == 3:
            if state.fee_reduction_factor * state.fee_number_of_periods > state.fee_numerator:
                raise UnsupportedPoolState("DAMM v2 linear market cap scheduler underflows its fee")
            fee_numerator = state.fee_numerator - period * state.fee_reduction_factor
        else:
            if not 0 <= state.fee_reduction_factor < 10_000:
                raise UnsupportedPoolState("DAMM v2 exponential market cap scheduler is invalid")
            q64 = 1 << 64
            factor = q64 - state.fee_reduction_factor * q64 // 10_000
            result = q64
            exponent = int(period)
            while exponent:
                if exponent & 1:
                    result = result * factor >> 64
                factor = factor * factor >> 64
                exponent >>= 1
            fee_numerator = state.fee_numerator * result >> 64
        fee_numerator = max(0, fee_numerator)
    elif state.base_fee_mode != 2:
        raise UnsupportedPoolState("DAMM v2 base fee mode is unsupported")

    if state.variable_fee_control:
        volatility = min(
            state.volatility_accumulator,
            state.max_volatility_accumulator or state.volatility_accumulator,
        )
        volatility_step = volatility * state.bin_step
        fee_numerator += _ceil_div(
            volatility_step * volatility_step * state.variable_fee_control,
            100_000_000_000,
        )
    return min(state.maximum_fee_numerator, fee_numerator)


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
        if not pool.has_mint(token_in):
            raise ValueError(f"mint {token_in} is not present in pool {pool.address}")

        curve_state = state.state
        current_point = (
            state.slot
            if curve_state.activation_type == 0
            else int((_utc(now) if now is not None else state.observed_at).timestamp())
        )
        fee_numerator = meteora_dbc_fee_numerator(
            cliff_fee_numerator=curve_state.fee_numerator,
            fee_mode=curve_state.fee_mode,
            activation_point=curve_state.activation_point,
            current_point=current_point,
            period_frequency=curve_state.fee_period_frequency,
            number_of_periods=curve_state.fee_number_of_periods,
            reduction_factor=curve_state.fee_reduction_factor,
            volatility_accumulator=curve_state.volatility_accumulator,
            variable_fee_control=curve_state.variable_fee_control,
            bin_step=curve_state.bin_step,
            max_volatility_accumulator=curve_state.max_volatility_accumulator,
        )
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

    def swap_coefficients(
        self, pool: PoolMetadata, state: PoolStateSnapshot, token_in: str,
        *, now: object | None = None,
    ) -> tuple[float, float, float] | None:
        if (pool.kind != PoolKind.CPMM or not isinstance(state.state, ConstantProductState)
                or not pool.has_mint(token_in) or not _has_zero_transfer_fees(pool)):
            return None
        try:
            components, total_bps = self._component_rates_and_total(pool)
        except UnsupportedPoolState:
            return None
        fee_rate = total_bps / BASIS_POINTS
        if not 0 <= fee_rate < 1:
            return None
        token_a_in = token_in == pool.token_a.mint
        quote_reserve = state.state.reserve_b + state.state.virtual_quote_reserves
        if quote_reserve <= 0:
            return None
        if token_a_in:
            # PumpSwap charges these components from the output token.
            reserve_in, reserve_out = state.state.reserve_a, quote_reserve
            input_factor, output_factor = 1.0, 1.0 - fee_rate
        else:
            # Input side is divided by (1 + total fee), before exact rounding.
            reserve_in, reserve_out = quote_reserve, state.state.reserve_a
            input_factor, output_factor = 1.0 / (1.0 + fee_rate), 1.0
        return reserve_out * input_factor * output_factor, reserve_in, input_factor

    @staticmethod
    def _component_rates(pool: PoolMetadata) -> tuple[tuple[str, int], ...]:
        return PumpSwapQuoteAdapter._component_rates_and_total(pool)[0]

    @staticmethod
    def _component_rates_and_total(
        pool: PoolMetadata,
    ) -> tuple[tuple[tuple[str, int], ...], int]:
        metadata = pool.metadata or {}
        raw = metadata.get("fee_components_bps")
        if not isinstance(raw, Mapping):
            raise UnsupportedPoolState(f"pool fee is unknown for PumpSwap pool {pool.address}")
        cached = metadata.get("_parsed_fee_components_bps")
        if isinstance(cached, tuple) and len(cached) == 3 and cached[0] is raw:
            return cached[1], cached[2]
        components = PumpSwapQuoteAdapter._parse_component_rates(
            tuple((str(name), str(rate)) for name, rate in raw.items()),
            pool.address,
        )
        total_bps = sum(rate for _, rate in components)
        # Pool metadata is rebuilt when fee inputs change. Keep the parsed
        # components and their total alongside that immutable snapshot so each
        # quote avoids reparsing and resumming the same fee schedule.
        if isinstance(metadata, dict):
            metadata["_parsed_fee_components_bps"] = (raw, components, total_bps)
        return components, total_bps

    @staticmethod
    @lru_cache(maxsize=100_000)
    def _parse_component_rates(
        signature: tuple[tuple[str, str], ...], pool_address: str
    ) -> tuple[tuple[str, int], ...]:
        components = tuple((name, int(rate)) for name, rate in signature)
        if not components or any(not 0 <= rate < BASIS_POINTS for _, rate in components):
            raise UnsupportedPoolState(f"PumpSwap fee components are invalid for {pool_address}")
        return components

    @staticmethod
    def _fee_on(amount: int, components: tuple[tuple[str, int], ...]) -> int:
        total = 0
        for _, rate in components:
            if rate:
                total += _ceil_div(amount * rate, BASIS_POINTS)
        return total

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
        if pool.kind != PoolKind.CPMM or not pool.has_mint(token_in):
            raise UnsupportedPoolState(f"pool {pool.address} is not a supported PumpSwap pool")

        reserves = state.state
        quote_reserve = reserves.reserve_b + reserves.virtual_quote_reserves
        if quote_reserve <= 0:
            raise UnsupportedPoolState(
                f"PumpSwap effective quote reserve is invalid for {pool.address}"
            )
        components, total_bps = self._component_rates_and_total(pool)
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
    _U64_MAX = (1 << 64) - 1

    def quote_exact_in(
        self,
        pool: PoolMetadata,
        state: PoolStateSnapshot,
        token_in: str,
        amount_in: int,
    ) -> SwapQuote:
        if amount_in <= 0 or amount_in > self._U64_MAX:
            raise ValueError("swap input must fit in a positive Solana token amount")
        if not isinstance(state.state, ConcentratedLiquidityState):
            raise UnsupportedPoolState(
                f"pool {pool.address} does not contain concentrated-liquidity ranges"
            )
        if not pool.has_mint(token_in):
            raise ValueError(f"mint {token_in} is not present in pool {pool.address}")
        if pool.kind not in {PoolKind.CLMM, PoolKind.WHIRLPOOL}:
            raise ValueError("concentrated adapter requires a CLMM or Whirlpool pool")

        input_token = pool.token(token_in)
        input_transfer_fee, input_transfer_bps, input_transfer_source = (
            input_token.transfer_fee_for(amount_in)
        )
        after_transfer = amount_in - input_transfer_fee
        pool_fee_bps, pool_fee_source = pool.fee_for_input(after_transfer)
        fee_denominator = pool.fee_rate_denominator
        fee_numerator = (
            pool.fee_rate_numerator
            if pool.fee_rate_numerator is not None
            else round(pool_fee_bps * fee_denominator / BASIS_POINTS)
        )
        if fee_numerator >= fee_denominator:
            raise UnsupportedPoolState(f"pool fee is invalid for {pool.address}")
        gross_remaining = after_transfer
        pool_fee_amount = 0
        if gross_remaining <= 0:
            raise ValueError("swap input is consumed by transfer/pool fees")

        zero_for_one = token_in == pool.token_a.mint
        current = state.state.sqrt_price_x64
        output_before_fee = 0
        first_price = (
            current * current / (self._Q64 * self._Q64)
            if zero_for_one
            else (self._Q64 * self._Q64) / (current * current)
        )
        for segment in self._segments_for_walk(state.state.segments, current, zero_for_one):
            if zero_for_one:
                if not segment.lower_sqrt_price_x64 < current <= segment.upper_sqrt_price_x64:
                    continue
            elif not segment.lower_sqrt_price_x64 <= current < segment.upper_sqrt_price_x64:
                continue
            if segment.liquidity == 0:
                raise ValueError("concentrated-liquidity depth ends at an empty range")
            target = segment.lower_sqrt_price_x64 if zero_for_one else segment.upper_sqrt_price_x64
            if zero_for_one:
                capacity = _ceil_div(
                    segment.liquidity * (current - target) * self._Q64,
                    current * target,
                )
                output_capacity = segment.liquidity * (current - target) // self._Q64
            else:
                capacity = _ceil_div(
                    segment.liquidity * (target - current), self._Q64
                )
                output_capacity = (
                    segment.liquidity * (target - current) * self._Q64
                    // (target * current)
                )
            if capacity <= 0 or output_capacity <= 0 or segment.liquidity <= 0:
                continue
            net_available = (
                gross_remaining * (fee_denominator - fee_numerator) // fee_denominator
            )
            reaches_target = net_available >= capacity
            if reaches_target:
                net_consumed = capacity
                fee = _ceil_div(
                    net_consumed * fee_numerator,
                    fee_denominator - fee_numerator,
                )
                gross_consumed = net_consumed + fee
                if gross_consumed > gross_remaining:
                    reaches_target = False
            if not reaches_target:
                net_consumed = net_available
                gross_consumed = gross_remaining
                fee = gross_consumed - net_consumed
            if net_consumed <= 0:
                raise ValueError("swap input rounds to zero after pool fee")
            if zero_for_one:
                output = (
                    segment.liquidity
                    * (current - target)
                    // self._Q64
                    if reaches_target
                    else self._amount1_from_amount0(segment.liquidity, current, net_consumed)
                )
            else:
                output = (
                    output_capacity
                    if reaches_target
                    else self._amount0_from_amount1(segment.liquidity, current, net_consumed)
                )
            output = min(output, output_capacity)
            if output <= 0:
                raise ValueError("concentrated-liquidity output rounds to zero")
            output_before_fee += output
            pool_fee_amount += fee
            gross_remaining -= gross_consumed
            current = (
                target
                if reaches_target
                else self._next_price(segment.liquidity, current, net_consumed, zero_for_one)
            )
            if not reaches_target or gross_remaining == 0:
                break
        if gross_remaining:
            raise ValueError("concentrated-liquidity state has insufficient range")
        if output_before_fee <= 0:
            raise ValueError("concentrated-liquidity state has no active range")
        if output_before_fee > self._U64_MAX:
            raise ValueError("swap output exceeds the Solana token amount range")
        output_token = pool.other_token(token_in)
        output_transfer_fee, output_transfer_bps, output_transfer_source = (
            output_token.transfer_fee_for(output_before_fee)
        )
        effective_input = after_transfer - pool_fee_amount
        execution_price = output_before_fee / effective_input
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

    def maximum_input(
        self, pool: PoolMetadata, state: PoolStateSnapshot, token_in: str
    ) -> int:
        """Return the gross input depth represented by the loaded tick ranges."""

        if not isinstance(state.state, ConcentratedLiquidityState) or not pool.has_mint(token_in):
            return 0
        fee_bps, _ = pool.fee_for_input(1)
        denominator = pool.fee_rate_denominator
        numerator = (
            pool.fee_rate_numerator
            if pool.fee_rate_numerator is not None
            else round(fee_bps * denominator / BASIS_POINTS)
        )
        if numerator >= denominator:
            return 0
        zero_for_one = token_in == pool.token_a.mint
        current = state.state.sqrt_price_x64
        depth = 0
        for segment in self._segments_for_walk(state.state.segments, current, zero_for_one):
            if zero_for_one:
                if not segment.lower_sqrt_price_x64 < current <= segment.upper_sqrt_price_x64:
                    continue
                target = segment.lower_sqrt_price_x64
                net_capacity = _ceil_div(
                    segment.liquidity
                    * (current - target)
                    * self._Q64,
                    current * target,
                )
            else:
                if not segment.lower_sqrt_price_x64 <= current < segment.upper_sqrt_price_x64:
                    continue
                target = segment.upper_sqrt_price_x64
                net_capacity = _ceil_div(
                    segment.liquidity * (target - current), self._Q64
                )
            if segment.liquidity <= 0 or net_capacity <= 0:
                break
            depth += net_capacity + _ceil_div(
                net_capacity * numerator, denominator - numerator
            )
            current = target
        if depth <= 0:
            return 0
        input_token = pool.token(token_in)
        try:
            input_token.transfer_fee_for(0)
        except UnsupportedPoolState:
            return 0
        if input_token.transfer_fee_config is not None:
            schedule = input_token.transfer_fee_config.active(
                input_token.transfer_fee_epoch or 0
            )
            transfer_bps = schedule.basis_points
            transfer_cap = schedule.maximum_fee
        else:
            transfer_bps = input_token.transfer_fee_bps or 0
            transfer_cap = input_token.transfer_fee_maximum
        if transfer_bps == 0:
            return min(depth, self._U64_MAX)
        if transfer_bps >= BASIS_POINTS:
            if transfer_cap is None:
                return 0
            return min(depth + transfer_cap, self._U64_MAX)
        high = _ceil_div(depth * BASIS_POINTS, BASIS_POINTS - transfer_bps) + 1
        low = depth
        while low < high:
            midpoint = (low + high + 1) // 2
            transfer_fee, _, _ = input_token.transfer_fee_for(midpoint)
            if midpoint - transfer_fee <= depth:
                low = midpoint
            else:
                high = midpoint - 1
        return min(low, self._U64_MAX)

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
        if not pool.has_mint(token_in):
            raise ValueError(f"mint {token_in} is not present in pool {pool.address}")
        input_token = pool.token(token_in)
        input_transfer_fee, input_transfer_bps, input_transfer_source = (
            input_token.transfer_fee_for(amount_in)
        )
        after_transfer = amount_in - input_transfer_fee
        bins = state.state.a_to_b if token_in == pool.token_a.mint else state.state.b_to_a
        # Meteora updates its volatility accumulator while crossing bins, so
        # callers that supply per-bin verified fees must have fees applied at
        # each step. A flat fee is only used when no bin carries fee state.
        per_bin_fees = any(item.fee_bps is not None for item in bins)
        if per_bin_fees and any(item.fee_bps is None for item in bins):
            raise UnsupportedPoolState("DLMM bin fee state is incomplete")
        if per_bin_fees:
            pool_fee_bps, pool_fee_source = 0, "meteora-dlmm-bin-state"
            remaining = after_transfer
        else:
            pool_fee_bps, pool_fee_source = pool.fee_for_input(after_transfer)
            pool_fee_amount = _fee_amount(after_transfer, pool_fee_bps)
            remaining = after_transfer - pool_fee_amount
        if per_bin_fees:
            pool_fee_amount = 0
        output_before_fee = 0
        first_price: float | None = None
        for bin_state in bins:
            if remaining <= 0:
                break
            fee_bps = bin_state.fee_bps if per_bin_fees else 0
            if per_bin_fees:
                # Bin inventory is net of swap fees. Bound input by both sides
                # of the bin; the output bound uses floor rounding for output.
                max_net_for_output = max(
                    0,
                    _ceil_div(
                        (bin_state.output_capacity + 1) * bin_state.price_denominator,
                        bin_state.price_numerator,
                    )
                    - 1,
                )
                net_capacity = min(bin_state.input_capacity, max_net_for_output)
                gross_capacity = _ceil_div(
                    net_capacity * BASIS_POINTS,
                    BASIS_POINTS - fee_bps,
                )
                gross_used = min(remaining, gross_capacity)
                fee = _ceil_div(gross_used * fee_bps, BASIS_POINTS) if fee_bps else 0
                net_used = gross_used - fee
                if net_used > net_capacity:
                    # At a bin boundary the SDK computes the exact gross input
                    # for the remaining inventory, rather than overcharging.
                    net_used = net_capacity
                    gross_used = _ceil_div(net_used * BASIS_POINTS, BASIS_POINTS - fee_bps)
                    fee = gross_used - net_used
                pool_fee_amount += fee
                remaining -= gross_used
                consumed = net_used
            else:
                consumed = min(remaining, bin_state.input_capacity)
                remaining -= consumed
            if first_price is None:
                first_price = bin_state.price_numerator / bin_state.price_denominator
            if not per_bin_fees:
                consumed = min(consumed, bin_state.input_capacity)
            output = min(
                bin_state.output_capacity,
                consumed * bin_state.price_numerator // bin_state.price_denominator,
            )
            if output <= 0:
                continue
            output_before_fee += output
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
        self._pool_addresses_by_mint: dict[str, tuple[str, ...]] = {}

    def replace_snapshot(
        self,
        markets: Iterable[PoolMarket],
        *,
        mint_index: Mapping[str, tuple[str, ...]] | None = None,
    ) -> None:
        """Install one immutable pool-state view, optionally reusing its topology index."""
        pools = {market.metadata.address: market for market in markets}
        self._pools = pools
        if mint_index is None:
            addresses_by_mint: dict[str, list[str]] = {}
            for market in pools.values():
                for mint in market.metadata.mints:
                    addresses_by_mint.setdefault(mint, []).append(market.metadata.address)
            self._pool_addresses_by_mint = {
                mint: tuple(addresses) for mint, addresses in addresses_by_mint.items()
            }
        else:
            self._pool_addresses_by_mint = dict(mint_index)

    def upsert(self, market: PoolMarket) -> bool:
        if market.metadata.address != market.metadata.address.strip():
            raise ValueError("pool address cannot contain surrounding whitespace")
        previous = self._pools.get(market.metadata.address)
        if previous is not None and market.state.slot < previous.state.slot:
            return False
        self._pools[market.metadata.address] = market
        # Mutable registries are used during discovery. Rebuild the small topology
        # index only when pool membership or token identities change.
        if previous is None or previous.metadata.mints != market.metadata.mints:
            addresses_by_mint: dict[str, list[str]] = {}
            for pool in self._pools.values():
                for mint in pool.metadata.mints:
                    addresses_by_mint.setdefault(mint, []).append(pool.metadata.address)
            self._pool_addresses_by_mint = {
                mint: tuple(addresses) for mint, addresses in addresses_by_mint.items()
            }
        return True

    def get(self, address: str) -> PoolMarket:
        market = self._pools.get(address)
        if market is None:
            raise KeyError(f"unknown DEX pool {address}")
        return market

    def markets(self) -> tuple[PoolMarket, ...]:
        return tuple(self._pools.values())

    def markets_for_mint(self, mint: str) -> tuple[PoolMarket, ...]:
        return tuple(
            self._pools[address]
            for address in self._pool_addresses_by_mint.get(mint, ())
            if address in self._pools
        )


@dataclass(frozen=True)
class SwapRoute:
    """An ordered sequence of pool addresses beginning and ending at mints."""

    start_mint: str
    end_mint: str
    pool_addresses: tuple[str, ...]
    candidate_pools: tuple[tuple[str, ...], ...] | None = None

    def __post_init__(self) -> None:
        if not self.start_mint or not self.end_mint:
            raise ValueError("route start and end mints are required")
        if not self.pool_addresses:
            raise ValueError("a route requires at least one pool")
        if self.candidate_pools is not None and (
            len(self.candidate_pools) != len(self.pool_addresses)
            or any(not candidates for candidates in self.candidate_pools)
        ):
            raise ValueError("route candidate pools must provide every route leg")


@dataclass(frozen=True)
class RouteTemplate:
    """A mint path whose legs retain every available candidate pool."""

    mints: tuple[str, ...]
    candidate_pools: tuple[tuple[str, ...], ...]

    def __post_init__(self) -> None:
        if len(self.mints) < 3 or self.mints[0] != self.mints[-1]:
            raise ValueError("a route template must be a closed cycle of at least two legs")
        if len(self.candidate_pools) != len(self.mints) - 1 or any(not leg for leg in self.candidate_pools):
            raise ValueError("each template leg requires candidate pools")

    @property
    def start_mint(self) -> str:
        return self.mints[0]


def _route_mint_path(registry: DexPoolRegistry, route: SwapRoute) -> tuple[str, ...]:
    mints = [route.start_mint]
    current = route.start_mint
    for address in route.pool_addresses:
        current = registry.get(address).metadata.other_token(current).mint
        mints.append(current)
    return tuple(mints)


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
    sol_price_usd: float | None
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
        if (
            self.sol_price_usd is not None
            and (not math.isfinite(self.sol_price_usd) or self.sol_price_usd <= 0)
        ) or not self.source:
            raise ValueError("network fee estimate has an invalid SOL price or source")
        object.__setattr__(self, "observed_at", _utc(self.observed_at))

    @property
    def lamports(self) -> int:
        return self.base_fee_lamports + self.priority_fee_lamports

    @property
    def usd(self) -> float | None:
        if self.sol_price_usd is None:
            return None
        return self.lamports / 1_000_000_000 * self.sol_price_usd


@dataclass(frozen=True)
class RouteOptimizationResult:
    """Sample and candidate quotes evaluated within the route's quote depth."""

    best_quote: RouteQuote | None
    sample_quotes: tuple[RouteQuote, ...]
    maximum_input: int
    evaluated_inputs: tuple[int, ...]
    unavailable_reason: str | None = None
    candidate_quotes: tuple[RouteQuote, ...] = ()
    method: str = "numerical"
    fallback_reason: str | None = None


def maximum_quoteable_input(
    evaluator: RouteEvaluator,
    route: SwapRoute,
    *,
    minimum_input: int,
    maximum_input: int,
    sample_inputs: Iterable[int] = (),
    now: object | None = None,
    probe_callback: Callable[[int, bool, float, float, str | None], None] | None = None,
    checkpoint: Callable[[], None] | None = None,
) -> int:
    """Find the largest input the complete route can quote from current state.

    The supplied upper bound is usually the first pool's loaded depth. A later
    route leg can be shallower, so validate the whole route and binary-search
    its actual depth. A few logarithmic probes handle small-input rounding that
    can make the minimum fail even though a larger input is quoteable.
    """

    if minimum_input <= 0:
        raise ValueError("minimum route input must be positive")
    if maximum_input < minimum_input:
        return 0

    def quoteable(amount: int) -> bool:
        if checkpoint is not None:
            checkpoint()
        if probe_callback is None:
            try:
                evaluator.quote(route, amount, now=now, checkpoint=checkpoint)
            except (KeyError, ValueError):
                return False
            return True

        started = perf_counter()
        cpu_started = thread_time()
        is_quoteable = False
        error: str | None = None
        try:
            evaluator.quote(route, amount, now=now, checkpoint=checkpoint)
            is_quoteable = True
        except (KeyError, ValueError) as exc:
            error = f"{type(exc).__name__}: {exc}"
        finally:
            probe_callback(
                amount,
                is_quoteable,
                (perf_counter() - started) * 1000.0,
                (thread_time() - cpu_started) * 1000.0,
                error,
            )
        return is_quoteable

    if quoteable(maximum_input):
        return maximum_input

    lower = 0
    probes = {amount for amount in sample_inputs if minimum_input <= amount < maximum_input}
    probes.add(minimum_input)
    steps = 16
    if maximum_input > minimum_input:
        ratio = (maximum_input / minimum_input) ** (1.0 / steps)
        probes.update(
            round(minimum_input * ratio**index)
            for index in range(1, steps)
        )
    for amount in sorted(probes):
        if quoteable(amount):
            lower = max(lower, amount)
    if lower == 0:
        return 0

    low, high = lower, maximum_input
    while low < high:
        midpoint = (low + high + 1) // 2
        if quoteable(midpoint):
            low = midpoint
        else:
            high = midpoint - 1
    return low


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
    checkpoint: Callable[[], None] | None = None,
) -> RouteOptimizationResult:
    """Find the best route input, using a closed form for flat-fee CPMM routes.

    Unsupported or piecewise curves use a range-scaled logarithmic search,
    followed by a few local refinements. Explicit fee-tier boundaries are
    evaluated on both sides because a fee step can move the optimum abruptly.
    """

    if route.candidate_pools is not None:
        template = RouteTemplate(
            _route_mint_path(evaluator.registry, route), route.candidate_pools
        )
        return optimize_route_template(
            evaluator, template, minimum_input=minimum_input,
            maximum_input=maximum_input, sample_inputs=sample_inputs,
            costs=costs, now=now, score=score, checkpoint=checkpoint,
        )
    if minimum_input <= 0 or maximum_input < minimum_input:
        raise ValueError("invalid route optimization input bounds")
    scorer = score or (lambda quote: float(quote.net_profit))
    sample_values = tuple(sample_inputs)
    candidates: set[int] = {minimum_input, maximum_input}
    if maximum_input > minimum_input:
        # Keep roughly 20% multiplicative spacing, so narrowing the allowed
        # trade range proportionally reduces the number of coarse quotes.
        steps = min(64, max(1, math.ceil(math.log(maximum_input / minimum_input) / math.log(1.2))))
        ratio = (maximum_input / minimum_input) ** (1.0 / steps)
        candidates.update(
            min(maximum_input, max(minimum_input, round(minimum_input * ratio**i)))
            for i in range(steps + 1)
        )
    candidates.update(
        amount for amount in sample_values if minimum_input <= amount <= maximum_input
    )
    boundaries = set(fee_tier_boundaries)
    # Several fee tiers on the same downstream leg (or on multiple downstream
    # legs with the same prefix) ask for the same prefix output probes. Keep
    # those route-level results for this optimization pass; the evaluator's
    # per-leg cache avoids adapter math, while this avoids walking the prefix
    # and rebuilding its RouteQuote each time.
    prefix_output_cache: dict[tuple[tuple[str, ...], int], int | None] = {}

    def prefix_output(prefix: SwapRoute, amount: int) -> int | None:
        if checkpoint is not None:
            checkpoint()
        key = (prefix.pool_addresses, amount)
        if key not in prefix_output_cache:
            try:
                prefix_output_cache[key] = evaluator.quote(
                    prefix, amount, now=now, checkpoint=checkpoint
                ).amount_out
            except (KeyError, ValueError):
                prefix_output_cache[key] = None
        return prefix_output_cache[key]

    current_mint = route.start_mint
    for leg_index, pool_address in enumerate(route.pool_addresses):
        if checkpoint is not None:
            checkpoint()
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
            max_prefix_output = prefix_output(prefix, maximum_input)
            if max_prefix_output is None or max_prefix_output < tier.minimum_input:
                continue
            low, high = minimum_input, maximum_input
            while low < high:
                midpoint = (low + high) // 2
                output = prefix_output(prefix, midpoint)
                output = output if output is not None else 0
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
                if checkpoint is not None:
                    checkpoint()
                quotes[amount] = evaluator.quote(
                    route, amount, now=now, costs=costs, checkpoint=checkpoint
                )
            except (KeyError, ValueError):
                return None
        return quotes[amount]

    # Compose adapter-provided exact-form swap models. Unsupported pool types,
    # size-tiered fees, and token transfer fees retain the numerical fallback.
    coefficients: tuple[float, float, float] | None = (1.0, 1.0, 0.0)
    coefficient_fallback_reason: str | None = None
    current_mint = route.start_mint
    for address in route.pool_addresses:
        if checkpoint is not None:
            checkpoint()
        market = evaluator.registry.get(address)
        coefficient_fn = getattr(market.adapter, "swap_coefficients", None)
        local = coefficient_fn(market.metadata, market.state, current_mint, now=now) if callable(coefficient_fn) else None
        if local is None:
            coefficients = None
            if not callable(coefficient_fn):
                detail = "adapter has no swap_coefficients method"
            elif market.metadata.fee_tiers:
                detail = "pool has size-based fee tiers"
            elif not _has_zero_transfer_fees(market.metadata):
                detail = "token transfer fees are nonzero or unknown"
            else:
                detail = "adapter cannot represent this pool state analytically"
            coefficient_fallback_reason = (
                f"{market.metadata.protocol.value}/{market.metadata.kind.value} "
                f"pool {address}: {detail}"
            )
            break
        a, b, c = coefficients
        local_a, local_b, local_c = local
        coefficients = (
            local_a * a,
            local_b * b,
            local_b * c + local_c * a,
        )
        current_mint = market.metadata.other_token(current_mint).mint
    if coefficients is not None:
        a, b, c = coefficients
        if c > 0:
            optimum = (math.sqrt(a * b) - b) / c
            optimum = min(maximum_input, max(minimum_input, optimum))
            analytic_candidates = {
                min(maximum_input, max(minimum_input, int(math.floor(optimum)) + offset))
                for offset in range(-2, 4)
            }
            candidates = analytic_candidates | {
                amount for amount in sample_values if minimum_input <= amount <= maximum_input
            }
            for amount in sorted(candidates):
                evaluate(amount)
            valid_samples = tuple(
                quotes[amount] for amount in sorted(set(sample_values)) if amount in quotes
            )
            if not quotes:
                return RouteOptimizationResult(
                    None, valid_samples, maximum_input, (),
                    "no candidate size could be quoted from current pool state", (),
                    "analytical", None,
                )
            best_amount = max(quotes, key=lambda amount: (scorer(quotes[amount]), amount))
            return RouteOptimizationResult(
                quotes[best_amount], valid_samples, maximum_input,
                tuple(sorted(quotes)), None,
                tuple(quotes[amount] for amount in sorted(quotes)), "analytical", None,
            )

    for amount in sorted(candidates):
        evaluate(amount)

    for _ in range(3):
        viable = sorted(quotes)
        if not viable:
            break
        best_input = max(viable, key=lambda amount: (scorer(quotes[amount]), amount))
        index = viable.index(best_input)
        low = viable[index - 1] if index else minimum_input
        high = viable[index + 1] if index + 1 < len(viable) else maximum_input
        if high - low <= 2:
            break
        refinement = {
            low + (high - low) * step // 8 for step in range(1, 8)
        } - set(quotes)
        if not refinement:
            break
        candidates.update(refinement)
        for amount in sorted(refinement):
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
            (),
            "numerical",
            coefficient_fallback_reason,
        )
    best_amount = max(quotes, key=lambda amount: (scorer(quotes[amount]), amount))
    return RouteOptimizationResult(
        quotes[best_amount],
        valid_samples,
        maximum_input,
        tuple(sorted(quotes)),
        None,
        tuple(quotes[amount] for amount in sorted(quotes)),
        "numerical",
        coefficient_fallback_reason,
    )


class RouteEvaluator:
    """Compose exact-input pool quotes into complete executable routes."""

    def __init__(
        self,
        registry: DexPoolRegistry,
        *,
        max_state_age: pd.Timedelta = pd.Timedelta(seconds=5),
        max_slot_skew: int | None = None,
    ) -> None:
        if max_state_age <= pd.Timedelta(0):
            raise ValueError("max_state_age must be positive")
        if max_slot_skew is not None and max_slot_skew < 0:
            raise ValueError("maximum route slot skew cannot be negative")
        self.registry = registry
        self.max_state_age = max_state_age
        self.max_slot_skew = max_slot_skew
        self.quote_call_count = 0
        self.quote_adapter_ms: dict[str, float] = {}
        self.quote_leg_cache_hits = 0
        self.quote_leg_cache_misses = 0
        self._leg_quote_cache: OrderedDict[
            tuple[str, str, int, int], tuple[PoolMarket, SwapQuote]
        ] = OrderedDict()
        self._marginal_rate_cache: dict[tuple[str, str, int, bool], float | None] = {}

    def marginal_exchange_rate(
        self, pool_address: str, token_in: str, *, now: object | None = None,
        fee_free_damm: bool = False,
    ) -> float | None:
        """Return the fee-aware zero-size rate, cached for this snapshot."""
        market = self.registry.get(pool_address)
        key = (pool_address, token_in, id(market.state), fee_free_damm)
        if key not in self._marginal_rate_cache:
            if fee_free_damm and isinstance(market.adapter, MeteoraDammV2QuoteAdapter):
                rate = market.adapter.fee_free_marginal_rate(
                    market.metadata, market.state, token_in
                )
            else:
                coefficient_fn = getattr(market.adapter, "swap_coefficients", None)
                coefficients = (
                    coefficient_fn(market.metadata, market.state, token_in, now=now)
                    if callable(coefficient_fn) else None
                )
                rate = (
                    coefficients[0] / coefficients[1]
                    if coefficients is not None and coefficients[1] > 0 else None
                )
            if rate is None:
                rate = self._fee_free_spot_rate(market, token_in)
            self._marginal_rate_cache[key] = (
                rate if rate is not None and math.isfinite(rate) and rate > 0 else None
            )
        return self._marginal_rate_cache[key]

    @staticmethod
    def _fee_free_spot_rate(market: PoolMarket, token_in: str) -> float | None:
        """Return a conservative, fee-free upper bound for supported quote states."""
        pool = market.metadata
        state = market.state.state
        token_a_in = token_in == pool.token_a.mint
        if not pool.has_mint(token_in):
            return None
        if isinstance(state, ConstantProductState):
            reserve_a = state.reserve_a
            reserve_b = state.reserve_b
            if isinstance(market.adapter, PumpSwapQuoteAdapter):
                reserve_b += state.virtual_quote_reserves
            reserve_in, reserve_out = (
                (reserve_a, reserve_b) if token_a_in else (reserve_b, reserve_a)
            )
            return reserve_out / reserve_in if reserve_in > 0 else None
        if isinstance(state, RaydiumCpmmQuoteState):
            reserve_in, reserve_out = (
                (state.reserve_a, state.reserve_b)
                if token_a_in else (state.reserve_b, state.reserve_a)
            )
            return reserve_out / reserve_in if reserve_in > 0 else None
        if isinstance(state, BondingCurveState):
            if state.complete:
                return None
            token_reserve = state.virtual_token_reserves + (
                state.real_token_reserves if state.add_real_reserve else 0
            )
            reserve_in, reserve_out = (
                (token_reserve, state.virtual_quote_reserves)
                if token_a_in
                else (state.virtual_quote_reserves, token_reserve)
            )
            return reserve_out / reserve_in if reserve_in > 0 else None
        if isinstance(state, (ConcentratedLiquidityState, DynamicBondingCurveState)):
            q64 = 1 << 64
            sqrt_price = state.sqrt_price_x64 / q64
            if sqrt_price <= 0:
                return None
            price = sqrt_price * sqrt_price
            return price if token_a_in else 1.0 / price
        if isinstance(state, MeteoraDammV2CompoundingState):
            return market.adapter.fee_free_marginal_rate(
                pool, market.state, token_in
            )
        if isinstance(state, BinLiquidityState):
            bins = state.a_to_b if token_a_in else state.b_to_a
            first = next(
                (item for item in bins if item.input_capacity > 0 and item.output_capacity > 0),
                None,
            )
            return (
                first.price_numerator / first.price_denominator if first is not None else None
            )
        if isinstance(state, MeteoraSdkQuoteState):
            active_price = None
            for _, index, raw in state.bin_arrays:
                if index != state.active_id // 70:
                    continue
                bin_offset = state.active_id - index * 70
                start = 56 + bin_offset * 144
                if start + 32 > len(raw):
                    return None
                q64 = int.from_bytes(raw[start + 16 : start + 32], "little")
                if q64 > 0:
                    active_price = q64 / (1 << 64)
                break
            if active_price is None:
                return None
            return active_price if token_a_in else 1.0 / active_price
        return None

    def quote(
        self,
        route: SwapRoute,
        amount_in: int,
        *,
        now: object | None = None,
        costs: RouteCostModel | None = None,
        checkpoint: Callable[[], None] | None = None,
    ) -> RouteQuote:
        if route.candidate_pools is not None:
            template = RouteTemplate(_route_mint_path(self.registry, route), route.candidate_pools)
            return self.quote_template(
                template, amount_in, now=now, costs=costs, checkpoint=checkpoint
            )
        self.quote_call_count += 1
        if amount_in <= 0:
            raise ValueError("route input must be positive")
        timestamp = _utc(now if now is not None else pd.Timestamp.now(tz="UTC"))
        current_mint = route.start_mint
        current_amount = amount_in
        legs: list[SwapQuote] = []
        for pool_address in route.pool_addresses:
            if checkpoint is not None:
                checkpoint()
            market = self.registry.get(pool_address)
            if not market.metadata.active:
                raise ValueError(f"pool {pool_address} is inactive")
            age = timestamp - market.state.observed_at
            if age < pd.Timedelta(0) or age > self.max_state_age:
                raise StalePoolState(f"pool {pool_address} state is {age.total_seconds():.3f}s old")
            cache_key = (
                pool_address,
                current_mint,
                current_amount,
                timestamp.value,
            )
            cached = self._leg_quote_cache.get(cache_key)
            if cached is not None and cached[0] is market:
                self.quote_leg_cache_hits += 1
                self._leg_quote_cache.move_to_end(cache_key)
                leg = cached[1]
            else:
                self.quote_leg_cache_misses += 1
                quote_started = perf_counter()
                try:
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
                finally:
                    self.quote_adapter_ms[pool_address] = (
                        self.quote_adapter_ms.get(pool_address, 0.0)
                        + (perf_counter() - quote_started) * 1000.0
                    )
                self._leg_quote_cache[cache_key] = (market, leg)
                self._leg_quote_cache.move_to_end(cache_key)
                if len(self._leg_quote_cache) > ROUTE_LEG_QUOTE_CACHE_MAX_ENTRIES:
                    self._leg_quote_cache.popitem(last=False)
            legs.append(leg)
            current_mint = leg.token_out
            current_amount = leg.amount_out
        if current_mint != route.end_mint:
            raise ValueError(f"route ends at {current_mint}, expected {route.end_mint}")
        slots = [leg.slot for leg in legs if leg.slot > 0]
        if (
            self.max_slot_skew is not None
            and slots
            and max(slots) - min(slots) > self.max_slot_skew
        ):
            raise StalePoolState("route pool states are too far apart in slot height")
        route_costs = costs or RouteCostModel()
        return RouteQuote(
            route,
            amount_in,
            current_amount,
            max(0, current_amount - route_costs.total),
            tuple(legs),
            route_costs,
        )

    def quote_template(
        self, template: RouteTemplate, amount_in: int, *, now: object | None = None,
        costs: RouteCostModel | None = None,
        checkpoint: Callable[[], None] | None = None,
    ) -> RouteQuote:
        """Evaluate a template, selecting each leg's best exact quote at this size.

        Greedy composition is valid for a simple mint path with independent pool
        state. Repeated mint pairs need constrained exhaustive search because a
        pool selected at an earlier occurrence cannot be reused.
        """
        pairs = list(zip(template.mints, template.mints[1:]))
        def exhaustive() -> RouteQuote:
            quotes: list[RouteQuote] = []
            def visit(index: int, amount: int, chosen: tuple[str, ...]) -> None:
                if checkpoint is not None:
                    checkpoint()
                if index == len(pairs):
                    route = SwapRoute(template.start_mint, template.start_mint, chosen)
                    quotes.append(self.quote(
                        route, amount_in, now=now, costs=costs, checkpoint=checkpoint
                    ))
                    return
                for address in template.candidate_pools[index]:
                    if checkpoint is not None:
                        checkpoint()
                    if address in chosen:
                        continue
                    try:
                        market = self.registry.get(address)
                        leg = self._quote_leg(market, pairs[index][0], amount, now)
                    except (KeyError, ValueError):
                        continue
                    visit(index + 1, leg.amount_out, chosen + (address,))
            visit(0, amount_in, ())
            if not quotes:
                raise ValueError("no executable pool assignment for route template")
            return max(quotes, key=lambda q: (q.net_profit, q.amount_out))
        if len(set(pairs)) != len(pairs):
            return exhaustive()
        current_amount = amount_in
        selected: list[str] = []
        selected_legs: list[SwapQuote] = []
        for index, (mint_in, _mint_out) in enumerate(pairs):
            if checkpoint is not None:
                checkpoint()
            choices: list[tuple[SwapQuote, str]] = []
            for address in template.candidate_pools[index]:
                if checkpoint is not None:
                    checkpoint()
                try:
                    market = self.registry.get(address)
                    if address in selected:
                        continue
                    quote = self._quote_leg(market, mint_in, current_amount, now)
                    choices.append((quote, address))
                except (KeyError, ValueError):
                    continue
            if not choices:
                # A previous locally best output may cross a downstream depth
                # boundary. Search alternatives before declaring the template dead.
                return exhaustive()
            quote, address = max(
                choices, key=lambda choice: (choice[0].amount_out, choice[1])
            )
            selected.append(address)
            selected_legs.append(quote)
            current_amount = quote.amount_out

        # The selected quotes already contain the exact leg results needed to
        # build this route. Re-running quote() here walked every leg and the
        # quote cache a second time for every template input size.
        route = SwapRoute(template.start_mint, template.mints[-1], tuple(selected))
        if selected_legs[-1].token_out != route.end_mint:
            raise ValueError(
                f"route ends at {selected_legs[-1].token_out}, expected {route.end_mint}"
            )
        slots = [leg.slot for leg in selected_legs if leg.slot > 0]
        if (
            self.max_slot_skew is not None
            and slots
            and max(slots) - min(slots) > self.max_slot_skew
        ):
            raise StalePoolState("route pool states are too far apart in slot height")
        route_costs = costs or RouteCostModel()
        self.quote_call_count += 1
        return RouteQuote(
            route,
            amount_in,
            current_amount,
            max(0, current_amount - route_costs.total),
            tuple(selected_legs),
            route_costs,
        )

    def _quote_leg(self, market: PoolMarket, token_in: str, amount: int, now: object | None) -> SwapQuote:
        timestamp = _utc(now if now is not None else pd.Timestamp.now(tz="UTC"))
        if not market.metadata.active:
            raise ValueError(f"pool {market.metadata.address} is inactive")
        age = timestamp - market.state.observed_at
        if age < pd.Timedelta(0) or age > self.max_state_age:
            raise StalePoolState(f"pool {market.metadata.address} state is stale")
        cache_key = (market.metadata.address, token_in, amount, timestamp.value)
        cached = self._leg_quote_cache.get(cache_key)
        if cached is not None and cached[0] is market:
            self.quote_leg_cache_hits += 1
            self._leg_quote_cache.move_to_end(cache_key)
            return cached[1]
        self.quote_leg_cache_misses += 1
        self.quote_call_count += 1
        quote_started = perf_counter()
        if isinstance(market.adapter, (DynamicBondingCurveQuoteAdapter, MeteoraDammV2QuoteAdapter)):
            quote = market.adapter.quote_exact_in(market.metadata, market.state, token_in, amount, now=timestamp)
        else:
            quote = market.adapter.quote_exact_in(market.metadata, market.state, token_in, amount)
        self.quote_adapter_ms[market.metadata.address] = (
            self.quote_adapter_ms.get(market.metadata.address, 0.0)
            + (perf_counter() - quote_started) * 1000.0
        )
        self._leg_quote_cache[cache_key] = (market, quote)
        self._leg_quote_cache.move_to_end(cache_key)
        if len(self._leg_quote_cache) > ROUTE_LEG_QUOTE_CACHE_MAX_ENTRIES:
            self._leg_quote_cache.popitem(last=False)
        return quote


def optimize_route_template(
    evaluator: RouteEvaluator, template: RouteTemplate, *, minimum_input: int,
    maximum_input: int, sample_inputs: Iterable[int] = (),
    costs: RouteCostModel = RouteCostModel(), now: object | None = None,
    score: Callable[[RouteQuote], float] | None = None,
    checkpoint: Callable[[], None] | None = None,
) -> RouteOptimizationResult:
    """Optimize a template by selecting its pool assignment independently per size."""
    if minimum_input <= 0 or maximum_input < minimum_input:
        raise ValueError("invalid route optimization input bounds")
    scorer = score or (lambda quote: float(quote.net_profit))
    samples = tuple(sample_inputs)
    # Candidate templates multiply quote work by the pool alternatives on each
    # leg. Use wider logarithmic spacing than concrete routes; wallet sample
    # sizes and both interval boundaries are still evaluated exactly below.
    steps = min(32, max(1, math.ceil(math.log(maximum_input / minimum_input) / math.log(1.5)))) if maximum_input > minimum_input else 1
    values = {minimum_input, maximum_input, *(x for x in samples if minimum_input <= x <= maximum_input)}
    if maximum_input > minimum_input:
        ratio = (maximum_input / minimum_input) ** (1.0 / steps)
        values.update(round(minimum_input * ratio**i) for i in range(steps + 1))
    quotes: dict[int, RouteQuote] = {}
    for amount in sorted(values):
        if checkpoint is not None:
            checkpoint()
        try:
            quotes[amount] = evaluator.quote_template(
                template, amount, now=now, costs=costs, checkpoint=checkpoint
            )
        except (KeyError, ValueError):
            continue
    if not quotes:
        return RouteOptimizationResult(None, (), maximum_input, tuple(sorted(values)), "no candidate size could be quoted")
    best = max(quotes, key=lambda value: (scorer(quotes[value]), value))
    sample_quotes = tuple(quotes[x] for x in sorted(set(samples)) if x in quotes)
    return RouteOptimizationResult(quotes[best], sample_quotes, maximum_input, tuple(sorted(quotes)), None,
                                   tuple(quotes[x] for x in sorted(quotes)), "template-numerical")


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


def route_templates(registry: DexPoolRegistry, start_mint: str, *, max_hops: int = 4) -> tuple[RouteTemplate, ...]:
    """Collapse pool-level cycles sharing the same directed mint sequence."""
    groups: dict[tuple[str, ...], list[tuple[str, ...]]] = {}
    for route in find_cycles(registry, start_mint, max_hops=max_hops):
        mints = [start_mint]
        current = start_mint
        for address in route.pool_addresses:
            current = registry.get(address).metadata.other_token(current).mint
            mints.append(current)
        key = tuple(mints)
        legs = groups.setdefault(key, [tuple() for _ in route.pool_addresses])
        for index, address in enumerate(route.pool_addresses):
            legs[index] = tuple(sorted(set(legs[index]) | {address}))
    return tuple(RouteTemplate(mints, tuple(legs)) for mints, legs in groups.items())


def template_pool_index(templates: Iterable[RouteTemplate]) -> dict[str, tuple[int, ...]]:
    """Build a reverse pool-to-template index; result positions are deduplicated."""
    index: dict[str, list[int]] = {}
    for template_index, template in enumerate(templates):
        for address in {address for leg in template.candidate_pools for address in leg}:
            index.setdefault(address, []).append(template_index)
    return {address: tuple(indices) for address, indices in index.items()}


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
