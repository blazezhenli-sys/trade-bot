"""Read-only Solana DEX market discovery and monitoring.

This module intentionally models a DEX pool as a market-data observation, not
as a synthetic CEX bid/ask.  GeckoTerminal supplies broad free pool discovery
and quote-asset metadata. Filtered ``programSubscribe`` and dynamic
``accountSubscribe`` watchers use Solana's public WebSocket endpoint to decode
native pool ratios without requiring a wallet or a paid RPC provider.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import math
import threading
import time
import urllib.request
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from decimal import ROUND_DOWN, Decimal, localcontext
from email.utils import parsedate_to_datetime
from threading import Lock, RLock
from typing import Any, Awaitable, Callable, Iterable, Mapping
from urllib.error import HTTPError

import pandas as pd

from .dex import (
    BondingCurveQuoteAdapter,
    BondingCurveState,
    ConcentratedLiquidityQuoteAdapter,
    ConcentratedLiquiditySegment,
    ConcentratedLiquidityState,
    ConstantProductQuoteAdapter,
    ConstantProductState,
    DexPoolRegistry,
    DexProtocol,
    DynamicBondingCurveQuoteAdapter,
    DynamicBondingCurveState,
    MeteoraDammV2CompoundingState,
    MeteoraDammV2QuoteAdapter,
    MeteoraRustQuoteAdapter,
    MeteoraSdkQuoteState,
    NetworkFeeEstimate,
    PoolKind,
    PoolMarket,
    PoolMetadata,
    PoolStateSnapshot,
    PumpSwapQuoteAdapter,
    RouteCostModel,
    RouteEvaluator,
    SolanaToken,
    TokenTransferFeeConfig,
    UnsupportedPoolState,
    find_cycles,
    maximum_quoteable_input,
    meteora_damm_v2_fee_numerator,
    meteora_dbc_fee_numerator,
    optimize_route,
)
from .meteora_dlmm_bridge import quote_exact_in as meteora_sdk_quote_exact_in
from .solana_dex import (
    PUMP_FEES_PROGRAM_ID,
    PUMP_PROGRAM_ID,
    PUMPSWAP_FEE_CONFIG,
    TOKEN_2022_PROGRAM_ID,
    PumpSwapDiscovery,
    PumpSwapFeeConfig,
    RaydiumCpmmDiscovery,
    SolanaAccount,
    SolanaRpcClient,
    SolanaRpcError,
    _base58_decode,
    find_program_address,
    parse_pumpswap_fee_config,
    parse_token_2022_transfer_fee_config,
)

SOLANA_RPC_HTTP = "https://api.mainnet-beta.solana.com"
SOLANA_RPC_WEBSOCKET = "wss://api.mainnet-beta.solana.com"
SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
WRAPPED_SOL_MINT = "So11111111111111111111111111111111111111112"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDC_INPUT_AMOUNTS = (10_000_000, 100_000_000, 1_000_000_000)
ROUTE_STATE_MAX_AGE_SECONDS = 5.0
ROUTE_MAX_SLOT_SKEW = 32
GECKOTERMINAL_API = "https://api.geckoterminal.com/api/v2"
DEXSCREENER_API = "https://api.dexscreener.com"
STABLECOIN_MINTS = {
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
    "Es9vMFrzaCERmJfrF4H2FYD4qv8fXfYt4JxY8D9uJc5",
}
ONCHAIN_DISCOVERY_SLICES = {
    # Include AmmConfig as well as the vault/mint fields used for quotes.
    "raydium-cpmm": (8, 325, 333),
    "pumpswap": (0, 261, 261),
    "raydium-clmm": (73, 200, 273),
    "pancakeswap-clmm": (73, 200, 273),
    "orca-whirlpool": (41, 204, 245),
    # Include fee parameters and volatility state, followed by the pool fields
    # through both reserve vaults.
    "meteora-dlmm": (8, 208, 216),
    # Pump bonding curve account has optional appended fields; the fee and
    # virtual-reserve fields are in its stable prefix.
    "pump-fun": (0, 125, 125),
    # Raydium SDK LaunchpadPool layout through the config, mint and vault keys.
    "raydium-launchlab": (0, 373, 373),
    # Byreal CLMM state through the pool override fee rate.
    "byreal": (0, 1097, 1097),
}
LAUNCHLAB_SUPPORTED_CURVE_TYPES = frozenset({0, 1, 2})
LAUNCHLAB_FEE_SOURCE = "launchlab-config-account"
ONCHAIN_POOL_FEE_SOURCES = {
    "orca-whirlpool": "orca-whirlpool-account",
    "raydium-cpmm": "raydium-cpmm-amm-config",
    "raydium-clmm": "raydium-clmm-amm-config",
    "pancakeswap-clmm": "pancakeswap-clmm-amm-config",
    "meteora-dlmm": "meteora-dlmm-account",
    "meteora-damm-v2": "meteora-damm-v2-pool-account",
    "meteora-dbc": "meteora-dbc-active-config",
    "byreal": "byreal-amm-config-account",
    "raydium-launchlab": LAUNCHLAB_FEE_SOURCE,
}

# Mainnet program IDs.  The account discriminator filters keep programSubscribe
# focused on pool state instead of positions, instructions, and reward accounts.
SOLANA_DEX_PROGRAMS: dict[str, tuple[str, str]] = {
    "raydium-cpmm": (
        "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C",
        "PoolState",
    ),
    "raydium-clmm": (
        "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK",
        "PoolState",
    ),
    "meteora-dlmm": (
        "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo",
        "LbPair",
    ),
    "meteora-damm-v1": (
        "Eo7WjKq67rjJQSZxS6z3YkapzY3eMj6Xy8X5EQVn5UaB",
        "Pool",
    ),
    "meteora-damm-v2": (
        "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG",
        "Pool",
    ),
    "orca-whirlpool": (
        "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc",
        "Whirlpool",
    ),
    "pancakeswap-clmm": (
        "HpNfyc2Saw7RKkQd8nEL4khUcuPhQ7WwY1B2qjx8jxFq",
        "PoolState",
    ),
    "pumpswap": (
        "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",
        "Pool",
    ),
    "raydium-launchlab": (
        "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj",
        "LaunchpadPool",
    ),
    "byreal": (
        "REALQqNEomY6cQGZJUGwywTBD2UmDT32rZcNnfxQ5N2",
        "PoolState",
    ),
}

# Pool program ownership is the stable identity across API aliases. Layouts for
# some observed programs are not yet decoded, so those programs are catalogued
# here without enabling unsupported on-chain quote paths.
SOLANA_DEX_PROGRAM_OWNERS: dict[str, str] = {
    "raydium-cpmm": "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C",
    "raydium-clmm": "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK",
    "orca-whirlpool": "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc",
    "meteora-dlmm": "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo",
    "meteora-damm-v1": "Eo7WjKq67rjJQSZxS6z3YkapzY3eMj6Xy8X5EQVn5UaB",
    "meteora-damm-v2": "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG",
    "meteora-dbc": "dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN",
    "pumpswap": "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",
    "pump-fun": "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
    "byreal": "REALQqNEomY6cQGZJUGwywTBD2UmDT32rZcNnfxQ5N2",
    "pancakeswap-clmm": "HpNfyc2Saw7RKkQd8nEL4khUcuPhQ7WwY1B2qjx8jxFq",
    "raydium-launchlab": "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj",
}
SOLANA_DEX_OWNER_TO_ID = {
    program_id: dex_id for dex_id, program_id in SOLANA_DEX_PROGRAM_OWNERS.items()
}

DEX_ID_ALIASES = {
    "raydium": "raydium-cpmm",
    "raydium_cpmm": "raydium-cpmm",
    "raydium_clmm": "raydium-clmm",
    "orca": "orca-whirlpool",
    "orca_whirlpool": "orca-whirlpool",
    "meteora_dlmm": "meteora-dlmm",
    "meteora-dbc": "meteora-dbc",
    "meteora_dbc": "meteora-dbc",
    "meteora-damm": "meteora-damm-v2",
    "meteora_damm_v2": "meteora-damm-v2",
    "pump_fun": "pump-fun",
    "pancakeswap": "pancakeswap-clmm",
    "pancake-swap": "pancakeswap-clmm",
    "pancake-swap-solana": "pancakeswap-clmm",
    "pancakeswap-solana": "pancakeswap-clmm",
    "byreal_clmm": "byreal",
    "launchlab": "raydium-launchlab",
    "stonkfun": "raydium-launchlab",
    "stonk-fun": "raydium-launchlab",
}


def normalize_dex_id(dex_id: str) -> str:
    """Normalize common API DEX aliases while retaining unknown identifiers."""

    key = dex_id.strip().lower()
    return DEX_ID_ALIASES.get(key, key)


class DexMarketDataError(RuntimeError):
    """Raised when a public DEX market-data request fails."""


class GeckoTerminalRateLimitError(DexMarketDataError):
    """A public API response asked the client to slow down."""

    def __init__(self, path: str, retry_after: float) -> None:
        super().__init__(f"GeckoTerminal rate limited {path}; retry after {retry_after:.0f}s")
        self.path = path
        self.retry_after = retry_after


ONCHAIN_PRICE_MAX_AGE_SECONDS = 120.0


def _utc_now() -> pd.Timestamp:
    return pd.Timestamp(datetime.now(timezone.utc))


def _number(value: object, default: float | None = None) -> float | None:
    if value is None or value == "":
        return default
    try:
        result = float(value)
    except (TypeError, ValueError):
        return default
    return result if pd.notna(result) else default


def _integer(value: object, default: int = 0) -> int:
    result = _number(value)
    return default if result is None else int(result)


def _preserve_fee_metadata(
    previous: DexMarketSnapshot | None,
    snapshot: DexMarketSnapshot,
) -> DexMarketSnapshot:
    """Keep known fee metadata when a later source has no fee field.

    Discovery combines sources with different metadata coverage. DEX Screener
    and on-chain price snapshots legitimately have no fee value, so they must
    not erase a fee already reported by GeckoTerminal or a protocol resolver.
    """

    if previous is None:
        return snapshot
    new_fee = snapshot.pool_fee_bps
    old_fee = previous.pool_fee_bps
    if new_fee is not None or old_fee is None:
        return snapshot
    return DexMarketSnapshot(
        **{
            **snapshot.__dict__,
            "pool_fee_bps": old_fee,
            "pool_fee_source": previous.pool_fee_source,
        }
    )


def _anchor_discriminator(account_name: str) -> bytes:
    return hashlib.sha256(f"account:{account_name}".encode()).digest()[:8]


def _decode_launchlab_config(data: bytes) -> tuple[int, int] | None:
    """Decode a supported LaunchLab curve type and its config trade fee rate."""
    if len(data) < 43 or data[:8] != _anchor_discriminator("LaunchpadConfig"):
        return None
    curve_type = data[24]
    trade_fee_rate = _u64(data, 35)
    if curve_type not in LAUNCHLAB_SUPPORTED_CURVE_TYPES or trade_fee_rate >= 1_000_000:
        return None
    return curve_type, trade_fee_rate


def _base58_encode(value: bytes) -> str:
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    number = int.from_bytes(value, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(value) - len(value.lstrip(b"\x00"))) + (encoded or "")


def _pubkey(data: bytes, offset: int) -> str:
    if offset < 0 or offset + 32 > len(data):
        raise ValueError("account payload does not contain a complete pubkey")
    return _base58_encode(data[offset : offset + 32])


def _u16(data: bytes, offset: int) -> int:
    return int.from_bytes(data[offset : offset + 2], "little")


def _u32(data: bytes, offset: int) -> int:
    return int.from_bytes(data[offset : offset + 4], "little")


def _u64(data: bytes, offset: int) -> int:
    return int.from_bytes(data[offset : offset + 8], "little")


def _u128(data: bytes, offset: int) -> int:
    return int.from_bytes(data[offset : offset + 16], "little")


def _ceil_div(numerator: int, denominator: int) -> int:
    return (numerator + denominator - 1) // denominator


def _byreal_array_ticks(data: bytes) -> tuple[int, tuple[tuple[int, int], ...]] | None:
    if len(data) < 10_240 or data[:8] != _anchor_discriminator("TickArrayState"):
        return None
    start = int.from_bytes(data[40:44], "little", signed=True)
    ticks = []
    for index in range(60):
        offset = 44 + index * 168
        tick = int.from_bytes(data[offset : offset + 4], "little", signed=True)
        net = int.from_bytes(data[offset + 4 : offset + 20], "little", signed=True)
        gross = _u128(data, offset + 20)
        if gross:
            ticks.append((tick, net))
    return start, tuple(ticks)


def _tick_sqrt_price_x64(tick: int) -> int:
    with localcontext() as context:
        context.prec = 90
        value = (Decimal("1.0001") ** (Decimal(tick) / 2)) * (1 << 64)
    return int(value.to_integral_value(rounding=ROUND_DOWN))


def _i32(data: bytes, offset: int) -> int:
    return int.from_bytes(data[offset : offset + 4], "little", signed=True)


def _i64(data: bytes, offset: int) -> int:
    return int.from_bytes(data[offset : offset + 8], "little", signed=True)


def _i128(data: bytes, offset: int) -> int:
    return int.from_bytes(data[offset : offset + 16], "little", signed=True)


def _meteora_dlmm_fee_bps(data: bytes, now: object | None = None) -> float | None:
    """Calculate the current DLMM pool fee from its verified LbPair state."""

    if len(data) < 216:
        return None
    base_factor = _u16(data, 8)
    filter_period = _u16(data, 10)
    decay_period = _u16(data, 12)
    reduction_factor = _u16(data, 14)
    variable_fee_control = int.from_bytes(data[16:20], "little")
    max_volatility_accumulator = int.from_bytes(data[20:24], "little")
    base_fee_power_factor = data[34]
    volatility_accumulator = int.from_bytes(data[40:44], "little")
    volatility_reference = int.from_bytes(data[44:48], "little")
    index_reference = _i32(data, 48)
    last_update_timestamp = _i64(data, 56)
    active_id = _i32(data, 76)
    bin_step = _u16(data, 80)
    timestamp = _utc_now() if now is None else DexMarketSnapshot._utc(now)
    elapsed = int(timestamp.timestamp()) - last_update_timestamp
    if bin_step <= 0 or elapsed < 0:
        return None

    if elapsed >= filter_period:
        index_reference = active_id
        volatility_reference = (
            volatility_accumulator * reduction_factor // 10_000 if elapsed < decay_period else 0
        )
    delta_id = abs(index_reference - active_id)
    volatility_accumulator = min(
        volatility_reference + delta_id * 10_000,
        max_volatility_accumulator,
    )

    base_fee_rate = base_factor * bin_step * 10 * 10**base_fee_power_factor
    variable_fee_rate = 0
    if variable_fee_control:
        variable_numerator = variable_fee_control * (volatility_accumulator * bin_step) ** 2
        variable_fee_rate = (variable_numerator + 100_000_000_000 - 1) // 100_000_000_000
    total_fee_rate = min(base_fee_rate + variable_fee_rate, 100_000_000)
    return total_fee_rate * 10_000 / 1_000_000_000


@dataclass(frozen=True)
class OnchainPoolState:
    """Protocol state needed to derive a pool's current spot price."""

    dex_id: str
    mint_a: str
    mint_b: str
    vault_a: str | None = None
    vault_b: str | None = None
    decimals_a: int | None = None
    decimals_b: int | None = None
    sqrt_price_x64: int | None = None
    active_id: int | None = None
    bin_step: int | None = None
    creator: str | None = None
    coin_creator: str | None = None
    virtual_quote_reserves: int = 0
    virtual_token_reserves: int = 0
    real_token_reserves: int = 0
    curve_complete: bool = False
    curve_config: str | None = None
    curve_type: int | None = None
    curve_fee_rate: int | None = None
    curve_quote_mint: str | None = None
    pool_fee_bps: float | None = None
    reserve_a: int | None = None
    reserve_b: int | None = None
    pool_fee_numerator: int | None = None
    collect_fee_mode: int | None = None
    config_address: str | None = None
    dbc_sqrt_price_x64: int | None = None
    dbc_activation_point: int = 0
    dbc_slot: int = 0
    dbc_timestamp: int = 0
    dbc_volatility_accumulator: int = 0
    dbc_config_state: DbcConfigState | None = None
    protocol_fee_percent: int = 20
    compounding_fee_bps: int = 0
    damm_volatility_accumulator: int = 0
    damm_variable_fee_control: int = 0
    damm_bin_step: int = 0
    damm_max_volatility_accumulator: int = 0
    damm_max_fee_numerator: int = 990_000_000
    damm_base_fee_mode: int = 2
    damm_activation_point: int = 0
    damm_activation_type: int = 1
    damm_fee_period_frequency: int = 0
    damm_fee_number_of_periods: int = 0
    damm_fee_reduction_factor: int = 0
    damm_sqrt_price_step_bps: int = 0
    damm_scheduler_expiration_duration: int = 0
    damm_init_sqrt_price_x64: int = 0
    damm_current_sqrt_price_x64: int = 0
    fee_config: str | None = None
    tick_spacing: int | None = None
    tick_current: int | None = None
    liquidity: int | None = None
    tick_current_index: int | None = None
    fee_rate_numerator: int | None = None
    fee_rate_denominator: int = 1_000_000
    fee_config_address: str | None = None
    fee_config_valid: bool | None = None
    dynamic_fee_active: bool | None = None
    fee_mode: int | None = None
    swaps_enabled: bool | None = None
    status: int | None = None
    pool_trade_fee_rate: int | None = None
    decay_fee_flag: int | None = None


@dataclass(frozen=True)
class PancakeSwapClmmAmmConfig:
    trade_fee_rate: int
    tick_spacing: int


@dataclass(frozen=True)
class DbcConfigState:
    quote_mint: str
    collect_fee_mode: int
    activation_type: int
    fee_numerator: int
    curve: tuple[tuple[int, int], ...]
    fee_mode: int = 2
    period_frequency: int = 0
    number_of_periods: int = 0
    reduction_factor: int = 0
    variable_fee_control: int = 0
    bin_step: int = 0
    max_volatility_accumulator: int = 0
    migration_sqrt_price_x64: int = 0
    sqrt_start_price_x64: int = 0


@dataclass(frozen=True)
class MeteoraBinArray:
    """Verified decoded DLMM bin-array account data."""

    pool_address: str
    index: int
    slot: int
    observed_at: pd.Timestamp
    bins: tuple[tuple[int, int, int, int], ...]
    raw_data: bytes


METEORA_BINS_PER_ARRAY = 70
METEORA_BIN_ARRAY_HEADER_SIZE = 56  # discriminator + index + version/padding + lb_pair
METEORA_BIN_SIZE = 144
METEORA_BIN_ARRAY_SIZE = METEORA_BIN_ARRAY_HEADER_SIZE + (METEORA_BINS_PER_ARRAY * METEORA_BIN_SIZE)


def _decode_meteora_bin_array(
    data: bytes, *, owner: str, expected_pool: str, slot: int
) -> MeteoraBinArray | None:
    """Decode only the swap inventory fields from a verified Meteora BinArray."""

    program_id = SOLANA_DEX_PROGRAM_OWNERS["meteora-dlmm"]
    if (
        owner != program_id
        or len(data) != METEORA_BIN_ARRAY_SIZE
        or data[:8] != _anchor_discriminator("BinArray")
        or _pubkey(data, 24) != expected_pool
        or slot <= 0
    ):
        return None
    index = _i64(data, 8)
    bins: list[tuple[int, int, int, int]] = []
    for offset in range(METEORA_BINS_PER_ARRAY):
        start = METEORA_BIN_ARRAY_HEADER_SIZE + offset * METEORA_BIN_SIZE
        amount_x = _u64(data, start)
        amount_y = _u64(data, start + 8)
        price_x64 = _u128(data, start + 16)
        bin_id = index * METEORA_BINS_PER_ARRAY + offset
        if amount_x or amount_y:
            if price_x64 <= 0:
                return None
            bins.append((bin_id, amount_x, amount_y, price_x64))
    return MeteoraBinArray(expected_pool, index, slot, _utc_now(), tuple(bins), data)


def _decode_onchain_pool(
    dex_id: str, data: bytes, now: object | None = None
) -> OnchainPoolState | None:
    """Decode only fields whose layouts are pinned by the protocol sources."""

    if dex_id == "raydium-cpmm":
        if len(data) < 333 or data[:8] != _anchor_discriminator("PoolState"):
            return None
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 168),
            _pubkey(data, 200),
            _pubkey(data, 72),
            _pubkey(data, 104),
            data[331],
            data[332],
            fee_config_address=_pubkey(data, 8),
        )
    if dex_id == "pumpswap":
        if len(data) < 203 or data[:8] != _anchor_discriminator("Pool"):
            return None
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 43),
            _pubkey(data, 75),
            _pubkey(data, 139),
            _pubkey(data, 171),
            creator=_pubkey(data, 11),
            coin_creator=_pubkey(data, 211) if len(data) >= 243 else None,
            virtual_quote_reserves=(
                int.from_bytes(data[245:261], "little", signed=True) if len(data) >= 261 else 0
            ),
        )
    if dex_id == "pump-fun":
        if len(data) < 49 or data[:8] != _anchor_discriminator("BondingCurve"):
            return None
        return OnchainPoolState(
            dex_id,
            "",
            "",
            virtual_quote_reserves=_u64(data, 16),
            virtual_token_reserves=_u64(data, 8),
            real_token_reserves=_u64(data, 24),
            curve_complete=bool(data[48]),
            curve_quote_mint=(
                WRAPPED_SOL_MINT if len(data) < 115 or not any(data[83:115]) else _pubkey(data, 83)
            ),
        )
    if dex_id == "raydium-launchlab":
        if len(data) < 373 or data[:8] != _anchor_discriminator("LaunchpadPool"):
            return None
        status = data[25]
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 213),
            _pubkey(data, 245),
            _pubkey(data, 277),
            _pubkey(data, 309),
            data[26],
            data[27],
            curve_type=None,
            real_token_reserves=_u64(data, 61),
            virtual_token_reserves=_u64(data, 45),
            virtual_quote_reserves=_u64(data, 53),
            curve_complete=status != 0,
            curve_config=_pubkey(data, 149),
        )
    if dex_id in {"raydium-clmm", "pancakeswap-clmm"}:
        if dex_id == "pancakeswap-clmm" and len(data) != 1544:
            return None
        if len(data) < 273 or data[:8] != _anchor_discriminator("PoolState"):
            return None
        if dex_id == "raydium-clmm":
            dynamic_fee_active = any(data[1096:1176]) if len(data) >= 1176 else None
            fee_mode = data[390] if len(data) > 390 else None
        else:
            dynamic_fee_active = False
            fee_mode = 0
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 73),
            _pubkey(data, 105),
            _pubkey(data, 137),
            _pubkey(data, 169),
            data[233],
            data[234],
            _u128(data, 253),
            pool_fee_bps=None,
            tick_spacing=_u16(data, 235),
            tick_current_index=_i32(data, 269),
            liquidity=_u128(data, 237),
            fee_config_address=_pubkey(data, 9),
            dynamic_fee_active=dynamic_fee_active,
            fee_mode=fee_mode,
            swaps_enabled=(not bool(data[389] & (1 << 4))) if len(data) > 389 else None,
        )
    if dex_id == "byreal":
        if len(data) < 397 or data[:8] != _anchor_discriminator("PoolState"):
            return None
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 73),
            _pubkey(data, 105),
            _pubkey(data, 137),
            _pubkey(data, 169),
            data[233],
            data[234],
            sqrt_price_x64=_u128(data, 253),
            fee_config=_pubkey(data, 9),
            tick_spacing=_u16(data, 235),
            liquidity=_u128(data, 237),
            tick_current=int.from_bytes(data[269:273], "little", signed=True),
            status=data[389],
            pool_trade_fee_rate=_u32(data, 393),
            decay_fee_flag=data[1096] if len(data) > 1096 else None,
        )
    if dex_id == "orca-whirlpool":
        if len(data) < 245 or data[:8] != _anchor_discriminator("Whirlpool"):
            return None
        tick_spacing = _u16(data, 41)
        fee_tier_index = _u16(data, 43)
        fee_rate = _u16(data, 45) if fee_tier_index == tick_spacing else None
        fee_rate_bps = fee_rate / 100.0 if fee_rate is not None else None
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 101),
            _pubkey(data, 181),
            _pubkey(data, 133),
            _pubkey(data, 213),
            sqrt_price_x64=_u128(data, 65),
            pool_fee_bps=fee_rate_bps,
            tick_spacing=tick_spacing,
            tick_current_index=_i32(data, 81),
            liquidity=_u128(data, 49),
            fee_rate_numerator=fee_rate,
        )
    if dex_id == "meteora-dlmm":
        if len(data) < 216 or data[:8] != _anchor_discriminator("LbPair"):
            return None
        fee_bps = _meteora_dlmm_fee_bps(data, now)
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 88),
            _pubkey(data, 120),
            _pubkey(data, 152),
            _pubkey(data, 184),
            active_id=_i32(data, 76),
            bin_step=_u16(data, 80),
            pool_fee_bps=fee_bps,
        )
    if dex_id == "meteora-damm-v2":
        # cp-amm::state::Pool is a zero-copy 1104-byte account. These offsets
        # are from MeteoraAg/damm-v2's Pool and PoolFeesStruct definitions.
        # The pool's base-fee union is stored in PoolFeesStruct's 32-byte
        # BaseFeeInfo. Its union members share the same bytes but have
        # mode-specific meanings, so decode those fields only after reading
        # base_fee_mode.
        if len(data) < 1112 or data[:8] != _anchor_discriminator("Pool"):
            return None
        collect_fee_mode = data[8 + 476]
        fee_version = data[8 + 478]
        protocol_fee_percent = data[48]
        compounding_fee_bps = _u16(data, 54)
        base_fee_mode = data[16]
        dynamic_fee_initialized = data[8 + 48]
        dynamic_fee_control = _u32(data, 68)
        dynamic_bin_step = _u16(data, 72)
        dynamic_max_volatility = _u32(data, 64)
        activation_type = data[480]
        number_of_periods = _u16(data, 22)
        fee_numerator = _u64(data, 8)
        period_frequency = _u64(data, 24) if base_fee_mode in (0, 1) else 0
        reduction_factor = _u64(data, 32)
        if (
            collect_fee_mode not in (0, 1, 2)
            or base_fee_mode not in (0, 1, 2, 3, 4)
            or fee_version not in (0, 1)
            or dynamic_fee_initialized not in (0, 1)
            or (
                dynamic_fee_initialized == 1
                and (dynamic_bin_step == 0 or dynamic_max_volatility == 0)
            )
        ):
            return None
        if base_fee_mode in (0, 1):
            schedule_values = (number_of_periods, period_frequency, reduction_factor)
            if any(schedule_values) and (
                activation_type not in (0, 1)
                or any(value == 0 for value in schedule_values)
                or (base_fee_mode == 1 and reduction_factor >= 10_000)
                or (
                    base_fee_mode == 0
                    and reduction_factor * number_of_periods > fee_numerator
                )
            ):
                return None
        sqrt_price_step_bps = _u32(data, 24) if base_fee_mode in (3, 4) else 0
        scheduler_expiration_duration = _u32(data, 28) if base_fee_mode in (3, 4) else 0
        if base_fee_mode in (3, 4) and (
            activation_type not in (0, 1)
            or number_of_periods == 0
            or sqrt_price_step_bps == 0
            or scheduler_expiration_duration == 0
            or reduction_factor == 0
            or (base_fee_mode == 4 and reduction_factor >= 10_000)
            or (base_fee_mode == 3 and reduction_factor * number_of_periods > fee_numerator)
        ):
            return None
        if base_fee_mode in (3, 4) and (
            _u128(data, 152) == 0 or _u128(data, 456) == 0
        ):
            return None
        if protocol_fee_percent > 100 or compounding_fee_bps > 10_000:
            return None
        reserve_a, reserve_b = _u64(data, 680), _u64(data, 688)
        maximum_fee = 500_000_000 if fee_version == 0 else 990_000_000
        if fee_numerator > maximum_fee or (
            collect_fee_mode == 2 and (reserve_a <= 0 or reserve_b <= 0)
        ):
            return None
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 168),
            _pubkey(data, 200),
            _pubkey(data, 232),
            _pubkey(data, 264),
            pool_fee_bps=fee_numerator * 10_000 / 1_000_000_000,
            reserve_a=reserve_a,
            reserve_b=reserve_b,
            pool_fee_numerator=fee_numerator,
            collect_fee_mode=collect_fee_mode,
            protocol_fee_percent=protocol_fee_percent,
            compounding_fee_bps=compounding_fee_bps,
            damm_volatility_accumulator=_u128(data, 120),
            damm_variable_fee_control=dynamic_fee_control,
            damm_bin_step=dynamic_bin_step,
            damm_max_volatility_accumulator=dynamic_max_volatility,
            damm_max_fee_numerator=maximum_fee,
            damm_base_fee_mode=base_fee_mode,
            damm_activation_point=_u64(data, 472),
            damm_activation_type=activation_type,
            damm_fee_period_frequency=period_frequency,
            damm_fee_number_of_periods=number_of_periods,
            damm_fee_reduction_factor=reduction_factor,
            damm_sqrt_price_step_bps=sqrt_price_step_bps,
            damm_scheduler_expiration_duration=scheduler_expiration_duration,
            damm_init_sqrt_price_x64=_u128(data, 152),
            damm_current_sqrt_price_x64=_u128(data, 456),
        )
    if dex_id == "meteora-dbc":
        if len(data) < 424 or data[:8] != _anchor_discriminator("VirtualPool"):
            return None
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 136),  # base mint
            "",  # filled from the referenced PoolConfig account
            _pubkey(data, 168),
            _pubkey(data, 200),
            sqrt_price_x64=_u128(data, 280),
            virtual_token_reserves=_u64(data, 232),
            virtual_quote_reserves=_u64(data, 240),
            config_address=_pubkey(data, 72),
            dbc_sqrt_price_x64=_u128(data, 280),
            dbc_activation_point=_u64(data, 296),
            dbc_timestamp=_u64(data, 8),
            dbc_volatility_accumulator=_u128(data, 40),
        )
    return None


def _decode_dbc_config(data: bytes) -> DbcConfigState | None:
    """Decode the verified fee and curve fields of a DBC config account."""

    if data[:8] == _anchor_discriminator("PoolConfig"):
        offset = 0
    elif data[:8] == _anchor_discriminator("ConfigWithTransferHook"):
        # The wrapper stores an embedded PoolConfig after its own discriminator.
        offset = 8
    else:
        return None
    if len(data) < 1048 + offset:
        return None

    def at(index: int) -> int:
        return index + offset

    base_fee_mode = data[at(130)]
    dynamic_fee_initialized = data[at(136)]
    max_volatility_accumulator = _u32(data, at(144))
    variable_fee_control = _u32(data, at(148))
    bin_step = _u16(data, at(152))
    # BaseFeeConfig serializes as cliff u64, first_factor u16,
    # second_factor u64, third_factor u64, then mode u8.
    number_of_periods = _u16(data, at(112))
    period_frequency = _u64(data, at(114))
    reduction_factor = _u64(data, at(122))
    limiter_increment_bps = number_of_periods
    limiter_reference_amount = period_frequency
    limiter_duration = reduction_factor
    unsupported_limiter = base_fee_mode == 2 and any(
        (limiter_duration, limiter_reference_amount, limiter_increment_bps)
    )
    unsupported_mode = base_fee_mode not in (0, 1, 2)
    cliff_fee_numerator = _u64(data, at(104))
    scheduler_values = (number_of_periods, period_frequency, reduction_factor)
    fixed_scheduler = scheduler_values == (0, 0, 0)
    invalid_scheduler = base_fee_mode in (0, 1) and not fixed_scheduler and any(
        (
            number_of_periods == 0,
            period_frequency == 0,
            reduction_factor == 0,
            base_fee_mode == 0 and reduction_factor > cliff_fee_numerator,
            base_fee_mode == 1 and reduction_factor >= 10_000,
        )
    )
    collect_fee_mode = data[at(232)]
    activation_type = data[at(234)]
    if (
        dynamic_fee_initialized not in (0, 1)
        or (dynamic_fee_initialized == 1 and (
            bin_step == 0 or max_volatility_accumulator == 0 or variable_fee_control == 0
        ))
        or (
            dynamic_fee_initialized == 0
            and any((bin_step, max_volatility_accumulator, variable_fee_control))
        )
        or unsupported_limiter
        or unsupported_mode
        or invalid_scheduler
        or collect_fee_mode not in (0, 1)
        or activation_type not in (0, 1)
        or cliff_fee_numerator > 990_000_000
    ):
        return None
    fee_numerator = cliff_fee_numerator
    curve = tuple(
        (_u128(data, at(408 + index * 32)), _u128(data, at(424 + index * 32)))
        for index in range(20)
    )
    valid_curve = tuple((price, liquidity) for price, liquidity in curve if price and liquidity)
    prices = [price for price, _ in valid_curve]
    if (
        not valid_curve
        or valid_curve != curve[: len(valid_curve)]
        or prices != sorted(set(prices))
    ):
        return None
    migration_sqrt_price = _u128(data, at(280))
    sqrt_start_price = _u128(data, at(392))
    if (
        migration_sqrt_price <= sqrt_start_price
        or sqrt_start_price <= 0
        or migration_sqrt_price > valid_curve[-1][0]
    ):
        return None
    return DbcConfigState(
        _pubkey(data, at(8)), collect_fee_mode, activation_type, fee_numerator, valid_curve,
        base_fee_mode, period_frequency, number_of_periods, reduction_factor,
        variable_fee_control, bin_step, max_volatility_accumulator,
        migration_sqrt_price, sqrt_start_price,
    )


@dataclass(frozen=True)
class ConcentratedTickArray:
    start_tick_index: int
    ticks: tuple[tuple[int, int], ...]


def _tick_array_width(dex_id: str, tick_spacing: int) -> int:
    if tick_spacing <= 0:
        raise ValueError("tick spacing must be positive")
    count = 88 if dex_id == "orca-whirlpool" else 60
    return count * tick_spacing


def _tick_array_start(dex_id: str, tick_index: int, tick_spacing: int) -> int:
    width = _tick_array_width(dex_id, tick_spacing)
    return (tick_index // width) * width


def _concentrated_tick_array_addresses(
    dex_id: str,
    pool_address: str,
    tick_current_index: int,
    tick_spacing: int,
    *,
    radius: int = 2,
) -> dict[str, int]:
    """Derive a bounded contiguous neighborhood of verified tick-array PDAs."""

    width = _tick_array_width(dex_id, tick_spacing)
    current_start = _tick_array_start(dex_id, tick_current_index, tick_spacing)
    pool_bytes = _base58_decode(pool_address)
    if len(pool_bytes) != 32:
        raise ValueError("pool address is not a 32-byte public key")
    program_id = SOLANA_DEX_PROGRAM_OWNERS.get(dex_id)
    if program_id is None:
        raise ValueError(f"no verified program owner for {dex_id}")
    result: dict[str, int] = {}
    for offset in range(-radius, radius + 1):
        start = current_start + offset * width
        if start + width < -443_636 or start > 443_636:
            continue
        byteorder = "little" if dex_id == "orca-whirlpool" else "big"
        encoded_start = start.to_bytes(4, byteorder, signed=True)
        seeds = (
            (b"tick_array", pool_bytes, encoded_start)
            if dex_id != "orca-whirlpool"
            else (b"tick_array", pool_bytes, encoded_start)
        )
        address = find_program_address(seeds, program_id)
        result[address] = start
    return result


def _decode_concentrated_tick_array(
    dex_id: str,
    data: bytes,
    pool_address: str,
    tick_spacing: int,
) -> ConcentratedTickArray | None:
    """Decode only fixed Raydium/Pancake and fixed/dynamic Orca tick layouts."""

    if tick_spacing <= 0:
        return None
    try:
        expected_pool = _base58_decode(pool_address)
    except ValueError:
        return None
    if len(expected_pool) != 32:
        return None
    tick_count = 88 if dex_id == "orca-whirlpool" else 60
    ticks: list[tuple[int, int]] = []

    if dex_id in {"raydium-clmm", "pancakeswap-clmm"}:
        if len(data) < 44 + tick_count * 168:
            return None
        if data[:8] != _anchor_discriminator("TickArrayState"):
            return None
        if data[8:40] != expected_pool:
            return None
        start = _i32(data, 40)
        if start % (tick_count * tick_spacing):
            return None
        for index in range(tick_count):
            offset = 44 + index * 168
            expected_tick = start + index * tick_spacing
            liquidity_gross = _u128(data, offset + 20)
            if dex_id == "raydium-clmm" and (
                _u64(data, offset + 124) or _u64(data, offset + 132)
            ):
                # Raydium's newer TickState can also carry limit-order depth;
                # this adapter currently models concentrated liquidity only.
                return None
            if dex_id == "pancakeswap-clmm" and any(data[offset + 116 : offset + 168]):
                # Pancake's corresponding bytes are reserved padding in its
                # published TickState layout; nonzero bytes indicate a layout
                # version this decoder has not verified.
                return None
            if liquidity_gross == 0:
                continue
            if _i32(data, offset) != expected_tick:
                return None
            ticks.append((expected_tick, _i128(data, offset + 4)))
        return ConcentratedTickArray(start, tuple(ticks))

    if dex_id != "orca-whirlpool":
        return None

    fixed_discriminators = {
        _anchor_discriminator("FixedTickArray"),
        _anchor_discriminator("TickArray"),
    }
    if data[:8] in fixed_discriminators:
        fixed_length = 12 + tick_count * 113 + 32
        if len(data) < fixed_length:
            return None
        start = _i32(data, 8)
        if data[12 + tick_count * 113 : fixed_length] != expected_pool:
            return None
        if start % (tick_count * tick_spacing):
            return None
        for index in range(tick_count):
            offset = 12 + index * 113
            initialized = data[offset]
            if initialized not in (0, 1):
                return None
            if initialized:
                ticks.append((start + index * tick_spacing, _i128(data, offset + 1)))
        return ConcentratedTickArray(start, tuple(ticks))

    if data[:8] != _anchor_discriminator("DynamicTickArray") or len(data) < 60 + tick_count:
        return None
    start = _i32(data, 8)
    if data[12:44] != expected_pool or start % (tick_count * tick_spacing):
        return None
    initialized_bitmap = int.from_bytes(data[44:60], "little")
    cursor = 60
    for index in range(tick_count):
        if initialized_bitmap & (1 << index):
            if cursor + 113 > len(data) or data[cursor] != 1:
                return None
            ticks.append((start + index * tick_spacing, _i128(data, cursor + 1)))
            cursor += 113
        else:
            if cursor >= len(data) or data[cursor] != 0:
                return None
            cursor += 1
    return ConcentratedTickArray(start, tuple(ticks))


def _decode_raydium_cpmm_fee_rate(data: bytes) -> int | None:
    """Read CPMM AmmConfig.trade_fee_rate, denominated in millionths."""

    # AmmConfig::LEN = 8 + 1 + 1 + 2 + 4*8 + 2*32 + 8 + 8*15.
    if len(data) < 236 or data[:8] != _anchor_discriminator("AmmConfig"):
        return None
    rate = _u64(data, 12)
    return rate if 0 <= rate < 1_000_000 else None


def _decode_raydium_clmm_fee_rate(data: bytes) -> int | None:
    """Read AmmConfig.trade_fee_rate, whose denominator is one million."""

    if len(data) < 117 or data[:8] != _anchor_discriminator("AmmConfig"):
        return None
    rate = int.from_bytes(data[47:51], "little")
    return rate if 0 <= rate < 1_000_000 else None


def _decode_pancakeswap_clmm_amm_config(data: bytes) -> PancakeSwapClmmAmmConfig | None:
    """Decode the PancakeSwap CLMM AmmConfig account using its IDL field order."""

    # Anchor account layout: discriminator, bump, index, owner, protocol fee,
    # trade fee, tick spacing, fund fee, padding, fund owner, and padding.
    if len(data) != 117 or data[:8] != bytes.fromhex("daf42168cbcb2b6f"):
        return None
    protocol_fee_rate = _u32(data, 43)
    trade_fee_rate = _u32(data, 47)
    tick_spacing = _u16(data, 51)
    fund_fee_rate = _u32(data, 53)
    if (
        tick_spacing == 0
        or max(protocol_fee_rate, trade_fee_rate, fund_fee_rate) >= 1_000_000
    ):
        return None
    return PancakeSwapClmmAmmConfig(trade_fee_rate, tick_spacing)


_TICK_PRICE_FACTORS = (
    0xFFF97272373D4000,
    0xFFF2E50F5F657000,
    0xFFE5CACA7E10F000,
    0xFFCB9843D60F7000,
    0xFF973B41FA98E800,
    0xFF2EA16466C9B000,
    0xFE5DEE046A9A3800,
    0xFCBE86C7900BB000,
    0xF987A7253AC65800,
    0xF3392B0822BB6000,
    0xE7159475A2CAF000,
    0xD097F3BDFD2F2000,
    0xA9F746462D9F8000,
    0x70D869A156F31C00,
    0x31BE135F97ED3200,
    0x09AA508B5B85A500,
    0x005D6AF8DEDC582C,
    0x00002216E584F5FA,
)
_ORCA_POSITIVE_TICK_FACTORS = (
    79236085330515764027303304731,
    79244008939048815603706035061,
    79259858533276714757314932305,
    79291567232598584799939703904,
    79355022692464371645785046466,
    79482085999252804386437311141,
    79736823300114093921829183326,
    80248749790819932309965073892,
    81282483887344747381513967011,
    83390072131320151908154831281,
    87770609709833776024991924138,
    97234110755111693312479820773,
    119332217159966728226237229890,
    179736315981702064433883588727,
    407748233172238350107850275304,
    2098478828474011932436660412517,
    55581415166113811149459800483533,
    38992368544603139932233054999993551,
)
_ORCA_NEGATIVE_TICK_FACTORS = (
    18445821805675392311,
    18444899583751176498,
    18443055278223354162,
    18439367220385604838,
    18431993317065449817,
    18417254355718160513,
    18387811781193591352,
    18329067761203520168,
    18212142134806087854,
    17980523815641551639,
    17526086738831147013,
    16651378430235024244,
    15030750278693429944,
    12247334978882834399,
    8131365268884726200,
    3584323654723342297,
    696457651847595233,
    26294789957452057,
    37481735321082,
)


def _sqrt_price_at_tick(dex_id: str, tick_index: int) -> int:
    if not -443_636 <= tick_index <= 443_636:
        raise ValueError("tick index is outside the verified protocol range")
    absolute = abs(tick_index)
    if dex_id == "orca-whirlpool":
        if tick_index >= 0:
            ratio = 79228162514264337593543950336
            if absolute & 1:
                ratio = 79232123823359799118286999567
            for bit, factor in enumerate(_ORCA_POSITIVE_TICK_FACTORS, 1):
                if absolute & (1 << bit):
                    ratio = ratio * factor >> 96
            return ratio >> 32
        ratio = 79228162514264337593543950336 >> 32
        for bit, factor in enumerate(_ORCA_NEGATIVE_TICK_FACTORS):
            if absolute & (1 << bit):
                ratio = ratio * factor >> 64
        return ratio
    ratio = (1 << 64) if absolute & 1 == 0 else 0xFFFcb933bd6fb800
    for bit, factor in enumerate(_TICK_PRICE_FACTORS, 1):
        if absolute & (1 << bit):
            ratio = ratio * factor >> 64
    if tick_index > 0:
        ratio = ((1 << 128) - 1) // ratio
    return ratio


def _concentrated_state_from_arrays(
    dex_id: str,
    pool_state: OnchainPoolState,
    arrays: Iterable[ConcentratedTickArray],
) -> ConcentratedLiquidityState | None:
    if (
        pool_state.sqrt_price_x64 is None
        or pool_state.tick_current_index is None
        or pool_state.tick_spacing is None
        or pool_state.liquidity is None
        or pool_state.liquidity <= 0
    ):
        return None
    try:
        current_tick_lower = _sqrt_price_at_tick(
            dex_id, pool_state.tick_current_index
        )
        current_tick_upper = _sqrt_price_at_tick(
            dex_id, pool_state.tick_current_index + 1
        )
    except ValueError:
        return None
    if not current_tick_lower <= pool_state.sqrt_price_x64 <= current_tick_upper:
        return None
    width = _tick_array_width(dex_id, pool_state.tick_spacing)
    current_start = _tick_array_start(
        dex_id, pool_state.tick_current_index, pool_state.tick_spacing
    )
    by_start = {array.start_tick_index: array for array in arrays}
    if current_start not in by_start:
        return None
    lower_start = current_start
    while lower_start - width in by_start:
        lower_start -= width
    upper_start = current_start
    while upper_start + width in by_start:
        upper_start += width
    selected = [
        array
        for start, array in by_start.items()
        if lower_start <= start <= upper_start
    ]
    tick_net = {
        tick: net
        for array in selected
        for tick, net in array.ticks
    }
    lower_tick = max(-443_636, lower_start)
    upper_tick = min(443_636, upper_start + width)
    current_price = pool_state.sqrt_price_x64
    segments: list[ConcentratedLiquiditySegment] = []
    liquidity = pool_state.liquidity
    position = current_price
    for tick, net in sorted(tick_net.items(), reverse=True):
        if tick > pool_state.tick_current_index:
            continue
        boundary = _sqrt_price_at_tick(dex_id, tick)
        if boundary < position and liquidity >= 0:
            segments.append(ConcentratedLiquiditySegment(boundary, position, liquidity))
        liquidity -= net
        position = min(position, boundary)
        if liquidity < 0:
            return None
        if liquidity == 0:
            lower_bound = _sqrt_price_at_tick(dex_id, lower_tick)
            if lower_bound < position:
                segments.append(ConcentratedLiquiditySegment(lower_bound, position, 0))
            break
    else:
        lower_bound = _sqrt_price_at_tick(dex_id, lower_tick)
        if lower_bound < position:
            segments.append(ConcentratedLiquiditySegment(lower_bound, position, liquidity))

    liquidity = pool_state.liquidity
    position = current_price
    for tick, net in sorted(tick_net.items()):
        if tick <= pool_state.tick_current_index:
            continue
        boundary = _sqrt_price_at_tick(dex_id, tick)
        if boundary > position and liquidity >= 0:
            segments.append(ConcentratedLiquiditySegment(position, boundary, liquidity))
        liquidity += net
        position = max(position, boundary)
        if liquidity < 0:
            return None
        if liquidity == 0:
            upper_bound = _sqrt_price_at_tick(dex_id, upper_tick)
            if upper_bound > position:
                segments.append(ConcentratedLiquiditySegment(position, upper_bound, 0))
            break
    else:
        upper_bound = _sqrt_price_at_tick(dex_id, upper_tick)
        if upper_bound > position:
            segments.append(ConcentratedLiquiditySegment(position, upper_bound, liquidity))

    if not segments:
        return None
    return ConcentratedLiquidityState(current_price, tuple(segments))


@dataclass(frozen=True)

class DexMarketSnapshot:
    """One independently tradable pool observation."""

    market_id: str
    chain_id: str
    dex_id: str
    pool_address: str
    base_mint: str
    quote_mint: str
    base_symbol: str
    quote_symbol: str
    price_usd: float | None
    price_native: float | None
    quote_price_usd: float | None
    liquidity_usd: float | None
    volume_24h_usd: float | None
    buys_24h: int
    sells_24h: int
    pool_fee_bps: float | None
    pair_created_at: pd.Timestamp | None
    observed_at: pd.Timestamp
    source: str
    source_url: str | None = None
    onchain_last_update_at: pd.Timestamp | None = None
    pool_fee_source: str | None = None

    def __post_init__(self) -> None:
        if self.chain_id != "solana":
            raise ValueError("this market feed only supports Solana")
        for value in (
            self.market_id,
            self.dex_id,
            self.pool_address,
            self.base_mint,
            self.quote_mint,
        ):
            if not value:
                raise ValueError("DEX market identity fields are required")
        object.__setattr__(self, "observed_at", self._utc(self.observed_at))
        if self.pair_created_at is not None:
            object.__setattr__(self, "pair_created_at", self._utc(self.pair_created_at))
        if self.onchain_last_update_at is not None:
            object.__setattr__(
                self, "onchain_last_update_at", self._utc(self.onchain_last_update_at)
            )

    @staticmethod
    def _utc(value: object) -> pd.Timestamp:
        timestamp = pd.Timestamp(value)
        return (
            timestamp.tz_localize("UTC")
            if timestamp.tzinfo is None
            else timestamp.tz_convert("UTC")
        )

    @property
    def symbol(self) -> str:
        return f"{self.base_symbol}/{self.quote_symbol}"

    @property
    def freshness_seconds(self) -> float:
        return max(0.0, (_utc_now() - self.observed_at).total_seconds())

    def as_dict(self) -> dict[str, Any]:
        return {
            "market_id": self.market_id,
            "chain_id": self.chain_id,
            "dex_id": self.dex_id,
            "pool_address": self.pool_address,
            "base_mint": self.base_mint,
            "quote_mint": self.quote_mint,
            "base_symbol": self.base_symbol,
            "quote_symbol": self.quote_symbol,
            "symbol": self.symbol,
            "price_usd": self.price_usd,
            "price_native": self.price_native,
            "quote_price_usd": self.quote_price_usd,
            "liquidity_usd": self.liquidity_usd,
            "volume_24h_usd": self.volume_24h_usd,
            "buys_24h": self.buys_24h,
            "sells_24h": self.sells_24h,
            "pool_fee_bps": self.pool_fee_bps,
            "pool_fee_source": self.pool_fee_source,
            "quote_unavailable_reason": (
                "verified on-chain fee and quote state are unavailable"
                if self.dex_id in {"meteora-damm-v2", "meteora-dbc"}
                and (self.pool_fee_bps is None or self.pool_fee_source is None)
                else None
            ),
            "pair_created_at": self.pair_created_at.isoformat()
            if self.pair_created_at is not None
            else None,
            "observed_at": self.observed_at.isoformat(),
            "freshness_seconds": self.freshness_seconds,
            "source": self.source,
            "source_url": self.source_url,
            "onchain_last_update_at": self.onchain_last_update_at.isoformat()
            if self.onchain_last_update_at is not None
            else None,
        }


class GeckoTerminalClient:
    """Free public GeckoTerminal client with a conservative request budget."""

    def __init__(
        self,
        *,
        network: str = "solana",
        base_url: str = GECKOTERMINAL_API,
        timeout_seconds: float = 15.0,
        min_request_interval: float = 1.0,
        discovery_pages: int = 2,
    ) -> None:
        self.network = network
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.min_request_interval = max(0.0, min_request_interval)
        self.discovery_pages = max(1, discovery_pages)
        self._request_lock = Lock()
        self._last_request_at = 0.0
        self._cooldown_until = 0.0
        self.last_error: str | None = None
        self.api_requests = 0
        self.api_successes = 0
        self.api_failures = 0
        self.api_rate_limits = 0
        self.last_api_success_at: str | None = None
        self.last_api_error_at: str | None = None

    @staticmethod
    def _retry_after(headers: Any) -> float:
        value = headers.get("Retry-After")
        if value:
            try:
                return max(1.0, min(120.0, float(value)))
            except ValueError:
                try:
                    retry_at = parsedate_to_datetime(value).timestamp()
                    return max(1.0, min(120.0, retry_at - time.time()))
                except (TypeError, ValueError, OverflowError):
                    pass
        return 30.0

    def _get(self, path: str) -> dict[str, Any]:
        with self._request_lock:
            wait = max(
                self.min_request_interval - (time.monotonic() - self._last_request_at),
                self._cooldown_until - time.monotonic(),
            )
            if wait > 0:
                time.sleep(wait)
            request = urllib.request.Request(
                f"{self.base_url}{path}",
                headers={
                    "Accept": "application/json;version=20230203",
                    "User-Agent": "quant-research/0.1",
                },
            )
            self.api_requests += 1
            try:
                with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                    payload = json.loads(response.read())
            except HTTPError as exc:
                self.api_failures += 1
                self.last_api_error_at = _utc_now().isoformat()
                if exc.code == 429:
                    self.api_rate_limits += 1
                    retry_after = self._retry_after(exc.headers)
                    self._cooldown_until = time.monotonic() + retry_after
                    self.last_error = str(GeckoTerminalRateLimitError(path, retry_after))
                    raise GeckoTerminalRateLimitError(path, retry_after) from exc
                self.last_error = f"GeckoTerminal HTTP {exc.code} for {path}"
                raise DexMarketDataError(
                    f"GeckoTerminal request failed: {path}: HTTP Error {exc.code}"
                ) from exc
            except Exception as exc:
                self.api_failures += 1
                self.last_api_error_at = _utc_now().isoformat()
                self.last_error = f"GeckoTerminal request failed: {path}: {exc}"
                raise DexMarketDataError(f"GeckoTerminal request failed: {path}: {exc}") from exc
            self._last_request_at = time.monotonic()
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
            self.api_failures += 1
            self.last_api_error_at = _utc_now().isoformat()
            self.last_error = f"GeckoTerminal returned an invalid payload for {path}"
            raise DexMarketDataError(f"GeckoTerminal returned an invalid payload for {path}")
        self.api_successes += 1
        self.last_api_success_at = _utc_now().isoformat()
        return payload

    def discover(self) -> tuple[DexMarketSnapshot, ...]:
        rows: dict[str, DexMarketSnapshot] = {}
        endpoints = ("new_pools", "pools", "trending_pools")
        errors: list[DexMarketDataError] = []
        rate_limited = False
        for endpoint in endpoints:
            pages = self.discovery_pages if endpoint == "new_pools" else 1
            for page in range(1, pages + 1):
                try:
                    payload = self._get(f"/networks/{self.network}/{endpoint}?page={page}")
                except DexMarketDataError as exc:
                    errors.append(exc)
                    # Keep going after an isolated endpoint failure. A 429
                    # starts a client cooldown, so stop this pass there and let
                    # the next scheduled discovery retry the remaining pages.
                    if isinstance(exc, GeckoTerminalRateLimitError):
                        rate_limited = True
                        break
                    continue
                for row in payload["data"]:
                    snapshot = self._parse_pool(row)
                    if snapshot is not None:
                        rows[snapshot.market_id] = snapshot
            if rate_limited:
                break
        self.last_error = "; ".join(str(error) for error in errors) if errors else None
        return tuple(rows.values())

    def refresh(self, pool_addresses: Iterable[str]) -> tuple[DexMarketSnapshot, ...]:
        addresses = tuple(dict.fromkeys(address for address in pool_addresses if address))
        if not addresses:
            return ()
        # GeckoTerminal documents multi-pool lookup; 100 addresses keeps the
        # request well below common URL limits while using one public request.
        payload = self._get(f"/networks/{self.network}/pools/multi/{','.join(addresses[:100])}")
        result: list[DexMarketSnapshot] = []
        for row in payload["data"]:
            snapshot = self._parse_pool(row)
            if snapshot is not None:
                result.append(snapshot)
        self.last_error = None
        return tuple(result)

    def _parse_pool(self, row: Mapping[str, Any]) -> DexMarketSnapshot | None:
        attributes = row.get("attributes") or {}
        relationships = row.get("relationships") or {}
        address = str(attributes.get("address") or "")
        if not address:
            return None
        base_token = (relationships.get("base_token") or {}).get("data") or {}
        quote_token = (relationships.get("quote_token") or {}).get("data") or {}
        base_mint = str(base_token.get("id", "")).removeprefix("solana_")
        quote_mint = str(quote_token.get("id", "")).removeprefix("solana_")
        if not base_mint or not quote_mint:
            return None
        dex = (relationships.get("dex") or {}).get("data") or {}
        dex_id = normalize_dex_id(str(dex.get("id") or "unknown"))
        name = str(attributes.get("name") or "")
        parts = [part.strip() for part in name.split("/")]
        base_symbol = parts[0] if parts and parts[0] else base_mint[:8]
        quote_symbol = parts[1] if len(parts) > 1 and parts[1] else quote_mint[:8]
        transactions = attributes.get("transactions") or {}
        h24_txns = transactions.get("h24") or {}
        created = attributes.get("pool_created_at")
        fee_percent = _number(attributes.get("fee_percent"))
        return DexMarketSnapshot(
            market_id=f"solana:{dex_id}:{address}",
            chain_id="solana",
            dex_id=dex_id,
            pool_address=address,
            base_mint=base_mint,
            quote_mint=quote_mint,
            base_symbol=base_symbol,
            quote_symbol=quote_symbol,
            price_usd=_number(attributes.get("base_token_price_usd")),
            price_native=_number(attributes.get("base_token_price_native_currency")),
            quote_price_usd=_number(attributes.get("quote_token_price_usd")),
            liquidity_usd=_number(attributes.get("reserve_in_usd")),
            volume_24h_usd=_number((attributes.get("volume_usd") or {}).get("h24")),
            buys_24h=_integer(h24_txns.get("buys")),
            sells_24h=_integer(h24_txns.get("sells")),
            pool_fee_bps=fee_percent * 100.0 if fee_percent is not None else None,
            pair_created_at=pd.Timestamp(created) if created else None,
            observed_at=_utc_now(),
            source="geckoterminal",
            source_url=f"https://www.geckoterminal.com/solana/pools/{address}",
            pool_fee_source="geckoterminal" if fee_percent is not None else None,
        )


class DexScreenerClient:
    """Bounded free DEX Screener index client used for discovery only."""

    def __init__(
        self,
        *,
        base_url: str = DEXSCREENER_API,
        timeout_seconds: float = 15.0,
        profile_limit: int = 20,
        min_request_interval: float = 0.1,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.profile_limit = max(1, profile_limit)
        self.min_request_interval = max(0.0, min_request_interval)
        self._request_lock = Lock()
        self._last_request_at = 0.0
        self.last_error: str | None = None
        self.api_requests = 0
        self.api_successes = 0
        self.api_failures = 0

    def _get(self, path: str) -> Any:
        with self._request_lock:
            wait = self.min_request_interval - (time.monotonic() - self._last_request_at)
            if wait > 0:
                time.sleep(wait)
            request = urllib.request.Request(
                f"{self.base_url}{path}",
                headers={
                    "Accept": "application/json",
                    "User-Agent": "quant-research/0.1",
                },
            )
            self.api_requests += 1
            try:
                with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                    payload = json.loads(response.read())
            except Exception as exc:
                self.api_failures += 1
                self.last_error = f"DEX Screener request failed: {path}: {exc}"
                raise DexMarketDataError(self.last_error) from exc
            self._last_request_at = time.monotonic()
        self.api_successes += 1
        return payload

    @staticmethod
    def _parse_pair(row: Mapping[str, Any]) -> DexMarketSnapshot | None:
        if str(row.get("chainId") or "") != "solana":
            return None
        pool_address = str(row.get("pairAddress") or "")
        base = row.get("baseToken") or {}
        quote = row.get("quoteToken") or {}
        base_mint = str(base.get("address") or "")
        quote_mint = str(quote.get("address") or "")
        if not pool_address or not base_mint or not quote_mint:
            return None
        price_native = _number(row.get("priceNative"))
        price_usd = _number(row.get("priceUsd"))
        quote_price_usd = (
            price_usd / price_native
            if price_usd is not None and price_native is not None and price_native > 0
            else None
        )
        txns = (row.get("txns") or {}).get("h24") or {}
        volume = (row.get("volume") or {}).get("h24")
        liquidity = (row.get("liquidity") or {}).get("usd")
        created = row.get("pairCreatedAt")
        pair_created_at = (
            pd.to_datetime(created, unit="ms", utc=True) if created is not None else None
        )
        dex_id = normalize_dex_id(str(row.get("dexId") or "unknown"))
        return DexMarketSnapshot(
            market_id=f"solana:{dex_id}:{pool_address}",
            chain_id="solana",
            dex_id=dex_id,
            pool_address=pool_address,
            base_mint=base_mint,
            quote_mint=quote_mint,
            base_symbol=str(base.get("symbol") or base_mint[:8]),
            quote_symbol=str(quote.get("symbol") or quote_mint[:8]),
            price_usd=price_usd,
            price_native=price_native,
            quote_price_usd=quote_price_usd,
            liquidity_usd=_number(liquidity),
            volume_24h_usd=_number(volume),
            buys_24h=_integer(txns.get("buys")),
            sells_24h=_integer(txns.get("sells")),
            # DEX Screener does not report a pool swap fee in this payload.
            # Keep it unknown so this snapshot cannot invent or erase fees.
            pool_fee_bps=None,
            pair_created_at=pair_created_at,
            observed_at=_utc_now(),
            source="dexscreener",
            source_url=str(row.get("url") or "") or None,
        )

    def discover(self) -> tuple[DexMarketSnapshot, ...]:
        try:
            profiles = self._get("/token-profiles/latest/v1")
        except DexMarketDataError:
            return ()
        if not isinstance(profiles, list):
            self.last_error = "DEX Screener returned an invalid token profile payload"
            return ()
        addresses = [
            str(profile.get("tokenAddress") or "")
            for profile in profiles
            if isinstance(profile, Mapping) and profile.get("chainId") == "solana"
        ]
        rows: dict[str, DexMarketSnapshot] = {}
        errors: list[str] = []
        for address in dict.fromkeys(addresses[: self.profile_limit]):
            try:
                pairs = self._get(f"/token-pairs/v1/solana/{address}")
            except DexMarketDataError as exc:
                errors.append(str(exc))
                continue
            if not isinstance(pairs, list):
                continue
            for row in pairs:
                if not isinstance(row, Mapping):
                    continue
                snapshot = self._parse_pair(row)
                if snapshot is not None:
                    rows[snapshot.market_id] = snapshot
        self.last_error = "; ".join(errors) if errors else None
        return tuple(rows.values())


@dataclass(frozen=True)
class OnchainPoolDiscovery:
    dex_id: str
    pool_address: str
    state: OnchainPoolState


class SolanaProgramPoolDiscovery:
    """Bounded HTTP snapshots of existing pool accounts on public Solana RPC."""

    def __init__(
        self,
        *,
        rpc_url: str = SOLANA_RPC_HTTP,
        timeout_seconds: float = 20.0,
        max_pools_per_program: int = 100,
        max_account_batch: int = 100,
    ) -> None:
        self.rpc_url = rpc_url
        self.timeout_seconds = timeout_seconds
        self.max_pools_per_program = max(1, max_pools_per_program)
        self.max_account_batch = max(1, min(100, max_account_batch))
        self.rpc_requests = 0
        self.rpc_failures = 0
        self.discovered_pools = 0
        self.last_error: str | None = None
        self.last_multiple_accounts_slot = 0
        self.last_account_slots: dict[str, int] = {}

    def _rpc(self, method: str, params: list[Any]) -> Any:
        request = urllib.request.Request(
            self.rpc_url,
            data=json.dumps(
                {"jsonrpc": "2.0", "id": self.rpc_requests + 1, "method": method, "params": params}
            ).encode(),
            headers={"Accept": "application/json", "Content-Type": "application/json"},
            method="POST",
        )
        self.rpc_requests += 1
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                payload = json.loads(response.read())
        except Exception as exc:
            self.rpc_failures += 1
            raise DexMarketDataError(f"Solana RPC {method} failed: {exc}") from exc
        if payload.get("error") is not None:
            self.rpc_failures += 1
            raise DexMarketDataError(f"Solana RPC {method} error: {payload['error']}")
        return payload.get("result")

    @staticmethod
    def _account_bytes(
        account: Mapping[str, Any],
        *,
        slice_offset: int = 0,
        total_length: int | None = None,
        discriminator: bytes | None = None,
    ) -> bytes | None:
        data = account.get("data")
        if not isinstance(data, list) or len(data) != 2 or data[1] != "base64":
            return None
        try:
            decoded = base64.b64decode(data[0])
        except (TypeError, ValueError):
            return None
        if total_length is None:
            return decoded
        raw = bytearray(total_length)
        if discriminator is not None:
            raw[:8] = discriminator
        raw[slice_offset : slice_offset + len(decoded)] = decoded
        return bytes(raw)

    def discover(self) -> tuple[OnchainPoolDiscovery, ...]:
        discoveries: list[OnchainPoolDiscovery] = []
        errors: list[str] = []
        for dex_id, (program_id, account_name) in SOLANA_DEX_PROGRAMS.items():
            slice_config = ONCHAIN_DISCOVERY_SLICES.get(dex_id)
            if slice_config is None:
                continue
            slice_offset, slice_length, total_length = slice_config
            try:
                accounts = self._rpc(
                    "getProgramAccounts",
                    [
                        program_id,
                        {
                            "commitment": "confirmed",
                            "encoding": "base64",
                            "dataSlice": {
                                "offset": slice_offset,
                                "length": slice_length,
                            },
                            "filters": [
                                {
                                    "memcmp": {
                                        "offset": 0,
                                        "bytes": _base58_encode(
                                            _anchor_discriminator(account_name)
                                        ),
                                    }
                                }
                            ],
                        },
                    ],
                )
            except DexMarketDataError as exc:
                errors.append(str(exc))
                continue
            if not isinstance(accounts, list):
                continue
            for account in accounts[: self.max_pools_per_program]:
                if not isinstance(account, Mapping):
                    continue
                raw = self._account_bytes(
                    account,
                    slice_offset=slice_offset,
                    total_length=total_length,
                    discriminator=_anchor_discriminator(account_name),
                )
                pool_address = str(account.get("pubkey") or "")
                state = _decode_onchain_pool(dex_id, raw or b"")
                if pool_address and state is not None:
                    discoveries.append(OnchainPoolDiscovery(dex_id, pool_address, state))
        self.discovered_pools = len(discoveries)
        self.last_error = "; ".join(errors) if errors else None
        return tuple(discoveries)

    def get_multiple_accounts(self, addresses: Iterable[str]) -> dict[str, SolanaAccount]:
        unique = tuple(dict.fromkeys(address for address in addresses if address))
        result: dict[str, SolanaAccount] = {}
        self.last_multiple_accounts_slot = 0
        self.last_account_slots = {}
        for start in range(0, len(unique), self.max_account_batch):
            batch = unique[start : start + self.max_account_batch]
            try:
                accounts = self._rpc(
                    "getMultipleAccounts",
                    [
                        list(batch),
                        {"commitment": "confirmed", "encoding": "base64"},
                    ],
                )
            except DexMarketDataError:
                continue
            values = (accounts or {}).get("value") if isinstance(accounts, Mapping) else None
            if not isinstance(values, list):
                continue
            context = accounts.get("context") if isinstance(accounts, Mapping) else None
            batch_slot = int(context.get("slot", 0)) if isinstance(context, Mapping) else 0
            self.last_multiple_accounts_slot = max(
                self.last_multiple_accounts_slot,
                batch_slot,
            )
            for address, account in zip(batch, values, strict=False):
                if isinstance(account, Mapping):
                    raw = self._account_bytes(account)
                    if raw is not None:
                        result[address] = SolanaAccount(
                            address,
                            str(account.get("owner") or ""),
                            raw,
                            int(account.get("lamports") or 0),
                        )
                        if batch_slot:
                            self.last_account_slots[address] = batch_slot
        return result

    def get_byreal_tick_arrays(self, pool_address: str) -> tuple[tuple[str, bytes], ...]:
        program_id = SOLANA_DEX_PROGRAMS["byreal"][0]
        try:
            rows = self._rpc(
                "getProgramAccounts",
                [
                    program_id,
                    {
                        "commitment": "confirmed",
                        "encoding": "base64",
                        "filters": [
                            {
                                "memcmp": {
                                    "offset": 0,
                                    "bytes": _base58_encode(
                                        _anchor_discriminator("TickArrayState")
                                    ),
                                }
                            },
                            {"memcmp": {"offset": 8, "bytes": pool_address}},
                        ],
                    },
                ],
            )
        except DexMarketDataError:
            return ()
        arrays = []
        for row in rows if isinstance(rows, list) else ():
            if not isinstance(row, Mapping):
                continue
            raw = self._account_bytes(row)
            if raw is not None and len(raw) >= 10_240:
                arrays.append((str(row.get("pubkey") or ""), raw))
        return tuple((address, raw) for address, raw in arrays if address)


@dataclass
class DexMonitorStats:
    discovered_pools: int = 0
    eligible_pools: int = 0
    monitored_pools: int = 0
    unique_tokens: int = 0
    eligible_tokens: int = 0
    api_updates: int = 0
    api_requests: int = 0
    api_successes: int = 0
    api_failures: int = 0
    api_rate_limits: int = 0
    last_api_success_at: str | None = None
    last_api_error_at: str | None = None
    dexscreener_requests: int = 0
    dexscreener_successes: int = 0
    dexscreener_failures: int = 0
    fee_resolution_requests: int = 0
    fee_resolution_successes: int = 0
    fee_resolution_failures: int = 0
    last_fee_error: str | None = None
    onchain_discovery_requests: int = 0
    onchain_discovery_failures: int = 0
    onchain_catalog_pools: int = 0
    onchain_updates: int = 0
    onchain_price_updates: int = 0
    onchain_messages_per_second: float = 0.0
    account_messages_per_second: float = 0.0
    onchain_processing_ms_max: float = 0.0
    subscriptions: int = 0
    healthy_subscriptions: int = 0
    account_subscriptions: int = 0
    healthy_account_subscriptions: int = 0
    account_reconnects: int = 0
    reconnects: int = 0
    last_update_at: pd.Timestamp | None = None
    last_error: str | None = None
    price_source: str = "geckoterminal public API"
    update_mode: str = (
        "Solana programSubscribe/accountSubscribe native prices + public API metadata"
    )
    programs: dict[str, dict[str, Any]] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "discovered_pools": self.discovered_pools,
            "eligible_pools": self.eligible_pools,
            "monitored_pools": self.monitored_pools,
            "unique_tokens": self.unique_tokens,
            "eligible_tokens": self.eligible_tokens,
            "api_updates": self.api_updates,
            "api_requests": self.api_requests,
            "api_successes": self.api_successes,
            "api_failures": self.api_failures,
            "api_rate_limits": self.api_rate_limits,
            "last_api_success_at": self.last_api_success_at,
            "last_api_error_at": self.last_api_error_at,
            "dexscreener_requests": self.dexscreener_requests,
            "dexscreener_successes": self.dexscreener_successes,
            "dexscreener_failures": self.dexscreener_failures,
            "fee_resolution_requests": self.fee_resolution_requests,
            "fee_resolution_successes": self.fee_resolution_successes,
            "fee_resolution_failures": self.fee_resolution_failures,
            "last_fee_error": self.last_fee_error,
            "onchain_discovery_requests": self.onchain_discovery_requests,
            "onchain_discovery_failures": self.onchain_discovery_failures,
            "onchain_catalog_pools": self.onchain_catalog_pools,
            "onchain_updates": self.onchain_updates,
            "onchain_price_updates": self.onchain_price_updates,
            "onchain_messages_per_second": self.onchain_messages_per_second,
            "account_messages_per_second": self.account_messages_per_second,
            "onchain_processing_ms_max": self.onchain_processing_ms_max,
            "subscriptions": self.subscriptions,
            "healthy_subscriptions": self.healthy_subscriptions,
            "account_subscriptions": self.account_subscriptions,
            "healthy_account_subscriptions": self.healthy_account_subscriptions,
            "account_reconnects": self.account_reconnects,
            "reconnects": self.reconnects,
            "last_update_at": self.last_update_at.isoformat()
            if self.last_update_at is not None
            else None,
            "last_error": self.last_error,
            "price_source": self.price_source,
            "update_mode": self.update_mode,
            "programs": self.programs,
        }


ProgramUpdateHandler = Callable[[str, str, int, bytes], Awaitable[None]]
AccountUpdateHandler = Callable[[str, int, object], Awaitable[None]]
SlotUpdateHandler = Callable[[int], Awaitable[None]]


class SolanaProgramWatcher:
    """Filtered programSubscribe watcher with explicit coverage metrics."""

    def __init__(
        self,
        websocket_url: str = SOLANA_RPC_WEBSOCKET,
        *,
        reconnect_delay: float = 5.0,
        stats: DexMonitorStats | None = None,
        event_callback: Callable[[], None] | None = None,
    ) -> None:
        self.websocket_url = websocket_url
        self.reconnect_delay = max(1.0, reconnect_delay)
        self.stats = stats or DexMonitorStats()
        self.event_callback = event_callback

    async def run(
        self,
        programs: Mapping[str, tuple[str, str]],
        on_update: ProgramUpdateHandler,
        stop_event: asyncio.Event,
    ) -> None:
        try:
            from websockets.asyncio.client import connect
        except ImportError as exc:
            raise RuntimeError("websockets is required for Solana program monitoring") from exc
        if not programs:
            return
        while not stop_event.is_set():
            try:
                async with connect(
                    self.websocket_url,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                ) as socket:
                    self.stats.subscriptions = len(programs)
                    subscriptions: dict[int, str] = {}
                    pending: dict[int, str] = {}
                    for request_id, (dex_id, (program_id, account_name)) in enumerate(
                        programs.items(), start=1
                    ):
                        self.stats.programs.setdefault(
                            dex_id,
                            {
                                "program_id": program_id,
                                "subscriptions": 1,
                                "healthy": False,
                                "updates": 0,
                            },
                        )
                        discriminator = _base58_encode(_anchor_discriminator(account_name))
                        await socket.send(
                            json.dumps(
                                {
                                    "jsonrpc": "2.0",
                                    "id": request_id,
                                    "method": "programSubscribe",
                                    "params": [
                                        program_id,
                                        {
                                            "commitment": "processed",
                                            "encoding": "base64",
                                            "filters": [
                                                {"memcmp": {"offset": 0, "bytes": discriminator}}
                                            ],
                                        },
                                    ],
                                }
                            )
                        )
                        # The request id is enough to map the subscription result
                        # once the server acknowledges it.
                        pending[request_id] = dex_id
                    self.stats.healthy_subscriptions = 0
                    window_started = time.monotonic()
                    window_messages = 0
                    while not stop_event.is_set():
                        message = json.loads(await asyncio.wait_for(socket.recv(), timeout=35))
                        if "result" in message and isinstance(message["result"], int):
                            subscriptions[message["result"]] = pending.get(
                                message.get("id"), "unknown"
                            )
                            program = self.stats.programs.get(subscriptions[message["result"]])
                            if program is not None:
                                program["healthy"] = True
                            self.stats.healthy_subscriptions += 1
                            if self.event_callback is not None:
                                self.event_callback()
                            continue
                        if message.get("method") != "programNotification":
                            continue
                        params = message.get("params") or {}
                        result = params.get("result") or {}
                        value = result.get("value") or {}
                        account = value.get("account") or {}
                        encoded, encoding = account.get("data", ["", "base64"])
                        if encoding != "base64":
                            continue
                        subscription = params.get("subscription")
                        # JSON-RPC subscription IDs are not request IDs.  The
                        # server's first response ordering is stable for this
                        # bounded set; retain a fallback label if it is not.
                        dex_id = subscriptions.get(subscription, "unknown")
                        started = time.perf_counter()
                        await on_update(
                            dex_id,
                            str(value.get("pubkey") or ""),
                            int(result.get("context", {}).get("slot", 0)),
                            base64.b64decode(encoded),
                        )
                        elapsed = (time.perf_counter() - started) * 1000.0
                        self.stats.onchain_processing_ms_max = max(
                            self.stats.onchain_processing_ms_max, elapsed
                        )
                        window_messages += 1
                        self.stats.onchain_updates += 1
                        self.stats.last_update_at = _utc_now()
                        program = self.stats.programs.get(dex_id)
                        if program is not None:
                            program["updates"] = program.get("updates", 0) + 1
                            program["last_update_at"] = self.stats.last_update_at.isoformat()
                        if window_messages and time.monotonic() - window_started >= 5:
                            self.stats.onchain_messages_per_second = window_messages / max(
                                1.0, time.monotonic() - window_started
                            )
                            window_started = time.monotonic()
                            window_messages = 0
                        if elapsed > 1000:
                            self.stats.last_error = "on-chain notification handler exceeded 1s"
                        if self.event_callback is not None:
                            self.event_callback()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.stats.healthy_subscriptions = 0
                for program in self.stats.programs.values():
                    program["healthy"] = False
                self.stats.reconnects += 1
                self.stats.last_error = str(exc)
                if self.event_callback is not None:
                    self.event_callback()
                if not stop_event.is_set():
                    await asyncio.sleep(self.reconnect_delay)


class SolanaAccountWatcher:
    """Reconnectable account subscriptions for vault and mint state."""

    def __init__(
        self,
        websocket_url: str = SOLANA_RPC_WEBSOCKET,
        *,
        reconnect_delay: float = 5.0,
        subscribe_delay: float = 0.1,
        stats: DexMonitorStats | None = None,
        event_callback: Callable[[], None] | None = None,
    ) -> None:
        self.websocket_url = websocket_url
        self.reconnect_delay = max(1.0, reconnect_delay)
        # The free public RPC endpoint rejects large bursts of subscription
        # requests even when the eventual subscription count is reasonable.
        self.subscribe_delay = max(0.01, subscribe_delay)
        self.stats = stats or DexMonitorStats()
        self.event_callback = event_callback

    async def run(
        self,
        descriptors: Callable[[], Mapping[str, str]],
        on_update: AccountUpdateHandler,
        stop_event: asyncio.Event,
        on_slot: SlotUpdateHandler | None = None,
    ) -> None:
        try:
            from websockets.asyncio.client import connect
        except ImportError as exc:
            raise RuntimeError("websockets is required for Solana account monitoring") from exc
        while not stop_event.is_set():
            if not descriptors():
                await asyncio.sleep(1.0)
                continue
            try:
                async with connect(
                    self.websocket_url,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                ) as socket:
                    pending: dict[int, str] = {}
                    subscriptions: dict[int, str] = {}
                    address_subscriptions: dict[str, int] = {}
                    active_descriptors: dict[str, str] = {}
                    next_request_id = 1
                    slot_request_id = 0
                    slot_subscription: int | None = None
                    if on_slot is not None:
                        await socket.send(
                            json.dumps(
                                {
                                    "jsonrpc": "2.0",
                                    "id": slot_request_id,
                                    "method": "slotSubscribe",
                                    "params": [],
                                }
                            )
                        )

                    async def subscribe(address: str, encoding: str) -> None:
                        nonlocal next_request_id
                        request_id = next_request_id
                        next_request_id += 1
                        await socket.send(
                            json.dumps(
                                {
                                    "jsonrpc": "2.0",
                                    "id": request_id,
                                    "method": "accountSubscribe",
                                    "params": [
                                        address,
                                        {"encoding": encoding, "commitment": "processed"},
                                    ],
                                }
                            )
                        )
                        pending[request_id] = address

                    async def reconcile() -> None:
                        nonlocal next_request_id
                        desired = dict(descriptors())
                        # Remove stale accounts first. This keeps the live
                        # subscription count bounded as the priority set moves.
                        for address in list(active_descriptors):
                            if (
                                address not in desired
                                or active_descriptors[address] != desired[address]
                            ):
                                subscription_id = address_subscriptions.pop(address, None)
                                if subscription_id is not None:
                                    subscriptions.pop(subscription_id, None)
                                    request_id = next_request_id
                                    next_request_id += 1
                                    await socket.send(
                                        json.dumps(
                                            {
                                                "jsonrpc": "2.0",
                                                "id": request_id,
                                                "method": "accountUnsubscribe",
                                                "params": [subscription_id],
                                            }
                                        )
                                    )
                                for request_id, pending_address in tuple(pending.items()):
                                    if pending_address == address:
                                        pending.pop(request_id, None)
                                active_descriptors.pop(address, None)
                        for address, encoding in desired.items():
                            if address not in active_descriptors:
                                await subscribe(address, encoding)
                                active_descriptors[address] = encoding
                                await asyncio.sleep(self.subscribe_delay)
                        self.stats.account_subscriptions = len(active_descriptors)
                        self.stats.healthy_account_subscriptions = len(address_subscriptions)

                    await reconcile()
                    account_window_started = time.monotonic()
                    account_window_messages = 0
                    while not stop_event.is_set():
                        if time.monotonic() - account_window_started >= 1:
                            await reconcile()
                        try:
                            message = json.loads(await asyncio.wait_for(socket.recv(), timeout=1))
                        except asyncio.TimeoutError:
                            await reconcile()
                            continue
                        if "result" in message and isinstance(message["result"], int):
                            if message.get("id") == slot_request_id:
                                slot_subscription = message["result"]
                                continue
                            address = pending.pop(message.get("id"), None)
                            if address is not None:
                                subscriptions[message["result"]] = address
                                address_subscriptions[address] = message["result"]
                                self.stats.healthy_account_subscriptions = len(
                                    address_subscriptions
                                )
                                if self.event_callback is not None:
                                    self.event_callback()
                            continue
                        if "error" in message:
                            if message.get("id") == slot_request_id:
                                self.stats.last_error = f"slotSubscribe failed: {message['error']}"
                                continue
                            address = pending.pop(message.get("id"), None)
                            if address is not None:
                                active_descriptors.pop(address, None)
                            self.stats.last_error = str(message["error"])
                            continue
                        if message.get("method") == "slotNotification":
                            params = message.get("params") or {}
                            if (
                                slot_subscription is not None
                                and params.get("subscription") == slot_subscription
                                and on_slot is not None
                            ):
                                slot_info = (params.get("result") or {})
                                slot = int(slot_info.get("slot", 0))
                                if slot > 0:
                                    await on_slot(slot)
                                    if self.event_callback is not None:
                                        self.event_callback()
                            continue
                        if message.get("method") != "accountNotification":
                            continue
                        params = message.get("params") or {}
                        result = params.get("result") or {}
                        value = result.get("value") or {}
                        address = subscriptions.get(params.get("subscription"))
                        if address is None:
                            continue
                        await on_update(
                            address,
                            int(result.get("context", {}).get("slot", 0)),
                            value,
                        )
                        if self.event_callback is not None:
                            self.event_callback()
                        self.stats.onchain_updates += 1
                        self.stats.last_update_at = _utc_now()
                        account_window_messages += 1
                        if time.monotonic() - account_window_started >= 5:
                            self.stats.account_messages_per_second = account_window_messages / max(
                                1.0, time.monotonic() - account_window_started
                            )
                            account_window_started = time.monotonic()
                            account_window_messages = 0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.stats.account_subscriptions = 0
                self.stats.healthy_account_subscriptions = 0
                self.stats.account_reconnects += 1
                self.stats.last_error = str(exc)
                if self.event_callback is not None:
                    self.event_callback()
                if not stop_event.is_set():
                    await asyncio.sleep(self.reconnect_delay)


class SolanaDexMarketMonitor:
    """Maintains a broad pool catalog and a bounded live public-API watch set."""

    def __init__(
        self,
        client: GeckoTerminalClient | None = None,
        secondary_client: DexScreenerClient | None = None,
        onchain_discovery: SolanaProgramPoolDiscovery | None = None,
        *,
        protocol_fee_rpc_url: str | None = None,
        websocket_url: str = SOLANA_RPC_WEBSOCKET,
        refresh_interval: float = 30.0,
        discovery_interval: float = 60.0,
        max_monitored_pools: int = 25,
        max_account_subscriptions: int = 80,
        network_fee_estimator: Callable[[int], NetworkFeeEstimate | None] | None = None,
        event_callback: Callable[[], None] | None = None,
    ) -> None:
        self.client = client or GeckoTerminalClient()
        self.secondary_client = secondary_client or DexScreenerClient()
        self.onchain_discovery = onchain_discovery or SolanaProgramPoolDiscovery()
        fee_rpc_url = protocol_fee_rpc_url or (self.onchain_discovery.rpc_url)
        self._protocol_fee_rpc = SolanaRpcClient(fee_rpc_url)
        self._pumpswap_fee_discovery = PumpSwapDiscovery(self._protocol_fee_rpc)
        self._raydium_fee_discovery = RaydiumCpmmDiscovery(self._protocol_fee_rpc)
        self._pumpswap_fee_config: PumpSwapFeeConfig | None = None
        self._pumpswap_fee_components_by_pool: dict[str, dict[str, int]] = {}
        self._network_fee_estimator = network_fee_estimator
        self._network_fee_cache: dict[int, tuple[float, NetworkFeeEstimate | None, str | None]] = {}
        self._current_epoch: int | None = None
        self.websocket_url = websocket_url
        self.refresh_interval = max(15.0, refresh_interval)
        self.discovery_interval = max(self.refresh_interval, discovery_interval)
        self.max_monitored_pools = max(1, max_monitored_pools)
        self.max_account_subscriptions = max(1, max_account_subscriptions)
        self.event_callback = event_callback
        self.markets: dict[str, DexMarketSnapshot] = {}
        self.stats = DexMonitorStats()
        self.stop_event = asyncio.Event()
        self.watcher: SolanaProgramWatcher | None = None
        self.watcher_task: asyncio.Task[None] | None = None
        self.account_watcher: SolanaAccountWatcher | None = None
        self.account_watcher_task: asyncio.Task[None] | None = None
        self._account_descriptors: dict[str, str] = {}
        self._account_roles: dict[str, tuple[str, str]] = {}
        self._pool_states: dict[str, OnchainPoolState] = {}
        self._launchlab_config_fees: dict[str, tuple[int, int] | None] = {}
        self._launchlab_config_slots: dict[str, int] = {}
        self._pool_state_slots: dict[str, int] = {}
        self._current_slot: int | None = None
        self._current_slot_updated_at: pd.Timestamp | None = None
        self._dbc_configs: dict[str, DbcConfigState] = {}
        self._pool_slots: dict[str, int] = {}
        self._meteora_bin_arrays: dict[tuple[str, int], MeteoraBinArray] = {}
        self._meteora_pool_raw: dict[str, tuple[bytes, int, pd.Timestamp]] = {}
        self._meteora_bitmap_raw: dict[str, tuple[bytes, int, pd.Timestamp]] = {}
        self._mint_raw_data: dict[str, bytes] = {}
        self._mint_slots: dict[str, int] = {}
        self._byreal_tick_arrays: dict[
            str, tuple[tuple[int, tuple[tuple[int, int], ...]], ...]
        ] = {}
        self._pool_state_updated_at: dict[str, pd.Timestamp] = {}

        self._pool_program_owners: dict[str, str] = {}
        self._onchain_candidates: dict[str, OnchainPoolState] = {}
        self._tick_arrays: dict[str, ConcentratedTickArray] = {}
        self._tick_array_slots: dict[str, int] = {}
        self._tick_array_updated_at: dict[str, pd.Timestamp] = {}
        self._tick_array_expected_starts: dict[str, tuple[str, int]] = {}
        self._clmm_fee_config_slots: dict[str, int] = {}
        self._vault_amounts: dict[str, float] = {}
        self._vault_raw_amounts: dict[str, int] = {}
        self._vault_slots: dict[str, int] = {}
        self._vault_updated_at: dict[str, pd.Timestamp] = {}
        self._mint_decimals: dict[str, int] = {}
        self._mint_supplies: dict[str, int] = {}
        self._mint_programs: dict[str, str] = {}
        self._mint_transfer_fee_configs: dict[str, TokenTransferFeeConfig | None] = {}
        self._mint_transfer_fee_known: dict[str, bool] = {}
        self._mint_prices_usd: dict[str, float] = {mint: 1.0 for mint in STABLECOIN_MINTS}
        self._route_opportunities: list[dict[str, Any]] = []
        self._state_lock = RLock()
        self._route_schedule_lock = Lock()
        self._route_timer: threading.Timer | None = None
        self._route_pending = False
        self._route_calculating = False
        self._route_last_started = 0.0
        self._route_debounce_seconds = 0.15
        self._route_min_interval_seconds = 1.0
        self._last_discovery = 0.0

    def _prioritized_addresses(self) -> tuple[str, ...]:
        ranked = sorted(
            self._eligible_markets(),
            key=lambda market: (
                market.liquidity_usd or 0.0,
                market.volume_24h_usd or 0.0,
            ),
            reverse=True,
        )
        return tuple(market.pool_address for market in ranked[: self.max_monitored_pools])

    @staticmethod
    def _pool_is_active(market: DexMarketSnapshot) -> bool:
        return (market.liquidity_usd or 0.0) > 0

    def _attach_curve_market_identity(
        self, pool_address: str, state: OnchainPoolState
    ) -> OnchainPoolState | None:
        """Resolve Pump curve mints from its PDA-backed market identity."""

        if state.dex_id != "pump-fun" or state.mint_a:
            return state
        market = next(
            (
                candidate
                for candidate in self.markets.values()
                if candidate.pool_address == pool_address and candidate.dex_id == "pump-fun"
            ),
            None,
        )
        if market is None or market.quote_mint != state.curve_quote_mint:
            return None
        try:
            expected_address = find_program_address(
                [b"bonding-curve", _base58_decode(market.base_mint)], PUMP_PROGRAM_ID
            )
        except ValueError:
            return None
        if expected_address != pool_address:
            return None
        return replace(state, mint_a=market.base_mint, mint_b=market.quote_mint)

    def _pool_liquidity_usd(
        self,
        market: DexMarketSnapshot,
        state: OnchainPoolState,
        price_native: float | None,
    ) -> float | None:
        if state.vault_a is None or state.vault_b is None:
            return None
        amount_a = self._vault_amounts.get(state.vault_a)
        amount_b = self._vault_amounts.get(state.vault_b)
        quote_usd = market.quote_price_usd
        decimals_a = state.decimals_a or self._mint_decimals.get(state.mint_a)
        decimals_b = state.decimals_b or self._mint_decimals.get(state.mint_b)
        if (
            amount_a is None
            or amount_b is None
            or quote_usd is None
            or decimals_a is None
            or decimals_b is None
            or price_native is None
        ):
            return None
        human_a = amount_a / 10**decimals_a
        human_b = amount_b / 10**decimals_b
        if human_a <= 0 or human_b <= 0:
            return None
        return human_a * price_native * quote_usd + human_b * quote_usd

    def _snapshot_from_onchain_state(
        self, pool_address: str, state: OnchainPoolState
    ) -> DexMarketSnapshot:
        quote_price_usd = self._mint_prices_usd.get(state.mint_b)
        market = DexMarketSnapshot(
            market_id=f"solana:{state.dex_id}:{pool_address}",
            chain_id="solana",
            dex_id=state.dex_id,
            pool_address=pool_address,
            base_mint=state.mint_a,
            quote_mint=state.mint_b,
            base_symbol=state.mint_a[:8],
            quote_symbol=state.mint_b[:8],
            price_usd=None,
            price_native=None,
            quote_price_usd=quote_price_usd,
            liquidity_usd=None,
            volume_24h_usd=None,
            buys_24h=0,
            sells_24h=0,
            pool_fee_bps=(
                state.curve_fee_rate / 100.0
                if state.dex_id == "raydium-launchlab" and state.curve_fee_rate is not None
                else state.pool_fee_bps
            ),
            pair_created_at=None,
            observed_at=_utc_now(),
            source="solana-program-discovery",
            pool_fee_source=(
                ONCHAIN_POOL_FEE_SOURCES.get(state.dex_id)
                if (
                    state.pool_fee_bps is not None
                    or (state.dex_id == "raydium-launchlab" and state.curve_fee_rate is not None)
                )
                else None
            ),
        )
        price_native = self._spot_price(market, state)
        price_usd = (
            price_native * quote_price_usd
            if price_native is not None and quote_price_usd is not None
            else None
        )
        return DexMarketSnapshot(
            **{
                **market.__dict__,
                "price_native": price_native,
                "price_usd": price_usd,
                "liquidity_usd": self._pool_liquidity_usd(market, state, price_native),
            }
        )

    def _discover_onchain(self) -> None:
        try:
            self._current_epoch = self._protocol_fee_rpc.current_epoch()
        except Exception:
            # Token-2022 fees stay unavailable until the active schedule can
            # be selected from a current epoch.
            self._current_epoch = None
        # API discovery already supplies the pool IDs shown by the dashboard.
        # Avoid enumerating every account owned by every DEX program here:
        # public getProgramAccounts responses can be huge and block the initial
        # refresh before any per-pool fees are resolved. Fetch the known pool
        # IDs below with bounded getMultipleAccounts batches instead.
        discoveries: list[OnchainPoolDiscovery] = []
        byreal_tick_arrays = {}
        for discovery in discoveries:
            if discovery.dex_id != "byreal":
                continue
            decoded = []
            for _, raw in self.onchain_discovery.get_byreal_tick_arrays(discovery.pool_address):
                tick_array = _byreal_array_ticks(raw)
                if tick_array is not None:
                    decoded.append(tick_array)
            byreal_tick_arrays[discovery.pool_address] = tuple(decoded)
        self._byreal_tick_arrays.update(byreal_tick_arrays)
        if not discoveries and not self._prioritized_addresses():
            return
        # Fee resolution covers every pool shown in the dashboard, not only
        # the smaller websocket watch set used for live price updates. Fetch
        # the remaining market accounts directly so pools outside the top
        # monitored set can still have their protocol fees decoded.
        target_pool_addresses = {
            market.pool_address
            for market in self._eligible_markets()
        }
        concentrated_ids = {
            "raydium-cpmm",
            "raydium-clmm",
            "orca-whirlpool",
            "pancakeswap-clmm",
        }
        concentrated_pool_addresses = {
            discovery.pool_address
            for discovery in discoveries
            if discovery.dex_id in concentrated_ids
        }
        known_pool_addresses = {discovery.pool_address for discovery in discoveries}
        initial_vaults = {
            vault
            for discovery in discoveries
            for vault in (discovery.state.vault_a, discovery.state.vault_b)
            if vault
        }
        initial_mints = {
            mint
            for discovery in discoveries
            for mint in (discovery.state.mint_a, discovery.state.mint_b)
            if mint
        }
        accounts = self.onchain_discovery.get_multiple_accounts(
            (
                *initial_vaults,
                *initial_mints,
                *target_pool_addresses,
                *concentrated_pool_addresses,
            )
        )
        pool_snapshot_slot = getattr(
            self.onchain_discovery, "last_multiple_accounts_slot", 0
        )
        pool_account_slots = dict(
            getattr(self.onchain_discovery, "last_account_slots", {})
        )

        refreshed_discoveries: list[OnchainPoolDiscovery] = []
        for discovery in discoveries:
            account = accounts.get(discovery.pool_address)
            if discovery.dex_id in concentrated_ids and account is not None:
                expected_owner = SOLANA_DEX_PROGRAM_OWNERS.get(discovery.dex_id)
                full_state = (
                    _decode_onchain_pool(discovery.dex_id, account.data)
                    if account.owner == expected_owner
                    else None
                )
                if full_state is not None:
                    discovery = replace(discovery, state=full_state)
                    self._pool_program_owners[discovery.pool_address] = account.owner
            refreshed_discoveries.append(discovery)
        discoveries = refreshed_discoveries

        direct_discoveries: list[OnchainPoolDiscovery] = []
        for address in target_pool_addresses:
            account = accounts.get(address)
            if account is None:
                continue
            canonical_dex = SOLANA_DEX_OWNER_TO_ID.get(account.owner)
            if canonical_dex is None:
                continue
            self._pool_program_owners[address] = account.owner
            if address in known_pool_addresses:
                continue
            state = _decode_onchain_pool(canonical_dex, account.data)
            if state is not None:
                direct_discoveries.append(OnchainPoolDiscovery(canonical_dex, address, state))
                known_pool_addresses.add(address)
        discoveries.extend(direct_discoveries)
        discoveries = [
            replace(discovery, state=state)
            for discovery in discoveries
            if (
                state := self._attach_curve_market_identity(discovery.pool_address, discovery.state)
            )
            is not None
        ]

        tick_array_expected: dict[str, tuple[str, int, str, int]] = {}
        fee_config_expected: dict[str, list[tuple[str, str]]] = {}
        for discovery in discoveries:
            state = discovery.state
            if discovery.dex_id == "raydium-cpmm" and state.fee_config_address:
                fee_config_expected.setdefault(state.fee_config_address, []).append(
                    (discovery.pool_address, discovery.dex_id)
                )
            if discovery.dex_id not in concentrated_ids or state.tick_spacing is None:
                continue
            if discovery.dex_id in {"raydium-clmm", "pancakeswap-clmm"}:
                if state.fee_config_address:
                    fee_config_expected.setdefault(state.fee_config_address, []).append(
                        (discovery.pool_address, discovery.dex_id)
                    )
            if state.tick_current_index is None:
                continue
            try:
                addresses = _concentrated_tick_array_addresses(
                    discovery.dex_id,
                    discovery.pool_address,
                    state.tick_current_index,
                    state.tick_spacing,
                    radius=1,
                )
            except ValueError:
                continue
            for address, start_index in addresses.items():
                tick_array_expected[address] = (
                    discovery.pool_address,
                    start_index,
                    discovery.dex_id,
                    state.tick_spacing,
                )

        tick_accounts = self.onchain_discovery.get_multiple_accounts(
            (*tick_array_expected, *fee_config_expected)
        )
        tick_snapshot_slot = getattr(
            self.onchain_discovery, "last_multiple_accounts_slot", 0
        )
        tick_account_slots = dict(
            getattr(self.onchain_discovery, "last_account_slots", {})
        )
        arrays_by_address: dict[str, ConcentratedTickArray] = {}
        for address, (
            pool_address, expected_start, dex_id, tick_spacing
        ) in tick_array_expected.items():
            account = tick_accounts.get(address)
            expected_owner = SOLANA_DEX_PROGRAM_OWNERS.get(dex_id)
            if account is None or account.owner != expected_owner:
                continue
            decoded = _decode_concentrated_tick_array(
                dex_id, account.data, pool_address, tick_spacing
            )
            if decoded is None or decoded.start_tick_index != expected_start:
                continue
            arrays_by_address[address] = decoded

        fee_rates_by_pool: dict[str, int] = {}
        states_by_pool = {discovery.pool_address: discovery.state for discovery in discoveries}
        for address, pool_refs in fee_config_expected.items():
            account = tick_accounts.get(address)
            if account is None:
                continue
            for pool_address, dex_id in pool_refs:
                if account.owner != SOLANA_DEX_PROGRAM_OWNERS.get(dex_id):
                    continue
                if dex_id == "pancakeswap-clmm":
                    state = states_by_pool.get(pool_address)
                    config = _decode_pancakeswap_clmm_amm_config(account.data)
                    rate = (
                        config.trade_fee_rate
                        if config is not None
                        and state is not None
                        and config.tick_spacing == state.tick_spacing
                        else None
                    )
                elif dex_id == "raydium-cpmm":
                    rate = _decode_raydium_cpmm_fee_rate(account.data)
                else:
                    rate = _decode_raydium_clmm_fee_rate(account.data)
                if rate is not None:
                    fee_rates_by_pool[pool_address] = rate

        refreshed_with_fees: list[OnchainPoolDiscovery] = []
        for discovery in discoveries:
            state = discovery.state
            if discovery.dex_id in {"raydium-cpmm", "raydium-clmm", "pancakeswap-clmm"}:
                rate = fee_rates_by_pool.get(discovery.pool_address)
                state = replace(
                    state,
                    fee_rate_numerator=rate,
                    fee_config_valid=(rate is not None)
                    if discovery.dex_id == "pancakeswap-clmm"
                    else None,
                    pool_fee_bps=(
                        rate / 100.0
                        if rate is not None
                        and (
                            discovery.dex_id == "raydium-cpmm"
                            or state.dynamic_fee_active is False
                        )
                        else None
                    ),
                )
            refreshed_with_fees.append(replace(discovery, state=state))
        discoveries = refreshed_with_fees

        vaults = {
            vault
            for discovery in discoveries
            for vault in (discovery.state.vault_a, discovery.state.vault_b)
            if vault
        }
        mints = {
            mint
            for discovery in discoveries
            for mint in (discovery.state.mint_a, discovery.state.mint_b)
            if mint
        }
        curve_configs = {d.state.curve_config for d in discoveries if d.state.curve_config}
        byreal_configs = {d.state.fee_config for d in discoveries if d.state.fee_config}
        missing_accounts = (vaults | mints | curve_configs | byreal_configs) - set(accounts)
        accounts.update(self.onchain_discovery.get_multiple_accounts(missing_accounts))

        config_values: dict[str, tuple[int, int] | None] = {}
        for config_address in curve_configs:
            config_account = accounts.get(config_address)
            raw = config_account.data if config_account is not None else b""
            if config_account is not None and config_account.owner == SOLANA_DEX_PROGRAM_OWNERS[
                "raydium-launchlab"
            ]:
                config_values[config_address] = _decode_launchlab_config(raw)
        self._launchlab_config_fees.update(config_values)
        discoveries = [
            replace(
                discovery,
                state=replace(
                    discovery.state,
                    curve_type=(
                        config_values[discovery.state.curve_config][0]
                        if discovery.state.curve_config in config_values
                        and config_values[discovery.state.curve_config] is not None
                        else None
                    ),
                    curve_fee_rate=(
                        config_values[discovery.state.curve_config][1]
                        if discovery.state.curve_config in config_values
                        and config_values[discovery.state.curve_config] is not None
                        else None
                    ),
                    pool_fee_bps=(
                        config_values[discovery.state.curve_config][1] / 100.0
                        if discovery.state.curve_config in config_values
                        and config_values[discovery.state.curve_config] is not None
                        else None
                    ),
                ),
            )
            if discovery.state.dex_id == "raydium-launchlab"
            else discovery
            for discovery in discoveries
        ]
        refreshed_launchlab: list[OnchainPoolDiscovery] = []
        for discovery in discoveries:
            state = discovery.state
            if state.dex_id != "raydium-launchlab" or not state.curve_config:
                refreshed_launchlab.append(discovery)
                continue
            cached_config = self._launchlab_config_fees.get(state.curve_config)
            previous_state = self._pool_states.get(discovery.pool_address)
            if cached_config is not None:
                state = replace(
                    state,
                    curve_type=cached_config[0],
                    curve_fee_rate=cached_config[1],
                    pool_fee_bps=cached_config[1] / 100.0,
                )
            elif state.curve_config in self._launchlab_config_fees:
                state = replace(state, curve_type=None, curve_fee_rate=None, pool_fee_bps=None)
            elif (
                previous_state is not None
                and previous_state.dex_id == "raydium-launchlab"
                and previous_state.curve_config == state.curve_config
                and previous_state.curve_fee_rate is not None
            ):
                state = replace(
                    state,
                    curve_type=previous_state.curve_type,
                    curve_fee_rate=previous_state.curve_fee_rate,
                    pool_fee_bps=previous_state.pool_fee_bps,
                )
            refreshed_launchlab.append(replace(discovery, state=state))
        discoveries = refreshed_launchlab
        byreal_fee_rates: dict[str, int] = {}
        for config_address in byreal_configs:
            account = accounts.get(config_address)
            raw = account.data if account is not None else b""
            if (
                account is not None
                and account.owner == SOLANA_DEX_PROGRAMS["byreal"][0]
                and len(raw) >= 51
                and raw[:8] == _anchor_discriminator("AmmConfig")
            ):
                rate = _u32(raw, 47)
                if rate < 1_000_000:
                    byreal_fee_rates[config_address] = rate
        discoveries = [
            replace(
                d,
                state=replace(
                    d.state,
                    pool_fee_bps=(
                        d.state.pool_trade_fee_rate
                        or byreal_fee_rates.get(d.state.fee_config or "", 0)
                    )
                    / 100,
                    pool_fee_source=(
                        "byreal-pool-override"
                        if d.state.pool_trade_fee_rate
                        else "byreal-amm-config-account"
                    ),
                ),
            )
            if d.state.dex_id == "byreal"
            and (d.state.pool_trade_fee_rate or d.state.fee_config in byreal_fee_rates)
            else d
            for d in discoveries
        ]

        with self._state_lock:
            for discovery in discoveries:
                self._pool_states[discovery.pool_address] = discovery.state
                if discovery.dex_id in {"raydium-cpmm", "raydium-clmm"}:
                    self._onchain_candidates[discovery.pool_address] = discovery.state
                pool_account = accounts.get(discovery.pool_address)
                if discovery.dex_id == "meteora-dlmm" and pool_account is not None:
                    self._meteora_pool_raw[discovery.pool_address] = (
                        pool_account.data,
                        pool_account_slots.get(
                            discovery.pool_address, pool_snapshot_slot
                        ),
                        _utc_now(),
                    )
                pool_slot = pool_account_slots.get(
                    discovery.pool_address, pool_snapshot_slot
                )
                if pool_slot:
                    self._pool_slots[discovery.pool_address] = pool_slot
                self._pool_state_updated_at[discovery.pool_address] = _utc_now()

                program_id = SOLANA_DEX_PROGRAMS.get(discovery.dex_id, (None, ""))[0]
                if program_id:
                    self._pool_program_owners[discovery.pool_address] = program_id
            for address, (
                pool_address, expected_start, dex_id, tick_spacing
            ) in tick_array_expected.items():
                decoded = arrays_by_address.get(address)
                if decoded is None:
                    continue
                self._tick_arrays[address] = decoded
                self._tick_array_expected_starts[address] = (pool_address, expected_start)
                account_slot = tick_account_slots.get(address, tick_snapshot_slot)
                if account_slot:
                    self._tick_array_slots[address] = account_slot
                self._tick_array_updated_at[address] = _utc_now()
            for address, pool_refs in fee_config_expected.items():
                if any(pool_address in fee_rates_by_pool for pool_address, _ in pool_refs):
                    account_slot = tick_account_slots.get(address, tick_snapshot_slot)
                    if account_slot:
                        self._clmm_fee_config_slots[address] = account_slot
            for address, account in accounts.items():
                raw = account.data
                if address in target_pool_addresses or address in concentrated_pool_addresses:
                    continue
                if address in mints and len(raw) >= 45:
                    self._mint_raw_data[address] = raw
                    account_slot = pool_account_slots.get(address, pool_snapshot_slot)
                    self._mint_slots[address] = account_slot
                    self._mint_decimals[address] = raw[44]
                    self._mint_programs[address] = account.owner
                    if len(raw) >= 44:
                        self._mint_supplies[address] = _u64(raw, 36)
                    if account.owner == SPL_TOKEN_PROGRAM_ID:
                        self._mint_transfer_fee_configs[address] = None
                        self._mint_transfer_fee_known[address] = True
                    elif account.owner == TOKEN_2022_PROGRAM_ID:
                        config, parsed = parse_token_2022_transfer_fee_config(raw)
                        self._mint_transfer_fee_configs[address] = config
                        self._mint_transfer_fee_known[address] = parsed
                    else:
                        self._mint_transfer_fee_known[address] = False
                elif address in vaults and len(raw) >= 72:
                    self._vault_amounts[address] = float(_u64(raw, 64))
                    self._vault_raw_amounts[address] = _u64(raw, 64)
                    self._vault_slots[address] = pool_account_slots.get(
                        address, pool_snapshot_slot
                    )
                    self._vault_updated_at[address] = _utc_now()
            snapshots = [
                self._snapshot_from_onchain_state(discovery.pool_address, discovery.state)
                for discovery in discoveries
                if f"solana:{discovery.dex_id}:{discovery.pool_address}" not in self.markets
                and discovery.state.mint_a
                and discovery.state.mint_b
            ]
            self._canonicalize_market_program_owners()
        if snapshots:
            self._merge(snapshots)
        else:
            self._refresh_account_descriptors()
        self._apply_protocol_fee_updates(
            {
                address: (state.pool_fee_bps, ONCHAIN_POOL_FEE_SOURCES[state.dex_id])
                for address, state in self._pool_states.items()
                if state.dex_id in ONCHAIN_POOL_FEE_SOURCES
                and state.pool_fee_bps is not None
            }
        )

    def _canonicalize_market_program_owners(self) -> None:
        """Use the on-chain owner to collapse API aliases for known pool programs."""

        for market_id, market in tuple(self.markets.items()):
            owner = self._pool_program_owners.get(market.pool_address)
            canonical_dex = SOLANA_DEX_OWNER_TO_ID.get(owner or "")
            if canonical_dex is None or market.dex_id == canonical_dex:
                continue
            canonical_id = f"solana:{canonical_dex}:{market.pool_address}"
            candidate = DexMarketSnapshot(
                **{
                    **market.__dict__,
                    "market_id": canonical_id,
                    "dex_id": canonical_dex,
                }
            )
            previous = self.markets.get(canonical_id)
            self.markets[canonical_id] = _preserve_fee_metadata(previous, candidate)
            if market_id != canonical_id:
                del self.markets[market_id]
        self.stats.discovered_pools = len(self.markets)

    def _eligible_mints(self) -> set[str]:
        counts = Counter(
            mint
            for market in self.markets.values()
            if self._pool_is_active(market)
            for mint in {market.base_mint, market.quote_mint}
        )
        return {mint for mint, count in counts.items() if count >= 2}

    def _eligible_markets(self) -> tuple[DexMarketSnapshot, ...]:
        eligible_mints = self._eligible_mints()
        return tuple(
            market
            for market in self.markets.values()
            if (
                self._pool_is_active(market)
                and ({market.base_mint, market.quote_mint} & eligible_mints)
            )
        )

    def _sync_api_stats(self) -> None:
        self.stats.api_requests = self.client.api_requests
        self.stats.api_successes = self.client.api_successes
        self.stats.api_failures = self.client.api_failures
        self.stats.api_rate_limits = self.client.api_rate_limits
        self.stats.last_api_success_at = self.client.last_api_success_at
        self.stats.last_api_error_at = self.client.last_api_error_at
        self.stats.dexscreener_requests = self.secondary_client.api_requests
        self.stats.dexscreener_successes = self.secondary_client.api_successes
        self.stats.dexscreener_failures = self.secondary_client.api_failures
        if self.onchain_discovery is not None:
            self.stats.onchain_discovery_requests = self.onchain_discovery.rpc_requests
            self.stats.onchain_discovery_failures = self.onchain_discovery.rpc_failures
        self.stats.onchain_catalog_pools = len(self._pool_states)

    def _apply_protocol_fee_updates(self, updates: Mapping[str, tuple[float, str]]) -> None:
        if not updates:
            return
        changed = False
        with self._state_lock:
            for market_id, market in tuple(self.markets.items()):
                update = updates.get(market.pool_address)
                if update is None:
                    continue
                fee_bps, source = update
                candidate = DexMarketSnapshot(
                    **{
                        **market.__dict__,
                        "pool_fee_bps": fee_bps,
                        "pool_fee_source": source,
                    }
                )
                selected = _preserve_fee_metadata(market, candidate)
                if (
                    selected.pool_fee_bps != market.pool_fee_bps
                    or selected.pool_fee_source != market.pool_fee_source
                ):
                    self.markets[market_id] = selected
                    changed = True
        if changed:
            self._refresh_route_opportunities()

    def _clear_protocol_fee(self, pool_address: str, source: str) -> None:
        """Invalidate a protocol-derived fee after its on-chain account fails validation."""

        changed = False
        with self._state_lock:
            for market_id, market in tuple(self.markets.items()):
                if market.pool_address != pool_address or market.pool_fee_source != source:
                    continue
                self.markets[market_id] = DexMarketSnapshot(
                    **{**market.__dict__, "pool_fee_bps": None, "pool_fee_source": None}
                )
                changed = True
        if changed:
            self._refresh_route_opportunities()

    def _pumpswap_fee_updates(
        self, fee_config: PumpSwapFeeConfig, pool_addresses: set[str]
    ) -> dict[str, tuple[float, str]]:
        updates: dict[str, tuple[float, str]] = {}
        components_by_pool: dict[str, dict[str, int]] = {}
        for address in pool_addresses:
            state = self._pool_states.get(address)
            if (
                state is None
                or state.dex_id != "pumpswap"
                or state.creator is None
            ):
                continue
            try:
                canonical_creator = find_program_address(
                    [b"pool-authority", _base58_decode(state.mint_a)], PUMP_PROGRAM_ID
                )
                canonical = state.creator == canonical_creator
                market_cap = None
                if canonical:
                    if state.vault_a is None or state.vault_b is None:
                        continue
                    base_reserve = self._vault_raw_amounts.get(state.vault_a)
                    quote_reserve = self._vault_raw_amounts.get(state.vault_b)
                    base_supply = self._mint_supplies.get(state.mint_a)
                    if (
                        base_reserve is None
                        or quote_reserve is None
                        or base_supply is None
                        or base_reserve <= 0
                        or base_supply <= 0
                    ):
                        continue
                    effective_quote_reserve = quote_reserve + state.virtual_quote_reserves
                    if effective_quote_reserve <= 0:
                        continue
                    market_cap = base_supply * effective_quote_reserve // base_reserve
                fees = fee_config.fees_for_pool(
                    canonical=canonical,
                    market_cap=market_cap,
                    quote_mint=state.mint_b,
                )
            except (ValueError, SolanaRpcError) as exc:
                self.stats.last_fee_error = f"PumpSwap fee unavailable for {address}: {exc}"
                continue
            component_map = {
                "lp": fees[0],
                "protocol": fees[1],
                "creator": fees[2],
            }
            components_by_pool[address] = component_map
            updates[address] = (float(sum(fees)), "pumpswap-fee-config")
        self._pumpswap_fee_components_by_pool = components_by_pool
        return updates

    def _pump_fun_fee_updates(
        self, fee_config: PumpSwapFeeConfig, pool_addresses: set[str]
    ) -> dict[str, tuple[float, str]]:
        updates: dict[str, tuple[float, str]] = {}
        for address in pool_addresses:
            state = self._pool_states.get(address)
            if (
                state is None
                or state.dex_id != "pump-fun"
                or state.mint_b != WRAPPED_SOL_MINT
                or state.virtual_quote_reserves <= 0
                or state.virtual_token_reserves <= 0
            ):
                continue
            base_supply = self._mint_supplies.get(state.mint_a)
            if base_supply is None or base_supply <= 0:
                continue
            market_cap = base_supply * state.virtual_quote_reserves // state.virtual_token_reserves
            try:
                fees = fee_config.fees_for_bonding_curve(market_cap)
            except SolanaRpcError as exc:
                self.stats.last_fee_error = (
                    f"Pump bonding-curve fee unavailable for {address}: {exc}"
                )
                continue
            updates[address] = (float(sum(fees)), "pump-fun-fee-config")
        return updates

    def _refresh_pumpswap_fee_rates(self) -> None:
        config = self._pumpswap_fee_config
        if config is None:
            return
        targets = {
            market.pool_address
            for market in self.markets.values()
            if market.dex_id in {"pumpswap", "pump-fun"}
        }
        updates = self._pumpswap_fee_updates(
            config,
            {
                address
                for address in targets
                if self._pool_states.get(address, None) is not None
                and self._pool_states[address].dex_id == "pumpswap"
            },
        )
        updates.update(self._pump_fun_fee_updates(config, targets))
        self._apply_protocol_fee_updates(updates)

    def _resolve_protocol_fees(self) -> None:
        """Resolve reported protocol fees while preserving unknown fee state."""

        self.stats.last_fee_error = None
        markets = tuple(self.markets.values())
        updates: dict[str, tuple[float, str]] = {}
        pump_targets = {
            market.pool_address for market in markets if market.dex_id in {"pumpswap", "pump-fun"}
        }
        if pump_targets:
            self.stats.fee_resolution_requests += 1
            try:
                self._pumpswap_fee_config = self._pumpswap_fee_discovery.fee_config()
                updates.update(
                    self._pumpswap_fee_updates(
                        self._pumpswap_fee_config,
                        {
                            address
                            for address in pump_targets
                            if self._pool_states.get(address) is not None
                            and self._pool_states[address].dex_id == "pumpswap"
                        },
                    )
                )
                updates.update(self._pump_fun_fee_updates(self._pumpswap_fee_config, pump_targets))
            except Exception as exc:
                self.stats.fee_resolution_failures += 1
                self.stats.last_fee_error = f"Pump fee-config resolution failed: {exc}"
            else:
                self.stats.fee_resolution_successes += len(
                    {address for address in updates if address in pump_targets}
                )

        raydium_targets = {
            market.pool_address
            for market in markets
            if normalize_dex_id(market.dex_id) in {"raydium-cpmm", "raydium-clmm"}
        }
        if raydium_targets:
            self.stats.fee_resolution_requests += 1
            try:
                rates = self._raydium_fee_discovery.fee_rates(raydium_targets)
            except Exception as exc:
                self.stats.fee_resolution_failures += 1
                self.stats.last_fee_error = f"Raydium fee resolution failed: {exc}"
            else:
                self.stats.fee_resolution_successes += len(rates)
                updates.update(
                    {
                        address: (float(fee_bps), "raydium-api-v3")
                        for address, fee_bps in rates.items()
                    }
                )
        updates.update(
            {
                address: (state.pool_fee_bps, ONCHAIN_POOL_FEE_SOURCES[state.dex_id])
                for address, state in self._pool_states.items()
                if state.dex_id in ONCHAIN_POOL_FEE_SOURCES and state.pool_fee_bps is not None
            }
        )
        self._apply_protocol_fee_updates(updates)

    def _account_descriptors_snapshot(self) -> dict[str, str]:
        with self._state_lock:
            return dict(self._account_descriptors)

    def _register_account(self, address: str, encoding: str, role: tuple[str, str]) -> None:
        if not address:
            return
        with self._state_lock:
            self._account_descriptors[address] = encoding
            self._account_roles[address] = role

    def _refresh_account_descriptors(self) -> None:
        """Rebuild bounded mint, vault, fee, and concentrated tick subscriptions."""

        ranked = sorted(
            self._eligible_markets(),
            key=lambda market: (
                market.liquidity_usd or 0.0,
                market.volume_24h_usd or 0.0,
            ),
            reverse=True,
        )
        desired: dict[str, str] = {PUMPSWAP_FEE_CONFIG: "base64"}
        roles: dict[str, tuple[str, str]] = {
            PUMPSWAP_FEE_CONFIG: ("fee_config", PUMPSWAP_FEE_CONFIG)
        }
        tick_array_expected_starts: dict[str, tuple[str, int]] = {}
        candidate_markets = sorted(
            (
                self.markets.get(f"solana:{state.dex_id}:{pool_address}")
                for pool_address, state in self._onchain_candidates.items()
            ),
            key=lambda market: (
                market is not None and market.quote_price_usd is not None,
                (market.liquidity_usd or 0.0) if market is not None else 0.0,
            ),
            reverse=True,
        )
        candidate_limit = max(1, self.max_account_subscriptions // 4)
        selected = [market for market in candidate_markets[:candidate_limit] if market]
        selected.extend(ranked[: self.max_monitored_pools])
        selected_addresses = {market.pool_address for market in selected}
        for pool_address, state in self._onchain_candidates.items():
            if pool_address in selected_addresses:
                continue
            market = self.markets.get(f"solana:{state.dex_id}:{pool_address}")
            if market is None:
                market = self._snapshot_from_onchain_state(pool_address, state)
            selected.append(market)
            if len(selected) >= self.max_monitored_pools:
                break
        for market in selected:
            state = self._pool_states.get(market.pool_address)
            if state is not None:
                if state.dex_id == "raydium-launchlab" and state.curve_config:
                    desired[state.curve_config] = "base64"
                    roles[state.curve_config] = ("launchlab_config", state.curve_config)
                for vault in (state.vault_a, state.vault_b):
                    if vault and vault not in desired:
                        desired[vault] = "jsonParsed"
                        roles[vault] = ("vault", market.pool_address)
                if state.dex_id == "meteora-dlmm" and state.active_id is not None:
                    active_array = state.active_id // METEORA_BINS_PER_ARRAY
                    try:
                        pool_bytes = _base58_decode(market.pool_address)
                    except ValueError:
                        pool_bytes = b""
                    if len(pool_bytes) == 32:
                        bitmap_address = find_program_address(
                            (b"bitmap", pool_bytes),
                            SOLANA_DEX_PROGRAM_OWNERS["meteora-dlmm"],
                        )
                        desired[bitmap_address] = "base64"
                        roles[bitmap_address] = ("dlmm_bitmap", market.pool_address)
                        # Subscribe around the active array in both directions.
                        # Missing or stale arrays keep the route unavailable.
                        for index in range(active_array - 2, active_array + 3):
                            address = find_program_address(
                                (
                                    b"bin_array",
                                    pool_bytes,
                                    index.to_bytes(8, "little", signed=True),
                                ),
                                SOLANA_DEX_PROGRAM_OWNERS["meteora-dlmm"],
                            )
                            if address not in desired:
                                desired[address] = "base64"
                                roles[address] = ("dlmm_bin_array", market.pool_address)
            for mint in (market.base_mint, market.quote_mint):
                if mint not in desired:
                    desired[mint] = "base64"
                    roles[mint] = ("mint", mint)
            if market.dex_id in {
                "pump-fun",
                "raydium-launchlab",
                "byreal",
                "raydium-cpmm",
                "raydium-clmm",
            }:
                desired[market.pool_address] = "base64"
                roles[market.pool_address] = ("pool_state", market.pool_address)
            elif market.dex_id == "meteora-damm-v2":
                desired[market.pool_address] = "base64"
                roles[market.pool_address] = ("meteora_damm_v2_pool", market.pool_address)
            elif market.dex_id == "meteora-dbc":
                desired[market.pool_address] = "base64"
                roles[market.pool_address] = ("meteora_dbc_pool", market.pool_address)
            if (
                state is not None
                and state.dex_id in {"raydium-cpmm", "raydium-clmm", "pancakeswap-clmm"}
                and state.fee_config_address
            ):
                desired[state.fee_config_address] = "base64"
                roles[state.fee_config_address] = (
                    "clmm_fee_config",
                    state.fee_config_address,
                )
            if (
                state is not None
                and state.dex_id in {"raydium-clmm", "orca-whirlpool", "pancakeswap-clmm"}
                and state.tick_spacing is not None
                and state.tick_current_index is not None
            ):
                try:
                    tick_addresses = _concentrated_tick_array_addresses(
                        state.dex_id,
                        market.pool_address,
                        state.tick_current_index,
                        state.tick_spacing,
                        radius=1,
                    )
                except ValueError:
                    tick_addresses = {}
                for tick_address, start_index in tick_addresses.items():
                    desired[tick_address] = "base64"
                    roles[tick_address] = ("tick_array", market.pool_address)
                    tick_array_expected_starts[tick_address] = (
                        market.pool_address,
                        start_index,
                    )
        for pool_address, state in self._pool_states.items():
            if state.dex_id == "meteora-dbc" and state.config_address:
                desired[state.config_address] = "base64"
                roles[state.config_address] = ("dbc_config", pool_address)
        if len(desired) > self.max_account_subscriptions:
            desired = dict(list(desired.items())[: self.max_account_subscriptions])
            roles = {address: roles[address] for address in desired}
        self._account_descriptors = desired
        self._account_roles = roles
        active_tick_array_expected_starts = {
            address: tick_array_expected_starts[address]
            for address, role in roles.items()
            if role[0] == "tick_array" and address in tick_array_expected_starts
        }
        previous_tick_arrays = self._tick_array_expected_starts
        for address in set(previous_tick_arrays) | set(active_tick_array_expected_starts):
            if previous_tick_arrays.get(address) != active_tick_array_expected_starts.get(address):
                self._tick_arrays.pop(address, None)
                self._tick_array_slots.pop(address, None)
                self._tick_array_updated_at.pop(address, None)
        self._tick_array_expected_starts = active_tick_array_expected_starts

    @staticmethod
    def _raw_account_data(data: object) -> bytes | None:
        if isinstance(data, dict):
            data = data.get("data")
        if not isinstance(data, list) or len(data) != 2 or data[1] != "base64":
            return None
        try:
            return base64.b64decode(data[0])
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _parsed_token_amount(data: object) -> float | None:
        if not isinstance(data, dict):
            return None
        if "data" in data and isinstance(data["data"], dict):
            data = data["data"]
        parsed = data.get("parsed") or {}
        info = parsed.get("info") or {}
        token_amount = info.get("tokenAmount") or {}
        value = token_amount.get("amount")
        if value is None:
            value = token_amount.get("uiAmountString")
            if value is None:
                value = token_amount.get("uiAmount")
            if value is not None and token_amount.get("decimals") is not None:
                value = float(value) * 10 ** int(token_amount["decimals"])
        try:
            return float(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    @classmethod
    def _parsed_token_raw_amount(cls, data: object) -> int | None:
        if isinstance(data, dict):
            if "data" in data and isinstance(data["data"], dict):
                data = data["data"]
            parsed = data.get("parsed") or {}
            info = parsed.get("info") or {}
            token_amount = info.get("tokenAmount") or {}
            raw_amount = token_amount.get("amount")
            if raw_amount is not None:
                try:
                    return int(raw_amount)
                except (TypeError, ValueError):
                    return None
        raw = cls._raw_account_data(data)
        if raw is not None and len(raw) >= 72:
            return _u64(raw, 64)
        return None

    @staticmethod
    def _orient_price(
        market: DexMarketSnapshot, state: OnchainPoolState, price_a_to_b: float
    ) -> float | None:
        if market.base_mint == state.mint_a and market.quote_mint == state.mint_b:
            return price_a_to_b
        if market.base_mint == state.mint_b and market.quote_mint == state.mint_a:
            return 1.0 / price_a_to_b if price_a_to_b > 0 else None
        return None

    def _spot_price(self, market: DexMarketSnapshot, state: OnchainPoolState) -> float | None:
        decimals_a = state.decimals_a
        decimals_b = state.decimals_b
        if decimals_a is None:
            decimals_a = self._mint_decimals.get(state.mint_a)
        if decimals_b is None:
            decimals_b = self._mint_decimals.get(state.mint_b)
        if decimals_a is None or decimals_b is None:
            return None
        if state.sqrt_price_x64 is not None and state.sqrt_price_x64 > 0:
            raw_price = (state.sqrt_price_x64 / 2**64) ** 2
            raw_price *= 10 ** (decimals_a - decimals_b)
            return self._orient_price(market, state, raw_price)
        if state.active_id is not None and state.bin_step is not None:
            raw_price = (1.0 + state.bin_step / 10_000.0) ** state.active_id
            raw_price *= 10 ** (decimals_a - decimals_b)
            return self._orient_price(market, state, raw_price)
        if (
            state.dex_id == "pump-fun"
            and state.virtual_quote_reserves > 0
            and state.virtual_token_reserves > 0
        ):
            raw_price = state.virtual_quote_reserves / state.virtual_token_reserves
            raw_price *= 10 ** (decimals_a - decimals_b)
            return self._orient_price(market, state, raw_price)
        if state.vault_a and state.vault_b:
            amount_a = self._vault_amounts.get(state.vault_a)
            amount_b = self._vault_amounts.get(state.vault_b)
            if amount_a and amount_b:
                if state.dex_id == "pumpswap":
                    amount_b += state.virtual_quote_reserves
                    if amount_b <= 0:
                        return None
                human_a = amount_a / 10**decimals_a
                human_b = amount_b / 10**decimals_b
                if human_a > 0 and human_b > 0:
                    return self._orient_price(market, state, human_b / human_a)
        return None

    def _apply_onchain_price(self, market_id: str, price_native: float, now: pd.Timestamp) -> None:
        market = self.markets.get(market_id)
        if market is None or price_native <= 0:
            return
        price_usd = (
            price_native * market.quote_price_usd
            if market.quote_price_usd is not None
            else market.price_usd
        )
        state = self._pool_states.get(market.pool_address)
        liquidity_usd = (
            self._pool_liquidity_usd(market, state, price_native) if state is not None else None
        )
        self.markets[market_id] = DexMarketSnapshot(
            **{
                **market.__dict__,
                "price_native": price_native,
                "price_usd": price_usd,
                "liquidity_usd": liquidity_usd or market.liquidity_usd,
                "source": "solana-account-notification",
                "observed_at": now,
                "onchain_last_update_at": now,
            }
        )
        self.stats.onchain_price_updates += 1

    def _apply_pool_state(
        self, pool_address: str, state: OnchainPoolState, slot: int | None = None
    ) -> None:
        state = self._attach_curve_market_identity(pool_address, state)
        if state is None:
            return
        with self._state_lock:
            if slot is not None and slot > 0:
                self._current_slot = max(self._current_slot or 0, slot)
                self._current_slot_updated_at = _utc_now()
            if state.dex_id == "meteora-damm-v2":
                state = self._resolve_damm_pool_fee(state, slot)
            if state.dex_id == "meteora-dbc" and slot is not None:
                state = replace(state, dbc_slot=slot)
            previous_slot = self._pool_slots.get(pool_address)
            if slot and previous_slot is not None and slot < previous_slot:
                return
            if slot is not None and slot >= 0:
                self._pool_state_slots[pool_address] = slot
            if state.dex_id == "meteora-dbc":
                config = self._dbc_configs.get(state.config_address or "")
                if config is None:
                    self._pool_states[pool_address] = state
                    if state.config_address:
                        self._register_account(
                            state.config_address, "base64", ("dbc_config", pool_address)
                        )
                        self._refresh_account_descriptors()
                    return
                state = replace(
                    state,
                    mint_b=config.quote_mint,
                    pool_fee_bps=None,
                    pool_fee_numerator=None,
                    collect_fee_mode=config.collect_fee_mode,
                    dbc_config_state=config,
                )
                try:
                    if (
                        config.activation_type == 0
                        and config.period_frequency > 0
                        and state.dbc_slot <= 0
                    ):
                        raise ValueError("DBC fee scheduler requires the current pool slot")
                    current_point = (
                        state.dbc_slot
                        if config.activation_type == 0
                        else int(time.time())
                    )
                    active_fee_numerator = meteora_dbc_fee_numerator(
                        cliff_fee_numerator=config.fee_numerator,
                        fee_mode=config.fee_mode,
                        activation_point=state.dbc_activation_point,
                        current_point=current_point,
                        period_frequency=config.period_frequency,
                        number_of_periods=config.number_of_periods,
                        reduction_factor=config.reduction_factor,
                        volatility_accumulator=state.dbc_volatility_accumulator,
                        variable_fee_control=config.variable_fee_control,
                        bin_step=config.bin_step,
                        max_volatility_accumulator=config.max_volatility_accumulator,
                    )
                except ValueError:
                    active_fee_numerator = None
                state = replace(
                    state,
                    pool_fee_numerator=active_fee_numerator,
                    pool_fee_bps=(
                        active_fee_numerator * 10_000 / 1_000_000_000
                        if active_fee_numerator is not None
                        else None
                    ),
                )
            previous_slot = self._pool_slots.get(pool_address)
            if slot and previous_slot is not None and slot < previous_slot:
                return
            previous_state = self._pool_states.get(pool_address)
            if state.dex_id == "raydium-launchlab":
                config_address = state.curve_config or ""
                if config_address in self._launchlab_config_fees:
                    config = self._launchlab_config_fees[config_address]
                    state = replace(
                        state,
                        curve_type=config[0] if config is not None else None,
                        curve_fee_rate=config[1] if config is not None else None,
                        pool_fee_bps=config[1] / 100.0 if config is not None else None,
                    )
                elif (
                    previous_state is not None
                    and previous_state.dex_id == "raydium-launchlab"
                    and previous_state.curve_config == state.curve_config
                    and previous_state.curve_fee_rate is not None
                ):
                    state = replace(
                        state,
                        curve_type=previous_state.curve_type,
                        curve_fee_rate=previous_state.curve_fee_rate,
                        pool_fee_bps=previous_state.pool_fee_bps,
                    )
            if (
                state.dex_id in {"raydium-cpmm", "raydium-clmm", "pancakeswap-clmm"}
                and state.fee_rate_numerator is None
                and state.fee_config_valid is not False
                and previous_state is not None
                and state.fee_config_address == previous_state.fee_config_address
            ):
                state = replace(
                    state,
                    fee_rate_numerator=previous_state.fee_rate_numerator,
                    fee_config_valid=previous_state.fee_config_valid,
                    pool_fee_bps=(
                        previous_state.pool_fee_bps
                        if state.dynamic_fee_active is False
                        else None
                    ),
                )
            if state.dex_id == "pancakeswap-clmm" and state.fee_config_valid is False:
                self._clear_protocol_fee(
                    pool_address, ONCHAIN_POOL_FEE_SOURCES["pancakeswap-clmm"]
                )
            if state.dynamic_fee_active is True:
                state = replace(state, pool_fee_bps=None)
            self._pool_states[pool_address] = state
            self._pool_state_updated_at[pool_address] = _utc_now()
            if slot:
                self._pool_slots[pool_address] = slot
            program_id = SOLANA_DEX_PROGRAMS.get(state.dex_id, (None, ""))[0]
            if program_id:
                self._pool_program_owners[pool_address] = program_id
            fee_source = ONCHAIN_POOL_FEE_SOURCES.get(state.dex_id)
            if fee_source is not None and state.pool_fee_bps is not None:
                self._apply_protocol_fee_updates({pool_address: (state.pool_fee_bps, fee_source)})
            market_id = f"solana:{state.dex_id}:{pool_address}"
            subscribed_pool_state = self._account_roles.get(pool_address) == (
                "pool_state",
                pool_address,
            )
            if market_id not in self.markets:
                self._onchain_candidates[pool_address] = state
                self._merge([self._snapshot_from_onchain_state(pool_address, state)])
            elif pool_address in self._onchain_candidates or subscribed_pool_state:
                self._onchain_candidates[pool_address] = state
            monitored = (
                pool_address in set(self._prioritized_addresses()) or subscribed_pool_state
            )
            if not monitored:
                self._refresh_route_opportunities()
                return
            for market_id, market in self.markets.items():
                if market.pool_address != pool_address:
                    continue
                if state.decimals_a is not None:
                    self._mint_decimals[state.mint_a] = state.decimals_a
                if state.decimals_b is not None:
                    self._mint_decimals[state.mint_b] = state.decimals_b
                price = self._spot_price(market, state)
                if price is not None:
                    self._apply_onchain_price(market_id, price, _utc_now())
            self._refresh_account_descriptors()
            if state.dex_id in {"pumpswap", "pump-fun"}:
                self._refresh_pumpswap_fee_rates()
            self._refresh_route_opportunities()

    def _resolve_damm_pool_fee(
        self, state: OnchainPoolState, observed_slot: int | None = None
    ) -> OnchainPoolState:
        """Set dashboard fee metadata from the active DAMM v2 fee schedule."""

        if state.pool_fee_numerator is None:
            return replace(state, pool_fee_bps=None)
        point = (
            (self._current_slot or observed_slot)
            if state.damm_activation_type == 0
            else int(time.time())
        )
        fee_state = MeteoraDammV2CompoundingState(
            reserve_a=state.reserve_a or 1,
            reserve_b=state.reserve_b or 1,
            fee_numerator=state.pool_fee_numerator,
            protocol_fee_percent=state.protocol_fee_percent,
            compounding_fee_bps=state.compounding_fee_bps,
            volatility_accumulator=state.damm_volatility_accumulator,
            variable_fee_control=state.damm_variable_fee_control,
            bin_step=state.damm_bin_step,
            max_volatility_accumulator=state.damm_max_volatility_accumulator,
            maximum_fee_numerator=state.damm_max_fee_numerator,
            base_fee_mode=state.damm_base_fee_mode,
            activation_point=state.damm_activation_point,
            activation_type=state.damm_activation_type,
            fee_period_frequency=state.damm_fee_period_frequency,
            fee_number_of_periods=state.damm_fee_number_of_periods,
            fee_reduction_factor=state.damm_fee_reduction_factor,
            sqrt_price_step_bps=state.damm_sqrt_price_step_bps,
            scheduler_expiration_duration=state.damm_scheduler_expiration_duration,
            init_sqrt_price_x64=state.damm_init_sqrt_price_x64,
            current_sqrt_price_x64=state.damm_current_sqrt_price_x64,
            current_slot=self._current_slot or observed_slot,
        )
        try:
            numerator = meteora_damm_v2_fee_numerator(fee_state, point)
        except (UnsupportedPoolState, ValueError):
            return replace(state, pool_fee_bps=None)
        return replace(state, pool_fee_bps=numerator * 10_000 / 1_000_000_000)

    async def _slot_update(self, slot: int) -> None:
        if slot <= 0:
            return
        with self._state_lock:
            if self._current_slot is not None and slot <= self._current_slot:
                return
            self._current_slot = slot
            self._current_slot_updated_at = _utc_now()
            updates: dict[str, tuple[float, str]] = {}
            for address, state in tuple(self._pool_states.items()):
                if state.dex_id != "meteora-damm-v2":
                    continue
                resolved = self._resolve_damm_pool_fee(state, slot)
                self._pool_states[address] = resolved
                if resolved.pool_fee_bps is not None:
                    updates[address] = (
                        resolved.pool_fee_bps,
                        ONCHAIN_POOL_FEE_SOURCES["meteora-damm-v2"],
                    )
            self._apply_protocol_fee_updates(updates)

    async def _account_update(self, address: str, slot: int, data: object) -> None:
        if slot > 0:
            with self._state_lock:
                self._current_slot = max(self._current_slot or 0, slot)
                self._current_slot_updated_at = _utc_now()
        role = self._account_roles.get(address)
        if role is None:
            return
        kind, key = role
        if kind == "tick_array":
            raw = self._raw_account_data(data)
            account_owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            state = self._pool_states.get(key)
            expected = self._tick_array_expected_starts.get(address)
            if state is None or expected is None or expected[0] != key:
                return
            previous_slot = self._tick_array_slots.get(address)
            if previous_slot is not None and slot < previous_slot:
                return
            expected_owner = SOLANA_DEX_PROGRAM_OWNERS.get(state.dex_id)
            decoded = (
                _decode_concentrated_tick_array(
                    state.dex_id, raw, key, state.tick_spacing or 0
                )
                if raw is not None
                else None
            )
            if (
                account_owner != expected_owner
                or decoded is None
                or decoded.start_tick_index != expected[1]
            ):
                self._tick_arrays.pop(address, None)
                self._tick_array_slots[address] = slot
                self._tick_array_updated_at.pop(address, None)
                self._refresh_route_opportunities()
                return
            self._tick_arrays[address] = decoded
            self._tick_array_slots[address] = slot
            self._tick_array_updated_at[address] = _utc_now()
            self._refresh_route_opportunities()
            return
        if kind == "clmm_fee_config":
            if address != key:
                return
            raw = self._raw_account_data(data)
            account_owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            matching_states = {
                pool_address: state
                for pool_address, state in self._pool_states.items()
                if state.dex_id in {"raydium-cpmm", "raydium-clmm", "pancakeswap-clmm"}
                and state.fee_config_address == key
            }
            if not matching_states:
                return
            previous_slot = self._clmm_fee_config_slots.get(key)
            if previous_slot is not None and slot < previous_slot:
                return
            self._clmm_fee_config_slots[key] = slot
            fee_updates: dict[str, tuple[float, str]] = {}
            for pool_address, state in matching_states.items():
                rate = None
                if raw is not None and account_owner == SOLANA_DEX_PROGRAM_OWNERS.get(state.dex_id):
                    if state.dex_id == "raydium-cpmm":
                        rate = _decode_raydium_cpmm_fee_rate(raw)
                    elif state.dex_id == "pancakeswap-clmm":
                        config = _decode_pancakeswap_clmm_amm_config(raw)
                        if config is not None and config.tick_spacing == state.tick_spacing:
                            rate = config.trade_fee_rate
                    else:
                        rate = _decode_raydium_clmm_fee_rate(raw)
                updated_state = replace(
                    state,
                    fee_rate_numerator=rate,
                    fee_config_valid=(rate is not None)
                    if state.dex_id == "pancakeswap-clmm"
                    else None,
                    pool_fee_bps=(
                        rate / 100.0
                        if rate is not None
                        and (
                            state.dex_id == "raydium-cpmm"
                            or state.dynamic_fee_active is False
                        )
                        else None
                    ),
                )
                self._pool_states[pool_address] = updated_state
                if rate is not None and (
                    state.dex_id == "raydium-cpmm" or state.dynamic_fee_active is False
                ):
                    fee_source = ONCHAIN_POOL_FEE_SOURCES[state.dex_id]
                    fee_updates[pool_address] = (rate / 100.0, fee_source)
                elif state.dex_id == "pancakeswap-clmm":
                    self._clear_protocol_fee(
                        pool_address, ONCHAIN_POOL_FEE_SOURCES["pancakeswap-clmm"]
                    )
            self._apply_protocol_fee_updates(fee_updates)
            self._refresh_route_opportunities()
            return
        if kind == "dlmm_bin_array":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            decoded = (
                _decode_meteora_bin_array(raw, owner=owner, expected_pool=key, slot=slot)
                if raw is not None
                else None
            )
            if decoded is None:
                self.stats.last_error = f"Meteora bin-array update rejected for {key}"
                return
            with self._state_lock:
                self._meteora_bin_arrays[(key, decoded.index)] = decoded
            self._refresh_route_opportunities()
            return
        if kind == "dlmm_bitmap":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            if (
                raw is None
                or owner != SOLANA_DEX_PROGRAM_OWNERS["meteora-dlmm"]
                or len(raw) != 8 + 32 + 2 * 12 * 8 * 8
                or raw[:8] != _anchor_discriminator("BinArrayBitmapExtension")
                or _pubkey(raw, 8) != key
            ):
                self.stats.last_error = f"Meteora bitmap update rejected for {key}"
                return
            with self._state_lock:
                self._meteora_bitmap_raw[key] = (raw, slot, _utc_now())
            self._refresh_route_opportunities()
            return
        if kind == "pool_state":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            dex_id = SOLANA_DEX_OWNER_TO_ID.get(owner)
            if raw is None or dex_id is None or self._pool_program_owners.get(key, owner) != owner:
                return
            state = _decode_onchain_pool(dex_id, raw)
            if state is not None:
                self._apply_pool_state(key, state, slot)
                if dex_id in {"pumpswap", "pump-fun"}:
                    self._refresh_pumpswap_fee_rates()
                elif dex_id == "byreal":
                    decoded = []
                    for _, raw_array in self.onchain_discovery.get_byreal_tick_arrays(key):
                        parsed = _byreal_array_ticks(raw_array)
                        if parsed is not None:
                            decoded.append(parsed)
                    self._byreal_tick_arrays[key] = tuple(decoded)
            return
        if kind == "launchlab_config":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            if raw is None or owner != SOLANA_DEX_PROGRAM_OWNERS["raydium-launchlab"]:
                return
            previous_slot = self._launchlab_config_slots.get(key)
            if previous_slot is not None and slot < previous_slot:
                return
            self._launchlab_config_slots[key] = slot
            config = _decode_launchlab_config(raw)
            self._launchlab_config_fees[key] = config
            affected = [
                (pool_address, state)
                for pool_address, state in self._pool_states.items()
                if state.dex_id == "raydium-launchlab" and state.curve_config == key
            ]
            for pool_address, state in affected:
                self._apply_pool_state(pool_address, state)
                if config is None:
                    for market_id, market in tuple(self.markets.items()):
                        if market.pool_address == pool_address:
                            self.markets[market_id] = DexMarketSnapshot(
                                **{
                                    **market.__dict__,
                                    "pool_fee_bps": None,
                                    "pool_fee_source": None,
                                }
                            )
            self._refresh_route_opportunities()
            return
        if kind == "meteora_damm_v2_pool":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            if raw is None or owner != SOLANA_DEX_PROGRAM_OWNERS["meteora-damm-v2"]:
                return
            state = _decode_onchain_pool("meteora-damm-v2", raw)
            if state is not None:
                self._apply_pool_state(key, state, slot)
            return
        if kind == "meteora_dbc_pool":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            if raw is None or owner != SOLANA_DEX_PROGRAM_OWNERS["meteora-dbc"]:
                return
            state = _decode_onchain_pool("meteora-dbc", raw)
            if state is not None:
                self._apply_pool_state(key, state, slot)
            return
        if kind == "dbc_config":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            config = (
                _decode_dbc_config(raw)
                if raw is not None and owner == SOLANA_DEX_PROGRAM_OWNERS["meteora-dbc"]
                else None
            )
            if config is None:
                self._dbc_configs.pop(address, None)
                pool_state = self._pool_states.get(key)
                if pool_state is not None:
                    self._pool_states[key] = replace(
                        pool_state,
                        pool_fee_bps=None,
                        pool_fee_numerator=None,
                        dbc_config_state=None,
                    )
                self._clear_protocol_fee(key, ONCHAIN_POOL_FEE_SOURCES["meteora-dbc"])
                return
            self._dbc_configs[address] = config
            pool_state = self._pool_states.get(key)
            if pool_state is not None:
                self._apply_pool_state(key, pool_state)
            return
        if kind == "fee_config":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            try:
                if owner != PUMP_FEES_PROGRAM_ID or raw is None:
                    raise SolanaRpcError("PumpSwap FeeConfig owner or data is invalid")
                fee_config = parse_pumpswap_fee_config(raw)
            except SolanaRpcError as exc:
                self.stats.last_fee_error = f"Pump FeeConfig update rejected: {exc}"
                self._pumpswap_fee_config = None
                self._pumpswap_fee_components_by_pool = {}
            else:
                self._pumpswap_fee_config = fee_config
                self._refresh_pumpswap_fee_rates()
            self._refresh_route_opportunities()
            return
        if kind == "mint":
            raw = self._raw_account_data(data)
            if raw is None or len(raw) < 45:
                return
            with self._state_lock:
                self._mint_raw_data[key] = raw
                self._mint_slots[key] = slot
                self._mint_decimals[key] = raw[44]
                if len(raw) >= 44:
                    self._mint_supplies[key] = _u64(raw, 36)
                owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
                if owner:
                    self._mint_programs[key] = owner
                if owner == SPL_TOKEN_PROGRAM_ID:
                    self._mint_transfer_fee_configs[key] = None
                    self._mint_transfer_fee_known[key] = True
                elif owner == TOKEN_2022_PROGRAM_ID:
                    config, parsed = parse_token_2022_transfer_fee_config(raw)
                    self._mint_transfer_fee_configs[key] = config
                    self._mint_transfer_fee_known[key] = parsed
                else:
                    self._mint_transfer_fee_known[key] = False
                states = tuple(self._pool_states.items())
                markets = tuple(self.markets.items())
                for pool_address, state in states:
                    for market_id, market in markets:
                        if market.pool_address == pool_address:
                            price = self._spot_price(market, state)
                            if price is not None:
                                self._apply_onchain_price(market_id, price, _utc_now())
                self._refresh_pumpswap_fee_rates()
                self._refresh_route_opportunities()
            return
        if kind != "vault":
            return
        amount = self._parsed_token_amount(data)
        raw_amount = self._parsed_token_raw_amount(data)
        if amount is None:
            if raw_amount is not None:
                amount = float(raw_amount)
        if amount is None:
            return
        with self._state_lock:
            previous_slot = self._vault_slots.get(address)
            if previous_slot is not None and slot < previous_slot:
                return
            self._vault_amounts[address] = amount
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            if raw_amount is not None:
                self._vault_raw_amounts[address] = raw_amount
            self._vault_slots[address] = slot
            self._vault_updated_at[address] = _utc_now()
            state = self._pool_states.get(key)
            if state is None:
                return
            for market_id, market in tuple(self.markets.items()):
                if market.pool_address != key:
                    continue
                price = self._spot_price(market, state)
                if price is not None:
                    self._apply_onchain_price(market_id, price, _utc_now())
            self._refresh_pumpswap_fee_rates()
            self._refresh_route_opportunities()

    def _merge(self, snapshots: Iterable[DexMarketSnapshot]) -> None:
        for snapshot in snapshots:
            if snapshot.price_usd is not None and snapshot.price_usd > 0:
                self._mint_prices_usd[snapshot.base_mint] = snapshot.price_usd
            if snapshot.quote_price_usd is not None and snapshot.quote_price_usd > 0:
                self._mint_prices_usd[snapshot.quote_mint] = snapshot.quote_price_usd
            previous = self.markets.get(snapshot.market_id)
            snapshot = _preserve_fee_metadata(previous, snapshot)
            if previous is not None and previous.onchain_last_update_at is not None:
                onchain_age = max(
                    0.0,
                    (_utc_now() - previous.onchain_last_update_at).total_seconds(),
                )
                if (
                    previous.source == "solana-account-notification"
                    and onchain_age <= ONCHAIN_PRICE_MAX_AGE_SECONDS
                ):
                    snapshot = DexMarketSnapshot(
                        **{
                            **snapshot.__dict__,
                            "price_usd": previous.price_usd,
                            "price_native": previous.price_native,
                            "source": previous.source,
                            "observed_at": previous.observed_at,
                            "onchain_last_update_at": previous.onchain_last_update_at,
                        }
                    )
                else:
                    snapshot = DexMarketSnapshot(
                        **{
                            **snapshot.__dict__,
                            "onchain_last_update_at": previous.onchain_last_update_at,
                        }
                    )
            self.markets[snapshot.market_id] = snapshot
        self.stats.discovered_pools = len(self.markets)
        eligible = self._eligible_markets()
        self.stats.eligible_pools = len(eligible)
        self.stats.monitored_pools = len(self._prioritized_addresses())
        self.stats.unique_tokens = len(
            {mint for market in eligible for mint in (market.base_mint, market.quote_mint)}
        )
        self.stats.eligible_tokens = len(self._eligible_mints())
        with self._state_lock:
            self._refresh_account_descriptors()
            self._refresh_route_opportunities()

    def _executable_pool_markets(self, now: pd.Timestamp) -> tuple[PoolMarket, ...]:
        markets: list[PoolMarket] = []
        monitored_addresses = set(self._prioritized_addresses()) | {
            key for kind, key in self._account_roles.values() if kind in {"vault", "tick_array"}
        }
        for pool_address, state in self._pool_states.items():
            if pool_address not in monitored_addresses:
                continue
            if state.dex_id not in {
                "raydium-cpmm",
                "pumpswap",
                "meteora-damm-v2",
                "meteora-dbc",
                "pump-fun",
                "raydium-launchlab",
                "meteora-dlmm",
                "byreal",
                "raydium-clmm",
                "orca-whirlpool",
                "pancakeswap-clmm",
            }:
                continue
            matching_snapshots = [
                market
                for market in self.markets.values()
                if market.pool_address == pool_address
                and {market.base_mint, market.quote_mint} == {state.mint_a, state.mint_b}
            ]
            snapshot = next(iter(matching_snapshots), None)
            if snapshot is None:
                continue
            if state.dex_id in {"raydium-clmm", "orca-whirlpool", "pancakeswap-clmm"}:
                if (
                    state.dynamic_fee_active is True
                    or (
                        state.dex_id in {"raydium-clmm", "pancakeswap-clmm"}
                        and state.dynamic_fee_active is not False
                    )
                    or state.fee_rate_numerator is None
                    or state.pool_fee_bps is None
                    or (
                        state.dex_id in {"raydium-clmm", "pancakeswap-clmm"}
                        and state.fee_mode != 0
                    )
                    or (
                        state.dex_id in {"raydium-clmm", "pancakeswap-clmm"}
                        and state.swaps_enabled is not True
                    )
                ):
                    continue
                observed_at = self._pool_state_updated_at.get(pool_address)
                slot = self._pool_slots.get(pool_address)
                if (
                    observed_at is None
                    or slot is None
                    or not 0
                    <= (now - observed_at).total_seconds()
                    <= ROUTE_STATE_MAX_AGE_SECONDS
                ):
                    continue
                decimals_a = state.decimals_a or self._mint_decimals.get(state.mint_a)
                decimals_b = state.decimals_b or self._mint_decimals.get(state.mint_b)
                if decimals_a is None or decimals_b is None:
                    continue
                arrays = [
                    self._tick_arrays[address]
                    for address, (array_pool, _) in self._tick_array_expected_starts.items()
                    if array_pool == pool_address and address in self._tick_arrays
                ]
                quote_state = _concentrated_state_from_arrays(state.dex_id, state, arrays)
                if quote_state is None:
                    continue

                def clmm_token(mint: str, decimals: int) -> SolanaToken:
                    owner = self._mint_programs.get(mint)
                    known = owner == SPL_TOKEN_PROGRAM_ID or self._mint_transfer_fee_known.get(
                        mint, False
                    )
                    transfer_config = self._mint_transfer_fee_configs.get(mint)
                    if transfer_config is not None and self._current_epoch is None:
                        transfer_config = None
                        known = False
                    return SolanaToken(
                        mint,
                        decimals,
                        transfer_fee_config=transfer_config,
                        transfer_fee_epoch=(
                            self._current_epoch if transfer_config is not None else None
                        ),
                        transfer_fee_known=known,
                    )

                if state.dex_id == "orca-whirlpool":
                    protocol, kind = DexProtocol.ORCA, PoolKind.WHIRLPOOL
                elif state.dex_id == "pancakeswap-clmm":
                    protocol, kind = DexProtocol.PANCAKESWAP, PoolKind.CLMM
                else:
                    protocol, kind = DexProtocol.RAYDIUM, PoolKind.CLMM
                metadata = PoolMetadata(
                    pool_address,
                    protocol,
                    kind,
                    clmm_token(state.mint_a, decimals_a),
                    clmm_token(state.mint_b, decimals_b),
                    state.pool_fee_bps,
                    liquidity_usd=snapshot.liquidity_usd,
                    active=True,
                    metadata={
                        "source": "verified_pool_and_tick_array_accounts",
                        "fee_source": ONCHAIN_POOL_FEE_SOURCES.get(state.dex_id),
                    },
                    fee_rate_numerator=state.fee_rate_numerator,
                    fee_rate_denominator=state.fee_rate_denominator,
                )
                markets.append(
                    PoolMarket(
                        metadata,
                        PoolStateSnapshot(slot, observed_at, quote_state),
                        ConcentratedLiquidityQuoteAdapter(),
                    )
                )
                continue
            if state.dex_id == "byreal":
                arrays = self._byreal_tick_arrays.get(pool_address, ())
                if (
                    self._pool_slots.get(pool_address, 0) <= 0
                    or state.status is None
                    or state.status & (1 << 4)
                    or state.decay_fee_flag is None
                    or state.decay_fee_flag & ((1 << 0) | (1 << 4))
                    or not state.pool_fee_bps
                    or state.sqrt_price_x64 is None
                    or state.tick_current is None
                    or state.tick_spacing is None
                    or state.liquidity is None
                    or not arrays
                ):
                    continue
                initialized = sorted(
                    {tick: net for _, ticks in arrays for tick, net in ticks}.items()
                )
                below = [tick for tick, _ in initialized if tick <= state.tick_current]
                above = [tick for tick, _ in initialized if tick > state.tick_current]
                if not below or not above:
                    continue
                lower, upper = _tick_sqrt_price_x64(max(below)), _tick_sqrt_price_x64(min(above))
                if not lower < state.sqrt_price_x64 < upper:
                    continue
                decimals_a, decimals_b = state.decimals_a, state.decimals_b
                if decimals_a is None or decimals_b is None:
                    continue

                def byreal_token(mint: str, decimals: int) -> SolanaToken:
                    fee_config = self._mint_transfer_fee_configs.get(mint)
                    known = self._mint_programs.get(
                        mint
                    ) == SPL_TOKEN_PROGRAM_ID or self._mint_transfer_fee_known.get(mint, False)
                    if fee_config is not None and self._current_epoch is None:
                        known, fee_config = False, None
                    return SolanaToken(
                        mint,
                        decimals,
                        transfer_fee_config=fee_config,
                        transfer_fee_epoch=self._current_epoch if fee_config is not None else None,
                        transfer_fee_known=known,
                    )

                metadata = PoolMetadata(
                    pool_address,
                    DexProtocol.BYREAL,
                    PoolKind.CLMM,
                    byreal_token(state.mint_a, decimals_a),
                    byreal_token(state.mint_b, decimals_b),
                    int(round(state.pool_fee_bps)),
                    liquidity_usd=snapshot.liquidity_usd,
                    metadata={
                        "source": "confirmed_byreal_pool_and_config",
                        "fee_source": state.pool_fee_source or "byreal-config",
                        "fee_components_bps": {"trade": int(round(state.pool_fee_bps))},
                    },
                )
                clmm = ConcentratedLiquidityState(
                    state.sqrt_price_x64,
                    (ConcentratedLiquiditySegment(lower, upper, state.liquidity),),
                )
                markets.append(
                    PoolMarket(
                        metadata,
                        PoolStateSnapshot(
                            self._pool_slots.get(pool_address, 0),
                            snapshot.onchain_last_update_at or snapshot.observed_at,
                            clmm,
                        ),
                        ConcentratedLiquidityQuoteAdapter(),
                    )
                )
                continue
            if state.dex_id in {"pump-fun", "raydium-launchlab"}:
                if (
                    state.curve_complete
                    or state.real_token_reserves <= 0
                    or state.virtual_token_reserves <= 0
                    or state.virtual_quote_reserves <= 0
                    or (state.dex_id == "pump-fun" and self._pumpswap_fee_config is None)
                    or (
                        state.dex_id == "raydium-launchlab"
                        and (
                            state.curve_type not in LAUNCHLAB_SUPPORTED_CURVE_TYPES
                            or state.curve_fee_rate is None
                        )
                    )
                ):
                    continue
                if state.dex_id == "pump-fun":
                    supply = self._mint_supplies.get(state.mint_a)
                    if not supply:
                        continue
                    market_cap = (
                        supply * state.virtual_quote_reserves // state.virtual_token_reserves
                    )
                    try:
                        protocol_fee, creator_fee = (
                            self._pumpswap_fee_config.fees_for_bonding_curve(market_cap)
                        )
                    except SolanaRpcError:
                        continue
                    fee_components = {"protocol": protocol_fee, "creator": creator_fee}
                    fee_denominator, protocol, fee_source = (
                        10_000,
                        DexProtocol.PUMP_FUN,
                        "pump-fee-config",
                    )
                else:
                    fee_components = {"trade": state.curve_fee_rate}
                    fee_denominator, protocol, fee_source = (
                        1_000_000,
                        DexProtocol.RAYDIUM,
                        LAUNCHLAB_FEE_SOURCE,
                    )
                decimals_a = self._mint_decimals.get(state.mint_a)
                decimals_b = self._mint_decimals.get(state.mint_b)
                if decimals_a is None or decimals_b is None:
                    continue
                observed_at = snapshot.onchain_last_update_at or snapshot.observed_at
                if (now - observed_at).total_seconds() > ROUTE_STATE_MAX_AGE_SECONDS:
                    continue

                def curve_token(mint: str, decimals: int) -> SolanaToken:
                    transfer_config = self._mint_transfer_fee_configs.get(mint)
                    known = self._mint_programs.get(
                        mint
                    ) == SPL_TOKEN_PROGRAM_ID or self._mint_transfer_fee_known.get(mint, False)
                    if transfer_config is not None and self._current_epoch is None:
                        known, transfer_config = False, None
                    return SolanaToken(
                        mint,
                        decimals,
                        transfer_fee_config=transfer_config,
                        transfer_fee_epoch=self._current_epoch
                        if transfer_config is not None
                        else None,
                        transfer_fee_known=known,
                    )

                metadata = PoolMetadata(
                    pool_address,
                    protocol,
                    PoolKind.CPMM,
                    curve_token(state.mint_a, decimals_a),
                    curve_token(state.mint_b, decimals_b),
                    (sum(fee_components.values()) * 10_000 // fee_denominator),
                    active=True,
                    metadata={
                        "source": "confirmed_bonding_curve_account",
                        "fee_source": fee_source,
                        "fee_denominator": fee_denominator,
                        "fee_components_bps": fee_components,
                    },
                )
                markets.append(
                    PoolMarket(
                        metadata,
                        PoolStateSnapshot(
                            self._pool_slots.get(pool_address, 0),
                            observed_at,
                            BondingCurveState(
                                state.virtual_token_reserves,
                                state.virtual_quote_reserves,
                                state.real_token_reserves,
                                add_real_reserve=state.dex_id == "raydium-launchlab",
                            ),
                        ),
                        BondingCurveQuoteAdapter(),
                    )
                )
                continue
            fee_bps = (
                int(round(snapshot.pool_fee_bps)) if snapshot.pool_fee_bps is not None else None
            )
            if fee_bps is not None and not 0 <= fee_bps < 10_000:
                continue
            decimals_a = (
                state.decimals_a
                if state.decimals_a is not None
                else self._mint_decimals.get(state.mint_a)
            )
            decimals_b = (
                state.decimals_b
                if state.decimals_b is not None
                else self._mint_decimals.get(state.mint_b)
            )
            if decimals_a is None or decimals_b is None:
                continue
            is_damm_v2 = state.dex_id == "meteora-damm-v2"
            is_dbc = state.dex_id == "meteora-dbc"
            if is_damm_v2:
                reserve_a, reserve_b = state.reserve_a, state.reserve_b
                observed_at = snapshot.onchain_last_update_at or snapshot.observed_at
                slot_a = slot_b = self._pool_state_slots.get(pool_address, 0)
                if (
                    reserve_a is None or reserve_b is None
                    or state.pool_fee_numerator is None
                    or state.collect_fee_mode != 2
                    or slot_a <= 0
                    or (
                        state.damm_activation_type == 0
                        and state.damm_base_fee_mode in (0, 1, 3, 4)
                        and (
                            self._current_slot is None
                            or self._current_slot_updated_at is None
                            or (now - self._current_slot_updated_at).total_seconds() > 10.0
                        )
                    )
                ):
                    continue
            elif is_dbc:
                reserve_a = state.virtual_token_reserves
                reserve_b = state.virtual_quote_reserves
                observed_at = snapshot.onchain_last_update_at or snapshot.observed_at
                slot_a = slot_b = self._pool_state_slots.get(pool_address, 0)
                if (
                    state.dbc_config_state is None or state.dbc_sqrt_price_x64 is None
                    or reserve_a <= 0 or reserve_b <= 0 or slot_a <= 0
                ):
                    continue
            elif state.dex_id != "meteora-dlmm":
                if state.vault_a is None or state.vault_b is None:
                    continue
                reserve_a = self._vault_raw_amounts.get(state.vault_a)
                reserve_b = self._vault_raw_amounts.get(state.vault_b)
                updated_a = self._vault_updated_at.get(state.vault_a)
                updated_b = self._vault_updated_at.get(state.vault_b)
                slot_a = self._vault_slots.get(state.vault_a)
                slot_b = self._vault_slots.get(state.vault_b)
                if (
                    reserve_a is None or reserve_b is None or reserve_a <= 0 or reserve_b <= 0
                    or updated_a is None or updated_b is None or slot_a is None or slot_b is None
                ):
                    continue
                observed_at = min(updated_a, updated_b)
            if state.dex_id == "meteora-dlmm":
                pair_state = self._meteora_pool_raw.get(pool_address)
                mint_x_data = self._mint_raw_data.get(state.mint_a)
                mint_y_data = self._mint_raw_data.get(state.mint_b)
                owner_x = self._mint_programs.get(state.mint_a)
                owner_y = self._mint_programs.get(state.mint_b)
                active_array = (state.active_id or 0) // METEORA_BINS_PER_ARRAY
                arrays = tuple(
                    sorted(
                        (
                            array.slot,
                            index,
                            array.observed_at,
                            array.raw_data,
                        )
                        for (address, index), array in self._meteora_bin_arrays.items()
                        if address == pool_address and abs(index - active_array) <= 2
                    )
                )
                if (
                    pair_state is None
                    or mint_x_data is None
                    or mint_y_data is None
                    or owner_x is None
                    or owner_y is None
                    or self._current_epoch is None
                    or pair_state[1] <= 0
                    or state.mint_a not in self._mint_slots
                    or state.mint_b not in self._mint_slots
                    or abs(pair_state[1] - self._mint_slots[state.mint_a]) > ROUTE_MAX_SLOT_SKEW
                    or abs(pair_state[1] - self._mint_slots[state.mint_b]) > ROUTE_MAX_SLOT_SKEW
                    or not arrays
                    or any(
                        abs(pair_state[1] - slot) > ROUTE_MAX_SLOT_SKEW
                        or not 0
                        <= (now - observed_at).total_seconds()
                        <= ROUTE_STATE_MAX_AGE_SECONDS
                        for slot, _, observed_at, _ in arrays
                    )
                    or (now - pair_state[2]).total_seconds() > ROUTE_STATE_MAX_AGE_SECONDS
                ):
                    continue
                bitmap_state = self._meteora_bitmap_raw.get(pool_address)
                if bitmap_state is not None and (
                    abs(pair_state[1] - bitmap_state[1]) > ROUTE_MAX_SLOT_SKEW
                    or not 0
                    <= (now - bitmap_state[2]).total_seconds()
                    <= ROUTE_STATE_MAX_AGE_SECONDS
                ):
                    continue
                bin_extension = bitmap_state[0] if bitmap_state is not None else None
                token_x = SolanaToken(
                    state.mint_a,
                    decimals_a,
                    transfer_fee_config=self._mint_transfer_fee_configs.get(state.mint_a),
                    transfer_fee_epoch=self._current_epoch,
                    transfer_fee_known=self._mint_transfer_fee_known.get(state.mint_a, False),
                )
                token_y = SolanaToken(
                    state.mint_b,
                    decimals_b,
                    transfer_fee_config=self._mint_transfer_fee_configs.get(state.mint_b),
                    transfer_fee_epoch=self._current_epoch,
                    transfer_fee_known=self._mint_transfer_fee_known.get(state.mint_b, False),
                )
                sdk_state = MeteoraSdkQuoteState(
                    pair_state[0],
                    tuple((slot, index, raw) for slot, index, _, raw in arrays),
                    bin_extension,
                    mint_x_data,
                    mint_y_data,
                    owner_x,
                    owner_y,
                    self._current_epoch,
                    state.active_id or 0,
                )
                metadata = PoolMetadata(
                    pool_address,
                    DexProtocol.METEORA,
                    PoolKind.DLMM,
                    token_x,
                    token_y,
                    int(round(state.pool_fee_bps)) if state.pool_fee_bps is not None else None,
                    liquidity_usd=snapshot.liquidity_usd,
                    metadata={
                        "source": "meteora-official-rust-sdk",
                        "fee_source": "meteora-sdk-dynamic-fee",
                    },
                )
                markets.append(
                    PoolMarket(
                        metadata,
                        PoolStateSnapshot(pair_state[1], pair_state[2], sdk_state),
                        MeteoraRustQuoteAdapter(meteora_sdk_quote_exact_in),
                    )
                )
                continue
            age = now - observed_at
            if age < pd.Timedelta(0) or age.total_seconds() > ROUTE_STATE_MAX_AGE_SECONDS:
                continue
            if slot_a and slot_b and abs(slot_a - slot_b) > ROUTE_MAX_SLOT_SKEW:
                continue
            protocol = (
                DexProtocol.METEORA if (is_damm_v2 or is_dbc) else
                DexProtocol.RAYDIUM if state.dex_id == "raydium-cpmm" else DexProtocol.PUMPSWAP
            )

            def token_for(mint: str, decimals: int) -> SolanaToken:
                owner = self._mint_programs.get(mint)
                known = owner == SPL_TOKEN_PROGRAM_ID or self._mint_transfer_fee_known.get(
                    mint, False
                )
                transfer_config = self._mint_transfer_fee_configs.get(mint)
                if transfer_config is not None and self._current_epoch is None:
                    transfer_config = None
                    known = False
                return SolanaToken(
                    mint,
                    decimals,
                    transfer_fee_config=transfer_config,
                    transfer_fee_epoch=(
                        self._current_epoch if transfer_config is not None else None
                    ),
                    transfer_fee_known=known,
                )

            metadata = PoolMetadata(
                pool_address,
                protocol,
                PoolKind.DYNAMIC_AMM if is_damm_v2 else
                PoolKind.DYNAMIC_BONDING_CURVE if is_dbc else PoolKind.CPMM,
                token_for(state.mint_a, decimals_a),
                token_for(state.mint_b, decimals_b),
                fee_bps,
                liquidity_usd=snapshot.liquidity_usd,
                active=True,
                metadata={
                    "source": "confirmed_account_notifications",
                    "fee_source": snapshot.pool_fee_source,
                    **(
                        {
                            "fee_components_bps": self._pumpswap_fee_components_by_pool.get(
                                pool_address
                            )
                        }
                        if state.dex_id == "pumpswap"
                        else {}
                    ),
                },
            )
            quote_state = (
                MeteoraDammV2CompoundingState(
                    reserve_a,
                    reserve_b,
                    state.pool_fee_numerator,
                    protocol_fee_percent=state.protocol_fee_percent,
                    compounding_fee_bps=state.compounding_fee_bps,
                    volatility_accumulator=state.damm_volatility_accumulator,
                    variable_fee_control=state.damm_variable_fee_control,
                    bin_step=state.damm_bin_step,
                    max_volatility_accumulator=state.damm_max_volatility_accumulator,
                    maximum_fee_numerator=state.damm_max_fee_numerator,
                    base_fee_mode=state.damm_base_fee_mode,
                    activation_point=state.damm_activation_point,
                    activation_type=state.damm_activation_type,
                    fee_period_frequency=state.damm_fee_period_frequency,
                    fee_number_of_periods=state.damm_fee_number_of_periods,
                    fee_reduction_factor=state.damm_fee_reduction_factor,
                    sqrt_price_step_bps=state.damm_sqrt_price_step_bps,
                    scheduler_expiration_duration=state.damm_scheduler_expiration_duration,
                    init_sqrt_price_x64=state.damm_init_sqrt_price_x64,
                    current_sqrt_price_x64=state.damm_current_sqrt_price_x64,
                    current_slot=self._current_slot,
                ) if is_damm_v2 else ConstantProductState(
                    reserve_a,
                    reserve_b,
                    state.virtual_quote_reserves if state.dex_id == "pumpswap" else 0,
                ) if not is_dbc else DynamicBondingCurveState(
                    state.dbc_sqrt_price_x64,
                    state.dbc_config_state.curve,
                    state.dbc_config_state.fee_numerator,
                    state.dbc_activation_point,
                    quote_to_base_fee=state.dbc_config_state.collect_fee_mode == 0,
                    maximum_base_input=state.virtual_token_reserves,
                    maximum_quote_input=state.virtual_quote_reserves,
                    fee_mode=state.dbc_config_state.fee_mode,
                    fee_period_frequency=state.dbc_config_state.period_frequency,
                    fee_number_of_periods=state.dbc_config_state.number_of_periods,
                    fee_reduction_factor=state.dbc_config_state.reduction_factor,
                    volatility_accumulator=state.dbc_volatility_accumulator,
                    variable_fee_control=state.dbc_config_state.variable_fee_control,
                    bin_step=state.dbc_config_state.bin_step,
                    activation_type=state.dbc_config_state.activation_type,
                    migration_sqrt_price_x64=state.dbc_config_state.migration_sqrt_price_x64,
                    sqrt_start_price_x64=state.dbc_config_state.sqrt_start_price_x64,
                    max_volatility_accumulator=state.dbc_config_state.max_volatility_accumulator,
                )
            )
            adapter = (
                MeteoraDammV2QuoteAdapter() if is_damm_v2 else
                DynamicBondingCurveQuoteAdapter() if is_dbc else
                PumpSwapQuoteAdapter() if state.dex_id == "pumpswap" else
                ConstantProductQuoteAdapter()
            )
            markets.append(
                PoolMarket(
                    metadata,
                    PoolStateSnapshot(
                        min(slot_a, slot_b),
                        observed_at,
                        quote_state,
                    ),
                    adapter,
                )
            )
        return tuple(markets)

    def _refresh_route_opportunities(self) -> None:
        """Coalesce event bursts into a bounded, latest-state route refresh."""
        with self._route_schedule_lock:
            self._route_pending = True
            if self._route_timer is not None:
                self._route_timer.cancel()
            delay = max(
                self._route_debounce_seconds,
                self._route_min_interval_seconds - (time.monotonic() - self._route_last_started),
            )
            self._route_timer = threading.Timer(delay, self._run_scheduled_route_refresh)
            self._route_timer.daemon = True
            self._route_timer.start()

    def _run_scheduled_route_refresh(self) -> None:
        with self._route_schedule_lock:
            if self._route_calculating or not self._route_pending:
                return
            self._route_pending = False
            self._route_calculating = True
            self._route_last_started = time.monotonic()
            self._route_timer = None
        try:
            with self._state_lock:
                self._refresh_route_opportunities_locked()
        finally:
            with self._route_schedule_lock:
                self._route_calculating = False
                if self._route_pending:
                    self._route_timer = threading.Timer(
                        max(self._route_debounce_seconds, self._route_min_interval_seconds - (time.monotonic() - self._route_last_started)),
                        self._run_scheduled_route_refresh,
                    )
                    self._route_timer.daemon = True
                    self._route_timer.start()

    def _network_fee_for_route(
        self, route_id: str, compute_units: int
    ) -> tuple[NetworkFeeEstimate | None, str | None]:
        now_monotonic = time.monotonic()
        cached = self._network_fee_cache.get(compute_units)
        if cached is not None and now_monotonic - cached[0] <= 15.0:
            return cached[1], cached[2]
        if self._network_fee_estimator is not None:
            try:
                estimate = self._network_fee_estimator(compute_units)
                error = None if estimate is not None else "network fee estimator returned no result"
            except Exception as exc:
                estimate, error = None, str(exc)
        else:
            sol_price = self._mint_prices_usd.get(WRAPPED_SOL_MINT)
            if sol_price is None or sol_price <= 0:
                estimate, error = None, "current SOL/USD price is unavailable"
            else:
                try:
                    samples = sorted(self._protocol_fee_rpc.recent_prioritization_fees())
                    percentile_index = min(len(samples) - 1, math.ceil(0.75 * len(samples)) - 1)
                    micro_lamports = samples[percentile_index]
                    priority_fee = math.ceil(compute_units * micro_lamports / 1_000_000)
                    estimate = NetworkFeeEstimate(
                        base_fee_lamports=5_000,
                        priority_fee_lamports=priority_fee,
                        compute_units=compute_units,
                        micro_lamports_per_compute_unit=micro_lamports,
                        sol_price_usd=sol_price,
                        observed_at=_utc_now(),
                        source="solana-rpc-recent-prioritization-fees-p75",
                    )
                    error = None
                except Exception as exc:
                    estimate, error = None, f"Solana network fee estimate unavailable: {exc}"
        self._network_fee_cache[compute_units] = (now_monotonic, estimate, error)
        return estimate, error

    @staticmethod
    def _serialize_route_quote(
        quote: Any,
        registry: DexPoolRegistry,
        now: pd.Timestamp,
    ) -> tuple[list[dict[str, Any]], float]:
        legs: list[dict[str, Any]] = []
        max_age = 0.0
        for leg in quote.legs:
            market = registry.get(leg.pool_address)
            decimals_in = market.metadata.token(leg.token_in).decimals
            decimals_out = market.metadata.token(leg.token_out).decimals
            pool_fee_mint = leg.pool_fee_mint or leg.token_in
            pool_fee_decimals = market.metadata.token(pool_fee_mint).decimals
            age = max(0.0, (now - market.state.observed_at).total_seconds())
            max_age = max(max_age, age)
            legs.append(
                {
                    "pool_address": leg.pool_address,
                    "dex_id": market.metadata.protocol.value,
                    "kind": market.metadata.kind.value,
                    "token_in": leg.token_in,
                    "token_out": leg.token_out,
                    "amount_in_raw": leg.amount_in,
                    "amount_out_raw": leg.amount_out,
                    "amount_in": leg.amount_in / 10**decimals_in,
                    "amount_out": leg.amount_out / 10**decimals_out,
                    "pool_fee_raw": leg.pool_fee_amount,
                    "pool_protocol_fee_raw": leg.protocol_fee_amount,
                    "pool_protocol_fee": leg.protocol_fee_amount / 10**pool_fee_decimals,
                    "pool_fee": leg.pool_fee_amount / 10**pool_fee_decimals,
                    "pool_fee_mint": pool_fee_mint,
                    "pool_fee_bps": leg.pool_fee_bps,
                    "pool_fee_source": leg.pool_fee_source,
                    "pool_fee_components_bps": dict(leg.pool_fee_components_bps),
                    "token_in_decimals": decimals_in,
                    "token_out_decimals": decimals_out,
                    "transfer_fee_in_raw": leg.input_transfer_fee,
                    "transfer_fee_in": leg.input_transfer_fee / 10**decimals_in,
                    "transfer_fee_in_bps": leg.transfer_fee_in_bps,
                    "transfer_fee_in_source": leg.transfer_fee_in_source,
                    "transfer_fee_out_raw": leg.output_transfer_fee,
                    "transfer_fee_out": leg.output_transfer_fee / 10**decimals_out,
                    "transfer_fee_out_bps": leg.transfer_fee_out_bps,
                    "transfer_fee_out_source": leg.transfer_fee_out_source,
                    "price_impact_bps": leg.price_impact_bps,
                    "slot": leg.slot,
                    "state_observed_at": (
                        leg.state_observed_at.isoformat()
                        if leg.state_observed_at is not None
                        else None
                    ),
                }
            )
        return legs, max_age

    def _refresh_route_opportunities_locked(self) -> None:
        now = _utc_now()
        registry = DexPoolRegistry()
        for market in self._executable_pool_markets(now):
            registry.upsert(market)
        eligible_mints = sorted(
            {
                mint
                for market in registry.markets
                for mint in (
                    market.metadata.token_a.mint,
                    market.metadata.token_b.mint,
                )
            }
        )
        if not eligible_mints:
            self._route_opportunities = []
            return
        try:
            routes = [
                route
                for mint in eligible_mints
                for route in find_cycles(registry, mint, max_hops=4)
            ]
        except ValueError:
            self._route_opportunities = []
            return
        evaluator = RouteEvaluator(
            registry,
            max_state_age=pd.Timedelta(seconds=ROUTE_STATE_MAX_AGE_SECONDS),
            max_slot_skew=ROUTE_MAX_SLOT_SKEW,
        )
        opportunities: list[dict[str, Any]] = []
        dlmm_depth_cache: dict[tuple[str, str], tuple[int, str | None]] = {}
        for route in routes:
            start_market = registry.markets_for_mint(route.start_mint)[0]
            decimals = (
                start_market.metadata.token_a.decimals
                if route.start_mint == start_market.metadata.token_a.mint
                else start_market.metadata.token_b.decimals
            )
            unit = 10**decimals
            sample_inputs = tuple(max(1, amount * unit // 1_000_000) for amount in USDC_INPUT_AMOUNTS)
            depth_error: str | None = None
            first_market = registry.get(route.pool_addresses[0])
            first_state = first_market.state.state
            if isinstance(first_state, BondingCurveState):
                if route.start_mint == first_market.metadata.token_a.mint:
                    maximum_input = first_state.real_token_reserves
                else:
                    remaining = (
                        first_state.virtual_token_reserves
                        if first_state.add_real_reserve
                        else first_state.virtual_token_reserves - first_state.real_token_reserves
                    )
                    maximum_input = (
                        first_state.virtual_quote_reserves
                        * first_state.real_token_reserves
                        // remaining
                        if remaining > 0
                        else 0
                    )
            elif isinstance(first_state, DynamicBondingCurveState):
                maximum_input = (
                    first_state.maximum_base_input
                    if route.start_mint == first_market.metadata.token_a.mint
                    else first_state.maximum_quote_input
                )
            elif isinstance(first_state, ConstantProductState):
                if route.start_mint == first_market.metadata.token_a.mint:
                    maximum_input = first_state.reserve_a
                else:
                    maximum_input = first_state.reserve_b + first_state.virtual_quote_reserves
            elif isinstance(first_state, MeteoraSdkQuoteState):
                depth_key = (first_market.metadata.address, route.start_mint)
                cached_depth = dlmm_depth_cache.get(depth_key)
                if cached_depth is None:
                    try:
                        cached_depth = (
                            first_market.adapter.maximum_input(
                                first_market.metadata, first_market.state, route.start_mint
                            ),
                            None,
                        )
                    except (KeyError, ValueError) as exc:
                        cached_depth = (0, str(exc))
                    dlmm_depth_cache[depth_key] = cached_depth
                maximum_input, depth_error = cached_depth
            elif isinstance(first_state, MeteoraDammV2CompoundingState):
                maximum_input = (
                    first_state.reserve_a
                    if route.start_mint == first_market.metadata.token_a.mint
                    else first_state.reserve_b
                )
            elif isinstance(first_state, ConcentratedLiquidityState):
                maximum_input = first_market.adapter.maximum_input(
                    first_market.metadata, first_market.state, route.start_mint
                )
            else:
                continue
            if maximum_input <= 0 and not isinstance(first_state, MeteoraSdkQuoteState):
                continue
            first_pool_maximum_input = maximum_input
            maximum_input = maximum_quoteable_input(
                evaluator,
                route,
                minimum_input=1,
                maximum_input=first_pool_maximum_input,
                sample_inputs=sample_inputs,
                now=now,
            )
            if maximum_input <= 0 and depth_error is None:
                try:
                    evaluator.quote(route, min(sample_inputs), now=now)
                except (KeyError, ValueError) as exc:
                    depth_error = str(exc)
            route_depth_error = (
                None
                if maximum_input >= min(sample_inputs)
                else depth_error or "no quoteable input within the complete route's current depth"
            )
            route_id = f"{route.start_mint}:" + ">".join(route.pool_addresses)
            route_network_fee = self._network_fee_for_route(
                route_id, 50_000 + 120_000 * len(route.pool_addresses)
            )
            network_estimate, network_error = route_network_fee
            asset_price_usd = self._mint_prices_usd.get(route.start_mint)
            network_cost_raw = (
                math.ceil(network_estimate.usd / asset_price_usd * unit)
                if network_estimate is not None and asset_price_usd is not None and asset_price_usd > 0
                else None
            )
            if network_estimate is not None and network_cost_raw is None:
                network_error = "starting-asset USD price unavailable for network fee conversion"
            sample_rows: list[dict[str, Any]] = []
            quote_failure_reason = depth_error
            for amount_in in sample_inputs:
                if amount_in > maximum_input:
                    sample_rows.append(
                        {
                            "amount_in": amount_in / unit,
                            "amount_in_raw": amount_in,
                            "available": False,
                            "reason": quote_failure_reason
                            or "sample exceeds complete route quote depth",
                        }
                    )
                    continue
                try:
                    quote = evaluator.quote(route, amount_in, now=now)
                except (KeyError, ValueError) as exc:
                    quote_failure_reason = quote_failure_reason or str(exc)
                    sample_rows.append(
                        {
                            "amount_in": amount_in / unit,
                            "amount_in_raw": amount_in,
                            "available": False,
                            "reason": str(exc),
                        }
                    )
                    continue
                slots = [leg.slot for leg in quote.legs if leg.slot > 0]
                if slots and max(slots) - min(slots) > ROUTE_MAX_SLOT_SKEW:
                    quote_failure_reason = "pool states are too far apart in slot height"
                    sample_rows.append(
                        {
                            "amount_in": amount_in / unit,
                            "amount_in_raw": amount_in,
                            "available": False,
                            "reason": quote_failure_reason,
                        }
                    )
                    continue
                sample_rows.append(
                    {
                        "amount_in": amount_in / unit,
                        "amount_in_raw": amount_in,
                        "available": True,
                        "amount_out_before_network": quote.amount_out / unit,
                        "profit_before_network": quote.net_profit / unit,
                        "return_before_network_bps": quote.net_return_bps,
                        "legs": self._serialize_route_quote(quote, registry, now)[0],
                    }
                )

            optimized = None
            all_in_reason = network_error or quote_failure_reason or route_depth_error
            if (
                network_cost_raw is not None
                and maximum_input >= min(sample_inputs)
            ):
                fee_boundaries = [tier.minimum_input for tier in first_market.metadata.fee_tiers]
                try:
                    optimized = optimize_route(
                        evaluator,
                        route,
                        minimum_input=min(sample_inputs),
                        maximum_input=maximum_input,
                        sample_inputs=sample_inputs,
                        fee_tier_boundaries=fee_boundaries,
                        costs=RouteCostModel(network_fee=network_cost_raw),
                        now=now,
                    )
                    if optimized.best_quote is None:
                        all_in_reason = quote_failure_reason or optimized.unavailable_reason
                except (ValueError, KeyError) as exc:
                    all_in_reason = str(exc)
            if network_cost_raw is not None:
                for sample_row in sample_rows:
                    amount_raw = sample_row["amount_in_raw"]
                    if not sample_row["available"]:
                        continue
                    try:
                        quote = evaluator.quote(
                            route,
                            amount_raw,
                            now=now,
                            costs=RouteCostModel(network_fee=network_cost_raw),
                        )
                    except (KeyError, ValueError) as exc:
                        sample_row["available"] = False
                        sample_row["reason"] = str(exc)
                        continue
                    sample_row["estimated_net_profit"] = quote.net_profit / unit
                    sample_row["estimated_net_return_bps"] = quote.net_return_bps
                    sample_row["network_fee_usd"] = network_estimate.usd
                    sample_row["legs"] = self._serialize_route_quote(quote, registry, now)[0]

            best_quote = optimized.best_quote if optimized is not None else None
            if best_quote is not None:
                all_in_reason = None
            best_legs: list[dict[str, Any]] = []
            max_age = 0.0
            if best_quote is not None:
                best_legs, max_age = self._serialize_route_quote(best_quote, registry, now)
                slots = [leg.slot for leg in best_quote.legs if leg.slot > 0]
                if slots and max(slots) - min(slots) > ROUTE_MAX_SLOT_SKEW:
                    best_quote = None
                    all_in_reason = "pool states are too far apart in slot height"
            quote_age = max(
                (
                    (now - registry.get(address).state.observed_at).total_seconds()
                    for address in route.pool_addresses
                ),
                default=0.0,
            )
            best_input_raw = best_quote.amount_in if best_quote is not None else None
            best_output_raw = best_quote.amount_out if best_quote is not None else None
            best_profit_raw = best_quote.net_profit if best_quote is not None else None
            network_base_fee = network_estimate.base_fee_lamports if network_estimate else None
            network_priority_fee = (
                network_estimate.priority_fee_lamports if network_estimate else None
            )
            network_observed_at = (
                network_estimate.observed_at.isoformat() if network_estimate else None
            )
            opportunities.append(
                {
                    "route_id": route_id,
                    "pool_addresses": list(route.pool_addresses),
                    "start_mint": route.start_mint,
                    "end_mint": route.end_mint,
                    "all_in_available": best_quote is not None,
                    "all_in_unavailable_reason": all_in_reason,
                    "sample_quotes": sample_rows,
                    "maximum_input_raw": maximum_input,
                    "maximum_input": maximum_input / unit,
                    "best_size_raw": best_input_raw,
                    "best_size": best_input_raw / unit if best_input_raw is not None else None,
                    "amount_in_raw": best_input_raw,
                    "amount_out_raw": best_output_raw,
                    "profit_raw": best_profit_raw,
                    "amount_in": best_input_raw / unit if best_input_raw is not None else None,
                    "amount_out": (
                        best_output_raw / unit if best_output_raw is not None else None
                    ),
                    "profit": best_profit_raw / unit if best_profit_raw is not None else None,
                    "profit_mint": route.start_mint,
                    "profit_decimals": decimals,
                    "return_bps": best_quote.net_return_bps if best_quote is not None else None,
                    "total_price_impact_bps": (
                        best_quote.total_price_impact_bps if best_quote is not None else None
                    ),
                    "freshness_seconds": max_age or quote_age,
                    "legs": best_legs,
                    "network_fee_usd": network_estimate.usd if network_estimate else None,
                    "network_fee_lamports": (
                        network_estimate.lamports if network_estimate else None
                    ),
                    "network_base_fee_lamports": network_base_fee,
                    "network_priority_fee_lamports": network_priority_fee,
                    "network_fee_source": network_estimate.source if network_estimate else None,
                    "network_fee_observed_at": network_observed_at,
                    "network_costs_excluded": network_cost_raw is None,
                    "_computed_monotonic": time.monotonic(),
                }
            )
        opportunities.sort(
            key=lambda row: (
                row["start_mint"],
                row["return_bps"] if row["return_bps"] is not None else float("-inf"),
                row["all_in_available"],
            ),
            reverse=True,
        )
        retained_by_mint: Counter[str] = Counter()
        self._route_opportunities = []
        for opportunity in opportunities:
            mint = opportunity["start_mint"]
            if retained_by_mint[mint] >= 100:
                continue
            self._route_opportunities.append(opportunity)
            retained_by_mint[mint] += 1

    def route_opportunities_snapshot(self) -> list[dict[str, Any]]:
        """Return cached positive routes, dropping any that have since gone stale."""
        now = time.monotonic()
        with self._state_lock:
            return [
                {key: value for key, value in row.items() if not key.startswith("_")}
                for row in self._route_opportunities
                if row["freshness_seconds"] + now - row["_computed_monotonic"]
                <= ROUTE_STATE_MAX_AGE_SECONDS
            ]

    def onchain_update(self, dex_id: str, pool_address: str, slot: int, data: bytes) -> None:
        """Decode native pool state and update its current indicative price."""
        now = _utc_now()
        if slot > 0:
            with self._state_lock:
                self._current_slot = max(self._current_slot or 0, slot)
                self._current_slot_updated_at = _utc_now()
        state = _decode_onchain_pool(dex_id, data)
        if state is not None:
            if dex_id == "meteora-dlmm":
                with self._state_lock:
                    self._meteora_pool_raw[pool_address] = (data, slot, now)
            self._apply_pool_state(pool_address, state, slot)
        for market_id, market in tuple(self.markets.items()):
            if market.pool_address != pool_address:
                continue
            self.markets[market_id] = DexMarketSnapshot(
                **{**self.markets[market_id].__dict__, "onchain_last_update_at": now}
            )
        if dex_id != "unknown":
            self.stats.last_update_at = now

    async def start(self, *, onchain: bool = True) -> None:
        self.stop_event.clear()
        if onchain:
            self.watcher = SolanaProgramWatcher(
                self.websocket_url, stats=self.stats, event_callback=self.event_callback
            )
            self.watcher_task = asyncio.create_task(
                self.watcher.run(
                    SOLANA_DEX_PROGRAMS,
                    lambda dex, pool, slot, data: _completed(
                        self.onchain_update(dex, pool, slot, data)
                    ),
                    self.stop_event,
                )
            )
            self.account_watcher = SolanaAccountWatcher(
                self.websocket_url, stats=self.stats, event_callback=self.event_callback
            )
            self.account_watcher_task = asyncio.create_task(
                self.account_watcher.run(
                    self._account_descriptors_snapshot,
                    self._account_update,
                    self.stop_event,
                    self._slot_update,
                )
            )
        try:
            # Start the direct Solana coverage stream before the public API
            # request so a slow or rate-limited catalog never stops liveness
            # monitoring from starting.
            await asyncio.to_thread(self._discover)
        except Exception as exc:
            self._sync_api_stats()
            self.stats.last_error = str(exc)
        try:
            while not self.stop_event.is_set():
                started = time.monotonic()
                try:
                    if time.monotonic() - self._last_discovery >= self.discovery_interval:
                        await asyncio.to_thread(self._discover)
                    else:
                        await asyncio.to_thread(self._refresh)
                except Exception as exc:
                    self._sync_api_stats()
                    self.stats.last_error = str(exc)
                self.stats.api_updates += 1
                self.stats.last_update_at = _utc_now()
                elapsed = time.monotonic() - started
                await asyncio.sleep(max(0.1, self.refresh_interval - elapsed))
        except asyncio.CancelledError:
            raise
        finally:
            await self.stop()

    def _discover(self) -> None:
        snapshots = list(self.client.discover())
        snapshots.extend(self.secondary_client.discover())
        self._merge(snapshots)
        onchain_error = None
        if self.onchain_discovery is not None:
            try:
                self._discover_onchain()
            except Exception as exc:
                # A malformed or unavailable pool account must not prevent
                # independent API/config fee resolvers from updating rows.
                onchain_error = f"On-chain pool refresh failed: {exc}"
        self._resolve_protocol_fees()
        errors = [
            error for error in (self.client.last_error, self.secondary_client.last_error) if error
        ]
        if onchain_error:
            errors.append(onchain_error)
        self.stats.last_error = " | ".join(errors) if errors else None
        self._sync_api_stats()
        self._last_discovery = time.monotonic()
        if self.event_callback is not None:
            self.event_callback()

    def _refresh(self) -> None:
        snapshots = self.client.refresh(self._prioritized_addresses())
        self._merge(snapshots)
        self._resolve_protocol_fees()
        self.stats.last_error = self.client.last_error
        self._sync_api_stats()
        if self.event_callback is not None:
            self.event_callback()

    async def stop(self) -> None:
        self.stop_event.set()
        with self._route_schedule_lock:
            self._route_pending = False
            if self._route_timer is not None:
                self._route_timer.cancel()
                self._route_timer = None
        if self.watcher_task is not None:
            self.watcher_task.cancel()
            await asyncio.gather(self.watcher_task, return_exceptions=True)
            self.watcher_task = None
        if self.account_watcher_task is not None:
            self.account_watcher_task.cancel()
            await asyncio.gather(self.account_watcher_task, return_exceptions=True)
            self.account_watcher_task = None

    def snapshot(self) -> tuple[list[DexMarketSnapshot], dict[str, Any]]:
        return list(self._eligible_markets()), self.stats.as_dict()


def _completed(value: object) -> Awaitable[None]:
    async def done() -> None:
        return None

    return done()
