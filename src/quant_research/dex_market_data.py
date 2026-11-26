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
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
import hashlib
import json
import logging
import math
import os
import random
import sqlite3
import sys
import threading
import time
from urllib.parse import urlsplit
import urllib.request
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from decimal import ROUND_DOWN, Decimal, localcontext
from email.utils import parsedate_to_datetime
from pathlib import Path
from threading import Lock, RLock
from typing import Any, Awaitable, Callable, Iterable, Mapping
from urllib.error import HTTPError

import pandas as pd

logger = logging.getLogger(__name__)


class _DiagnosticRLock:
    """Reentrant state lock that records which code holds it during contention."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._metrics_lock = threading.Lock()
        self._owner_thread: int | None = None
        self._owner_label: str | None = None
        self._owner_depth = 0
        self._owner_started = 0.0
        self._holds: dict[str, list[float | int]] = defaultdict(lambda: [0, 0.0, 0.0])
        self._waits: dict[str, list[float | int]] = defaultdict(lambda: [0, 0.0, 0.0])

    def __enter__(self) -> _DiagnosticRLock:
        started = time.perf_counter()
        acquired = self._lock.acquire(blocking=False)
        blocker: str | None = None
        if not acquired:
            with self._metrics_lock:
                blocker = self._owner_label or "unknown"
            self._lock.acquire()
        waited_ms = (time.perf_counter() - started) * 1000.0
        thread_id = threading.get_ident()
        with self._metrics_lock:
            if self._owner_thread == thread_id:
                self._owner_depth += 1
            else:
                frame = sys._getframe(1)
                self._owner_thread = thread_id
                self._owner_label = f"{frame.f_code.co_name}:{frame.f_lineno}"
                self._owner_depth = 1
                self._owner_started = time.perf_counter()
            if blocker is not None and waited_ms >= 1.0:
                sample = self._waits[blocker]
                sample[0] += 1
                sample[1] += waited_ms
                sample[2] = max(sample[2], waited_ms)
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> None:
        thread_id = threading.get_ident()
        with self._metrics_lock:
            if self._owner_thread == thread_id:
                self._owner_depth -= 1
                if self._owner_depth == 0:
                    label = self._owner_label or "unknown"
                    held_ms = (time.perf_counter() - self._owner_started) * 1000.0
                    sample = self._holds[label]
                    sample[0] += 1
                    sample[1] += held_ms
                    sample[2] = max(sample[2], held_ms)
                    self._owner_thread = None
                    self._owner_label = None
                    self._owner_started = 0.0
        self._lock.release()

    def snapshot_and_reset(self) -> tuple[dict[str, tuple[int, float, float]], dict[str, tuple[int, float, float]]]:
        with self._metrics_lock:
            holds = {key: (int(value[0]), float(value[1]), float(value[2])) for key, value in self._holds.items()}
            waits = {key: (int(value[0]), float(value[1]), float(value[2])) for key, value in self._waits.items()}
            self._holds.clear()
            self._waits.clear()
        return holds, waits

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
    token_account_amount,
)

SOLANA_RPC_HTTP = "https://api.mainnet-beta.solana.com"
SOLANA_RPC_WEBSOCKET = "wss://api.mainnet-beta.solana.com"
SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
WRAPPED_SOL_MINT = "So11111111111111111111111111111111111111112"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDC_INPUT_AMOUNTS = (10_000_000, 100_000_000, 1_000_000_000)
POOL_LIQUIDITY_VALIDATION_MAX_AGE_SECONDS = 300.0
DEFAULT_CATALOG_PATH = Path(__file__).resolve().parents[2] / "data/solana_dex_catalog.sqlite3"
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
    # DAMM v1 Pool prefix through both vault addresses.
    "meteora-damm-v1": (8, 160, 168),
    # Pump bonding curve account has optional appended fields; the fee and
    # virtual-reserve fields are in its stable prefix.
    "pump-fun": (0, 125, 125),
    # Raydium SDK LaunchpadPool layout through the config, mint and vault keys.
    "raydium-launchlab": (0, 373, 373),
    # Byreal CLMM state through the pool override fee rate.
    "byreal": (0, 1097, 1097),
}
# High-cardinality vault-address fields used to partition each pool layout.
ONCHAIN_DISCOVERY_PARTITION_FIELDS = {
    "raydium-cpmm": (72, 32),
    "pumpswap": (139, 32),
    "raydium-clmm": (137, 32),
    "pancakeswap-clmm": (137, 32),
    "orca-whirlpool": (133, 32),
    "meteora-dlmm": (152, 32),
    "meteora-damm-v1": (136, 32),
    "raydium-launchlab": (277, 32),
    "byreal": (137, 32),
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

GECKOTERMINAL_DEX_IDS = {
    "raydium-cpmm": "raydium",
    "raydium-clmm": "raydium-clmm",
    "meteora-dlmm": "meteora-dlmm",
    "meteora-damm-v1": "meteora-dynamic-amm",
    "meteora-damm-v2": "meteora-damm-v2",
    "orca-whirlpool": "orca",
    "pancakeswap-clmm": "pancakeswap",
    "pumpswap": "pump-swap",
    "raydium-launchlab": "raydium-launchlab",
    "byreal": "byreal",
}
CONCENTRATED_LIQUIDITY_DEX_IDS = frozenset(
    {"raydium-clmm", "orca-whirlpool", "pancakeswap-clmm", "byreal", "meteora-dlmm"}
)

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
METEORA_DYNAMIC_VAULT_PROGRAM_ID = "24Uqj9JCLxUeoC3hGfh5W3s9FM9uCHDS2SG3LYwBpyTi"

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
    "meteora-damm-v1": "meteora-damm-v1",
    "meteora-damm-v2": "meteora-damm-v2",
    "meteora_damm_v2": "meteora-damm-v2",
    "meteora-dynamic-amm": "meteora-damm-v1",
    "meteora_damm_v1": "meteora-damm-v1",
    "pump_fun": "pump-fun",
    "pump-swap": "pumpswap",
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


class GeckoTerminalNotFoundError(DexMarketDataError):
    """A paginated discovery endpoint has no page at the requested cursor."""

    def __init__(self, path: str) -> None:
        super().__init__(f"GeckoTerminal page not found: {path}")
        self.path = path


ONCHAIN_PRICE_MAX_AGE_SECONDS = 120.0
ACCOUNT_SUBSCRIPTION_ACK_TIMEOUT_SECONDS = 30.0
ACCOUNT_SUBSCRIPTION_MAX_ACK_RETRIES = 1
LISTENER_MAX_ROUTE_HOPS = 4
LISTENER_ROUTE_CANDIDATE_LIMIT = 10_000
LISTENER_EXPLORATION_SHARE = 0.10
LISTENER_PLAN_REFRESH_SECONDS = 300.0
LISTENER_DISCOVERY_REBALANCE_SECONDS = 60.0


def _catalog_cycle_pool_addresses(
    markets: Iterable[DexMarketSnapshot],
) -> set[str]:
    """Return pool edges that belong to a circular route in the mint multigraph."""
    adjacency: dict[str, list[tuple[str, str]]] = defaultdict(list)
    pool_endpoints: dict[str, tuple[str, str]] = {}
    for market in markets:
        left, right = market.base_mint, market.quote_mint
        if not left or not right or left == right:
            continue
        pool_endpoints[market.pool_address] = (left, right)
        adjacency[left].append((right, market.pool_address))
        adjacency[right].append((left, market.pool_address))

    discovery: dict[str, int] = {}
    low: dict[str, int] = {}
    bridges: set[str] = set()
    clock = 0
    for root in adjacency:
        if root in discovery:
            continue
        clock += 1
        discovery[root] = low[root] = clock
        stack: list[tuple[str, str | None, Any]] = [
            (root, None, iter(adjacency[root]))
        ]
        parent: dict[str, tuple[str, str]] = {}
        while stack:
            node, parent_edge, neighbors = stack[-1]
            try:
                neighbor, edge = next(neighbors)
            except StopIteration:
                stack.pop()
                if parent_edge is not None:
                    parent_node, _ = parent[node]
                    low[parent_node] = min(low[parent_node], low[node])
                    if low[node] > discovery[parent_node]:
                        bridges.add(parent_edge)
                continue
            if edge == parent_edge:
                continue
            if neighbor not in discovery:
                clock += 1
                discovery[neighbor] = low[neighbor] = clock
                parent[neighbor] = (node, edge)
                stack.append((neighbor, edge, iter(adjacency[neighbor])))
            else:
                low[node] = min(low[node], discovery[neighbor])
    return set(pool_endpoints) - bridges


def _catalog_cycle_pools_for_mints(
    markets: Iterable[DexMarketSnapshot], target_mints: set[str], max_depth: int
) -> set[str]:
    """Return pool edges in bounded simple cycles rooted at selected mints."""
    adjacency: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for market in markets:
        left, right = market.base_mint, market.quote_mint
        if left and right and left != right:
            adjacency[left].append((right, market.pool_address))
            adjacency[right].append((left, market.pool_address))
    included: set[str] = set()
    for depth in range(2, max_depth + 1):
        for root in target_mints or set(adjacency):
            if root not in adjacency:
                continue
            budget = 100_000
            expansions = 0

            def walk(node: str, seen: set[str], path: list[str]) -> None:
                nonlocal expansions
                for neighbor, edge in adjacency[node]:
                    expansions += 1
                    if expansions > budget:
                        return
                    size = len(path) + 1
                    if size == depth and neighbor == root:
                        included.update((*path, edge))
                    elif size < depth and neighbor not in seen:
                        walk(neighbor, seen | {neighbor}, [*path, edge])

            walk(root, {root}, [])
    return included


def _catalog_route_candidates(
    markets: Iterable[DexMarketSnapshot],
    activity_scores: Mapping[str, int],
    *,
    max_hops: int = LISTENER_MAX_ROUTE_HOPS,
    limit: int = LISTENER_ROUTE_CANDIDATE_LIMIT,
) -> tuple[tuple[str, ...], ...]:
    """Enumerate bounded simple cycles, retaining each pool as a distinct edge."""
    by_pool = {
        market.pool_address: market
        for market in markets
        if market.base_mint and market.quote_mint and market.base_mint != market.quote_mint
    }
    adjacency: dict[str, list[DexMarketSnapshot]] = defaultdict(list)
    for market in by_pool.values():
        adjacency[market.base_mint].append(market)
        adjacency[market.quote_mint].append(market)
    routes: set[tuple[str, ...]] = set()
    per_pass_limit = max(1, limit // 2)
    orders = (
        lambda pool: (-activity_scores.get(pool.pool_address, 0), pool.pool_address),
        lambda pool: (activity_scores.get(pool.pool_address, 0), pool.pool_address),
    )
    for order in orders:
        for edges in adjacency.values():
            edges.sort(key=order)
        pass_routes = 0
        expansions = 0
        expansion_limit = per_pass_limit * 50

        def visit(
            start: str,
            current: str,
            path: tuple[str, ...],
            seen_mints: frozenset[str],
        ) -> None:
            nonlocal expansions, pass_routes
            if pass_routes >= per_pass_limit or expansions >= expansion_limit:
                return
            if len(path) >= max_hops:
                return
            for market in adjacency[current]:
                expansions += 1
                if expansions >= expansion_limit:
                    return
                pool_address = market.pool_address
                if pool_address in path:
                    continue
                next_mint = (
                    market.quote_mint
                    if current == market.base_mint
                    else market.base_mint
                )
                if next_mint == start:
                    if path:
                        routes.add(tuple(sorted((*path, pool_address))))
                        pass_routes += 1
                        if pass_routes >= per_pass_limit:
                            return
                    continue
                if next_mint < start or next_mint in seen_mints:
                    continue
                visit(start, next_mint, (*path, pool_address), seen_mints | {next_mint})
                if pass_routes >= per_pass_limit:
                    return

        for start in sorted(adjacency):
            visit(start, start, (), frozenset({start}))
            if pass_routes >= per_pass_limit or expansions >= expansion_limit:
                break
    return tuple(sorted(routes))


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


def _decode_meteora_dynamic_vault_token_account(data: bytes) -> str | None:
    """Read the SPL token vault from a Meteora Dynamic Vault account.

    The account is Anchor serialized as discriminator, enabled byte, two bump
    bytes, total_amount, then token_vault. Layout follows MeteoraAg/vault-sdk's
    `Vault` state definition.
    """
    if len(data) < 51 or data[:8] != _anchor_discriminator("Vault"):
        return None
    return _pubkey(data, 19)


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
    pool_fee_source: str | None = None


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
            swaps_enabled=not bool(data[329] & (1 << 2)),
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
    if dex_id == "meteora-damm-v1":
        # MeteoraAg/damm-v1-sdk's Pool account begins with the Anchor
        # discriminator followed by lpMint, tokenAMint, tokenBMint, aVault,
        # and bVault. Only these stable identity fields are needed here.
        if len(data) < 168 or data[:8] != _anchor_discriminator("Pool"):
            return None
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 40),
            _pubkey(data, 72),
            _pubkey(data, 104),
            _pubkey(data, 136),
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


@dataclass(frozen=True)
class PoolLiquidityObservation:
    """A timestamped on-chain check of a pool's tradable inventory."""

    reserve_a: int | None
    reserve_b: int | None
    active_liquidity: int | None
    observed_at: pd.Timestamp
    status: str
    reason: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "observed_at", DexMarketSnapshot._utc(self.observed_at))

    def as_dict(self) -> dict[str, Any]:
        return {
            "reserve_a": self.reserve_a,
            "reserve_b": self.reserve_b,
            "active_liquidity": self.active_liquidity,
            "observed_at": self.observed_at.isoformat(),
            "status": self.status,
            "reason": self.reason,
        }


class SolanaDexCatalog:
    """Durable API pool catalog, on-chain observations, and crawl cursors."""

    def __init__(self, path: str | Path | None = None) -> None:
        configured = path or os.getenv("SOLANA_DEX_CATALOG_PATH")
        self.path = Path(configured) if configured else DEFAULT_CATALOG_PATH
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = RLock()
        self._connection = sqlite3.connect(self.path, check_same_thread=False)
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA busy_timeout=5000")
        self._closed = False
        with self._connection:
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS pools (
                    market_id TEXT PRIMARY KEY,
                    pool_address TEXT,
                    market_json TEXT NOT NULL,
                    liquidity_json TEXT
                )"""
            )
            columns = {
                row[1] for row in self._connection.execute("PRAGMA table_info(pools)").fetchall()
            }
            if "pool_address" not in columns:
                self._connection.execute("ALTER TABLE pools ADD COLUMN pool_address TEXT")
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS checkpoints (
                    name TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )"""
            )
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS pool_activity_hourly (
                    pool_address TEXT NOT NULL,
                    hour_start_ms INTEGER NOT NULL,
                    update_count INTEGER NOT NULL,
                    last_update_ms INTEGER NOT NULL,
                    PRIMARY KEY(pool_address, hour_start_ms)
                )"""
            )
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS pool_activity_hourly_time "
                "ON pool_activity_hourly(hour_start_ms)"
            )

    def load(self) -> tuple[list[DexMarketSnapshot], dict[str, PoolLiquidityObservation], dict[str, str]]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT market_json, liquidity_json FROM pools"
            ).fetchall()
            checkpoints = dict(
                self._connection.execute("SELECT name, value FROM checkpoints").fetchall()
            )
        markets: list[DexMarketSnapshot] = []
        observations: dict[str, PoolLiquidityObservation] = {}
        for market_json, liquidity_json in rows:
            try:
                values = json.loads(market_json)
                market = DexMarketSnapshot(
                    market_id=values["market_id"],
                    chain_id=values["chain_id"],
                    dex_id=values["dex_id"],
                    pool_address=values["pool_address"],
                    base_mint=values["base_mint"],
                    quote_mint=values["quote_mint"],
                    base_symbol=values["base_symbol"],
                    quote_symbol=values["quote_symbol"],
                    price_usd=values.get("price_usd"),
                    price_native=values.get("price_native"),
                    quote_price_usd=values.get("quote_price_usd"),
                    liquidity_usd=values.get("liquidity_usd"),
                    volume_24h_usd=values.get("volume_24h_usd"),
                    buys_24h=values.get("buys_24h", 0),
                    sells_24h=values.get("sells_24h", 0),
                    pool_fee_bps=values.get("pool_fee_bps"),
                    pair_created_at=values.get("pair_created_at"),
                    observed_at=values["observed_at"],
                    source=values["source"],
                    source_url=values.get("source_url"),
                    onchain_last_update_at=values.get("onchain_last_update_at"),
                    pool_fee_source=values.get("pool_fee_source"),
                )
                markets.append(market)
                if liquidity_json:
                    value = json.loads(liquidity_json)
                    observations[market.pool_address] = PoolLiquidityObservation(
                        reserve_a=value.get("reserve_a"),
                        reserve_b=value.get("reserve_b"),
                        active_liquidity=value.get("active_liquidity"),
                        observed_at=value["observed_at"],
                        status=value["status"],
                        reason=value.get("reason"),
                    )
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                continue
        return markets, observations, checkpoints

    def load_token_metadata(self) -> dict[str, dict[str, str | None]]:
        """Return externally enriched token labels keyed by mint address."""
        with self._lock:
            try:
                rows = self._connection.execute(
                    "SELECT mint, symbol, name FROM token_metadata"
                ).fetchall()
            except sqlite3.OperationalError:
                return {}
        return {mint: {"symbol": symbol or None, "name": name or None}
                for mint, symbol, name in rows}

    def save_market(
        self,
        market: DexMarketSnapshot,
        observation: PoolLiquidityObservation | None = None,
    ) -> None:
        payload = market.as_dict()
        payload.pop("symbol", None)
        payload.pop("freshness_seconds", None)
        payload.pop("quote_unavailable_reason", None)
        with self._lock, self._connection:
            previous = self._connection.execute(
                "SELECT liquidity_json FROM pools WHERE market_id = ?", (market.market_id,)
            ).fetchone()
            liquidity_json = (
                json.dumps(observation.as_dict(), separators=(",", ":"))
                if observation is not None
                else previous[0] if previous else None
            )
            self._connection.execute(
                "DELETE FROM pools WHERE pool_address = ? AND market_id != ?",
                (market.pool_address, market.market_id),
            )
            self._connection.execute(
                """INSERT INTO pools(market_id, pool_address, market_json, liquidity_json)
                   VALUES(?, ?, ?, ?)
                   ON CONFLICT(market_id) DO UPDATE SET
                     pool_address=excluded.pool_address,
                     market_json=excluded.market_json,
                     liquidity_json=excluded.liquidity_json""",
                (
                    market.market_id,
                    market.pool_address,
                    json.dumps(payload, separators=(",", ":")),
                    liquidity_json,
                ),
            )

    def save_observation(
        self, market_id: str, observation: PoolLiquidityObservation
    ) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                "UPDATE pools SET liquidity_json = ? WHERE market_id = ?",
                (json.dumps(observation.as_dict(), separators=(",", ":")), market_id),
            )

    def record_pool_activity(self, activity: Mapping[str, tuple[int, int]]) -> None:
        """Batch program-account update counts into hourly pool activity buckets."""
        if not activity:
            return
        rows = [
            (address, last_update_ms // 3_600_000 * 3_600_000, count, last_update_ms)
            for address, (count, last_update_ms) in activity.items()
            if address and count > 0
        ]
        if not rows:
            return
        cutoff_ms = max(row[1] for row in rows) - 7 * 24 * 3_600_000
        with self._lock, self._connection:
            self._connection.executemany(
                """INSERT INTO pool_activity_hourly(
                    pool_address, hour_start_ms, update_count, last_update_ms
                ) VALUES(?, ?, ?, ?)
                ON CONFLICT(pool_address, hour_start_ms) DO UPDATE SET
                    update_count=pool_activity_hourly.update_count + excluded.update_count,
                    last_update_ms=MAX(pool_activity_hourly.last_update_ms, excluded.last_update_ms)""",
                rows,
            )
            self._connection.execute(
                "DELETE FROM pool_activity_hourly WHERE hour_start_ms < ?", (cutoff_ms,)
            )

    def load_pool_activity_scores(self, *, window_hours: int = 24) -> dict[str, int]:
        """Return recent pool-account notification counts for ranking listener targets."""
        cutoff_ms = int(time.time() * 1000) - max(1, window_hours) * 3_600_000
        with self._lock:
            rows = self._connection.execute(
                """SELECT pool_address, SUM(update_count)
                   FROM pool_activity_hourly WHERE hour_start_ms >= ?
                   GROUP BY pool_address""",
                (cutoff_ms // 3_600_000 * 3_600_000,),
            ).fetchall()
        return {str(address): int(count) for address, count in rows}

    def checkpoint(self, name: str, value: str) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """INSERT INTO checkpoints(name, value) VALUES(?, ?)
                   ON CONFLICT(name) DO UPDATE SET value=excluded.value""",
                (name, value),
            )

    def get_checkpoint(self, name: str) -> str | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT value FROM checkpoints WHERE name = ?", (name,)
            ).fetchone()
        return str(row[0]) if row else None

    def delete_checkpoint(self, name: str) -> None:
        with self._lock, self._connection:
            self._connection.execute("DELETE FROM checkpoints WHERE name = ?", (name,))

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True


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
        self.discovery_pages = min(10, max(1, discovery_pages))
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
        self.discovery_pages_scanned = 0
        self.last_discovery_path: str | None = None
        self._unavailable_discovery_paths: set[str] = set()

    def discovery_paths(self) -> tuple[str, ...]:
        pages = self.discovery_pages
        paths = [
            f"/networks/{self.network}/new_pools?page={page}"
            for page in range(1, pages + 1)
        ]
        paths.extend(
            f"/networks/{self.network}/{endpoint}?page={page}"
            for endpoint in ("pools", "trending_pools")
            for page in range(1, pages + 1)
        )
        paths.extend(
            f"/networks/{self.network}/dexes/{api_dex_id}/pools?page={page}"
            for dex_id, api_dex_id in GECKOTERMINAL_DEX_IDS.items()
            if dex_id in SOLANA_DEX_PROGRAMS
            for page in range(1, pages + 1)
        )
        return tuple(paths)

    def discover_page(
        self, cursor: int = 0
    ) -> tuple[tuple[DexMarketSnapshot, ...], int, str | None]:
        """Fetch one bounded page and return the next durable crawl cursor."""

        paths = self.discovery_paths()
        if not paths:
            return (), 0, None
        cursor = self._next_available_cursor(cursor, paths)
        path = paths[cursor]
        try:
            payload = self._get(path)
        except GeckoTerminalNotFoundError:
            self._mark_page_and_later_unavailable(path, paths)
            self.last_error = None
            return (), self._next_available_cursor(cursor + 1, paths), path
        except DexMarketDataError as exc:
            self.last_error = str(exc)
            # Retry a rate-limited page on the next pass. Other failed pages
            # are skipped so one unsupported DEX endpoint cannot stall crawl.
            next_cursor = (
                cursor
                if isinstance(exc, GeckoTerminalRateLimitError)
                else self._next_available_cursor(cursor + 1, paths)
            )
            return (), next_cursor, path
        snapshots = tuple(
            snapshot
            for row in payload["data"]
            if (snapshot := self._parse_pool(row)) is not None
        )
        self.discovery_pages_scanned += 1
        self.last_discovery_path = path
        self.last_error = None
        return snapshots, (cursor + 1) % len(paths), path

    def _next_available_cursor(self, cursor: int, paths: tuple[str, ...]) -> int:
        cursor %= len(paths)
        for _ in paths:
            if paths[cursor] not in self._unavailable_discovery_paths:
                return cursor
            cursor = (cursor + 1) % len(paths)
        return cursor

    def _mark_page_and_later_unavailable(
        self, path: str, paths: tuple[str, ...]
    ) -> None:
        prefix, _, page_text = path.rpartition("?page=")
        try:
            page = int(page_text)
        except ValueError:
            self._unavailable_discovery_paths.add(path)
            return
        for candidate in paths:
            candidate_prefix, _, candidate_page_text = candidate.rpartition("?page=")
            try:
                candidate_page = int(candidate_page_text)
            except ValueError:
                continue
            if candidate_prefix == prefix and candidate_page >= page:
                self._unavailable_discovery_paths.add(candidate)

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
                if exc.code == 404:
                    self.last_error = None
                    raise GeckoTerminalNotFoundError(path) from exc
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
        # The public multi-pool endpoint accepts at most 30 pool addresses.
        payload = self._get(f"/networks/{self.network}/pools/multi/{','.join(addresses[:30])}")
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
        rpc_url: str | None = None,
        timeout_seconds: float = 20.0,
        max_account_batch: int = 100,
    ) -> None:
        self.rpc_url = rpc_url or os.getenv("SOLANA_HTTP_RPC_URL", SOLANA_RPC_HTTP)
        self.timeout_seconds = timeout_seconds
        self.max_account_batch = max(1, min(100, max_account_batch))
        self.rpc_requests = 0
        self.rpc_failures = 0
        self._rpc_counter_lock = Lock()
        self._rpc_min_interval_seconds = max(
            0.0, float(os.getenv("SOLANA_RPC_MIN_REQUEST_INTERVAL", "0.4"))
        )
        self._last_rpc_request_at = 0.0
        self.discovered_pools = 0
        self.last_error: str | None = None
        self.last_multiple_accounts_slot = 0
        self.last_account_slots: dict[str, int] = {}

    def _rpc(self, method: str, params: list[Any]) -> Any:
        with self._rpc_counter_lock:
            wait_seconds = self._rpc_min_interval_seconds - (
                time.monotonic() - self._last_rpc_request_at
            )
            if wait_seconds > 0:
                time.sleep(wait_seconds)
            self._last_rpc_request_at = time.monotonic()
            request_id = self.rpc_requests + 1
            self.rpc_requests += 1
        request = urllib.request.Request(
            self.rpc_url,
            data=json.dumps(
                {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
            ).encode(),
            headers={"Accept": "application/json", "Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                payload = json.loads(response.read())
        except HTTPError as exc:
            self.rpc_failures += 1
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            suffix = f" Retry-After: {retry_after}" if retry_after else ""
            raise DexMarketDataError(
                f"Solana RPC {method} failed: HTTP {exc.code}: {exc.reason}.{suffix}"
            ) from exc
        except Exception as exc:
            self.rpc_failures += 1
            raise DexMarketDataError(f"Solana RPC {method} failed: {exc}") from exc
        if payload.get("error") is not None:
            self.rpc_failures += 1
            raise DexMarketDataError(f"Solana RPC {method} error: {payload['error']}")
        return payload.get("result")

    @staticmethod
    def _is_response_size_error(exc: Exception) -> bool:
        message = str(exc).lower()
        return any(marker in message for marker in (
            "incompleteread", "response too large", "response size", "http error 413", "status code: 413"
        ))

    @staticmethod
    def _is_transient_rpc_error(exc: Exception) -> bool:
        message = str(exc).lower()
        return any(marker in message for marker in (
            "429", "502", "503", "504", "timed out", "timeout", "temporarily unavailable",
            "connection reset", "incompleteread", "remote end closed"
        ))

    def iter_program_accounts_partitioned(
        self,
        program_id: str,
        filters: list[dict[str, Any]],
        *,
        partition_offset: int,
        field_length: int,
        slice_offset: int,
        slice_length: int,
        initial_depth: int = 1,
        max_depth: int = 3,
        concurrency: int = 4,
        request_budget: int = 8192,
        checkpoint_load: Callable[[], str | None] | None = None,
        checkpoint_save: Callable[[str], None] | None = None,
    ):
        """Yield bounded getProgramAccounts partitions, subdividing large results."""
        from collections import deque

        initial_depth = max(1, min(initial_depth, field_length, max_depth))
        max_depth = max(initial_depth, min(max_depth, field_length))
        concurrency = max(1, concurrency)
        if 256 ** initial_depth > request_budget:
            raise DexMarketDataError(
                f"Initial partition count {256 ** initial_depth} exceeds RPC request budget {request_budget}"
            )
        pending = deque(bytes([value]) for value in range(256)) if initial_depth == 1 else deque(
            value.to_bytes(initial_depth, "big") for value in range(256 ** initial_depth)
        )
        if len(pending) > request_budget:
            raise DexMarketDataError(
                f"Initial partition count {len(pending)} exceeds RPC request budget {request_budget}"
            )
        completed_prefixes: set[bytes] = set()
        if checkpoint_load is not None:
            try:
                state = json.loads(checkpoint_load() or "null")
                if (
                    isinstance(state, dict)
                    and state.get("partition_offset") == partition_offset
                    and state.get("field_length") == field_length
                    and state.get("max_depth") == max_depth
                ):
                    pending = deque(_base58_decode(value) for value in state.get("pending", []))
                    completed_prefixes = {
                        _base58_decode(value) for value in state.get("completed", [])
                    }
                    if not pending:
                        print("[solana-rpc] partition checkpoint is complete; skipping scan", flush=True)
                        return
            except (TypeError, ValueError, json.JSONDecodeError):
                print("[solana-rpc] invalid partition checkpoint; starting fresh", flush=True)

        scheduled = 0
        completed = 0
        failed = 0
        subdivided = 0
        discovered = 0
        started = time.monotonic()

        def save_checkpoint(active: Iterable[bytes] = ()) -> None:
            if checkpoint_save is None:
                return
            outstanding = sorted(set(pending).union(active))
            checkpoint_save(json.dumps({
                "partition_offset": partition_offset,
                "field_length": field_length,
                "max_depth": max_depth,
                "pending": [_base58_encode(value) for value in outstanding],
                "completed": [_base58_encode(value) for value in sorted(completed_prefixes)],
            }, separators=(",", ":")))

        def fetch(prefix: bytes) -> list[Mapping[str, Any]]:
            partition_filter = {"memcmp": {
                "offset": partition_offset,
                "bytes": _base58_encode(prefix),
            }}
            config_filters = [*filters, partition_filter]
            params = [program_id, {
                "commitment": "confirmed",
                "encoding": "base64",
                "filters": config_filters,
                "dataSlice": {"offset": slice_offset, "length": slice_length},
            }]
            for attempt in range(3):
                try:
                    result = self._rpc("getProgramAccounts", params)
                    if not isinstance(result, list):
                        raise DexMarketDataError("RPC returned a malformed partition result")
                    return result
                except DexMarketDataError as exc:
                    retryable = self._is_response_size_error(exc) or self._is_transient_rpc_error(exc)
                    if retryable and attempt < 2:
                        retry_after = None
                        marker = "Retry-After:"
                        if marker in str(exc):
                            try:
                                retry_after = float(str(exc).split(marker, 1)[1].strip().split()[0])
                            except (IndexError, ValueError):
                                retry_after = None
                        delay = retry_after if retry_after is not None else (
                            0.5 * (2 ** attempt) + random.uniform(0.0, 0.5)
                        )
                        time.sleep(delay)
                        continue
                    raise
            return []

        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            inflight: dict[Future[list[Mapping[str, Any]]], bytes] = {}
            while pending or inflight:
                while pending and len(inflight) < concurrency:
                    if scheduled >= request_budget:
                        failed += len(pending)
                        pending.clear()
                        break
                    prefix = pending.popleft()
                    inflight[executor.submit(fetch, prefix)] = prefix
                    scheduled += 1
                save_checkpoint(inflight.values())
                if not inflight:
                    break
                done, _ = wait(inflight, return_when=FIRST_COMPLETED)
                for future in done:
                    prefix = inflight.pop(future)
                    try:
                        rows = future.result()
                    except Exception as exc:
                        if self._is_response_size_error(exc) and len(prefix) < max_depth:
                            pending.extend(prefix + bytes([value]) for value in range(256))
                            subdivided += 1
                            print(
                                f"[solana-rpc] subdividing {program_id} prefix {_base58_encode(prefix)} "
                                f"to depth {len(prefix) + 1}", flush=True,
                            )
                        else:
                            failed += 1
                            logger.error("RPC partition failed for %s prefix %s: %s", program_id, _base58_encode(prefix), exc)
                            print(
                                f"[solana-rpc] partition {_base58_encode(prefix)} failed: {exc}", flush=True
                            )
                            pending.appendleft(prefix)
                        completed += 1
                        save_checkpoint(inflight.values())
                        continue
                    discovered += len(rows)
                    completed += 1
                    completed_prefixes.add(prefix)
                    print(
                        f"[solana-rpc] partition {_base58_encode(prefix) or '<root>'} completed: "
                        f"{len(rows)} accounts; {completed} done, "
                        f"{len(pending) + len(inflight)} pending; "
                        f"{time.monotonic() - started:.1f}s elapsed",
                        flush=True,
                    )
                    if rows:
                        yield rows
                    save_checkpoint(inflight.values())
                    if completed % 32 == 0 or (not pending and not inflight):
                        print(
                            f"[solana-rpc] partition progress {completed} completed, "
                            f"{len(pending) + len(inflight)} pending, {discovered} accounts, "
                            f"{failed} failed, {subdivided} subdivisions, "
                            f"{time.monotonic() - started:.1f}s",
                            flush=True,
                        )
        if failed:
            raise DexMarketDataError(
                f"Partitioned RPC scan incomplete: {failed} partitions failed or exceeded request budget"
            )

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

    def discover(
        self,
        *,
        on_batch: Callable[[tuple[OnchainPoolDiscovery, ...]], None] | None = None,
        checkpoint_load: Callable[[str], str | None] | None = None,
        checkpoint_save: Callable[[str, str], None] | None = None,
        collect: bool = True,
    ) -> tuple[OnchainPoolDiscovery, ...]:
        return self._discover_round_robin(
            on_batch=on_batch,
            checkpoint_load=checkpoint_load,
            checkpoint_save=checkpoint_save,
            collect=collect,
        )

    def _discover_round_robin(
        self,
        *,
        on_batch: Callable[[tuple[OnchainPoolDiscovery, ...]], None] | None,
        checkpoint_load: Callable[[str], str | None] | None,
        checkpoint_save: Callable[[str, str], None] | None,
        collect: bool,
    ) -> tuple[OnchainPoolDiscovery, ...]:
        from collections import deque

        discoveries: list[OnchainPoolDiscovery] = []
        discovered_count = 0
        errors: list[str] = []
        streams: deque[dict[str, Any]] = deque()
        for dex_id, (program_id, account_name) in SOLANA_DEX_PROGRAMS.items():
            slice_config = ONCHAIN_DISCOVERY_SLICES.get(dex_id)
            if slice_config is None:
                continue
            print(f"[solana-rpc] querying all {dex_id} pools with partitioned getProgramAccounts ({program_id})", flush=True)
            slice_offset, slice_length, total_length = slice_config
            base_filters: list[dict[str, Any]] = [
                {"memcmp": {
                    "offset": 0,
                    "bytes": _base58_encode(_anchor_discriminator(account_name)),
                }}
            ]
            # Raydium CPMM PoolState is exactly 637 bytes. Restricting by
            # layout size excludes any other account types sharing a program.
            if dex_id == "raydium-cpmm":
                base_filters.append({"dataSize": 637})

            partition_field = ONCHAIN_DISCOVERY_PARTITION_FIELDS.get(dex_id)
            if partition_field is None:
                print(f"[solana-rpc] skipping {dex_id}: no verified partition field", flush=True)
                continue

            def stream_batches(
                _dex_id=dex_id,
                _program_id=program_id,
                _filters=base_filters,
                _partition_field=partition_field,
                _slice_offset=slice_offset,
                _slice_length=slice_length,
            ):
                try:
                    yield from self.iter_program_accounts_partitioned(
                        _program_id,
                        _filters,
                        partition_offset=_partition_field[0],
                        field_length=_partition_field[1],
                        slice_offset=_slice_offset,
                        slice_length=_slice_length,
                        initial_depth=int(os.getenv("SOLANA_RPC_PARTITION_INITIAL_DEPTH", "1")),
                        max_depth=int(os.getenv("SOLANA_RPC_PARTITION_MAX_DEPTH", "3")),
                        concurrency=int(os.getenv("SOLANA_RPC_PARTITION_CONCURRENCY", "1")),
                        request_budget=int(os.getenv("SOLANA_RPC_PARTITION_REQUEST_BUDGET", "4096")),
                        checkpoint_load=(
                            (lambda name=f"rpc-partitions:{_dex_id}": checkpoint_load(name))
                            if checkpoint_load else None
                        ),
                        checkpoint_save=(
                            (lambda value, name=f"rpc-partitions:{_dex_id}": checkpoint_save(name, value))
                            if checkpoint_save else None
                        ),
                    )
                except DexMarketDataError as exc:
                    errors.append(f"{_dex_id}: {exc}")
                    print(f"[solana-rpc] {_dex_id} scan failed: {exc}", flush=True)

            streams.append({
                "dex_id": dex_id,
                "account_name": account_name,
                "slice_offset": slice_offset,
                "slice_length": slice_length,
                "total_length": total_length,
                "started": time.monotonic(),
                "iterator": iter(stream_batches()),
                "matched": 0,
                "decoded": 0,
            })

        while streams:
            stream = streams.popleft()
            dex_id = stream["dex_id"]
            account_name = stream["account_name"]
            try:
                accounts = next(stream["iterator"])
            except StopIteration:
                print(
                    f"[solana-rpc] {dex_id} scan finished: {stream['matched']} account rows, "
                    f"{stream['decoded']} pools in {time.monotonic() - stream['started']:.1f}s",
                    flush=True,
                )
                continue
            stream["matched"] += len(accounts)
            batch_discoveries: list[OnchainPoolDiscovery] = []
            partition_addresses: set[str] = set()
            for account in accounts:
                if not isinstance(account, Mapping):
                    continue
                raw = self._account_bytes(
                    account.get("account") or {},
                    slice_offset=stream["slice_offset"],
                    total_length=stream["total_length"],
                    discriminator=_anchor_discriminator(account_name),
                )
                pool_address = str(account.get("pubkey") or "")
                if not pool_address or pool_address in partition_addresses:
                    continue
                state = _decode_onchain_pool(dex_id, raw or b"")
                if state is None:
                    continue
                stream["decoded"] += 1
                discovered_count += 1
                partition_addresses.add(pool_address)
                discovery = OnchainPoolDiscovery(dex_id, pool_address, state)
                batch_discoveries.append(discovery)
                if collect:
                    discoveries.append(discovery)
            print(
                f"[solana-rpc] round-robin {dex_id}: {len(accounts)} accounts, "
                f"{len(batch_discoveries)} decoded; {len(streams)} other DEX streams queued",
                flush=True,
            )
            if batch_discoveries and on_batch is not None:
                on_batch(tuple(batch_discoveries))
            streams.append(stream)

        self.discovered_pools = discovered_count if not collect else len(discoveries)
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

    def current_epoch(self) -> int:
        """Read the current epoch needed by Token-2022 and Meteora DLMM quotes."""
        result = self._rpc("getEpochInfo", [{"commitment": "confirmed"}])
        try:
            return int(result["epoch"])
        except (KeyError, TypeError, ValueError) as exc:
            raise DexMarketDataError("Solana RPC getEpochInfo returned an invalid result") from exc

    def recent_prioritization_fees(self) -> tuple[int, ...]:
        """Read recent free-RPC priority-fee samples in micro-lamports per CU."""
        result = self._rpc("getRecentPrioritizationFees", [])
        if not isinstance(result, list):
            raise DexMarketDataError(
                "Solana RPC getRecentPrioritizationFees returned an invalid result"
            )
        fees: list[int] = []
        for row in result:
            try:
                fee = int(row["prioritizationFee"])
            except (KeyError, TypeError, ValueError):
                continue
            if fee >= 0:
                fees.append(fee)
        return tuple(fees)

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
    liquidity_validated_pools: int = 0
    liquidity_pending_pools: int = 0
    liquidity_unsupported_pools: int = 0
    liquidity_stale_pools: int = 0
    liquidity_oldest_validation_age_seconds: float | None = None
    onchain_updates: int = 0
    program_handler_ms_total: float = 0.0
    program_handler_count: int = 0
    account_handler_ms_total: float = 0.0
    account_handler_count: int = 0
    account_role_ms_total: dict[str, float] = field(default_factory=dict)
    account_role_count: dict[str, int] = field(default_factory=dict)
    handler_samples: deque[tuple[float, str, float]] = field(default_factory=deque)
    program_decode_ms_total: float = 0.0
    program_decode_count: int = 0
    program_decoded_pool_count: int = 0
    program_non_pool_notifications_skipped: int = 0
    program_unmonitored_skipped: int = 0
    program_pool_addresses_seen: set[str] = field(default_factory=set)
    program_apply_ms_total: float = 0.0
    program_apply_count: int = 0
    program_market_rows_published: int = 0
    route_recompute_ms_total: float = 0.0
    route_recompute_lock_wait_ms_total: float = 0.0
    route_recompute_count: int = 0
    route_calculation_count_total: int = 0
    route_calculation_count_last: int = 0
    route_opportunity_count_last: int = 0
    route_quote_ready_pool_count_last: int = 0
    route_quote_ready_mint_count_last: int = 0
    stage_ms_total: dict[str, float] = field(default_factory=dict)
    stage_ms_max: dict[str, float] = field(default_factory=dict)
    stage_call_count: dict[str, int] = field(default_factory=dict)
    onchain_price_updates: int = 0
    onchain_messages_per_second: float = 0.0
    account_messages_per_second: float = 0.0
    account_notification_bytes_per_second: float = 0.0
    account_messages_per_second_by_shard: dict[int, float] = field(default_factory=dict)
    onchain_processing_ms_max: float = 0.0
    subscriptions: int = 0
    healthy_subscriptions: int = 0
    account_subscriptions: int = 0
    healthy_account_subscriptions: int = 0
    account_shard_subscriptions: dict[int, int] = field(default_factory=dict)
    healthy_account_shard_subscriptions: dict[int, int] = field(default_factory=dict)
    account_shard_subscriptions: dict[int, int] = field(default_factory=dict)
    healthy_account_shard_subscriptions: dict[int, int] = field(default_factory=dict)
    account_reconnects: int = 0
    reconnects: int = 0
    last_update_at: pd.Timestamp | None = None
    last_error: str | None = None
    price_source: str = "Solana WebSocket account updates"
    update_mode: str = (
        "RPC pool discovery + Solana programSubscribe/accountSubscribe pool data"
    )

    def record_handler_sample(self, kind: str, elapsed_ms: float) -> None:
        now = time.monotonic()
        self.handler_samples.append((now, kind, elapsed_ms))
        while self.handler_samples and self.handler_samples[0][0] < now - 10.0:
            self.handler_samples.popleft()

    def recent_handler_summary(self, window_seconds: float = 10.0) -> dict[str, Any]:
        now = time.monotonic()
        cutoff = now - window_seconds
        while self.handler_samples and self.handler_samples[0][0] < cutoff:
            self.handler_samples.popleft()
        program = [sample[2] for sample in self.handler_samples if sample[1] == "program"]
        account = [sample[2] for sample in self.handler_samples if sample[1] == "account"]
        total_ms = sum(program) + sum(account)
        return {
            "window_seconds": window_seconds,
            "program_count": len(program),
            "account_count": len(account),
            "program_ms": sum(program),
            "account_ms": sum(account),
            "utilization_pct": total_ms / (window_seconds * 1000.0) * 100.0,
        }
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
            "liquidity_validated_pools": self.liquidity_validated_pools,
            "liquidity_pending_pools": self.liquidity_pending_pools,
            "liquidity_unsupported_pools": self.liquidity_unsupported_pools,
            "liquidity_stale_pools": self.liquidity_stale_pools,
            "liquidity_oldest_validation_age_seconds": self.liquidity_oldest_validation_age_seconds,
            "onchain_updates": self.onchain_updates,
            "onchain_price_updates": self.onchain_price_updates,
            "onchain_messages_per_second": self.onchain_messages_per_second,
            "account_messages_per_second": self.account_messages_per_second,
            "account_notification_bytes_per_second": self.account_notification_bytes_per_second,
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


ProgramUpdateHandler = Callable[[str, str, int, bytes, int], Awaitable[None]]
AccountUpdateHandler = Callable[[str, int, object, int], Awaitable[None]]
SlotUpdateHandler = Callable[[int], Awaitable[None]]


def _weighted_account_shard(address: str, capacities: list[int]) -> int:
    """Assign an account to a shard in proportion to its subscription capacity."""
    digest = hashlib.sha256(address.encode()).digest()
    best_index, best_score = 0, float("inf")
    for index, capacity in enumerate(capacities):
        sample = (int.from_bytes(hashlib.sha256(digest + index.to_bytes(4, "big")).digest()[:8], "big") + 1) / (2**64 + 1)
        score = -math.log(sample) / max(1, capacity)
        if score < best_score:
            best_index, best_score = index, score
    return best_index


class SolanaProgramWatcher:
    """Subscribe to every account update emitted by the configured DEX programs."""

    def __init__(
        self,
        websocket_url: str = SOLANA_RPC_WEBSOCKET,
        *,
        reconnect_delay: float = 5.0,
        stats_interval_seconds: float = 5.0,
        stats: DexMonitorStats | None = None,
        event_callback: Callable[..., None] | None = None,
    ) -> None:
        self.websocket_url = websocket_url
        self.reconnect_delay = max(1.0, reconnect_delay)
        self.stats_interval_seconds = max(5.0, stats_interval_seconds)
        self.stats = stats or DexMonitorStats()
        self.event_callback = event_callback

    @staticmethod
    async def _wait_before_reconnect(
        stop_event: asyncio.Event,
        base_delay: float,
        attempt: int,
    ) -> None:
        delay = min(60.0, base_delay * (2 ** min(max(0, attempt - 1), 4)))
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass

    async def run(
        self,
        programs: Mapping[str, tuple[str, str]],
        on_update: ProgramUpdateHandler,
        stop_event: asyncio.Event,
        on_pool_notification: Callable[[str, int], None] | None = None,
    ) -> None:
        try:
            from websockets.asyncio.client import connect
        except ImportError as exc:
            raise RuntimeError("websockets is required for Solana program monitoring") from exc
        if not programs:
            return
        reconnect_attempt = 0
        pool_discriminators = {
            dex_id: _anchor_discriminator(account_name)
            for dex_id, (_program_id, account_name) in programs.items()
        }
        pending_updates: dict[str, tuple[str, int, bytes, int]] = {}
        queued_addresses: set[str] = set()
        update_queue: asyncio.Queue[str] = asyncio.Queue()
        coalesced_updates = 0

        async def process_updates() -> None:
            nonlocal coalesced_updates
            while True:
                address = await update_queue.get()
                update = pending_updates.pop(address, None)
                queued_addresses.discard(address)
                if update is None:
                    update_queue.task_done()
                    continue
                dex_id, slot, data, received_at_ms = update
                started = time.perf_counter()
                try:
                    await on_update(dex_id, address, slot, data, received_at_ms)
                except Exception:
                    logger.exception("Failed to process Solana program update for %s", address)
                elapsed = (time.perf_counter() - started) * 1000.0
                self.stats.program_handler_ms_total += elapsed
                self.stats.program_handler_count += 1
                self.stats.record_handler_sample("program", elapsed)
                self.stats.onchain_processing_ms_max = max(
                    self.stats.onchain_processing_ms_max, elapsed
                )
                update_queue.task_done()

        worker = asyncio.create_task(process_updates())
        while not stop_event.is_set():
            connected_at = time.monotonic()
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
                    for request_id, (dex_id, (program_id, _account_name)) in enumerate(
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
                                        },
                                    ],
                                }
                            )
                        )
                        # The request id is enough to map the subscription result
                        # once the server acknowledges it.
                        pending[request_id] = dex_id
                        await asyncio.sleep(0.2)
                    self.stats.healthy_subscriptions = 0
                    window_started = time.monotonic()
                    window_messages = 0
                    window_notifications = 0
                    window_skipped_before = self.stats.program_non_pool_notifications_skipped
                    window_updates_before = self.stats.program_handler_count
                    window_stage_ms_before = dict(self.stats.stage_ms_total)
                    window_stage_calls_before = dict(self.stats.stage_call_count)
                    while not stop_event.is_set():
                        raw_message = await asyncio.wait_for(socket.recv(), timeout=35)
                        received_at_ms = int(time.time() * 1000)
                        message = json.loads(raw_message)
                        if "result" in message and isinstance(message["result"], int):
                            subscriptions[message["result"]] = pending.get(
                                message.get("id"), "unknown"
                            )
                            program = self.stats.programs.get(subscriptions[message["result"]])
                            if program is not None:
                                program["healthy"] = True
                            self.stats.healthy_subscriptions += 1
                            continue
                        if message.get("method") != "programNotification":
                            continue
                        window_notifications += 1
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
                        pool_address = str(value.get("pubkey") or "")
                        if pool_address:
                            self.stats.program_pool_addresses_seen.add(pool_address)
                        if not pool_address:
                            continue
                        account_data = base64.b64decode(encoded)
                        if account_data[:8] != pool_discriminators.get(dex_id):
                            self.stats.program_non_pool_notifications_skipped += 1
                            continue
                        if on_pool_notification is not None:
                            on_pool_notification(pool_address, received_at_ms)
                        if pool_address in queued_addresses:
                            coalesced_updates += 1
                        else:
                            queued_addresses.add(pool_address)
                            update_queue.put_nowait(pool_address)
                        pending_updates[pool_address] = (
                            dex_id,
                            int(result.get("context", {}).get("slot", 0)),
                            account_data,
                            received_at_ms,
                        )
                        window_messages += 1
                        self.stats.onchain_updates += 1
                        self.stats.last_update_at = _utc_now()
                        program = self.stats.programs.get(dex_id)
                        if program is not None:
                            program["updates"] = program.get("updates", 0) + 1
                            program["last_update_at"] = self.stats.last_update_at.isoformat()
                        if (
                            window_notifications
                            and time.monotonic() - window_started >= self.stats_interval_seconds
                        ):
                            elapsed_window = max(1.0, time.monotonic() - window_started)
                            self.stats.onchain_messages_per_second = window_notifications / elapsed_window
                            processed = self.stats.program_handler_count - window_updates_before
                            average_handler_ms = (
                                self.stats.program_handler_ms_total
                                / max(1, self.stats.program_handler_count)
                            )
                            stage_costs = []
                            for stage, total_ms in self.stats.stage_ms_total.items():
                                delta_ms = total_ms - window_stage_ms_before.get(stage, 0.0)
                                delta_calls = (
                                    self.stats.stage_call_count.get(stage, 0)
                                    - window_stage_calls_before.get(stage, 0)
                                )
                                if delta_ms > 0:
                                    stage_costs.append((delta_ms, stage, delta_calls))
                            stage_costs.sort(reverse=True)
                            stage_summary = ", ".join(
                                f"{stage}={total_ms:.0f}ms/{calls}"
                                for total_ms, stage, calls in stage_costs[:6]
                            ) or "none"
                            logger.info(
                                "Solana program stream: %.1f notifications/s, %.1f pool updates/s, "
                                "%d non-pool skipped, %d processed, %d coalesced, "
                                "%d distinct accounts, avg handler %.1f ms; stage time: %s",
                                window_notifications / elapsed_window,
                                window_messages / elapsed_window,
                                self.stats.program_non_pool_notifications_skipped - window_skipped_before,
                                processed,
                                coalesced_updates,
                                len(self.stats.program_pool_addresses_seen),
                                average_handler_ms,
                                stage_summary,
                            )
                            window_started = time.monotonic()
                            window_messages = 0
                            window_notifications = 0
                            window_skipped_before = self.stats.program_non_pool_notifications_skipped
                            window_updates_before = self.stats.program_handler_count
                            window_stage_ms_before = dict(self.stats.stage_ms_total)
                            window_stage_calls_before = dict(self.stats.stage_call_count)
                            coalesced_updates = 0
            except asyncio.CancelledError:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)
                raise
            except Exception as exc:
                self.stats.healthy_subscriptions = 0
                for program in self.stats.programs.values():
                    program["healthy"] = False
                self.stats.reconnects += 1
                self.stats.last_error = str(exc)
                logger.warning("Solana program WebSocket disconnected: %s", exc)
                if not stop_event.is_set():
                    rate_limited = "rate limit" in str(exc).lower() or "1013" in str(exc)
                    if rate_limited or time.monotonic() - connected_at < 60.0:
                        reconnect_attempt += 1
                    else:
                        reconnect_attempt = 1
                    await self._wait_before_reconnect(
                        stop_event, self.reconnect_delay, reconnect_attempt
                    )
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


class SolanaAccountWatcher:
    """Reconnectable account subscriptions for vault and mint state."""

    def __init__(
        self,
        websocket_url: str = SOLANA_RPC_WEBSOCKET,
        *,
        reconnect_delay: float = 5.0,
        subscribe_delay: float = 0.5,
        max_subscriptions: int = 80,
        shard_id: int = 0,
        shard_count: int = 1,
        stats: DexMonitorStats | None = None,
        event_callback: Callable[..., None] | None = None,
        subscription_callback: Callable[[], None] | None = None,
        initial_subscriptions_settled: asyncio.Event | None = None,
    ) -> None:
        self.websocket_url = websocket_url
        self.reconnect_delay = max(1.0, reconnect_delay)
        # The free public RPC endpoint rejects large bursts of subscription
        # requests even when the eventual subscription count is reasonable.
        self.subscribe_delay = max(0.01, subscribe_delay)
        self.max_subscriptions = max(1, max_subscriptions)
        self.shard_id = shard_id
        self.label = f"account shard {shard_id + 1}/{shard_count}"
        self.stats = stats or DexMonitorStats()
        self.event_callback = event_callback
        self.subscription_callback = subscription_callback
        self.initial_subscriptions_settled = initial_subscriptions_settled
        self.connection_state = "starting"
        self.reconnects = 0
        self.target_feed_count = 0
        self.pending_feed_details: tuple[dict[str, Any], ...] = ()
        self.last_subscription_rejection: dict[str, str] | None = None
        self.accepted_addresses: set[str] = set()
        self.notified_addresses: set[str] = set()
        self.empty_addresses: set[str] = set()
        self.account_notifications_received = 0
        self.account_notifications_matched = 0
        self.account_notifications_unmatched = 0
        self.empty_account_notifications = 0
        self._wait_before_reconnect = SolanaProgramWatcher._wait_before_reconnect

    @property
    def service_name(self) -> str:
        host = (urlsplit(self.websocket_url).hostname or "").lower()
        return {
            "api.mainnet-beta.solana.com": "Solana public RPC",
            "solana-rpc.publicnode.com": "PublicNode",
            "mainnet.helius-rpc.com": "Helius",
            "solana-mainnet.streaming.alchemy.com": "Alchemy",
        }.get(host, host or "configured RPC")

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
        reconnect_attempt = 0
        last_empty_log = 0.0
        empty_logged = False
        while not stop_event.is_set():
            if not descriptors():
                self.connection_state = "waiting for feeds"
                if self.initial_subscriptions_settled is not None:
                    self.initial_subscriptions_settled.set()
                if not empty_logged or time.monotonic() - last_empty_log >= 30.0:
                    logger.info("No account feeds assigned to %s yet", self.label)
                    last_empty_log = time.monotonic()
                    empty_logged = True
                await asyncio.sleep(1.0)
                continue
            empty_logged = False
            all_descriptors = dict(descriptors())
            self.target_feed_count = len(all_descriptors)
            self.connection_state = "connecting"
            desired_count = len(all_descriptors)
            selected_descriptors = dict(list(all_descriptors.items())[: self.max_subscriptions])
            connected_at = time.monotonic()
            sender_task: asyncio.Task[None] | None = None
            reported_subscription_errors: set[str] = set()
            try:
                async with connect(
                    self.websocket_url,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                ) as socket:
                    self.connection_state = "connected"
                    logger.info(
                        "WebSocket connected to %s (%s)",
                        self.service_name,
                        self.label,
                    )
                    pending: dict[int, str] = {}
                    subscriptions: dict[int, str] = {}
                    address_subscriptions: dict[str, int] = {}
                    active_descriptors: dict[str, str] = {}
                    next_request_id = 1
                    requests_sent = 0
                    slot_request_id = 0
                    slot_subscription: int | None = None
                    send_queue: asyncio.Queue[tuple[str, float]] = asyncio.Queue()
                    cap_warning_logged = False
                    initial_target_addresses: set[str] = set()
                    pending_since: dict[str, float] = {}
                    sent_at_by_request: dict[int, float] = {}
                    retry_counts: dict[str, int] = {}

                    def publish_pending_details() -> None:
                        now = time.monotonic()
                        details = []
                        for address in active_descriptors:
                            if address in address_subscriptions:
                                continue
                            request_ids = [
                                candidate_id
                                for candidate_id, candidate_address in pending.items()
                                if candidate_address == address
                            ]
                            sent_at = max(
                                (sent_at_by_request[candidate_id] for candidate_id in request_ids
                                 if candidate_id in sent_at_by_request),
                                default=None,
                            )
                            started_at = sent_at or pending_since.get(address, now)
                            details.append({
                                "address": address,
                                "status": "awaiting acknowledgement" if sent_at is not None else "queued to send",
                                "age_seconds": max(0, int(now - started_at)),
                            })
                        self.pending_feed_details = tuple(details)

                    async def send_requests() -> None:
                        nonlocal requests_sent
                        while True:
                            request, delay_after = await send_queue.get()
                            await socket.send(request)
                            send_queue.task_done()
                            if '"method":"accountSubscribe"' in request.replace(" ", ""):
                                requests_sent += 1
                                try:
                                    request_id = int(json.loads(request).get("id"))
                                    if request_id in pending:
                                        sent_at_by_request[request_id] = time.monotonic()
                                        publish_pending_details()
                                except (TypeError, ValueError, json.JSONDecodeError):
                                    pass
                                if requests_sent % 25 == 0:
                                    logger.debug(
                                        "%s sent %d/%d subscription requests",
                                        self.label,
                                        requests_sent,
                                        self.max_subscriptions,
                                    )
                            if delay_after:
                                await asyncio.sleep(delay_after)

                    sender_task = asyncio.create_task(send_requests())
                    if on_slot is not None:
                        send_queue.put_nowait((
                            json.dumps(
                                {
                                    "jsonrpc": "2.0",
                                    "id": slot_request_id,
                                    "method": "slotSubscribe",
                                    "params": [],
                                }
                            ), 0.0))

                    async def subscribe(address: str, encoding: str) -> None:
                        nonlocal next_request_id
                        request_id = next_request_id
                        next_request_id += 1
                        pending[request_id] = address
                        pending_since[address] = time.monotonic()
                        send_queue.put_nowait((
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
                            ), self.subscribe_delay))

                    async def retry_unacknowledged() -> None:
                        now = time.monotonic()
                        retry_addresses = []
                        for address, encoding in active_descriptors.items():
                            if address in address_subscriptions:
                                continue
                            request_ids = [
                                request_id
                                for request_id, pending_address in pending.items()
                                if pending_address == address
                            ]
                            sent_times = [
                                sent_at_by_request[request_id]
                                for request_id in request_ids
                                if request_id in sent_at_by_request
                            ]
                            if (
                                sent_times
                                and now - max(sent_times) >= ACCOUNT_SUBSCRIPTION_ACK_TIMEOUT_SECONDS
                                and retry_counts.get(address, 0) < ACCOUNT_SUBSCRIPTION_MAX_ACK_RETRIES
                            ):
                                retry_addresses.append((address, encoding))
                        for address, encoding in retry_addresses:
                            retry_counts[address] = retry_counts.get(address, 0) + 1
                            logger.warning(
                                "Retrying unanswered WebSocket subscription for %s via %s (retry %d/%d)",
                                address,
                                self.service_name,
                                retry_counts[address],
                                ACCOUNT_SUBSCRIPTION_MAX_ACK_RETRIES,
                            )
                            await subscribe(address, encoding)
                        if retry_addresses:
                            publish_pending_details()

                    async def reconcile() -> None:
                        nonlocal next_request_id, cap_warning_logged
                        desired_all = dict(descriptors())
                        self.target_feed_count = len(desired_all)
                        desired = dict(
                            list(desired_all.items())[: self.max_subscriptions]
                        )
                        if self.initial_subscriptions_settled is not None and not self.initial_subscriptions_settled.is_set():
                            initial_target_addresses.clear()
                            initial_target_addresses.update(desired)
                        if len(desired_all) > self.max_subscriptions:
                            if not cap_warning_logged:
                                logger.warning(
                                    "Account listener capped at %d/%d catalog targets",
                                    self.max_subscriptions,
                                    len(desired_all),
                                )
                                cap_warning_logged = True
                        # Remove subscriptions only when an account is no longer
                        # part of the discovered pool set or its encoding changes.
                        for address in list(active_descriptors):
                            if (
                                address not in desired
                                or active_descriptors[address] != desired[address]
                            ):
                                subscription_id = address_subscriptions.pop(address, None)
                                if subscription_id is not None:
                                    subscriptions.pop(subscription_id, None)
                                    self.accepted_addresses.discard(address)
                                    self.notified_addresses.discard(address)
                                    self.empty_addresses.discard(address)
                                    request_id = next_request_id
                                    next_request_id += 1
                                    send_queue.put_nowait((
                                        json.dumps(
                                            {
                                                "jsonrpc": "2.0",
                                                "id": request_id,
                                                "method": "accountUnsubscribe",
                                                "params": [subscription_id],
                                            }
                                        ), 0.0))
                                for request_id, pending_address in tuple(pending.items()):
                                    if pending_address == address:
                                        pending.pop(request_id, None)
                                        sent_at_by_request.pop(request_id, None)
                                pending_since.pop(address, None)
                                active_descriptors.pop(address, None)
                        sent_count = 0
                        for address, encoding in desired.items():
                            if address not in active_descriptors:
                                await subscribe(address, encoding)
                                active_descriptors[address] = encoding
                                sent_count += 1
                                if sent_count % 25 == 0:
                                    logger.debug(
                                        "Account listener queued %d/%d new subscription requests",
                                        sent_count,
                                        len(desired),
                                    )
                        self.stats.account_shard_subscriptions[self.shard_id] = len(active_descriptors)
                        self.stats.healthy_account_shard_subscriptions[self.shard_id] = len(address_subscriptions)
                        self.stats.account_subscriptions = sum(self.stats.account_shard_subscriptions.values())
                        self.stats.healthy_account_subscriptions = sum(self.stats.healthy_account_shard_subscriptions.values())
                        publish_pending_details()
                        if (
                            self.initial_subscriptions_settled is not None
                            and initial_target_addresses <= set(address_subscriptions)
                        ):
                            self.initial_subscriptions_settled.set()

                    await reconcile()
                    await retry_unacknowledged()
                    account_window_started = time.monotonic()
                    account_window_messages = 0
                    account_window_bytes = 0
                    last_ack_log = 0
                    first_update_logged = False
                    while not stop_event.is_set():
                        if sender_task.done():
                            sender_task.result()
                        if time.monotonic() - account_window_started >= 1:
                            await reconcile()
                            await retry_unacknowledged()
                        try:
                            raw_message = await asyncio.wait_for(socket.recv(), timeout=1)
                            received_at_ms = int(time.time() * 1000)
                            message = json.loads(raw_message)
                        except asyncio.TimeoutError:
                            await reconcile()
                            await retry_unacknowledged()
                            continue
                        if "result" in message and isinstance(message["result"], int):
                            if message.get("id") == slot_request_id:
                                slot_subscription = message["result"]
                                continue
                            address = pending.pop(message.get("id"), None)
                            if address is not None:
                                sent_at_by_request.pop(message.get("id"), None)
                                pending_since.pop(address, None)
                                if address in address_subscriptions:
                                    unsubscribe_request_id = next_request_id
                                    next_request_id += 1
                                    send_queue.put_nowait((
                                        json.dumps({
                                            "jsonrpc": "2.0",
                                            "id": unsubscribe_request_id,
                                            "method": "accountUnsubscribe",
                                            "params": [message["result"]],
                                        }), 0.0
                                    ))
                                    publish_pending_details()
                                    continue
                                subscriptions[message["result"]] = address
                                address_subscriptions[address] = message["result"]
                                self.accepted_addresses.add(address)
                                self.stats.healthy_account_shard_subscriptions[self.shard_id] = len(address_subscriptions)
                                self.stats.healthy_account_subscriptions = sum(self.stats.healthy_account_shard_subscriptions.values())
                                publish_pending_details()
                                if self.subscription_callback is not None:
                                    self.subscription_callback()
                                ack_count = len(address_subscriptions)
                                if ack_count in {1, 10, 25, 50, 100} or ack_count >= last_ack_log + 500:
                                    logger.debug(
                                        "%s acknowledged %d/%d subscriptions",
                                        self.label,
                                        ack_count,
                                        len(active_descriptors),
                                    )
                                    last_ack_log = ack_count
                                if (
                                    self.initial_subscriptions_settled is not None
                                    and initial_target_addresses <= set(address_subscriptions)
                                ):
                                    self.initial_subscriptions_settled.set()
                            continue
                        if "error" in message:
                            if message.get("id") == slot_request_id:
                                self.stats.last_error = f"slotSubscribe failed: {message['error']}"
                                continue
                            address = pending.pop(message.get("id"), None)
                            if address is not None:
                                sent_at_by_request.pop(message.get("id"), None)
                                pending_since.pop(address, None)
                                if not any(
                                    pending_address == address
                                    for pending_address in pending.values()
                                ):
                                    active_descriptors.pop(address, None)
                                self.last_subscription_rejection = {
                                    "address": address,
                                    "error": str(message["error"]),
                                }
                                publish_pending_details()
                            self.stats.last_error = str(message["error"])
                            error_obj = message["error"]
                            error_text = str(error_obj)
                            error_key = (
                                str(error_obj.get("code")),
                                str(error_obj.get("message")),
                            ) if isinstance(error_obj, dict) else error_text
                            if error_key not in reported_subscription_errors:
                                reported_subscription_errors.add(error_key)
                                logger.warning(
                                    "WebSocket subscription rejected by %s for %s: %s",
                                    self.service_name,
                                    address or "unknown account",
                                    error_text,
                                )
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
                            continue
                        if message.get("method") != "accountNotification":
                            continue
                        self.account_notifications_received += 1
                        params = message.get("params") or {}
                        result = params.get("result") or {}
                        value = result.get("value") or {}
                        address = subscriptions.get(params.get("subscription"))
                        if address is None:
                            self.account_notifications_unmatched += 1
                            continue
                        self.account_notifications_matched += 1
                        self.notified_addresses.add(address)
                        if not value:
                            self.empty_account_notifications += 1
                            self.empty_addresses.add(address)
                            await on_update(
                                address,
                                int(result.get("context", {}).get("slot", 0)),
                                value,
                                int(time.time() * 1000),
                            )
                            continue
                        self.empty_addresses.discard(address)
                        if not first_update_logged:
                            logger.debug("%s received its first update for %s", self.label, address)
                            first_update_logged = True
                        started = time.perf_counter()
                        await on_update(
                            address,
                            int(result.get("context", {}).get("slot", 0)),
                            value,
                            received_at_ms,
                        )
                        elapsed = (time.perf_counter() - started) * 1000.0
                        self.stats.account_handler_ms_total += elapsed
                        self.stats.account_handler_count += 1
                        self.stats.record_handler_sample("account", elapsed)
                        self.stats.onchain_updates += 1
                        self.stats.last_update_at = _utc_now()
                        account_window_messages += 1
                        account_window_bytes += len(raw_message.encode("utf-8"))
                        if time.monotonic() - account_window_started >= 5:
                            window_elapsed = max(1.0, time.monotonic() - account_window_started)
                            shard_rate = account_window_messages / window_elapsed
                            self.stats.account_messages_per_second_by_shard[self.shard_id] = shard_rate
                            self.stats.account_messages_per_second = sum(
                                self.stats.account_messages_per_second_by_shard.values()
                            )
                            self.stats.account_notification_bytes_per_second = (
                                self.stats.account_notification_bytes_per_second
                                - getattr(self, "_previous_window_bytes_per_second", 0.0)
                                + account_window_bytes / window_elapsed
                            )
                            self._previous_window_bytes_per_second = account_window_bytes / window_elapsed
                            logger.debug(
                                "%s: %.1f updates/s, %d/%d subscriptions live",
                                self.label,
                                shard_rate,
                                self.stats.healthy_account_subscriptions,
                                self.stats.account_subscriptions,
                            )
                            account_window_started = time.monotonic()
                            account_window_messages = 0
                            account_window_bytes = 0
                    sender_task.cancel()
                    await asyncio.gather(sender_task, return_exceptions=True)
                    sender_task = None
            except asyncio.CancelledError:
                if sender_task is not None:
                    sender_task.cancel()
                    await asyncio.gather(sender_task, return_exceptions=True)
                raise
            except Exception as exc:
                self.connection_state = "disconnected"
                self.reconnects += 1
                self.pending_feed_details = ()
                self.accepted_addresses.clear()
                self.notified_addresses.clear()
                self.empty_addresses.clear()
                if sender_task is not None:
                    sender_task.cancel()
                    await asyncio.gather(sender_task, return_exceptions=True)
                self.stats.account_shard_subscriptions[self.shard_id] = 0
                self.stats.healthy_account_shard_subscriptions[self.shard_id] = 0
                self.stats.account_subscriptions = sum(self.stats.account_shard_subscriptions.values())
                self.stats.healthy_account_subscriptions = sum(self.stats.healthy_account_shard_subscriptions.values())
                if self.subscription_callback is not None:
                    self.subscription_callback()
                self.stats.account_reconnects += 1
                self.stats.last_error = str(exc)
                logger.warning(
                    "WebSocket disconnected from %s (%s): %s",
                    self.service_name,
                    self.label,
                    exc,
                )
                if not stop_event.is_set():
                    rate_limited = "rate limit" in str(exc).lower() or "1013" in str(exc)
                    if rate_limited or time.monotonic() - connected_at < 60.0:
                        reconnect_attempt += 1
                    else:
                        reconnect_attempt = 1
                    await self._wait_before_reconnect(
                        stop_event, self.reconnect_delay, reconnect_attempt
                    )


class SolanaDexMarketMonitor:
    """Discovers Solana pools through RPC and streams state over WebSockets."""

    def __init__(
        self,
        client: GeckoTerminalClient | None = None,
        secondary_client: DexScreenerClient | None = None,
        onchain_discovery: SolanaProgramPoolDiscovery | None = None,
        catalog: SolanaDexCatalog | None = None,
        *,
        protocol_fee_rpc_url: str | None = None,
        websocket_url: str = SOLANA_RPC_WEBSOCKET,
        websocket_urls: Iterable[str] | None = None,
        websocket_provider_config: Mapping[str, Mapping[str, Any]] | None = None,
        refresh_interval: float = 30.0,
        discovery_interval: float = 60.0,
        rpc_discovery_enabled: bool = True,
        max_monitored_pools: int = 25,
        max_account_subscriptions: int = 80,
        route_calculations_enabled: bool = True,
        network_fee_estimator: Callable[[int], NetworkFeeEstimate | None] | None = None,
        event_callback: Callable[..., None] | None = None,
    ) -> None:
        self.client = client or GeckoTerminalClient()
        self.secondary_client = secondary_client or DexScreenerClient()
        self.onchain_discovery = onchain_discovery or SolanaProgramPoolDiscovery()
        self.catalog = catalog
        self._protocol_fee_rpc = None
        self._pumpswap_fee_discovery = None
        self._raydium_fee_discovery = None
        self._pumpswap_fee_config: PumpSwapFeeConfig | None = None
        self._pumpswap_fee_components_by_pool: dict[str, dict[str, int]] = {}
        network_fee_enabled = os.getenv("SOLANA_NETWORK_FEE_ESTIMATION", "1").strip().lower() not in {
            "0", "false", "no", "off",
        }
        self._network_fee_estimator = (
            network_fee_estimator
            if network_fee_estimator is not None
            else self._estimate_network_fee if network_fee_enabled else None
        )
        self._network_fee_cache: dict[int, tuple[float, NetworkFeeEstimate | None, str | None]] = {}
        self._recent_priority_fee_cache: tuple[float, int] | None = None
        self._current_epoch: int | None = None
        self._current_epoch_checked_at = 0.0
        self.websocket_url = websocket_url
        self.websocket_urls = tuple(dict.fromkeys(
            url.strip() for url in (websocket_urls or (websocket_url,)) if url.strip()
        )) or (websocket_url,)
        self.websocket_provider_config = {
            str(host).lower(): dict(config)
            for host, config in (websocket_provider_config or {}).items()
        }
        self.refresh_interval = max(15.0, refresh_interval)
        self.discovery_interval = max(self.refresh_interval, discovery_interval)
        self.rpc_discovery_enabled = rpc_discovery_enabled
        # Retain legacy keyword compatibility; subscriptions are not capped.
        del max_monitored_pools, max_account_subscriptions
        self.route_calculations_enabled = route_calculations_enabled
        self.event_callback = event_callback
        self.markets: dict[str, DexMarketSnapshot] = {}
        self.stats = DexMonitorStats()
        self.stop_event = asyncio.Event()
        self.started_monotonic = time.monotonic()
        self.watcher: SolanaProgramWatcher | None = None
        self.watcher_task: asyncio.Task[None] | None = None
        self.account_watcher: SolanaAccountWatcher | None = None
        self.account_watcher_task: asyncio.Task[None] | None = None
        self.account_watchers: list[SolanaAccountWatcher] = []
        self.account_watcher_tasks: list[asyncio.Task[None]] = []
        self.catalog_refresh_task: asyncio.Task[None] | None = None
        self._account_descriptors: dict[str, str] = {}
        self._account_roles: dict[str, tuple[str, str]] = {}
        self._listener_selected_pool_addresses: set[str] = set()
        self._listener_plan_cache_at = 0.0
        self._listener_plan_cache_pool_count = -1
        self._listener_cycle_pool_addresses: set[str] = set()
        self._listener_route_candidates: tuple[tuple[str, ...], ...] = ()
        self._listener_allocation_cache_at = 0.0
        self._listener_allocation_cache_pool_count = -1
        self._listener_allocated_pool_addresses: set[str] = set()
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
        self._byreal_tick_array_refresh_at: dict[str, float] = {}
        self._pool_state_updated_at: dict[str, pd.Timestamp] = {}

        self._pool_program_owners: dict[str, str] = {}
        self._account_data_addresses: set[str] = set()
        self._account_empty_addresses: set[str] = set()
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
        self._liquidity_vaults_by_pool: dict[str, tuple[str, str]] = {}
        self._mint_decimals: dict[str, int] = {}
        self._mint_supplies: dict[str, int] = {}
        self._mint_programs: dict[str, str] = {}
        self._mint_transfer_fee_configs: dict[str, TokenTransferFeeConfig | None] = {}
        self._mint_transfer_fee_known: dict[str, bool] = {}
        self._mint_prices_usd: dict[str, float] = {mint: 1.0 for mint in STABLECOIN_MINTS}
        self._route_opportunities: list[dict[str, Any]] = []
        self._last_route_blockers: dict[str, int] = {}
        self.route_base_mints: set[str] | None = None
        self.route_graph_max_depth = 4
        self._state_lock = _DiagnosticRLock()
        self._route_schedule_lock = Lock()
        self._route_timer: threading.Timer | None = None
        self._route_pending = False
        self._route_calculating = False
        self._route_last_started = 0.0
        self._last_notified_route_signature: tuple[tuple[Any, ...], ...] | None = None
        self._route_debounce_seconds = 0.15
        self._route_min_interval_seconds = 1.0
        self._merge_lock = RLock()
        self._last_discovery = 0.0
        self._pool_activity_cache_lock = Lock()
        self._pool_activity_scores: dict[str, int] = {}
        self._pool_activity_scores_at = 0.0
        self._liquidity_observations: dict[str, PoolLiquidityObservation] = {}
        self._liquidity_stats_lock = Lock()
        self._last_liquidity_stats_sync = 0.0
        self._liquidity_observation_persisted_at: dict[str, float] = {}
        if self.catalog is not None:
            saved_markets, observations, _checkpoints = self.catalog.load()
            self._merge(saved_markets, persist=False)
            self._liquidity_observations.update(observations)
            self._sync_liquidity_stats(force=True)
            self._refresh_account_descriptors()

    def _catalog_pool_addresses(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(market.pool_address for market in self._market_values_snapshot()))

    def _listener_graph_plan(
        self, *, force: bool = False
    ) -> tuple[tuple[DexMarketSnapshot, ...], tuple[tuple[str, ...], ...]]:
        markets = self._market_values_snapshot()
        now = time.monotonic()
        pool_count_changed = len(markets) != self._listener_plan_cache_pool_count
        if (
            not force
            and now - self._listener_plan_cache_at < LISTENER_PLAN_REFRESH_SECONDS
            and (
                not pool_count_changed
                or now - self._listener_plan_cache_at < LISTENER_DISCOVERY_REBALANCE_SECONDS
            )
        ):
            by_address = {market.pool_address: market for market in markets}
            eligible = tuple(
                market
                for address in self._listener_cycle_pool_addresses
                if (market := by_address.get(address)) is not None
            )
            return eligible, self._listener_route_candidates
        activity_scores = self._recent_pool_activity_scores()
        cycle_pools = _catalog_cycle_pool_addresses(markets)
        cycle_markets = tuple(
            market for market in markets if market.pool_address in cycle_pools
        )
        relevant_pool_addresses = _catalog_cycle_pools_for_mints(
            cycle_markets, self.route_base_mints or set(), self.route_graph_max_depth
        )
        cycle_markets = tuple(
            market for market in cycle_markets if market.pool_address in relevant_pool_addresses
        )
        routes = _catalog_route_candidates(cycle_markets, activity_scores)
        self._listener_plan_cache_at = now
        self._listener_plan_cache_pool_count = len(markets)
        self._listener_cycle_pool_addresses = {market.pool_address for market in cycle_markets}
        self._listener_route_candidates = routes
        logger.debug(
            "Listener cycle plan updated: base_mints=%s max_hops=%d eligible_cycle_pools=%d route_candidates=%d",
            ",".join(sorted(self.route_base_mints)) if self.route_base_mints else "all",
            self.route_graph_max_depth,
            len(cycle_markets),
            len(routes),
        )
        return cycle_markets, routes

    def _listener_qualified_mints(self) -> set[str]:
        """Return every mint that participates in at least one catalog cycle."""
        return {
            mint
            for market in self._listener_graph_plan()[0]
            for mint in (market.base_mint, market.quote_mint)
        }

    def _listener_eligible_markets(self) -> tuple[DexMarketSnapshot, ...]:
        return self._listener_graph_plan()[0]

    def _scanner_pool_is_good(self, market: DexMarketSnapshot) -> bool:
        observation = self._liquidity_observations.get(market.pool_address)
        if observation is None or observation.status != "valid":
            return False
        return (
            observation.reserve_a is not None
            and observation.reserve_a > 0
            and observation.reserve_b is not None
            and observation.reserve_b > 0
            and (
                market.dex_id not in CONCENTRATED_LIQUIDITY_DEX_IDS
                or (observation.active_liquidity or 0) > 0
            )
        )

    def _scanner_good_pool_addresses(self) -> set[str]:
        return {
            market.pool_address
            for market in self._market_values_snapshot()
            if self._scanner_pool_is_good(market)
        }

    def _record_stage(self, name: str, started: float) -> None:
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        self.stats.stage_ms_total[name] = self.stats.stage_ms_total.get(name, 0.0) + elapsed_ms
        self.stats.stage_ms_max[name] = max(self.stats.stage_ms_max.get(name, 0.0), elapsed_ms)
        self.stats.stage_call_count[name] = self.stats.stage_call_count.get(name, 0) + 1

    def _is_monitored_pool(self, pool_address: str) -> bool:
        return bool(pool_address)

    def _is_route_monitored_pool(self, pool_address: str) -> bool:
        return bool(pool_address)

    def _account_descriptor_signature(
        self, state: OnchainPoolState | None, pool_address: str
    ) -> tuple[Any, ...] | None:
        if state is None:
            return None
        tick_arrays: tuple[tuple[str, int], ...] = ()
        if (
            self.route_calculations_enabled
            and state.dex_id in {"raydium-clmm", "orca-whirlpool", "pancakeswap-clmm"}
            and state.tick_spacing is not None
            and state.tick_current_index is not None
        ):
            try:
                tick_arrays = tuple(sorted(_concentrated_tick_array_addresses(
                    state.dex_id,
                    pool_address,
                    state.tick_current_index,
                    state.tick_spacing,
                    radius=1,
                ).items()))
            except ValueError:
                tick_arrays = ()
        return (
            state.dex_id,
            state.mint_a,
            state.mint_b,
            state.vault_a,
            state.vault_b,
            state.curve_config,
            state.config_address,
            state.fee_config_address,
            state.tick_spacing,
            state.active_id // METEORA_BINS_PER_ARRAY if state.active_id is not None else None,
            tick_arrays,
        )

    def _pool_is_active(self, market: DexMarketSnapshot) -> bool:
        observation = self._liquidity_observations.get(market.pool_address)
        if observation is None or observation.status != "valid":
            return False
        age = max(0.0, (_utc_now() - observation.observed_at).total_seconds())
        return (
            age <= POOL_LIQUIDITY_VALIDATION_MAX_AGE_SECONDS
            and observation.reserve_a is not None
            and observation.reserve_a > 0
            and observation.reserve_b is not None
            and observation.reserve_b > 0
            and (
                market.dex_id not in CONCENTRATED_LIQUIDITY_DEX_IDS
                or (observation.active_liquidity or 0) > 0
            )
        )

    def _set_liquidity_observation(
        self,
        pool_address: str,
        reserve_a: int | None,
        reserve_b: int | None,
        active_liquidity: int | None,
        status: str,
        reason: str | None = None,
        *,
        publish: bool = True,
    ) -> None:
        previous = self._liquidity_observations.get(pool_address)
        observation = PoolLiquidityObservation(
            reserve_a,
            reserve_b,
            active_liquidity,
            _utc_now(),
            status,
            reason,
        )
        self._liquidity_observations[pool_address] = observation
        changed = previous is None or (
            previous.reserve_a != reserve_a
            or previous.reserve_b != reserve_b
            or previous.active_liquidity != active_liquidity
            or previous.status != status
            or previous.reason != reason
        )
        now_monotonic = time.monotonic()
        should_persist = (
            previous is None
            or (previous.status, previous.reason) != (status, reason)
            or now_monotonic - self._liquidity_observation_persisted_at.get(pool_address, 0.0) >= 5.0
        )
        if self.catalog is not None and should_persist:
            for market in self._market_values_snapshot():
                if market.pool_address == pool_address:
                    self.catalog.save_observation(market.market_id, observation)
            self._liquidity_observation_persisted_at[pool_address] = now_monotonic
        if changed:
            self._sync_liquidity_stats()
        if publish and changed:
            self._publish_pool_markets(pool_address, "liquidity")

    def _refresh_pool_liquidity_observation(
        self, pool_address: str, *, publish: bool = True
    ) -> None:
        state = self._pool_states.get(pool_address)
        if state is None:
            return
        liquidity_vault_a, liquidity_vault_b = self._liquidity_vaults_by_pool.get(
            pool_address, (state.vault_a, state.vault_b)
        )
        if liquidity_vault_a and liquidity_vault_b:
            updated_a = self._vault_updated_at.get(liquidity_vault_a)
            updated_b = self._vault_updated_at.get(liquidity_vault_b)
            now = _utc_now()
            if (
                updated_a is None
                or updated_b is None
                or (now - updated_a).total_seconds() > POOL_LIQUIDITY_VALIDATION_MAX_AGE_SECONDS
                or (now - updated_b).total_seconds() > POOL_LIQUIDITY_VALIDATION_MAX_AGE_SECONDS
            ):
                # The scanner validated the pool's reserves with RPC. The
                # dashboard intentionally listens to pool program updates only,
                # so a pool update alone must not erase that scan result merely
                # because no live vault-account check is running.
                previous = self._liquidity_observations.get(pool_address)
                if (
                    previous is not None
                    and previous.status == "valid"
                    and previous.reserve_a is not None and previous.reserve_a > 0
                    and previous.reserve_b is not None and previous.reserve_b > 0
                    and (
                        state.dex_id not in CONCENTRATED_LIQUIDITY_DEX_IDS
                        or (previous.active_liquidity or 0) > 0
                    )
                ):
                    return
                self._set_liquidity_observation(
                    pool_address, None, None, None, "pending", "reserve account check is stale",
                    publish=publish,
                )
                return
            reserve_a = self._vault_raw_amounts.get(liquidity_vault_a)
            reserve_b = self._vault_raw_amounts.get(liquidity_vault_b)
        elif state.dex_id == "meteora-damm-v2":
            reserve_a, reserve_b = state.reserve_a, state.reserve_b
        else:
            self._set_liquidity_observation(
                    pool_address, None, None, None, "unsupported", "reserve decoder unavailable",
                    publish=publish,
            )
            return
        if state.dex_id == "meteora-dlmm" and state.active_id is not None:
            active_array = self._meteora_bin_arrays.get(
                (pool_address, state.active_id // METEORA_BINS_PER_ARRAY)
            )
            active_liquidity = next(
                (
                    amount_x + amount_y
                    for bin_id, amount_x, amount_y, _ in active_array.bins
                    if bin_id == state.active_id and amount_x + amount_y > 0
                ),
                None,
            ) if active_array is not None else None
        else:
            active_liquidity = (
                state.liquidity
                if state.dex_id in CONCENTRATED_LIQUIDITY_DEX_IDS
                else None
            )
        if reserve_a is None or reserve_b is None:
            status, reason = "pending", "reserve account check is incomplete"
        elif reserve_a <= 0 or reserve_b <= 0:
            status, reason = "empty", "one or both token reserves are zero"
        elif state.dex_id in CONCENTRATED_LIQUIDITY_DEX_IDS and active_liquidity is None:
            status, reason = "pending", "active liquidity at current price is unavailable"
        elif active_liquidity is not None and active_liquidity <= 0:
            status, reason = "empty", "no active liquidity at current price"
        else:
            status, reason = "valid", None
        self._set_liquidity_observation(
            pool_address, reserve_a, reserve_b, active_liquidity, status, reason,
            publish=publish,
        )

    def _sync_liquidity_stats(self, *, force: bool = False) -> None:
        now_monotonic = time.monotonic()
        with self._liquidity_stats_lock:
            if not force and now_monotonic - self._last_liquidity_stats_sync < 1.0:
                return
            self._last_liquidity_stats_sync = now_monotonic
        now = _utc_now()
        ages: list[float] = []
        validated = stale = unsupported = 0
        for market in self._market_values_snapshot():
            observation = self._liquidity_observations.get(market.pool_address)
            if observation is None:
                continue
            age = max(0.0, (now - observation.observed_at).total_seconds())
            ages.append(age)
            if age > POOL_LIQUIDITY_VALIDATION_MAX_AGE_SECONDS:
                stale += 1
            elif observation.status in {"valid", "empty"}:
                validated += 1
            elif observation.status == "unsupported":
                unsupported += 1
        self.stats.liquidity_validated_pools = validated
        self.stats.liquidity_pending_pools = max(
            0, len(self.markets) - validated - stale - unsupported
        )
        self.stats.liquidity_unsupported_pools = unsupported
        self.stats.liquidity_stale_pools = stale
        self.stats.liquidity_oldest_validation_age_seconds = max(ages, default=None)
        eligible = self._listener_eligible_markets()
        self.stats.eligible_pools = len(eligible)
        self.stats.eligible_tokens = len(
            {mint for market in eligible for mint in (market.base_mint, market.quote_mint)}
        )
        self.stats.unique_tokens = len(
            {mint for market in eligible for mint in (market.base_mint, market.quote_mint)}
        )

    def _market_payload(self, market: DexMarketSnapshot) -> dict[str, Any]:
        payload = market.as_dict()
        observation = self._liquidity_observations.get(market.pool_address)
        if observation is None:
            status = "pending"
            age = None
        else:
            age = max(0.0, (_utc_now() - observation.observed_at).total_seconds())
            status = "stale" if age > POOL_LIQUIDITY_VALIDATION_MAX_AGE_SECONDS else observation.status
        payload["liquidity_validation"] = {
            "status": status,
            "reserve_a": observation.reserve_a if observation else None,
            "reserve_b": observation.reserve_b if observation else None,
            "active_liquidity": observation.active_liquidity if observation else None,
            "age_seconds": age,
            "reason": observation.reason if observation else None,
        }
        return payload

    def _attach_curve_market_identity(
        self, pool_address: str, state: OnchainPoolState
    ) -> OnchainPoolState | None:
        """Resolve Pump curve mints from its PDA-backed market identity."""

        if state.dex_id != "pump-fun" or state.mint_a:
            return state
        market = next(
            (
                candidate
                for candidate in self._market_values_snapshot()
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
                state.pool_fee_source or ONCHAIN_POOL_FEE_SOURCES.get(state.dex_id)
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

    def _canonicalize_market_program_owners(self) -> None:
        """Use the on-chain owner to collapse API aliases for known pool programs."""

        for market_id, market in self._market_items_snapshot():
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
        dexes: dict[str, set[str]] = defaultdict(set)
        for market in self._market_values_snapshot():
            if not self._scanner_pool_is_good(market):
                continue
            for mint in {market.base_mint, market.quote_mint}:
                dexes[mint].add(normalize_dex_id(market.dex_id))
        return {
            mint for mint, dex_ids in dexes.items() if len(dex_ids) >= 2
        }

    def _eligible_markets(self) -> tuple[DexMarketSnapshot, ...]:
        eligible_mints = self._eligible_mints()
        return tuple(
            market
            for market in self._market_values_snapshot()
            if self._scanner_pool_is_good(market)
            and ({market.base_mint, market.quote_mint} & eligible_mints)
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
        self._sync_liquidity_stats()

    def _apply_protocol_fee_updates(self, updates: Mapping[str, tuple[float, str]]) -> None:
        if not updates:
            return
        changed = False
        with self._state_lock:
            for market_id, market in self._market_items_snapshot():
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
            for market_id, market in self._market_items_snapshot():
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
        # Calls commonly refresh only the pool whose state or vault changed.
        # Clear and replace those entries, while retaining fee components for
        # other PumpSwap pools that were computed by earlier refreshes.
        for address in pool_addresses:
            self._pumpswap_fee_components_by_pool.pop(address, None)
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
        self._pumpswap_fee_components_by_pool.update(components_by_pool)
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

    def _refresh_pumpswap_fee_rates(self, pool_addresses: set[str] | None = None) -> None:
        started = time.perf_counter()
        try:
            self._refresh_pumpswap_fee_rates_impl(pool_addresses)
        finally:
            self._record_stage("pumpswap_fee", started)

    def _refresh_pumpswap_fee_rates_impl(self, pool_addresses: set[str] | None = None) -> None:
        config = self._pumpswap_fee_config
        if config is None:
            return
        targets = (
            set(pool_addresses)
            if pool_addresses is not None
            else {
                market.pool_address
                for market in self._market_values_snapshot()
                if market.dex_id in {"pumpswap", "pump-fun"}
            }
        )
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
        """Apply protocol fees already decoded from WebSocket account state."""
        updates = {
            address: (state.pool_fee_bps, ONCHAIN_POOL_FEE_SOURCES[state.dex_id])
            for address, state in self._pool_states_snapshot()
            if state.dex_id in ONCHAIN_POOL_FEE_SOURCES and state.pool_fee_bps is not None
        }
        self._apply_protocol_fee_updates(updates)

    def _recent_pool_activity_scores(self) -> dict[str, int]:
        now = time.monotonic()
        if now - self._pool_activity_scores_at < 300.0:
            return self._pool_activity_scores
        with self._pool_activity_cache_lock:
            now = time.monotonic()
            if now - self._pool_activity_scores_at >= 300.0:
                self._pool_activity_scores = (
                    self.catalog.load_pool_activity_scores(window_hours=24)
                    if self.catalog is not None
                    else {}
                )
                self._pool_activity_scores_at = now
            return self._pool_activity_scores

    def _account_descriptors_snapshot(self) -> dict[str, str]:
        activity_scores = self._recent_pool_activity_scores()
        with self._state_lock:
            priority = {
                "pool_state": 0,
                "vault": 1,
                "meteora_dynamic_vault": 1,
                "mint": 2,
            }

            def activity_score(address: str) -> int:
                role, related_pool = self._account_roles.get(address, ("other", ""))
                if role in {
                    "pool_state",
                    "vault",
                    "meteora_dynamic_vault",
                    "dlmm_bitmap",
                    "dlmm_bin_array",
                    "tick_array",
                    "dbc_config",
                }:
                    return activity_scores.get(related_pool, 0)
                return 0

            addresses = sorted(
                self._account_descriptors,
                key=lambda address: (
                    priority.get(self._account_roles.get(address, ("other", ""))[0], 3),
                    -activity_score(address),
                    address,
                ),
            )
            return {address: self._account_descriptors[address] for address in addresses}

    def account_provider_status(self) -> dict[str, dict[str, Any]]:
        """Summarize requested/live feeds and connection stability by provider."""
        grouped: dict[str, dict[str, Any]] = {}
        for watcher in self.account_watchers:
            item = grouped.setdefault(watcher.service_name, {
                "connections": 0,
                "connected_connections": 0,
                "requested_feeds": 0,
                "live_feeds": 0,
                "total_feeds": 0,
                "reconnects": 0,
                "queued_feeds": 0,
                "awaiting_acknowledgement": 0,
                "pending_addresses": [],
                "last_rejection": None,
                "notifications_received": 0,
                "notifications_matched": 0,
                "notifications_unmatched": 0,
                "empty_notifications": 0,
            })
            item["connections"] += 1
            item["connected_connections"] += watcher.connection_state == "connected"
            item["requested_feeds"] += self.stats.account_shard_subscriptions.get(watcher.shard_id, 0)
            item["live_feeds"] += self.stats.healthy_account_shard_subscriptions.get(watcher.shard_id, 0)
            item["total_feeds"] += watcher.target_feed_count
            item["reconnects"] += watcher.reconnects
            item["notifications_received"] += watcher.account_notifications_received
            item["notifications_matched"] += watcher.account_notifications_matched
            item["notifications_unmatched"] += watcher.account_notifications_unmatched
            item["empty_notifications"] += watcher.empty_account_notifications
            pending = watcher.pending_feed_details
            item["queued_feeds"] += sum(feed["status"] == "queued to send" for feed in pending)
            item["awaiting_acknowledgement"] += sum(
                feed["status"] == "awaiting acknowledgement" for feed in pending
            )
            for feed in pending:
                if len(item["pending_addresses"]) < 5:
                    item["pending_addresses"].append(feed)
            if watcher.last_subscription_rejection is not None:
                item["last_rejection"] = watcher.last_subscription_rejection
        for item in grouped.values():
            item["pending_feeds"] = item["queued_feeds"] + item["awaiting_acknowledgement"]
        return grouped

    def account_data_coverage(self) -> dict[str, dict[str, int]]:
        """Count assigned feeds with data, empty responses, or no response yet."""
        coverage: dict[str, dict[str, int]] = {}
        for address in self._account_descriptors:
            role = self._account_roles.get(address, ("unclassified", ""))[0]
            item = coverage.setdefault(role, {"data": 0, "empty": 0, "total": 0})
            item["total"] += 1
            if address in self._account_data_addresses:
                item["data"] += 1
            elif address in self._account_empty_addresses:
                item["empty"] += 1
        return coverage

    def route_blocker_counts(self) -> dict[str, int]:
        """Return the latest first-failure reason counts for selected pools."""
        return dict(self._last_route_blockers)

    def _account_descriptors_for_shard(self, shard_id: int, shard_count: int) -> dict[str, str]:
        descriptors = self._account_descriptors_snapshot()
        capacities = self._account_shard_capacities()
        return {
            address: encoding
            for address, encoding in descriptors.items()
            if _weighted_account_shard(address, capacities) == shard_id
        }

    def _account_provider_layout(self, target_count: int) -> list[tuple[str, int, int, float]]:
        default_shards = max(1, int(os.getenv("SOLANA_ACCOUNT_SHARDS", "5")))
        default_limit = max(1, int(os.getenv("SOLANA_ACCOUNT_SUBSCRIPTION_LIMIT", "80")))
        base, extra = divmod(default_shards, len(self.websocket_urls))
        providers: list[tuple[str, int, int, float]] = []
        for index, url in enumerate(self.websocket_urls):
            host = (urlsplit(url).hostname or "").lower()
            config = self.websocket_provider_config.get(host, {})
            max_connections = max(1, int(config.get("connections", base + (index < extra))))
            if "max_subscriptions" in config:
                per_connection = max(1, math.ceil(int(config["max_subscriptions"]) / max_connections))
            else:
                per_connection = max(1, int(config.get("subscriptions_per_connection", default_limit)))
            delay = max(0.01, float(config.get("subscribe_delay", os.getenv("SOLANA_ACCOUNT_SUBSCRIBE_DELAY", "0.2"))))
            providers.append((url, max_connections, per_connection, delay))
        active = [1] * len(providers)
        capacity = sum(provider[2] for provider in providers)
        while capacity < target_count:
            eligible = [i for i, provider in enumerate(providers) if active[i] < provider[1]]
            if not eligible:
                break
            index = max(eligible, key=lambda i: (providers[i][2], -i))
            active[index] += 1
            capacity += providers[index][2]
        return [
            (url, active[i], per_connection, delay)
            for i, (url, _max_connections, per_connection, delay) in enumerate(providers)
        ]

    def _account_shard_capacities(self, target_count: int | None = None) -> list[int]:
        if target_count is None:
            target_count = len(self._account_descriptors)
        return [
            per_connection
            for _url, connections, per_connection, _delay
            in self._account_provider_layout(target_count)
            for _ in range(connections)
        ]

    def _register_account(self, address: str, encoding: str, role: tuple[str, str]) -> None:
        if not address:
            return
        with self._state_lock:
            self._account_descriptors[address] = encoding
            self._account_roles[address] = role

    def _refresh_account_descriptors(self) -> None:
        """Rebuild subscriptions from pool accounts already saved in the catalog."""
        started = time.perf_counter()
        try:
            with self._state_lock:
                self._refresh_account_descriptors_impl()
        finally:
            self._record_stage("account_subscriptions", started)

    def _route_account_sets(
        self,
        markets: tuple[DexMarketSnapshot, ...],
        descriptors: Mapping[str, str],
        roles: Mapping[str, tuple[str, str]],
    ) -> dict[str, set[str]]:
        accounts_by_pool = {
            market.pool_address: {
                address
                for address in (market.pool_address, market.base_mint, market.quote_mint)
                if address in descriptors
            }
            for market in markets
        }
        pools_by_mint: dict[str, set[str]] = defaultdict(set)
        for market in markets:
            pools_by_mint[market.base_mint].add(market.pool_address)
            pools_by_mint[market.quote_mint].add(market.pool_address)
        states = dict(self._pool_states_snapshot())
        direct_pool_roles = {
            "pool_state", "vault", "meteora_dynamic_vault", "dlmm_bitmap",
            "dlmm_bin_array", "tick_array", "dbc_config",
        }
        for address, (kind, related) in roles.items():
            if address not in descriptors:
                continue
            if kind in direct_pool_roles:
                owners = {related} if related in accounts_by_pool else set()
            elif kind == "mint":
                owners = pools_by_mint.get(related, set())
            elif kind == "fee_config":
                owners = {
                    market.pool_address for market in markets if market.dex_id == "pumpswap"
                }
            elif kind == "launchlab_config":
                owners = {
                    pool for pool, state in states.items()
                    if state.curve_config == related and pool in accounts_by_pool
                }
            elif kind == "clmm_fee_config":
                owners = {
                    pool for pool, state in states.items()
                    if state.fee_config_address == related and pool in accounts_by_pool
                }
            else:
                owners = set()
            for pool in owners:
                accounts_by_pool[pool].add(address)
        return accounts_by_pool

    def _allocate_listener_routes(
        self,
        markets: tuple[DexMarketSnapshot, ...],
        routes: tuple[tuple[str, ...], ...],
        account_sets: Mapping[str, set[str]],
        *,
        shard_count: int,
        shard_limit: int,
        shard_limits: list[int] | None = None,
    ) -> tuple[set[str], set[str]]:
        """Rank complete cycles once, then pack them under per-shard account limits."""
        market_by_pool = {market.pool_address: market for market in markets}
        route_pool_sets = [
            frozenset(route)
            for route in routes
            if len(route) >= 2 and all(pool in market_by_pool for pool in route)
        ]
        if not route_pool_sets:
            return set(), set()

        activity = self._recent_pool_activity_scores()
        route_count_by_pool: Counter[str] = Counter(
            pool for route in route_pool_sets for pool in route
        )
        eligible_route_pools = set(market_by_pool)
        accounts_per_pool = {
            pool: set(account_sets.get(pool, ())) for pool in eligible_route_pools
        }

        effective_limits = shard_limits or [shard_limit] * shard_count

        def shard(address: str) -> int:
            return _weighted_account_shard(address, effective_limits)

        def counts_for(accounts: set[str]) -> list[int]:
            counts = [0] * shard_count
            for address in accounts:
                counts[shard(address)] += 1
            return counts

        def route_activity(route: frozenset[str]) -> float:
            return sum(math.log1p(max(0, activity.get(pool, 0))) for pool in route) / len(route)

        liquidity_now = _utc_now()

        def reliable_liquidity(pool: str) -> float | None:
            market = market_by_pool[pool]
            observation = self._liquidity_observations.get(pool)
            if (
                observation is None
                or observation.status != "valid"
                or (liquidity_now - observation.observed_at).total_seconds()
                > POOL_LIQUIDITY_VALIDATION_MAX_AGE_SECONDS
                or market.liquidity_usd is None
                or not math.isfinite(float(market.liquidity_usd))
                or float(market.liquidity_usd) <= 0
                or (liquidity_now - market.observed_at).total_seconds()
                > POOL_LIQUIDITY_VALIDATION_MAX_AGE_SECONDS
            ):
                return None
            return float(market.liquidity_usd)

        def route_quality(route: frozenset[str]) -> float:
            activity_score = route_activity(route)
            known_liquidity = [
                liquidity
                for pool in route
                if (liquidity := reliable_liquidity(pool)) is not None
            ]
            liquidity_bonus = 0.0
            if len(known_liquidity) == len(route):
                liquidity_bonus = min(
                    0.5, 0.5 * math.log1p(min(known_liquidity)) / math.log1p(1_000_000)
                )
            centrality = sum(route_count_by_pool[pool] for pool in route) / len(route)
            reuse_bonus = 1.0 + 0.15 * math.log1p(centrality)
            return (1.0 + activity_score + liquidity_bonus) * reuse_bonus

        selected_pools: set[str] = set()
        selected_accounts: set[str] = set()
        current_counts = counts_for(selected_accounts)
        core_limits = [
            max(1, limit - (max(1, int(limit * LISTENER_EXPLORATION_SHARE)) if limit >= 10 else 0))
            for limit in effective_limits
        ]

        def try_add(route: frozenset[str], limits: list[int]) -> tuple[bool, set[str]]:
            new_pools = set(route) - selected_pools
            added_accounts = set().union(*(accounts_per_pool[pool] for pool in new_pools))
            added_accounts -= selected_accounts
            proposed = current_counts.copy()
            for address in added_accounts:
                proposed[shard(address)] += 1
            if any(count > limit for count, limit in zip(proposed, limits)):
                return False, added_accounts
            selected_pools.update(new_pools)
            selected_accounts.update(added_accounts)
            current_counts[:] = proposed
            return True, added_accounts

        def initial_route_cost(route: frozenset[str]) -> int:
            return len(set().union(*(accounts_per_pool[pool] for pool in route)))

        ranked_routes = sorted(
            route_pool_sets,
            key=lambda route: (
                -route_quality(route) / max(1, initial_route_cost(route)),
                tuple(sorted(route)),
            ),
        )
        remaining: set[frozenset[str]] = set()
        for route in ranked_routes:
            added, _accounts = try_add(route, core_limits)
            if not added:
                remaining.add(route)

        # Reserve remaining slots for less-seen routes, including new discoveries.
        for route in sorted(
            remaining,
            key=lambda candidate: (
                route_activity(candidate),
                -sum(route_count_by_pool[pool] for pool in candidate),
                tuple(sorted(candidate)),
            ),
        ):
            try_add(route, effective_limits)

        return selected_pools, selected_accounts

    def _refresh_account_descriptors_impl(self) -> None:
        """Prepare auxiliary account descriptors for every known pool."""

        desired: dict[str, str] = {PUMPSWAP_FEE_CONFIG: "base64"}
        roles: dict[str, tuple[str, str]] = {
            PUMPSWAP_FEE_CONFIG: ("fee_config", PUMPSWAP_FEE_CONFIG)
        }
        tick_array_expected_starts: dict[str, tuple[str, int]] = {}
        stage_started = time.perf_counter()
        eligible_markets, route_candidates = self._listener_graph_plan()
        self._record_stage("descriptor_graph_plan", stage_started)
        stage_started = time.perf_counter()
        selected_by_address = {
            market.pool_address: market for market in eligible_markets
        }
        selected = tuple(selected_by_address.values())
        for market in selected:
            state = self._pool_states.get(market.pool_address)
            program = SOLANA_DEX_PROGRAMS.get(market.dex_id)
            if program is not None:
                self._pool_program_owners[market.pool_address] = program[0]
                desired[market.pool_address] = "base64"
                roles[market.pool_address] = ("pool_state", market.pool_address)
            if state is not None:
                if state.dex_id == "raydium-launchlab" and state.curve_config:
                    desired[state.curve_config] = "base64"
                    roles[state.curve_config] = ("launchlab_config", state.curve_config)
                if state.dex_id == "meteora-damm-v1":
                    for dynamic_vault in (state.vault_a, state.vault_b):
                        if dynamic_vault and dynamic_vault not in desired:
                            desired[dynamic_vault] = "base64"
                            roles[dynamic_vault] = ("meteora_dynamic_vault", market.pool_address)
                for vault in self._liquidity_vaults_by_pool.get(
                    market.pool_address, (state.vault_a, state.vault_b)
                ):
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
                and self.route_calculations_enabled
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
        for pool_address, state in self._pool_states_snapshot():
            if state.dex_id == "meteora-dbc" and state.config_address:
                desired[state.config_address] = "base64"
                roles[state.config_address] = ("dbc_config", pool_address)
        self._record_stage("descriptor_account_build", stage_started)

        stage_started = time.perf_counter()
        pool_account_sets = self._route_account_sets(
            eligible_markets, desired, roles
        )
        self._record_stage("descriptor_account_sets", stage_started)
        shard_count = max(1, int(os.getenv("SOLANA_ACCOUNT_SHARDS", "5")))
        shard_limit = max(1, int(os.getenv("SOLANA_ACCOUNT_SUBSCRIPTION_LIMIT", "80")))
        shard_limits = self._account_shard_capacities(len(desired))
        shard_count = len(shard_limits)
        eligible_pool_addresses = {market.pool_address for market in eligible_markets}
        now_monotonic = time.monotonic()
        selected_pool_addresses = set(self._listener_allocated_pool_addresses)
        catalog_pool_count_changed = (
            self._listener_allocation_cache_pool_count != len(self.markets)
        )
        allocation_due = (
            self._listener_allocation_cache_at <= 0.0
            or now_monotonic - self._listener_allocation_cache_at
            >= LISTENER_PLAN_REFRESH_SECONDS
            or (
                catalog_pool_count_changed
                and now_monotonic - self._listener_allocation_cache_at
                >= LISTENER_DISCOVERY_REBALANCE_SECONDS
            )
            or not selected_pool_addresses <= eligible_pool_addresses
        )

        def account_addresses_for(pools: set[str]) -> set[str]:
            return set().union(*(pool_account_sets.get(pool, set()) for pool in pools)) if pools else set()

        selected_account_addresses = account_addresses_for(selected_pool_addresses)
        account_counts = [0] * shard_count
        for address in selected_account_addresses:
            account_counts[_weighted_account_shard(address, shard_limits)] += 1
        if any(count > limit for count, limit in zip(account_counts, shard_limits)):
            allocation_due = True
        if allocation_due:
            stage_started = time.perf_counter()
            selected_pool_addresses, selected_account_addresses = self._allocate_listener_routes(
                eligible_markets,
                route_candidates,
                pool_account_sets,
                shard_count=shard_count,
                shard_limit=shard_limit,
                shard_limits=shard_limits,
            )
            self._record_stage("descriptor_allocation", stage_started)
            self._listener_allocated_pool_addresses = set(selected_pool_addresses)
            self._listener_allocation_cache_at = now_monotonic
            self._listener_allocation_cache_pool_count = len(self.markets)
        stage_started = time.perf_counter()
        selected_by_address = {
            pool: market
            for pool, market in selected_by_address.items()
            if pool in selected_pool_addresses
        }
        desired = {
            address: encoding
            for address, encoding in desired.items()
            if address in selected_account_addresses
        }
        roles = {address: role for address, role in roles.items() if address in desired}
        self._listener_selected_pool_addresses = selected_pool_addresses
        self.stats.monitored_pools = len(selected_pool_addresses)
        logger.debug(
            "Listener tracking plan: relevant_cycle_pools=%d selected_pools=%d selected_accounts=%d base_mints=%s max_hops=%d",
            len(eligible_pool_addresses),
            len(selected_pool_addresses),
            len(selected_account_addresses),
            ",".join(sorted(self.route_base_mints)) if self.route_base_mints else "all",
            self.route_graph_max_depth,
        )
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
        self._record_stage("descriptor_install", stage_started)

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
        started = time.perf_counter()
        try:
            return self._spot_price_impl(market, state)
        finally:
            self._record_stage("spot_price", started)

    def _spot_price_impl(self, market: DexMarketSnapshot, state: OnchainPoolState) -> float | None:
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
        started = time.perf_counter()
        try:
            self._apply_onchain_price_impl(market_id, price_native, now)
        finally:
            self._record_stage("price_update", started)

    def _apply_onchain_price_impl(self, market_id: str, price_native: float, now: pd.Timestamp) -> None:
        market = self.markets.get(market_id)
        if market is None or price_native <= 0:
            return
        quote_price_usd = market.quote_price_usd or self._mint_prices_usd.get(market.quote_mint)
        if quote_price_usd is None and market.price_usd is not None and market.price_usd > 0:
            quote_price_usd = market.price_usd / price_native
        price_usd = (
            price_native * quote_price_usd
            if quote_price_usd is not None and quote_price_usd > 0
            else market.price_usd
        )
        if quote_price_usd is not None and quote_price_usd > 0:
            self._mint_prices_usd[market.quote_mint] = quote_price_usd
        if price_usd is not None and price_usd > 0:
            self._mint_prices_usd[market.base_mint] = price_usd
        state = self._pool_states.get(market.pool_address)
        liquidity_usd = (
            self._pool_liquidity_usd(market, state, price_native) if state is not None else None
        )
        self.markets[market_id] = DexMarketSnapshot(
            **{
                **market.__dict__,
                "price_native": price_native,
                "price_usd": price_usd,
                "quote_price_usd": quote_price_usd,
                "liquidity_usd": liquidity_usd or market.liquidity_usd,
                "source": "solana-account-notification",
                "observed_at": now,
                "onchain_last_update_at": now,
            }
        )
        self.stats.onchain_price_updates += 1

    def _apply_pool_state(
        self,
        pool_address: str,
        state: OnchainPoolState,
        slot: int | None = None,
        *,
        source: str = "backend",
        received_at_ms: int | None = None,
    ) -> None:
        state = self._attach_curve_market_identity(pool_address, state)
        if state is None:
            return
        started = time.perf_counter()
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
            if state.dex_id == "byreal":
                if state.pool_trade_fee_rate:
                    state = replace(
                        state,
                        pool_fee_bps=state.pool_trade_fee_rate / 100.0,
                        pool_fee_source="byreal-pool-override",
                    )
                elif (
                    previous_state is not None
                    and previous_state.fee_config == state.fee_config
                    and previous_state.pool_fee_bps is not None
                ):
                    state = replace(
                        state,
                        pool_fee_bps=previous_state.pool_fee_bps,
                        pool_fee_source=previous_state.pool_fee_source,
                    )
            previous_descriptor_signature = self._account_descriptor_signature(
                previous_state, pool_address
            )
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
            # The caller publishes the updated pool row after applying state;
            # avoid emitting a second liquidity row for the same notification.
            stage_started = time.perf_counter()
            self._refresh_pool_liquidity_observation(pool_address, publish=False)
            self._record_stage("liquidity_observation", stage_started)
            if slot:
                self._pool_slots[pool_address] = slot
            program_id = SOLANA_DEX_PROGRAMS.get(state.dex_id, (None, ""))[0]
            if program_id:
                self._pool_program_owners[pool_address] = program_id
            fee_source = ONCHAIN_POOL_FEE_SOURCES.get(state.dex_id)
            if fee_source is not None and state.pool_fee_bps is not None:
                stage_started = time.perf_counter()
                self._apply_protocol_fee_updates(
                    {pool_address: (state.pool_fee_bps, state.pool_fee_source or fee_source)}
                )
                self._record_stage("protocol_fee_apply", stage_started)
            market_id = f"solana:{state.dex_id}:{pool_address}"
            subscribed_pool_state = self._account_roles.get(pool_address) == (
                "pool_state",
                pool_address,
            )
            if market_id not in self.markets:
                self._onchain_candidates[pool_address] = state
                stage_started = time.perf_counter()
                self._merge([self._snapshot_from_onchain_state(pool_address, state)])
                self._record_stage("catalog_registration", stage_started)
            elif pool_address in self._onchain_candidates or subscribed_pool_state:
                self._onchain_candidates[pool_address] = state
            stage_started = time.perf_counter()
            for market_id, market in self._market_items_snapshot():
                if market.pool_address != pool_address:
                    continue
                if state.decimals_a is not None:
                    self._mint_decimals[state.mint_a] = state.decimals_a
                if state.decimals_b is not None:
                    self._mint_decimals[state.mint_b] = state.decimals_b
                price = self._spot_price(market, state)
                if price is not None:
                    self._apply_onchain_price(market_id, price, _utc_now())
            self._record_stage("market_price_update", stage_started)
            route_monitored = True
            if previous_descriptor_signature != self._account_descriptor_signature(state, pool_address):
                stage_started = time.perf_counter()
                self._refresh_account_descriptors()
                self._record_stage("descriptor_refresh_trigger", stage_started)
            if state.dex_id in {"pumpswap", "pump-fun"}:
                self._refresh_pumpswap_fee_rates({pool_address})
            if route_monitored:
                stage_started = time.perf_counter()
                self._refresh_route_opportunities()
                self._record_stage("route_refresh_schedule", stage_started)
            stage_started = time.perf_counter()
            self._publish_pool_markets(pool_address, source, received_at_ms)
            self._record_stage("market_publish", stage_started)
            self._record_stage("pool_state_apply", started)

    def _publish_pool_markets(
        self, pool_address: str, source: str = "backend", received_at_ms: int | None = None
    ) -> None:
        if self.event_callback is None:
            return
        for market in self._market_values_snapshot():
            if (
                market.pool_address == pool_address
                and market.pool_address in self._listener_selected_pool_addresses
            ):
                if source == "program":
                    self.stats.program_market_rows_published += 1
                self.event_callback(
                    {
                        "type": "dex_market",
                        "market": self._market_payload(market),
                        "source": source,
                        "received_at_epoch_ms": received_at_ms,
                    }
                )

    async def _preload_cycle_pool_states(self) -> tuple[int, int]:
        """Fetch catalog cycle-pool state before the listener opens WebSockets.

        Pool state contains the addresses needed for the rest of the feed plan
        (vaults, tick arrays, bin arrays, and fee configs). Loading it first
        makes the initial subscription plan complete instead of discovering
        those addresses one pool notification at a time.
        """
        if self.onchain_discovery is None:
            return 0, 0
        markets = self._market_values_snapshot()
        cycle_pool_addresses = _catalog_cycle_pool_addresses(markets)
        markets_by_address = {
            market.pool_address: market
            for market in markets
            if market.pool_address in cycle_pool_addresses
            and market.dex_id in SOLANA_DEX_PROGRAMS
        }
        addresses = tuple(markets_by_address)
        if not addresses:
            return 0, 0

        logger.info(
            "Preloading pool state for %d cycle pools over HTTP before opening WebSockets",
            len(addresses),
        )
        try:
            accounts = await asyncio.to_thread(
                self.onchain_discovery.get_multiple_accounts, addresses
            )
        except Exception as exc:
            logger.warning("Could not preload cycle-pool state over HTTP: %s", exc)
            return 0, len(addresses)

        decoded_states: dict[str, tuple[OnchainPoolState, int | None]] = {}
        for pool_address, account in accounts.items():
            market = markets_by_address.get(pool_address)
            if market is None:
                continue
            expected_owner = SOLANA_DEX_PROGRAMS[market.dex_id][0]
            if account.owner != expected_owner:
                continue
            state = _decode_onchain_pool(market.dex_id, account.data)
            if state is None:
                continue
            state = self._attach_curve_market_identity(pool_address, state)
            if state is not None:
                slot = self.onchain_discovery.last_account_slots.get(
                    pool_address,
                    self.onchain_discovery.last_multiple_accounts_slot,
                )
                decoded_states[pool_address] = (
                    state,
                    slot,
                )
                if market.dex_id == "meteora-dlmm" and slot > 0:
                    self._meteora_pool_raw[pool_address] = (
                        account.data,
                        slot,
                        _utc_now(),
                    )

        # Install the complete pool-state snapshot in one batch, then derive
        # the auxiliary account addresses once before starting any shard.
        with self._state_lock:
            self._account_data_addresses.update(accounts)
            self._account_empty_addresses.difference_update(accounts)
            self._account_empty_addresses.update(set(addresses) - set(accounts))
            for pool_address, (state, slot) in decoded_states.items():
                self._pool_states[pool_address] = state
                self._pool_state_updated_at[pool_address] = _utc_now()
                self._pool_program_owners[pool_address] = SOLANA_DEX_PROGRAMS[state.dex_id][0]
                if slot is not None:
                    self._pool_slots[pool_address] = slot
                    self._pool_state_slots[pool_address] = slot
        self._refresh_account_descriptors()

        # Apply the snapshot through the normal state path so prices, fees,
        # and dashboard rows are initialized just as they are for live updates.
        for pool_address, (state, slot) in decoded_states.items():
            self._apply_pool_state(pool_address, state, slot, source="startup-http")
        self._refresh_account_descriptors()
        return len(decoded_states), len(addresses)

    async def _preload_selected_account_data(self) -> tuple[int, int, int]:
        """Seed selected auxiliary feeds with an HTTP snapshot before streaming."""
        if self.onchain_discovery is None:
            return 0, 0, len(self._account_descriptors)
        addresses = tuple(
            address
            for address in self._account_roles
            if address in self._account_descriptors
        )
        if not addresses:
            return 0, 0, 0
        try:
            accounts = await asyncio.to_thread(
                self.onchain_discovery.get_multiple_accounts, addresses
            )
        except Exception as exc:
            logger.warning("Could not preload selected account data over HTTP: %s", exc)
            return 0, 0, len(addresses)
        received = empty = 0
        for address in addresses:
            account = accounts.get(address)
            if account is None:
                self._account_empty_addresses.add(address)
                empty += 1
                continue
            self._account_data_addresses.add(address)
            self._account_empty_addresses.discard(address)
            received += 1
            payload = {
                "owner": account.owner,
                "lamports": account.lamports,
                "data": [base64.b64encode(account.data).decode("ascii"), "base64"],
            }
            slot = self.onchain_discovery.last_account_slots.get(address, 0)
            await self._account_update_impl(address, slot, payload)
        self._refresh_account_descriptors()
        # Fee calculation can run while the individual startup snapshots are
        # still being applied. Recompute once vaults and mint supplies are all
        # present so quiet pools do not wait for a future account change.
        self._refresh_pumpswap_fee_rates()
        return received, empty, max(0, len(addresses) - received - empty)

    async def _refresh_current_epoch(self) -> None:
        """Keep the epoch required by Meteora quotes and Token-2022 fees available."""
        if self.onchain_discovery is None:
            return
        try:
            epoch = await asyncio.to_thread(self.onchain_discovery.current_epoch)
        except Exception as exc:
            logger.warning("Could not read the current Solana epoch: %s", exc)
            self._current_epoch_checked_at = time.monotonic()
            return
        changed = epoch != self._current_epoch
        self._current_epoch = epoch
        self._current_epoch_checked_at = time.monotonic()
        if changed:
            logger.info("Current Solana epoch: %d", epoch)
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
            for address, state in self._pool_states_snapshot():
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

    async def _account_update(
        self, address: str, slot: int, data: object, received_at_ms: int | None = None
    ) -> None:
        if isinstance(data, dict) and data:
            self._account_data_addresses.add(address)
            self._account_empty_addresses.discard(address)
        else:
            self._account_empty_addresses.add(address)
        role = self._account_roles.get(address, ("unknown", ""))[0]
        started = time.perf_counter()
        try:
            await self._account_update_impl(address, slot, data, received_at_ms)
        finally:
            elapsed = (time.perf_counter() - started) * 1000.0
            self.stats.account_role_ms_total[role] = (
                self.stats.account_role_ms_total.get(role, 0.0) + elapsed
            )
            self.stats.account_role_count[role] = self.stats.account_role_count.get(role, 0) + 1

    async def _account_update_impl(
        self, address: str, slot: int, data: object, received_at_ms: int | None = None
    ) -> None:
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
                for pool_address, state in self._pool_states_snapshot()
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
            # The account handler publishes the pool row below.
            self._refresh_pool_liquidity_observation(key, publish=False)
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
        if kind == "meteora_dynamic_vault":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            dynamic_token_vault = (
                _decode_meteora_dynamic_vault_token_account(raw)
                if raw is not None and owner == METEORA_DYNAMIC_VAULT_PROGRAM_ID
                else None
            )
            state = self._pool_states.get(key)
            if dynamic_token_vault is None or state is None:
                return
            original_vaults = (state.vault_a, state.vault_b)
            if address not in original_vaults:
                return
            liquidity_vaults = list(
                self._liquidity_vaults_by_pool.get(key, original_vaults)
            )
            liquidity_vaults[original_vaults.index(address)] = dynamic_token_vault
            with self._state_lock:
                self._liquidity_vaults_by_pool[key] = tuple(liquidity_vaults)
            self._refresh_account_descriptors()
            self._refresh_pool_liquidity_observation(key, publish=False)
            return
        if kind == "pool_state":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            dex_id = SOLANA_DEX_OWNER_TO_ID.get(owner)
            if raw is None or dex_id is None or self._pool_program_owners.get(key, owner) != owner:
                return
            if dex_id == "meteora-dlmm" and slot > 0:
                with self._state_lock:
                    self._meteora_pool_raw[key] = (raw, slot, _utc_now())
            started = time.perf_counter()
            state = _decode_onchain_pool(dex_id, raw)
            self._record_stage("account_pool_decode", started)
            if state is not None:
                started = time.perf_counter()
                self._apply_pool_state(
                    key, state, slot, source="account", received_at_ms=received_at_ms
                )
                self._record_stage("account_pool_apply", started)
                if dex_id in {"pumpswap", "pump-fun"}:
                    self._refresh_pumpswap_fee_rates({key})
                elif dex_id == "byreal":
                    now = time.monotonic()
                    last_refresh = self._byreal_tick_array_refresh_at.get(key, 0.0)
                    if now - last_refresh >= 1.0:
                        self._byreal_tick_array_refresh_at[key] = now
                        started = time.perf_counter()
                        rows = await asyncio.to_thread(
                            self.onchain_discovery.get_byreal_tick_arrays, key
                        )
                        decoded = []
                        for _, raw_array in rows:
                            parsed = _byreal_array_ticks(raw_array)
                            if parsed is not None:
                                decoded.append(parsed)
                        self._byreal_tick_arrays[key] = tuple(decoded)
                        self._refresh_route_opportunities()
                        self._record_stage("byreal_tick_arrays", started)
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
                for pool_address, state in self._pool_states_snapshot()
                if state.dex_id == "raydium-launchlab" and state.curve_config == key
            ]
            for pool_address, state in affected:
                self._apply_pool_state(
                    pool_address, state, source="account", received_at_ms=received_at_ms
                )
                if config is None:
                    for market_id, market in self._market_items_snapshot():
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
                self._apply_pool_state(
                    key, state, slot, source="account", received_at_ms=received_at_ms
                )
            return
        if kind == "meteora_dbc_pool":
            raw = self._raw_account_data(data)
            owner = str(data.get("owner") or "") if isinstance(data, dict) else ""
            if raw is None or owner != SOLANA_DEX_PROGRAM_OWNERS["meteora-dbc"]:
                return
            state = _decode_onchain_pool("meteora-dbc", raw)
            if state is not None:
                self._apply_pool_state(
                    key, state, slot, source="account", received_at_ms=received_at_ms
                )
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
                self._apply_pool_state(
                    key, pool_state, source="account", received_at_ms=received_at_ms
                )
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
                states = dict(self._pool_states_snapshot())
                for market_id, market in self._market_items_snapshot():
                    if key not in {market.base_mint, market.quote_mint}:
                        continue
                    state = states.get(market.pool_address)
                    if state is None:
                        continue
                    price = self._spot_price(market, state)
                    if price is not None:
                        self._apply_onchain_price(market_id, price, _utc_now())
                pump_fee_pools = {
                    pool_address
                    for pool_address, state in states.items()
                    if (
                        state.dex_id == "pump-fun" and state.mint_a == key
                    ) or (
                        state.dex_id == "pumpswap" and key in {state.mint_a, state.mint_b}
                    )
                }
                if pump_fee_pools:
                    self._refresh_pumpswap_fee_rates(pump_fee_pools)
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
            self._refresh_pool_liquidity_observation(key)
            for market_id, market in self._market_items_snapshot():
                if market.pool_address != key:
                    continue
                price = self._spot_price(market, state)
                if price is not None:
                    self._apply_onchain_price(market_id, price, _utc_now())
            if state.dex_id in {"pumpswap", "pump-fun"}:
                self._refresh_pumpswap_fee_rates({key})
            self._refresh_route_opportunities()
            self._publish_pool_markets(key, "account", received_at_ms)

    def _merge(
        self, snapshots: Iterable[DexMarketSnapshot], *, persist: bool = True
    ) -> None:
        with self._state_lock, self._merge_lock:
            self._merge_locked(snapshots, persist=persist)

    def _market_items_snapshot(self) -> tuple[tuple[str, DexMarketSnapshot], ...]:
        with self._state_lock:
            return tuple(self.markets.items())

    def _market_values_snapshot(self) -> tuple[DexMarketSnapshot, ...]:
        return tuple(market for _, market in self._market_items_snapshot())

    def catalog_markets_snapshot(self) -> tuple[DexMarketSnapshot, ...]:
        """Return a stable view of the API and on-chain pool catalog."""
        return self._market_values_snapshot()

    def listener_qualified_mints_snapshot(self) -> set[str]:
        """Return mints participating in at least one catalog cycle."""
        return self._listener_qualified_mints()

    def _pool_states_snapshot(self) -> tuple[tuple[str, OnchainPoolState], ...]:
        with self._state_lock:
            return tuple(self._pool_states.items())

    def _merge_locked(
        self, snapshots: Iterable[DexMarketSnapshot], *, persist: bool = True
    ) -> None:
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
            if persist and self.catalog is not None:
                self.catalog.save_market(
                    snapshot, self._liquidity_observations.get(snapshot.pool_address)
                )
        self.stats.discovered_pools = len(self.markets)
        eligible = self._listener_eligible_markets()
        self.stats.eligible_pools = len(eligible)
        self.stats.unique_tokens = len(
            {mint for market in eligible for mint in (market.base_mint, market.quote_mint)}
        )
        self.stats.eligible_tokens = self.stats.unique_tokens
        self._sync_liquidity_stats()
        with self._state_lock:
            self._refresh_account_descriptors()
            self._refresh_route_opportunities()

    def _executable_pool_markets(self, now: pd.Timestamp) -> tuple[PoolMarket, ...]:
        markets: list[PoolMarket] = []
        blockers: Counter[str] = Counter()
        with self._state_lock:
            # Discovery caches state for the whole catalog. Route execution must
            # only inspect pools whose accounts were selected for live monitoring.
            monitored_addresses = set(self._listener_selected_pool_addresses)
            selected_pool_states = tuple(
                (address, self._pool_states[address])
                for address in monitored_addresses
                if address in self._pool_states
            )
        catalog_markets_by_pool_mints: dict[tuple[str, frozenset[str]], DexMarketSnapshot] = {}
        for market in self._market_values_snapshot():
            if market.pool_address not in monitored_addresses:
                continue
            key = (market.pool_address, frozenset((market.base_mint, market.quote_mint)))
            catalog_markets_by_pool_mints.setdefault(key, market)
        for pool_address, state in selected_pool_states:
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
                blockers["unsupported pool type"] += 1
                continue
            snapshot = catalog_markets_by_pool_mints.get(
                (pool_address, frozenset((state.mint_a, state.mint_b)))
            )
            if snapshot is None:
                blockers["pool does not match catalog token pair"] += 1
                continue
            account_blocker = self._pool_account_data_blocker(pool_address, state)
            if account_blocker is not None:
                blockers[account_blocker] += 1
                continue
            if state.dex_id in {"raydium-clmm", "orca-whirlpool", "pancakeswap-clmm"}:
                if state.dynamic_fee_active is True or (
                    state.dex_id in {"raydium-clmm", "pancakeswap-clmm"}
                    and state.dynamic_fee_active is not False
                ):
                    blockers["dynamic CLMM fee state unavailable"] += 1
                    continue
                if state.fee_rate_numerator is None or state.pool_fee_bps is None:
                    blockers["CLMM fee config unavailable"] += 1
                    continue
                if state.dex_id in {"raydium-clmm", "pancakeswap-clmm"} and state.fee_mode != 0:
                    blockers["unsupported CLMM fee mode"] += 1
                    continue
                if state.dex_id in {"raydium-clmm", "pancakeswap-clmm"} and state.swaps_enabled is not True:
                    blockers["CLMM swaps disabled or status unavailable"] += 1
                    continue
                observed_at = self._pool_state_updated_at.get(pool_address)
                slot = self._pool_slots.get(pool_address)
                if (
                    observed_at is None
                    or slot is None
                ):
                    blockers["pool state or slot missing"] += 1
                    continue
                decimals_a = state.decimals_a or self._mint_decimals.get(state.mint_a)
                decimals_b = state.decimals_b or self._mint_decimals.get(state.mint_b)
                if decimals_a is None or decimals_b is None:
                    blockers["token decimals missing"] += 1
                    continue
                arrays = [
                    self._tick_arrays[address]
                    for address, (array_pool, _) in self._tick_array_expected_starts.items()
                    if array_pool == pool_address and address in self._tick_arrays
                ]
                if not arrays:
                    blockers["tick array accounts have not arrived"] += 1
                    continue
                quote_state = _concentrated_state_from_arrays(state.dex_id, state, arrays)
                if quote_state is None:
                    blockers["tick arrays do not cover the current price"] += 1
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
                if self._pool_slots.get(pool_address, 0) <= 0:
                    blockers["Byreal pool slot unavailable"] += 1
                    continue
                if state.status is None or state.status & (1 << 4):
                    blockers["Byreal pool status unavailable or disabled"] += 1
                    continue
                if state.decay_fee_flag is None or state.decay_fee_flag & ((1 << 0) | (1 << 4)):
                    blockers["Byreal fee mode unsupported or unavailable"] += 1
                    continue
                if state.pool_fee_bps is None or state.pool_fee_bps <= 0:
                    blockers["Byreal pool fee unavailable"] += 1
                    continue
                if (
                    state.sqrt_price_x64 is None
                    or state.tick_current is None
                    or state.tick_spacing is None
                    or state.liquidity is None
                ):
                    blockers["Byreal price or liquidity state unavailable"] += 1
                    continue
                if not arrays:
                    blockers["Byreal tick accounts have not arrived"] += 1
                    continue
                initialized = sorted(
                    {tick: net for _, ticks in arrays for tick, net in ticks}.items()
                )
                below = [tick for tick, _ in initialized if tick <= state.tick_current]
                above = [tick for tick, _ in initialized if tick > state.tick_current]
                if not below or not above:
                    blockers["Byreal has no initialized ticks around current price"] += 1
                    continue
                lower, upper = _tick_sqrt_price_x64(max(below)), _tick_sqrt_price_x64(min(above))
                if not lower < state.sqrt_price_x64 < upper:
                    blockers["Byreal current price outside tick range"] += 1
                    continue
                decimals_a, decimals_b = state.decimals_a, state.decimals_b
                if decimals_a is None or decimals_b is None:
                    blockers["token decimals missing"] += 1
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
                    blockers["bonding curve closed or fee data missing"] += 1
                    continue
                if state.dex_id == "pump-fun":
                    supply = self._mint_supplies.get(state.mint_a)
                    if not supply:
                        blockers["mint supply missing"] += 1
                        continue
                    market_cap = (
                        supply * state.virtual_quote_reserves // state.virtual_token_reserves
                    )
                    try:
                        protocol_fee, creator_fee = (
                            self._pumpswap_fee_config.fees_for_bonding_curve(market_cap)
                        )
                    except SolanaRpcError:
                        blockers["Pump fee calculation unavailable"] += 1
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
                    blockers["token decimals missing"] += 1
                    continue
                observed_at = snapshot.onchain_last_update_at or snapshot.observed_at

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
                blockers["pool fee outside valid range"] += 1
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
                blockers["token decimals missing"] += 1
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
                    blockers["Meteora DAMM state, fee, or current slot unavailable"] += 1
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
                    blockers["Meteora DBC config or state unavailable"] += 1
                    continue
            elif state.dex_id != "meteora-dlmm":
                if state.vault_a is None or state.vault_b is None:
                    blockers["pool vault addresses missing"] += 1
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
                    blockers["vault balances missing or empty"] += 1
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
                dlmm_blocker = None
                if pair_state is None:
                    dlmm_blocker = "Meteora DLMM pool snapshot unavailable"
                elif (
                    mint_x_data is None or mint_y_data is None
                    or owner_x is None or owner_y is None
                ):
                    dlmm_blocker = "Meteora DLMM mint snapshot unavailable"
                elif self._current_epoch is None:
                    dlmm_blocker = "Current Solana epoch unavailable for Meteora DLMM quote"
                elif pair_state[1] <= 0:
                    dlmm_blocker = "Meteora DLMM pool slot unavailable"
                elif (
                    state.mint_a not in self._mint_slots
                    or state.mint_b not in self._mint_slots
                ):
                    dlmm_blocker = "Meteora DLMM mint slot unavailable"
                elif not arrays:
                    dlmm_blocker = "Meteora DLMM bin-array snapshots unavailable"
                if dlmm_blocker is not None:
                    blockers[dlmm_blocker] += 1
                    continue
                bitmap_state = self._meteora_bitmap_raw.get(pool_address)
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
            if age < pd.Timedelta(0):
                blockers["account timestamps are in the future"] += 1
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
        blockers["quote-ready pools"] = len(markets)
        blockers["selected pools without decoded state"] = max(
            0, len(monitored_addresses) - len(selected_pool_states)
        )
        self._last_route_blockers = dict(blockers)
        return tuple(markets)

    def _pool_account_data_live(self, pool_address: str, state: OnchainPoolState) -> bool:
        return self._pool_account_data_blocker(pool_address, state) is None

    def _pool_account_data_blocker(
        self, pool_address: str, state: OnchainPoolState
    ) -> str | None:
        required = {pool_address, state.mint_a, state.mint_b}
        required.update(
            address
            for address, (role, related_pool) in self._account_roles.items()
            if related_pool == pool_address
            and role in {
                "vault", "meteora_dynamic_vault", "tick_array",
                "dlmm_bitmap", "dlmm_bin_array", "dbc_config",
            }
        )
        required.update(
            address for address in (state.vault_a, state.vault_b,
                                    state.fee_config_address, state.config_address)
            if address
        )
        if state.dex_id in {"pumpswap", "pump-fun"}:
            required.add(PUMPSWAP_FEE_CONFIG)
        for address in required:
            role = self._account_roles.get(address, ("required account", ""))[0]
            if not any(
                watcher.connection_state == "connected"
                and address in watcher.accepted_addresses
                for watcher in self.account_watchers
            ):
                return f"{role.replace('_', ' ')} feed disconnected or not acknowledged"
            if address not in self._account_data_addresses and role not in {
                "tick_array", "dlmm_bin_array", "dlmm_bitmap"
            }:
                return f"{role.replace('_', ' ')} snapshot missing"
            if address in self._account_empty_addresses and role not in {
                "tick_array", "dlmm_bin_array", "dlmm_bitmap"
            }:
                return f"{role.replace('_', ' ')} account returned empty data"
        return None

    def _refresh_route_opportunities(self) -> None:
        """Coalesce event bursts into a bounded, latest-state route refresh."""
        if not self.route_calculations_enabled:
            self._route_opportunities = []
            return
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
        wait_started = time.perf_counter()
        compute_started: float | None = None
        route_results_changed = False
        try:
            with self._state_lock:
                compute_started = time.perf_counter()
                self._refresh_route_opportunities_locked()
                signature = tuple(
                    (
                        row.get("route_id"),
                        row.get("all_in_available"),
                        row.get("all_in_unavailable_reason"),
                        row.get("best_size_raw"),
                        row.get("amount_out_raw"),
                        row.get("profit_raw"),
                        row.get("return_bps"),
                        tuple(
                            (
                                quote.get("amount_in_raw"),
                                quote.get("available"),
                                quote.get("amount_out_before_network"),
                                quote.get("profit_before_network"),
                                quote.get("estimated_net_profit"),
                            )
                            for quote in row.get("sample_quotes", ())
                        ),
                    )
                    for row in self._route_opportunities
                )
                route_results_changed = signature != self._last_notified_route_signature
                self._last_notified_route_signature = signature
        finally:
            finished = time.perf_counter()
            lock_wait_started_at = compute_started or finished
            self.stats.route_recompute_lock_wait_ms_total += (
                lock_wait_started_at - wait_started
            ) * 1000.0
            compute_ms = (finished - compute_started) * 1000.0 if compute_started is not None else 0.0
            self.stats.route_recompute_ms_total += compute_ms
            self.stats.route_recompute_count += 1
            self.stats.stage_ms_total["route_lock_wait"] = (
                self.stats.stage_ms_total.get("route_lock_wait", 0.0)
                + (lock_wait_started_at - wait_started) * 1000.0
            )
            self.stats.stage_call_count["route_lock_wait"] = (
                self.stats.stage_call_count.get("route_lock_wait", 0) + 1
            )
            self.stats.stage_ms_max["route_lock_wait"] = max(
                self.stats.stage_ms_max.get("route_lock_wait", 0.0),
                (lock_wait_started_at - wait_started) * 1000.0,
            )
            if compute_started is not None:
                self._record_stage("route_recompute", compute_started)
            with self._route_schedule_lock:
                self._route_calculating = False
                if self._route_pending:
                    self._route_timer = threading.Timer(
                        max(self._route_debounce_seconds, self._route_min_interval_seconds - (time.monotonic() - self._route_last_started)),
                        self._run_scheduled_route_refresh,
                    )
                    self._route_timer.daemon = True
                    self._route_timer.start()
        if route_results_changed and self.event_callback is not None:
            try:
                self.event_callback()
            except Exception:
                logger.exception("Could not notify dashboard after route results changed")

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
            estimate, error = None, "network fee RPC integration is disabled"
        self._network_fee_cache[compute_units] = (now_monotonic, estimate, error)
        return estimate, error

    def _estimate_network_fee(self, compute_units: int) -> NetworkFeeEstimate:
        """Estimate one-signature base and priority fees using free Solana RPC."""
        if self.onchain_discovery is None:
            raise DexMarketDataError("Solana HTTP RPC is unavailable for fee estimation")
        now_monotonic = time.monotonic()
        cached = self._recent_priority_fee_cache
        if cached is None or now_monotonic - cached[0] > 15.0:
            samples = sorted(self.onchain_discovery.recent_prioritization_fees())
            # Use a conservative recent sample while avoiding a paid fee API.
            # A zero result means recent transactions needed no priority fee.
            percentile_index = max(0, math.ceil(len(samples) * 0.75) - 1)
            micro_lamports_per_compute_unit = (
                samples[percentile_index] if samples else 0
            )
            self._recent_priority_fee_cache = (
                time.monotonic(), micro_lamports_per_compute_unit
            )
        else:
            micro_lamports_per_compute_unit = cached[1]

        priority_fee_lamports = (
            compute_units * micro_lamports_per_compute_unit + 999_999
        ) // 1_000_000
        return NetworkFeeEstimate(
            base_fee_lamports=5_000,
            priority_fee_lamports=priority_fee_lamports,
            compute_units=compute_units,
            micro_lamports_per_compute_unit=micro_lamports_per_compute_unit,
            sol_price_usd=None,
            observed_at=_utc_now(),
            source="public Solana RPC, recent fees (75th percentile)",
        )

    def _mint_price_in_sol(self, mint: str) -> float | None:
        """Find a live pool-price path from a mint into wrapped SOL."""
        if mint == WRAPPED_SOL_MINT:
            return 1.0
        selected = self._listener_selected_pool_addresses
        prices: dict[str, list[tuple[str, float]]] = defaultdict(list)
        for market in self._market_values_snapshot():
            price = market.price_native
            if (
                market.pool_address not in selected
                or market.onchain_last_update_at is None
                or price is None
                or not math.isfinite(float(price))
                or price <= 0
            ):
                continue
            prices[market.base_mint].append((market.quote_mint, float(price)))
            prices[market.quote_mint].append((market.base_mint, 1.0 / float(price)))

        queue: list[tuple[str, float, int]] = [(mint, 1.0, 0)]
        visited = {mint}
        while queue:
            current, current_to_sol, hops = queue.pop(0)
            if hops >= 8:
                continue
            for next_mint, current_to_next in prices.get(current, ()):
                if next_mint in visited:
                    continue
                next_to_sol = current_to_sol * current_to_next
                if next_mint == WRAPPED_SOL_MINT:
                    return next_to_sol
                visited.add(next_mint)
                queue.append((next_mint, next_to_sol, hops + 1))
        return None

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
        readiness_started = time.perf_counter()
        now = _utc_now()
        registry = DexPoolRegistry()
        executable_markets = self._executable_pool_markets(now)
        self.stats.route_quote_ready_pool_count_last = len(executable_markets)
        for market in executable_markets:
            registry.upsert(market)
        eligible_mints = sorted(
            {
                mint
                for market in registry.markets()
                for mint in (
                    market.metadata.token_a.mint,
                    market.metadata.token_b.mint,
                )
            }
        )
        if self.route_base_mints is not None:
            eligible_mints = [mint for mint in eligible_mints if mint in self.route_base_mints]
        self.stats.route_quote_ready_mint_count_last = len(eligible_mints)
        self._record_stage("route_quote_readiness", readiness_started)
        if not eligible_mints:
            self._route_opportunities = []
            self.stats.route_calculation_count_last = 0
            self.stats.route_opportunity_count_last = 0
            return
        cycle_search_started = time.perf_counter()
        try:
            routes = [
                route
                for mint in eligible_mints
                for route in find_cycles(
                    registry, mint, max_hops=self.route_graph_max_depth
                )
            ]
        except ValueError:
            self._record_stage("route_cycle_search", cycle_search_started)
            self._route_opportunities = []
            self.stats.route_calculation_count_last = 0
            self.stats.route_opportunity_count_last = 0
            return
        self._record_stage("route_cycle_search", cycle_search_started)
        self.stats.route_calculation_count_last = len(routes)
        self.stats.route_calculation_count_total += len(routes)
        evaluation_started = time.perf_counter()
        evaluator = RouteEvaluator(
            registry,
            # Subscription data remains valid while the account subscription
            # is live; each account's latest known state remains usable when unchanged.
            max_state_age=pd.Timedelta(days=3650),
            max_slot_skew=None,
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
            start_mint_price_in_sol = self._mint_price_in_sol(route.start_mint)
            network_fee_sol = (
                network_estimate.lamports / 1_000_000_000
                if network_estimate is not None
                else None
            )
            network_cost_raw = None
            if (
                network_estimate is not None
                and network_fee_sol is not None
                and start_mint_price_in_sol is not None
                and start_mint_price_in_sol > 0
            ):
                network_cost_raw = math.ceil(
                    network_fee_sol / start_mint_price_in_sol * unit
                )
            if network_estimate is not None and network_cost_raw is None:
                network_error = "starting asset cannot be priced in SOL from live pools"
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
                sample_rows.append(
                    {
                        "amount_in": amount_in / unit,
                        "amount_in_raw": amount_in,
                        "available": True,
                        "amount_out_before_network": quote.amount_out / unit,
                        "profit_before_network": quote.net_profit / unit,
                        "return_before_network_bps": quote.net_return_bps,
                        "total_price_impact_bps": quote.total_price_impact_bps,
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
                    sample_row["estimated_net_profit_sol"] = (
                        quote.net_profit / unit * start_mint_price_in_sol
                        if start_mint_price_in_sol is not None
                        else None
                    )
                    sample_row["estimated_net_return_bps"] = quote.net_return_bps
                    sample_row["network_fee_sol"] = network_fee_sol
                    sample_row["legs"] = self._serialize_route_quote(quote, registry, now)[0]

            best_quote = optimized.best_quote if optimized is not None else None
            if best_quote is not None:
                all_in_reason = None
            best_legs: list[dict[str, Any]] = []
            max_age = 0.0
            if best_quote is not None:
                best_legs, max_age = self._serialize_route_quote(best_quote, registry, now)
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
                    "network_fee_sol": network_fee_sol,
                    "net_profit_sol": (
                        best_quote.net_profit / unit * start_mint_price_in_sol
                        if best_quote is not None and start_mint_price_in_sol is not None
                        else None
                    ),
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
        self.stats.route_opportunity_count_last = len(self._route_opportunities)
        self._record_stage("route_opportunity_evaluation", evaluation_started)

    def route_opportunities_snapshot(self) -> list[dict[str, Any]]:
        """Return cached routes only while their required subscriptions stay live."""
        with self._state_lock:
            return [
                {key: value for key, value in row.items() if not key.startswith("_")}
                for row in self._route_opportunities
                if all(
                    (state := self._pool_states.get(address)) is not None
                    and self._pool_account_data_live(address, state)
                    for address in row.get("pool_addresses", ())
                )
            ]

    def set_route_base_mints(self, mints: Iterable[str] | None) -> None:
        """Restrict route starts to the configured mint set; None means all mints."""
        normalized = None if mints is None else {str(mint).strip() for mint in mints if str(mint).strip()}
        with self._state_lock:
            self.route_base_mints = normalized
            self._route_opportunities = []
            self._listener_plan_cache_at = 0.0
            self._listener_allocation_cache_at = 0.0
        logger.info("Route tracking base mints changed: %s", ",".join(sorted(normalized)) if normalized else "all mints")
        self._refresh_account_descriptors()
        self._refresh_route_opportunities()

    def set_route_graph_max_depth(self, max_depth: int) -> None:
        with self._state_lock:
            self.route_graph_max_depth = max(2, min(8, int(max_depth)))
            self._listener_plan_cache_at = 0.0
            self._listener_allocation_cache_at = 0.0
        logger.info("Route tracking maximum cycle depth changed: %d hops", self.route_graph_max_depth)
        self._refresh_account_descriptors()
        self._refresh_route_opportunities()

    def onchain_update(
        self,
        dex_id: str,
        pool_address: str,
        slot: int,
        data: bytes,
        received_at_ms: int | None = None,
    ) -> None:
        """Decode native pool state and update its current indicative price."""
        now = _utc_now()
        if slot > 0:
            with self._state_lock:
                self._current_slot = max(self._current_slot or 0, slot)
                self._current_slot_updated_at = _utc_now()
        started = time.perf_counter()
        state = _decode_onchain_pool(dex_id, data)
        self.stats.program_decode_ms_total += (time.perf_counter() - started) * 1000.0
        self.stats.program_decode_count += 1
        if state is not None:
            self.stats.program_decoded_pool_count += 1
            if dex_id == "meteora-dlmm":
                with self._state_lock:
                    self._meteora_pool_raw[pool_address] = (data, slot, now)
            started = time.perf_counter()
            self._apply_pool_state(
                pool_address, state, slot, source="program", received_at_ms=received_at_ms
            )
            self.stats.program_apply_ms_total += (time.perf_counter() - started) * 1000.0
            self.stats.program_apply_count += 1
        for market_id, market in self._market_items_snapshot():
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
            await self._refresh_current_epoch()
            preloaded, preload_targets = await self._preload_cycle_pool_states()
            logger.info(
                "Preloaded state for %d/%d cycle pools before WebSocket startup",
                preloaded,
                preload_targets,
            )
            self._refresh_account_descriptors()
            seeded, empty, missing = await self._preload_selected_account_data()
            logger.info(
                "Preloaded selected account data over HTTP: %d data, %d empty, %d unavailable",
                seeded,
                empty,
                missing,
            )
            logger.info(
                "Starting account-update listener: catalog=%s known pools=%d, account targets=%d",
                self.catalog.path if self.catalog is not None else "no catalog",
                len(self.markets),
                len(self._account_descriptors_snapshot()),
            )
            target_count = len(self._account_descriptors_snapshot())
            provider_specs = self._account_provider_layout(target_count)
            shard_count = sum(spec[1] for spec in provider_specs)
            logger.info(
                "Starting %d WebSocket shards across %d providers for %d account feeds",
                shard_count,
                len(provider_specs),
                target_count,
            )
            self.account_watchers = []
            self.account_watcher_tasks = []
            shard_id = 0
            for url, connections, subscriptions_per_connection, subscribe_delay in provider_specs:
                for _ in range(connections):
                    watcher = SolanaAccountWatcher(
                        url,
                        subscribe_delay=subscribe_delay,
                        max_subscriptions=subscriptions_per_connection,
                        shard_id=shard_id,
                        shard_count=shard_count,
                        stats=self.stats,
                        event_callback=self.event_callback,
                        subscription_callback=self._refresh_route_opportunities,
                    )
                    watcher_shard_id = shard_id
                    shard_id += 1
                    shard_descriptors = lambda shard_id=watcher_shard_id: self._account_descriptors_for_shard(
                        shard_id, shard_count
                    )
                    self.account_watchers.append(watcher)
                    logger.info("Starting WebSocket shard %d/%d", watcher_shard_id + 1, shard_count)
                    self.account_watcher_tasks.append(
                        asyncio.create_task(
                            watcher.run(
                                shard_descriptors,
                                self._account_update,
                                self.stop_event,
                                self._slot_update,
                            )
                        )
                    )
            self.account_watcher = self.account_watchers[0]
            self.account_watcher_task = asyncio.gather(*self.account_watcher_tasks)
            if self.catalog is not None:
                self.catalog_refresh_task = asyncio.create_task(self._watch_catalog())
        else:
            logger.warning("Account-update listener disabled by SOLANA_DEX_ONCHAIN")
        try:
            await asyncio.to_thread(self._refresh)
        except Exception as exc:
            self._sync_api_stats()
            self.stats.last_error = str(exc)
        try:
            while not self.stop_event.is_set():
                started = time.monotonic()
                if time.monotonic() - self._current_epoch_checked_at >= 900.0:
                    await self._refresh_current_epoch()
                try:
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

    async def _watch_catalog(self) -> None:
        """Load pools inserted by the separate finder and refresh listener targets."""
        while not self.stop_event.is_set():
            try:
                await asyncio.sleep(2.0)
                if self.catalog is None:
                    return
                saved_markets, observations, _checkpoints = await asyncio.to_thread(
                    self.catalog.load
                )
                known_ids = set(self.markets)
                new_markets = [market for market in saved_markets if market.market_id not in known_ids]
                if not new_markets:
                    continue
                self._liquidity_observations.update(observations)
                self._merge(new_markets, persist=False)
                logger.info(
                    "Loaded %d newly discovered pool(s) from catalog; total known=%d",
                    len(new_markets),
                    len(self.markets),
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Failed to refresh pools from shared catalog")

    def _discover(self) -> None:
        # Discovery is RPC-only when rpc_discovery_enabled is true. The market
        # APIs remain available as clients but are intentionally not queried.
        rpc_error = None
        if self.rpc_discovery_enabled and self.onchain_discovery is not None:
            scan_started = time.monotonic()
            print("[solana-rpc] starting getProgramAccounts discovery", flush=True)

            def persist_batch(batch: tuple[OnchainPoolDiscovery, ...]) -> None:
                snapshots: list[DexMarketSnapshot] = []
                vault_addresses = tuple(dict.fromkeys(
                    vault
                    for discovery in batch
                    for vault in (discovery.state.vault_a, discovery.state.vault_b)
                    if vault
                ))
                vault_accounts = self.onchain_discovery.get_multiple_accounts(vault_addresses)
                validated = empty = pending = unsupported = 0
                for discovery in batch:
                    state = self._attach_curve_market_identity(
                        discovery.pool_address, discovery.state
                    )
                    if state is None:
                        continue
                    with self._state_lock:
                        self._pool_states[discovery.pool_address] = state
                        self._pool_state_updated_at[discovery.pool_address] = _utc_now()
                        self._pool_program_owners[discovery.pool_address] = (
                            SOLANA_DEX_PROGRAMS[discovery.dex_id][0]
                        )
                        self._onchain_candidates[discovery.pool_address] = state
                    reserve_a: int | None = None
                    reserve_b: int | None = None
                    active_liquidity: int | None = None
                    reason: str | None = None
                    if state.swaps_enabled is False:
                        status, reason = "unsupported", "DEX state marks swaps disabled"
                    elif not state.vault_a or not state.vault_b:
                        status, reason = "unsupported", "pool has no decoded vault pair"
                    elif state.vault_a not in vault_accounts or state.vault_b not in vault_accounts:
                        status, reason = "pending", "one or both vault account reads failed"
                    else:
                        try:
                            reserve_a = token_account_amount(vault_accounts[state.vault_a])
                            reserve_b = token_account_amount(vault_accounts[state.vault_b])
                        except Exception as exc:
                            status, reason = "unsupported", f"vault account decode failed: {exc}"
                        else:
                            if reserve_a <= 0 or reserve_b <= 0:
                                status, reason = "empty", "one or both token reserves are zero"
                            elif state.dex_id == "meteora-dlmm":
                                status, reason = "pending", "active-bin liquidity not checked"
                            elif state.dex_id in CONCENTRATED_LIQUIDITY_DEX_IDS:
                                active_liquidity = state.liquidity
                                if active_liquidity is None:
                                    status, reason = "pending", "active liquidity unavailable"
                                elif active_liquidity <= 0:
                                    status, reason = "empty", "no active liquidity at current price"
                                else:
                                    status = "valid"
                            else:
                                status = "valid"
                    observation = PoolLiquidityObservation(
                        reserve_a, reserve_b, active_liquidity, _utc_now(), status, reason
                    )
                    self._liquidity_observations[discovery.pool_address] = observation
                    if status == "valid":
                        validated += 1
                    elif status == "empty":
                        empty += 1
                    elif status == "pending":
                        pending += 1
                    else:
                        unsupported += 1
                    if state.mint_a and state.mint_b:
                        snapshots.append(
                            self._snapshot_from_onchain_state(discovery.pool_address, state)
                        )
                if snapshots:
                    self._merge(snapshots)
                print(
                    f"[solana-rpc] vault validation: {validated} funded, {empty} empty, "
                    f"{pending} pending, {unsupported} unsupported",
                    flush=True,
                )

            try:
                self.onchain_discovery.discover(
                    on_batch=persist_batch,
                    checkpoint_load=(self.catalog.get_checkpoint if self.catalog else None),
                    checkpoint_save=(self.catalog.checkpoint if self.catalog else None),
                    collect=False,
                )
            except Exception as exc:
                rpc_error = f"RPC pool discovery failed: {exc}"
                logger.exception("Solana RPC pool discovery failed")
                print(f"[solana-rpc] discovery failed: {exc!r}", flush=True)
            if self.onchain_discovery.last_error:
                logger.error("Solana RPC pool discovery errors: %s", self.onchain_discovery.last_error)
                print(f"[solana-rpc] discovery errors: {self.onchain_discovery.last_error}", flush=True)
            else:
                logger.info(
                    "Solana RPC pool discovery completed: %d pools decoded across %d programs",
                    self.onchain_discovery.discovered_pools, len(SOLANA_DEX_PROGRAMS),
                )
                print(
                    f"[solana-rpc] discovery complete: {self.onchain_discovery.discovered_pools} pools decoded across "
                    f"{len(SOLANA_DEX_PROGRAMS)} programs in {time.monotonic() - scan_started:.1f}s",
                    flush=True,
                )
        if not self.rpc_discovery_enabled or not self.onchain_discovery or not self.onchain_discovery.discovered_pools:
            self._refresh_account_descriptors()
        errors: list[str] = []
        if self.rpc_discovery_enabled and self.onchain_discovery is not None and self.onchain_discovery.last_error:
            errors.append(self.onchain_discovery.last_error)
        if rpc_error:
            errors.append(rpc_error)
        if errors:
            self.stats.last_error = " | ".join(errors)
        self._sync_api_stats()
        self.stats.onchain_catalog_pools = self.onchain_discovery.discovered_pools
        self._last_discovery = time.monotonic()

    def _refresh(self) -> None:
        # Market state comes from live Solana WebSocket notifications. RPC
        # calls are reserved for the periodic discovery pass.
        self._sync_liquidity_stats()

    async def stop(self) -> None:
        self.stop_event.set()
        if self.catalog_refresh_task is not None:
            self.catalog_refresh_task.cancel()
            await asyncio.gather(self.catalog_refresh_task, return_exceptions=True)
            self.catalog_refresh_task = None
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
        self.account_watcher_tasks.clear()
        self.account_watchers.clear()
        if self.catalog is not None:
            self.catalog.close()

    def snapshot(self) -> tuple[list[DexMarketSnapshot], dict[str, Any]]:
        self._sync_liquidity_stats()
        selected_pool_addresses = self._listener_selected_pool_addresses
        return [
            market
            for market in self._market_values_snapshot()
            if market.pool_address in selected_pool_addresses
        ], self.stats.as_dict()


def _completed(value: object) -> Awaitable[None]:
    async def done() -> None:
        return None

    return done()
