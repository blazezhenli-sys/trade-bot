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
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, as_completed, wait
import hashlib
import http.client
import json
import logging
import math
import os
import random
import sqlite3
import threading
import time
from operator import attrgetter
from urllib.parse import urlsplit
import urllib.request
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from decimal import ROUND_DOWN, Decimal, localcontext
from email.utils import parsedate_to_datetime
from functools import lru_cache
from pathlib import Path
from threading import Lock, RLock
from typing import Any, Awaitable, Callable, Iterable, Mapping
from urllib.error import HTTPError

import pandas as pd

from .solana_config import (
    SOLANA_DEVNET_GENESIS_HASH,
    SOLANA_MAINNET_GENESIS_HASH,
    solana_catalog_path,
    solana_http_rpc_url,
    solana_transaction_rpc_url,
    solana_program_id,
    solana_priority_fee_rpc_urls,
    solana_route_executor_program_id,
    solana_websocket_rpc_url,
)

logger = logging.getLogger(__name__)

_ROUTE_COMPUTE_UNIT_LIMIT = 1_400_000


def _route_priority_fee_lamports(opportunity: Mapping[str, Any]) -> int:
    """Reserve the recommended 75th-percentile CU price at the route CU limit."""
    try:
        micro_lamports_per_cu = max(
            0, int(opportunity.get("priority_fee_micro_lamports_per_cu") or 0)
        )
    except (TypeError, ValueError):
        micro_lamports_per_cu = 0
    return (
        _ROUTE_COMPUTE_UNIT_LIMIT * micro_lamports_per_cu + 999_999
    ) // 1_000_000


def _route_network_fee_reserve_lamports(opportunity: Mapping[str, Any]) -> int:
    """Use the larger of the route estimate and fee implied by the CU limit."""
    estimated = max(0, int(opportunity.get("network_fee_lamports") or 0))
    base_fee = max(0, int(opportunity.get("network_base_fee_lamports") or 5_000))
    return max(estimated, base_fee + _route_priority_fee_lamports(opportunity))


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
    RaydiumCpmmQuoteAdapter,
    RaydiumCpmmQuoteState,
    RouteCostModel,
    RouteEvaluator,
    SolanaToken,
    SwapRoute,
    TokenTransferFeeConfig,
    UnsupportedPoolState,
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
    PUMPSWAP_GLOBAL_CONFIG,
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

SOLANA_RPC_HTTP = solana_http_rpc_url()
SOLANA_RPC_WEBSOCKET = solana_websocket_rpc_url()
SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
WRAPPED_SOL_MINT = "So11111111111111111111111111111111111111112"
SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
ROUTE_SAMPLE_BALANCE_BPS = (1_000, 2_500, 5_000, 9_500)
POOL_LIQUIDITY_VALIDATION_MAX_AGE_SECONDS = 300.0
DEFAULT_CATALOG_PATH = Path(__file__).resolve().parents[2] / "data/solana_dex_catalog.sqlite3"
GECKOTERMINAL_API = "https://api.geckoterminal.com/api/v2"
DEXSCREENER_API = "https://api.dexscreener.com"
STABLECOIN_MINTS = {
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
    "Es9vMFrzaCERmJfrF4H2FYD4qv8fXfYt4JxY8D9uJc5",
}
TRUSTED_LST_MINTS = {
    # Canonical mainnet mints documented by Jito and Marinade.
    "J1toso1uCk3RLmjorhTtrVwY9HJ7X8V9yYac6Y7kGCPn",  # jitoSOL
    "mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So",  # mSOL
}
ONCHAIN_DISCOVERY_SLICES = {
    "raydium-amm-v4": (0, 464, 752),
    "meteora-damm-v2": (0, 696, 1112),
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
    # Raydium LaunchLab PoolState layout (Anchor account discriminator + state).
    "raydium-launchlab": (0, 429, 429),
    # Byreal CLMM state through the pool override fee rate.
    "byreal": (0, 1097, 1097),
}
# High-cardinality vault-address fields used to partition each pool layout.
ONCHAIN_DISCOVERY_PARTITION_FIELDS = {
    "raydium-amm-v4": (336, 32),
    "meteora-damm-v2": (232, 32),
    "raydium-cpmm": (72, 32),
    "pumpswap": (139, 32),
    "raydium-clmm": (137, 32),
    "pancakeswap-clmm": (137, 32),
    "orca-whirlpool": (133, 32),
    "meteora-dlmm": (152, 32),
    "meteora-damm-v1": (136, 32),
    "raydium-launchlab": (269, 32),
    "byreal": (137, 32),
}
LAUNCHLAB_SUPPORTED_CURVE_TYPES = frozenset({0, 1, 2})
LAUNCHLAB_FEE_SOURCE = "launchlab-config-account"
ONCHAIN_POOL_FEE_SOURCES = {
    "raydium-amm-v4": "raydium-amm-v4-pool-state",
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

# These program IDs are used both by discovery and instruction builders. The
# devnet-specific IDs below are published by the respective DEX projects.
SOLANA_DEX_PROGRAM_OWNERS: dict[str, str] = {
    "raydium-amm-v4": solana_program_id(
        "raydium-amm-v4", "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"
    ),
    "raydium-cpmm": solana_program_id(
        "raydium-cpmm", "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
    ),
    "raydium-clmm": solana_program_id(
        "raydium-clmm", "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK"
    ),
    "orca-whirlpool": "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc",
    "meteora-dlmm": "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo",
    "meteora-damm-v1": "Eo7WjKq67rjJQSZxS6z3YkapzY3eMj6Xy8X5EQVn5UaB",
    "meteora-damm-v2": "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG",
    "meteora-dbc": "dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN",
    "pumpswap": "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",
    "pump-fun": "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
    "byreal": "REALQqNEomY6cQGZJUGwywTBD2UmDT32rZcNnfxQ5N2",
    "pancakeswap-clmm": "HpNfyc2Saw7RKkQd8nEL4khUcuPhQ7WwY1B2qjx8jxFq",
    "raydium-launchlab": solana_program_id(
        "raydium-launchlab", "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj"
    ),
}
SOLANA_DEX_OWNER_TO_ID = {
    program_id: dex_id for dex_id, program_id in SOLANA_DEX_PROGRAM_OWNERS.items()
}

# The account discriminator filters keep programSubscribe focused on pool state
# instead of positions, instructions, and reward accounts.
SOLANA_DEX_PROGRAMS: dict[str, tuple[str, str]] = {
    "raydium-amm-v4": (SOLANA_DEX_PROGRAM_OWNERS["raydium-amm-v4"], "LiquidityStateV4"),
    "raydium-cpmm": (SOLANA_DEX_PROGRAM_OWNERS["raydium-cpmm"], "PoolState"),
    "pumpswap": (SOLANA_DEX_PROGRAM_OWNERS["pumpswap"], "Pool"),
    "pump-fun": (SOLANA_DEX_PROGRAM_OWNERS["pump-fun"], "BondingCurve"),
    "meteora-damm-v2": (SOLANA_DEX_PROGRAM_OWNERS["meteora-damm-v2"], "Pool"),
    "raydium-launchlab": (SOLANA_DEX_PROGRAM_OWNERS["raydium-launchlab"], "PoolState"),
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
ACCOUNT_SUBSCRIPTION_ACK_TIMEOUT_SECONDS = 5.0
LISTENER_MAX_ROUTE_HOPS = 4
LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES = os.getenv(
    "SOLANA_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES", "0"
).strip().lower() in {"1", "true", "yes", "on"}
LISTENER_ROUTE_GRAPH_STEP_CAP = max(
    1, int(os.getenv("SOLANA_ROUTE_GRAPH_STEP_CAP", "103000"))
)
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
    markets: Iterable[DexMarketSnapshot], target_mints: set[str], max_depth: int,
    *, on_search_limit: Callable[[str, int, int], None] | None = None,
    on_search_complete: Callable[[str, int, int, int, bool], None] | None = None,
    on_cycle_found: Callable[[str, int], None] | None = None,
    allow_repeated_mints: bool = False,
    search_step_cap: int = 103_000,
    min_depth: int = 2,
) -> set[str]:
    """Return pool edges in bounded simple cycles rooted at selected mints."""
    return _catalog_cycle_pool_edges(
        (
            (market.pool_address, market.base_mint, market.quote_mint)
            for market in markets
        ),
        target_mints,
        max_depth,
        on_search_limit=on_search_limit,
        on_search_complete=on_search_complete,
        on_cycle_found=on_cycle_found,
        allow_repeated_mints=allow_repeated_mints,
        search_step_cap=search_step_cap,
        min_depth=min_depth,
    )


def _catalog_cycle_pool_edges(
    pool_edges: Iterable[tuple[str, str, str]],
    target_mints: set[str],
    max_depth: int,
    *, on_search_limit: Callable[[str, int, int], None] | None = None,
    on_search_complete: Callable[[str, int, int, int, bool], None] | None = None,
    on_cycle_found: Callable[[str, int], None] | None = None,
    allow_repeated_mints: bool = False,
    search_step_cap: int = 103_000,
    min_depth: int = 2,
) -> set[str]:
    """Return pool IDs in bounded simple cycles rooted at selected mints."""
    adjacency: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for pool_id, left, right in pool_edges:
        if left and right and left != right:
            adjacency[left].append((right, pool_id))
            adjacency[right].append((left, pool_id))
    included: set[str] = set()
    if search_step_cap < 1:
        raise ValueError("search_step_cap must be at least 1")
    if min_depth < 2:
        raise ValueError("min_depth must be at least 2")
    roots = sorted(target_mints) if target_mints else sorted(adjacency)
    for depth in range(min_depth, max_depth + 1):
        for root in roots:
            if root not in adjacency:
                continue
            budget = search_step_cap
            expansions = 0
            included_before = len(included)
            truncated = False

            def walk(node: str, seen: set[str], path: list[str]) -> None:
                nonlocal expansions, truncated
                for neighbor, edge in adjacency[node]:
                    if truncated:
                        return
                    # A pool is a unique physical edge and may appear once.
                    if edge in path:
                        continue
                    if expansions >= budget:
                        truncated = True
                        return
                    expansions += 1
                    size = len(path) + 1
                    if size == depth and neighbor == root:
                        included.update((*path, edge))
                        if on_cycle_found is not None:
                            on_cycle_found(root, depth)
                    elif (
                        size < depth
                        # The configured base/root mint may only appear as the
                        # start and final endpoint, never as an intermediate.
                        and neighbor != root
                        and (allow_repeated_mints or neighbor not in seen)
                    ):
                        walk(
                            neighbor,
                            seen if allow_repeated_mints else seen | {neighbor},
                            [*path, edge],
                        )

            walk(root, {root}, [])
            if truncated and on_search_limit is not None:
                on_search_limit(root, depth, budget)
            if on_search_complete is not None:
                on_search_complete(
                    root, depth, expansions, len(included) - included_before,
                    truncated,
                )
    return included


def _prune_candidate_graph_edges(
    pool_edges: Iterable[tuple[str, str, str, str]],
    *,
    target_mints: set[str] | None = None,
    max_cycle_hops: int = LISTENER_MAX_ROUTE_HOPS,
    search_step_cap: int = LISTENER_ROUTE_GRAPH_STEP_CAP,
) -> set[str]:
    """Keep pool edges that participate in bounded cycles rooted at target mints."""
    active = {
        pool_id: (dex_id, mint_a, mint_b)
        for pool_id, dex_id, mint_a, mint_b in pool_edges
        if pool_id and mint_a and mint_b and mint_a != mint_b
    }
    target_mints = target_mints or {WRAPPED_SOL_MINT}
    return _catalog_cycle_pool_edges(
        (
            (pool_id, mint_a, mint_b)
            for pool_id, (_dex_id, mint_a, mint_b) in sorted(active.items())
        ),
        target_mints,
        max_cycle_hops,
        allow_repeated_mints=True,
        search_step_cap=search_step_cap,
    )


def _prune_discovery_graph(
    markets: Iterable[DexMarketSnapshot], *, max_cycle_hops: int = LISTENER_MAX_ROUTE_HOPS
) -> set[str]:
    """Return pools in bounded wSOL-rooted cycles."""
    configured_dexes = set(SOLANA_DEX_PROGRAMS)
    return _prune_candidate_graph_edges(
        (
            (market.pool_address, market.dex_id, market.base_mint, market.quote_mint)
            for market in markets
            if market.dex_id in configured_dexes
        ),
        max_cycle_hops=max_cycle_hops,
    )


def _spl_mint_rejection(account: SolanaAccount | None) -> str | None:
    from .solana_dex import token_2022_mint_extensions_supported
    if account is None:
        return "mint account missing"
    if account.owner not in {SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
        return "mint is not owned by a supported token program"
    if len(account.data) < 82:
        return "mint account layout is malformed"
    if account.owner == TOKEN_2022_PROGRAM_ID and not token_2022_mint_extensions_supported(account.data):
        return "mint has unsupported or malformed Token-2022 extensions"
    if (
        int.from_bytes(account.data[46:50], "little") != 0
        and account.address not in (STABLECOIN_MINTS | TRUSTED_LST_MINTS)
    ):
        return "mint has freeze authority"
    # The canonical wrapped-SOL native mint reports zero supply; its token
    # account balances are backed by native lamports and remain tradable.
    if (
        int.from_bytes(account.data[36:44], "little") <= 0
        and account.address != WRAPPED_SOL_MINT
    ):
        return "mint supply is zero"
    return None


def _catalog_route_candidates(
    markets: Iterable[DexMarketSnapshot],
    *,
    max_hops: int = LISTENER_MAX_ROUTE_HOPS,
    allow_repeated_mints: bool = False,
    target_mints: set[str] | None = None,
    max_templates: int | None = None,
    max_search_steps: int | None = None,
) -> tuple[tuple[tuple[str, ...], ...], ...]:
    """Enumerate mint paths and retain candidate pools independently per leg."""
    by_pool = {
        market.pool_address: market
        for market in markets
        if market.base_mint and market.quote_mint and market.base_mint != market.quote_mint
    }
    adjacency: dict[str, list[DexMarketSnapshot]] = defaultdict(list)
    for market in by_pool.values():
        adjacency[market.base_mint].append(market)
        adjacency[market.quote_mint].append(market)
    templates: set[tuple[str, ...]] = set()
    search_steps = 0
    for edges in adjacency.values():
        edges.sort(key=lambda market: market.pool_address)

    if target_mints is not None:
        for start in sorted(target_mints):
            if start not in adjacency:
                continue

            def visit_rooted(
                current: str,
                path: tuple[str, ...],
                seen_mints: frozenset[str],
                seen_path: tuple[str, ...],
            ) -> None:
                nonlocal search_steps
                if ((max_templates is not None and len(templates) >= max_templates)
                        or (max_search_steps is not None and search_steps >= max_search_steps)):
                    return
                if len(path) >= max_hops:
                    return
                for market in adjacency[current]:
                    if ((max_templates is not None and len(templates) >= max_templates)
                            or (max_search_steps is not None and search_steps >= max_search_steps)):
                        return
                    search_steps += 1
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
                            templates.add((*seen_path, start))
                        continue
                    if not allow_repeated_mints and next_mint in seen_mints:
                        continue
                    visit_rooted(
                        next_mint,
                        (*path, pool_address),
                        seen_mints if allow_repeated_mints else seen_mints | {next_mint},
                        (*seen_path, next_mint),
                    )

            visit_rooted(start, (), frozenset({start}), (start,))
        paths = sorted(templates)
    else:
        def visit(
            start: str,
            current: str,
            path: tuple[str, ...],
            seen_mints: frozenset[str],
            seen_path: tuple[str, ...],
        ) -> None:
            nonlocal search_steps
            if ((max_templates is not None and len(templates) >= max_templates)
                    or (max_search_steps is not None and search_steps >= max_search_steps)):
                return
            if len(path) >= max_hops:
                return
            for market in adjacency[current]:
                if ((max_templates is not None and len(templates) >= max_templates)
                        or (max_search_steps is not None and search_steps >= max_search_steps)):
                    return
                search_steps += 1
                pool_address = market.pool_address
                if pool_address in path:
                    continue
                next_mint = market.quote_mint if current == market.base_mint else market.base_mint
                if next_mint == start:
                    if path:
                        templates.add((*seen_path, start))
                    continue
                if next_mint < start or (not allow_repeated_mints and next_mint in seen_mints):
                    continue
                visit(start, next_mint, (*path, pool_address),
                      seen_mints if allow_repeated_mints else seen_mints | {next_mint},
                      (*seen_path, next_mint))
        for start in sorted(adjacency):
            visit(start, start, (), frozenset({start}), (start,))
        paths = sorted(templates)

    results = []
    for path in paths:
        legs = tuple(
            tuple(sorted(m.pool_address for m in adjacency[left] if right in (m.base_mint, m.quote_mint)))
            for left, right in zip(path, path[1:])
        )
        # Repeated visits to the same unordered mint pair require distinct
        # physical pools. Reject templates that cannot satisfy that constraint.
        pair_occurrences: dict[tuple[str, str], int] = defaultdict(int)
        pair_pool_counts: dict[tuple[str, str], int] = {}
        for (left, right), candidates in zip(zip(path, path[1:]), legs):
            pair = tuple(sorted((left, right)))
            pair_occurrences[pair] += 1
            pair_pool_counts[pair] = len(candidates)
        if any(pair_occurrences[pair] > pair_pool_counts[pair] for pair in pair_occurrences):
            continue
        results.append(legs)
    return tuple(results)


def build_listener_route_plan(
    markets: Iterable[DexMarketSnapshot],
    *,
    base_mints: set[str],
    max_hops: int,
    include_novel_four_hop: bool,
    search_step_cap: int,
) -> tuple[tuple[DexMarketSnapshot, ...], tuple[tuple[tuple[str, ...], ...], ...]]:
    """Build the listener's rooted pool set and its precise route templates."""
    market_rows = tuple(markets)
    cycle_pools = _catalog_cycle_pool_addresses(market_rows)
    cycle_markets = tuple(m for m in market_rows if m.pool_address in cycle_pools)
    discovery_depth = max(max_hops, 4 if include_novel_four_hop else 2)
    relevant = _catalog_cycle_pools_for_mints(
        cycle_markets, base_mints, discovery_depth,
        allow_repeated_mints=True, search_step_cap=search_step_cap,
    )
    cycle_markets = tuple(m for m in cycle_markets if m.pool_address in relevant)
    route_options = dict(allow_repeated_mints=True, target_mints=base_mints or None)
    if include_novel_four_hop:
        three_pool_addresses = _catalog_cycle_pools_for_mints(
            cycle_markets, base_mints, 3, allow_repeated_mints=True,
            search_step_cap=search_step_cap,
        )
        three_markets = tuple(m for m in cycle_markets if m.pool_address in three_pool_addresses)
        three_routes = _catalog_route_candidates(three_markets, max_hops=3, **route_options)
        three_mints = {mint for m in three_markets for mint in (m.base_mint, m.quote_mint)}
        four_routes = _catalog_route_candidates(cycle_markets, max_hops=4, **route_options)
        by_pool = {m.pool_address: m for m in cycle_markets}
        novel_four_routes = tuple(
            route for route in four_routes
            if len(route) == 4 and any(
                by_pool[pool].base_mint not in three_mints
                or by_pool[pool].quote_mint not in three_mints
                for leg in route for pool in leg if pool in by_pool
            )
        )
        routes = tuple(dict.fromkeys((*three_routes, *novel_four_routes)))
    else:
        routes = _catalog_route_candidates(cycle_markets, max_hops=max_hops, **route_options)
    # The depth-limited pool search is a superset of the templates retained
    # above (notably when novel four-hop templates are enabled). Only retain
    # pools that can actually appear in one of those routes, so every live
    # account subscription serves a route in the finder plan.
    route_pool_addresses = {
        pool_address
        for route in routes
        for leg in route
        for pool_address in leg
    }
    cycle_markets = tuple(
        market for market in cycle_markets
        if market.pool_address in route_pool_addresses
    )
    return cycle_markets, routes


def listener_route_plan_fingerprint(markets: Iterable[DexMarketSnapshot]) -> str:
    rows = sorted((m.pool_address, m.base_mint, m.quote_mint) for m in markets)
    payload = json.dumps(rows, separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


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
    damm_liquidity: int = 0
    damm_sqrt_min_price_x64: int = 0
    damm_sqrt_max_price_x64: int = 0
    fee_config: str | None = None
    tick_spacing: int | None = None
    tick_current: int | None = None
    liquidity: int | None = None
    tick_current_index: int | None = None
    fee_rate_numerator: int | None = None
    fee_rate_denominator: int = 1_000_000
    creator_fee_rate_numerator: int | None = None
    raydium_cpmm_accrued_fees_a: int | None = None
    raydium_cpmm_accrued_fees_b: int | None = None
    raydium_cpmm_creator_fee_mode: int | None = None
    raydium_cpmm_creator_fee_enabled: bool | None = None
    fee_config_address: str | None = None
    fee_config_valid: bool | None = None
    dynamic_fee_active: bool | None = None
    fee_mode: int | None = None
    swaps_enabled: bool | None = None
    status: int | None = None
    pool_trade_fee_rate: int | None = None
    decay_fee_flag: int | None = None
    pool_fee_source: str | None = None
    need_take_pnl_a: int = 0
    need_take_pnl_b: int = 0
    open_orders: str | None = None
    market: str | None = None
    market_program: str | None = None
    target_orders: str | None = None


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

    if dex_id == "raydium-amm-v4":
        if len(data) != 752:
            return None
        status = _u64(data, 0)
        pool_open_time = _u64(data, 224)
        now_seconds = int(time.time())
        swaps_enabled = status == 6 or (status == 7 and pool_open_time <= now_seconds)
        fee_numerator, fee_denominator = _u64(data, 176), _u64(data, 184)
        if fee_denominator <= 0 or fee_numerator >= fee_denominator:
            return None
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 400),
            _pubkey(data, 432),
            _pubkey(data, 336),
            _pubkey(data, 368),
            _u64(data, 32),
            _u64(data, 40),
            pool_fee_bps=fee_numerator * 10_000 / fee_denominator,
            swaps_enabled=swaps_enabled,
            status=status,
            need_take_pnl_a=_u64(data, 192),
            need_take_pnl_b=_u64(data, 200),
            open_orders=_pubkey(data, 496),
            market=_pubkey(data, 528),
            market_program=_pubkey(data, 560),
            target_orders=_pubkey(data, 592),
        )
    if dex_id == "raydium-cpmm":
        if len(data) < 333 or data[:8] != _anchor_discriminator("PoolState"):
            return None
        # Older discovery fixtures only contain the identity prefix. Keep those
        # decodable for catalog display, but require the full fee fields before
        # the executable quote path can use this account.
        has_fee_fields = len(data) >= 413
        creator_fee_mode = data[389] if has_fee_fields else None
        creator_fee_enabled_raw = data[390] if has_fee_fields else None
        if has_fee_fields and (
            creator_fee_mode not in (0, 1, 2)
            or creator_fee_enabled_raw not in (0, 1)
        ):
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
            raydium_cpmm_accrued_fees_a=(
                _u64(data, 341) + _u64(data, 357) + _u64(data, 397)
                if has_fee_fields else None
            ),
            raydium_cpmm_accrued_fees_b=(
                _u64(data, 349) + _u64(data, 365) + _u64(data, 405)
                if has_fee_fields else None
            ),
            raydium_cpmm_creator_fee_mode=creator_fee_mode,
            raydium_cpmm_creator_fee_enabled=(
                bool(creator_fee_enabled_raw) if has_fee_fields else None
            ),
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
        if len(data) < 429 or data[:8] != _anchor_discriminator("PoolState"):
            return None
        # PoolState status: 0=funding/trading, 1=awaiting migration, 2=migrated.
        status = data[17]
        return OnchainPoolState(
            dex_id,
            _pubkey(data, 205),
            _pubkey(data, 237),
            _pubkey(data, 269),
            _pubkey(data, 301),
            data[18],
            data[19],
            curve_type=None,
            real_token_reserves=_u64(data, 53),
            virtual_token_reserves=_u64(data, 37),
            virtual_quote_reserves=_u64(data, 45),
            curve_complete=status >= 2,
            swaps_enabled=status == 0,
            curve_config=_pubkey(data, 141),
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
        pool_status = data[481]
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
            sqrt_price_x64=_u128(data, 456),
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
            swaps_enabled=pool_status == 0,
            status=pool_status,
            damm_fee_period_frequency=period_frequency,
            damm_fee_number_of_periods=number_of_periods,
            damm_fee_reduction_factor=reduction_factor,
            damm_sqrt_price_step_bps=sqrt_price_step_bps,
            damm_scheduler_expiration_duration=scheduler_expiration_duration,
            damm_init_sqrt_price_x64=_u128(data, 152),
            damm_current_sqrt_price_x64=_u128(data, 456),
            damm_liquidity=_u128(data, 360),
            damm_sqrt_min_price_x64=_u128(data, 424),
            damm_sqrt_max_price_x64=_u128(data, 440),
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


def _decode_raydium_cpmm_fee_rates(data: bytes) -> tuple[int, int] | None:
    """Read CP-Swap trade and creator fee rates from its AmmConfig account."""

    trade_rate = _decode_raydium_cpmm_fee_rate(data)
    if trade_rate is None:
        return None
    creator_rate = _u64(data, 108)
    if creator_rate < 0 or trade_rate + creator_rate >= 1_000_000:
        return None
    return trade_rate, creator_rate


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
        if (
            isinstance(value, pd.Timestamp)
            and value.tzinfo is not None
            and value.tz == timezone.utc
        ):
            return value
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
            # A fee without provenance is not safe to present as a verified
            # pool fee. This can occur in older persisted catalog rows.
            "pool_fee_bps": self.pool_fee_bps if self.pool_fee_source else None,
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
        self.path = Path(path) if path else solana_catalog_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = RLock()
        self._connection = sqlite3.connect(self.path, check_same_thread=False)
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA busy_timeout=5000")
        self._closed = False
        self._data_version = int(self._connection.execute("PRAGMA data_version").fetchone()[0])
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
                "CREATE INDEX IF NOT EXISTS pools_pool_address "
                "ON pools(pool_address)"
            )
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
            self._connection.execute(
                """CREATE TABLE IF NOT EXISTS pending_pools (
                    pool_address TEXT PRIMARY KEY,
                    market_json TEXT NOT NULL
                )"""
            )

    @staticmethod
    def _market_from_json(market_json: str) -> DexMarketSnapshot:
        values = json.loads(market_json)
        return DexMarketSnapshot(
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
                market = self._market_from_json(market_json)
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

    def has_external_changes(self) -> bool:
        """Return whether another SQLite connection committed since the last check."""
        with self._lock:
            version = int(self._connection.execute("PRAGMA data_version").fetchone()[0])
            changed = version != self._data_version
            self._data_version = version
            return changed

    def load_pending_markets(self) -> list[DexMarketSnapshot]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT market_json FROM pending_pools"
            ).fetchall()
        markets: list[DexMarketSnapshot] = []
        for (market_json,) in rows:
            try:
                markets.append(self._market_from_json(market_json))
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                continue
        return markets

    def save_pending_market(self, market: DexMarketSnapshot) -> None:
        payload = market.as_dict()
        payload.pop("symbol", None)
        payload.pop("freshness_seconds", None)
        payload.pop("quote_unavailable_reason", None)
        with self._lock, self._connection:
            self._connection.execute(
                """INSERT INTO pending_pools(pool_address, market_json) VALUES(?, ?)
                   ON CONFLICT(pool_address) DO UPDATE SET market_json=excluded.market_json""",
                (market.pool_address, json.dumps(payload, separators=(",", ":"))),
            )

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

    def delete_pools(self, pool_addresses: Iterable[str]) -> None:
        addresses = tuple(set(pool_addresses))
        if not addresses:
            return
        with self._lock, self._connection:
            self._connection.executemany(
                "DELETE FROM pools WHERE pool_address = ?",
                ((address,) for address in addresses),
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
        min_request_interval: float = 10.0,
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
            # Pace all attempts, including 404 and 429 responses, against the
            # configured request-start interval.
            self._last_request_at = time.monotonic()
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

    def discover_pool_addresses_by_dex(
        self,
        dex_slugs: Iterable[str],
        *,
        minimum_liquidity_usd: float = 3_000.0,
        minimum_volume_24h_usd: float = 5_000.0,
    ) -> tuple[str, ...]:
        """List top GeckoTerminal pools by DEX, stopping at configured floors."""
        addresses: dict[str, None] = {}
        for dex_slug in dict.fromkeys(slug for slug in dex_slugs if slug):
            candidate_count_before = len(addresses)
            low_liquidity_pools = 0
            stop_reason: str | None = None
            pages_read = 0
            for page in range(1, self.discovery_pages + 1):
                path = (
                    f"/networks/{self.network}/dexes/{dex_slug}/pools"
                    f"?sort=h24_volume_usd_desc&page={page}"
                )
                payload: dict[str, Any] | None = None
                for attempt in range(3):
                    try:
                        payload = self._get(path)
                        break
                    except GeckoTerminalNotFoundError:
                        stop_reason = "page unavailable"
                        break
                    except GeckoTerminalRateLimitError as exc:
                        if attempt == 2:
                            logger.warning(
                                "GeckoTerminal rate limit persisted: slug=%s page=%d; "
                                "cooling down 30s before the next DEX",
                                dex_slug,
                                page,
                            )
                            stop_reason = "rate limit retry budget exhausted"
                            self._cooldown_until = max(
                                self._cooldown_until,
                                time.monotonic() + 30.0,
                            )
                            break
                        retry_delay = max(
                            exc.retry_after,
                            self.min_request_interval * (attempt + 1),
                        )
                        logger.warning(
                            "GeckoTerminal rate limited DEX pool discovery: slug=%s page=%d "
                            "attempt=%d; waiting %.1fs",
                            dex_slug,
                            page,
                            attempt + 1,
                            retry_delay,
                        )
                        time.sleep(retry_delay)
                    except DexMarketDataError as exc:
                        logger.warning(
                            "GeckoTerminal DEX pool page failed: slug=%s page=%d error=%s",
                            dex_slug,
                            page,
                            exc,
                        )
                        stop_reason = "request failed"
                        break
                if payload is None:
                    break
                rows = payload.get("data") or []
                if not rows:
                    stop_reason = "empty page"
                    break
                pages_read += 1
                for row in rows:
                    if not isinstance(row, Mapping):
                        continue
                    attributes = row.get("attributes") or {}
                    address = str(attributes.get("address") or "")
                    liquidity_usd = _number(attributes.get("reserve_in_usd"))
                    volume = _number((attributes.get("volume_usd") or {}).get("h24"))
                    # Results are sorted by volume, not liquidity. A low
                    # liquidity row is ineligible but says nothing about the
                    # next row's liquidity, so skip it and continue. Volume is
                    # monotonic under this sort and can safely end pagination.
                    if volume is None or volume < minimum_volume_24h_usd:
                        stop_reason = (
                            "24h volume below USD {} (liquidity={}, volume_24h={})"
                            .format(f"{minimum_volume_24h_usd:,.0f}", liquidity_usd, volume)
                        )
                        break
                    if liquidity_usd is None or liquidity_usd < minimum_liquidity_usd:
                        low_liquidity_pools += 1
                        continue
                    if address:
                        addresses.setdefault(address, None)
                if stop_reason is not None:
                    break
            logger.info(
                "GeckoTerminal pool discovery: dex=%s pages=%d candidates=%d "
                "below_liquidity_floor=%d stop=%s",
                dex_slug,
                pages_read,
                len(addresses) - candidate_count_before,
                low_liquidity_pools,
                stop_reason or "page limit",
            )
        return tuple(addresses)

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


@dataclass(frozen=True)
class _RouteRefreshSnapshot:
    registry: DexPoolRegistry
    routes: tuple[tuple[str, Any], ...]
    pool_versions: Mapping[str, int]
    topology_version: int = 0
    fee_rescore: bool = False
    matrix_rebuilt: bool = False


class SolanaProgramPoolDiscovery:
    """Bounded HTTP snapshots of existing pool accounts on public Solana RPC."""

    def __init__(
        self,
        *,
        rpc_url: str | None = None,
        timeout_seconds: float = 20.0,
        max_account_batch: int = 100,
    ) -> None:
        self.rpc_url = rpc_url or solana_http_rpc_url()
        self.timeout_seconds = timeout_seconds
        self.max_account_batch = max(1, min(100, max_account_batch))
        self.rpc_requests = 0
        self.rpc_failures = 0
        self._rpc_counter_lock = Lock()
        self._rpc_thread_connections = threading.local()
        self._rpc_min_interval_seconds = max(
            0.0, float(os.getenv("SOLANA_RPC_MIN_REQUEST_INTERVAL", "0.25"))
        )
        self._last_rpc_request_at = 0.0
        self._rpc_cooldown_until = 0.0
        self.discovered_pools = 0
        self.last_error: str | None = None
        self.last_multiple_accounts_slot = 0
        self.last_account_slots: dict[str, int] = {}

    def _rpc(
        self,
        method: str,
        params: list[Any],
        *,
        timeout_seconds: float | None = None,
    ) -> Any:
        with self._rpc_counter_lock:
            now = time.monotonic()
            wait_seconds = max(
                self._rpc_min_interval_seconds - (now - self._last_rpc_request_at),
                self._rpc_cooldown_until - now,
            )
            if wait_seconds > 0:
                time.sleep(wait_seconds)
            self._last_rpc_request_at = time.monotonic()
            request_id = self.rpc_requests + 1
            self.rpc_requests += 1
        request_body = json.dumps(
            {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
        ).encode()
        # urllib's timeout is an inactivity timeout. A server that keeps
        # trickling bytes can therefore hold a worker indefinitely, even after
        # the partition scheduler has decided to split the request. For the
        # discovery request deadline, enforce a monotonic wall-clock budget and
        # read incrementally so the socket timeout shrinks as the budget runs
        # down.
        try:
            if timeout_seconds is not None:
                parsed_url = urlsplit(self.rpc_url)
                deadline = time.monotonic() + timeout_seconds
                path = parsed_url.path or "/"
                if parsed_url.query:
                    path = f"{path}?{parsed_url.query}"
                payload = None
                for attempt in range(2):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("request exceeded hard wall-clock deadline")
                    connection = self._thread_rpc_connection(parsed_url, remaining)
                    try:
                        if connection.sock is not None:
                            connection.sock.settimeout(remaining)
                        connection.request(
                            "POST",
                            path,
                            body=request_body,
                            headers={
                                "Accept": "application/json",
                                "Content-Type": "application/json",
                            },
                        )
                        response = connection.getresponse()
                        if time.monotonic() >= deadline:
                            raise TimeoutError("request exceeded hard wall-clock deadline")
                        if response.status >= 400:
                            retry_after = response.getheader("Retry-After")
                            response.read()
                            self._close_thread_rpc_connection()
                            suffix = f" Retry-After: {retry_after}" if retry_after else ""
                            raise DexMarketDataError(
                                f"Solana RPC {method} failed: HTTP {response.status}: "
                                f"{response.reason}.{suffix}"
                            )
                        chunks: list[bytes] = []
                        while True:
                            remaining = deadline - time.monotonic()
                            if remaining <= 0:
                                raise TimeoutError("request exceeded hard wall-clock deadline")
                            if connection.sock is not None:
                                connection.sock.settimeout(remaining)
                            chunk = response.read1(64 * 1024)
                            if time.monotonic() >= deadline:
                                raise TimeoutError("request exceeded hard wall-clock deadline")
                            if not chunk:
                                break
                            chunks.append(chunk)
                        payload = json.loads(b"".join(chunks))
                        if time.monotonic() >= deadline:
                            raise TimeoutError("request exceeded hard wall-clock deadline")
                        if response.will_close:
                            self._close_thread_rpc_connection()
                        break
                    except (OSError, http.client.HTTPException):
                        self._close_thread_rpc_connection()
                        if attempt:
                            raise
                if payload is None:
                    raise DexMarketDataError(f"Solana RPC {method} returned no response")
            else:
                request = urllib.request.Request(
                    self.rpc_url,
                    data=request_body,
                    headers={"Accept": "application/json", "Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                    payload = json.loads(response.read())
        except HTTPError as exc:
            self.rpc_failures += 1
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            suffix = f" Retry-After: {retry_after}" if retry_after else ""
            raise DexMarketDataError(
                f"Solana RPC {method} failed: HTTP {exc.code}: {exc.reason}.{suffix}"
            ) from exc
        except DexMarketDataError:
            self.rpc_failures += 1
            raise
        except Exception as exc:
            self.rpc_failures += 1
            raise DexMarketDataError(f"Solana RPC {method} failed: {exc}") from exc
        if payload.get("error") is not None:
            self.rpc_failures += 1
            raise DexMarketDataError(f"Solana RPC {method} error: {payload['error']}")
        return payload.get("result")

    def _thread_rpc_connection(self, parsed_url: Any, timeout: float) -> http.client.HTTPConnection:
        """Reuse an HTTP connection within a worker without sharing sockets across threads."""
        origin = (parsed_url.scheme, parsed_url.hostname, parsed_url.port)
        connection = getattr(self._rpc_thread_connections, "connection", None)
        if getattr(self._rpc_thread_connections, "origin", None) != origin:
            self._close_thread_rpc_connection()
            connection = None
        if connection is None:
            connection_type = (
                http.client.HTTPSConnection
                if parsed_url.scheme == "https"
                else http.client.HTTPConnection
            )
            connection = connection_type(
                parsed_url.hostname,
                parsed_url.port,
                timeout=timeout,
            )
            self._rpc_thread_connections.connection = connection
            self._rpc_thread_connections.origin = origin
        else:
            connection.timeout = timeout
        return connection

    def _close_thread_rpc_connection(self) -> None:
        connection = getattr(self._rpc_thread_connections, "connection", None)
        if connection is not None:
            connection.close()
        self._rpc_thread_connections.connection = None
        self._rpc_thread_connections.origin = None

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

        initial_depth = max(0, min(initial_depth, field_length, max_depth))
        max_depth = max(initial_depth, min(max_depth, field_length))
        concurrency = max(1, concurrency)
        if 256 ** initial_depth > request_budget:
            raise DexMarketDataError(
                f"Initial partition count {256 ** initial_depth} exceeds RPC request budget {request_budget}"
            )
        if initial_depth == 0:
            pending = deque([b""])
        elif initial_depth == 1:
            pending = deque(bytes([value]) for value in range(256))
        else:
            pending = deque(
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
            config_filters = list(filters)
            if prefix:
                config_filters.append({"memcmp": {
                    "offset": partition_offset,
                    "bytes": _base58_encode(prefix),
                }})
            params = [program_id, {
                "commitment": "confirmed",
                "encoding": "base64",
                "filters": config_filters,
                "dataSlice": {"offset": slice_offset, "length": slice_length},
            }]
            for attempt in range(3):
                request_started = time.monotonic()
                try:
                    result = self._rpc(
                        "getProgramAccounts", params, timeout_seconds=5.0
                    )
                    if not isinstance(result, list):
                        raise DexMarketDataError("RPC returned a malformed partition result")
                    if time.monotonic() - request_started > 5.0:
                        raise DexMarketDataError("partition request exceeded 5 seconds")
                    return result
                except DexMarketDataError as exc:
                    if (
                        "timed out" in str(exc).lower()
                        or "hard wall-clock deadline" in str(exc).lower()
                        or "partition request exceeded 5 seconds" in str(exc)
                    ):
                        raise DexMarketDataError(
                            f"partition request exceeded 5 seconds: {exc}"
                        ) from exc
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
                        logger.warning(
                            "Retrying getProgramAccounts partition: program=%s prefix=%s attempt=%d reason=%s delay=%.1fs",
                            program_id,
                            _base58_encode(prefix) or "<root>",
                            attempt + 2,
                            exc,
                            delay,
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
                    future = executor.submit(fetch, prefix)
                    inflight[future] = prefix
                    scheduled += 1
                save_checkpoint(inflight.values())
                if not inflight:
                    break
                # The HTTP layer has a hard five-second wall-clock deadline.
                # Wait for it to close before scheduling a child partition so
                # configured concurrency also bounds actual network requests.
                done, _ = wait(inflight, return_when=FIRST_COMPLETED)
                for future in done:
                    prefix = inflight.pop(future)
                    try:
                        rows = future.result()
                    except Exception as exc:
                        should_subdivide = (
                            self._is_response_size_error(exc)
                            or "partition request exceeded 5 seconds" in str(exc).lower()
                            or "hard wall-clock deadline" in str(exc).lower()
                        )
                        if should_subdivide and len(prefix) < max_depth:
                            pending.extend(prefix + bytes([value]) for value in range(256))
                            subdivided += 1
                            reason = (
                                "request exceeded 5 seconds"
                                if "partition request exceeded 5 seconds" in str(exc).lower()
                                else "response too large"
                            )
                            logger.warning(
                                "Subdividing slow/large RPC partition: program=%s prefix=%s reason=%s next_depth=%d",
                                program_id,
                                _base58_encode(prefix) or "<root>",
                                reason,
                                len(prefix) + 1,
                            )
                            print(
                                f"[solana-rpc] subdividing {program_id} prefix "
                                f"{_base58_encode(prefix) or '<root>'}: {reason}; "
                                f"next depth {len(prefix) + 1}", flush=True,
                            )
                        elif should_subdivide:
                            failed += 1
                            logger.error(
                                "RPC partition timed out or was too large at maximum shard depth: "
                                "program=%s prefix=%s max_depth=%d",
                                program_id,
                                _base58_encode(prefix) or "<root>",
                                max_depth,
                            )
                            print(
                                f"[solana-rpc] partition {_base58_encode(prefix) or '<root>'} "
                                f"failed at maximum shard depth {max_depth}: {exc}",
                                flush=True,
                            )
                        else:
                            logger.error("RPC partition failed for %s prefix %s: %s", program_id, _base58_encode(prefix), exc)
                            print(
                                f"[solana-rpc] partition {_base58_encode(prefix)} failed: {exc}", flush=True
                            )
                            if scheduled < request_budget:
                                pending.appendleft(prefix)
                            else:
                                failed += 1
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
        dex_ids: Iterable[str] | None = None,
    ) -> tuple[OnchainPoolDiscovery, ...]:
        return self._discover_round_robin(
            on_batch=on_batch,
            checkpoint_load=checkpoint_load,
            checkpoint_save=checkpoint_save,
            collect=collect,
            dex_ids=dex_ids,
        )

    def _discover_round_robin(
        self,
        *,
        on_batch: Callable[[tuple[OnchainPoolDiscovery, ...]], None] | None,
        checkpoint_load: Callable[[str], str | None] | None,
        checkpoint_save: Callable[[str, str], None] | None,
        collect: bool,
        dex_ids: Iterable[str] | None,
    ) -> tuple[OnchainPoolDiscovery, ...]:
        from collections import deque

        discoveries: list[OnchainPoolDiscovery] = []
        discovered_count = 0
        errors: list[str] = []
        streams: deque[dict[str, Any]] = deque()
        selected_dexes = set(dex_ids) if dex_ids is not None else None
        unknown_dexes = (selected_dexes or set()) - SOLANA_DEX_PROGRAMS.keys()
        if unknown_dexes:
            raise ValueError(f"unknown DEX IDs for RPC scan: {', '.join(sorted(unknown_dexes))}")
        for dex_id, (program_id, account_name) in SOLANA_DEX_PROGRAMS.items():
            if selected_dexes is not None and dex_id not in selected_dexes:
                continue
            slice_config = ONCHAIN_DISCOVERY_SLICES.get(dex_id)
            if slice_config is None:
                continue
            print(f"[solana-rpc] querying all {dex_id} pools with partitioned getProgramAccounts ({program_id})", flush=True)
            slice_offset, slice_length, total_length = slice_config
            base_filters: list[dict[str, Any]] = (
                [{"dataSize": 752}]
                if dex_id == "raydium-amm-v4"
                else [{"dataSize": 1112}, {"memcmp": {
                    "offset": 0,
                    "bytes": _base58_encode(_anchor_discriminator(account_name)),
                }}]
                if dex_id == "meteora-damm-v2"
                else [{"memcmp": {
                    "offset": 0,
                    "bytes": _base58_encode(_anchor_discriminator(account_name)),
                }}]
            )
            # Raydium CPMM PoolState is exactly 637 bytes. Restricting by
            # layout size excludes any other account types sharing a program.
            if dex_id == "raydium-cpmm":
                base_filters.append({"dataSize": 637})
            if dex_id == "meteora-damm-v2":
                # Meteora's PoolStatus is a u8 at account offset 481:
                # 0 = enabled, 1 = disabled. Keep the discriminator and exact
                # account-size filters alongside it.
                base_filters.append({
                    "memcmp": {"offset": 481, "bytes": _base58_encode(b"\x00")}
                })

            partition_field = ONCHAIN_DISCOVERY_PARTITION_FIELDS.get(dex_id)
            if partition_field is None:
                print(f"[solana-rpc] skipping {dex_id}: no verified partition field", flush=True)
                continue

            if dex_id == "raydium-amm-v4":
                # Filters are conjunctive, so make one scan for status 6 and
                # one for status 7. The decoder checks status-7 open_time.
                scan_variants = [
                    (
                        "status-6",
                        {"memcmp": {
                            "offset": 0,
                            "bytes": _base58_encode((6).to_bytes(8, "little")),
                        }},
                    ),
                    (
                        "status-7",
                        {"memcmp": {
                            "offset": 0,
                            "bytes": _base58_encode((7).to_bytes(8, "little")),
                        }},
                    ),
                ]
            else:
                scan_variants = [("", None)]

            for scan_variant, status_filter in scan_variants:
                variant_filters = list(base_filters)
                if status_filter is not None:
                    variant_filters.append(status_filter)
                stream_label = f"{dex_id}:{scan_variant}" if scan_variant else dex_id

                def stream_batches(
                    _dex_id=dex_id,
                    _stream_label=stream_label,
                    _program_id=program_id,
                    _filters=variant_filters,
                    _partition_field=partition_field,
                    _slice_offset=slice_offset,
                    _slice_length=slice_length,
                ):
                    try:
                        # Start with the unpartitioned program query. If it exceeds
                        # the hard request deadline, the completed timeout triggers
                        # subdivision before another RPC request is scheduled.
                        default_partition_depth = 0
                        dex_env_suffix = _dex_id.upper().replace("-", "_")

                        def partition_setting(name: str, default: int) -> int:
                            specific_name = f"{name}_{dex_env_suffix}"
                            return int(os.getenv(
                                specific_name,
                                os.getenv(name, str(default)),
                            ))

                        checkpoint_name = f"rpc-partitions:{_stream_label}"
                        yield from self.iter_program_accounts_partitioned(
                            _program_id,
                            _filters,
                            partition_offset=_partition_field[0],
                            field_length=_partition_field[1],
                            slice_offset=_slice_offset,
                            slice_length=_slice_length,
                            initial_depth=partition_setting(
                                "SOLANA_RPC_PARTITION_INITIAL_DEPTH",
                                default_partition_depth,
                            ),
                            max_depth=partition_setting("SOLANA_RPC_PARTITION_MAX_DEPTH", 3),
                            concurrency=int(os.getenv("SOLANA_RPC_PARTITION_CONCURRENCY", "1")),
                            request_budget=int(os.getenv("SOLANA_RPC_PARTITION_REQUEST_BUDGET", "4096")),
                            checkpoint_load=(
                                (lambda name=checkpoint_name: checkpoint_load(name))
                                if checkpoint_load else None
                            ),
                            checkpoint_save=(
                                (lambda value, name=checkpoint_name: checkpoint_save(name, value))
                                if checkpoint_save else None
                            ),
                        )
                    except DexMarketDataError as exc:
                        errors.append(f"{_stream_label}: {exc}")
                        print(f"[solana-rpc] {_stream_label} scan failed: {exc}", flush=True)

                streams.append({
                    "dex_id": dex_id,
                    "stream_label": stream_label,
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
            stream_label = stream["stream_label"]
            account_name = stream["account_name"]
            try:
                accounts = next(stream["iterator"])
            except StopIteration:
                print(
                    f"[solana-rpc] {stream_label} scan finished: {stream['matched']} account rows, "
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
                    discriminator=(
                        None if dex_id == "raydium-amm-v4"
                        else _anchor_discriminator(account_name)
                    ),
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
                f"[solana-rpc] round-robin {stream_label}: {len(accounts)} accounts, "
                f"{len(batch_discoveries)} decoded; {len(streams)} other DEX streams queued",
                flush=True,
            )
            if batch_discoveries and on_batch is not None:
                on_batch(tuple(batch_discoveries))
            streams.append(stream)

        self.discovered_pools = discovered_count if not collect else len(discoveries)
        self.last_error = "; ".join(errors) if errors else None
        return tuple(discoveries)

    def get_multiple_accounts(
        self,
        addresses: Iterable[str],
        *,
        data_slice: tuple[int, int] | None = None,
        progress_label: str | None = None,
        on_batch: Callable[[tuple[str, ...], Mapping[str, SolanaAccount]], None] | None = None,
    ) -> dict[str, SolanaAccount]:
        unique = tuple(dict.fromkeys(address for address in addresses if address))
        result: dict[str, SolanaAccount] = {}
        self.last_multiple_accounts_slot = 0
        self.last_account_slots = {}
        total_batches = (len(unique) + self.max_account_batch - 1) // self.max_account_batch
        batches = [
            (index, unique[start : start + self.max_account_batch])
            for index, start in enumerate(range(0, len(unique), self.max_account_batch), start=1)
        ]
        concurrency = max(1, min(32, int(os.getenv("SOLANA_RPC_ACCOUNT_FETCH_CONCURRENCY", "4"))))

        if progress_label:
            logger.warning(
                "Starting Solana account fetch: step=%s rpc=%s accounts=%d batches=%d "
                "batch_size=%d concurrency=%d timeout=%.1fs",
                progress_label,
                urlsplit(self.rpc_url).hostname or "configured RPC",
                len(unique),
                total_batches,
                self.max_account_batch,
                concurrency,
                self.timeout_seconds,
            )

        def fetch_batch(batch):
            batch_started = time.monotonic()
            for attempt in range(4):
                try:
                    config: dict[str, Any] = {"commitment": "confirmed", "encoding": "base64"}
                    if data_slice is not None:
                        config["dataSlice"] = {"offset": data_slice[0], "length": data_slice[1]}
                    accounts = self._rpc(
                        "getMultipleAccounts",
                        [list(batch), config],
                        timeout_seconds=self.timeout_seconds,
                    )
                    return accounts, None, time.monotonic() - batch_started
                except DexMarketDataError as exc:
                    message = str(exc)
                    if "HTTP 429" not in message or attempt == 3:
                        return None, exc, time.monotonic() - batch_started
                    retry_after = 1.0
                    marker = "Retry-After:"
                    if marker in message:
                        try:
                            retry_after = max(1.0, min(120.0, float(message.split(marker, 1)[1].strip().split()[0])))
                        except (ValueError, IndexError):
                            retry_after = min(30.0, 2.0 ** attempt)
                    with self._rpc_counter_lock:
                        self._rpc_cooldown_until = max(
                            self._rpc_cooldown_until,
                            time.monotonic() + retry_after,
                        )
                    logger.warning(
                        "Solana RPC rate limited account fetch; retrying after %.1fs (attempt %d/4)",
                        retry_after, attempt + 1,
                    )

        completed_batches = 0
        fetch_started = time.monotonic()
        with ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="solana-accounts") as executor:
            futures = {
                executor.submit(fetch_batch, batch): (batch_index, batch)
                for batch_index, batch in batches
            }
            for future in as_completed(futures):
                batch_index, batch = futures[future]
                accounts, error, batch_elapsed = future.result()
                completed_batches += 1
                if error is not None:
                    logger.warning(
                        "Solana account fetch batch failed: step=%s batch=%d/%d elapsed=%.1fs error=%s",
                        progress_label or "accounts", batch_index, total_batches,
                        batch_elapsed, error,
                    )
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
                if on_batch is not None:
                    on_batch(batch, {address: result[address] for address in batch if address in result})
                if progress_label:
                    logger.warning(
                        "Solana account fetch progress: step=%s batches_completed=%d/%d "
                        "last_batch=%d/%d batch_elapsed=%.1fs total_elapsed=%.1fs "
                        "accounts_received=%d/%d",
                        progress_label,
                        completed_batches,
                        total_batches,
                        batch_index,
                        total_batches,
                        batch_elapsed,
                        time.monotonic() - fetch_started,
                        len(result),
                        len(unique),
                    )
        return result

    def current_epoch(self) -> int:
        """Read the current epoch needed by Token-2022 and Meteora DLMM quotes."""
        result = self._rpc("getEpochInfo", [{"commitment": "confirmed"}])
        try:
            return int(result["epoch"])
        except (KeyError, TypeError, ValueError) as exc:
            raise DexMarketDataError("Solana RPC getEpochInfo returned an invalid result") from exc

    def current_slot(self) -> int:
        """Read the slot used to evaluate slot-activated DAMM v2 pools."""
        result = self._rpc("getSlot", [{"commitment": "confirmed"}])
        try:
            return int(result)
        except (TypeError, ValueError) as exc:
            raise DexMarketDataError("Solana RPC getSlot returned an invalid result") from exc

    def recent_prioritization_fees(self, accounts: Iterable[str] = ()) -> tuple[int, ...]:
        """Read recent free-RPC priority-fee samples in micro-lamports per CU."""
        params = [list(dict.fromkeys(accounts))] if accounts else []
        result = self._rpc(
            "getRecentPrioritizationFees",
            params,
            timeout_seconds=4.0,
        )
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
    program_update_queue_size: int = 0
    finder_update_queue_size: int = 0
    program_apply_ms_total: float = 0.0
    program_apply_count: int = 0
    program_market_rows_published: int = 0
    route_recompute_ms_total: float = 0.0
    route_recompute_lock_wait_ms_total: float = 0.0
    route_recompute_count: int = 0
    route_refresh_failure_count: int = 0
    route_refresh_last_error: str | None = None
    route_calculation_count_total: int = 0
    route_calculation_count_last: int = 0
    route_opportunity_count_last: int = 0
    route_quote_ready_pool_count_last: int = 0
    route_quote_ready_mint_count_last: int = 0
    route_matrix_rebuild_count: int = 0
    route_dirty_count_last: int = 0
    route_evaluated_count_total: int = 0
    route_evaluated_count_last: int = 0
    route_stale_count: int = 0
    route_profitability_funnel_total: dict[str, Any] = field(default_factory=lambda: {
        "checked": 0,
        "best_marginal_rate_product": 0.0,
        "best_marginal_rate_route": "",
        "best_profit_candidate_return_bps": None,
        "best_profit_candidate_route": "",
        "best_profit_candidate_input_raw": None,
        "best_profit_candidate_output_raw": None,
        "best_profit_candidate_profit_raw": None,
        "best_profit_candidate_base_fee_lamports": None,
        "best_profit_candidate_priority_fee_lamports": None,
        "best_profit_candidate_swap_fees": [],
        "best_quoteable_last_batch": None,
        "quote_ready": 0,
        "positive_marginal": 0,
        "after_wallet_budget": 0,
        "after_network_prefilter": 0,
        "skipped_wallet_budget": 0,
        "skipped_marginal_prefilter": 0,
        "skipped_network_prefilter": 0,
        "quote_search_started": 0,
        "quoteable_size_found": 0,
        "no_quoteable_size": 0,
        "quote_search_skipped": 0,
        "quoteable_but_no_positive_gross": 0,
        "positive_gross": 0,
        "positive_gross_with_fee": 0,
        "fee_available": 0,
        "positive_after_base_fee": 0,
        "positive_after_priority_fee": 0,
    })
    route_base_fee_telemetry: dict[str, int] = field(default_factory=lambda: {
        "positive_gross_fee_data_count": 0,
        "best_gross_profit_raw_sum": 0,
        "best_gross_profit_raw_max": 0,
        "base_fee_lamports_sum": 0,
        "base_fee_profit_mint_raw_sum": 0,
    })
    route_quoteability_blockers_total: dict[str, int] = field(default_factory=dict)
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
    desired_account_subscriptions: int = 0
    account_shard_subscriptions: dict[int, int] = field(default_factory=dict)
    healthy_account_shard_subscriptions: dict[int, int] = field(default_factory=dict)
    desired_account_shard_subscriptions: dict[int, int] = field(default_factory=dict)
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
            "desired_account_subscriptions": self.desired_account_subscriptions,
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


@lru_cache(maxsize=200_000)
def _weighted_account_shard(address: str, capacities: tuple[int, ...]) -> int:
    """Assign an account to a shard in proportion to its subscription capacity."""
    digest = hashlib.sha256(address.encode()).digest()
    best_index, best_score = 0, float("inf")
    for index, capacity in enumerate(capacities):
        if capacity <= 0:
            continue
        sample = (int.from_bytes(hashlib.sha256(digest + index.to_bytes(4, "big")).digest()[:8], "big") + 1) / (2**64 + 1)
        score = -math.log(sample) / capacity
        if score < best_score:
            best_index, best_score = index, score
    return best_index if best_score < float("inf") else -1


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
            dex_id: (
                None if dex_id == "raydium-amm-v4"
                else _anchor_discriminator(account_name)
            )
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
                self.stats.program_update_queue_size = update_queue.qsize()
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
                self.stats.program_update_queue_size = update_queue.qsize()

        worker = asyncio.create_task(process_updates())
        while not stop_event.is_set():
            connected_at = time.monotonic()
            try:
                async with connect(
                    self.websocket_url,
                    ping_interval=20,
                    # Route evaluation and account bursts can delay the event
                    # loop or pong processing. Keep 20s probes, but allow three
                    # missed intervals before treating the connection as dead.
                    ping_timeout=60,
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
                        if not pool_address:
                            continue
                        account_data = base64.b64decode(encoded)
                        expected_discriminator = pool_discriminators.get(dex_id)
                        if (
                            (expected_discriminator is not None
                             and account_data[:8] != expected_discriminator)
                            or (dex_id == "raydium-amm-v4" and len(account_data) != 752)
                        ):
                            self.stats.program_non_pool_notifications_skipped += 1
                            continue
                        self.stats.program_pool_addresses_seen.add(pool_address)
                        if on_pool_notification is not None:
                            on_pool_notification(pool_address, received_at_ms)
                        if pool_address in queued_addresses:
                            coalesced_updates += 1
                        else:
                            queued_addresses.add(pool_address)
                            update_queue.put_nowait(pool_address)
                            self.stats.program_update_queue_size = update_queue.qsize()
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
                            logger.debug(
                                "Solana program stream: %.1f notifications/s, %.1f pool updates/s, "
                                "%d non-pool skipped, %d processed, %d coalesced, "
                                "%d distinct pools seen, %d queued, avg handler %.1f ms; stage time: %s",
                                window_notifications / elapsed_window,
                                window_messages / elapsed_window,
                                self.stats.program_non_pool_notifications_skipped - window_skipped_before,
                                processed,
                                coalesced_updates,
                                len(self.stats.program_pool_addresses_seen),
                                self.stats.program_update_queue_size + self.stats.finder_update_queue_size,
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
        subscription_callback: Callable[[str | None, bool], None] | None = None,
        role_callback: Callable[[str], str] | None = None,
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
        self.role_callback = role_callback
        self.initial_subscriptions_settled = initial_subscriptions_settled
        self.connection_state = "starting"
        self.reconnects = 0
        self.target_feed_count = 0
        self.pending_feed_details: tuple[dict[str, Any], ...] = ()
        self.last_subscription_rejection: dict[str, str] | None = None
        self._feed_state_lock = RLock()
        self.accepted_addresses: set[str] = set()
        self.notified_addresses: set[str] = set()
        self.empty_addresses: set[str] = set()
        self.account_notifications_received = 0
        self.account_notifications_matched = 0
        self.account_notifications_unmatched = 0
        self.empty_account_notifications = 0
        self.notifications_by_role: dict[str, dict[str, int]] = {}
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
            selected_descriptors = dict(list(all_descriptors.items())[: self.max_subscriptions])
            connected_at = time.monotonic()
            sender_task: asyncio.Task[None] | None = None
            reported_subscription_errors: set[str] = set()
            try:
                async with connect(
                    self.websocket_url,
                    ping_interval=20,
                    # Allow temporary event-loop/provider latency without
                    # dropping an otherwise healthy shard after one slow pong.
                    ping_timeout=60,
                    close_timeout=5,
                ) as socket:
                    self.connection_state = "connected"
                    logger.debug(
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
                    retired_request_ids: set[int] = set()

                    def publish_pending_details() -> None:
                        now = time.monotonic()
                        latest_sent_by_address: dict[str, float] = {}
                        for request_id, address in pending.items():
                            sent_at = sent_at_by_request.get(request_id)
                            if sent_at is not None and sent_at > latest_sent_by_address.get(address, 0.0):
                                latest_sent_by_address[address] = sent_at
                        details = []
                        for address in active_descriptors:
                            if address in address_subscriptions:
                                continue
                            sent_at = latest_sent_by_address.get(address)
                            started_at = sent_at or pending_since.get(address, now)
                            details.append({
                                "address": address,
                                "status": "awaiting acknowledgement" if sent_at is not None else "queued to send",
                                "age_seconds": max(0, int(now - started_at)),
                            })
                        self.pending_feed_details = tuple(details)

                    def sync_acknowledged_subscription_counts() -> None:
                        # Provider acceptance is the feed health signal. The
                        # initial-notification set remains a stricter guard for
                        # quoting routes that need account bytes.
                        acknowledged_count = sum(
                            address in self.accepted_addresses
                            for address in address_subscriptions
                        )
                        self.stats.healthy_account_shard_subscriptions[self.shard_id] = acknowledged_count
                        self.stats.healthy_account_subscriptions = sum(
                            self.stats.healthy_account_shard_subscriptions.values()
                        )

                    async def send_requests() -> None:
                        nonlocal requests_sent
                        while True:
                            request, delay_after = await send_queue.get()
                            is_account_subscribe = (
                                '"method":"accountSubscribe"'
                                in request.replace(" ", "")
                            )
                            await socket.send(request)
                            send_queue.task_done()
                            if is_account_subscribe:
                                requests_sent += 1
                                try:
                                    request_id = int(json.loads(request).get("id"))
                                    if request_id in pending:
                                        sent_at_by_request[request_id] = time.monotonic()
                                except (TypeError, ValueError, json.JSONDecodeError):
                                    pass
                                if requests_sent % 25 == 0:
                                    publish_pending_details()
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
                        if os.getenv("SOLANA_SUBSCRIPTION_TRACE", "").strip().lower() in {"1", "true", "yes", "on"}:
                            role = self.role_callback(address) if self.role_callback else "unknown"
                            logger.info("Subscription trace: queued shard=%d address=%s role=%s encoding=%s request_id=%d",
                                        self.shard_id, address, role, encoding, request_id)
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
                        latest_sent_by_address: dict[str, float] = {}
                        for request_id, address in pending.items():
                            sent_at = sent_at_by_request.get(request_id)
                            if sent_at is not None and sent_at > latest_sent_by_address.get(address, 0.0):
                                latest_sent_by_address[address] = sent_at
                        retry_addresses = []
                        for address, encoding in active_descriptors.items():
                            if address in address_subscriptions:
                                continue
                            last_sent = latest_sent_by_address.get(address)
                            retry_delay = min(
                                60.0,
                                ACCOUNT_SUBSCRIPTION_ACK_TIMEOUT_SECONDS
                                * (2 ** min(retry_counts.get(address, 0), 4)),
                            )
                            if last_sent is None or now - last_sent < retry_delay:
                                continue
                            retry_addresses.append((address, encoding))
                        for address, encoding in retry_addresses:
                            retry_counts[address] = retry_counts.get(address, 0) + 1
                            for request_id, pending_address in tuple(pending.items()):
                                if pending_address == address:
                                    pending.pop(request_id, None)
                                    sent_at_by_request.pop(request_id, None)
                                    retired_request_ids.add(request_id)
                            logger.warning(
                                "Retrying unanswered WebSocket subscription for %s via %s (retry %d; backoff capped at 60s)",
                                address,
                                self.service_name,
                                retry_counts[address],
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
                                    with self._feed_state_lock:
                                        self.accepted_addresses.discard(address)
                                        self.notified_addresses.discard(address)
                                    self.empty_addresses.discard(address)
                                    if self.subscription_callback is not None:
                                        self.subscription_callback(address, False)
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
                        # Desired is the startup target: keep updating it while the
                        # initial plan is being established, then freeze it. Live
                        # requested/acknowledged counts may fall during reconnects
                        # or plan changes without changing that startup baseline.
                        startup_target_pending = (
                            self.initial_subscriptions_settled is None
                            or not self.initial_subscriptions_settled.is_set()
                        )
                        if startup_target_pending:
                            self.stats.desired_account_shard_subscriptions[self.shard_id] = len(desired)
                            self.stats.desired_account_subscriptions = sum(self.stats.desired_account_shard_subscriptions.values())
                        sync_acknowledged_subscription_counts()
                        self.stats.account_subscriptions = sum(self.stats.account_shard_subscriptions.values())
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
                            if message.get("id") in retired_request_ids:
                                retired_request_ids.discard(message["id"])
                                unsubscribe_request_id = next_request_id
                                next_request_id += 1
                                send_queue.put_nowait((json.dumps({
                                    "jsonrpc": "2.0",
                                    "id": unsubscribe_request_id,
                                    "method": "accountUnsubscribe",
                                    "params": [message["result"]],
                                }), 0.0))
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
                                with self._feed_state_lock:
                                    self.accepted_addresses.add(address)
                                sync_acknowledged_subscription_counts()
                                publish_pending_details()
                                if self.subscription_callback is not None:
                                    self.subscription_callback(address, True)
                                if os.getenv("SOLANA_SUBSCRIPTION_TRACE", "").strip().lower() in {"1", "true", "yes", "on"}:
                                    role = self.role_callback(address) if self.role_callback else "unknown"
                                    logger.info("Subscription trace: acknowledged shard=%d address=%s role=%s subscription_id=%s",
                                                self.shard_id, address, role, message["result"])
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
                        role = self.role_callback(address) if self.role_callback else "unknown"
                        role_counts = self.notifications_by_role.setdefault(
                            role, {"received": 0, "matched": 0, "empty": 0}
                        )
                        role_counts["received"] += 1
                        role_counts["matched"] += 1
                        if not value:
                            self.empty_account_notifications += 1
                            role_counts["empty"] += 1
                            self.empty_addresses.add(address)
                            # Record this connection's initial response before
                            # the handler refreshes routes, so its readiness
                            # guard sees the snapshot that triggered the refresh.
                            with self._feed_state_lock:
                                self.notified_addresses.add(address)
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
                        # Route updates can be scheduled inside on_update, so
                        # mark this subscription ready before handing it the
                        # initial snapshot. A handler exception disconnects
                        # the watcher and clears this set in the reconnect
                        # path below.
                        with self._feed_state_lock:
                            self.notified_addresses.add(address)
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
                with self._feed_state_lock:
                    lost_addresses = set(self.accepted_addresses)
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
                    for address in lost_addresses:
                        self.subscription_callback(address, False)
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
        route_base_mints: Iterable[str] | None = None,
        route_graph_max_depth: int = LISTENER_MAX_ROUTE_HOPS,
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
        self._network_fee_estimator_async = (
            network_fee_estimator is None and network_fee_enabled
        )
        self._priority_fee_discoveries: tuple[SolanaProgramPoolDiscovery, ...] = ()
        if self._network_fee_estimator_async:
            priority_fee_discoveries = []
            minimum_interval = max(
                0.0,
                float(os.getenv("SOLANA_PRIORITY_FEE_RPC_MIN_INTERVAL_SECONDS", "0")),
            )
            for rpc_url in solana_priority_fee_rpc_urls():
                discovery = SolanaProgramPoolDiscovery(rpc_url=rpc_url)
                discovery._rpc_min_interval_seconds = minimum_interval
                priority_fee_discoveries.append(discovery)
            self._priority_fee_discoveries = tuple(priority_fee_discoveries)
        self._network_fee_executor = (
            ThreadPoolExecutor(
                max_workers=max(1, len(self._priority_fee_discoveries)),
                thread_name_prefix="solana-network-fee",
            )
            if self._network_fee_estimator_async and self._priority_fee_discoveries
            else None
        )
        self._network_fee_cache: dict[tuple[int, tuple[str, ...]], tuple[float, NetworkFeeEstimate | None, str | None]] = {}
        self._network_fee_cache_lock = RLock()
        self._network_fee_futures: dict[
            tuple[int, tuple[str, ...]], Future[tuple[NetworkFeeEstimate | None, str | None]]
        ] = {}
        self._recent_priority_fee_cache: dict[
            tuple[str, ...], tuple[float, int, datetime, str]
        ] = {}
        self._network_fee_cache_seconds = max(
            15.0, float(os.getenv("SOLANA_NETWORK_FEE_CACHE_SECONDS", "14400"))
        )
        self._priority_fee_cache_path = solana_catalog_path().with_suffix(
            ".priority-fees.json"
        )
        self._priority_fee_disk_lock = Lock()
        self._priority_fee_cache_last_load_at = 0.0
        self._priority_fee_cache_reload_interval = 30.0
        self._load_priority_fee_cache()
        self._current_epoch: int | None = None
        self._current_epoch_checked_at = 0.0
        self.websocket_provider_config = {
            str(host).lower(): dict(config)
            for host, config in (websocket_provider_config or {}).items()
        }
        if any(
            "enabled" in config and not isinstance(config["enabled"], bool)
            for config in self.websocket_provider_config.values()
        ):
            raise ValueError("WebSocket provider 'enabled' values must be true or false")
        configured_websocket_urls = tuple(dict.fromkeys(
            url.strip() for url in (websocket_urls or (websocket_url,)) if url.strip()
        )) or (websocket_url,)
        self.websocket_urls = tuple(
            url for url in configured_websocket_urls
            if self.websocket_provider_config.get(
                (urlsplit(url).hostname or "").lower(), {}
            ).get("enabled", True) is not False
        )
        if not self.websocket_urls:
            raise ValueError("SOLANA_WS_PROVIDER_CONFIG disables every configured WebSocket provider")
        self.websocket_url = self.websocket_urls[0]
        self.refresh_interval = max(5.0, refresh_interval)
        self.discovery_interval = max(self.refresh_interval, discovery_interval)
        self.rpc_discovery_enabled = rpc_discovery_enabled
        # Retain legacy keyword compatibility; subscriptions are not capped.
        del max_monitored_pools, max_account_subscriptions
        self.route_calculations_enabled = route_calculations_enabled
        self.event_callback = event_callback
        self.markets: dict[str, DexMarketSnapshot] = {}
        self._market_ids_by_pool: dict[str, list[str]] = defaultdict(list)
        self._catalog_topology_version = 0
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
        self._account_role_addresses_by_pool: dict[str, tuple[str, ...]] = {}
        self._account_dependent_pools: dict[str, frozenset[str]] = {}
        self._listener_selected_pool_addresses: set[str] = set()
        self._route_pool_subscriptions_ready = False
        self._listener_plan_cache_at = 0.0
        self._listener_plan_cache_topology_version = -1
        self._listener_cycle_pool_addresses: set[str] = set()
        self._listener_route_candidates: tuple[tuple[str, ...], ...] = ()
        self._defer_account_descriptor_refresh = False
        self._live_account_descriptor_cache_key: tuple[int, int] | None = None
        self._live_account_descriptor_cache: dict[str, str] = {}
        self._live_account_descriptor_cache_refs: tuple[dict[str, str], dict[str, tuple[str, str]]] | None = None
        self._listener_route_keys_source: tuple[tuple[str, ...], ...] | None = None
        self._listener_route_keys: tuple[tuple[str, ...], ...] = ()
        self._pool_states: dict[str, OnchainPoolState] = {}
        self._damm_fee_pool_addresses: set[str] = set()
        self._launchlab_config_fees: dict[str, tuple[int, int] | None] = {}
        self._launchlab_config_slots: dict[str, int] = {}
        self._pool_state_slots: dict[str, int] = {}
        self._current_slot: int | None = None
        self._current_slot_updated_at: pd.Timestamp | None = None
        self._damm_fee_wallclock_refresh_second: int | None = None
        self._dbc_configs: dict[str, DbcConfigState] = {}
        self._pool_slots: dict[str, int] = {}
        self._meteora_bin_arrays: dict[tuple[str, int], MeteoraBinArray] = {}
        self._meteora_bin_array_indices_by_pool: dict[str, set[int]] = defaultdict(set)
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
        self._account_snapshot_seeded_addresses: set[str] = set()
        # Preserve exact confirmed bytes for transaction construction.
        self._account_raw_data: dict[str, tuple[bytes, int, pd.Timestamp]] = {}
        self._account_owners: dict[str, str] = {}
        self._wallet_address: str | None = None
        self._wallet_token_accounts: dict[str, str] = {}
        self._wallet_wsol_accounts: set[str] = set()
        self._wallet_token_amounts: dict[str, int] = {}
        self._route_aux_token_accounts: dict[str, str] = {}
        self._onchain_candidates: dict[str, OnchainPoolState] = {}
        self._tick_arrays: dict[str, ConcentratedTickArray] = {}
        self._tick_array_addresses_by_pool: dict[str, set[str]] = defaultdict(set)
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
        self._route_opportunities_by_id: dict[str, dict[str, Any]] = {}
        self._route_wallet_wsol_raw: int | None = None
        self._route_max_trade_input_raw: int | None = None
        self._route_result_cache: dict[str, dict[str, Any]] = {}
        self._route_boundary_failure_cache: dict[
            str, tuple[tuple[tuple[str, int], ...], str]
        ] = {}
        self._damm_direction_quoteability_cache: dict[tuple[str, str, int], bool] = {}
        self._route_stale_ids: set[str] = set()
        self._route_matrix: dict[str, Any] = {}
        self._route_pool_to_ids: dict[str, set[str]] = defaultdict(set)
        self._route_mint_index_signature: tuple[tuple[str, tuple[str, ...]], ...] | None = None
        self._route_mint_index: dict[str, tuple[str, ...]] = {}
        self._route_matrix_signature: tuple[Any, ...] | None = None
        self._route_evaluation_samples: deque[dict[str, Any]] = deque(maxlen=500)
        self._route_evaluation_samples_lock = Lock()
        self._last_route_blockers: dict[str, int] = {}
        self._last_pool_quote_blockers: dict[str, str] = {}
        self._last_pool_quote_ready_addresses: set[str] = set()
        self._route_unacknowledged_accounts_logged: set[str] = set()
        self.route_base_mints: set[str] | None = (
            None
            if route_base_mints is None
            else {str(mint).strip() for mint in route_base_mints if str(mint).strip()}
        )
        self.route_graph_max_depth = max(2, min(LISTENER_MAX_ROUTE_HOPS, int(route_graph_max_depth)))
        self._state_lock = RLock()
        self._route_schedule_lock = Lock()
        self._route_timer: threading.Timer | None = None
        self._route_pending = False
        self._route_calculating = False
        self._route_force_all_dirty = True
        self._route_retry_delay_seconds = 0.0
        self._route_dirty_pool_addresses: set[str] = set()
        self._route_dirty_ids: set[str] = set()
        self._route_pool_versions: Counter[str] = Counter()
        self._route_input_signatures: dict[str, tuple[Any, ...]] = {}
        self._route_topology_version = 0
        self._route_fee_rescore_pending = False
        self._last_notified_route_signatures: dict[str, tuple[Any, ...]] = {}
        self._route_debounce_seconds = max(
            0.0, float(os.getenv("SOLANA_ROUTE_RECOMPUTE_DEBOUNCE_SECONDS", "0"))
        )
        self._merge_lock = RLock()
        self._last_discovery = 0.0
        self._pool_activity_cache_lock = Lock()
        self._pool_activity_scores: dict[str, int] = {}
        self._pool_activity_scores_at = 0.0
        self._account_descriptor_order_cache_key: tuple[int, float] | None = None
        self._account_descriptor_order_cache: tuple[tuple[str, str], ...] = ()
        self._account_descriptor_order_snapshot: dict[str, str] = {}
        self._account_descriptors_by_shard_cache_key: tuple[
            tuple[int, float] | None, tuple[int, ...]
        ] | None = None
        self._account_descriptors_by_shard_cache: tuple[dict[str, str], ...] = ()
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

    def _listener_graph_plan(
        self, *, force: bool = False
    ) -> tuple[tuple[DexMarketSnapshot, ...], tuple[tuple[str, ...], ...]]:
        now = time.monotonic()
        topology_changed = (
            self._catalog_topology_version != self._listener_plan_cache_topology_version
        )
        if (
            not force
            and now - self._listener_plan_cache_at < LISTENER_PLAN_REFRESH_SECONDS
            and (
                not topology_changed
                or now - self._listener_plan_cache_at < LISTENER_DISCOVERY_REBALANCE_SECONDS
            )
        ):
            eligible = tuple(
                pool_markets[-1]
                for address in self._listener_cycle_pool_addresses
                if (pool_markets := self._markets_for_pool_snapshot(address))
            )
            return eligible, self._listener_route_candidates
        markets = self._market_values_snapshot()
        plan_path = self.catalog.path.parent / "pool_graph.json" if self.catalog else None
        if plan_path is not None:
            try:
                payload = json.loads(plan_path.read_text())
                rules = payload.get("graph_rules", {})
                valid = (
                    payload.get("catalog_fingerprint") == listener_route_plan_fingerprint(markets)
                    and rules.get("base_mints") == sorted(self.route_base_mints or {WRAPPED_SOL_MINT})
                    and bool(rules.get("include_novel_four_hop_templates"))
                    == LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES
                    and (
                        LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES
                        or int(rules.get("max_hops", 0)) == self.route_graph_max_depth
                    )
                    and int(rules.get("search_step_cap", 0)) == LISTENER_ROUTE_GRAPH_STEP_CAP
                    and isinstance(payload.get("templates"), list)
                    and isinstance(payload.get("eligible_pool_addresses"), list)
                )
                market_by_pool = {m.pool_address: m for m in markets}
                template_pool_addresses = {
                    str(pool)
                    for route in payload["templates"]
                    for leg in route
                    for pool in leg
                }
                saved_eligible_pool_addresses = set(payload["eligible_pool_addresses"])
                if (
                    valid
                    and saved_eligible_pool_addresses == template_pool_addresses
                    and all(pool in market_by_pool for pool in saved_eligible_pool_addresses)
                ):
                    cycle_markets = tuple(market_by_pool[p] for p in payload["eligible_pool_addresses"])
                    routes = tuple(
                        tuple(tuple(str(pool) for pool in leg) for leg in route)
                        for route in payload["templates"]
                    )
                    self._listener_plan_cache_at = now
                    self._listener_plan_cache_topology_version = self._catalog_topology_version
                    self._listener_cycle_pool_addresses = set(payload["eligible_pool_addresses"])
                    self._listener_route_candidates = routes
                    logger.info("Loaded listener route plan: pools=%d templates=%d path=%s",
                                len(cycle_markets), len(routes), plan_path)
                    return cycle_markets, routes
                logger.info("Saved listener route plan is stale or incompatible; rebuilding from catalog")
            except (OSError, ValueError, TypeError, KeyError) as exc:
                logger.info("Could not load saved listener route plan (%s); rebuilding from catalog", exc)
        cycle_markets, routes = build_listener_route_plan(
            markets,
            base_mints=self.route_base_mints or set(),
            max_hops=self.route_graph_max_depth,
            include_novel_four_hop=LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES,
            search_step_cap=LISTENER_ROUTE_GRAPH_STEP_CAP,
        )
        self._listener_plan_cache_at = now
        self._listener_plan_cache_topology_version = self._catalog_topology_version
        self._listener_cycle_pool_addresses = {market.pool_address for market in cycle_markets}
        self._listener_route_candidates = routes
        logger.warning(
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

    def _catalog_pool_addresses(self) -> tuple[str, ...]:
        with self._state_lock:
            return tuple(self._market_ids_by_pool)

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

    def _record_stage(self, name: str, started: float) -> None:
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        self.stats.stage_ms_total[name] = self.stats.stage_ms_total.get(name, 0.0) + elapsed_ms
        self.stats.stage_ms_max[name] = max(self.stats.stage_ms_max.get(name, 0.0), elapsed_ms)
        self.stats.stage_call_count[name] = self.stats.stage_call_count.get(name, 0) + 1

    def slow_route_evaluations(self, window_seconds: float = 60.0, limit: int = 5) -> list[dict[str, Any]]:
        """Return the slowest recent route evaluations with their timed phases."""
        cutoff = time.monotonic() - max(0.0, window_seconds)
        with self._route_evaluation_samples_lock:
            recent = [
                row for row in self._route_evaluation_samples
                if row["at"] >= cutoff
            ]
            recent.sort(key=lambda row: row["total_ms"], reverse=True)
            return [
                {key: value for key, value in row.items() if key != "at"}
                for row in recent[:max(0, limit)]
            ]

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
            state.market,
            state.market_program,
            state.open_orders,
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
            for market_id in self._market_ids_by_pool.get(pool_address, ()):
                self.catalog.save_observation(market_id, observation)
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
        with self._state_lock:
            state = self._pool_states.get(market.pool_address)
            if state is not None:
                mint_a, mint_b = state.mint_a, state.mint_b
                decimals_a = (
                    state.decimals_a
                    if state.decimals_a is not None
                    else self._mint_decimals.get(mint_a)
                )
                decimals_b = (
                    state.decimals_b
                    if state.decimals_b is not None
                    else self._mint_decimals.get(mint_b)
                )
            else:
                mint_a = mint_b = None
                decimals_a = decimals_b = None

        symbols = {
            market.base_mint: market.base_symbol,
            market.quote_mint: market.quote_symbol,
        }

        def human_reserve(raw: int | None, decimals: int | None) -> str | None:
            if raw is None or decimals is None:
                return None
            return format(Decimal(raw).scaleb(-decimals), "f")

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
            "reserve_a_mint": mint_a,
            "reserve_b_mint": mint_b,
            "reserve_a_symbol": symbols.get(mint_a, mint_a[:8] if mint_a else None),
            "reserve_b_symbol": symbols.get(mint_b, mint_b[:8] if mint_b else None),
            "reserve_a_amount": human_reserve(
                observation.reserve_a if observation else None, decimals_a
            ),
            "reserve_b_amount": human_reserve(
                observation.reserve_b if observation else None, decimals_b
            ),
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
                for candidate in self._markets_for_pool_snapshot(pool_address)
                if candidate.dex_id == "pump-fun"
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
            self._set_market(canonical_id, _preserve_fee_metadata(previous, candidate))
            if market_id != canonical_id:
                self._delete_market(market_id)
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
        changed_pools: set[str] = set()
        with self._state_lock:
            for pool_address, update in updates.items():
                for market in self._markets_for_pool_snapshot(pool_address):
                    market_id = market.market_id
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
                        self._set_market(market_id, selected)
                        changed_pools.add(market.pool_address)
        if changed_pools:
            self._refresh_route_opportunities(changed_pools)

    def _clear_protocol_fee(self, pool_address: str, source: str) -> None:
        """Invalidate a protocol-derived fee after its on-chain account fails validation."""

        changed = False
        with self._state_lock:
            for market in self._markets_for_pool_snapshot(pool_address):
                if market.pool_fee_source != source:
                    continue
                self._set_market(
                    market.market_id,
                    DexMarketSnapshot(
                        **{**market.__dict__, "pool_fee_bps": None, "pool_fee_source": None}
                    ),
                )
                changed = True
        if changed:
            self._refresh_route_opportunities({pool_address})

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
        started = time.monotonic()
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
        cache_key = (id(self._account_descriptors), self._pool_activity_scores_at)
        with self._state_lock:
            if cache_key == self._account_descriptor_order_cache_key:
                return self._account_descriptor_order_snapshot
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
            ordered = tuple((address, self._account_descriptors[address]) for address in addresses)
            self._account_descriptor_order_cache_key = cache_key
            self._account_descriptor_order_cache = ordered
            self._account_descriptor_order_snapshot = dict(ordered)
            return self._account_descriptor_order_snapshot

    def _live_account_descriptors_snapshot(self) -> dict[str, str]:
        """Return feeds whose changes need prompt handling for quotes/routes."""
        with self._state_lock:
            cache_key = (id(self._account_descriptors), id(self._account_roles))
            if cache_key != self._live_account_descriptor_cache_key:
                deferred_roles = {"mint", "meteora_dynamic_vault"}
                self._live_account_descriptor_cache = {
                    address: encoding
                    for address, encoding in self._account_descriptors.items()
                    if self._account_roles.get(address, ("other", ""))[0]
                    not in deferred_roles
                }
                self._live_account_descriptor_cache_key = cache_key
                self._live_account_descriptor_cache_refs = (
                    self._account_descriptors,
                    self._account_roles,
                )
            return self._live_account_descriptor_cache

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
                "notifications_by_role": {},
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
            for role, counts in watcher.notifications_by_role.items():
                role_totals = item["notifications_by_role"].setdefault(
                    role, {"received": 0, "matched": 0, "empty": 0}
                )
                for counter in role_totals:
                    role_totals[counter] += counts[counter]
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
        capacities = tuple(self._account_shard_capacities())
        ordered = self._live_account_descriptors_snapshot()
        cache_key = (self._account_descriptor_order_cache_key, capacities)
        with self._state_lock:
            if cache_key != self._account_descriptors_by_shard_cache_key:
                shards: list[dict[str, str]] = [dict() for _ in capacities]
                remaining = list(capacities)
                # Weighted rendezvous chooses a preferred shard, but it does
                # not enforce capacity. Assign in stable order and mask full
                # shards so no provider receives more feeds than configured.
                for address, encoding in sorted(ordered.items()):
                    assigned = _weighted_account_shard(address, tuple(remaining))
                    if assigned >= 0:
                        shards[assigned][address] = encoding
                        remaining[assigned] -= 1
                self._account_descriptors_by_shard_cache = tuple(shards)
                self._account_descriptors_by_shard_cache_key = cache_key
            if shard_id < 0 or shard_id >= len(self._account_descriptors_by_shard_cache):
                return {}
            return self._account_descriptors_by_shard_cache[shard_id]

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
            # The unauthenticated Solana public RPC rejects a WebSocket once a
            # connection attempts more than 100 account subscriptions. Keep a
            # hard ceiling even when the generic environment setting is higher.
            if host == "api.mainnet-beta.solana.com":
                per_connection = min(per_connection, 100)
            # Helius accepts at most 1,000 account subscriptions per connection.
            # Leave room for transient/late feeds so the final requests do not
            # fail at the provider's hard limit.
            if host == "mainnet.helius-rpc.com":
                per_connection = min(per_connection, 950)
                max_connections = max(
                    max_connections,
                    math.ceil(target_count / per_connection),
                )
            delay = max(0.01, float(config.get("subscribe_delay", os.getenv("SOLANA_ACCOUNT_SUBSCRIBE_DELAY", "0.5"))))
            providers.append((url, max_connections, per_connection, delay))
        active = [1] * len(providers)
        capacity = sum(provider[2] for provider in providers)
        while capacity < target_count:
            eligible = [i for i, provider in enumerate(providers) if active[i] < provider[1]]
            if not eligible:
                break
            # Grow the provider with the least assigned subscription capacity.
            # Choosing the largest per-connection capacity concentrates feeds
            # on whichever equal-capacity endpoint appears first in SOLANA_WS_URLS
            # and leaves other providers (including the public RPC's extra
            # connections) mostly unused.
            index = min(eligible, key=lambda i: (active[i] * providers[i][2], i))
            active[index] += 1
            capacity += providers[index][2]
        return [
            (url, active[i], per_connection, delay)
            for i, (url, _max_connections, per_connection, delay) in enumerate(providers)
        ]

    def _account_shard_capacities(self, target_count: int | None = None) -> list[int]:
        if target_count is None:
            target_count = len(self._live_account_descriptors_snapshot())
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
        if self._defer_account_descriptor_refresh:
            return
        started = time.perf_counter()
        try:
            with self._state_lock:
                self._refresh_account_descriptors_impl()
        finally:
            self._record_stage("account_subscriptions", started)
        required_feeds = set(self._live_account_descriptors_snapshot())
        accepted, _notified = self._live_account_feed_addresses()
        if (
            required_feeds
            and required_feeds.issubset(accepted)
            and not self._route_pool_subscriptions_ready
        ):
            self._route_pool_subscriptions_ready = True
            logger.warning(
                "All %d required account feeds are acknowledged; enabling route refresh",
                len(required_feeds),
            )
            self._refresh_route_opportunities(force_all=True)

    def _refresh_account_descriptors_impl(self) -> None:
        """Prepare auxiliary account descriptors for every known pool."""

        desired: dict[str, str] = {
            PUMPSWAP_FEE_CONFIG: "base64",
            PUMPSWAP_GLOBAL_CONFIG: "base64",
        }
        roles: dict[str, tuple[str, str]] = {
            PUMPSWAP_FEE_CONFIG: ("fee_config", PUMPSWAP_FEE_CONFIG),
            PUMPSWAP_GLOBAL_CONFIG: ("pump_global_config", PUMPSWAP_GLOBAL_CONFIG),
        }
        wallet_ata_mints: set[str] = set()
        tick_array_expected_starts: dict[str, tuple[str, int]] = {}
        stage_started = time.perf_counter()
        eligible_markets, _route_candidates = self._listener_graph_plan()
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
                if state.dex_id == "raydium-amm-v4" and state.market:
                    desired[state.market] = "base64"
                    roles[state.market] = ("raydium_v4_market", market.pool_address)
                if state.dex_id == "raydium-clmm":
                    try:
                        from solders.pubkey import Pubkey

                        bitmap_address = str(Pubkey.find_program_address(
                            [b"pool_tick_array_bitmap_extension", bytes(Pubkey.from_string(market.pool_address))],
                            Pubkey.from_string(solana_program_id(
                                "raydium-clmm", "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK"
                            )),
                        )[0])
                    except (ImportError, ValueError):
                        bitmap_address = ""
                    if bitmap_address:
                        desired[bitmap_address] = "base64"
                        roles[bitmap_address] = ("raydium_bitmap_extension", market.pool_address)
                if state.dex_id == "raydium-launchlab" and state.curve_config:
                    desired[state.curve_config] = "base64"
                    roles[state.curve_config] = ("launchlab_config", state.curve_config)
                if state.dex_id == "meteora-damm-v1":
                    for dynamic_vault in (state.vault_a, state.vault_b):
                        if dynamic_vault and dynamic_vault not in desired:
                            desired[dynamic_vault] = "base64"
                            roles[dynamic_vault] = ("meteora_dynamic_vault", market.pool_address)
                # Always include vaults decoded from current pool state. The
                # liquidity index may contain an explicit empty tuple while it
                # is still warming up; treating that as authoritative omitted
                # required feeds even though quote validation still required
                # state.vault_a/state.vault_b.
                vaults = set(self._liquidity_vaults_by_pool.get(market.pool_address, ()))
                vaults.update((state.vault_a, state.vault_b))
                for vault in vaults:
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
                if self._wallet_address and mint in self._mint_programs and mint not in wallet_ata_mints:
                    wallet_ata_mints.add(mint)
                    try:
                        from solders.pubkey import Pubkey

                        token_program = self._mint_programs[mint]
                        wallet_ata = str(Pubkey.find_program_address(
                            [bytes(Pubkey.from_string(self._wallet_address)),
                             bytes(Pubkey.from_string(token_program)),
                             bytes(Pubkey.from_string(mint))],
                            Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"),
                        )[0])
                    except (ImportError, ValueError):
                        wallet_ata = ""
                    if wallet_ata:
                        desired[wallet_ata] = "base64"
                        roles[wallet_ata] = ("wallet_token_account", mint)
                        self._wallet_token_accounts[wallet_ata] = mint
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
        for address in self._wallet_wsol_accounts:
            desired[address] = "base64"
            roles[address] = ("wallet_token_account", WRAPPED_SOL_MINT)
            self._wallet_token_accounts[address] = WRAPPED_SOL_MINT
        for address, mint in self._route_aux_token_accounts.items():
            desired[address] = "base64"
            roles[address] = ("route_aux_token_account", mint)
        self._record_stage("descriptor_account_build", stage_started)

        provider_layout = self._account_provider_layout(len(desired))
        shard_limits = [
            per_connection
            for _url, connections, per_connection, _delay in provider_layout
            for _ in range(connections)
        ]
        shard_count = len(shard_limits)
        provider_capacity = ", ".join(
            f"{urlsplit(url).hostname or 'configured RPC'}={connections}x{per_connection}"
            for url, connections, per_connection, _delay in provider_layout
        )
        logger.warning(
            "Solana account provider capacity: %s (total=%d, targets=%d)",
            provider_capacity or "none",
            sum(shard_limits),
            len(desired),
        )
        eligible_pool_addresses = {market.pool_address for market in eligible_markets}
        # Monitor every pool in the current route graph. Provider layout scales
        # connections up to configured limits; fail loudly if it cannot fit all
        # account targets instead of silently dropping routes.
        selected_pool_addresses = eligible_pool_addresses
        selected_account_addresses = set(desired)
        if sum(shard_limits) < len(selected_account_addresses):
            raise RuntimeError(
                f"Solana account providers can handle {sum(shard_limits)} subscriptions, "
                f"but current routes require {len(selected_account_addresses)}; "
                f"provider layout: {provider_capacity}"
            )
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
        if (
            selected_pool_addresses != self._listener_selected_pool_addresses
            or set(desired) != set(self._account_descriptors)
        ):
            self._route_pool_subscriptions_ready = False
        self._listener_selected_pool_addresses = selected_pool_addresses
        self.stats.monitored_pools = len(selected_pool_addresses)
        logger.warning(
            "Listener tracking plan: relevant_cycle_pools=%d selected_pools=%d selected_accounts=%d base_mints=%s max_hops=%d",
            len(eligible_pool_addresses),
            len(selected_pool_addresses),
            len(selected_account_addresses),
            ",".join(sorted(self.route_base_mints)) if self.route_base_mints else "all",
            self.route_graph_max_depth,
        )
        if desired != self._account_descriptors:
            self._account_descriptors = desired
        if roles != self._account_roles:
            self._account_roles = roles
        related_roles_by_pool: dict[str, list[str]] = defaultdict(list)
        dependent_pools_by_account: dict[str, set[str]] = defaultdict(set)
        for address, (role, related_pool) in roles.items():
            if related_pool in selected_pool_addresses:
                dependent_pools_by_account[address].add(related_pool)
            if related_pool and role in {
                "vault", "meteora_dynamic_vault", "tick_array",
                "dlmm_bitmap", "dlmm_bin_array", "dbc_config",
                "raydium_v4_market",
            }:
                related_roles_by_pool[related_pool].append(address)
        self._account_role_addresses_by_pool = {
            pool: tuple(addresses) for pool, addresses in related_roles_by_pool.items()
        }
        for pool in selected_pool_addresses:
            state = self._pool_states.get(pool)
            if state is None:
                continue
            required = {
                pool, state.mint_a, state.mint_b, state.vault_a, state.vault_b,
                state.fee_config_address, state.config_address,
            }
            required.update(self._liquidity_vaults_by_pool.get(pool, ()))
            if state.dex_id in {"pumpswap", "pump-fun"}:
                required.add(PUMPSWAP_FEE_CONFIG)
            for address in required:
                if address:
                    dependent_pools_by_account[address].add(pool)
        self._account_dependent_pools = {
            address: frozenset(pools)
            for address, pools in dependent_pools_by_account.items()
        }
        self._account_raw_data = {
            address: value
            for address, value in self._account_raw_data.items()
            if address in desired
        }
        self._account_owners = {
            address: owner for address, owner in self._account_owners.items()
            if address in desired
        }
        self._wallet_token_accounts = {
            address: mint for address, mint in self._wallet_token_accounts.items()
            if address in desired
        }
        self._wallet_token_amounts = {
            address: amount for address, amount in self._wallet_token_amounts.items()
            if address in desired
        }
        self._route_aux_token_accounts = {
            address: mint for address, mint in self._route_aux_token_accounts.items()
            if address in desired
        }
        self._account_snapshot_seeded_addresses.intersection_update(desired)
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
        self._tick_array_addresses_by_pool = defaultdict(set)
        for address, (pool_address, _start_index) in active_tick_array_expected_starts.items():
            self._tick_array_addresses_by_pool[pool_address].add(address)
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
        self._set_market(
            market_id,
            DexMarketSnapshot(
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
            ),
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
                    self._set_pool_state(pool_address, state)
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
                    creator_fee_rate_numerator=(
                        previous_state.creator_fee_rate_numerator
                        if state.dex_id == "raydium-cpmm"
                        else state.creator_fee_rate_numerator
                    ),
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
            self._set_pool_state(pool_address, state)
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
            for market in self._markets_for_pool_snapshot(pool_address):
                market_id = market.market_id
                if state.decimals_a is not None:
                    self._mint_decimals[state.mint_a] = state.decimals_a
                if state.decimals_b is not None:
                    self._mint_decimals[state.mint_b] = state.decimals_b
                price = self._spot_price(market, state)
                if price is not None:
                    self._apply_onchain_price(market_id, price, _utc_now())
            self._record_stage("market_price_update", stage_started)
            route_monitored = True
            if (
                not self._defer_account_descriptor_refresh
                and previous_descriptor_signature
                != self._account_descriptor_signature(state, pool_address)
            ):
                stage_started = time.perf_counter()
                self._refresh_account_descriptors()
                self._record_stage("descriptor_refresh_trigger", stage_started)
            if state.dex_id in {"pumpswap", "pump-fun"}:
                self._refresh_pumpswap_fee_rates({pool_address})
            if route_monitored:
                stage_started = time.perf_counter()
                self._refresh_route_opportunities({pool_address})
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
        if pool_address in self._listener_selected_pool_addresses:
            for market in self._markets_for_pool_snapshot(pool_address):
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
        # Use the same rooted, hop-bounded graph as route discovery. The
        # all-cycle helper includes pools from cycles longer than the active
        # route depth and inflated startup preload counts.
        markets, _route_templates = self._listener_graph_plan(force=True)
        markets_by_address = {
            market.pool_address: market
            for market in markets
            if market.dex_id in SOLANA_DEX_PROGRAMS
        }
        addresses = tuple(markets_by_address)
        if not addresses:
            return 0, 0

        logger.warning(
            "Preloading pool state for %d route-eligible pools (max hops=%d) over HTTP before opening WebSockets",
            len(addresses),
            self.route_graph_max_depth,
        )
        fetch_started = time.monotonic()
        try:
            accounts = await asyncio.to_thread(
                self.onchain_discovery.get_multiple_accounts,
                addresses,
                progress_label="startup-cycle-pools",
            )
        except Exception as exc:
            logger.warning("Could not preload cycle-pool state over HTTP: %s", exc)
            return 0, len(addresses)
        logger.warning(
            "Received %d/%d cycle-pool account records over HTTP in %.1fs; decoding",
            len(accounts),
            len(addresses),
            time.monotonic() - fetch_started,
        )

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

        logger.warning(
            "Decoded pool state for %d/%d cycle pools; applying startup snapshot",
            len(decoded_states),
            len(addresses),
        )

        install_started = time.monotonic()
        logger.warning("Installing %d decoded pool states in monitor cache", len(decoded_states))
        # Install the complete pool-state snapshot in one batch, then derive
        # the auxiliary account addresses once before starting any shard.
        with self._state_lock:
            self._account_data_addresses.update(accounts)
            self._account_empty_addresses.difference_update(accounts)
            self._account_empty_addresses.update(set(addresses) - set(accounts))
            for address, account in accounts.items():
                self._account_raw_data[address] = (
                    account.data,
                    self.onchain_discovery.last_account_slots.get(
                        address, self.onchain_discovery.last_multiple_accounts_slot
                    ),
                    _utc_now(),
                )
            for pool_address, (state, slot) in decoded_states.items():
                self._set_pool_state(pool_address, state)
                self._pool_state_updated_at[pool_address] = _utc_now()
                self._pool_program_owners[pool_address] = SOLANA_DEX_PROGRAMS[state.dex_id][0]
                if slot is not None:
                    self._pool_slots[pool_address] = slot
                    self._pool_state_slots[pool_address] = slot
        logger.warning(
            "Installed decoded pool states in %.1fs; rebuilding account subscriptions",
            time.monotonic() - install_started,
        )
        descriptor_started = time.monotonic()
        self._refresh_account_descriptors()
        account_target_count = len(self._account_descriptors_snapshot())
        logger.warning(
            "Built %d account subscriptions for %d selected pools in %.1fs; applying startup snapshot",
            account_target_count,
            len(self._listener_selected_pool_addresses),
            time.monotonic() - descriptor_started,
        )

        # Apply the snapshot through the normal state path so prices, fees,
        # and dashboard rows are initialized just as they are for live updates.
        apply_started = time.monotonic()
        self._defer_account_descriptor_refresh = True
        try:
            for index, (pool_address, (state, slot)) in enumerate(decoded_states.items(), start=1):
                if index == 1 or index % 500 == 0 or index == len(decoded_states):
                    logger.warning(
                        "Applying startup pool state: %d/%d dex=%s pool=%s",
                        index,
                        len(decoded_states),
                        state.dex_id,
                        pool_address[:10],
                    )
                pool_apply_started = time.monotonic()
                self._apply_pool_state(pool_address, state, slot, source="startup-http")
                if index == 1 or index % 500 == 0 or index == len(decoded_states):
                    logger.warning(
                        "Applied startup pool state: %d/%d pool_elapsed=%.1fs total_elapsed=%.1fs",
                        index,
                        len(decoded_states),
                        time.monotonic() - pool_apply_started,
                        time.monotonic() - apply_started,
                    )
        finally:
            self._defer_account_descriptor_refresh = False
        self._refresh_account_descriptors()
        self._refresh_account_descriptors()
        return len(decoded_states), len(addresses)

    async def _preload_selected_account_data(self) -> tuple[int, int, int]:
        """Seed selected auxiliary feeds with an HTTP snapshot before streaming."""
        if self.onchain_discovery is None:
            return 0, 0, len(self._account_descriptors)
        # GlobalConfig is required to build PumpSwap transactions. Keep it at
        # the head of the startup snapshot so it is guaranteed to be in the
        # first getMultipleAccounts request, even when feeds span many batches.
        addresses = tuple(
            address
            for address in (
                PUMPSWAP_GLOBAL_CONFIG,
                *self._account_roles.keys(),
            )
            if address in self._account_descriptors
            and address not in self._account_snapshot_seeded_addresses
        )
        addresses = tuple(dict.fromkeys(addresses))
        if not addresses:
            return 0, 0, 0
        fetch_started = time.monotonic()
        logger.warning(
            "Fetching startup account snapshot over HTTP: %d accounts",
            len(addresses),
        )
        try:
            accounts = await asyncio.to_thread(
                self.onchain_discovery.get_multiple_accounts,
                addresses,
                progress_label="startup-selected-accounts",
            )
        except Exception as exc:
            logger.warning("Could not preload selected account data over HTTP: %s", exc)
            return 0, 0, len(addresses)
        logger.warning(
            "Received %d/%d selected account records over HTTP in %.1fs; applying startup snapshot",
            len(accounts),
            len(addresses),
            time.monotonic() - fetch_started,
        )
        received = empty = 0
        apply_started = time.monotonic()
        has_wallet_token_accounts = any(
            self._account_roles.get(address, ("", ""))[0] == "wallet_token_account"
            for address in addresses
        )
        previous_defer = self._defer_account_descriptor_refresh
        self._defer_account_descriptor_refresh = True
        try:
            for index, address in enumerate(addresses, start=1):
                account = accounts.get(address)
                if account is None:
                    self._account_empty_addresses.add(address)
                    empty += 1
                else:
                    self._account_data_addresses.add(address)
                    self._account_empty_addresses.discard(address)
                    received += 1
                    payload = {
                        "owner": account.owner,
                        "lamports": account.lamports,
                        "data": [base64.b64encode(account.data).decode("ascii"), "base64"],
                    }
                    slot = self.onchain_discovery.last_account_slots.get(address, 0)
                    await self._account_update(address, slot, payload, refresh_routes=False)
                self._account_snapshot_seeded_addresses.add(address)
                if index == 1 or index % 500 == 0 or index == len(addresses):
                    logger.warning(
                        "Applied selected account snapshot: %d/%d in %.1fs",
                        index,
                        len(addresses),
                        time.monotonic() - apply_started,
                    )
        finally:
            self._defer_account_descriptor_refresh = previous_defer
        self._refresh_account_descriptors()
        if self._wallet_address:
            self._route_wallet_wsol_raw = sum(
                self._wallet_token_amounts.get(address, 0)
                for address, mint in self._wallet_token_accounts.items()
                if mint == WRAPPED_SOL_MINT
            )
        if has_wallet_token_accounts:
            self._refresh_route_opportunities(force_all=True)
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
            affected_pools = {
                pool_address
                for pool_address, state in self._pool_states_snapshot()
                if any(
                    self._mint_transfer_fee_configs.get(mint) is not None
                    for mint in (state.mint_a, state.mint_b)
                )
            }
            self._refresh_route_opportunities(affected_pools)

    def _resolve_damm_pool_fee(
        self, state: OnchainPoolState, observed_slot: int | None = None
    ) -> OnchainPoolState:
        """Set dashboard fee metadata from the active DAMM v2 fee schedule."""

        if state.pool_fee_numerator is None:
            return state if state.pool_fee_bps is None else replace(state, pool_fee_bps=None)
        point = (
            (observed_slot if observed_slot is not None else self._current_slot)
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
            return state if state.pool_fee_bps is None else replace(state, pool_fee_bps=None)
        fee_bps = numerator * 10_000 / 1_000_000_000
        return state if fee_bps == state.pool_fee_bps else replace(state, pool_fee_bps=fee_bps)

    def _set_pool_state(self, address: str, state: OnchainPoolState) -> None:
        """Store decoded pool state and keep the slot-fee index current."""
        self._pool_states[address] = state
        if state.dex_id == "meteora-damm-v2":
            self._damm_fee_pool_addresses.add(address)
        else:
            self._damm_fee_pool_addresses.discard(address)

    async def _slot_update(self, slot: int) -> None:
        if slot <= 0:
            return
        wallclock_second = int(time.time())
        with self._state_lock:
            if self._current_slot is not None and slot <= self._current_slot:
                return
            self._current_slot = slot
            self._current_slot_updated_at = _utc_now()
            damm_states_list = []
            has_wallclock_scheduled_fee = False
            for address in self._damm_fee_pool_addresses:
                state = self._pool_states.get(address)
                if state is None:
                    continue
                if (
                    state.pool_fee_numerator is None
                    or state.damm_base_fee_mode not in {0, 1, 3, 4}
                ):
                    continue
                if state.damm_activation_type == 0:
                    damm_states_list.append((address, state))
                else:
                    has_wallclock_scheduled_fee = True
                    if self._damm_fee_wallclock_refresh_second != wallclock_second:
                        damm_states_list.append((address, state))
            if has_wallclock_scheduled_fee:
                self._damm_fee_wallclock_refresh_second = wallclock_second
            damm_states = tuple(damm_states_list)

        # Fee schedule math can involve large integers. Do it without holding
        # the shared state lock so account updates and route snapshots can run.
        resolved_states = tuple(
            (address, state, self._resolve_damm_pool_fee(state, slot))
            for address, state in damm_states
        )
        updates: dict[str, tuple[float, str]] = {}
        with self._state_lock:
            # A newer slot or account update may have arrived while fees were
            # being resolved. Never let this older snapshot overwrite it.
            if self._current_slot != slot:
                return
            for address, previous, resolved in resolved_states:
                if self._pool_states.get(address) is not previous:
                    continue
                if resolved.pool_fee_bps == previous.pool_fee_bps:
                    continue
                self._set_pool_state(address, resolved)
                if resolved.pool_fee_bps is not None:
                    updates[address] = (
                        resolved.pool_fee_bps,
                        ONCHAIN_POOL_FEE_SOURCES["meteora-damm-v2"],
                    )

        self._apply_protocol_fee_updates(updates)

    async def _account_update(
        self, address: str, slot: int, data: object, received_at_ms: int | None = None,
        *, refresh_routes: bool = True,
    ) -> None:
        if isinstance(data, dict) and data:
            self._account_data_addresses.add(address)
            self._account_empty_addresses.discard(address)
            raw = self._raw_account_data(data)
            if raw is not None:
                with self._state_lock:
                    self._account_raw_data[address] = (raw, slot, _utc_now())
                    self._account_owners[address] = str(data.get("owner") or "")
        else:
            self._account_empty_addresses.add(address)
            with self._state_lock:
                self._account_raw_data.pop(address, None)
                self._account_owners.pop(address, None)
                self._wallet_token_amounts.pop(address, None)
        role = self._account_roles.get(address, ("unknown", ""))[0]
        if role == "wallet_token_account" and address not in self._account_raw_data:
            wallet_role = self._account_roles.get(address)
            if wallet_role and wallet_role[1] == WRAPPED_SOL_MINT:
                with self._state_lock:
                    self._route_wallet_wsol_raw = sum(
                        self._wallet_token_amounts.get(account, 0)
                        for account, mint in self._wallet_token_accounts.items()
                        if mint == WRAPPED_SOL_MINT
                    )
                if refresh_routes:
                    self._refresh_route_opportunities(force_all=True)
        started = time.perf_counter()
        try:
            await self._account_update_impl(
                address, slot, data, received_at_ms, refresh_routes=refresh_routes
            )
        finally:
            elapsed = (time.perf_counter() - started) * 1000.0
            self.stats.account_role_ms_total[role] = (
                self.stats.account_role_ms_total.get(role, 0.0) + elapsed
            )
            self.stats.account_role_count[role] = self.stats.account_role_count.get(role, 0) + 1

    async def _account_update_impl(
        self, address: str, slot: int, data: object, received_at_ms: int | None = None,
        *, refresh_routes: bool = True,
    ) -> None:
        if slot > 0:
            with self._state_lock:
                self._current_slot = max(self._current_slot or 0, slot)
                self._current_slot_updated_at = _utc_now()
        role = self._account_roles.get(address)
        if role is None:
            return
        kind, key = role
        if kind == "wallet_token_account":
            raw = self._raw_account_data(data)
            if self._account_owners.get(address) != self._mint_programs.get(key):
                return
            amount = _u64(raw, 64) if raw is not None and len(raw) >= 72 else None
            if amount is not None:
                with self._state_lock:
                    self._wallet_token_amounts[address] = amount
                    if key == WRAPPED_SOL_MINT:
                        self._route_wallet_wsol_raw = sum(
                            self._wallet_token_amounts.get(account, 0)
                            for account, mint in self._wallet_token_accounts.items()
                            if mint == WRAPPED_SOL_MINT
                        )
                if refresh_routes:
                    self._refresh_route_opportunities(force_all=True)
            return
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
                self._refresh_route_opportunities({key})
                return
            self._tick_arrays[address] = decoded
            self._tick_array_slots[address] = slot
            self._tick_array_updated_at[address] = _utc_now()
            self._refresh_route_opportunities({key})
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
                creator_rate = None
                if raw is not None and account_owner == SOLANA_DEX_PROGRAM_OWNERS.get(state.dex_id):
                    if state.dex_id == "raydium-cpmm":
                        fee_rates = _decode_raydium_cpmm_fee_rates(raw)
                        if fee_rates is not None:
                            rate, creator_rate = fee_rates
                    elif state.dex_id == "pancakeswap-clmm":
                        config = _decode_pancakeswap_clmm_amm_config(raw)
                        if config is not None and config.tick_spacing == state.tick_spacing:
                            rate = config.trade_fee_rate
                    else:
                        rate = _decode_raydium_clmm_fee_rate(raw)
                updated_state = replace(
                    state,
                    fee_rate_numerator=rate,
                    creator_fee_rate_numerator=(
                        creator_rate
                        if state.dex_id == "raydium-cpmm"
                        else state.creator_fee_rate_numerator
                    ),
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
                self._set_pool_state(pool_address, updated_state)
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
            self._refresh_route_opportunities(matching_states)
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
                self._meteora_bin_array_indices_by_pool[key].add(decoded.index)
            # The account handler publishes the pool row below.
            self._refresh_pool_liquidity_observation(key, publish=False)
            self._refresh_route_opportunities({key})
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
            self._refresh_route_opportunities({key})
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
            self._refresh_route_opportunities({key})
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
                        self._refresh_route_opportunities({key})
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
                    for market in self._markets_for_pool_snapshot(pool_address):
                        self._set_market(
                            market.market_id,
                            DexMarketSnapshot(
                                **{
                                    **market.__dict__,
                                    "pool_fee_bps": None,
                                    "pool_fee_source": None,
                                }
                            ),
                        )
            self._refresh_route_opportunities(
                pool_address for pool_address, _state in affected
            )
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
                    self._set_pool_state(key, replace(
                        pool_state,
                        pool_fee_bps=None,
                        pool_fee_numerator=None,
                        dbc_config_state=None,
                    ))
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
            fee_pools = {
                pool_address
                for pool_address, state in self._pool_states_snapshot()
                if state.dex_id in {"pumpswap", "pump-fun"}
            }
            self._refresh_route_opportunities(fee_pools)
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
                old_owner = self._mint_programs.get(key)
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
                affected_pools = {
                    pool_address
                    for pool_address, state in states.items()
                    if key in {state.mint_a, state.mint_b}
                }
                self._refresh_route_opportunities(affected_pools)
            if owner and owner != old_owner and self._wallet_address:
                self._refresh_account_descriptors()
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
            self._refresh_route_opportunities({key})
            self._publish_pool_markets(key, "account", received_at_ms)

    def _merge(
        self, snapshots: Iterable[DexMarketSnapshot], *, persist: bool = True
    ) -> None:
        with self._state_lock, self._merge_lock:
            self._merge_locked(snapshots, persist=persist)

    def _market_items_snapshot(self) -> tuple[tuple[str, DexMarketSnapshot], ...]:
        with self._state_lock:
            return tuple(self.markets.items())

    def _set_market(self, market_id: str, market: DexMarketSnapshot) -> None:
        """Store a market and keep pool indexes and topology version in sync."""
        with self._state_lock:
            previous = self.markets.get(market_id)
            if previous is None:
                self._market_ids_by_pool[market.pool_address].append(market_id)
                self._catalog_topology_version += 1
            else:
                previous_topology = (
                    previous.pool_address,
                    previous.base_mint,
                    previous.quote_mint,
                    previous.dex_id,
                )
                new_topology = (
                    market.pool_address,
                    market.base_mint,
                    market.quote_mint,
                    market.dex_id,
                )
                if previous_topology != new_topology:
                    self._catalog_topology_version += 1
                    old_ids = self._market_ids_by_pool.get(previous.pool_address, [])
                    if market_id in old_ids and previous.pool_address != market.pool_address:
                        old_ids.remove(market_id)
                        if not old_ids:
                            self._market_ids_by_pool.pop(previous.pool_address, None)
                        self._market_ids_by_pool[market.pool_address].append(market_id)
            self.markets[market_id] = market

    def _delete_market(self, market_id: str) -> None:
        with self._state_lock:
            previous = self.markets.pop(market_id, None)
            if previous is None:
                return
            ids = self._market_ids_by_pool.get(previous.pool_address, [])
            if market_id in ids:
                ids.remove(market_id)
                if not ids:
                    self._market_ids_by_pool.pop(previous.pool_address, None)
            self._catalog_topology_version += 1

    def _markets_for_pool_snapshot(
        self, pool_address: str
    ) -> tuple[DexMarketSnapshot, ...]:
        with self._state_lock:
            return tuple(
                self.markets[market_id]
                for market_id in self._market_ids_by_pool.get(pool_address, ())
                if market_id in self.markets
            )

    def _markets_for_pools_snapshot(
        self, pool_addresses: Iterable[str]
    ) -> tuple[DexMarketSnapshot, ...]:
        with self._state_lock:
            return tuple(
                self.markets[market_id]
                for pool_address in pool_addresses
                for market_id in self._market_ids_by_pool.get(pool_address, ())
                if market_id in self.markets
            )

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

    def transaction_context_snapshot(
        self, pool_addresses: Iterable[str]
    ) -> dict[str, Any]:
        """Return quote pools and confirmed account bytes needed by swap builders."""
        requested = set(pool_addresses)
        with self._state_lock:
            states = {
                address: self._pool_states[address]
                for address in requested
                if address in self._pool_states
            }
            account_addresses = {
                address
                for address, (_role, pool_address) in self._account_roles.items()
                if pool_address in requested
            } | requested
            if any(
                self._pool_states.get(pool, None) is not None
                and self._pool_states[pool].dex_id == "pumpswap"
                for pool in requested
            ):
                account_addresses.update(
                    address
                    for address, (role, _pool) in self._account_roles.items()
                    if role in {"fee_config", "pump_global_config"}
                )
            accounts = {
                address: {
                    "data": raw,
                    "slot": slot,
                    "observed_at": observed_at.isoformat(),
                    "role": self._account_roles.get(address, ("pool_state", address))[0],
                    "owner": self._account_owners.get(address, ""),
                }
                for address in account_addresses
                if (account := self._account_raw_data.get(address)) is not None
                for raw, slot, observed_at in (account,)
            }
            missing_accounts = sorted(
                address
                for address in account_addresses
                if address not in self._account_raw_data
            )
            arrays = {
                pool: tuple(
                    {
                        "address": address,
                        "index": array.index,
                        "data": array.raw_data,
                        "slot": array.slot,
                    }
                    for (array_pool, _), array in self._meteora_bin_arrays.items()
                    if array_pool == pool
                )
                for pool in requested
            }
            tick_arrays = {
                pool: tuple(
                    {
                        "address": address,
                        "start_index": start_index,
                        "data": raw[0],
                        "slot": raw[1],
                    }
                    for address, (array_pool, start_index) in self._tick_array_expected_starts.items()
                    if array_pool == pool
                    and (raw := self._account_raw_data.get(address)) is not None
                )
                for pool in requested
            }
            meteora_bitmaps = {
                pool: {
                    "address": address,
                    "data": self._account_raw_data[address][0],
                }
                for address, (role, pool) in self._account_roles.items()
                if role == "dlmm_bitmap" and pool in requested
                and address in self._account_raw_data
            }
            pump_global = self._account_raw_data.get(PUMPSWAP_GLOBAL_CONFIG)
            v4_market_data = {
                pool: {
                    "data": self._account_raw_data[state.market][0],
                    "owner": self._account_owners.get(state.market, ""),
                }
                for pool, state in states.items()
                if state.dex_id == "raydium-amm-v4" and state.market
                and state.market in self._account_raw_data
            }
            raydium_bitmap_extensions = {
                pool: address
                for address, (role, pool) in self._account_roles.items()
                if role == "raydium_bitmap_extension" and pool in requested
                and address in self._account_raw_data
            }
            token_mints = {
                mint
                for state in states.values()
                for mint in (state.mint_a, state.mint_b)
                if mint
            }
            return {
                "pool_states": states,
                "accounts": accounts,
                "meteora_bin_arrays": arrays,
                "raydium_tick_arrays": tick_arrays,
                "meteora_bitmap_extensions": meteora_bitmaps,
                "raydium_v4_market_data": v4_market_data,
                "raydium_tick_array_bitmap_extensions": raydium_bitmap_extensions,
                "wallet_token_accounts": {
                    address: {
                        "mint": mint,
                        "amount_raw": self._wallet_token_amounts.get(address, 0),
                        "data": (self._account_raw_data[address][0]
                                 if address in self._account_raw_data else None),
                        "owner": self._account_owners.get(address, ""),
                    }
                    for address, mint in self._wallet_token_accounts.items()
                },
                "route_aux_token_accounts": {
                    address: {
                        "mint": mint,
                        "data": (self._account_raw_data[address][0]
                                 if address in self._account_raw_data else None),
                        "owner": self._account_owners.get(address, ""),
                    }
                    for address, mint in self._route_aux_token_accounts.items()
                },
                "pump_global_config_data": pump_global[0] if pump_global else None,
                "token_programs_by_mint": {
                    mint: self._mint_programs[mint]
                    for mint in token_mints
                    if mint in self._mint_programs
                },
                "missing_pool_addresses": sorted(requested - states.keys()),
                "missing_accounts": missing_accounts,
            }

    def profitable_route_transaction_context(
        self,
        route_id: str,
        *,
        require_profitable: bool = True,
        input_amount_raw: int | None = None,
    ) -> dict[str, Any]:
        """Resolve a current dashboard route and its live transaction accounts."""
        with self._state_lock:
            opportunity = next(
                (
                    dict(row)
                    for row in self._route_opportunities
                    if row.get("route_id") == route_id
                ),
                None,
            )
        if opportunity is None:
            raise ValueError(f"route {route_id!r} is not a current opportunity")
        if require_profitable and (
            opportunity.get("profit_raw") is None or int(opportunity["profit_raw"]) <= 0
        ):
            raise ValueError(f"route {route_id!r} is not currently profitable")
        pool_addresses = tuple(opportunity.get("pool_addresses") or ())
        if len(pool_addresses) < 2:
            raise ValueError(f"route {route_id!r} has no complete pool path")
        if not require_profitable and not opportunity.get("legs"):
            # Net fee scoring intentionally turns losing routes into a no-trade
            # row with no executable legs. For an explicit simulation request,
            # reuse the best live gross quote so transaction construction can
            # still be exercised without treating the route as an opportunity.
            candidates = opportunity.get("_gross_candidate_quotes") or ()
            if candidates:
                now = _utc_now()
                registry = DexPoolRegistry()
                for market in self._executable_pool_markets(now):
                    if market.metadata.address in pool_addresses:
                        registry.upsert(market)
                best_quote = max(
                    candidates,
                    key=lambda quote: (quote.amount_out - quote.amount_in, quote.amount_in),
                )
                try:
                    legs, _age = self._serialize_route_quote(best_quote, registry, now)
                except KeyError:
                    legs = []
                if legs:
                    opportunity["legs"] = legs
                    opportunity["amount_in_raw"] = best_quote.amount_in
                    opportunity["amount_out_raw"] = best_quote.amount_out
        if input_amount_raw is not None:
            input_amount_raw = int(input_amount_raw)
            if input_amount_raw <= 0:
                raise ValueError("route input amount must be positive")
            now = _utc_now()
            route_markets = {
                market.metadata.address: market
                for market in self._executable_pool_markets(now)
                if market.metadata.address in pool_addresses
            }
            missing_markets = sorted(set(pool_addresses) - route_markets.keys())
            if missing_markets:
                raise ValueError(
                    "route pools are not all live and quoteable: "
                    + ", ".join(missing_markets)
                )
            maximum_input_raw = int(opportunity.get("maximum_input_raw") or 0)
            if maximum_input_raw <= 0 or input_amount_raw > maximum_input_raw:
                raise ValueError(
                    f"input exceeds this route's current quoteable maximum "
                    f"({maximum_input_raw} raw units)"
                )
            registry = DexPoolRegistry()
            for address in pool_addresses:
                registry.upsert(route_markets[address])
            route = SwapRoute(
                str(opportunity.get("start_mint") or ""),
                str(opportunity.get("end_mint") or ""),
                tuple(pool_addresses),
            )
            quote = RouteEvaluator(
                registry,
                max_state_age=pd.Timedelta(days=3650),
                max_slot_skew=None,
            ).quote(route, input_amount_raw, now=now)
            legs, freshness_seconds = self._serialize_route_quote(quote, registry, now)
            input_decimals = registry.get(pool_addresses[0]).metadata.token(
                route.start_mint
            ).decimals
            output_decimals = registry.get(pool_addresses[-1]).metadata.token(
                route.end_mint
            ).decimals
            opportunity.update(
                {
                    "amount_in_raw": quote.amount_in,
                    "amount_out_raw": quote.amount_out,
                    "profit_raw": quote.gross_profit,
                    "amount_in": quote.amount_in / 10**input_decimals,
                    "amount_out": quote.amount_out / 10**output_decimals,
                    "profit": quote.gross_profit / 10**input_decimals,
                    "best_size_raw": quote.amount_in,
                    "best_size": quote.amount_in / 10**input_decimals,
                    "return_bps": quote.net_return_bps,
                    "legs": legs,
                    "freshness_seconds": freshness_seconds,
                }
            )
        return {
            "opportunity": opportunity,
            **self.transaction_context_snapshot(pool_addresses),
        }

    def _route_transaction_materials(
        self,
        route_id: str,
        *,
        payer: str,
        slippage_bps: int,
        require_profitable: bool,
        input_amount_raw: int | None,
        builders: Iterable[Any] | None = None,
        minimum_net_profit_lamports: int | None = None,
        require_network_fee_estimate: bool = False,
        opportunity_snapshot: Mapping[str, Any] | None = None,
        transaction_context_snapshot: Mapping[str, Any] | None = None,
        profit_floor_only: bool = False,
        max_account_rent_lamports: int | None = None,
        reserve_account_rent: Callable[[int], None] | None = None,
        use_existing_wsol_balance: bool = False,
        track_created_route_accounts: bool = False,
    ) -> tuple[dict[str, Any], SolanaRpcClient, tuple[Any, ...], str | None]:
        from solders.pubkey import Pubkey
        from .solana_transactions import (
            PumpSwapV2Builder,
            RaydiumCpmmBuilder,
            RaydiumClmmBuilder,
            MeteoraDlmmBuilder,
            MeteoraDammV2Builder,
            MeteoraDynamicBondingCurveBuilder,
            RouteInstructionBuilder,
            SwapInstruction,
            build_route_instructions,
        )

        materials_started = time.perf_counter()
        if opportunity_snapshot is None:
            context = self.profitable_route_transaction_context(
                route_id,
                require_profitable=require_profitable,
                input_amount_raw=input_amount_raw,
            )
        else:
            opportunity = dict(opportunity_snapshot)
            pool_addresses = tuple(opportunity.get("pool_addresses") or ())
            if opportunity.get("route_id") != route_id or len(pool_addresses) < 2:
                raise ValueError("provided opportunity snapshot does not match the route")
            context = {
                "opportunity": opportunity,
                **(
                    dict(transaction_context_snapshot)
                    if transaction_context_snapshot is not None
                    else self.transaction_context_snapshot(pool_addresses)
                ),
            }
        context_ms = (time.perf_counter() - materials_started) * 1000.0
        minimum_final_output_raw = None
        if minimum_net_profit_lamports is not None:
            minimum_net_profit_lamports = int(minimum_net_profit_lamports)
            if minimum_net_profit_lamports < 0:
                raise ValueError("minimum net profit cannot be negative")
            opportunity = context["opportunity"]
            network_fee_lamports = opportunity.get("network_fee_lamports")
            if require_network_fee_estimate and network_fee_lamports is None:
                raise ValueError("route has no current network-fee estimate")
            estimated_network_fee_lamports = _route_network_fee_reserve_lamports(opportunity)
            amount_in_raw = int(opportunity["amount_in_raw"])
            amount_out_raw = int(opportunity["amount_out_raw"])
            estimated_net_profit_lamports = (
                amount_out_raw - amount_in_raw - estimated_network_fee_lamports
            )
            if estimated_net_profit_lamports < minimum_net_profit_lamports:
                raise ValueError(
                    "current route quote does not meet the minimum net profit "
                    f"({estimated_net_profit_lamports} < {minimum_net_profit_lamports} lamports)"
                )
            minimum_final_output_raw = (
                amount_in_raw + 1
                if profit_floor_only
                else amount_in_raw
                + estimated_network_fee_lamports
                + minimum_net_profit_lamports
            )
            if minimum_final_output_raw > amount_out_raw:
                raise ValueError("minimum net profit exceeds the current quoted route output")
        protocol_builders = (
            tuple(builders)
            if builders is not None
            else (
                PumpSwapV2Builder(),
                # RaydiumCpmmBuilder dispatches CP-Swap, AMM v4, and LaunchLab
                # pools, which share the same raydium/cpmm registry key.
                RaydiumCpmmBuilder(),
                RaydiumClmmBuilder(),
                MeteoraDlmmBuilder(),
                MeteoraDammV2Builder(),
                MeteoraDynamicBondingCurveBuilder(),
            )
        )
        rpc_url = solana_transaction_rpc_url()
        rpc = SolanaRpcClient(rpc_url)
        for pool, state in context["pool_states"].items():
            if state.dex_id == "raydium-amm-v4" and state.market:
                if pool not in context.get("raydium_v4_market_data", {}):
                    with self._state_lock:
                        market_subscribed = state.market in self._account_descriptors
                    if not market_subscribed:
                        # Market addresses can become available after the pool's
                        # initial state was decoded. Repair the live descriptor
                        # plan immediately so a later queued attempt can use it.
                        self._refresh_account_descriptors()
                        with self._state_lock:
                            market_subscribed = state.market in self._account_descriptors
                    with self._state_lock:
                        market_empty = state.market in self._account_empty_addresses
                        market_received = state.market in self._account_data_addresses
                    if not market_subscribed:
                        status = "market account could not be added to the listener subscription set"
                    elif market_empty:
                        status = "RPC reported the subscribed market account as missing or empty"
                    elif market_received:
                        status = "listener received the market account but did not retain decodable bytes"
                    else:
                        status = "subscription exists but no market account data has arrived"
                    raise ValueError(
                        f"Raydium AMM v4 market account {state.market} for pool {pool} is unavailable: {status}"
                    )
        route_executor_program_id = solana_route_executor_program_id()
        existing_wsol_balance_raw = None
        additional_wsol_sources: tuple[tuple[str, int], ...] = ()
        opportunity_legs = context["opportunity"].get("legs") or ()
        first_leg = opportunity_legs[0] if opportunity_legs else {}
        if (
            use_existing_wsol_balance
            and first_leg.get("token_in") == WRAPPED_SOL_MINT
        ):
            wsol_token_program = (context.get("token_programs_by_mint") or {}).get(
                WRAPPED_SOL_MINT
            )
            if not wsol_token_program:
                raise ValueError("wSOL token program is unavailable for balance lookup")
            associated_token_program = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
            wsol_ata, _ = Pubkey.find_program_address(
                [
                    bytes(Pubkey.from_string(payer)),
                    bytes(Pubkey.from_string(wsol_token_program)),
                    bytes(Pubkey.from_string(WRAPPED_SOL_MINT)),
                ],
                Pubkey.from_string(associated_token_program),
            )
            wallet_accounts = context.get("wallet_token_accounts") or {}
            associated_wsol_address = str(wsol_ata)
            associated_wsol = wallet_accounts.get(associated_wsol_address)
            if associated_wsol is None:
                raise ValueError("wSOL associated token account was not pre-subscribed")
            if associated_wsol.get("data") and associated_wsol.get("owner") != wsol_token_program:
                raise ValueError("cached wSOL associated token account has an unexpected token program owner")
            existing_wsol_balance_raw = int(associated_wsol.get("amount_raw") or 0)
            other_wsol_sources = []
            for address, account in wallet_accounts.items():
                if account.get("mint") != WRAPPED_SOL_MINT:
                    continue
                if account.get("data") and account.get("owner") != wsol_token_program:
                    raise ValueError(f"cached wSOL token account {address} has an unexpected token program owner")
                amount_raw = int(account.get("amount_raw") or 0)
                if address == associated_wsol_address:
                    existing_wsol_balance_raw = amount_raw
                elif amount_raw > 0:
                    other_wsol_sources.append((address, amount_raw))
            additional_wsol_sources = tuple(other_wsol_sources)
        instruction_build_started = time.perf_counter()
        instructions = build_route_instructions(
            context["opportunity"],
            payer=payer,
            builder=RouteInstructionBuilder(protocol_builders),
            transaction_context=context,
            slippage_bps=slippage_bps,
            require_profitable=require_profitable,
            route_executor_program_id=route_executor_program_id,
            minimum_final_output_raw=minimum_final_output_raw,
            profit_floor_only=profit_floor_only,
            existing_wsol_balance_raw=existing_wsol_balance_raw,
            additional_wsol_sources=additional_wsol_sources,
        )
        logger.warning(
            "Route transaction material timings: route=%s context_ms=%.1f instruction_build_ms=%.1f instructions=%d",
            route_id,
            context_ms,
            (time.perf_counter() - instruction_build_started) * 1000.0,
            len(instructions),
        )
        account_rent_lamports = 0
        if max_account_rent_lamports is not None or track_created_route_accounts:
            associated_token_program = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
            route_ata_mints = {
                instruction.accounts[1].pubkey: instruction.accounts[3].pubkey
                for instruction in instructions
                if instruction.program_id == associated_token_program
                and instruction.label in {
                    "create_associated_token_account_idempotent",
                    "create_pumpswap_buyback_fee_ata",
                }
                and len(instruction.accounts) > 3
            }
            route_user_ata_mints = {
                instruction.accounts[1].pubkey: instruction.accounts[3].pubkey
                for instruction in instructions
                if instruction.program_id == associated_token_program
                and instruction.label == "create_associated_token_account_idempotent"
                and len(instruction.accounts) > 3
            }
            required_accounts = tuple(dict.fromkeys(
                instruction.accounts[1].pubkey
                for instruction in instructions
                if instruction.program_id == associated_token_program
                and instruction.label
                in {
                    "create_associated_token_account_idempotent",
                    "create_pumpswap_buyback_fee_ata",
                }
                and len(instruction.accounts) > 1
            ))
            if required_accounts:
                cached_wallet_accounts = context.get("wallet_token_accounts") or {}
                cached_aux_accounts = context.get("route_aux_token_accounts") or {}
                for address in required_accounts:
                    cached_account = (
                        cached_wallet_accounts.get(address)
                        or cached_aux_accounts.get(address)
                    )
                    if cached_account is None:
                        # An ATA created by this transaction may not exist yet,
                        # so it cannot appear in the subscription snapshot. Its
                        # mint is known from the idempotent ATA instruction; let
                        # the rent check below account for its creation.
                        mint = route_ata_mints.get(address)
                        if mint is None:
                            raise ValueError(
                                f"required token account {address} was not pre-subscribed"
                            )
                        continue
                    mint = route_ata_mints.get(address) or cached_account.get("mint")
                    expected_owner = (context.get("token_programs_by_mint") or {}).get(mint)
                    if cached_account.get("data") and expected_owner and cached_account.get("owner") != expected_owner:
                        raise ValueError(
                            f"cached wallet token account {address} has an unexpected token program owner"
                        )
                missing_accounts = [
                    address
                    for address in required_accounts
                    if not (cached_wallet_accounts.get(address)
                            or cached_aux_accounts.get(address)
                            or {}).get("data")
                ]
                route_mints = {
                    str(mint)
                    for leg in (context["opportunity"].get("legs") or ())
                    for mint in (leg.get("token_in"), leg.get("token_out"))
                    if mint and mint != WRAPPED_SOL_MINT
                }
                context["route_token_accounts_to_close"] = tuple(
                    {
                        "address": address,
                        "mint": mint,
                        "token_program": (context.get("token_programs_by_mint") or {}).get(mint),
                    }
                    for address, mint in route_user_ata_mints.items()
                    if mint in route_mints
                )
                if missing_accounts and max_account_rent_lamports is not None:
                    rent_per_account = rpc.cached_minimum_balance_for_rent_exemption(165)
                    account_rent_lamports = rent_per_account * len(missing_accounts)
                    if account_rent_lamports > max_account_rent_lamports:
                        raise ValueError(
                            "automatic route requires "
                            f"{account_rent_lamports} lamports of token-account rent, above "
                            f"the per-trade limit of {max_account_rent_lamports}"
                        )
                    opportunity = context["opportunity"]
                    if reserve_account_rent is not None:
                        reserve_account_rent(account_rent_lamports)
                    context["account_rent_lamports"] = account_rent_lamports
                    instructions = build_route_instructions(
                        context["opportunity"],
                        payer=payer,
                        builder=RouteInstructionBuilder(protocol_builders),
                        transaction_context=context,
                        slippage_bps=slippage_bps,
                        require_profitable=require_profitable,
                        route_executor_program_id=route_executor_program_id,
                        minimum_final_output_raw=minimum_final_output_raw,
                        existing_wsol_balance_raw=existing_wsol_balance_raw,
                        additional_wsol_sources=additional_wsol_sources,
                    )
        priority_micro_lamports_per_cu = max(
            0,
            int(context["opportunity"].get("priority_fee_micro_lamports_per_cu") or 0),
        )
        if priority_micro_lamports_per_cu:
            compute_budget_program = "ComputeBudget111111111111111111111111111111"
            price_instruction = SwapInstruction(
                compute_budget_program,
                (),
                b"\x03" + priority_micro_lamports_per_cu.to_bytes(8, "little"),
                "set_compute_unit_price",
            )
            instructions = list(instructions)
            limit_index = next(
                (
                    index
                    for index, instruction in enumerate(instructions)
                    if instruction.program_id == compute_budget_program
                    and instruction.data[:1] == b"\x02"
                ),
                None,
            )
            if limit_index is None:
                raise ValueError("route transaction is missing its compute-unit limit instruction")
            instructions.insert(limit_index + 1, price_instruction)
            instructions = tuple(instructions)
        context.setdefault("account_rent_lamports", account_rent_lamports)
        return context, rpc, instructions, route_executor_program_id

    def simulate_route_transaction(
        self,
        route_id: str,
        *,
        builders: Iterable[Any] | None = None,
        payer: str | None = None,
        slippage_bps: int = 50,
        require_profitable: bool = True,
        input_amount_raw: int | None = None,
        opportunity_snapshot: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Simulate one current quoted route through the configured Solana RPC."""
        from .solana_transactions import DEFAULT_SIMULATION_PAYER

        payer = payer or DEFAULT_SIMULATION_PAYER
        simulation_started = time.perf_counter()
        materials_started = simulation_started
        context, rpc, instructions, route_executor_program_id = (
            self._route_transaction_materials(
                route_id,
                payer=payer,
                slippage_bps=slippage_bps,
                require_profitable=require_profitable,
                input_amount_raw=input_amount_raw,
                builders=builders,
                opportunity_snapshot=opportunity_snapshot,
            )
        )
        materials_elapsed_ms = (time.perf_counter() - materials_started) * 1000.0
        rpc_started = time.perf_counter()
        result = rpc.simulate_instructions(payer, instructions)
        rpc_elapsed_ms = (time.perf_counter() - rpc_started) * 1000.0
        result["instructionLabels"] = [instruction.label for instruction in instructions]
        result["timingsMs"] = {
            "transactionMaterials": round(materials_elapsed_ms, 1),
            "simulationRpc": round(rpc_elapsed_ms, 1),
            "total": round((time.perf_counter() - simulation_started) * 1000.0, 1),
        }
        result["routeExecutionMode"] = (
            "dynamic_cpi_router"
            if route_executor_program_id
            and len(context["opportunity"].get("legs") or ()) > 1
            else "direct_pool_instructions"
        )
        opportunity = context["opportunity"]
        result.update(
            {
                "startMint": opportunity.get("start_mint"),
                "endMint": opportunity.get("end_mint"),
                "amountInRaw": opportunity.get("amount_in_raw"),
                "amountOutRaw": opportunity.get("amount_out_raw"),
                "legs": [
                    {
                        "pool_address": leg.get("pool_address"),
                        "dex_id": leg.get("dex_id"),
                        "kind": leg.get("kind"),
                    }
                    for leg in opportunity.get("legs") or ()
                ],
            }
        )
        return {"route_id": route_id, **result}

    @staticmethod
    def _close_empty_route_token_accounts(
        rpc: SolanaRpcClient,
        payer_keypair: Any,
        accounts: Iterable[Mapping[str, Any]],
    ) -> dict[str, Any]:
        """Close zero-balance intermediate route ATAs and return their rent."""
        from .solana_transactions import (
            AccountMeta,
            SwapInstruction,
            compile_signed_transaction,
        )
        from solders.pubkey import Pubkey

        candidates = tuple(accounts)
        if not candidates:
            return {
                "closed_route_accounts": (),
                "skipped_route_account_count": 0,
                "rent_reclaimed_lamports": 0,
                "cleanup_signature": None,
            }

        payer = str(payer_keypair.pubkey())
        rows = rpc.get_multiple_accounts(
            tuple(str(item["address"]) for item in candidates)
        ).accounts
        instructions = []
        closable = []
        reclaimed_lamports = 0
        payer_bytes = bytes(Pubkey.from_string(payer))
        for item, account in zip(candidates, rows):
            token_program = str(item.get("token_program") or "")
            if (
                account is None
                or account.owner != token_program
                or len(account.data) < 165
                or account.data[0:32] != bytes(Pubkey.from_string(str(item["mint"])))
                or account.data[32:64] != payer_bytes
                or token_account_amount(account) != 0
            ):
                continue
            address = str(item["address"])
            instructions.append(
                SwapInstruction(
                    token_program,
                    (
                        AccountMeta(address, False, True),
                        AccountMeta(payer, False, True),
                        AccountMeta(payer, True, False),
                    ),
                    b"\x09",
                    "close_empty_route_token_account",
                )
            )
            closable.append(address)
            reclaimed_lamports += int(account.lamports)

        if not instructions:
            return {
                "closed_route_accounts": (),
                "skipped_route_account_count": len(candidates),
                "rent_reclaimed_lamports": 0,
                "cleanup_signature": None,
            }

        simulation = rpc.simulate_instructions(payer, instructions, commitment="confirmed")
        if simulation.get("err") is not None:
            raise ValueError(f"route account cleanup preflight failed: {simulation['err']}")
        units = int(simulation.get("unitsConsumed") or 0)
        if units <= 0:
            raise ValueError("route account cleanup returned no compute-unit measurement")
        compute_unit_limit = min(1_400_000, (units * 110 + 99) // 100)
        recent_blockhash, last_valid_block_height = rpc.latest_blockhash(
            commitment="confirmed"
        )
        serialized, expected_signature = compile_signed_transaction(
            payer_keypair,
            recent_blockhash,
            instructions,
            compute_unit_limit=compute_unit_limit,
        )
        signed_preflight = rpc.simulate_transaction(
            serialized,
            sig_verify=True,
            replace_recent_blockhash=False,
            commitment="confirmed",
        )
        if signed_preflight.get("err") is not None:
            raise ValueError(
                f"signed route account cleanup preflight failed: {signed_preflight['err']}"
            )
        signature = rpc.send_transaction(serialized)
        if signature != expected_signature:
            raise RuntimeError(
                "RPC returned a different route account cleanup signature: "
                f"expected {expected_signature}, got {signature}"
            )
        confirmation = None
        for _ in range(40):
            status = rpc.signature_status(signature)
            if status is not None:
                if status.get("err") is not None:
                    raise RuntimeError(
                        f"route account cleanup {signature} landed with error: {status['err']}"
                    )
                confirmation = status.get("confirmationStatus")
                if confirmation in {"confirmed", "finalized"}:
                    break
            time.sleep(0.5)
        if confirmation not in {"confirmed", "finalized"}:
            raise TimeoutError(
                f"route account cleanup {signature} was not confirmed within 20s; "
                f"blockhash validity ended at block height {last_valid_block_height}"
            )
        return {
            "closed_route_accounts": tuple(closable),
            "skipped_route_account_count": len(candidates) - len(closable),
            "rent_reclaimed_lamports": reclaimed_lamports,
            "cleanup_signature": signature,
        }

    def execute_route_transaction(
        self,
        route_id: str,
        *,
        payer_keypair: Any,
        input_amount_raw: int,
        slippage_bps: int = 50,
        expected_minimum_output_raw: int | None = None,
        minimum_net_profit_lamports: int | None = None,
        require_network_fee_estimate: bool = False,
        max_account_rent_lamports: int | None = None,
        reserve_account_rent: Callable[[int], None] | None = None,
        abort_before_send: Callable[[], bool] | None = None,
        simulate_only: bool = False,
        opportunity_snapshot: Mapping[str, Any] | None = None,
        transaction_context_snapshot: Mapping[str, Any] | None = None,
        profit_floor_only: bool = False,
    ) -> dict[str, Any]:
        """Sign, simulate, submit, and confirm one route transaction."""
        from .solana_config import solana_cluster
        from .solana_transactions import compile_signed_transaction

        cluster = solana_cluster()
        if cluster not in {"devnet", "mainnet-beta"}:
            raise ValueError(f"route submission is unsupported on {cluster}")
        route_executor_program_id = solana_route_executor_program_id()
        if not route_executor_program_id:
            raise ValueError("a route executor program ID for the selected cluster is required")
        payer = str(payer_keypair.pubkey())
        preparation_started = time.perf_counter()
        context, rpc, instructions, _route_executor_program_id = (
            self._route_transaction_materials(
                route_id,
                payer=payer,
                slippage_bps=slippage_bps,
                require_profitable=False,
                input_amount_raw=input_amount_raw,
                minimum_net_profit_lamports=minimum_net_profit_lamports,
                require_network_fee_estimate=require_network_fee_estimate,
                opportunity_snapshot=opportunity_snapshot,
                transaction_context_snapshot=transaction_context_snapshot,
                profit_floor_only=profit_floor_only,
                max_account_rent_lamports=max_account_rent_lamports,
                reserve_account_rent=reserve_account_rent,
                use_existing_wsol_balance=True,
                track_created_route_accounts=True,
            )
        )
        preparation_elapsed_ms = (time.perf_counter() - preparation_started) * 1000.0
        pre_simulation_started = time.perf_counter()
        if _route_executor_program_id != route_executor_program_id:
            raise ValueError("route executor configuration changed during preparation")
        genesis_started = time.perf_counter()
        genesis_hash = rpc.cached_genesis_hash()
        genesis_check_elapsed_ms = (time.perf_counter() - genesis_started) * 1000.0
        expected_genesis_hash = (
            SOLANA_DEVNET_GENESIS_HASH if cluster == "devnet" else SOLANA_MAINNET_GENESIS_HASH
        )
        if genesis_hash != expected_genesis_hash:
            raise ValueError(
                f"configured Solana RPC does not match selected cluster {cluster} "
                f"(genesis hash {genesis_hash!r})"
            )
        opportunity = context["opportunity"]
        if (
            opportunity.get("start_mint") != WRAPPED_SOL_MINT
            or opportunity.get("end_mint") != WRAPPED_SOL_MINT
        ):
            raise ValueError("route submission currently supports wSOL-rooted cycles only")
        amount_out_raw = int(opportunity["amount_out_raw"])
        # The pre-submission profitability check may include network fees and
        # the configured profit target. Once submitted, those fees are paid
        # whether the atomic swap succeeds or fails, so only require the swap
        # to return more than its input amount.
        minimum_output_raw = (
            int(opportunity["amount_in_raw"]) + 1
            if profit_floor_only
            else amount_out_raw * (10_000 - slippage_bps) // 10_000
        )
        estimated_network_fee_lamports = _route_network_fee_reserve_lamports(opportunity)
        account_rent_lamports = int(context.get("account_rent_lamports") or 0)
        estimated_net_profit_lamports = (
            amount_out_raw
            - int(opportunity["amount_in_raw"])
            - estimated_network_fee_lamports
        )
        if minimum_net_profit_lamports is not None and not profit_floor_only:
            minimum_output_raw = max(
                minimum_output_raw,
                int(opportunity["amount_in_raw"])
                + estimated_network_fee_lamports
                + int(minimum_net_profit_lamports),
            )
        if minimum_output_raw <= 0:
            raise ValueError("quoted minimum output rounds down to zero")
        if minimum_output_raw > amount_out_raw:
            if profit_floor_only:
                raise ValueError("quoted route does not return more than its input amount")
            raise ValueError("quoted route cannot meet the minimum net profit after slippage")
        if (
            expected_minimum_output_raw is not None
            and minimum_output_raw < int(expected_minimum_output_raw)
        ):
            raise ValueError("route quote worsened below the previewed minimum output; preview again")

        def preflight_failure(stage: str, result: Mapping[str, Any]) -> ValueError:
            diagnostics_started = time.perf_counter()
            error = result.get("err")
            instruction_index = None
            if isinstance(error, Mapping):
                instruction_error = error.get("InstructionError")
                if isinstance(instruction_error, (list, tuple)) and instruction_error:
                    try:
                        instruction_index = int(instruction_error[0])
                    except (TypeError, ValueError):
                        pass
            instruction_detail = ""
            if instruction_index is not None:
                valid_index = 0 <= instruction_index < len(instructions)
                label = instructions[instruction_index].label if valid_index else "unknown"
                program_id = instructions[instruction_index].program_id if valid_index else "unknown"
                instruction_detail = (
                    f"; instruction={instruction_index} label={label} program={program_id}"
                )
            logs = result.get("logs")
            log_detail = ""
            if isinstance(logs, (list, tuple)) and logs:
                log_detail = "; logs=" + " | ".join(str(line) for line in logs[-12:])
                decoded_swap_details = []
                for line in logs:
                    if not str(line).startswith("Program log: ray_log: "):
                        continue
                    try:
                        raw = base64.b64decode(str(line).rsplit(" ", 1)[-1], validate=True)
                    except (ValueError, TypeError):
                        continue
                    # Raydium AMM v4 SwapBaseIn log: type, amount in, minimum
                    # out, direction, source balance, pool reserves, actual out.
                    if len(raw) == 57 and raw[0] == 3:
                        amount_in = int.from_bytes(raw[1:9], "little")
                        minimum_out = int.from_bytes(raw[9:17], "little")
                        actual_out = int.from_bytes(raw[49:57], "little")
                        decoded_swap_details.append(
                            f"raydium_swap_output_raw={actual_out} "
                            f"raydium_swap_minimum_raw={minimum_out} "
                            f"raydium_swap_input_raw={amount_in}"
                        )
                if decoded_swap_details:
                    log_detail += "; decoded_slippage=" + " | ".join(decoded_swap_details)
            leg_detail = ""
            if stage == "route simulation":
                diagnostic_legs = []
                legs = opportunity.get("legs") or ()
                pool_states = context.get("pool_states") or {}
                for index, leg in enumerate(legs):
                    pool_address = str(leg.get("pool_address") or "")
                    state = pool_states.get(pool_address)
                    quote_slot = leg.get("slot")
                    pool_slot = self._pool_state_slots.get(pool_address)
                    vault_slots = tuple(
                        (vault, self._vault_slots.get(vault))
                        for vault in (
                            getattr(state, "vault_a", None),
                            getattr(state, "vault_b", None),
                        )
                        if vault
                    )
                    amount_in = int(leg.get("amount_in_raw") or 0)
                    amount_out = int(leg.get("amount_out_raw") or 0)
                    minimum_out = (
                        minimum_output_raw
                        if index == len(legs) - 1
                        else 1 if profit_floor_only
                        else amount_out * (10_000 - slippage_bps) // 10_000
                    )
                    diagnostic_legs.append({
                        "index": index,
                        "pool": pool_address,
                        "dex": leg.get("dex_id"),
                        "kind": leg.get("kind"),
                        "token_in": leg.get("token_in"),
                        "token_out": leg.get("token_out"),
                        "quoted_in_raw": amount_in,
                        "quoted_out_raw": amount_out,
                        "minimum_out_raw": minimum_out,
                        "quote_slot": quote_slot,
                        "current_pool_slot": pool_slot,
                        "current_vault_slots": vault_slots,
                    })
                leg_detail = f"; route_amount_in_raw={opportunity.get('amount_in_raw')} route_amount_out_raw={opportunity.get('amount_out_raw')} minimum_final_out_raw={minimum_output_raw} legs={diagnostic_legs}"
            diagnostics_elapsed_ms = (time.perf_counter() - diagnostics_started) * 1000.0
            timing_detail = (
                f"; preparation_ms={preparation_elapsed_ms:.0f}"
                f"; pre_simulation_ms={pre_simulation_elapsed_ms:.0f}"
                f"; genesis_check_ms={genesis_check_elapsed_ms:.0f}"
                f"; blockhash_ms={blockhash_elapsed_ms:.0f}"
                f"; compile_sign_ms={compile_elapsed_ms:.0f}"
                f"; diagnostics_ms={diagnostics_elapsed_ms:.0f}"
                if stage == "route simulation"
                else ""
            )
            return ValueError(
                f"{stage} failed: {error}{instruction_detail}{leg_detail}{log_detail}{timing_detail}"
            )

        # Executions submit without RPC simulation. Use the same conservative
        # per-leg compute estimate used by route fee scoring to set the limit.
        compute_unit_limit = min(
            1_400_000,
            50_000 + 120_000 * len(opportunity.get("pool_addresses") or ()),
        )
        units_consumed: int | None = None
        simulated_output_raw: int | None = None
        if simulate_only:
            pre_simulation_elapsed_ms = (
                time.perf_counter() - pre_simulation_started
            ) * 1000.0
            blockhash_started = time.perf_counter()
            recent_blockhash, _last_valid_block_height = rpc.latest_blockhash(
                commitment="confirmed"
            )
            blockhash_elapsed_ms = (time.perf_counter() - blockhash_started) * 1000.0
            compile_started = time.perf_counter()
            serialized, _expected_signature = compile_signed_transaction(
                payer_keypair,
                recent_blockhash,
                instructions,
                compute_unit_limit=compute_unit_limit,
            )
            compile_elapsed_ms = (time.perf_counter() - compile_started) * 1000.0
            simulation_started = time.perf_counter()
            logger.warning(
                "Automatic route simulation RPC started: route=%s instructions=%d",
                route_id,
                len(instructions),
            )
            simulation = rpc.simulate_transaction(
                serialized,
                sig_verify=True,
                replace_recent_blockhash=False,
                commitment="confirmed",
            )
            simulation_elapsed_ms = (time.perf_counter() - simulation_started) * 1000.0
            if simulation.get("err") is not None:
                failure = preflight_failure("route simulation", simulation)
                failure.args = (f"{failure}; rpc_ms={simulation_elapsed_ms:.0f}",)
                raise failure
            units_consumed = int(simulation.get("unitsConsumed") or 0) or None
            pre_token_balances = simulation.get("preTokenBalances") or ()
            token_balances = simulation.get("postTokenBalances") or ()
            wallet_wsol_balances = [
                int((item.get("uiTokenAmount") or {}).get("amount") or 0)
                for item in token_balances
                if item.get("mint") == WRAPPED_SOL_MINT and item.get("owner") == payer
            ]
            pre_wallet_wsol_balances = [
                int((item.get("uiTokenAmount") or {}).get("amount") or 0)
                for item in pre_token_balances
                if item.get("mint") == WRAPPED_SOL_MINT and item.get("owner") == payer
            ]
            if wallet_wsol_balances and pre_wallet_wsol_balances:
                simulated_output_raw = sum(wallet_wsol_balances) - sum(pre_wallet_wsol_balances)
            logger.warning(
                "Automatic route simulation RPC passed: route=%s elapsed_ms=%.0f "
                "simulated_wsol_output_raw=%s units=%s",
                route_id,
                simulation_elapsed_ms,
                simulated_output_raw,
                units_consumed,
            )
        else:
            recent_blockhash, last_valid_block_height = rpc.latest_blockhash(commitment="confirmed")
            serialized, expected_signature = compile_signed_transaction(
                payer_keypair,
                recent_blockhash,
                instructions,
                compute_unit_limit=compute_unit_limit,
            )
        if simulate_only:
            return {
                "route_id": route_id,
                "simulated": True,
                "units_consumed": units_consumed,
                "compute_unit_limit": compute_unit_limit,
                "amount_in_raw": int(opportunity["amount_in_raw"]),
                "amount_out_raw": amount_out_raw,
                "simulated_final_wsol_balance_raw": simulated_output_raw,
                "minimum_output_raw": minimum_output_raw,
                "estimated_network_fee_lamports": estimated_network_fee_lamports,
                "estimated_net_profit_lamports": estimated_net_profit_lamports,
                "account_rent_lamports": account_rent_lamports,
                "start_mint": opportunity.get("start_mint"),
                "end_mint": opportunity.get("end_mint"),
                "wallet": payer,
                "route_execution_mode": "dynamic_cpi_router",
            }
        if abort_before_send is not None and abort_before_send():
            raise RuntimeError("route execution was cancelled before transaction broadcast")

        try:
            submitted_signature = rpc.send_transaction(serialized, skip_preflight=True)
        except Exception as exc:
            raise RuntimeError(
                "broadcast response was not received; check this signature before retrying: "
                f"{expected_signature} ({exc})"
            ) from exc
        if submitted_signature != expected_signature:
            raise RuntimeError(
                "RPC returned a signature different from the locally signed transaction: "
                f"expected {expected_signature}, got {submitted_signature}"
            )
        confirmation = None
        for _ in range(40):
            status = rpc.signature_status(submitted_signature)
            if status is not None:
                if status.get("err") is not None:
                    raise RuntimeError(
                        f"transaction {submitted_signature} landed with error: {status['err']}"
                    )
                confirmation = status.get("confirmationStatus")
                if confirmation in {"confirmed", "finalized"}:
                    break
            time.sleep(0.5)
        if confirmation not in {"confirmed", "finalized"}:
            raise TimeoutError(
                f"transaction submitted as {submitted_signature} but was not confirmed within 20s; "
                f"blockhash validity ended at block height {last_valid_block_height}"
            )
        chain_transaction = None
        try:
            chain_transaction = rpc.call(
                "getTransaction",
                [submitted_signature, {
                    "encoding": "json",
                    "commitment": "finalized",
                    "maxSupportedTransactionVersion": 1,
                }],
            )
        except Exception:
            logger.info(
                "Transaction %s confirmed; RPC transaction metadata will be retried later",
                submitted_signature,
                exc_info=True,
            )
        cleanup_result: dict[str, Any] = {
            "closed_route_accounts": (),
            "skipped_route_account_count": 0,
            "rent_reclaimed_lamports": 0,
            "cleanup_signature": None,
            "cleanup_error": None,
        }
        # Keep empty route token accounts open. Their rent can be recovered
        # manually later; cleanup must not add a second transaction after each
        # successful swap.
        return {
            "route_id": route_id,
            "signature": submitted_signature,
            "confirmation": confirmation,
            "chain_transaction": chain_transaction,
            "slot": status.get("slot") if status else None,
            "units_consumed": None,
            "compute_units_estimated": compute_unit_limit,
            "compute_unit_limit": compute_unit_limit,
            "amount_in_raw": int(opportunity["amount_in_raw"]),
            "amount_out_raw": amount_out_raw,
            "minimum_output_raw": minimum_output_raw,
            "estimated_network_fee_lamports": estimated_network_fee_lamports,
            "estimated_net_profit_lamports": estimated_net_profit_lamports,
            "account_rent_lamports": account_rent_lamports,
            "start_mint": opportunity.get("start_mint"),
            "end_mint": opportunity.get("end_mint"),
            "wallet": payer,
            "route_execution_mode": "dynamic_cpi_router",
            **cleanup_result,
        }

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
            self._set_market(snapshot.market_id, snapshot)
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
            self._refresh_route_opportunities(
                pool_addresses=(), topology_changed=True
            )

    def _executable_pool_markets(self, now: pd.Timestamp) -> tuple[PoolMarket, ...]:
        markets: list[PoolMarket] = []
        blockers: Counter[str] = Counter()
        pool_blockers: dict[str, str] = {}

        def record_blocker(pool_address: str, reason: str) -> None:
            blockers[reason] += 1
            pool_blockers.setdefault(pool_address, reason)
        with self._state_lock:
            # Discovery caches state for the whole catalog. Route execution must
            # only inspect pools whose accounts were selected for live monitoring.
            monitored_addresses = set(self._listener_selected_pool_addresses)
            selected_pool_states = tuple(
                (address, self._pool_states[address])
                for address in monitored_addresses
                if address in self._pool_states
            )
            live_accepted_addresses, live_notified_addresses = (
                self._live_account_feed_addresses()
            )
            required_roles_by_pool = self._account_role_addresses_by_pool
        catalog_markets_by_pool_mints: dict[tuple[str, frozenset[str]], DexMarketSnapshot] = {}
        for market in self._markets_for_pools_snapshot(monitored_addresses):
            key = (market.pool_address, frozenset((market.base_mint, market.quote_mint)))
            catalog_markets_by_pool_mints.setdefault(key, market)
        for pool_address, state in selected_pool_states:
            if state.dex_id not in {
                "raydium-cpmm",
                "raydium-amm-v4",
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
                record_blocker(pool_address, f"unsupported pool type: {state.dex_id}")
                continue
            snapshot = catalog_markets_by_pool_mints.get(
                (pool_address, frozenset((state.mint_a, state.mint_b)))
            )
            if snapshot is None:
                record_blocker(pool_address, "pool does not match catalog token pair")
                continue
            account_blocker = self._pool_account_data_blocker(
                pool_address,
                state,
                live_accepted_addresses=live_accepted_addresses,
                live_notified_addresses=live_notified_addresses,
                related_account_addresses=required_roles_by_pool.get(pool_address, ()),
            )
            if account_blocker is not None:
                record_blocker(pool_address, account_blocker)
                continue
            if state.dex_id == "raydium-cpmm" and (
                state.fee_rate_numerator is None
                or state.creator_fee_rate_numerator is None
                or state.raydium_cpmm_accrued_fees_a is None
                or state.raydium_cpmm_accrued_fees_b is None
                or state.raydium_cpmm_creator_fee_mode not in (0, 1, 2)
                or state.raydium_cpmm_creator_fee_enabled is None
            ):
                record_blocker(pool_address, "Raydium CP-Swap fee state unavailable")
                continue
            if state.dex_id == "raydium-amm-v4" and state.swaps_enabled is not True:
                record_blocker(pool_address, "Raydium AMM v4 swaps disabled or pool not open")
                continue
            if state.dex_id in {"raydium-clmm", "orca-whirlpool", "pancakeswap-clmm"}:
                if state.dynamic_fee_active is True or (
                    state.dex_id in {"raydium-clmm", "pancakeswap-clmm"}
                    and state.dynamic_fee_active is not False
                ):
                    record_blocker(pool_address, "dynamic CLMM fee state unavailable")
                    continue
                if state.fee_rate_numerator is None or state.pool_fee_bps is None:
                    record_blocker(pool_address, "CLMM fee config unavailable")
                    continue
                if state.dex_id in {"raydium-clmm", "pancakeswap-clmm"} and state.fee_mode != 0:
                    record_blocker(pool_address, "unsupported CLMM fee mode")
                    continue
                if state.dex_id in {"raydium-clmm", "pancakeswap-clmm"} and state.swaps_enabled is not True:
                    record_blocker(pool_address, "CLMM swaps disabled or status unavailable")
                    continue
                observed_at = self._pool_state_updated_at.get(pool_address)
                slot = self._pool_slots.get(pool_address)
                if (
                    observed_at is None
                    or slot is None
                ):
                    record_blocker(pool_address, "pool state or slot missing")
                    continue
                decimals_a = state.decimals_a or self._mint_decimals.get(state.mint_a)
                decimals_b = state.decimals_b or self._mint_decimals.get(state.mint_b)
                if decimals_a is None or decimals_b is None:
                    record_blocker(pool_address, "token decimals missing")
                    continue
                arrays = [
                    self._tick_arrays[address]
                    for address, (array_pool, _) in self._tick_array_expected_starts.items()
                    if array_pool == pool_address and address in self._tick_arrays
                ]
                if not arrays:
                    record_blocker(pool_address, "tick array accounts have not arrived")
                    continue
                quote_state = _concentrated_state_from_arrays(state.dex_id, state, arrays)
                if quote_state is None:
                    record_blocker(pool_address, "tick arrays do not cover the current price")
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
                    record_blocker(pool_address, "Byreal pool slot unavailable")
                    continue
                if state.status is None or state.status & (1 << 4):
                    record_blocker(pool_address, "Byreal pool status unavailable or disabled")
                    continue
                if state.decay_fee_flag is None or state.decay_fee_flag & ((1 << 0) | (1 << 4)):
                    record_blocker(pool_address, "Byreal fee mode unsupported or unavailable")
                    continue
                if state.pool_fee_bps is None or state.pool_fee_bps <= 0:
                    record_blocker(pool_address, "Byreal pool fee unavailable")
                    continue
                if (
                    state.sqrt_price_x64 is None
                    or state.tick_current is None
                    or state.tick_spacing is None
                    or state.liquidity is None
                ):
                    record_blocker(pool_address, "Byreal price or liquidity state unavailable")
                    continue
                if not arrays:
                    record_blocker(pool_address, "Byreal tick accounts have not arrived")
                    continue
                initialized = sorted(
                    {tick: net for _, ticks in arrays for tick, net in ticks}.items()
                )
                below = [tick for tick, _ in initialized if tick <= state.tick_current]
                above = [tick for tick, _ in initialized if tick > state.tick_current]
                if not below or not above:
                    record_blocker(pool_address, "Byreal has no initialized ticks around current price")
                    continue
                lower, upper = _tick_sqrt_price_x64(max(below)), _tick_sqrt_price_x64(min(above))
                if not lower < state.sqrt_price_x64 < upper:
                    record_blocker(pool_address, "Byreal current price outside tick range")
                    continue
                decimals_a, decimals_b = state.decimals_a, state.decimals_b
                if decimals_a is None or decimals_b is None:
                    record_blocker(pool_address, "token decimals missing")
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
                    record_blocker(pool_address, "bonding curve closed or fee data missing")
                    continue
                if state.dex_id == "pump-fun":
                    supply = self._mint_supplies.get(state.mint_a)
                    if not supply:
                        record_blocker(pool_address, "mint supply missing")
                        continue
                    market_cap = (
                        supply * state.virtual_quote_reserves // state.virtual_token_reserves
                    )
                    try:
                        protocol_fee, creator_fee = (
                            self._pumpswap_fee_config.fees_for_bonding_curve(market_cap)
                        )
                    except SolanaRpcError:
                        record_blocker(pool_address, "Pump fee calculation unavailable")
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
                    record_blocker(pool_address, "token decimals missing")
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
            if state.dex_id == "raydium-cpmm" and state.fee_rate_numerator is not None:
                fee_bps = state.fee_rate_numerator / 100.0
            if fee_bps is not None and not 0 <= fee_bps < 10_000:
                record_blocker(pool_address, "pool fee outside valid range")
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
                record_blocker(pool_address, "token decimals missing")
                continue
            is_damm_v2 = state.dex_id == "meteora-damm-v2"
            is_dbc = state.dex_id == "meteora-dbc"
            pool_state_slot: int | None = None
            if is_damm_v2:
                reserve_a, reserve_b = state.reserve_a, state.reserve_b
                observed_at = snapshot.onchain_last_update_at or snapshot.observed_at
                slot_a = slot_b = self._pool_state_slots.get(pool_address, 0)
                damm_blockers = []
                if reserve_a is None or reserve_b is None:
                    damm_blockers.append("pool reserves unavailable")
                if state.pool_fee_numerator is None:
                    damm_blockers.append("pool fee unavailable")
                if state.collect_fee_mode not in (0, 1, 2):
                    damm_blockers.append(f"unsupported fee collection mode ({state.collect_fee_mode})")
                if slot_a <= 0:
                    damm_blockers.append("pool slot unavailable")
                needs_current_slot = (
                    state.damm_activation_type == 0
                    and state.damm_base_fee_mode in (0, 1, 3, 4)
                )
                if needs_current_slot and (
                    self._current_slot is None
                    or self._current_slot_updated_at is None
                    or (now - self._current_slot_updated_at).total_seconds() > 10.0
                ):
                    damm_blockers.append("current slot unavailable or stale")
                if damm_blockers:
                    record_blocker(pool_address, "Meteora DAMM: " + "; ".join(damm_blockers))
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
                    record_blocker(pool_address, "Meteora DBC config or state unavailable")
                    continue
            elif state.dex_id != "meteora-dlmm":
                if state.vault_a is None or state.vault_b is None:
                    record_blocker(pool_address, "pool vault addresses missing")
                    continue
                reserve_a = self._vault_raw_amounts.get(state.vault_a)
                reserve_b = self._vault_raw_amounts.get(state.vault_b)
                if state.dex_id == "raydium-amm-v4":
                    if reserve_a is not None:
                        reserve_a -= state.need_take_pnl_a
                    if reserve_b is not None:
                        reserve_b -= state.need_take_pnl_b
                elif state.dex_id == "raydium-cpmm":
                    if reserve_a is not None:
                        reserve_a -= state.raydium_cpmm_accrued_fees_a
                    if reserve_b is not None:
                        reserve_b -= state.raydium_cpmm_accrued_fees_b
                updated_a = self._vault_updated_at.get(state.vault_a)
                updated_b = self._vault_updated_at.get(state.vault_b)
                slot_a = self._vault_slots.get(state.vault_a)
                slot_b = self._vault_slots.get(state.vault_b)
                if (
                    reserve_a is None or reserve_b is None or reserve_a <= 0 or reserve_b <= 0
                    or updated_a is None or updated_b is None or slot_a is None or slot_b is None
                ):
                    record_blocker(pool_address, "vault balances missing or empty")
                    continue
                observed_at = min(updated_a, updated_b)
                pool_state_slot = None
                if state.dex_id == "raydium-cpmm":
                    pool_state_updated_at = self._pool_state_updated_at.get(pool_address)
                    pool_state_slot = self._pool_slots.get(pool_address)
                    if pool_state_updated_at is None or pool_state_slot is None:
                        record_blocker(pool_address, "Raydium CP-Swap pool state timestamp or slot missing")
                        continue
                    observed_at = min(observed_at, pool_state_updated_at)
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
                    record_blocker(pool_address, dlmm_blocker)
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
                record_blocker(pool_address, "account timestamps are in the future")
                continue
            protocol = (
                DexProtocol.METEORA if (is_damm_v2 or is_dbc) else
                DexProtocol.RAYDIUM if state.dex_id in {"raydium-cpmm", "raydium-amm-v4"} else DexProtocol.PUMPSWAP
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
                fee_rate_numerator=(
                    state.fee_rate_numerator if state.dex_id == "raydium-cpmm" else None
                ),
                fee_rate_denominator=(
                    1_000_000 if state.dex_id == "raydium-cpmm" else 10_000
                ),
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
                    liquidity=state.damm_liquidity,
                    sqrt_min_price_x64=state.damm_sqrt_min_price_x64,
                    sqrt_max_price_x64=state.damm_sqrt_max_price_x64,
                    current_slot=self._current_slot,
                    collect_fee_mode=state.collect_fee_mode if state.collect_fee_mode is not None else 2,
                ) if is_damm_v2 else RaydiumCpmmQuoteState(
                    reserve_a,
                    reserve_b,
                    state.fee_rate_numerator,
                    state.creator_fee_rate_numerator,
                    state.raydium_cpmm_creator_fee_mode,
                    bool(state.raydium_cpmm_creator_fee_enabled),
                ) if state.dex_id == "raydium-cpmm" else ConstantProductState(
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
                RaydiumCpmmQuoteAdapter() if state.dex_id == "raydium-cpmm" else
                ConstantProductQuoteAdapter()
            )
            quote_slot = min(slot_a, slot_b)
            if pool_state_slot is not None:
                quote_slot = min(quote_slot, pool_state_slot)
            markets.append(
                PoolMarket(
                    metadata,
                    PoolStateSnapshot(
                        quote_slot,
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
        for pool_address in monitored_addresses.difference(address for address, _ in selected_pool_states):
            pool_blockers.setdefault(pool_address, "pool state has not been decoded")
        self._last_pool_quote_blockers = pool_blockers
        ready_addresses = {market.metadata.address for market in markets}
        self._last_pool_quote_ready_addresses = ready_addresses
        self._last_route_blockers = dict(blockers)
        return tuple(markets)

    def _pool_account_data_live(self, pool_address: str, state: OnchainPoolState) -> bool:
        return self._pool_account_data_blocker(pool_address, state) is None

    def _live_account_feed_addresses(self) -> tuple[set[str], set[str]]:
        accepted: set[str] = set()
        notified: set[str] = set()
        for watcher in self.account_watchers:
            if watcher.connection_state != "connected":
                continue
            with watcher._feed_state_lock:
                accepted.update(watcher.accepted_addresses)
                notified.update(watcher.notified_addresses)
        return accepted, notified

    def _pool_account_data_blocker(
        self,
        pool_address: str,
        state: OnchainPoolState,
        *,
        live_accepted_addresses: set[str] | None = None,
        live_notified_addresses: set[str] | None = None,
        related_account_addresses: Iterable[str] | None = None,
    ) -> str | None:
        required = {pool_address, state.mint_a, state.mint_b}
        if related_account_addresses is None:
            related_account_addresses = self._account_role_addresses_by_pool.get(pool_address, ())
        required.update(related_account_addresses)
        required.update((
            state.vault_a,
            state.vault_b,
            state.fee_config_address,
            state.config_address,
        ))
        if state.dex_id in {"pumpswap", "pump-fun"}:
            required.add(PUMPSWAP_FEE_CONFIG)
        if live_accepted_addresses is None or live_notified_addresses is None:
            live_accepted_addresses, live_notified_addresses = (
                self._live_account_feed_addresses()
            )
        for address in required:
            if not address:
                continue
            role = self._account_roles.get(address, ("required account", ""))[0]
            # Mint and Meteora dynamic-vault accounts are intentionally loaded
            # over HTTP rather than kept as WebSocket feeds. Their cached
            # account bytes are sufficient for quote readiness; all
            # time-sensitive pool, reserve, and liquidity feeds still require
            # a live acknowledgement below.
            offloaded_role = role in {"mint", "meteora_dynamic_vault"}
            if not offloaded_role and address not in live_accepted_addresses:
                if address not in self._route_unacknowledged_accounts_logged:
                    self._route_unacknowledged_accounts_logged.add(address)
                    watcher_states = [
                        f"{watcher.label}={watcher.connection_state}"
                        for watcher in self.account_watchers
                    ]
                    logger.debug(
                        "Route quote feed missing live acknowledgement: pool=%s account=%s role=%s descriptor_present=%s watchers=%s",
                        pool_address,
                        address,
                        role,
                        address in self._account_descriptors,
                        ",".join(watcher_states),
                    )
                return f"{role.replace('_', ' ')} feed disconnected or not acknowledged"
            if address in self._account_empty_addresses and role not in {
                "tick_array", "dlmm_bin_array", "dlmm_bitmap"
            }:
                return f"{role.replace('_', ' ')} account returned empty data"
            # Startup HTTP snapshots seed quiet accounts (especially mints)
            # before the WebSocket subscription starts. A first notification
            # is not required when we already have account bytes; subsequent
            # WebSocket updates keep that snapshot current.
            if (
                address not in live_notified_addresses
                and address not in self._account_data_addresses
            ):
                return f"{role.replace('_', ' ')} feed awaiting initial account snapshot"
            if address not in self._account_data_addresses and role not in {
                "tick_array", "dlmm_bin_array", "dlmm_bitmap"
            }:
                return f"{role.replace('_', ' ')} snapshot missing"
        return None

    def _route_pool_input_signature(self, pool_address: str) -> tuple[Any, ...]:
        """Return quote-relevant inputs, excluding notification timestamps."""
        state = self._pool_states.get(pool_address)
        if state is None:
            return (None,)
        vault_signature = tuple(
            (vault, self._vault_raw_amounts.get(vault))
            for vault in (state.vault_a, state.vault_b)
            if vault is not None
        )
        mint_signature = tuple(
            (
                mint,
                self._mint_decimals.get(mint),
                self._mint_programs.get(mint),
                self._mint_transfer_fee_configs.get(mint),
                self._mint_transfer_fee_known.get(mint),
                self._mint_supplies.get(mint),
            )
            for mint in (state.mint_a, state.mint_b)
        )
        market_signature = tuple(sorted((
            (
                market.pool_fee_bps,
                market.pool_fee_source,
                market.price_native,
                market.base_mint,
                market.quote_mint,
            )
            for market in self._markets_for_pool_snapshot(pool_address)
        ), key=repr))
        tick_signature = tuple(sorted(
            (address, array.start_tick_index, array.ticks)
            for address in self._tick_array_addresses_by_pool.get(pool_address, ())
            if (array := self._tick_arrays.get(address)) is not None
        ))
        bin_signature = tuple(sorted(
            (index, array.raw_data)
            for index in self._meteora_bin_array_indices_by_pool.get(pool_address, ())
            if (array := self._meteora_bin_arrays.get((pool_address, index))) is not None
        ))
        dlmm_pair = self._meteora_pool_raw.get(pool_address)
        bitmap = self._meteora_bitmap_raw.get(pool_address)
        activation_signature: tuple[Any, ...] = ()
        if state.dex_id == "meteora-damm-v2":
            scheduled = state.damm_base_fee_mode in (0, 1)
            market_cap_scheduled = state.damm_base_fee_mode in (3, 4)
            if scheduled or market_cap_scheduled:
                point = (
                    self._current_slot if state.damm_activation_type == 0
                    else int(time.time())
                )
                if scheduled and point is not None and state.damm_fee_period_frequency > 0:
                    period = max(0, min(
                        state.damm_fee_number_of_periods,
                        (point - state.damm_activation_point)
                        // state.damm_fee_period_frequency,
                    ))
                    activation_signature = ("fee-period", period)
                elif market_cap_scheduled and point is not None:
                    activation_signature = (
                        "market-cap-window",
                        point < state.damm_activation_point,
                        point > state.damm_activation_point + state.damm_scheduler_expiration_duration,
                    )
                else:
                    activation_signature = ("fee-point", point)
        elif state.dex_id == "meteora-dbc":
            config = state.dbc_config_state
            if config is not None and config.fee_mode in (0, 1):
                point = (
                    self._pool_slots.get(pool_address, 0)
                    if config.activation_type == 0
                    else int(time.time())
                )
                period = (
                    min(config.number_of_periods, max(0, point - state.dbc_activation_point)
                        // config.period_frequency)
                    if config.period_frequency > 0 and config.number_of_periods > 0
                    else 0
                )
                activation_signature = ("dbc-fee-period", period)
        return (
            state,
            vault_signature,
            mint_signature,
            self._current_epoch if any(
                self._mint_transfer_fee_configs.get(mint) is not None
                for mint in (state.mint_a, state.mint_b)
            ) else None,
            market_signature,
            self._pumpswap_fee_components_by_pool.get(pool_address),
            tick_signature,
            bin_signature,
            dlmm_pair[0] if dlmm_pair is not None else None,
            bitmap[0] if bitmap is not None else None,
            self._byreal_tick_arrays.get(pool_address, ()),
            self._liquidity_vaults_by_pool.get(pool_address),
            activation_signature,
        )

    def _refresh_route_opportunities(
        self,
        pool_addresses: Iterable[str] | None = None,
        *,
        fee_rescore: bool = False,
        force_all: bool = False,
        topology_changed: bool = False,
    ) -> None:
        """Queue affected route work, coalescing repeated pool changes."""
        if not self.route_calculations_enabled:
            self._route_opportunities = []
            self._route_opportunities_by_id = {}
            return
        if not self._route_pool_subscriptions_ready:
            return
        addresses = set(pool_addresses or ())
        if pool_addresses is None and not fee_rescore:
            force_all = True
        notify_stale = False
        with self._state_lock:
            changed_addresses: set[str] = set()
            for address in addresses:
                if not address:
                    continue
                signature = self._route_pool_input_signature(address)
                previous = self._route_input_signatures.get(address)
                if previous != signature or address not in self._route_input_signatures:
                    self._route_input_signatures[address] = signature
                    changed_addresses.add(address)
            addresses = changed_addresses
            if not (force_all or topology_changed or fee_rescore or addresses):
                return
            with self._route_schedule_lock:
                affected_route_ids: set[str] = set()
                if force_all:
                    self._route_force_all_dirty = True
                    self._route_dirty_ids.update(self._route_matrix)
                    self._route_stale_ids.update(self._route_matrix)
                    notify_stale = bool(self._route_matrix)
                if topology_changed:
                    self._route_topology_version += 1
                    # A topology refresh can rebuild the matrix with the same
                    # route IDs. Those cached rows are still stale after the
                    # topology version changes, so enqueue the whole current
                    # matrix rather than relying only on newly added IDs.
                    self._route_force_all_dirty = True
                    self._route_dirty_ids.update(self._route_matrix)
                    self._route_stale_ids.update(self._route_result_cache)
                    notify_stale |= bool(self._route_result_cache)
                for address in addresses:
                    if not address:
                        continue
                    self._route_pool_versions[address] += 1
                    affected = self._route_pool_to_ids.get(address, set())
                    if affected:
                        self._route_dirty_pool_addresses.add(address)
                        affected_route_ids.update(affected)
                    self._route_dirty_ids.update(affected)
                    self._route_stale_ids.update(affected)
                    notify_stale |= bool(affected)
                # Pool account churn is common, but only pools in the current
                # route matrix can affect route quotes. Avoid rebuilding the
                # quote-ready registry when there are no affected routes.
                if not (
                    force_all
                    or self._route_force_all_dirty
                    or topology_changed
                    or fee_rescore
                    or affected_route_ids
                ):
                    return
                self._route_fee_rescore_pending |= fee_rescore
                if fee_rescore:
                    self._route_stale_ids.update(self._route_result_cache)
                    notify_stale |= bool(self._route_result_cache)
                self.stats.route_stale_count = len(self._route_stale_ids)
                self._route_pending = True
                if not self._route_calculating and self._route_timer is None:
                    self._route_timer = threading.Timer(
                        self._route_debounce_seconds, self._run_scheduled_route_refresh
                    )
                    self._route_timer.daemon = True
                    self._route_timer.start()
        if notify_stale and self.event_callback is not None:
            try:
                self.event_callback()
            except Exception:
                logger.exception("Could not notify dashboard about stale route results")

    def set_route_wallet_wsol_balance(self, balance_raw: int | None) -> None:
        """Update the wallet's wrapped SOL token balance used for route sizing."""
        balance = None if balance_raw is None else max(0, int(balance_raw))
        if balance == self._route_wallet_wsol_raw:
            return
        self._route_wallet_wsol_raw = balance
        self._refresh_route_opportunities(force_all=True)

    def set_route_wallet_accounts(
        self, wallet: str | None, wsol_accounts: Iterable[str] = ()
    ) -> None:
        """Subscribe to the signer's associated token accounts and existing wSOL accounts."""
        normalized_wallet = str(wallet).strip() if wallet else None
        accounts = {str(address).strip() for address in wsol_accounts if str(address).strip()}
        if normalized_wallet == self._wallet_address and accounts == self._wallet_wsol_accounts:
            return
        self._wallet_address = normalized_wallet
        self._wallet_wsol_accounts = accounts
        self._wallet_token_accounts = {
            address: mint for address, mint in self._wallet_token_accounts.items()
            if mint == WRAPPED_SOL_MINT and address in accounts
        }
        self._wallet_token_amounts = {
            address: amount for address, amount in self._wallet_token_amounts.items()
            if address in self._wallet_token_accounts
        }
        self._refresh_account_descriptors()

    def set_route_max_trade_input(self, input_raw: int | None) -> None:
        """Cap route sizing in the route's start-token units."""
        maximum = None if input_raw is None else max(0, int(input_raw))
        if maximum == self._route_max_trade_input_raw:
            return
        self._route_max_trade_input_raw = maximum
        self._refresh_route_opportunities(force_all=True)

    def _run_scheduled_route_refresh(self) -> None:
        with self._route_schedule_lock:
            self._route_timer = None
            if not self._route_pending:
                return
            if self._route_calculating:
                return
            self._route_pending = False
            self._route_calculating = True
        logger.debug("Route refresh started: initial_or_dirty_routes=%d", len(self._route_dirty_ids))
        wait_started = time.perf_counter()
        compute_started: float | None = None
        route_results_changed = False
        refresh_failed = False
        execution_funnel_candidates: list[dict[str, Any]] = []
        try:
            with self._state_lock:
                compute_started = time.perf_counter()
                snapshot = self._prepare_route_refresh_locked()
            computed = self._evaluate_route_opportunities(snapshot)
            logger.debug(
                "Route refresh evaluation completed: matrix_routes=%d result_rows=%d evaluator_entered=%d quote_ready_pools=%d blockers=%s",
                len(self._route_matrix),
                len(computed),
                self.stats.route_evaluated_count_last,
                self.stats.route_quote_ready_pool_count_last,
                dict(self._last_route_blockers),
            )
            with self._state_lock:
                route_results_changed = self._apply_route_refresh_locked(snapshot, computed)
                for row in computed.values():
                    if not row.get("_positive_after_priority_fee"):
                        continue
                    route_id = row.get("route_id")
                    execution_funnel_candidates.append({
                        key: row.get(key)
                        for key in (
                            "route_id", "pool_addresses", "start_mint", "end_mint",
                            "all_in_available", "no_trade", "profit_raw",
                            "all_in_unavailable_reason",
                            "network_fee_lamports", "network_costs_excluded",
                            "legs", "freshness_seconds", "amount_in_raw", "amount_out_raw",
                            "maximum_input_raw",
                        )
                    } | {
                        "stale": (
                            route_id not in self._route_result_cache
                            or route_id in self._route_stale_ids
                        ),
                        "all_in_unavailable_reason": (
                            "pool state changed during quote evaluation; result was not published or fee-rescored"
                            if route_id not in self._route_result_cache
                            or route_id in self._route_stale_ids
                            else row.get("all_in_unavailable_reason")
                        ),
                    })
                # Only rows whose published results can change need a new
                # notification signature. Rebuilding signatures for every
                # route (including every sample quote) made a small dirty
                # refresh scan the entire route matrix.
                signature_route_ids = set(computed)
                if snapshot.fee_rescore:
                    signature_route_ids.update(self._route_result_cache)
                signature_rows = tuple(
                    (route_id, self._route_result_cache.get(route_id))
                    for route_id in signature_route_ids
                )
                signature_stale_ids = set(self._route_stale_ids)
            changed_signatures: dict[str, tuple[Any, ...]] = {}
            for route_id, row in signature_rows:
                if row is None:
                    continue
                changed_signatures[route_id] = (
                    route_id,
                    route_id in signature_stale_ids,
                    row.get("all_in_available"),
                    row.get("all_in_unavailable_reason"),
                    row.get("best_size_raw"),
                    row.get("amount_out_raw"),
                    row.get("profit_raw"),
                    row.get("return_bps"),
                    row.get("network_fee_lamports"),
                    row.get("priority_fee_micro_lamports_per_cu"),
                    tuple(
                        (
                            quote.get("amount_in_raw"),
                            quote.get("available"),
                            quote.get("amount_out_before_network"),
                            quote.get("profit_before_network"),
                            quote.get("estimated_net_profit"),
                        )
                        for quote in row.get("sample_quotes", ())
                    )
                )
            with self._state_lock:
                route_results_changed |= any(
                    self._last_notified_route_signatures.get(route_id) != signature
                    for route_id, signature in changed_signatures.items()
                )
                self._last_notified_route_signatures.update(changed_signatures)
                if snapshot.matrix_rebuilt:
                    live_route_ids = set(self._route_result_cache)
                    self._last_notified_route_signatures = {
                        route_id: signature
                        for route_id, signature in self._last_notified_route_signatures.items()
                        if route_id in live_route_ids
                    }
        except Exception as exc:
            refresh_failed = True
            self.stats.route_refresh_failure_count += 1
            self.stats.route_refresh_last_error = f"{type(exc).__name__}: {exc}"[:500]
            logger.exception("Route refresh failed; scheduling a full route retry")
            with self._state_lock:
                with self._route_schedule_lock:
                    self._route_force_all_dirty = True
                    self._route_pending = True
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
                if refresh_failed:
                    self._route_retry_delay_seconds = min(
                        5.0,
                        max(0.25, self._route_retry_delay_seconds * 2),
                    )
                else:
                    self._route_retry_delay_seconds = 0.0
                if self._route_pending and self._route_timer is None:
                    self._route_timer = threading.Timer(
                        max(self._route_debounce_seconds, self._route_retry_delay_seconds),
                        self._run_scheduled_route_refresh,
                    )
                    self._route_timer.daemon = True
                    self._route_timer.start()
        if self.event_callback is not None:
            try:
                route_updates = []
                if route_results_changed:
                    with self._state_lock:
                        for route_id, row in computed.items():
                            if route_id not in self._route_result_cache or route_id in self._route_stale_ids:
                                continue
                            route_updates.append({
                                key: value for key, value in row.items()
                                if not key.startswith("_")
                            })
                self.event_callback({
                    "type": "route_estimates",
                    "routes": route_updates,
                    "execution_funnel_candidates": execution_funnel_candidates,
                })
            except Exception:
                logger.exception("Could not notify dashboard after route results changed")

    def _account_subscription_changed(self, address: str | None, acknowledged: bool) -> None:
        """Refresh quote readiness and publish a pool status delta on feed changes."""
        if not acknowledged:
            # A watcher can drop or replace an individual subscription while
            # its socket stays connected. Invalidate the one-shot readiness
            # gate so the next complete acknowledgement set republishes route
            # readiness to the dashboard.
            self._route_pool_subscriptions_ready = False
        # Wait until every selected pool-state subscription is acknowledged.
        # This avoids rescanning the route matrix during subscription churn;
        # the final required-feed acknowledgement queues one readiness refresh.
        if acknowledged and not self._route_pool_subscriptions_ready:
            required_feeds = set(self._live_account_descriptors_snapshot())
            accepted, _notified = self._live_account_feed_addresses()
            if required_feeds and required_feeds.issubset(accepted):
                self._route_pool_subscriptions_ready = True
                logger.warning(
                    "All %d required account feeds are acknowledged; enabling route refresh",
                    len(required_feeds),
                )
                self._refresh_route_opportunities(force_all=True)
        if self.event_callback is not None and address:
            selected_pools = set(self._listener_selected_pool_addresses)
            affected_pools = set(self._account_dependent_pools.get(address, ()))
            if address in selected_pools:
                affected_pools.add(address)
            statuses: dict[str, dict[str, Any]] = {}
            accepted, notified = self._live_account_feed_addresses()
            for pool in affected_pools:
                state = self._pool_states.get(pool)
                if state is None:
                    continue
                quote_blocker = self._pool_account_data_blocker(
                    pool,
                    state,
                    live_accepted_addresses=accepted,
                    live_notified_addresses=notified,
                )
                if quote_blocker is None:
                    self._last_pool_quote_blockers.pop(pool, None)
                else:
                    self._last_pool_quote_blockers[pool] = quote_blocker
                statuses[pool] = {
                    "live": pool in accepted,
                    "quote_blocker": quote_blocker,
                }
            if statuses:
                self.event_callback({
                    "type": "account_subscription_status",
                    "account_subscription_status": statuses,
                })

    def _network_fee_for_route(
        self, route_id: str, compute_units: int, accounts: Iterable[str] = ()
    ) -> tuple[NetworkFeeEstimate | None, str | None]:
        cache_key = (compute_units, tuple(sorted(set(accounts))))
        if not cache_key[1]:
            return None, f"network fee lookup for {route_id} has no account keys"
        now_monotonic = time.monotonic()
        if self._network_fee_estimator_async:
            with self._network_fee_cache_lock:
                cached = self._network_fee_cache.get(cache_key)
                if cached is not None and now_monotonic - cached[0] <= self._network_fee_cache_seconds:
                    return cached[1], cached[2]
                # The warmer persists samples by account set, independent of
                # compute-unit limit. Promote an exact warmed set directly into
                # the per-route cache instead of launching a redundant lookup.
                warmed = self._recent_priority_fee_cache.get(cache_key[1])
                if warmed is not None and now_monotonic - warmed[0] <= self._network_fee_cache_seconds:
                    priority_fee = (
                        compute_units * warmed[1] + 999_999
                    ) // 1_000_000
                    estimate = NetworkFeeEstimate(
                        base_fee_lamports=5_000,
                        priority_fee_lamports=priority_fee,
                        compute_units=compute_units,
                        micro_lamports_per_compute_unit=warmed[1],
                        sol_price_usd=None,
                        observed_at=warmed[2],
                        source=warmed[3],
                    )
                    self._network_fee_cache[cache_key] = (
                        now_monotonic, estimate, None
                    )
                    return estimate, None
                if cache_key not in self._network_fee_futures:
                    assert self._network_fee_executor is not None
                    fee_discovery = self._priority_fee_discovery_for_accounts(cache_key[1])
                    future = self._network_fee_executor.submit(
                        self._fetch_network_fee, compute_units, cache_key[1], fee_discovery
                    )
                    self._network_fee_futures[cache_key] = future
                    future.add_done_callback(
                        lambda completed, key=cache_key:
                            self._network_fee_lookup_finished(key, completed)
                    )
                # Keep using the last successful estimate while a refresh runs.
                # On startup, the route becomes all-in-ready after the first result.
                if cached is not None and cached[1] is not None:
                    return cached[1], None
                if cached is not None and cached[2]:
                    return None, cached[2]
                return None, "network fee estimate is loading"

        cached = self._network_fee_cache.get(cache_key)
        if cached is not None and now_monotonic - cached[0] <= self._network_fee_cache_seconds:
            return cached[1], cached[2]
        if self._network_fee_estimator is not None:
            try:
                estimate = (self._estimate_network_fee(compute_units, cache_key[1])
                            if self._network_fee_estimator == self._estimate_network_fee
                            else self._network_fee_estimator(compute_units))
                error = None if estimate is not None else "network fee estimator returned no result"
            except Exception as exc:
                estimate, error = None, str(exc)
        else:
            estimate, error = None, "network fee RPC integration is disabled"
        self._network_fee_cache[cache_key] = (now_monotonic, estimate, error)
        return estimate, error

    def _priority_fee_discovery_for_accounts(
        self, accounts: tuple[str, ...]
    ) -> SolanaProgramPoolDiscovery:
        discoveries = self._priority_fee_discoveries
        if not discoveries:
            return self.onchain_discovery
        key = "\0".join(accounts).encode("utf-8")
        index = int.from_bytes(hashlib.sha256(key).digest()[:4], "little") % len(discoveries)
        return discoveries[index]

    def _fetch_network_fee(
        self,
        compute_units: int,
        accounts: tuple[str, ...] = (),
        discovery: SolanaProgramPoolDiscovery | None = None,
    ) -> tuple[NetworkFeeEstimate | None, str | None]:
        started = time.perf_counter()
        try:
            if self._network_fee_estimator is None:
                return None, "network fee RPC integration is disabled"
            estimate = self._estimate_network_fee(
                compute_units, accounts, discovery=discovery
            )
            error = None if estimate is not None else "network fee estimator returned no result"
            return estimate, error
        except Exception as exc:
            return None, str(exc)

    def _load_priority_fee_cache(self) -> None:
        """Restore fresh account-specific fee samples from the previous run."""
        now_monotonic = time.monotonic()
        if now_monotonic - self._priority_fee_cache_last_load_at < self._priority_fee_cache_reload_interval:
            return
        with self._priority_fee_disk_lock:
            now_monotonic = time.monotonic()
            if now_monotonic - self._priority_fee_cache_last_load_at < self._priority_fee_cache_reload_interval:
                return
            self._priority_fee_cache_last_load_at = now_monotonic
            try:
                payload = json.loads(self._priority_fee_cache_path.read_text())
            except (OSError, ValueError, TypeError):
                return
        if isinstance(payload, dict):
            payload = payload.get("entries", [])
        if not isinstance(payload, list):
            return
        now = time.monotonic()
        wall_now = datetime.now(timezone.utc)
        for row in payload:
            try:
                accounts = tuple(sorted(set(str(a) for a in row["accounts"])))
                fee = int(row["micro_lamports_per_compute_unit"])
                observed_at = datetime.fromisoformat(row["observed_at"])
                if observed_at.tzinfo is None:
                    observed_at = observed_at.replace(tzinfo=timezone.utc)
                age = max(0.0, (wall_now - observed_at).total_seconds())
                source = str(row["source"])
            except (KeyError, TypeError, ValueError):
                continue
            if fee < 0 or age > self._network_fee_cache_seconds:
                continue
            self._recent_priority_fee_cache[accounts] = (
                now - age, fee, observed_at, source
            )

    def _save_priority_fee_cache(self) -> None:
        """Persist successful account-specific fee samples atomically."""
        with self._priority_fee_disk_lock:
            with self._network_fee_cache_lock:
                rows_by_accounts = {
                    tuple(accounts): {
                        "accounts": list(accounts),
                        "micro_lamports_per_compute_unit": fee,
                        "observed_at": observed_at.isoformat(),
                        "source": source,
                    }
                    for accounts, (_, fee, observed_at, source)
                    in self._recent_priority_fee_cache.items()
                    if accounts
                }
            # The warmer and monitor share this file. Merge the latest disk
            # snapshot before writing so the monitor's fresh in-memory subset
            # cannot erase other route keys maintained by the warmer.
            try:
                disk_payload = json.loads(self._priority_fee_cache_path.read_text())
                disk_rows = disk_payload.get("entries", []) if isinstance(disk_payload, dict) else disk_payload
                for row in disk_rows if isinstance(disk_rows, list) else []:
                    try:
                        accounts = tuple(sorted(set(str(a) for a in row["accounts"])))
                    except (KeyError, TypeError):
                        continue
                    if accounts and accounts not in rows_by_accounts:
                        rows_by_accounts[accounts] = row
            except (OSError, ValueError, TypeError):
                pass
            rows = list(rows_by_accounts.values())
            path = self._priority_fee_cache_path
            temporary = path.with_suffix(path.suffix + ".tmp")
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                temporary.write_text(json.dumps(rows, separators=(",", ":")))
                temporary.replace(path)
            except OSError:
                logger.debug("Could not persist priority-fee cache at %s", path, exc_info=True)

    def _network_fee_lookup_finished(
        self,
        cache_key: tuple[int, tuple[str, ...]],
        future: Future[tuple[NetworkFeeEstimate | None, str | None]],
    ) -> None:
        try:
            estimate, error = future.result()
        except Exception as exc:
            estimate, error = None, str(exc)
        with self._network_fee_cache_lock:
            self._network_fee_cache[cache_key] = (
                time.monotonic(), estimate, error
            )
            self._network_fee_futures.pop(cache_key, None)
        if not self.stop_event.is_set():
            self._refresh_route_opportunities(fee_rescore=True)

    def _estimate_network_fee(
        self,
        compute_units: int,
        accounts: tuple[str, ...] = (),
        *,
        discovery: SolanaProgramPoolDiscovery | None = None,
    ) -> NetworkFeeEstimate:
        """Estimate one-signature base and priority fees using free Solana RPC."""
        fee_discovery = discovery or self.onchain_discovery
        if fee_discovery is None:
            raise DexMarketDataError("Solana HTTP RPC is unavailable for fee estimation")
        now_monotonic = time.monotonic()
        account_key = tuple(sorted(set(accounts)))
        with self._network_fee_cache_lock:
            cached = self._recent_priority_fee_cache.get(account_key)
            if cached is None and account_key:
                # The cache warmer stores representative pools (one per route
                # leg), while a live route may contain alternate pools. Reuse
                # the freshest warmed sample whose account set is contained in
                # the live route instead of treating that as a cache miss.
                route_accounts = set(account_key)
                candidates = [
                    value for key, value in self._recent_priority_fee_cache.items()
                    if key and set(key).issubset(route_accounts)
                ]
                cached = max(candidates, key=lambda value: value[0], default=None)
        if cached is None or now_monotonic - cached[0] > self._network_fee_cache_seconds:
            # A companion crawler may have refreshed the shared disk cache since
            # this monitor started. Reload before spending an RPC request.
            self._load_priority_fee_cache()
            with self._network_fee_cache_lock:
                disk_cached = self._recent_priority_fee_cache.get(account_key)
                if disk_cached is None and account_key:
                    route_accounts = set(account_key)
                    candidates = [
                        value for key, value in self._recent_priority_fee_cache.items()
                        if key and set(key).issubset(route_accounts)
                    ]
                    disk_cached = max(candidates, key=lambda value: value[0], default=None)
            if disk_cached is not None and time.monotonic() - disk_cached[0] <= self._network_fee_cache_seconds:
                cached = disk_cached
        if cached is None or now_monotonic - cached[0] > self._network_fee_cache_seconds:
            rpc_started = time.perf_counter()
            try:
                samples = sorted(fee_discovery.recent_prioritization_fees(accounts))
            finally:
                self._record_stage("network_fee_rpc", rpc_started)
            # Use a conservative recent sample while avoiding a paid fee API.
            # A zero result means recent transactions needed no priority fee.
            percentile_index = max(0, math.ceil(len(samples) * 0.75) - 1)
            micro_lamports_per_compute_unit = (
                samples[percentile_index] if samples else 0
            )
            observed_at = _utc_now()
            fee_source = (
                "public Solana RPC, recent fees (75th percentile; "
                f"{urlsplit(fee_discovery.rpc_url).hostname})"
            )
            with self._network_fee_cache_lock:
                self._recent_priority_fee_cache[account_key] = (
                    time.monotonic(), micro_lamports_per_compute_unit, observed_at, fee_source
                )
            self._save_priority_fee_cache()
        else:
            micro_lamports_per_compute_unit = cached[1]
            observed_at = cached[2]
            fee_source = cached[3]

        priority_fee_lamports = (
            compute_units * micro_lamports_per_compute_unit + 999_999
        ) // 1_000_000
        return NetworkFeeEstimate(
            base_fee_lamports=5_000,
            priority_fee_lamports=priority_fee_lamports,
            compute_units=compute_units,
            micro_lamports_per_compute_unit=micro_lamports_per_compute_unit,
            sol_price_usd=None,
            observed_at=observed_at,
            source=fee_source,
        )

    def _live_mint_price_graph(self) -> dict[str, list[tuple[str, float]]]:
        """Build the live selected-pool price graph once for a route refresh."""
        selected = self._listener_selected_pool_addresses
        prices: dict[str, list[tuple[str, float]]] = defaultdict(list)
        markets = self._markets_for_pools_snapshot(selected)
        for market in markets:
            price = market.price_native
            if (
                market.onchain_last_update_at is None
                or price is None
                or not math.isfinite(float(price))
                or price <= 0
            ):
                continue
            prices[market.base_mint].append((market.quote_mint, float(price)))
            prices[market.quote_mint].append((market.base_mint, 1.0 / float(price)))
        return prices

    @staticmethod
    def _mint_price_in_sol_from_graph(
        mint: str, prices: Mapping[str, list[tuple[str, float]]]
    ) -> float | None:
        """Use the median of all shortest live price paths into wrapped SOL."""
        if mint == WRAPPED_SOL_MINT:
            return 1.0
        queue = deque([(mint, 1.0, frozenset({mint}))])
        shortest_sol_hops: int | None = None
        candidates: list[float] = []
        while queue:
            current, current_to_sol, path = queue.popleft()
            hops = len(path) - 1
            if hops >= 8 or (shortest_sol_hops is not None and hops >= shortest_sol_hops):
                continue
            for next_mint, current_to_next in prices.get(current, ()):
                if next_mint in path:
                    continue
                next_to_sol = current_to_sol * current_to_next
                next_hops = hops + 1
                if next_mint == WRAPPED_SOL_MINT:
                    if shortest_sol_hops is None:
                        shortest_sol_hops = next_hops
                    if next_hops == shortest_sol_hops and math.isfinite(next_to_sol) and next_to_sol > 0:
                        candidates.append(next_to_sol)
                    continue
                if shortest_sol_hops is None or next_hops < shortest_sol_hops:
                    queue.append((next_mint, next_to_sol, path | {next_mint}))
        if not candidates:
            return None
        candidates.sort()
        middle = len(candidates) // 2
        if len(candidates) % 2:
            return candidates[middle]
        return (candidates[middle - 1] + candidates[middle]) / 2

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
            token_in = market.metadata.token(leg.token_in)
            token_out = market.metadata.token(leg.token_out)
            decimals_in = token_in.decimals
            decimals_out = token_out.decimals
            pool_fee_mint = leg.pool_fee_mint or leg.token_in
            pool_fee_decimals = (
                decimals_in if pool_fee_mint == leg.token_in
                else decimals_out if pool_fee_mint == leg.token_out
                else market.metadata.token(pool_fee_mint).decimals
            )
            creator_fee_mint = leg.creator_fee_mint or leg.token_in
            creator_fee_decimals = (
                decimals_in if creator_fee_mint == leg.token_in
                else decimals_out if creator_fee_mint == leg.token_out
                else market.metadata.token(creator_fee_mint).decimals
            )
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
                    "pool_creator_fee_raw": leg.creator_fee_amount,
                    "pool_creator_fee": leg.creator_fee_amount / 10**creator_fee_decimals,
                    "pool_creator_fee_mint": creator_fee_mint,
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

    def _prepare_route_refresh_locked(self) -> _RouteRefreshSnapshot:
        """Snapshot stable route topology and executable state for dirty routes."""
        readiness_started = time.perf_counter()
        now = _utc_now()
        registry = DexPoolRegistry()
        executable_markets = self._executable_pool_markets(now)
        self.stats.route_quote_ready_pool_count_last = len(executable_markets)
        mint_index_signature = tuple(sorted(
            (market.metadata.address, tuple(sorted(market.metadata.mints)))
            for market in executable_markets
        ))
        if mint_index_signature != self._route_mint_index_signature:
            addresses_by_mint: dict[str, list[str]] = {}
            for address, mints in mint_index_signature:
                for mint in mints:
                    addresses_by_mint.setdefault(mint, []).append(address)
            self._route_mint_index = {
                mint: tuple(addresses) for mint, addresses in addresses_by_mint.items()
            }
            self._route_mint_index_signature = mint_index_signature
        registry.replace_snapshot(executable_markets, mint_index=self._route_mint_index)
        self.stats.route_quote_ready_mint_count_last = len(self._route_mint_index)
        listener_markets, listener_routes = self._listener_graph_plan()
        selected_pool_addresses = set(self._listener_selected_pool_addresses)
        topology_markets = tuple(
            market for market in listener_markets
            if market.pool_address in selected_pool_addresses
        )
        eligible_mints = sorted(
            {
                mint
                for market in topology_markets
                for mint in (
                    market.base_mint,
                    market.quote_mint,
                )
            }
        )
        if self.route_base_mints is not None:
            eligible_mints = [mint for mint in eligible_mints if mint in self.route_base_mints]
        if listener_routes is not self._listener_route_keys_source:
            self._listener_route_keys = tuple(listener_routes)
            self._listener_route_keys_source = listener_routes
        listener_route_keys = self._listener_route_keys
        matrix_rebuilt = False
        self._record_stage("route_quote_readiness", readiness_started)
        graph_signature = (
            tuple(sorted(
                (
                    market.pool_address,
                    market.base_mint,
                    market.quote_mint,
                    market.dex_id,
                )
                for market in topology_markets
            )),
            tuple(sorted(self.route_base_mints)) if self.route_base_mints is not None else None,
            self.route_graph_max_depth,
            listener_route_keys,
        )
        if graph_signature != self._route_matrix_signature:
            initial_matrix_build = self._route_matrix_signature is None
            matrix_rebuilt = True
            self._route_boundary_failure_cache.clear()
            cycle_search_started = time.perf_counter()
            routes: dict[str, Any] = {}
            market_by_pool = {
                market.pool_address: market for market in topology_markets
            }
            for candidate_pools in listener_routes:
                if len(candidate_pools) < 2 or any(not leg for leg in candidate_pools):
                    continue
                representative_path = tuple(leg[0] for leg in candidate_pools)
                if any(address not in market_by_pool for address in representative_path):
                    continue
                for start in eligible_mints:
                    if start not in (market_by_pool[representative_path[0]].base_mint, market_by_pool[representative_path[0]].quote_mint):
                        continue
                    mint_path = [start]
                    current = start
                    valid = True
                    for address in representative_path:
                        market = market_by_pool[address]
                        if current not in (market.base_mint, market.quote_mint):
                            valid = False
                            break
                        current = market.quote_mint if current == market.base_mint else market.base_mint
                        mint_path.append(current)
                    if valid and current == start:
                        template_route = SwapRoute(start, start, representative_path, candidate_pools)
                        route_id = f"{start}:template:" + ">".join(mint_path)
                        routes[route_id] = template_route
            self._record_stage("route_cycle_search", cycle_search_started)
            self._route_matrix = routes
            self._route_pool_to_ids = defaultdict(set)
            for route_id, route in routes.items():
                for pool_address in route.pool_addresses:
                    self._route_pool_to_ids[pool_address].add(route_id)
            removed_ids = set(self._route_result_cache) - set(routes)
            for route_id in removed_ids:
                self._route_result_cache.pop(route_id, None)
                self._route_stale_ids.discard(route_id)
                self._route_dirty_ids.discard(route_id)
            self._route_dirty_ids.update(set(routes) - set(self._route_result_cache))
            self._route_matrix_signature = graph_signature
            self.stats.route_matrix_rebuild_count += 1
            if initial_matrix_build:
                logger.warning(
                    "Initial route matrix built: cycle_candidates=%d routes=%d pools=%d base_mints=%d max_hops=%d",
                    len(listener_routes),
                    len(routes),
                    len(topology_markets),
                    len(eligible_mints),
                    self.route_graph_max_depth,
                )
        self.stats.route_calculation_count_last = len(self._route_matrix)

        with self._route_schedule_lock:
            force_all = self._route_force_all_dirty
            dirty_pools = set(self._route_dirty_pool_addresses)
            dirty_ids = set(self._route_dirty_ids)
            fee_rescore = self._route_fee_rescore_pending
            versions = dict(self._route_pool_versions)
            topology_version = self._route_topology_version
            self._route_force_all_dirty = False
            self._route_dirty_pool_addresses.clear()
            self._route_dirty_ids.clear()
            self._route_fee_rescore_pending = False
        for pool_address in dirty_pools:
            dirty_ids.update(self._route_pool_to_ids.get(pool_address, ()))
        if force_all:
            dirty_ids.update(self._route_matrix)
        dirty_ids.intersection_update(self._route_matrix)
        if fee_rescore:
            self._route_stale_ids.update(self._route_result_cache)
        self._route_stale_ids.update(dirty_ids)
        if matrix_rebuilt:
            self._route_stale_ids.difference_update(
                (set(self._route_result_cache) & set(self._route_matrix)) - dirty_ids
            )
        self.stats.route_dirty_count_last = len(dirty_ids)
        self.stats.route_stale_count = len(self._route_stale_ids)
        routes_to_evaluate = tuple(
            (route_id, self._route_matrix[route_id])
            for route_id in sorted(dirty_ids)
        )
        return _RouteRefreshSnapshot(
            registry,
            routes_to_evaluate,
            versions,
            topology_version,
            fee_rescore,
            matrix_rebuilt,
        )

    def _evaluate_route_opportunities(
        self, snapshot: _RouteRefreshSnapshot
    ) -> dict[str, dict[str, Any]]:
        """Evaluate dirty routes against an immutable registry snapshot."""
        registry = snapshot.registry
        routes = snapshot.routes
        self.stats.route_evaluated_count_last = 0
        now = _utc_now()
        evaluation_started = time.perf_counter()
        evaluator = RouteEvaluator(
            registry,
            # Subscription data remains valid while the account subscription
            # is live; each account's latest known state remains usable when unchanged.
            max_state_age=pd.Timedelta(days=3650),
            max_slot_skew=None,
        )
        opportunities: dict[str, dict[str, Any]] = {}
        mint_price_graph = self._live_mint_price_graph()
        mint_price_cache: dict[str, float | None] = {}
        start_mint_decimals_cache: dict[str, int] = {}

        def start_mint_price_in_sol(mint: str) -> float | None:
            if mint not in mint_price_cache:
                mint_price_cache[mint] = self._mint_price_in_sol_from_graph(
                    mint, mint_price_graph
                )
            return mint_price_cache[mint]

        def start_mint_decimals(mint: str) -> int:
            if mint not in start_mint_decimals_cache:
                start_market = registry.markets_for_mint(mint)[0]
                start_mint_decimals_cache[mint] = (
                    start_market.metadata.token_a.decimals
                    if mint == start_market.metadata.token_a.mint
                    else start_market.metadata.token_b.decimals
                )
            return start_mint_decimals_cache[mint]

        dlmm_depth_cache: dict[tuple[str, str], tuple[int, str | None]] = {}
        quote_ready_pool_addresses = {
            market.metadata.address for market in registry.markets()
        }

        def unavailable_route_row(
            route_id: str, route: SwapRoute, reason: str,
            *, quote_stage: str = "not_quote_ready",
            route_checked: bool = True,
        ) -> dict[str, Any]:
            return {
                "route_id": route_id,
                "pool_addresses": list(route.pool_addresses),
                "start_mint": route.start_mint,
                "end_mint": route.end_mint,
                "all_in_available": False,
                "all_in_unavailable_reason": reason,
                "quote_search_skipped": True,
                "sample_quotes": [],
                "maximum_input_raw": 0,
                "maximum_input": 0.0,
                "best_size_raw": None,
                "best_size": None,
                "amount_in_raw": None,
                "amount_out_raw": None,
                "profit_raw": None,
                "amount_in": None,
                "amount_out": None,
                "profit": None,
                "profit_mint": route.start_mint,
                "profit_decimals": 0,
                "return_bps": None,
                "total_price_impact_bps": None,
                "freshness_seconds": 0.0,
                "legs": [],
                "network_fee_sol": None,
                "network_fee_lamports": None,
                "network_priority_fee_lamports": None,
                "network_costs_excluded": True,
                "_gross_candidate_quotes": (),
                "_quote_stage": quote_stage,
                "_route_checked": route_checked,
                "_quoteability_failure_reason": (
                    reason if quote_stage == "no_quoteable_size" else None
                ),
                "_start_mint_price_in_sol": None,
                "_pool_versions": {
                    address: snapshot.pool_versions.get(address, 0)
                    for address in route.pool_addresses
                },
                "_computed_monotonic": time.monotonic(),
            }

        for route_id, route in routes:
            # Routes and the quote registry can advance independently. A route
            # retained from discovery may therefore outlive one of its pools;
            # classify it as unavailable before the directional prefilter calls
            # registry.get(), which intentionally raises for unknown pools.
            missing_quote_ready_pools = (
                [str(tuple(address for address in leg if address not in quote_ready_pool_addresses)) for leg in route.candidate_pools
                 if not any(address in quote_ready_pool_addresses for address in leg)]
                if route.candidate_pools is not None else
                [address for address in route.pool_addresses if address not in quote_ready_pool_addresses]
            )
            if missing_quote_ready_pools:
                opportunities[route_id] = unavailable_route_row(
                    route_id,
                    route,
                    "route pool state is not quote-ready: "
                    + ", ".join(missing_quote_ready_pools),
                )
                continue
            if route.candidate_pools is not None:
                ready_candidate_pools = tuple(
                    tuple(
                        address for address in candidates
                        if address in quote_ready_pool_addresses
                    )
                    for candidates in route.candidate_pools
                )
                ready_representative = tuple(candidates[0] for candidates in ready_candidate_pools)
                route = SwapRoute(
                    route.start_mint,
                    route.end_mint,
                    ready_representative,
                    ready_candidate_pools,
                )
            # DAMM directions are independent: establish the mint entering each
            # DAMM leg and only suppress a route on a confirmed zero-depth result.
            route_mint = route.start_mint
            blocked_direction: tuple[str, str] | None = None
            for pool_address in (() if route.candidate_pools is not None else route.pool_addresses):
                market = registry.get(pool_address)
                if not market.metadata.has_mint(route_mint):
                    break
                if isinstance(market.state.state, MeteoraDammV2CompoundingState):
                    version = snapshot.pool_versions.get(pool_address, 0)
                    key = (pool_address, route_mint, version)
                    # Keep only the active state generation for this pool and
                    # direction; unrelated pool updates leave this cache intact.
                    for stale_key in tuple(self._damm_direction_quoteability_cache):
                        if stale_key[0] == pool_address and stale_key[1] == route_mint and stale_key[2] != version:
                            self._damm_direction_quoteability_cache.pop(stale_key, None)
                    quoteable = self._damm_direction_quoteability_cache.get(key)
                    if quoteable is None:
                        try:
                            coefficients = market.adapter.swap_coefficients(
                                market.metadata, market.state, route_mint, now=now
                            )
                            capacity = market.adapter.maximum_input(
                                market.metadata, market.state, route_mint
                            )
                            if coefficients is None:
                                # Fee or quote state is incomplete; defer to the
                                # established route evaluator for this snapshot.
                                quoteable = None
                            elif capacity <= 0:
                                quoteable = False
                            else:
                                one_pool = SwapRoute(
                                    route_mint, market.metadata.other_token(route_mint).mint,
                                    (pool_address,),
                                )
                                quoteable = maximum_quoteable_input(
                                    evaluator, one_pool, minimum_input=1,
                                    maximum_input=capacity, now=now,
                                ) > 0
                            if quoteable is not None:
                                self._damm_direction_quoteability_cache[key] = quoteable
                        except (KeyError, UnsupportedPoolState):
                            quoteable = None
                    if quoteable is False:
                        blocked_direction = (pool_address, route_mint)
                        break
                route_mint = market.metadata.other_token(route_mint).mint
            if blocked_direction is not None:
                opportunities[route_id] = unavailable_route_row(
                    route_id, route,
                    f"DAMM v2 direction is unquoteable: {blocked_direction[0]} "
                    f"({blocked_direction[1]} input)",
                    quote_stage="damm_direction_prefilter",
                    route_checked=False,
                )
                logger.debug(
                    "DAMM directional prefilter skipped route %s at pool %s input %s",
                    route_id, blocked_direction[0], blocked_direction[1],
                )
                continue
            # Count at the point a route actually enters the evaluator loop,
            # so a later exception in this route or result publication cannot
            # leave the UI's checked total behind the work already performed.
            self.stats.route_profitability_funnel_total["checked"] += 1
            self.stats.route_evaluated_count_last += 1
            self.stats.route_evaluated_count_total += 1
            self.stats.route_calculation_count_total += 1
            route_started = time.perf_counter()
            route_cpu_started = time.thread_time()
            route_quote_calls_before = evaluator.quote_call_count
            route_leg_cache_hits_before = evaluator.quote_leg_cache_hits
            route_leg_cache_misses_before = evaluator.quote_leg_cache_misses
            route_adapter_ms_before = {
                address: evaluator.quote_adapter_ms.get(address, 0.0)
                for address in route.pool_addresses
            }
            pool_version_key = tuple(
                (address, snapshot.pool_versions.get(address, 0))
                for address in route.pool_addresses
            )
            cached_boundary_failure = self._route_boundary_failure_cache.get(route_id)
            if cached_boundary_failure is not None:
                cached_versions, cached_reason = cached_boundary_failure
                if cached_versions == pool_version_key:
                    opportunities[route_id] = unavailable_route_row(
                        route_id,
                        route,
                        cached_reason,
                        quote_stage="no_quoteable_size",
                    )
                    continue
                self._route_boundary_failure_cache.pop(route_id, None)
            quote_depth_ms = network_fee_ms = sample_quote_ms = optimizer_ms = 0.0
            networked_sample_quote_ms = 0.0
            decimals = start_mint_decimals(route.start_mint)
            unit = 10**decimals
            wallet_balance_wsol_raw = self._route_wallet_wsol_raw
            start_token_price_in_sol = start_mint_price_in_sol(route.start_mint)
            wallet_budget_available = (
                wallet_balance_wsol_raw is not None
                and wallet_balance_wsol_raw > 0
                and start_token_price_in_sol is not None
                and start_token_price_in_sol > 0
            )
            if wallet_budget_available:
                wallet_budget_sol = wallet_balance_wsol_raw / 1_000_000_000
                if self._route_max_trade_input_raw is not None:
                    wallet_budget_sol = min(
                        wallet_budget_sol,
                        self._route_max_trade_input_raw / 1_000_000_000,
                    )
                wallet_balance_input = math.floor(
                    wallet_budget_sol / start_token_price_in_sol
                    * unit
                )
                sample_inputs = tuple(sorted({
                    max(1, wallet_balance_input * share_bps // 10_000)
                    for share_bps in ROUTE_SAMPLE_BALANCE_BPS
                }))
            else:
                # Keep the unavailable row shape valid while ensuring no quote
                # or optimization work runs without a current wallet budget.
                sample_inputs = (1,)
            marginal_product = 1.0
            marginal_rates: list[float] = []
            marginal_mint = route.start_mint
            marginal_prefilter_safe = True
            damm_bound_used = False
            repeated_pool_route = len(set(route.pool_addresses)) != len(route.pool_addresses)
            # For a template, use the best marginal rate among ready candidate
            # pools on each directed mint leg. The product of these per-leg
            # maxima is an upper bound for every concrete pool assignment, so
            # a product <= 1 safely rules out a positive marginal return.
            pool_legs = (
                route.candidate_pools
                if route.candidate_pools is not None
                else tuple((address,) for address in route.pool_addresses)
            )
            for candidate_addresses in pool_legs:
                leg_max_rate: float | None = None
                leg_output_mint: str | None = None
                for pool_address in candidate_addresses:
                    try:
                        market = registry.get(pool_address)
                    except KeyError:
                        # This candidate is not quote-ready in the current
                        # registry and therefore cannot participate this pass.
                        continue
                    if (
                        not market.metadata.active
                        or not market.metadata.has_mint(marginal_mint)
                    ):
                        continue
                    output_mint = market.metadata.other_token(marginal_mint).mint
                    if leg_output_mint is not None and output_mint != leg_output_mint:
                        marginal_prefilter_safe = False
                        break
                    leg_output_mint = output_mint
                    if isinstance(market.adapter, MeteoraDammV2QuoteAdapter):
                        marginal_rate = evaluator.marginal_exchange_rate(
                            pool_address, marginal_mint, now=now, fee_free_damm=True
                        )
                        damm_bound_used = True
                    else:
                        marginal_rate = evaluator.marginal_exchange_rate(
                            pool_address, marginal_mint, now=now
                        )
                    if marginal_rate is None:
                        marginal_prefilter_safe = False
                        break
                    leg_max_rate = (
                        marginal_rate if leg_max_rate is None
                        else max(leg_max_rate, marginal_rate)
                    )
                if not marginal_prefilter_safe or leg_max_rate is None or leg_output_mint is None:
                    marginal_prefilter_safe = False
                    marginal_product = math.nan
                    break
                marginal_rates.append(leg_max_rate)
                marginal_product *= leg_max_rate
                marginal_mint = leg_output_mint
            # Reusing a pool couples its later price and fee state to an earlier
            # leg, so the independent-pool product proof does not apply.
            if repeated_pool_route:
                marginal_prefilter_safe = False
            marginal_passed = (
                marginal_prefilter_safe
                and math.isfinite(marginal_product)
                and marginal_product > 1.0
            )
            skip_reason: str | None = None
            skip_stage: str | None = None
            max_possible_profit_raw: float | None = None
            cached_network_cost_raw: int | None = None
            if not marginal_passed:
                if marginal_prefilter_safe and math.isfinite(marginal_product):
                    skip_reason = (
                        "marginal pool exchange-rate product "
                        f"{marginal_product:.12g} is ≤ 1"
                    )
                    stage_key = (
                        "skipped_damm_upper_bound" if damm_bound_used
                        else "skipped_conventional_marginal"
                    )
                else:
                    skip_reason = "marginal exchange-rate product could not be established"
                    stage_key = "skipped_unknown_marginal"
                skip_stage = "marginal_prefilter"
                self.stats.route_profitability_funnel_total[stage_key] = (
                    self.stats.route_profitability_funnel_total.get(stage_key, 0) + 1
                )
            elif not wallet_budget_available:
                skip_reason = (
                    "current wallet SOL balance or starting-token SOL price is unavailable"
                )
                skip_stage = "wallet_budget"
            else:
                compute_units = 50_000 + 120_000 * len(route.pool_addresses)
                with self._network_fee_cache_lock:
                    cached_fee = self._network_fee_cache.get((compute_units, tuple(sorted(route.pool_addresses))))
                if (
                    cached_fee is not None
                    and time.monotonic() - cached_fee[0] <= self._network_fee_cache_seconds
                    and cached_fee[1] is not None
                ):
                    route_start_mint_price_in_sol = start_mint_price_in_sol(route.start_mint)
                    if route_start_mint_price_in_sol is not None and route_start_mint_price_in_sol > 0:
                        network_fee_sol = cached_fee[1].lamports / 1_000_000_000
                        cached_network_cost_raw = math.ceil(
                            network_fee_sol / route_start_mint_price_in_sol * unit
                        )
                        max_possible_profit_raw = max(sample_inputs) * (
                            marginal_product - 1.0
                        )
                        if max_possible_profit_raw <= cached_network_cost_raw:
                            skip_reason = (
                                "maximum marginal profit does not cover the cached "
                                "network transaction cost"
                            )
                            skip_stage = "network_prefilter"
            if skip_reason is not None:
                opportunities[route_id] = {
                    "route_id": route_id,
                    "pool_addresses": list(route.pool_addresses),
                    "start_mint": route.start_mint,
                    "end_mint": route.end_mint,
                    "all_in_available": False,
                    "all_in_unavailable_reason": f"{skip_reason}; quote search skipped",
                    "quote_search_skipped": True,
                    "marginally_unprofitable": marginal_product <= 1.0,
                    "marginally_profitable": marginal_passed,
                    "_quote_stage": "skipped_before_search",
                    "_skip_stage": skip_stage or "other",
                    "_wallet_budget_available": wallet_budget_available,
                    "_network_prefilter_passed": not (
                        skip_reason is not None
                        and cached_network_cost_raw is not None
                        and max_possible_profit_raw is not None
                        and max_possible_profit_raw <= cached_network_cost_raw
                    ),
                    "marginal_rate_product": marginal_product,
                    "marginal_rates": marginal_rates,
                    "damm_upper_bound_used": damm_bound_used,
                    "repeated_pool_marginal_bypass": repeated_pool_route,
                    "maximum_marginal_profit_raw": max_possible_profit_raw,
                    "cached_network_cost_raw": cached_network_cost_raw,
                    "sample_quotes": [],
                    "maximum_input_raw": 0,
                    "maximum_input": 0.0,
                    "best_size_raw": None,
                    "best_size": None,
                    "amount_in_raw": None,
                    "amount_out_raw": None,
                    "profit_raw": None,
                    "amount_in": None,
                    "amount_out": None,
                    "profit": None,
                    "profit_mint": route.start_mint,
                    "profit_decimals": decimals,
                    "return_bps": None,
                    "total_price_impact_bps": None,
                    "freshness_seconds": 0.0,
                    "legs": [],
                    "network_fee_sol": None,
                    "net_profit_sol": None,
                    "network_costs_excluded": True,
                    "_gross_candidate_quotes": (),
                    "_start_mint_price_in_sol": None,
                    "_pool_versions": {
                        address: snapshot.pool_versions.get(address, 0)
                        for address in route.pool_addresses
                    },
                    "_computed_monotonic": time.monotonic(),
                }
                continue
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
            elif isinstance(first_state, RaydiumCpmmQuoteState):
                maximum_input = (
                    first_state.reserve_a
                    if route.start_mint == first_market.metadata.token_a.mint
                    else first_state.reserve_b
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
                maximum_input = first_market.adapter.maximum_input(
                    first_market.metadata, first_market.state, route.start_mint
                )
            elif isinstance(first_state, ConcentratedLiquidityState):
                maximum_input = first_market.adapter.maximum_input(
                    first_market.metadata, first_market.state, route.start_mint
                )
            else:
                continue
            if maximum_input <= 0 and not isinstance(first_state, MeteoraSdkQuoteState):
                # Keep an unavailable row for this route. Omitting it would
                # leave an older cached result marked stale forever after a
                # pool update shrinks its quoteable depth to zero.
                maximum_input = 0
            first_pool_maximum_input = maximum_input
            # Search up to the lower of the wallet's balance-based budget and
            # the configured trade cap. The 95% sample remains a display point,
            # not the optimization boundary.
            route_trade_maximum_input = (
                wallet_balance_input if wallet_budget_available else max(sample_inputs)
            )
            quote_depth_started = time.perf_counter()
            quote_depth_cpu_started = time.thread_time()
            depth_quote_calls_before = evaluator.quote_call_count
            depth_adapter_ms_before = {
                address: evaluator.quote_adapter_ms.get(address, 0.0)
                for address in route.pool_addresses
            }
            depth_probe_count = 0
            depth_probe_quoteable_count = 0
            depth_probe_elapsed_ms = 0.0
            depth_probe_cpu_ms = 0.0
            depth_probe_max_ms = 0.0
            depth_probe_errors: Counter[str] = Counter()
            depth_probe_messages: Counter[str] = Counter()
            depth_probe_slowest: list[dict[str, Any]] = []

            def record_depth_probe(
                amount: int,
                quoteable: bool,
                elapsed_ms: float,
                cpu_ms: float,
                error: str | None,
                *,
                phase: str = "depth-search",
            ) -> None:
                nonlocal depth_probe_count, depth_probe_quoteable_count
                nonlocal depth_probe_elapsed_ms, depth_probe_cpu_ms, depth_probe_max_ms
                depth_probe_count += 1
                depth_probe_quoteable_count += int(quoteable)
                depth_probe_elapsed_ms += elapsed_ms
                depth_probe_cpu_ms += cpu_ms
                depth_probe_max_ms = max(depth_probe_max_ms, elapsed_ms)
                if error:
                    depth_probe_errors[error.partition(":")[0]] += 1
                    depth_probe_messages[error.partition(":")[2].strip()] += 1
                if (
                    len(depth_probe_slowest) >= 3
                    and elapsed_ms <= depth_probe_slowest[-1]["elapsed_ms"]
                ):
                    return
                depth_probe_slowest.append(
                    {
                        "phase": phase,
                        "amount_in_raw": amount,
                        "quoteable": quoteable,
                        "elapsed_ms": elapsed_ms,
                        "cpu_ms": cpu_ms,
                        "error": error[:160] if error else None,
                    }
                )
                depth_probe_slowest.sort(
                    key=lambda probe: probe["elapsed_ms"], reverse=True
                )
                del depth_probe_slowest[3:]

            # The route-size search starts here, before the optional optimizer.
            # A route can be searched and found to have no quoteable size, so
            # this must not depend on whether optimize_route later runs.
            quote_search_attempted = True
            maximum_input = maximum_quoteable_input(
                evaluator,
                route,
                minimum_input=1,
                maximum_input=min(first_pool_maximum_input, route_trade_maximum_input),
                sample_inputs=sample_inputs,
                now=now,
                probe_callback=record_depth_probe,
            )
            if maximum_input <= 0 and depth_error is None:
                fallback_amount = min(sample_inputs)
                fallback_started = time.perf_counter()
                fallback_cpu_started = time.thread_time()
                fallback_quoteable = False
                fallback_error = None
                try:
                    evaluator.quote(route, fallback_amount, now=now)
                    fallback_quoteable = True
                except (KeyError, ValueError) as exc:
                    depth_error = str(exc)
                    fallback_error = f"{type(exc).__name__}: {exc}"
                finally:
                    record_depth_probe(
                        fallback_amount,
                        fallback_quoteable,
                        (time.perf_counter() - fallback_started) * 1000.0,
                        (time.thread_time() - fallback_cpu_started) * 1000.0,
                        fallback_error,
                        phase="failure-detail",
                    )
            quote_depth_ms = (time.perf_counter() - quote_depth_started) * 1000.0
            quote_depth_cpu_ms = (time.thread_time() - quote_depth_cpu_started) * 1000.0
            depth_quote_calls = evaluator.quote_call_count - depth_quote_calls_before
            depth_pool_adapter_timings = [
                {
                    "pool_address": address,
                    "adapter": type(registry.get(address).adapter).__name__,
                    "ms": max(
                        0.0,
                        evaluator.quote_adapter_ms.get(address, 0.0)
                        - depth_adapter_ms_before.get(address, 0.0),
                    ),
                }
                for address in route.pool_addresses
            ]
            depth_adapter_ms = sum(
                item["ms"] for item in depth_pool_adapter_timings
            )
            boundary_error = "DAMM v2 swap exceeds the lower price boundary"
            if (
                maximum_input <= 0
                and depth_probe_count > 0
                and depth_probe_quoteable_count == 0
                and depth_probe_messages == Counter({boundary_error: depth_probe_count})
            ):
                self._route_boundary_failure_cache[route_id] = (
                    pool_version_key,
                    boundary_error,
                )
                opportunities[route_id] = unavailable_route_row(
                    route_id,
                    route,
                    f"cached quote failure until pool state changes: {boundary_error}",
                    quote_stage="no_quoteable_size",
                )
                continue
            route_depth_error = (
                None
                if maximum_input >= min(sample_inputs)
                else depth_error or "no quoteable input within the complete route's current depth"
            )
            network_fee_started = time.perf_counter()
            # The priority-fee warmer keys template routes by one
            # representative pool per leg. Keep the live lookup on that same
            # key even when quoting selected a different concrete pool from a
            # leg's candidate set.
            fee_accounts = (
                tuple(leg[0] for leg in route.candidate_pools if leg)
                if route.candidate_pools is not None
                else route.pool_addresses
            )
            route_network_fee = self._network_fee_for_route(
                route_id, 50_000 + 120_000 * len(route.pool_addresses),
                fee_accounts,
            )
            network_estimate, network_error = route_network_fee
            route_start_mint_price_in_sol = start_mint_price_in_sol(route.start_mint)
            network_fee_sol = (
                network_estimate.lamports / 1_000_000_000
                if network_estimate is not None
                else None
            )
            network_cost_raw = None
            if (
                network_estimate is not None
                and network_fee_sol is not None
                and route_start_mint_price_in_sol is not None
                and route_start_mint_price_in_sol > 0
            ):
                network_cost_raw = math.ceil(
                    network_fee_sol / route_start_mint_price_in_sol * unit
                )
            if network_estimate is not None and network_cost_raw is None:
                network_error = "starting asset cannot be priced in SOL from live pools"
            network_fee_ms = (time.perf_counter() - network_fee_started) * 1000.0
            sample_rows: list[dict[str, Any]] = []
            quote_failure_reason = depth_error
            sample_quote_started = time.perf_counter()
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
                        "amount_out_before_network_raw": quote.amount_out,
                        "profit_before_network": quote.net_profit / unit,
                        "return_before_network_bps": quote.net_return_bps,
                        "total_price_impact_bps": quote.total_price_impact_bps,
                        "legs": self._serialize_route_quote(quote, registry, now)[0],
                    }
                )
            sample_quote_ms = (time.perf_counter() - sample_quote_started) * 1000.0

            optimized = None
            all_in_reason = network_error or quote_failure_reason or route_depth_error
            optimizer_started = time.perf_counter()
            optimization_minimum_input = max(1, min(sample_inputs) // 10)
            if maximum_input >= optimization_minimum_input:
                fee_boundaries = [tier.minimum_input for tier in first_market.metadata.fee_tiers]
                # Route sizing targets the configured dashboard trade samples,
                # not the pool's full reserve depth. This avoids spending quote
                # work optimizing sizes far beyond the small trades we use.
                optimization_maximum_input = min(maximum_input, max(sample_inputs))
                try:
                    optimized = optimize_route(
                        evaluator,
                        route,
                        minimum_input=optimization_minimum_input,
                        maximum_input=optimization_maximum_input,
                        sample_inputs=sample_inputs,
                        fee_tier_boundaries=fee_boundaries,
                        costs=RouteCostModel(),
                        now=now,
                    )
                    if optimized.best_quote is None:
                        all_in_reason = quote_failure_reason or optimized.unavailable_reason
                except (ValueError, KeyError) as exc:
                    all_in_reason = str(exc)
            optimizer_ms = (time.perf_counter() - optimizer_started) * 1000.0
            best_quote = optimized.best_quote if optimized is not None else None
            best_legs: list[dict[str, Any]] = []
            max_age = 0.0
            if best_quote is not None:
                best_legs, max_age = self._serialize_route_quote(best_quote, registry, now)
                logger.debug(
                    "Route quote estimate found: route=%s pools=%s input=%s output=%s "
                    "profit=%s return_bps=%.2f all_in=%s",
                    route_id,
                    ",".join(route.pool_addresses),
                    best_quote.amount_in / unit,
                    best_quote.amount_out / unit,
                    best_quote.gross_profit / unit,
                    best_quote.net_return_bps,
                    network_cost_raw is not None and network_estimate is not None,
                )
            quote_age = max(
                (
                    (now - registry.get(address).state.observed_at).total_seconds()
                    for address in route.pool_addresses
                ),
                default=0.0,
            )
            best_input_raw = best_quote.amount_in if best_quote is not None else None
            best_output_raw = best_quote.amount_out if best_quote is not None else None
            best_profit_raw = best_quote.gross_profit if best_quote is not None else None
            if best_quote is None and not all_in_reason:
                available_samples = sum(bool(sample.get("available")) for sample in sample_rows)
                all_in_reason = (
                    f"route optimizer returned no quote despite {available_samples} available sample quote(s)"
                    if available_samples
                    else "route optimizer returned no quote and no failure reason"
                )
            network_base_fee = network_estimate.base_fee_lamports if network_estimate else None
            network_priority_fee = (
                network_estimate.priority_fee_lamports if network_estimate else None
            )
            network_observed_at = (
                network_estimate.observed_at.isoformat() if network_estimate else None
            )
            route_total_ms = (time.perf_counter() - route_started) * 1000.0
            timed_phase_ms = (
                quote_depth_ms
                + network_fee_ms
                + sample_quote_ms
                + optimizer_ms
            )
            with self._route_evaluation_samples_lock:
                self._route_evaluation_samples.append(
                    {
                        "at": time.monotonic(),
                        "route_id": route_id,
                        "start_mint": route.start_mint,
                        "pool_addresses": list(route.pool_addresses),
                        "pool_protocols": [
                            registry.get(address).metadata.protocol.value
                            for address in route.pool_addresses
                        ],
                        "hop_count": len(route.pool_addresses),
                        "total_ms": route_total_ms,
                        "cpu_ms": (time.thread_time() - route_cpu_started) * 1000.0,
                        "quote_depth_ms": quote_depth_ms,
                        "quote_depth_cpu_ms": quote_depth_cpu_ms,
                        "maximum_input_raw": maximum_input,
                        "route_depth_error": route_depth_error,
                        "network_fee_ms": network_fee_ms,
                        "sample_quote_ms": sample_quote_ms,
                        "optimizer_ms": optimizer_ms,
                        "networked_sample_quote_ms": 0.0,
                        "other_ms": max(0.0, route_total_ms - timed_phase_ms),
                        "quote_calls": evaluator.quote_call_count - route_quote_calls_before,
                        "depth_quote_calls": depth_quote_calls,
                        "depth_probe_count": depth_probe_count,
                        "depth_probe_quoteable_count": depth_probe_quoteable_count,
                        "depth_probe_elapsed_ms": depth_probe_elapsed_ms,
                        "depth_probe_cpu_ms": depth_probe_cpu_ms,
                        "depth_probe_max_ms": depth_probe_max_ms,
                        "depth_probe_errors": dict(depth_probe_errors),
                        "depth_probe_slowest": depth_probe_slowest,
                        "depth_pool_adapter_timings": depth_pool_adapter_timings,
                        "depth_adapter_ms": depth_adapter_ms,
                        "depth_unattributed_ms": max(
                            0.0, quote_depth_ms - depth_adapter_ms
                        ),
                        "leg_quote_cache_hits": (
                            evaluator.quote_leg_cache_hits - route_leg_cache_hits_before
                        ),
                        "leg_quote_cache_misses": (
                            evaluator.quote_leg_cache_misses - route_leg_cache_misses_before
                        ),
                        "optimizer_method": optimized.method if optimized is not None else "skipped",
                        "optimizer_fallback_reason": (
                            optimized.fallback_reason if optimized is not None else None
                        ),
                        "pool_adapter_timings": [
                            {
                                "pool_address": address,
                                "adapter": type(registry.get(address).adapter).__name__,
                                "ms": max(
                                    0.0,
                                    evaluator.quote_adapter_ms.get(address, 0.0)
                                    - route_adapter_ms_before.get(address, 0.0),
                                ),
                            }
                            for address in route.pool_addresses
                        ],
                    }
                )
            opportunities[route_id] = {
                    "route_id": route_id,
                    # Publish the quote's concrete pool assignment so the UI,
                    # simulation, and execution consumers all refer to the
                    # same selected route. Keep candidates separately for UI
                    # inspection and state diagnostics.
                    "pool_addresses": list(
                        best_quote.route.pool_addresses if best_quote is not None else route.pool_addresses
                    ),
                    "candidate_pools": (
                        [list(leg) for leg in route.candidate_pools]
                        if route.candidate_pools is not None else None
                    ),
                    "start_mint": route.start_mint,
                    "end_mint": route.end_mint,
                    "all_in_available": False,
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
                        best_quote.net_profit / unit * route_start_mint_price_in_sol
                        if best_quote is not None and route_start_mint_price_in_sol is not None
                        else None
                    ),
                    "network_fee_lamports": (
                        network_estimate.lamports if network_estimate else None
                    ),
                    "network_base_fee_lamports": network_base_fee,
                    "network_priority_fee_lamports": network_priority_fee,
                    "priority_fee_micro_lamports_per_cu": (
                        network_estimate.micro_lamports_per_compute_unit
                        if network_estimate else None
                    ),
                    "priority_fee_compute_units": (
                        network_estimate.compute_units if network_estimate else None
                    ),
                    "network_fee_source": network_estimate.source if network_estimate else None,
                    "network_fee_observed_at": network_observed_at,
                    "network_costs_excluded": network_cost_raw is None,
                    "marginal_rate_product": marginal_product,
                    "marginally_profitable": marginal_passed,
                    "_quote_stage": (
                        "quoteable" if maximum_input > 0
                        else "no_quoteable_size"
                    ),
                    "_quoteability_failure_reason": (
                        (
                            depth_probe_messages.most_common(1)[0][0]
                            if depth_probe_messages else None
                        )
                        or depth_error
                        or route_depth_error
                        if maximum_input <= 0 else None
                    ),
                    "_quote_search_attempted": quote_search_attempted,
                    "_positive_gross_candidate": any(
                        quote.gross_profit > 0
                        for quote in (optimized.candidate_quotes if optimized else ())
                    ),
                    "_wallet_budget_available": wallet_budget_available,
                    "_network_prefilter_passed": not (
                        skip_reason is not None
                        and cached_network_cost_raw is not None
                        and max_possible_profit_raw is not None
                        and max_possible_profit_raw <= cached_network_cost_raw
                    ),
                    "_gross_candidate_quotes": (
                        optimized.candidate_quotes if optimized is not None else ()
                    ),
                    "_start_mint_price_in_sol": route_start_mint_price_in_sol,
                    "_pool_versions": {
                        pool_address: snapshot.pool_versions.get(pool_address, 0)
                        for pool_address in route.pool_addresses
                    },
                    "_computed_monotonic": time.monotonic(),
            }
        self._record_stage("route_opportunity_evaluation", evaluation_started)
        estimate_count = sum(
            row.get("amount_in_raw") is not None for row in opportunities.values()
        )
        logger.debug(
            "Route evaluation complete: evaluated=%d with_quote_estimate=%d",
            len(opportunities),
            estimate_count,
        )
        return opportunities

    def _apply_route_fee_score(
        self,
        row: dict[str, Any],
        registry: DexPoolRegistry,
        now: pd.Timestamp,
        estimate: NetworkFeeEstimate | None,
        error: str | None,
    ) -> None:
        """Re-score cached gross quotes with a fixed network fee, no pool calls."""
        route: Any = self._route_matrix.get(row["route_id"])
        candidates = row.get("_gross_candidate_quotes", ())
        if row.get("quote_search_skipped"):
            return

        def unavailable(reason: str) -> None:
            row.update({
                "all_in_available": False,
                "all_in_unavailable_reason": reason,
                "best_size_raw": None,
                "best_size": None,
                "amount_in_raw": None,
                "amount_out_raw": None,
                "profit_raw": None,
                "amount_in": None,
                "amount_out": None,
                "profit": None,
                "return_bps": None,
                "net_profit_sol": None,
                "network_costs_excluded": True,
            })
            for sample in row["sample_quotes"]:
                sample.pop("estimated_net_profit", None)
                sample.pop("estimated_net_profit_sol", None)
                sample.pop("estimated_net_return_bps", None)
                sample.pop("network_fee_sol", None)

        if route is None or estimate is None or not candidates:
            unavailable(
                error
                or row.get("all_in_unavailable_reason")
                or "route has no quoteable size"
            )
            row["network_fee_usd"] = estimate.usd if estimate else None
            row["network_fee_sol"] = estimate.lamports / 1_000_000_000 if estimate else None
            row["network_fee_lamports"] = estimate.lamports if estimate else None
            row["network_base_fee_lamports"] = estimate.base_fee_lamports if estimate else None
            row["network_priority_fee_lamports"] = estimate.priority_fee_lamports if estimate else None
            row["network_fee_source"] = estimate.source if estimate else None
            row["network_fee_observed_at"] = estimate.observed_at.isoformat() if estimate else None
            return
        unit = 10 ** int(row["profit_decimals"])
        start_mint_price_in_sol = row.get("_start_mint_price_in_sol")
        if start_mint_price_in_sol is None or start_mint_price_in_sol <= 0:
            unavailable("starting asset cannot be priced in SOL from live pools")
            return
        network_fee_sol = estimate.lamports / 1_000_000_000
        network_cost_raw = math.ceil(network_fee_sol / start_mint_price_in_sol * unit)
        scored = max(
            candidates,
            key=lambda quote: (
                max(0, quote.amount_out - network_cost_raw) - quote.amount_in,
                quote.amount_in,
            ),
        )
        net_output_raw = max(0, scored.amount_out - network_cost_raw)
        net_profit_raw = net_output_raw - scored.amount_in
        if net_profit_raw <= 0:
            # Zero input is the no-trade candidate: it always dominates a
            # route that loses after network costs.
            row.update({
                "all_in_available": True,
                "all_in_unavailable_reason": None,
                "no_trade": True,
                "best_size_raw": 0,
                "best_size": 0.0,
                "amount_in_raw": 0,
                "amount_out_raw": 0,
                "profit_raw": 0,
                "amount_in": 0.0,
                "amount_out": 0.0,
                "profit": 0.0,
                "return_bps": 0.0,
                "total_price_impact_bps": 0.0,
                "legs": [],
                "net_profit_sol": 0.0,
                # Keep the estimated costs visible even though the selected
                # action is no-trade. The route funnel uses these fee fields
                # to check whether gross quote candidates remain profitable.
                "network_fee_usd": estimate.usd,
                "network_fee_sol": network_fee_sol,
                "network_fee_lamports": estimate.lamports,
                "network_base_fee_lamports": estimate.base_fee_lamports,
                "network_priority_fee_lamports": estimate.priority_fee_lamports,
                "network_fee_source": estimate.source,
                "network_fee_observed_at": estimate.observed_at.isoformat(),
                "network_costs_excluded": False,
            })
            return
        row.update({
            "all_in_available": True,
            "all_in_unavailable_reason": None,
            "no_trade": False,
            "best_size_raw": scored.amount_in,
            "best_size": scored.amount_in / unit,
            "amount_in_raw": scored.amount_in,
            "amount_out_raw": scored.amount_out,
            "profit_raw": net_profit_raw,
            "amount_in": scored.amount_in / unit,
            "amount_out": scored.amount_out / unit,
            "profit": net_profit_raw / unit,
            "return_bps": net_profit_raw / scored.amount_in * 10_000,
            "total_price_impact_bps": scored.total_price_impact_bps,
            "legs": self._serialize_route_quote(scored, registry, now)[0],
            "net_profit_sol": net_profit_raw / unit * start_mint_price_in_sol,
            "network_fee_usd": estimate.usd,
            "network_fee_sol": network_fee_sol,
            "network_fee_lamports": estimate.lamports,
            "network_base_fee_lamports": estimate.base_fee_lamports,
            "network_priority_fee_lamports": estimate.priority_fee_lamports,
            "network_fee_source": estimate.source,
            "network_fee_observed_at": estimate.observed_at.isoformat(),
            "network_costs_excluded": False,
        })
        for sample in row["sample_quotes"]:
            if not sample.get("available"):
                continue
            amount_in = int(sample["amount_in_raw"])
            amount_out = int(sample["amount_out_before_network_raw"])
            net_profit = max(0, amount_out - network_cost_raw) - amount_in
            sample["estimated_net_profit"] = net_profit / unit
            sample["estimated_net_profit_sol"] = net_profit / unit * start_mint_price_in_sol
            sample["estimated_net_return_bps"] = net_profit / amount_in * 10_000
            sample["network_fee_sol"] = network_fee_sol

    def _apply_route_refresh_locked(
        self,
        snapshot: _RouteRefreshSnapshot,
        computed: Mapping[str, dict[str, Any]],
    ) -> bool:
        """Publish snapshot results; newer pool updates already queue a refresh."""
        stale_versions: set[str] = set()
        with self._route_schedule_lock:
            for route_id, row in computed.items():
                route = self._route_matrix.get(route_id)
                if route is None:
                    continue
                self._route_result_cache[route_id] = row
                self._route_stale_ids.discard(route_id)

        now = _utc_now()
        if snapshot.fee_rescore:
            computed_ids = set(computed)
            for route_id, row in self._route_result_cache.items():
                if route_id in computed_ids or route_id in stale_versions:
                    continue
                if any(
                    snapshot.pool_versions.get(pool_address, 0)
                    != row.get("_pool_versions", {}).get(pool_address, 0)
                    for pool_address in row["pool_addresses"]
                ):
                    continue
                hop_count = len(row["pool_addresses"])
                compute_units = 50_000 + 120_000 * hop_count
                cached = self._network_fee_cache.get((compute_units, tuple(sorted(row["pool_addresses"]))))
                estimate, error = (cached[1], cached[2]) if cached else (None, "network fee estimate is loading")
                self._apply_route_fee_score(row, snapshot.registry, now, estimate, error)
                self._route_stale_ids.discard(route_id)

        for route_id, row in computed.items():
            if route_id not in self._route_result_cache or route_id in self._route_stale_ids:
                continue
            hop_count = len(row["pool_addresses"])
            compute_units = 50_000 + 120_000 * hop_count
            cached = self._network_fee_cache.get((compute_units, tuple(sorted(row["pool_addresses"]))))
            estimate, error = (cached[1], cached[2]) if cached else (None, "network fee estimate is loading")
            self._apply_route_fee_score(row, snapshot.registry, now, estimate, error)
            if (
                row.get("all_in_available")
                and not row.get("no_trade")
                and int(row.get("profit_raw") or 0) > 0
            ):
                logger.info(
                    "Profitable arbitrage route calculated: route_id=%s pools=%s "
                    "input=%s %s net_profit=%s %s net_profit_sol=%.9f "
                    "return_bps=%.2f network_fee_lamports=%s",
                    route_id,
                    ",".join(row.get("pool_addresses") or ()),
                    row.get("amount_in"),
                    row.get("profit_mint"),
                    row.get("profit"),
                    row.get("profit_mint"),
                    float(row.get("net_profit_sol") or 0.0),
                    float(row.get("return_bps") or 0.0),
                    row.get("network_fee_lamports"),
                )

        funnel = {
            "damm_direction_prefilter_drops": 0,
            "quote_ready": 0,
            "positive_marginal": 0,
            "after_wallet_budget": 0,
            "after_network_prefilter": 0,
            "skipped_wallet_budget": 0,
            "skipped_marginal_prefilter": 0,
            "skipped_network_prefilter": 0,
            "quote_search_started": 0,
            "quoteable_size_found": 0,
            "no_quoteable_size": 0,
            "quote_search_skipped": 0,
            "quoteable_but_no_positive_gross": 0,
            "positive_gross": 0,
            "positive_gross_with_fee": 0,
            "fee_available": 0,
            "positive_after_base_fee": 0,
            "positive_after_priority_fee": 0,
        }
        quoteability_blockers: Counter[str] = Counter()
        best_quoteable_last_batch: tuple[int, dict[str, Any]] | None = None
        for row in computed.values():
            quote_stage = row.get("_quote_stage")
            marginal_product = row.get("marginal_rate_product")
            if marginal_product is not None and math.isfinite(float(marginal_product)) and float(marginal_product) > float(self.stats.route_profitability_funnel_total.get("best_marginal_rate_product", 0.0)):
                self.stats.route_profitability_funnel_total["best_marginal_rate_product"] = float(marginal_product)
                self.stats.route_profitability_funnel_total["best_marginal_rate_route"] = str(row.get("route_id") or "")
            if row.get("_route_checked", True) and quote_stage not in ("not_quote_ready", "damm_direction_prefilter"):
                funnel["quote_ready"] += 1
            if row.get("marginally_profitable"):
                funnel["positive_marginal"] += 1
                if row.get("_wallet_budget_available"):
                    funnel["after_wallet_budget"] += 1
                    if row.get("_network_prefilter_passed"):
                        funnel["after_network_prefilter"] += 1
            if row.get("_quote_search_attempted"):
                funnel["quote_search_started"] += 1
            if quote_stage == "quoteable":
                funnel["quoteable_size_found"] += 1
            elif quote_stage == "no_quoteable_size":
                funnel["no_quoteable_size"] += 1
                reason = str(
                    row.get("_quoteability_failure_reason")
                    or "no complete-route quote within tested input sizes"
                )[:160]
                quoteability_blockers[reason] += 1
            elif quote_stage == "damm_direction_prefilter":
                funnel["damm_direction_prefilter_drops"] += 1
                reason = str(row.get("reason") or "DAMM direction is unquoteable")[:160]
                quoteability_blockers[reason] += 1
            elif quote_stage == "skipped_before_search":
                funnel["quote_search_skipped"] += 1
                skip_stage = row.get("_skip_stage")
                if skip_stage == "wallet_budget":
                    funnel["skipped_wallet_budget"] += 1
                elif skip_stage == "marginal_prefilter":
                    funnel["skipped_marginal_prefilter"] += 1
                elif skip_stage == "network_prefilter":
                    funnel["skipped_network_prefilter"] += 1
            candidates = row.get("_gross_candidate_quotes") or ()
            if candidates:
                best_candidate = max(
                    candidates, key=attrgetter("gross_profit")
                )
                candidate_return_bps = (
                    best_candidate.gross_profit / best_candidate.amount_in * 10_000
                    if best_candidate.amount_in > 0 else float("-inf")
                )
            positive_gross = any(quote.gross_profit > 0 for quote in candidates)
            if candidates and quote_stage == "quoteable":
                # Track the best quote at the quoteable-size stage, before the
                # positive-gross split. This may be profitable or unprofitable.
                best_candidate = max(
                    candidates, key=attrgetter("gross_profit")
                )
                candidate_return_bps = (
                    best_candidate.gross_profit / best_candidate.amount_in * 10_000
                    if best_candidate.amount_in > 0 else float("-inf")
                )
                previous_profit_raw = self.stats.route_profitability_funnel_total.get(
                    "best_profit_candidate_profit_raw"
                )
                candidate_base_fee = row.get("network_base_fee_lamports")
                candidate_priority_fee = row.get("network_priority_fee_lamports")
                last_batch_quote = {
                    "return_bps": candidate_return_bps,
                    "route": str(row.get("route_id") or ""),
                    "input_raw": best_candidate.amount_in,
                    "output_raw": best_candidate.amount_out,
                    "profit_raw": best_candidate.gross_profit,
                    "base_fee_lamports": candidate_base_fee,
                    "priority_fee_lamports": candidate_priority_fee,
                    "swap_fees": [
                        {"amount_raw": leg.pool_fee_amount, "mint": leg.pool_fee_mint}
                        for leg in best_candidate.legs if leg.pool_fee_amount
                    ],
                }
                if best_quoteable_last_batch is None or best_candidate.gross_profit > best_quoteable_last_batch[0]:
                    best_quoteable_last_batch = (best_candidate.gross_profit, last_batch_quote)
                previous_fee_missing = (
                    self.stats.route_profitability_funnel_total.get(
                        "best_profit_candidate_base_fee_lamports"
                    ) is None
                    or self.stats.route_profitability_funnel_total.get(
                        "best_profit_candidate_priority_fee_lamports"
                    ) is None
                )
                has_candidate_fee = (
                    candidate_base_fee is not None
                    and candidate_priority_fee is not None
                )
                if (
                    previous_profit_raw is None
                    or best_candidate.gross_profit > previous_profit_raw
                    or (
                        best_candidate.gross_profit == previous_profit_raw
                        and previous_fee_missing
                        and has_candidate_fee
                    )
                ):
                    self.stats.route_profitability_funnel_total.update({
                        "best_profit_candidate_return_bps": candidate_return_bps,
                        "best_profit_candidate_route": str(row.get("route_id") or ""),
                        "best_profit_candidate_input_raw": best_candidate.amount_in,
                        "best_profit_candidate_output_raw": best_candidate.amount_out,
                        "best_profit_candidate_profit_raw": best_candidate.gross_profit,
                        "best_profit_candidate_base_fee_lamports": candidate_base_fee,
                        "best_profit_candidate_priority_fee_lamports": candidate_priority_fee,
                        "best_profit_candidate_swap_fees": [
                            {
                                "amount_raw": leg.pool_fee_amount,
                                "mint": leg.pool_fee_mint,
                            }
                            for leg in best_candidate.legs
                            if leg.pool_fee_amount
                        ],
                    })
            if positive_gross:
                funnel["positive_gross"] += 1
            elif row.get("_quote_search_attempted") and quote_stage == "quoteable":
                funnel["quoteable_but_no_positive_gross"] += 1
            base_fee = row.get("network_base_fee_lamports")
            priority_fee = row.get("network_priority_fee_lamports")
            price = row.get("_start_mint_price_in_sol")
            decimals = row.get("profit_decimals")
            if (
                base_fee is None or priority_fee is None or price is None
                or price <= 0 or decimals is None or not candidates
            ):
                continue
            unit = 10 ** int(decimals)
            base_cost_raw = math.ceil(
                int(base_fee) / 1_000_000_000 / price * unit
            )
            total_cost_raw = math.ceil(
                (int(base_fee) + int(priority_fee))
                / 1_000_000_000 / price * unit
            )
            if positive_gross and row.get("_network_prefilter_passed"):
                best_gross_profit_raw = max(
                    max(0, quote.amount_out - quote.amount_in)
                    for quote in candidates
                )
                fee_telemetry = self.stats.route_base_fee_telemetry
                fee_telemetry["positive_gross_fee_data_count"] += 1
                fee_telemetry["best_gross_profit_raw_sum"] += best_gross_profit_raw
                fee_telemetry["best_gross_profit_raw_max"] = max(
                    fee_telemetry["best_gross_profit_raw_max"],
                    best_gross_profit_raw,
                )
                fee_telemetry["base_fee_lamports_sum"] += int(base_fee)
                fee_telemetry["base_fee_profit_mint_raw_sum"] += base_cost_raw
            positive_after_base = any(
                max(0, quote.amount_out - base_cost_raw) > quote.amount_in
                for quote in candidates
            )
            positive_after_priority = any(
                max(0, quote.amount_out - total_cost_raw) > quote.amount_in
                for quote in candidates
            )
            if positive_gross and row.get("_network_prefilter_passed"):
                funnel["fee_available"] += 1
                funnel["positive_gross_with_fee"] += 1
            if positive_after_base and row.get("_network_prefilter_passed"):
                funnel["positive_after_base_fee"] += 1
            if positive_after_priority and row.get("_network_prefilter_passed"):
                funnel["positive_after_priority_fee"] += 1
                row["_positive_after_priority_fee"] = True
        if best_quoteable_last_batch is not None:
            self.stats.route_profitability_funnel_total["best_quoteable_last_batch"] = (
                best_quoteable_last_batch[1]
            )
        for stage, count in funnel.items():
            self.stats.route_profitability_funnel_total[stage] = (
                self.stats.route_profitability_funnel_total.get(stage, 0) + count
            )
        for reason, count in quoteability_blockers.items():
            self.stats.route_quoteability_blockers_total[reason] = (
                self.stats.route_quoteability_blockers_total.get(reason, 0) + count
            )

        sorted_rows = sorted(
            self._route_result_cache.values(),
            key=lambda row: (
                row["start_mint"],
                row["return_bps"] if row["return_bps"] is not None else float("-inf"),
                row["all_in_available"],
            ),
            reverse=True,
        )
        self._route_opportunities = sorted_rows
        self._route_opportunities_by_id = {
            row["route_id"]: row for row in sorted_rows
        }
        self.stats.route_opportunity_count_last = len(self._route_opportunities)
        self.stats.route_stale_count = len(self._route_stale_ids)
        return bool(
            computed or snapshot.fee_rescore or stale_versions or snapshot.matrix_rebuilt
        )

    def route_opportunities_snapshot(self) -> list[dict[str, Any]]:
        """Return cached routes only while their required subscriptions stay live."""
        with self._state_lock:
            rows = tuple(self._route_opportunities)
            stale_ids = set(self._route_stale_ids)
            route_pools = {
                address for row in rows for address in row.get("pool_addresses", ())
            }
            live_pools = {
                address for address in route_pools
                if (state := self._pool_states.get(address)) is not None
                and self._pool_account_data_live(address, state)
            }
        result = []
        for row in rows:
            if all(address in live_pools for address in row.get("pool_addresses", ())):
                public_row = {
                    key: value for key, value in row.items()
                    if not key.startswith("_")
                }
                public_row["stale"] = row["route_id"] in stale_ids
                result.append(public_row)
        return result

    def route_opportunity_snapshot(self, route_id: str) -> dict[str, Any] | None:
        """Return one cached route, checking liveness only for its own pools."""
        with self._state_lock:
            row = self._route_opportunities_by_id.get(route_id)
            if row is None:
                return None
            pools = tuple(row.get("pool_addresses", ()))
            if not all(
                (state := self._pool_states.get(address)) is not None
                and self._pool_account_data_live(address, state)
                for address in pools
            ):
                return None
            public_row = {key: value for key, value in row.items() if not key.startswith("_")}
            public_row["stale"] = route_id in self._route_stale_ids
            return public_row

    def set_route_base_mints(self, mints: Iterable[str] | None) -> bool:
        """Restrict route starts to the configured mint set; None means all mints."""
        normalized = None if mints is None else {str(mint).strip() for mint in mints if str(mint).strip()}
        with self._state_lock:
            if normalized == self.route_base_mints:
                return False
            self.route_base_mints = normalized
            self._listener_plan_cache_at = 0.0
            self._listener_allocation_cache_at = 0.0
        logger.info("Route tracking base mints changed: %s", ",".join(sorted(normalized)) if normalized else "all mints")
        self._refresh_account_descriptors()
        self._refresh_route_opportunities(pool_addresses=(), topology_changed=True)
        return True

    def set_route_graph_max_depth(self, max_depth: int) -> bool:
        normalized = max(2, min(8, int(max_depth)))
        with self._state_lock:
            if normalized == self.route_graph_max_depth:
                return False
            self.route_graph_max_depth = normalized
            self._listener_plan_cache_at = 0.0
            self._listener_allocation_cache_at = 0.0
        logger.info("Route tracking maximum cycle depth changed: %d hops", normalized)
        self._refresh_account_descriptors()
        self._refresh_route_opportunities(pool_addresses=(), topology_changed=True)
        return True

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
        for market in self._markets_for_pool_snapshot(pool_address):
            market_id = market.market_id
            self._set_market(
                market_id,
                DexMarketSnapshot(
                    **{**self.markets[market_id].__dict__, "onchain_last_update_at": now}
                ),
            )
        if dex_id != "unknown":
            self.stats.last_update_at = now

    def _prepare_pumpswap_buyback_account_descriptors(self) -> bool:
        """Resolve PumpSwap's deterministic fee ATAs before account feeds start."""
        global_account = self._account_raw_data.get(PUMPSWAP_GLOBAL_CONFIG)
        if global_account is None:
            return False
        from .pump_swap_bridge import build_pumpswap_instruction

        added = False
        quote_mints_done = set()
        for pool_address, state in self._pool_states_snapshot():
            if state.dex_id != "pumpswap" or state.mint_b in quote_mints_done:
                continue
            pool_account = self._account_raw_data.get(pool_address)
            base_program = self._mint_programs.get(state.mint_a)
            quote_program = self._mint_programs.get(state.mint_b)
            if pool_account is None or not base_program or not quote_program:
                continue
            instruction, _recipient, quote_mint = build_pumpswap_instruction(
                pool_address=pool_address,
                pool_data=pool_account[0],
                global_config_data=global_account[0],
                user=self._wallet_address or pool_address,
                token_in=state.mint_a,
                base_token_program=base_program,
                quote_token_program=quote_program,
                amount_in=1,
                minimum_amount_out=1,
            )
            if len(instruction.accounts) < 15:
                continue
            fee_ata = instruction.accounts[14].pubkey
            quote_mints_done.add(quote_mint)
            if fee_ata not in self._route_aux_token_accounts:
                self._route_aux_token_accounts[fee_ata] = quote_mint
                added = True
        return added

    async def start(self, *, onchain: bool = True) -> None:
        self.stop_event.clear()
        if onchain:
            startup_started = time.monotonic()
            startup_rpc = SolanaRpcClient(
                getattr(self.onchain_discovery, "rpc_url", SOLANA_RPC_HTTP)
            )
            try:
                await asyncio.to_thread(startup_rpc.genesis_hash)
                await asyncio.to_thread(startup_rpc.minimum_balance_for_rent_exemption, 165)
            except Exception as exc:
                logger.warning("Could not preload Solana transaction constants: %s", exc)
            await self._refresh_current_epoch()
            logger.warning("Startup progress: RPC constants and epoch complete in %.1fs", time.monotonic() - startup_started)
            preloaded, preload_targets = await self._preload_cycle_pool_states()
            logger.warning(
                "Preloaded state for %d/%d route-eligible pools (max hops=%d) before WebSocket startup",
                preloaded,
                preload_targets,
                self.route_graph_max_depth,
            )
            logger.warning("Startup progress: cycle-pool state complete in %.1fs", time.monotonic() - startup_started)
            if self._wallet_address:
                try:
                    wallet_rpc = SolanaRpcClient(
                        getattr(self.onchain_discovery, "rpc_url", SOLANA_RPC_HTTP)
                    )
                    wallet_rows = wallet_rpc.call(
                        "getTokenAccountsByOwner",
                        [self._wallet_address, {"mint": WRAPPED_SOL_MINT},
                         {"encoding": "jsonParsed", "commitment": "confirmed"}],
                    ).get("value")
                    if not isinstance(wallet_rows, list):
                        raise SolanaRpcError("wSOL account discovery returned no account list")
                    self.set_route_wallet_accounts(
                        self._wallet_address,
                        (str(row["pubkey"]) for row in wallet_rows if row.get("pubkey")),
                    )
                except Exception as exc:
                    logger.warning("Could not discover existing wallet wSOL accounts: %s", exc)
            self._refresh_account_descriptors()
            logger.warning("Startup progress: planned %d account descriptors in %.1fs", len(self._account_descriptors), time.monotonic() - startup_started)
            seeded, empty, missing = await self._preload_selected_account_data()
            logger.warning(
                "Preloaded selected account data over HTTP: %d data, %d empty, %d unavailable",
                seeded,
                empty,
                missing,
            )
            logger.warning("Startup progress: first account snapshot complete in %.1fs", time.monotonic() - startup_started)
            seeded_more, empty_more, missing_more = await self._preload_selected_account_data()
            logger.warning(
                "Preloaded derived wallet token accounts over HTTP: %d data, %d empty, %d unavailable",
                seeded_more, empty_more, missing_more,
            )
            logger.warning("Startup progress: derived account snapshot complete in %.1fs", time.monotonic() - startup_started)
            try:
                if await asyncio.to_thread(self._prepare_pumpswap_buyback_account_descriptors):
                    self._refresh_account_descriptors()
                    seeded_aux, empty_aux, missing_aux = await self._preload_selected_account_data()
                    logger.warning(
                        "Preloaded PumpSwap fee token accounts over HTTP: %d data, %d empty, %d unavailable",
                        seeded_aux, empty_aux, missing_aux,
                    )
            except Exception as exc:
                logger.warning("Could not prepare PumpSwap fee token account subscriptions: %s", exc)
            if (
                PUMPSWAP_GLOBAL_CONFIG in self._account_descriptors
                and PUMPSWAP_GLOBAL_CONFIG not in self._account_raw_data
            ):
                # PumpSwap transaction construction cannot proceed without this
                # config, so don't start route monitoring in a partial state.
                raise RuntimeError(
                    "PumpSwap GlobalConfig unavailable after startup account fetch retry"
                )
            logger.warning(
                "Starting account-update listener: catalog=%s known pools=%d, account targets=%d",
                self.catalog.path if self.catalog is not None else "no catalog",
                len(self.markets),
                len(self._account_descriptors_snapshot()),
            )
            target_count = len(self._live_account_descriptors_snapshot())
            if os.getenv("SOLANA_SUBSCRIPTION_TRACE", "").strip().lower() in {"1", "true", "yes", "on"}:
                logger.warning("Per-account subscription tracing is ENABLED for this run")
            provider_specs = self._account_provider_layout(target_count)
            shard_count = sum(spec[1] for spec in provider_specs)
            logger.warning(
                "Starting %d WebSocket shards across %d providers for %d account feeds",
                shard_count,
                len(provider_specs),
                target_count,
            )
            logger.warning("Startup progress: WebSocket startup begins after %.1fs", time.monotonic() - startup_started)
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
                        subscription_callback=self._account_subscription_changed,
                        role_callback=lambda address: self._account_roles.get(
                            address, ("unclassified", "")
                        )[0],
                    )
                    watcher_shard_id = shard_id
                    shard_id += 1
                    shard_descriptors = lambda shard_id=watcher_shard_id: self._account_descriptors_for_shard(
                        shard_id, shard_count
                    )
                    self.account_watchers.append(watcher)
                    logger.warning("Starting WebSocket shard %d/%d", watcher_shard_id + 1, shard_count)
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
        if self.route_calculations_enabled:
            logger.warning("Waiting for all selected pool subscriptions before the initial route refresh")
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
                if not self.catalog.has_external_changes():
                    continue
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
        if self._network_fee_executor is not None:
            self._network_fee_executor.shutdown(wait=False, cancel_futures=True)
        if self.catalog is not None:
            self.catalog.close()

    def snapshot(self) -> tuple[list[DexMarketSnapshot], dict[str, Any]]:
        self._sync_liquidity_stats()
        selected_pool_addresses = self._listener_selected_pool_addresses
        with self._network_fee_cache_lock:
            fee_samples = tuple(self._recent_priority_fee_cache.values())
        fee_sample = max(fee_samples, key=lambda row: row[0], default=None)
        fee_age = time.monotonic() - fee_sample[0] if fee_sample else None
        fee_enabled = self._network_fee_estimator is not None
        fee_available = fee_enabled and fee_sample is not None and fee_age <= self._network_fee_cache_seconds
        fee_status = {
            "priority_fee_micro_lamports_per_cu": fee_sample[1] if fee_available else None,
            "priority_fee_observed_at": fee_sample[2].isoformat() if fee_available else None,
            "priority_fee_source": fee_sample[3] if fee_available else None,
            "priority_fee_age_seconds": fee_age if fee_available else None,
            "priority_fee_available": fee_available,
        }
        return [
            market
            for market in self._market_values_snapshot()
            if market.pool_address in selected_pool_addresses
        ], {**self.stats.as_dict(), **fee_status}

    def recent_priority_fee_status(
        self, accounts: Iterable[str] = (), *, max_age_seconds: float | None = None
    ) -> dict[str, Any]:
        """Return the age and value of the latest sample for these writable accounts."""
        account_key = tuple(sorted(set(accounts)))
        with self._network_fee_cache_lock:
            sample = (
                self._recent_priority_fee_cache.get(account_key)
                if account_key
                else max(
                    self._recent_priority_fee_cache.values(),
                    key=lambda row: row[0],
                    default=None,
                )
            )
        age = time.monotonic() - sample[0] if sample is not None else None
        freshness_limit = (
            self._network_fee_cache_seconds
            if max_age_seconds is None
            else max(0.0, float(max_age_seconds))
        )
        available = (
            sample is not None
            and age is not None
            and age <= freshness_limit
        )
        return {
            "available": available,
            "micro_lamports_per_compute_unit": sample[1] if available else None,
            "observed_at": sample[2].isoformat() if sample is not None else None,
            "age_seconds": age,
            "source": sample[3] if sample is not None else None,
        }
