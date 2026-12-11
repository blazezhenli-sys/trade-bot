"""Discover and validate Solana DEX pools in a one-shot catalog pass."""

from __future__ import annotations

import argparse
import asyncio
import base64
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import logging
import os
from collections import Counter
from threading import Lock
from typing import Iterable

import pandas as pd
import time
import urllib.request
from urllib.parse import urlencode
from pathlib import Path
from dotenv import load_dotenv

from .dex_market_data import (
    ONCHAIN_POOL_FEE_SOURCES,
    LISTENER_MAX_ROUTE_HOPS,
    LISTENER_ROUTE_GRAPH_STEP_CAP,
    LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES,
    SOLANA_DEX_PROGRAMS,
    SOLANA_DEX_OWNER_TO_ID,
    DexMarketSnapshot,
    DexMonitorStats,
    GeckoTerminalClient,
    SolanaAccount,
    SolanaDexCatalog,
    OnchainPoolDiscovery,
    _decode_onchain_pool,
    _prune_discovery_graph,
    build_listener_route_plan,
    listener_route_plan_fingerprint,
    _spl_mint_rejection,
    SPL_TOKEN_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID,
    WRAPPED_SOL_MINT,
    STABLECOIN_MINTS,
    SolanaProgramPoolDiscovery,
)
from .solana_config import solana_cluster
from .solana_dex import PUMP_PROGRAM_ID, _base58_decode, find_program_address

logger = logging.getLogger(__name__)


def _route_max_hops_from_env() -> int:
    raw = os.getenv("SOLANA_ROUTE_MAX_HOPS", str(LISTENER_MAX_ROUTE_HOPS))
    try:
        value = int(raw)
    except ValueError:
        logger.warning("Invalid SOLANA_ROUTE_MAX_HOPS=%r; using %d", raw, LISTENER_MAX_ROUTE_HOPS)
        return LISTENER_MAX_ROUTE_HOPS
    if not 2 <= value <= LISTENER_MAX_ROUTE_HOPS:
        logger.warning("SOLANA_ROUTE_MAX_HOPS must be between 2 and %d; clamping %d", LISTENER_MAX_ROUTE_HOPS, value)
    return max(2, min(LISTENER_MAX_ROUTE_HOPS, value))

load_dotenv()

GECKOTERMINAL_SOLANA_DEX_SLUGS = {
    # GeckoTerminal's raydium endpoint covers both configured Raydium
    # programs; on-chain account owners distinguish AMM v4 from CPMM.
    "raydium-cpmm": "raydium",
    "raydium-amm-v4": "raydium",
    "pumpswap": "pumpswap",
    "meteora-damm-v2": "meteora-damm-v2",
    "raydium-launchlab": "raydium-launchlab",
}

RAYDIUM_V4_PROGRAM = SOLANA_DEX_PROGRAMS["raydium-amm-v4"][0]
RAYDIUM_CPMM_PROGRAM = SOLANA_DEX_PROGRAMS["raydium-cpmm"][0]


class SolanaPoolIndexDiscovery:
    """Paged discovery from the native Solana DEX indexes."""

    def __init__(self, timeout: float = 20.0) -> None:
        self.timeout = timeout
        self.pumpfun_mints_by_curve: dict[str, str] = {}
        self.pumpfun_resume_cursor: str | None = None
        self.pumpfun_resume_addresses: list[str] = []
        self.pumpfun_page_callback = None

    def _json(self, url: str, headers: dict[str, str] | None = None):
        error = None
        for attempt in range(4):
            try:
                request_headers = {"Accept": "application/json", "User-Agent": "Mozilla/5.0"}
                request_headers.update(headers or {})
                request = urllib.request.Request(url, headers=request_headers)
                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    payload = json.loads(response.read())
                if not isinstance(payload, (dict, list)):
                    raise ValueError("response is not an object or list")
                return payload
            except Exception as exc:
                error = exc
                if attempt == 3:
                    break
                time.sleep(min(30.0, 2.0**attempt))
        raise RuntimeError(f"Discovery request failed: {url}: {error}")

    def discover_provider(self, provider: str) -> dict[str, list[str]]:
        found: dict[str, list[str]] = {dex: [] for dex in SOLANA_DEX_PROGRAMS}
        if provider == "raydium":
            # One endpoint covers both Raydium AMM programs.
            api_host = (
                "https://api-v3-devnet.raydium.io"
                if solana_cluster() == "devnet"
                else "https://api-v3.raydium.io"
            )
            for page in range(1, int(os.getenv("SOLANA_RAYDIUM_MAX_PAGES", "40")) + 1):
                query = urlencode(
                    {
                        "poolType": "standard",
                        "poolSortField": "liquidity",
                        "sortType": "desc",
                        "pageSize": 1000,
                        "page": page,
                    }
                )
                payload = self._json(f"{api_host}/pools/info/list?{query}")
                if payload.get("success") is False:
                    raise RuntimeError(f"Raydium rejected page {page}: {payload}")
                data = payload.get("data") or {}
                rows = data.get("data") if isinstance(data, dict) else None
                if not isinstance(rows, list):
                    raise ValueError("Raydium response missing data.data list")
                pools_before_page = len(found["raydium-amm-v4"]) + len(found["raydium-cpmm"])
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    dex = {
                        RAYDIUM_V4_PROGRAM: "raydium-amm-v4",
                        RAYDIUM_CPMM_PROGRAM: "raydium-cpmm",
                    }.get(row.get("programId"))
                    if dex and row.get("id"):
                        found[dex].append(row["id"])
                logger.info(
                    "Pool discovery progress: dex=raydium page=%d page_pools=%d cumulative_pools=%d",
                    page,
                    len(found["raydium-amm-v4"]) + len(found["raydium-cpmm"]) - pools_before_page,
                    len(found["raydium-amm-v4"]) + len(found["raydium-cpmm"]),
                )
                if not data.get("hasNextPage") or not rows:
                    break
        elif provider == "meteora":
            min_tvl = os.getenv("SOLANA_METEORA_MIN_TVL_USD", "100")
            api_host = (
                "https://damm-v2-api.dev.metdev.io"
                if solana_cluster() == "devnet"
                else "https://damm-v2.datapi.meteora.ag"
            )
            for page in range(1, int(os.getenv("SOLANA_METEORA_MAX_PAGES", "40")) + 1):
                query = urlencode(
                    {
                        "page": page,
                        "page_size": 1000,
                        "sort_by": "tvl:desc",
                        "filter_by": f"tvl>{min_tvl}",
                    }
                )
                payload = self._json(f"{api_host}/pools?{query}")
                rows = payload.get("data")
                if not isinstance(rows, list):
                    raise ValueError("Meteora response missing data list")
                pools_before_page = len(found["meteora-damm-v2"])
                found["meteora-damm-v2"].extend(
                    row["address"]
                    for row in rows
                    if isinstance(row, dict)
                    and row.get("address")
                    and not row.get("is_blacklisted")
                )
                logger.info(
                    "Pool discovery progress: dex=meteora-damm-v2 page=%d page_pools=%d cumulative_pools=%d",
                    page,
                    len(found["meteora-damm-v2"]) - pools_before_page,
                    len(found["meteora-damm-v2"]),
                )
                if page >= int(payload.get("pages", page)) or not rows:
                    break
        elif provider == "pumpswap":
            key = os.getenv("DEXPAPRIKA_API_KEY")
            if not key:
                raise RuntimeError("DEXPAPRIKA_API_KEY is required for PumpSwap discovery")
            cursor = None
            max_pages = int(os.getenv("SOLANA_PUMPSWAP_MAX_PAGES", "400"))
            for page in range(1, max_pages + 1):
                params = {
                    "dex_name": "pumpswap",
                    "order_by": "liquidity_usd",
                    "sort": "desc",
                    "limit": 100,
                }
                if cursor:
                    params["cursor"] = cursor
                payload = self._json(
                    "https://api.dexpaprika.com/networks/solana/pools/search?" + urlencode(params),
                    {"Authorization": key, "Accept": "application/json"},
                )
                rows = payload.get("results")
                if not isinstance(rows, list):
                    raise ValueError("DexPaprika response missing results list")
                found["pumpswap"].extend(
                    row["id"] for row in rows if isinstance(row, dict) and row.get("id")
                )
                cursor = payload.get("next_cursor")
                has_next = bool(payload.get("has_next_page") and cursor)
                logger.info(
                    "Pool discovery progress: dex=pumpswap page=%d page_pools=%d "
                    "cumulative_pools=%d has_next_page=%s",
                    page,
                    len(rows),
                    len(found["pumpswap"]),
                    has_next,
                )
                if not has_next:
                    break
        elif provider == "pumpfun":
            key = os.getenv("DEXPAPRIKA_API_KEY")
            if not key:
                raise RuntimeError("DEXPAPRIKA_API_KEY is required for Pump.fun discovery")
            cursor = self.pumpfun_resume_cursor
            found["pump-fun"].extend(self.pumpfun_resume_addresses)
            max_pages = int(os.getenv("SOLANA_PUMPFUN_MAX_PAGES", "400"))
            for page in range(1, max_pages + 1):
                params = {
                    "dex_name": "pumpfun",
                    "order_by": "liquidity_usd",
                    "sort": "desc",
                    "limit": 100,
                }
                if cursor:
                    params["cursor"] = cursor
                payload = self._json(
                    "https://api.dexpaprika.com/networks/solana/pools/search?"
                    + urlencode(params),
                    {"Authorization": key, "Accept": "application/json"},
                )
                rows = payload.get("results") if isinstance(payload, dict) else None
                if not isinstance(rows, list):
                    raise ValueError("DexPaprika Pump.fun response missing results list")
                page_curves: list[str] = []
                page_mints: dict[str, str] = {}
                for row in rows:
                    if not isinstance(row, dict) or not row.get("id"):
                        continue
                    curve = row["id"]
                    for token in row.get("tokens") or ():
                        mint = token.get("id") if isinstance(token, dict) else None
                        if not isinstance(mint, str):
                            continue
                        try:
                            derived = find_program_address(
                                [b"bonding-curve", _base58_decode(mint)], PUMP_PROGRAM_ID
                            )
                        except ValueError:
                            continue
                        if derived == curve:
                            self.pumpfun_mints_by_curve[curve] = mint
                            found["pump-fun"].append(curve)
                            page_curves.append(curve)
                            page_mints[curve] = mint
                            break
                cursor = payload.get("next_cursor")
                has_next = bool(payload.get("has_next_page") and cursor)
                self.pumpfun_resume_cursor = cursor if has_next else None
                if self.pumpfun_page_callback is not None:
                    self.pumpfun_page_callback(page_curves, page_mints, cursor, has_next)
                logger.info(
                    "Pool discovery progress: dex=pump-fun page=%d page_pools=%d "
                    "cumulative_pools=%d has_next_page=%s",
                    page, len(rows), len(found["pump-fun"]), has_next,
                )
                if not has_next:
                    break
        elif provider == "launchlab":
            cursor = None
            api_host = (
                "https://launch-mint-v1-devnet.raydium.io"
                if solana_cluster() == "devnet"
                else "https://launch-mint-v1.raydium.io"
            )
            for page in range(1, int(os.getenv("SOLANA_LAUNCHLAB_MAX_PAGES", "100")) + 1):
                params = {
                    "sort": "marketCap",
                    "size": 100,
                    "includeNsfw": "true",
                    "platformId": "PlatformWhiteList",
                }
                if cursor:
                    params["nextPageId"] = cursor
                payload = self._json(f"{api_host}/get/list?" + urlencode(params))
                data = payload.get("data") or {}
                rows = data.get("rows")
                if not isinstance(rows, list):
                    raise ValueError("LaunchLab response missing data.rows list")
                found["raydium-launchlab"].extend(
                    row["poolId"] for row in rows if isinstance(row, dict) and row.get("poolId")
                )
                cursor = data.get("nextPageId")
                logger.info(
                    "Pool discovery progress: dex=raydium-launchlab page=%d page_pools=%d cumulative_pools=%d",
                    page,
                    len(rows),
                    len(found["raydium-launchlab"]),
                )
                if not cursor or not rows:
                    break
        return {dex: list(dict.fromkeys(ids)) for dex, ids in found.items()}

    def discover(
        self,
        completed=None,
        on_provider_complete=None,
        *,
        providers: Iterable[str] | None = None,
    ) -> dict[str, list[str]]:
        selected_providers = tuple(providers or ("raydium", "meteora", "pumpswap", "pumpfun", "launchlab"))
        provider_results = {
            provider: result
            for provider, result in (completed or {}).items()
            if provider in selected_providers
        }
        with ThreadPoolExecutor(
            max_workers=max(1, len(selected_providers)), thread_name_prefix="pool-index"
        ) as executor:
            futures = {
                executor.submit(self.discover_provider, provider): provider
                for provider in selected_providers
                if provider not in provider_results
            }
            for future in as_completed(futures):
                provider = futures[future]
                result = {dex: ids for dex, ids in future.result().items() if ids}
                provider_results[provider] = result
                if on_provider_complete:
                    on_provider_complete(provider, result)
                logger.info(
                    "Pool discovery provider complete: provider=%s pools=%d",
                    provider,
                    sum(map(len, result.values())),
                )
        results: dict[str, list[str]] = {}
        for result in provider_results.values():
            for dex_id, addresses in result.items():
                results.setdefault(dex_id, []).extend(addresses)
        for dex_id, addresses in results.items():
            results[dex_id] = list(dict.fromkeys(addresses))
        return results


class SolanaPoolFinder:
    """Write newly decoded pool identities to the shared catalog."""

    def __init__(
        self,
        *,
        full_rpc_scan: bool = False,
        refresh_discovery: bool = False,
        refilter_existing: bool = False,
        dexp_external_pool_file: Path | Iterable[Path] | None = None,
    ) -> None:
        self.catalog = SolanaDexCatalog()
        markets, _observations, _checkpoints = self.catalog.load()
        pending_markets = self.catalog.load_pending_markets()
        self.known_pools = {market.pool_address for market in markets}
        self.rpc = SolanaProgramPoolDiscovery()
        self.discovery = SolanaPoolIndexDiscovery(
            float(os.getenv("SOLANA_DISCOVERY_TIMEOUT_SECONDS", "20"))
        )
        self._discovery_checkpoint = Path(str(self.catalog.path) + ".finder-checkpoint.jsonl")
        cluster_prefix = f"SOLANA_{solana_cluster().upper().replace('-', '_')}"
        minimum_reserve = os.getenv(f"{cluster_prefix}_POOL_MIN_QUOTE_RESERVE_SOL")
        if minimum_reserve is None and solana_cluster() == "mainnet-beta":
            minimum_reserve = os.getenv("SOLANA_POOL_MIN_QUOTE_RESERVE_SOL")
        if minimum_reserve is None:
            minimum_reserve = "0.1" if solana_cluster() == "devnet" else "20"
        self.min_quote_reserve_sol = max(0.0, float(minimum_reserve))
        # The DEX index APIs used by the default discovery path list mainnet
        # pools. On devnet, scan the selected RPC directly instead.
        self.full_rpc_scan = full_rpc_scan
        self.refresh_discovery = refresh_discovery
        self.refilter_existing = refilter_existing
        self.dexp_external_pool_files = (
            (dexp_external_pool_file,)
            if isinstance(dexp_external_pool_file, Path)
            else tuple(dexp_external_pool_file or ())
        )
        self._markets = {market.pool_address: market for market in markets}
        self._candidates = {market.pool_address: market for market in (*markets, *pending_markets)}
        self._mint_account_cache = {}
        self._vault_account_cache = {}
        self._mint_accounts_checked: set[str] = set()
        self._vault_accounts_checked: set[str] = set()
        self._current_slot: int | None = None
        self._sol_usd_cache: tuple[float, float] | None = None
        self._update_queue: asyncio.Queue[tuple[str, str, int, bytes, int, object | None]] = (
            asyncio.Queue()
        )
        self._rejected: Counter[str] = Counter()
        self._rejected_by_dex: Counter[tuple[str, str]] = Counter()
        self._stage_counts: Counter[str] = Counter()
        self._stages_by_dex: Counter[tuple[str, str]] = Counter()
        self._mint_rejection_samples: dict[
            str, dict[str, tuple[str, int | None, int | None, int]]
        ] = {}
        self._accepted = 0
        self._graph_runs = 0
        self.route_max_hops = _route_max_hops_from_env()
        self.configured_route_max_hops = self.route_max_hops
        if LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES:
            # Retain pools that only participate in a four-hop wSOL cycle so
            # the listener can optionally build the corresponding templates.
            self.route_max_hops = max(4, self.route_max_hops)
        self._graph_last_ms = 0.0
        self._seen_pools: set[str] = set()
        self._lock = Lock()
        self._pending_activity: dict[str, tuple[int, int]] = {}
        self.stats = DexMonitorStats()

    def _discover_indexed_pool_candidates(self) -> list[OnchainPoolDiscovery]:
        cached_accounts = {}
        cached_mint_accounts = {}
        cached_vault_accounts = {}
        completed_addresses: set[str] = set()
        checked_mints: set[str] = set()
        checked_vaults: set[str] = set()
        completed_providers: dict[str, dict[str, list[str]]] = {}
        completed_provider_metadata: dict[str, dict] = {}
        if self._discovery_checkpoint.exists():
            with self._discovery_checkpoint.open() as checkpoint:
                header = json.loads(next(checkpoint))
                if "provider_results" in header:
                    completed_providers.update(header["provider_results"])
                elif "addresses_by_dex" in header:
                    # Read checkpoints written by the earlier combined-provider format.
                    old = header["addresses_by_dex"]
                    for provider, dexes in {
                        "raydium": ("raydium-amm-v4", "raydium-cpmm"),
                        "meteora": ("meteora-damm-v2",),
                        "pumpswap": ("pumpswap",),
                        "pumpfun": ("pump-fun",),
                        "launchlab": ("raydium-launchlab",),
                    }.items():
                        provider_result = {dex: old.get(dex, []) for dex in dexes if old.get(dex)}
                        if provider_result:
                            completed_providers[provider] = provider_result
                for line in checkpoint:
                    row = json.loads(line)
                    if row.get("type") == "provider":
                        completed_providers[row["provider"]] = row["results"]
                        if isinstance(row.get("metadata"), dict):
                            completed_provider_metadata[row["provider"]] = row["metadata"]
                        continue
                    if row.get("type") == "pumpfun_page":
                        self.discovery.pumpfun_resume_addresses.extend(
                            address for address in row.get("curve_addresses", ())
                            if address not in self.discovery.pumpfun_resume_addresses
                        )
                        page_mints = row.get("curve_mints", {})
                        if isinstance(page_mints, dict):
                            self.discovery.pumpfun_mints_by_curve.update(page_mints)
                        self.discovery.pumpfun_resume_cursor = row.get("next_cursor")
                        if row.get("has_next_page"):
                            # A newer partial scan supersedes any older completed
                            # provider result; resume at this page's cursor.
                            completed_providers.pop("pumpfun", None)
                        else:
                            completed_providers["pumpfun"] = {
                                "pump-fun": list(self.discovery.pumpfun_resume_addresses)
                            }
                        continue
                    cache_kind = row.get("cache_kind", "pool")
                    completed = set(row.get("completed", ()))
                    if cache_kind == "pool":
                        completed_addresses.update(completed)
                    elif cache_kind == "mint":
                        checked_mints.update(completed)
                    elif cache_kind == "vault":
                        checked_vaults.update(completed)
                    for account in row.get("accounts", ()):
                        target_cache = {
                            "pool": cached_accounts,
                            "mint": cached_mint_accounts,
                            "vault": cached_vault_accounts,
                        }.get(cache_kind)
                        if target_cache is None:
                            continue
                        target_cache[account["address"]] = SolanaAccount(
                            account["address"],
                            account["owner"],
                            base64.b64decode(account["data"]),
                            int(account["lamports"]),
                        )
            logger.info(
                "Resuming pool discovery checkpoint: providers=%d/5 addresses=%d account_batches_completed=%d accounts_cached=%d",
                len(completed_providers),
                sum(sum(map(len, result.values())) for result in completed_providers.values()),
                len(completed_addresses) // self.rpc.max_account_batch,
                len(cached_accounts),
            )
        saved_curve_mints = completed_provider_metadata.get("pumpfun", {}).get("curve_mints")
        if isinstance(saved_curve_mints, dict):
            self.discovery.pumpfun_mints_by_curve.update(saved_curve_mints)
        if not self._discovery_checkpoint.exists():
            self._discovery_checkpoint.parent.mkdir(parents=True, exist_ok=True)
            self._discovery_checkpoint.write_text(
                json.dumps({"version": 2, "provider_results": {}}) + "\n"
            )

        def save_provider_results(provider: str, results: dict[str, list[str]]) -> None:
            row = {"type": "provider", "provider": provider, "results": results}
            if provider == "pumpfun":
                row["metadata"] = {"complete": True}
            with self._discovery_checkpoint.open("a") as checkpoint:
                checkpoint.write(json.dumps(row, separators=(",", ":")) + "\n")
                checkpoint.flush()
                os.fsync(checkpoint.fileno())

        def save_pumpfun_page(
            addresses: list[str], mints: dict[str, str], cursor: str | None,
            has_next: bool,
        ) -> None:
            row = {
                "type": "pumpfun_page",
                "curve_addresses": addresses,
                "curve_mints": mints,
                "next_cursor": cursor,
                "has_next_page": has_next,
            }
            with self._discovery_checkpoint.open("a") as checkpoint:
                checkpoint.write(json.dumps(row, separators=(",", ":")) + "\n")
                checkpoint.flush()
                os.fsync(checkpoint.fileno())

        self.discovery.pumpfun_page_callback = save_pumpfun_page

        providers = (
            ("raydium", "meteora", "launchlab")
            if solana_cluster() == "devnet"
            else ("raydium", "meteora", "pumpswap", "pumpfun", "launchlab")
        )
        # Older checkpoints stored curve addresses but not their mint identities.
        # Refresh Pump.fun once in that case; newer checkpoints restore both.
        if "pumpfun" in completed_providers and not self.discovery.pumpfun_mints_by_curve:
            completed_providers.pop("pumpfun", None)
        by_dex = self.discovery.discover(
            completed_providers,
            save_provider_results,
            providers=providers,
        )
        if self.dexp_external_pool_files:
            external_pools = []
            for external_file in self.dexp_external_pool_files:
                external_data = json.loads(external_file.read_text())
                # Accept WSOL scans, mint pool counts, and active-route coverage.
                external_pools.extend(external_data.get("pools", []))
                for mint_result in external_data.get("results", {}).values():
                    if not isinstance(mint_result, dict):
                        continue
                    external_pools.extend(mint_result.get("pools", []))
            external_addresses = list(dict.fromkeys(
                pool.get("id") for pool in external_pools
                if isinstance(pool, dict) and pool.get("id")
            ))
            if external_addresses:
                by_dex.setdefault("dexpaprika", []).extend(external_addresses)
                by_dex["dexpaprika"] = list(dict.fromkeys(by_dex["dexpaprika"]))
            logger.info(
                "DexPaprika supplemental discovery: pools=%d file=%s",
                len(external_addresses), ", ".join(map(str, self.dexp_external_pool_files)),
            )
        for dex_id, addresses in sorted(by_dex.items()):
            logger.info("Native DEX index results: dex=%s pools=%d", dex_id, len(addresses))
        pool_addresses = list(
            dict.fromkeys(address for addresses in by_dex.values() for address in addresses)
        )
        source_by_address = {
            address: dex_id for dex_id, addresses in by_dex.items() for address in addresses
        }
        logger.info(
            "Native DEX indexes returned %d pool addresses across %d programs",
            len(pool_addresses),
            len(by_dex),
        )
        missing_addresses = [
            address for address in pool_addresses if address not in completed_addresses
        ]

        self._mint_account_cache.update(cached_mint_accounts)
        self._mint_accounts_checked.update(checked_mints)
        self._vault_account_cache.update(cached_vault_accounts)
        self._vault_accounts_checked.update(checked_vaults)

        fetched_accounts = self.rpc.get_multiple_accounts(
            missing_addresses,
            progress_label="pool accounts",
            on_batch=lambda batch, accounts: self._save_account_checkpoint_batch(
                "pool", batch, accounts
            ),
        )
        pool_accounts = {**cached_accounts, **fetched_accounts}
        discoveries: list[OnchainPoolDiscovery] = []
        configured_dexes = set(SOLANA_DEX_PROGRAMS)
        source_counts: Counter[tuple[str, str]] = Counter()
        for address in pool_addresses:
            source_dex = source_by_address.get(address, "unknown")
            source_counts[(source_dex, "requested")] += 1
            account = pool_accounts.get(address)
            if account is None:
                source_counts[(source_dex, "account_missing")] += 1
                continue
            source_counts[(source_dex, "account_returned")] += 1
            dex_id = SOLANA_DEX_OWNER_TO_ID.get(account.owner)
            if dex_id not in configured_dexes:
                source_counts[(source_dex, "unsupported_owner")] += 1
                continue
            source_counts[(source_dex, "owner_matched")] += 1
            state = _decode_onchain_pool(dex_id, account.data)
            if dex_id == "pump-fun" and state is not None:
                mint = self.discovery.pumpfun_mints_by_curve.get(address)
                if mint and state.curve_quote_mint:
                    state = replace(state, mint_a=mint, mint_b=state.curve_quote_mint)
            if state is not None:
                discoveries.append(OnchainPoolDiscovery(dex_id, address, state))
                source_counts[(source_dex, "decoded")] += 1
            else:
                source_counts[(source_dex, "decode_failed")] += 1
        for dex_id in sorted(by_dex):
            logger.info(
                "Pool source results: dex=%s requested=%d account_returned=%d account_missing=%d "
                "owner_matched=%d unsupported_owner=%d decoded=%d decode_failed=%d",
                dex_id,
                source_counts[(dex_id, "requested")],
                source_counts[(dex_id, "account_returned")],
                source_counts[(dex_id, "account_missing")],
                source_counts[(dex_id, "owner_matched")],
                source_counts[(dex_id, "unsupported_owner")],
                source_counts[(dex_id, "decoded")],
                source_counts[(dex_id, "decode_failed")],
            )
        logger.info(
            "On-chain pool-account validation decoded %d of %d indexed candidates "
            "(%d accounts returned)",
            len(discoveries),
            len(pool_addresses),
            len(pool_accounts),
        )
        return discoveries

    def note_pool_notification(self, pool_address: str, received_at_ms: int) -> None:
        with self._lock:
            count, last_update_ms = self._pending_activity.get(pool_address, (0, 0))
            self._pending_activity[pool_address] = (
                count + 1,
                max(last_update_ms, received_at_ms),
            )

    def _reject(self, reason: str, dex_id: str) -> None:
        self._rejected[reason] += 1
        self._rejected_by_dex[(dex_id, reason)] += 1

    def _save_account_checkpoint_batch(self, cache_kind, batch, accounts) -> None:
        if not self._discovery_checkpoint.exists():
            self._discovery_checkpoint.parent.mkdir(parents=True, exist_ok=True)
            self._discovery_checkpoint.write_text(
                json.dumps({"version": 2, "provider_results": {}}) + "\n"
            )
        row = {
            "cache_kind": cache_kind,
            "completed": batch,
            "accounts": [
                {
                    "address": account.address,
                    "owner": account.owner,
                    "data": base64.b64encode(account.data).decode("ascii"),
                    "lamports": account.lamports,
                }
                for account in accounts.values()
            ],
        }
        with self._discovery_checkpoint.open("a") as checkpoint:
            checkpoint.write(json.dumps(row, separators=(",", ":")) + "\n")
            checkpoint.flush()
            os.fsync(checkpoint.fileno())

    def _damm_v2_activation_ready(self, state) -> bool:
        if state.dex_id != "meteora-damm-v2":
            return True
        if state.swaps_enabled is not True:
            return False
        if state.damm_activation_point <= 0:
            return True
        if state.damm_activation_type == 0:
            return (
                self._current_slot is not None and self._current_slot >= state.damm_activation_point
            )
        if state.damm_activation_type == 1:
            return int(time.time()) >= state.damm_activation_point
        return False

    def _log_filter_summary(self, *, detailed: bool = False) -> None:
        pending = len(set(self._candidates) - self.known_pools)
        rejected = (
            ", ".join(f"{reason}={count}" for reason, count in sorted(self._rejected.items()))
            or "none"
        )
        logger.info(
            "Pool filter totals: seen=%d decoded=%d pool_state_valid=%d mints_valid=%d vaults_valid=%d accepted=%d rejected=%d (%s) validated-awaiting-wSOL-cycle=%d cataloged=%d queue=%d graph_last_ms=%.1f graph_runs=%d",
            len(self._seen_pools),
            self._stage_counts["decoded"],
            self._stage_counts["pool_state_valid"],
            self._stage_counts["mints_valid"],
            self._stage_counts["vaults_valid"],
            self._accepted,
            sum(self._rejected.values()),
            rejected,
            pending,
            len(self.known_pools),
            self.stats.program_update_queue_size + self.stats.finder_update_queue_size,
            self._graph_last_ms,
            self._graph_runs,
        )
        dex_ids = {dex for dex, _reason in self._rejected_by_dex}
        dex_ids.update(dex for dex, _stage in self._stages_by_dex)
        for dex_id in sorted(dex_ids):
            stages = (
                ", ".join(
                    f"{stage}={count}"
                    for (dex, stage), count in sorted(self._stages_by_dex.items())
                    if dex == dex_id
                )
                or "no stage passes"
            )
            reasons = (
                ", ".join(
                    f"{reason}={count}"
                    for (dex, reason), count in sorted(self._rejected_by_dex.items())
                    if dex == dex_id
                )
                or "none"
            )
            logger.info(
                "Pool filter by DEX: dex=%s stages={%s} rejected={%s}", dex_id, stages, reasons
            )
        if detailed:
            for reason, samples in sorted(self._mint_rejection_samples.items()):
                rendered = "; ".join(
                    f"{mint} owner={owner} supply={supply} freeze_option={freeze} bytes={length}"
                    for mint, (owner, supply, freeze, length) in list(sorted(samples.items()))[:3]
                )
                logger.info("Mint rejection samples (%s): %s", reason, rendered)

    def _fetch_sol_usd(self) -> float | None:
        now = time.monotonic()
        if self._sol_usd_cache is not None and now - self._sol_usd_cache[1] < 60.0:
            return self._sol_usd_cache[0]
        url = f"https://api.dexscreener.com/token-pairs/v1/solana/{WRAPPED_SOL_MINT}"
        try:
            request = urllib.request.Request(
                url,
                headers={"Accept": "application/json", "User-Agent": "quant-research/0.1"},
            )
            with urllib.request.urlopen(request, timeout=8.0) as response:
                rows = json.loads(response.read())
        except Exception as exc:
            logger.debug("Could not fetch SOL/USD reference price: %s", exc)
            return None
        if not isinstance(rows, list):
            return None
        candidates: list[tuple[float, float]] = []
        for row in rows:
            if not isinstance(row, dict) or row.get("chainId") != "solana":
                continue
            try:
                liquidity = float((row.get("liquidity") or {}).get("usd") or 0)
                price_usd = float(row.get("priceUsd") or 0)
                if (row.get("baseToken") or {}).get("address") == WRAPPED_SOL_MINT:
                    sol_usd = price_usd
                elif (row.get("quoteToken") or {}).get("address") == WRAPPED_SOL_MINT:
                    price_native = float(row.get("priceNative") or 0)
                    sol_usd = price_usd / price_native if price_native > 0 else 0
                else:
                    continue
            except (TypeError, ValueError, ZeroDivisionError):
                continue
            if liquidity > 0 and sol_usd > 0:
                candidates.append((liquidity, sol_usd))
        if not candidates:
            return None
        # Median of the five deepest wSOL markets reduces reliance on one pool.
        candidates.sort(reverse=True)
        prices = sorted(price for _liquidity, price in candidates[:5])
        sol_usd = prices[len(prices) // 2]
        self._sol_usd_cache = (sol_usd, now)
        return sol_usd

    async def _summary_loop(self, stop_event: asyncio.Event) -> None:
        last_signature = None
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                with self._lock:
                    signature = (
                        len(self._seen_pools),
                        tuple(sorted(self._stage_counts.items())),
                        tuple(sorted(self._rejected.items())),
                        self._accepted,
                        self._update_queue.qsize(),
                    )
                    # These counters describe pool decode/validation work. Avoid
                    # repeating stale filter totals while discovery is doing
                    # unrelated graph or provider work.
                    if signature != last_signature and (any(signature[:4]) or signature[4] > 0):
                        self._log_filter_summary()
                    last_signature = signature

    async def _flush_activity(self) -> None:
        with self._lock:
            pending = self._pending_activity
            self._pending_activity = {}
        if not pending:
            return
        try:
            await asyncio.to_thread(self.catalog.record_pool_activity, pending)
        except Exception:
            logger.exception("Could not persist pool activity counts")
            with self._lock:
                for address, (count, last_update_ms) in pending.items():
                    old_count, old_last_update_ms = self._pending_activity.get(address, (0, 0))
                    self._pending_activity[address] = (
                        old_count + count,
                        max(old_last_update_ms, last_update_ms),
                    )

    async def _flush_activity_loop(self, stop_event: asyncio.Event) -> None:
        last_summary = 0.0
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                await self._flush_activity()
                now = asyncio.get_running_loop().time()
                if now - last_summary >= 300.0:
                    scores = await asyncio.to_thread(
                        self.catalog.load_pool_activity_scores, window_hours=24
                    )
                    busiest = sorted(scores.items(), key=lambda item: (-item[1], item[0]))[:5]
                    logger.info(
                        "24h pool activity: %d pools with program-account updates; busiest=%s",
                        len(scores),
                        ", ".join(f"{address[:8]}…:{count}" for address, count in busiest)
                        or "none",
                    )
                    last_summary = now
        await self._flush_activity()

    async def handle_update(
        self,
        dex_id: str,
        pool_address: str,
        slot: int,
        data: bytes,
        received_at_ms: int,
    ) -> None:
        """Queue updates quickly so the WebSocket reader can keep receiving."""
        if pool_address in self.known_pools or pool_address in self._seen_pools:
            return
        self._update_queue.put_nowait((dex_id, pool_address, slot, data, received_at_ms, None))
        self.stats.finder_update_queue_size = self._update_queue.qsize()

    async def _process_update(
        self,
        dex_id: str,
        pool_address: str,
        slot: int,
        data: bytes,
        received_at_ms: int,
        state_override=None,
    ) -> None:
        with self._lock:
            if pool_address in self.known_pools or pool_address in self._seen_pools:
                return
            self._seen_pools.add(pool_address)
        state = state_override or _decode_onchain_pool(dex_id, data)
        if state is None or not state.mint_a or not state.mint_b:
            with self._lock:
                self._reject("pool state decode failed or missing mints", dex_id)
            return
        with self._lock:
            self._stage_counts["decoded"] += 1
            self._stages_by_dex[(dex_id, "decoded")] += 1
        supported_cpmm = {
            "raydium-cpmm",
            "pumpswap",
            "meteora-damm-v2",
            "raydium-amm-v4",
            "raydium-launchlab",
            "pump-fun",
        }
        if (
            dex_id not in supported_cpmm
            or state.mint_a == state.mint_b
            or state.swaps_enabled is False
        ):
            reason = (
                "unsupported AMM"
                if dex_id not in supported_cpmm
                else "identical mints"
                if state.mint_a == state.mint_b
                else "swaps disabled"
            )
            with self._lock:
                self._reject(reason, dex_id)
            return
        if not self._damm_v2_activation_ready(state):
            with self._lock:
                self._reject("Meteora DAMM v2 pool is disabled or not activated", dex_id)
            return
        with self._lock:
            self._stage_counts["pool_state_valid"] += 1
            self._stages_by_dex[(dex_id, "pool_state_valid")] += 1
        requested_mints = (state.mint_a, state.mint_b)
        missing_mints = tuple(
            mint for mint in requested_mints if mint not in self._mint_accounts_checked
        )
        if missing_mints:
            fetched_mints = await asyncio.to_thread(
                self.rpc.get_multiple_accounts,
                missing_mints,
                on_batch=lambda batch, accounts: self._save_account_checkpoint_batch(
                    "mint", batch, accounts
                ),
            )
            self._mint_account_cache.update(fetched_mints)
            self._mint_accounts_checked.update(missing_mints)
        mint_accounts = {
            mint: self._mint_account_cache[mint]
            for mint in requested_mints
            if mint in self._mint_account_cache
        }
        rejection_item = next(
            (
                (mint, reason)
                for mint in (state.mint_a, state.mint_b)
                if (reason := _spl_mint_rejection(mint_accounts.get(mint))) is not None
            ),
            None,
        )
        if rejection_item:
            rejected_mint, rejection = rejection_item
            with self._lock:
                self._reject(rejection, dex_id)
                account = mint_accounts.get(rejected_mint)
                raw = account.data if account is not None else b""
                supply = int.from_bytes(raw[36:44], "little") if len(raw) >= 44 else None
                freeze = int.from_bytes(raw[46:50], "little") if len(raw) >= 50 else None
                examples = self._mint_rejection_samples.setdefault(rejection, {})
                examples.setdefault(
                    rejected_mint,
                    (
                        account.owner if account is not None else "<missing>",
                        supply,
                        freeze,
                        len(raw),
                    ),
                )
            return
        with self._lock:
            self._stage_counts["mints_valid"] += 1
            self._stages_by_dex[(dex_id, "mints_valid")] += 1
        if dex_id != "pump-fun" and (not state.vault_a or not state.vault_b):
            with self._lock:
                self._reject("missing vault", dex_id)
            return
        requested_vaults = (state.vault_a, state.vault_b)
        missing_vaults = tuple(
            vault for vault in requested_vaults if vault and vault not in self._vault_accounts_checked
        )
        if dex_id != "pump-fun" and missing_vaults:
            fetched_vaults = await asyncio.to_thread(
                self.rpc.get_multiple_accounts,
                missing_vaults,
                data_slice=(64, 8),
                on_batch=lambda batch, accounts: self._save_account_checkpoint_batch(
                    "vault", batch, accounts
                ),
            )
            self._vault_account_cache.update(fetched_vaults)
            self._vault_accounts_checked.update(missing_vaults)
        vaults = {
            vault: self._vault_account_cache[vault]
            for vault in requested_vaults
            if vault and vault in self._vault_account_cache
        }
        if dex_id != "pump-fun" and (state.vault_a not in vaults or state.vault_b not in vaults):
            with self._lock:
                self._reject("vault account unavailable", dex_id)
            return
        try:
            if dex_id == "pump-fun":
                reserve_a = state.real_token_reserves
                reserve_b = state.virtual_quote_reserves
            else:
                reserve_a = self._sliced_vault_amount(vaults[state.vault_a])
                reserve_b = self._sliced_vault_amount(vaults[state.vault_b])
        except Exception:
            with self._lock:
                self._reject("invalid vault account", dex_id)
            return
        if reserve_a <= 0 or reserve_b <= 0:
            with self._lock:
                self._reject("empty reserve", dex_id)
            return
        decimals = {
            mint: account.data[44]
            for mint, account in mint_accounts.items()
            if len(account.data) >= 45
        }
        quote_mint, quote_reserve = state.mint_b, reserve_b
        if state.mint_a == WRAPPED_SOL_MINT or state.mint_a in STABLECOIN_MINTS:
            quote_mint, quote_reserve = state.mint_a, reserve_a
        quote_decimals = decimals.get(quote_mint)
        if quote_decimals is None:
            with self._lock:
                self._reject("quote mint decimals unavailable", dex_id)
            return
        minimum_quote = int(self.min_quote_reserve_sol * 10**quote_decimals)
        if quote_mint == WRAPPED_SOL_MINT:
            minimum_quote = int(self.min_quote_reserve_sol * 10**quote_decimals)
        elif quote_mint in STABLECOIN_MINTS:
            # Stablecoins are treated as USD quotes; use the latest known SOL/USD
            # catalog quote price when available, otherwise fail closed.
            sol_usd = next(
                (
                    m.quote_price_usd
                    for m in self._markets.values()
                    if m.quote_mint == WRAPPED_SOL_MINT and m.quote_price_usd
                ),
                None,
            )
            if not sol_usd:
                sol_usd = await asyncio.to_thread(self._fetch_sol_usd)
            minimum_quote = (
                int(self.min_quote_reserve_sol * sol_usd * 10**quote_decimals)
                if sol_usd
                else 0
            )
        else:
            # The configured floor is SOL-denominated and cannot be compared
            # meaningfully with arbitrary token units. Keep such pools eligible
            # when their reserves are positive rather than excluding them by mint.
            minimum_quote = 0
        if quote_reserve < minimum_quote:
            with self._lock:
                self._reject(
                    f"quote reserve below {self.min_quote_reserve_sol:g} SOL equivalent",
                    dex_id,
                )
            return
        with self._lock:
            self._stage_counts["vaults_valid"] += 1
            self._stages_by_dex[(dex_id, "vaults_valid")] += 1
        observed_at = pd.Timestamp.now(tz="UTC")
        fee_bps = (
            state.curve_fee_rate / 100.0
            if dex_id == "raydium-launchlab" and state.curve_fee_rate is not None
            else state.pool_fee_bps
        )
        market = DexMarketSnapshot(
            market_id=f"solana:{dex_id}:{pool_address}",
            chain_id="solana",
            dex_id=dex_id,
            pool_address=pool_address,
            base_mint=state.mint_a,
            quote_mint=state.mint_b,
            base_symbol=state.mint_a[:8],
            quote_symbol=state.mint_b[:8],
            price_usd=None,
            price_native=None,
            quote_price_usd=None,
            liquidity_usd=None,
            volume_24h_usd=None,
            buys_24h=0,
            sells_24h=0,
            pool_fee_bps=fee_bps,
            pair_created_at=None,
            observed_at=observed_at,
            source="solana-program-finder",
            onchain_last_update_at=observed_at,
            pool_fee_source=(
                state.pool_fee_source or ONCHAIN_POOL_FEE_SOURCES.get(dex_id)
                if fee_bps is not None
                else None
            ),
        )
        with self._lock:
            if pool_address in self.known_pools:
                return
            self._candidates[pool_address] = market
            self.catalog.save_pending_market(market)

    @staticmethod
    def _sliced_vault_amount(account) -> int:
        if account.owner not in {SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
            raise ValueError("vault is not owned by a supported token program")
        if len(account.data) != 8:
            raise ValueError("sliced vault amount must contain exactly 8 bytes")
        return int.from_bytes(account.data, "little")

    def _reconcile_candidate_graph(self, *, log_by_dex: bool = False) -> None:
        started = time.perf_counter()
        with self._lock:
            candidates = dict(self._candidates)
            retained = _prune_discovery_graph(
                candidates.values(), max_cycle_hops=self.route_max_hops
            )
            # Discovery is additive: graph pruning may reject this run's new
            # candidates, but must never retract an already catalogued pool.
            dropped = (set(candidates) - retained) - self.known_pools
            newly_accepted = retained - self.known_pools
            if dropped:
                self.catalog.delete_pools(dropped)
            for dropped_address in dropped:
                self._markets.pop(dropped_address, None)
                self.known_pools.discard(dropped_address)
            for retained_address in newly_accepted:
                retained_market = candidates[retained_address]
                self.catalog.save_market(retained_market)
                self._markets[retained_address] = retained_market
                self.known_pools.add(retained_address)
            self._accepted += len(newly_accepted)
        self._graph_last_ms = (time.perf_counter() - started) * 1000.0
        self._graph_runs += 1
        with self._lock:
            catalog_markets = tuple(self._markets.values())
        eligible_markets, routes = build_listener_route_plan(
            catalog_markets,
            base_mints={WRAPPED_SOL_MINT},
            max_hops=self.configured_route_max_hops,
            include_novel_four_hop=LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES,
            search_step_cap=LISTENER_ROUTE_GRAPH_STEP_CAP,
        )
        graph_path = self.catalog.path.parent / "pool_graph.json"
        graph_path.parent.mkdir(parents=True, exist_ok=True)
        graph_payload = {
            "catalog_fingerprint": listener_route_plan_fingerprint(catalog_markets),
            "eligible_pool_addresses": [m.pool_address for m in eligible_markets],
            "templates": [[list(leg) for leg in route] for route in routes],
            "graph_rules": {
                "base_mints": [WRAPPED_SOL_MINT],
                "max_hops": self.configured_route_max_hops,
                "include_novel_four_hop_templates": LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES,
                "search_step_cap": LISTENER_ROUTE_GRAPH_STEP_CAP,
                "allow_repeated_mints": True,
                "allow_pool_reuse": False,
                "route_representation": "directed_mint_templates",
            },
        }
        temporary_path = graph_path.with_suffix(graph_path.suffix + ".tmp")
        temporary_path.write_text(json.dumps(graph_payload, separators=(",", ":")) + "\n")
        temporary_path.replace(graph_path)
        logger.info("Wrote listener route plan: pools=%d templates=%d path=%s",
                    len(eligible_markets), len(routes), graph_path)
        if log_by_dex:
            logger.info(
                "Pool graph filtering complete: candidates=%d cycle_eligible=%d mint_templates=%d candidate_pool_slots=%d removed=%d",
                len(candidates),
                len(retained),
                len(routes),
                sum(len(leg) for template in routes for leg in template),
                len(dropped),
            )
            for dex_id in sorted({market.dex_id for market in candidates.values()}):
                dex_candidates = sum(market.dex_id == dex_id for market in candidates.values())
                dex_retained = sum(
                    address in retained
                    for address, market in candidates.items()
                    if market.dex_id == dex_id
                )
                logger.info(
                    "Pool graph filter by DEX: dex=%s candidates=%d cycle_eligible=%d removed=%d",
                    dex_id,
                    dex_candidates,
                    dex_retained,
                    dex_candidates - dex_retained,
                )

    async def _batch_worker(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set() or not self._update_queue.empty():
            try:
                first = await asyncio.wait_for(self._update_queue.get(), timeout=0.25)
            except asyncio.TimeoutError:
                continue
            batch = [first]
            deadline = asyncio.get_running_loop().time() + 0.05
            while len(batch) < 100:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    break
                try:
                    batch.append(
                        await asyncio.wait_for(self._update_queue.get(), timeout=remaining)
                    )
                except asyncio.TimeoutError:
                    break
            # Keep the newest account state for each address in this batch.
            updates = {item[1]: item for item in batch}
            candidates = []
            for item in updates.values():
                dex_id, address, _slot, data, _received, state_override = item
                if address in self.known_pools or address in self._seen_pools:
                    continue
                state = state_override or _decode_onchain_pool(dex_id, data)
                if (
                    state is not None
                    and state.mint_a
                    and state.mint_b
                    and state.mint_a != state.mint_b
                    and dex_id
                    in {
                        "raydium-cpmm",
                        "pumpswap",
                        "meteora-damm-v2",
                        "raydium-amm-v4",
                        "raydium-launchlab",
                        "pump-fun",
                    }
                    and state.swaps_enabled is not False
                ):
                    candidates.append((item, state))
            mint_addresses = tuple(
                dict.fromkeys(
                    mint
                    for _item, state in candidates
                    for mint in (state.mint_a, state.mint_b)
                    if mint and mint not in self._mint_accounts_checked
                )
            )
            if mint_addresses:
                self._mint_account_cache.update(
                    await asyncio.to_thread(
                        self.rpc.get_multiple_accounts,
                        mint_addresses,
                        on_batch=lambda batch, accounts: self._save_account_checkpoint_batch(
                            "mint", batch, accounts
                        ),
                    )
                )
                self._mint_accounts_checked.update(mint_addresses)
            mint_valid = [
                (item, state)
                for item, state in candidates
                if all(
                    mint in self._mint_account_cache
                    and _spl_mint_rejection(self._mint_account_cache[mint]) is None
                    for mint in (state.mint_a, state.mint_b)
                )
            ]
            vault_addresses = tuple(
                dict.fromkeys(
                    vault
                    for _item, state in mint_valid
                    for vault in (state.vault_a, state.vault_b)
                    if vault and vault not in self._vault_accounts_checked
                )
            )
            if vault_addresses:
                self._vault_account_cache.update(
                    await asyncio.to_thread(
                        self.rpc.get_multiple_accounts,
                        vault_addresses,
                        data_slice=(64, 8),
                        on_batch=lambda batch, accounts: self._save_account_checkpoint_batch(
                            "vault", batch, accounts
                        ),
                    )
                )
                self._vault_accounts_checked.update(vault_addresses)
            for item in batch:
                try:
                    await self._process_update(*item)
                finally:
                    self._update_queue.task_done()
            self.stats.finder_update_queue_size = self._update_queue.qsize()

    async def run(self) -> None:
        stop_event = asyncio.Event()
        batch_task: asyncio.Task[None] | None = None
        summary_task: asyncio.Task[None] | None = None
        try:
            if self.refresh_discovery:
                self._discovery_checkpoint.unlink(missing_ok=True)
                logger.info("Refreshing provider and RPC account snapshots")
            logger.info(
                "Starting pool finder for cluster=%s with %d DEX programs; known pools=%d; catalog=%s",
                solana_cluster(),
                len(SOLANA_DEX_PROGRAMS),
                len(self.known_pools),
                self.catalog.path,
            )
            batch_task = asyncio.create_task(self._batch_worker(stop_event))
            summary_task = asyncio.create_task(self._summary_loop(stop_event))
            if self.full_rpc_scan:
                discoveries: list[OnchainPoolDiscovery] = []
                logger.info(
                    "Starting optional full getProgramAccounts scan across configured DEXes"
                )
                await asyncio.to_thread(
                    self.rpc.discover,
                    on_batch=discoveries.extend,
                    collect=False,
                )
                logger.info("Full RPC scan decoded %d pool candidates", len(discoveries))
            else:
                logger.info("Starting cluster-specific DEX index discovery")
                discoveries = await asyncio.to_thread(self._discover_indexed_pool_candidates)
                if solana_cluster() == "devnet":
                    logger.info(
                        "Scanning PumpSwap pools directly via Devnet RPC; no Devnet index is configured"
                    )
                    pump_swap_discoveries = await asyncio.to_thread(
                        self.rpc.discover,
                        dex_ids=("pumpswap",),
                    )
                    discoveries.extend(pump_swap_discoveries)
            if self.refilter_existing:
                existing = tuple(self._markets.values())
                logger.info("Refiltering %d catalogued pools against current on-chain mint rules", len(existing))
                accounts = await asyncio.to_thread(
                    self.rpc.get_multiple_accounts,
                    tuple(market.pool_address for market in existing),
                    progress_label="existing pools for refilter",
                )
                for market in existing:
                    account = accounts.get(market.pool_address)
                    if account is None:
                        continue
                    state = _decode_onchain_pool(market.dex_id, account.data)
                    if state is not None:
                        discoveries.append(OnchainPoolDiscovery(market.dex_id, market.pool_address, state))
            if any(discovery.dex_id == "meteora-damm-v2" for discovery in discoveries):
                try:
                    self._current_slot = await asyncio.to_thread(self.rpc.current_slot)
                except Exception as exc:
                    self._current_slot = None
                    logger.warning(
                        "Could not read current slot for DAMM v2 activation checks: %s",
                        exc,
                    )
            refiltered_existing: set[str] = set()
            # Validate and catalog newly indexed pools before pruning graph edges.
            # A first run has no cross-DEX graph yet, so pruning here would prevent
            # the catalog from ever acquiring the pools needed to form one.
            for discovery in discoveries:
                if (discovery.pool_address in self.known_pools and not self.refilter_existing) or (
                    not self.refresh_discovery and discovery.pool_address in self._candidates
                ):
                    continue
                if discovery.pool_address in self.known_pools:
                    # Reuse the normal validation pipeline while preserving the
                    # catalog membership after the candidate is rechecked.
                    refiltered_existing.add(discovery.pool_address)
                    self.known_pools.discard(discovery.pool_address)
                self._update_queue.put_nowait(
                    (
                        discovery.dex_id,
                        discovery.pool_address,
                        0,
                        b"",
                        int(time.time() * 1000),
                        discovery.state,
                    )
                )
            self.stats.finder_update_queue_size = self._update_queue.qsize()
            await self._update_queue.join()
            self.known_pools.update(refiltered_existing)
            with self._lock:
                self._log_filter_summary(detailed=True)
            # Candidate updates are saved as pending rows during validation.
            # Prune the complete graph once, after all discoveries are processed.
            await asyncio.to_thread(self._reconcile_candidate_graph, log_by_dex=True)
            logger.info("Pool discovery checkpoint retained: %s", self._discovery_checkpoint)
            stop_event.set()
        finally:
            stop_event.set()
            if batch_task is not None:
                await batch_task
            if summary_task is not None:
                await summary_task
            self.catalog.close()


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(
        description="Discover DEX pools for the configured chain provider"
    )
    parser.add_argument(
        "--chain",
        choices=("solana", "base"),
        default=os.getenv("CHAIN_PROVIDER", "solana").lower(),
        help="Provider chain to discover (defaults to CHAIN_PROVIDER, then solana)",
    )
    parser.add_argument(
        "--full-rpc-scan",
        action="store_true",
        help="Use the exhaustive partitioned getProgramAccounts scanner instead of provider indexes",
    )
    parser.add_argument(
        "--refresh-discovery",
        action="store_true",
        help="Ignore saved provider/account snapshots and revalidate discovered pending pools",
    )
    parser.add_argument(
        "--refilter-existing",
        action="store_true",
        help="Revalidate catalogued pools on-chain with current mint rules; existing catalog rows are preserved",
    )
    parser.add_argument(
        "--dexpaprika-pool-file",
        type=Path,
        action="append",
        help="supplement provider indexes with a DexPaprika JSON export (repeat to merge multiple files); accounts are still validated on-chain",
    )
    args = parser.parse_args()
    if args.refresh_discovery:
        print(
            "WARNING: --refresh-discovery deletes the saved finder checkpoint and "
            "restarts provider/account discovery.",
            flush=True,
        )
        try:
            answer = input("Continue and discard saved discovery progress? [y/N] ").strip().lower()
        except EOFError:
            answer = ""
        if answer not in {"y", "yes"}:
            print("Discovery refresh cancelled; saved progress was not changed.", flush=True)
            return
    if args.chain == "base":
        from .providers import get_provider

        provider = get_provider(
            "base",
            rpc_url=os.getenv("BASE_EVM_RPC_URL"),
            timeout=float(os.getenv("EVM_RPC_TIMEOUT", "15")),
            from_block=int(os.getenv("EVM_DISCOVERY_FROM_BLOCK", "0")) or None,
            max_blocks=int(os.getenv("EVM_DISCOVERY_MAX_BLOCKS", "20000")),
            log_block_chunk=int(os.getenv("EVM_LOG_BLOCK_CHUNK", "2000")),
        )
        if args.refresh_discovery:
            provider.reset_discovery_checkpoints()
        provider.refresh()
        markets, health = provider.get_markets()
        routes = provider.get_routes()
        print(
            json.dumps(
                {
                    "chain_id": provider.chain_id,
                    "market_count": len(markets),
                    "new_pool_count": health.get("new_pools", 0),
                    "sample_pools": markets[:10],
                    "route_count": len(routes),
                    "sample_routes": routes[:10],
                    "health": health,
                },
                indent=2,
            )
        )
        if not health.get("ready"):
            raise SystemExit(1)
        return
    try:
        asyncio.run(
            SolanaPoolFinder(
                full_rpc_scan=args.full_rpc_scan,
                refresh_discovery=args.refresh_discovery,
                refilter_existing=args.refilter_existing,
                dexp_external_pool_file=args.dexpaprika_pool_file,
            ).run()
        )
    except KeyboardInterrupt:
        logger.info("Pool finder stopped")


if __name__ == "__main__":
    main()
