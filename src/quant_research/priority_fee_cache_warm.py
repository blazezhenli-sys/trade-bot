"""Warm persisted account-specific Solana priority-fee samples."""

from __future__ import annotations

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import json
import math
import os
from threading import BoundedSemaphore
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit

from .dex_market_data import (
    SolanaDexCatalog,
    SolanaDexMarketMonitor,
    SolanaProgramPoolDiscovery,
    DexMarketDataError,
    WRAPPED_SOL_MINT,
)
from .solana_config import solana_catalog_path, solana_priority_fee_rpc_urls


MAX_CONCURRENT_FETCHES = 10


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Continuously refresh account-specific priority-fee samples for route pool sets."
        )
    )
    parser.add_argument(
        "mode",
        nargs="?",
        choices=("init", "default"),
        default="default",
        help="init includes configured Alchemy; default uses the two public RPC APIs",
    )
    parser.add_argument("--max-hops", type=int, default=4)
    parser.add_argument(
        "--missing-only", action="store_true",
        help="refresh only route sets with no entry in the cache",
    )
    parser.add_argument(
        "--stale-only", action="store_true",
        help="refresh only route sets with an existing but expired cache entry",
    )
    parser.add_argument("--write-every", type=int, default=10,
                        help="persist cache after this many RPC attempts")
    args = parser.parse_args()
    if args.missing_only and args.stale_only:
        parser.error("--missing-only and --stale-only cannot be used together")
    if args.write_every < 1:
        parser.error("--write-every must be at least 1")
    cache_path = solana_catalog_path().with_suffix(".priority-fees.json")
    try:
        payload = json.loads(cache_path.read_text())
    except (OSError, ValueError):
        payload = []
    rows = payload.get("entries", []) if isinstance(payload, dict) else payload
    saved_index = payload.get("current_index", 0) if isinstance(payload, dict) else 0

    catalog = SolanaDexCatalog()
    monitor = SolanaDexMarketMonitor(
        catalog=catalog,
        route_base_mints={WRAPPED_SOL_MINT},
        route_calculations_enabled=True,
        rpc_discovery_enabled=False,
    )
    monitor.route_graph_max_depth = max(2, min(4, args.max_hops))
    try:
        _eligible_markets, route_candidates = monitor._listener_graph_plan(force=True)
        account_sets = sorted({tuple(sorted(set(route))) for route in route_candidates})
    finally:
        catalog.close()
        if monitor._network_fee_executor is not None:
            monitor._network_fee_executor.shutdown(wait=False, cancel_futures=True)
    if not account_sets:
        parser.error("the catalog has no wSOL route pool sets to warm")

    configured_urls = solana_priority_fee_rpc_urls()
    public_urls = (
        "https://api.mainnet-beta.solana.com",
        "https://solana-rpc.publicnode.com",
    )
    alchemy_urls = tuple(
        url for url in configured_urls
        if "alchemy" in (urlsplit(url).hostname or "").lower()
    )
    # In init mode, use the configured Alchemy endpoint(s) for every route set.
    # Mixing public endpoints here would round-robin most work onto their much
    # lower request limits. Fall back to public RPCs only when no Alchemy URL is
    # configured.
    urls = (alchemy_urls or public_urls) if args.mode == "init" else public_urls
    discoveries = [SolanaProgramPoolDiscovery(rpc_url=url) for url in urls]
    provider_limits = []
    for discovery in discoveries:
        if "alchemy" in (urlsplit(discovery.rpc_url).hostname or "").lower():
            # Alchemy permits up to 15 RPC requests per second.
            discovery._rpc_min_interval_seconds = 1.0 / 15.0
            provider_limits.append(None)
        else:
            # Keep at most one active fetch against each other provider.
            discovery._rpc_min_interval_seconds = 1.0
            provider_limits.append(BoundedSemaphore(1))

    refreshed: dict[tuple[str, ...], dict[str, object]] = {}
    for row in rows if isinstance(rows, list) else []:
        try:
            accounts = tuple(sorted(set(str(value) for value in row["accounts"])))
            if accounts:
                refreshed[accounts] = row
        except (KeyError, TypeError):
            continue
    all_account_sets = account_sets
    if args.missing_only:
        account_sets = [accounts for accounts in account_sets if accounts not in refreshed]
        if not account_sets:
            print(f"No missing route sets; cache: {cache_path}", flush=True)
            return
    elif args.stale_only:
        freshness_seconds = max(15.0, float(os.getenv("SOLANA_NETWORK_FEE_CACHE_SECONDS", "14400")))
        now = datetime.now(timezone.utc)

        def entry_is_stale(accounts: tuple[str, ...]) -> bool:
            row = refreshed.get(accounts)
            if row is None:
                return False
            try:
                observed_at = datetime.fromisoformat(str(row["observed_at"]).replace("Z", "+00:00"))
                if observed_at.tzinfo is None:
                    observed_at = observed_at.replace(tzinfo=timezone.utc)
                return (now - observed_at).total_seconds() > freshness_seconds
            except (KeyError, TypeError, ValueError):
                return True

        account_sets = [accounts for accounts in account_sets if entry_is_stale(accounts)]
        if not account_sets:
            print(f"No stale route sets; cache: {cache_path}", flush=True)
            return
    def fetch(index: int, accounts: tuple[str, ...]):
        discovery = discoveries[(index - 1) % len(discoveries)]
        try:
            for attempt in range(2):
                try:
                    samples = sorted(discovery.recent_prioritization_fees(accounts))
                    break
                except DexMarketDataError as exc:
                    message = str(exc)
                    if "HTTP 429" not in message or attempt == 1:
                        raise
                    retry_after = 1.0
                    marker = "Retry-After:"
                    if marker in message:
                        try:
                            retry_after = max(
                                1.0,
                                min(4.0, float(message.split(marker, 1)[1].strip().split()[0])),
                            )
                        except (ValueError, IndexError):
                            retry_after = 1.0
                    with discovery._rpc_counter_lock:
                        discovery._rpc_cooldown_until = max(
                            discovery._rpc_cooldown_until,
                            time.monotonic() + retry_after,
                        )
            percentile = max(0, math.ceil(len(samples) * 0.75) - 1)
            observed_at = datetime.now(timezone.utc)
            row = {
                "accounts": list(accounts),
                "micro_lamports_per_compute_unit": samples[percentile] if samples else 0,
                "observed_at": observed_at.isoformat(),
                "source": (
                    "public Solana RPC, recent fees (75th percentile; "
                    f"{urlsplit(discovery.rpc_url).hostname})"
                ),
            }
            return index, accounts, row, None
        except Exception as exc:
            return index, accounts, None, str(exc)

    def fetch_with_provider_limit(index: int, accounts: tuple[str, ...]):
        provider_index = (index - 1) % len(discoveries)
        limit = provider_limits[provider_index]
        if limit is None:
            return fetch(index, accounts)
        with limit:
            return fetch(index, accounts)

    def save_cache() -> None:
        temporary = cache_path.with_suffix(cache_path.suffix + ".tmp")
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        temporary.write_text(json.dumps({
            "current_index": (
                int(saved_index) % len(all_account_sets)
                if (args.missing_only or args.stale_only) and all_account_sets
                else index % len(account_sets)
            ),
            "entries": list(refreshed.values()),
        }, separators=(",", ":")))
        temporary.replace(cache_path)

    print(
        f"{'Warming missing' if args.missing_only else 'Refreshing stale' if args.stale_only else 'Continuously crawling'} "
        f"{len(account_sets)} route pool sets; cache: {cache_path}", flush=True
    )
    attempts = 0
    try:
        index = 0 if args.missing_only else int(saved_index) % len(account_sets)
    except (TypeError, ValueError):
        index = 0
    executor = ThreadPoolExecutor(max_workers=MAX_CONCURRENT_FETCHES)
    pending = {}
    in_flight_by_provider = [0] * len(discoveries)

    def submit_available() -> None:
        nonlocal index
        while len(pending) < MAX_CONCURRENT_FETCHES:
            if args.missing_only and index >= len(account_sets):
                return
            if args.missing_only:
                route_index = index
                provider_index = route_index % len(discoveries)
                if (
                    provider_limits[provider_index] is not None
                    and in_flight_by_provider[provider_index] > 0
                ):
                    return
                index += 1
                selected = (route_index, provider_index)
            else:
                selected = None
                for _ in range(len(account_sets)):
                    route_index = index
                    index = (index + 1) % len(account_sets)
                    provider_index = route_index % len(discoveries)
                    if (
                        provider_limits[provider_index] is None
                        or in_flight_by_provider[provider_index] == 0
                    ):
                        selected = (route_index, provider_index)
                        break
            if selected is None:
                return
            route_index, provider_index = selected
            future = executor.submit(
                fetch_with_provider_limit,
                route_index + 1,
                account_sets[route_index],
            )
            pending[future] = provider_index
            in_flight_by_provider[provider_index] += 1

    try:
        submit_available()
        while True:
            if args.missing_only and not pending and index >= len(account_sets):
                break
            completed, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in completed:
                route_index, accounts, row, error = future.result()
                provider_index = pending.pop(future)
                in_flight_by_provider[provider_index] -= 1
                attempts += 1
                if error is not None:
                    print(f"set {route_index}/{len(account_sets)} failed: {error}", flush=True)
                else:
                    refreshed[accounts] = row
                    print(f"refreshed set {route_index}/{len(account_sets)} ({len(accounts)} route accounts)", flush=True)
                if attempts % args.write_every == 0:
                    save_cache()
                submit_available()
    except KeyboardInterrupt:
        pass
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
        save_cache()


if __name__ == "__main__":
    main()
