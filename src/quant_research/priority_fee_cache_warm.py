"""Warm persisted account-specific Solana priority-fee samples."""

from __future__ import annotations

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import json
import math
import os
import tempfile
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
    LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES,
    LISTENER_ROUTE_GRAPH_STEP_CAP,
    build_listener_route_plan,
    listener_route_plan_fingerprint,
)
from .solana_config import solana_catalog_path, solana_priority_fee_rpc_urls


MAX_CONCURRENT_FETCHES = 10


def _default_route_hops() -> int:
    try:
        value = int(os.getenv("SOLANA_ROUTE_MAX_HOPS", "4"))
    except ValueError:
        value = 4
    return max(2, min(4, value))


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
    parser.add_argument(
        "--max-hops", type=int, default=_default_route_hops(),
        help="maximum route hops (defaults to SOLANA_ROUTE_MAX_HOPS, or 4)",
    )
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
    print(f"Loading Solana pool catalog and fee cache: {cache_path}", flush=True)
    try:
        payload = json.loads(cache_path.read_text())
    except (OSError, ValueError):
        payload = []
    rows = payload.get("entries", []) if isinstance(payload, dict) else payload
    saved_index = payload.get("current_index", 0) if isinstance(payload, dict) else 0

    max_hops = max(2, min(4, args.max_hops))
    graph_path = solana_catalog_path().parent / "pool_graph.json"
    graph_payload = None
    print(f"Checking for simulator route templates before route building: {graph_path}", flush=True)
    try:
        candidate = json.loads(graph_path.read_text())
        rules = candidate.get("graph_rules", {}) if isinstance(candidate, dict) else {}
        catalog_probe = SolanaDexCatalog()
        try:
            catalog_markets, _observations, _checkpoints = catalog_probe.load()
        finally:
            catalog_probe.close()
        if (
            isinstance(candidate, dict)
            and isinstance(candidate.get("templates"), list)
            and rules.get("base_mints") == [WRAPPED_SOL_MINT]
            and candidate.get("catalog_fingerprint")
            == listener_route_plan_fingerprint(catalog_markets)
            and bool(rules.get("include_novel_four_hop_templates"))
            == LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES
            and int(rules.get("search_step_cap", 0)) == LISTENER_ROUTE_GRAPH_STEP_CAP
            and 2 <= int(rules.get("max_hops", 0)) <= max_hops
            and set(candidate.get("eligible_pool_addresses", ()))
            == {
                str(pool)
                for route in candidate["templates"]
                for leg in route
                for pool in leg
            }
        ):
            graph_payload = candidate
            print(
                f"Will read route templates from {graph_path} "
                f"({len(candidate['templates']):,} templates, "
                f"up to {int(rules['max_hops'])} hops; requested up to {max_hops})",
                flush=True,
            )
        else:
            print(
                "Will not read simulator templates: templates are missing, the root "
                "does not match, or the file's hop limit is invalid / exceeds the "
                "requested limit; catalog search will be used",
                flush=True,
            )
    except (OSError, ValueError, TypeError):
        print("Will not read simulator templates: file is unavailable or invalid; catalog search will be used", flush=True)

    print("Building wSOL route pool sets…", flush=True)
    if graph_payload is not None:
        route_candidates = tuple(
            tuple(tuple(str(pool) for pool in leg) for leg in route)
            for route in graph_payload["templates"]
            if isinstance(route, list) and route
        )
        eligible_pool_count = sum(
            bool(edge.get("eligible")) for edge in graph_payload.get("edges", [])
            if isinstance(edge, dict)
        )
        source = f"{graph_path} simulator output"
    else:
        catalog = SolanaDexCatalog()
        monitor = SolanaDexMarketMonitor(
            catalog=catalog,
            route_base_mints={WRAPPED_SOL_MINT},
            route_calculations_enabled=True,
            rpc_discovery_enabled=False,
        )
        monitor.route_graph_max_depth = max_hops
        try:
            markets = monitor._market_values_snapshot()
            eligible_markets, route_candidates = build_listener_route_plan(
                markets,
                base_mints={WRAPPED_SOL_MINT},
                max_hops=monitor.route_graph_max_depth,
                include_novel_four_hop=LISTENER_INCLUDE_NOVEL_FOUR_HOP_TEMPLATES,
                search_step_cap=LISTENER_ROUTE_GRAPH_STEP_CAP,
            )
            eligible_pool_count = len(eligible_markets)
            source = "catalog graph search (no matching simulator templates found)"
        finally:
            catalog.close()
            if monitor._network_fee_executor is not None:
                monitor._network_fee_executor.shutdown(wait=False, cancel_futures=True)
    # Route evaluation uses the first pool in each leg as its representative
    # route and keys priority-fee samples by that exact pool tuple.
    account_sets = sorted({
        tuple(sorted({leg[0] for leg in route if leg}))
        for route in route_candidates
        if route and all(route)
    })
    print(
        f"Route planning complete from {source}: {eligible_pool_count} eligible pools, "
        f"{len(account_sets)} distinct representative pool sets",
        flush=True,
    )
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
        print(
            f"Missing-only comparison: {len(all_account_sets):,} route sets, "
            f"{len(refreshed):,} cached account sets, {len(account_sets):,} missing",
            flush=True,
        )
        if account_sets:
            print(f"First missing key: {list(account_sets[0])}", flush=True)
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
        # Multiple warmers can run at once (for example, a continuous init
        # crawl alongside a missing-only pass). Merge the latest disk snapshot
        # before writing so a process with an older in-memory index cannot
        # erase entries another process has just added.
        try:
            disk_payload = json.loads(cache_path.read_text())
            disk_rows = disk_payload.get("entries", []) if isinstance(disk_payload, dict) else disk_payload
            for row in disk_rows if isinstance(disk_rows, list) else []:
                try:
                    accounts = tuple(sorted(set(str(value) for value in row["accounts"])))
                    if accounts and accounts not in refreshed:
                        refreshed[accounts] = row
                except (KeyError, TypeError):
                    continue
        except (OSError, ValueError):
            pass
        temporary = cache_path.with_suffix(cache_path.suffix + f".{os.getpid()}.tmp")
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
