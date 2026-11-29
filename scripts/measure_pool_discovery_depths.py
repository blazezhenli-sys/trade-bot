#!/usr/bin/env python3
"""Read-only indexed-pool scan at cumulative A/B/C/D provider depths.

Fetches each provider only once, up to depth D, then reports cumulative unique
pool-address counts at each requested depth. It does not fetch account data or
write to the catalog.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import logging
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from quant_research.solana_pool_finder import SolanaPoolIndexDiscovery  # noqa: E402

EXPERIMENTS = {
    "A": {"raydium": 5_000, "meteora": 5_000, "pumpswap": 5_000, "launchlab": 1_000},
    "B": {"raydium": 10_000, "meteora": 10_000, "pumpswap": 10_000, "launchlab": 2_500},
    "C": {"raydium": 20_000, "meteora": 20_000, "pumpswap": 20_000, "launchlab": 5_000},
    "D": {"raydium": 40_000, "meteora": 40_000, "pumpswap": 40_000, "launchlab": 10_000},
}
PAGE_SIZE = {"raydium": 1_000, "meteora": 1_000, "pumpswap": 100, "launchlab": 100}
ENV_LIMIT = {
    "raydium": "SOLANA_RAYDIUM_MAX_PAGES",
    "meteora": "SOLANA_METEORA_MAX_PAGES",
    "pumpswap": "SOLANA_PUMPSWAP_MAX_PAGES",
    "launchlab": "SOLANA_LAUNCHLAB_MAX_PAGES",
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", type=Path, help="also write the report as JSON")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    for provider, target in EXPERIMENTS["D"].items():
        os.environ[ENV_LIMIT[provider]] = str((target + PAGE_SIZE[provider] - 1) // PAGE_SIZE[provider])
    discovery = SolanaPoolIndexDiscovery()
    results = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(discovery.discover_provider, p): p for p in EXPERIMENTS["D"]}
        for future in concurrent.futures.as_completed(futures):
            provider = futures[future]
            results[provider] = future.result()
    # Provider APIs return one list per DEX; Raydium shares one paged endpoint.
    by_provider = {
        "raydium": sorted(set(results["raydium"].get("raydium-amm-v4", ())) | set(results["raydium"].get("raydium-cpmm", ()))),
        "meteora": list(dict.fromkeys(results["meteora"].get("meteora-damm-v2", ()))),
        "pumpswap": list(dict.fromkeys(results["pumpswap"].get("pumpswap", ()))),
        "launchlab": list(dict.fromkeys(results["launchlab"].get("raydium-launchlab", ()))),
    }
    report = {"unit": "unique indexed pool addresses; no account decoding", "experiments": {}}
    for label, targets in EXPERIMENTS.items():
        report["experiments"][label] = {
            provider: {
                "target": target,
                "returned": min(target, len(by_provider[provider])),
                "provider_returned_up_to_D": len(by_provider[provider]),
                "complete_to_target": len(by_provider[provider]) >= target,
            }
            for provider, target in targets.items()
        }
    print(json.dumps(report, indent=2))
    if args.json:
        args.json.write_text(json.dumps(report, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
