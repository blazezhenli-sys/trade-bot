"""Cluster-specific Solana endpoints and local data paths."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()


_CLUSTERS = {
    "mainnet": "mainnet-beta",
    "mainnet-beta": "mainnet-beta",
    "devnet": "devnet",
}

_HTTP_RPC_URLS = {
    "mainnet-beta": "https://api.mainnet-beta.solana.com",
    "devnet": "https://api.devnet.solana.com",
}

_WEBSOCKET_RPC_URLS = {
    "mainnet-beta": "wss://api.mainnet-beta.solana.com",
    "devnet": "wss://api.devnet.solana.com",
}

SOLANA_DEVNET_GENESIS_HASH = "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG"
SOLANA_MAINNET_GENESIS_HASH = "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"

_DEVNET_PROGRAM_IDS = {
    "raydium-amm-v4": "DRaya7Kj3aMWQSy19kSjvmuwq9docCHofyP9kanQGaav",
    "raydium-cpmm": "DRaycpLY18LhpbydsBWbVJtxpNv9oXPgjRSfpF2bWpYb",
    "raydium-clmm": "DRayAUgENGQBKVaX8owNhgzkEDyoHTGVEGHVJT1E9pfH",
    "raydium-launchlab": "DRay6fNdQ5J82H7xV6uq2aV3mNrUZ1J4PgSKsWgptcm6",
}


def solana_cluster() -> str:
    """Return the selected Solana cluster (mainnet-beta by default)."""
    configured = os.getenv("SOLANA_CLUSTER", "mainnet-beta").strip().lower()
    try:
        return _CLUSTERS[configured]
    except KeyError as exc:
        supported = ", ".join(sorted(_CLUSTERS))
        raise ValueError(
            f"Unsupported SOLANA_CLUSTER {configured!r}; choose one of: {supported}"
        ) from exc


def solana_http_rpc_url() -> str:
    """Return an RPC override scoped to the selected cluster."""
    cluster = solana_cluster()
    scoped = os.getenv(f"SOLANA_{cluster.upper().replace('-', '_')}_HTTP_RPC_URL")
    if scoped:
        return scoped
    # The legacy generic override belongs to the historical mainnet profile.
    # Ignoring it on devnet prevents an existing mainnet .env from mixing RPCs.
    if cluster == "mainnet-beta":
        return os.getenv("SOLANA_HTTP_RPC_URL", _HTTP_RPC_URLS[cluster])
    return _HTTP_RPC_URLS[cluster]


def solana_transaction_rpc_url() -> str:
    """Return the HTTP endpoint for transaction preparation and simulation."""
    cluster = solana_cluster()
    prefix = f"SOLANA_{cluster.upper().replace('-', '_')}"
    configured = os.getenv(f"{prefix}_TRANSACTION_RPC_URL")
    if configured:
        return configured
    api_key = os.getenv("SOLANA_HELIUS_API_KEY", "").strip()
    if api_key:
        helius_host = (
            "mainnet.helius-rpc.com" if cluster == "mainnet-beta"
            else "devnet.helius-rpc.com"
        )
        return f"https://{helius_host}/?api-key={api_key}"
    return solana_http_rpc_url()


def solana_priority_fee_rpc_urls() -> tuple[str, ...]:
    """Return HTTP endpoints used only for priority-fee sampling."""
    cluster = solana_cluster()
    prefix = f"SOLANA_{cluster.upper().replace('-', '_')}_PRIORITY_FEE_RPC_URLS"
    configured = os.getenv(prefix) or os.getenv("SOLANA_PRIORITY_FEE_RPC_URLS")
    if configured:
        urls = tuple(dict.fromkeys(
            value.strip() for value in configured.split(",") if value.strip()
        ))
        if urls:
            return urls
    primary = solana_http_rpc_url()
    if cluster == "mainnet-beta":
        return tuple(dict.fromkeys((primary, "https://solana-rpc.publicnode.com")))
    return (primary,)


def solana_websocket_rpc_urls() -> tuple[str, ...]:
    """Return WebSocket RPC endpoints scoped to the selected cluster."""
    cluster = solana_cluster()
    prefix = f"SOLANA_{cluster.upper().replace('-', '_')}"
    configured_list = os.getenv(f"{prefix}_WS_URLS")
    configured_single = os.getenv(f"{prefix}_WS_URL")
    if cluster == "mainnet-beta":
        configured_list = configured_list or os.getenv("SOLANA_WS_URLS")
        configured_single = configured_single or os.getenv("SOLANA_WS_URL")
    if configured_list:
        urls = tuple(value.strip() for value in configured_list.split(",") if value.strip())
        if urls:
            return urls
    if configured_single:
        return (configured_single,)
    return (_WEBSOCKET_RPC_URLS[cluster],)


def solana_websocket_rpc_url() -> str:
    """Return the primary WebSocket RPC endpoint for the selected cluster."""
    return solana_websocket_rpc_urls()[0]


def solana_catalog_path() -> Path:
    """Return the selected cluster's isolated catalog path."""
    cluster = solana_cluster()
    prefix = f"SOLANA_{cluster.upper().replace('-', '_')}"
    configured = os.getenv(f"{prefix}_DEX_CATALOG_PATH")
    if cluster == "mainnet-beta":
        configured = configured or os.getenv("SOLANA_DEX_CATALOG_PATH")
    if configured:
        return Path(configured)
    data_dir = Path(__file__).resolve().parents[2] / "data"
    suffix = "_devnet" if cluster == "devnet" else ""
    return data_dir / f"solana_dex_catalog{suffix}.sqlite3"


def solana_route_executor_program_id() -> str | None:
    """Return a route-executor ID scoped to the selected cluster."""
    cluster = solana_cluster()
    if cluster == "mainnet-beta":
        return (
            os.getenv("SOLANA_MAINNET_ROUTE_EXECUTOR_PROGRAM_ID")
            or os.getenv("SOLANA_ROUTE_EXECUTOR_PROGRAM_ID")
        )
    scoped = os.getenv(
        f"SOLANA_{cluster.upper().replace('-', '_')}_ROUTE_EXECUTOR_PROGRAM_ID"
    )
    if scoped:
        return scoped
    return None


def solana_program_id(dex_id: str, mainnet_program_id: str) -> str:
    """Return a known cluster-specific DEX program ID, if one differs."""
    if solana_cluster() == "devnet":
        return _DEVNET_PROGRAM_IDS.get(dex_id, mainnet_program_id)
    return mainnet_program_id

