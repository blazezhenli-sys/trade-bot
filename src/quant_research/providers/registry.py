"""Provider registry. New chains register an implementation here."""

from __future__ import annotations

from typing import Any

from .solana import SolanaProvider

_PROVIDERS = {"solana": SolanaProvider}


def get_provider(chain_id: str, **options: Any) -> Any:
    try:
        provider = _PROVIDERS[chain_id]
    except KeyError as exc:
        raise ValueError(f"Unsupported chain provider: {chain_id}") from exc
    return provider(**options)


def list_providers() -> tuple[str, ...]:
    return tuple(sorted(_PROVIDERS))
