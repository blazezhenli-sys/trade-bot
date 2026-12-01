"""Chain and family provider registry.

A family factory can serve several chain IDs (for example, one EVM adapter can
be configured for Ethereum, Base, or Arbitrum) while each instance receives its
own chain/network configuration.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

from .evm import EvmProvider, FAMILY_ID as EVM_FAMILY_ID
from .solana import SolanaProvider

ProviderFactory = Callable[..., Any]


@dataclass
class ProviderFamily:
    family_id: str
    factory: ProviderFactory | None = None
    chains: set[str] = field(default_factory=set)


_FAMILIES: dict[str, ProviderFamily] = {}
_CHAIN_FAMILIES: dict[str, str] = {}


def register_family(family_id: str, factory: ProviderFactory | None = None) -> None:
    """Register a provider family; the factory may be supplied later."""
    family = _FAMILIES.setdefault(family_id, ProviderFamily(family_id))
    if factory is not None:
        family.factory = factory


def register_chain(chain_id: str, family_id: str) -> None:
    """Associate a network/chain ID with its shared implementation family."""
    if family_id not in _FAMILIES:
        register_family(family_id)
    previous = _CHAIN_FAMILIES.get(chain_id)
    if previous and previous != family_id:
        _FAMILIES[previous].chains.discard(chain_id)
    _CHAIN_FAMILIES[chain_id] = family_id
    _FAMILIES[family_id].chains.add(chain_id)


def get_provider(chain_id: str, *, family_id: str | None = None, **options: Any) -> Any:
    resolved_family = family_id or _CHAIN_FAMILIES.get(chain_id)
    if resolved_family is None:
        raise ValueError(f"Unsupported chain provider: {chain_id}")
    family = _FAMILIES.get(resolved_family)
    if family is None or family.factory is None:
        raise ValueError(f"No provider implementation registered for family: {resolved_family}")
    if family_id is not None and chain_id not in family.chains:
        register_chain(chain_id, family_id)
    return family.factory(chain_id=chain_id, **options)


def list_providers() -> tuple[str, ...]:
    """Return chain IDs with a concrete provider implementation."""
    return tuple(sorted(chain for chain, family_id in _CHAIN_FAMILIES.items() if _FAMILIES[family_id].factory))


def list_families() -> tuple[str, ...]:
    """Return registered family IDs, including extension points without factories."""
    return tuple(sorted(_FAMILIES))


register_family("solana", SolanaProvider)
register_chain("solana", "solana")
# Reserved family boundary: network IDs can be registered here when an EVM
# adapter is introduced, all using the same factory and read-only interfaces.
register_family(EVM_FAMILY_ID, EvmProvider)
register_chain("base", EVM_FAMILY_ID)
