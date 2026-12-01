"""Chain-neutral contracts for provider families.

These interfaces describe dashboard-level data, not the low-level RPC APIs used
internally by a chain implementation.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol, TypeAlias

MarketRecord: TypeAlias = dict[str, Any]
RouteRecord: TypeAlias = dict[str, Any]


@dataclass(frozen=True)
class MarketSnapshot:
    """Markets and aggregate health returned by one provider refresh."""

    markets: list[MarketRecord]
    health: dict[str, Any]


@dataclass(frozen=True)
class DiscoverySnapshot:
    """Discovered executable or quoteable routes for a provider network."""

    routes: list[RouteRecord]


class ProviderLifecycle(Protocol):
    chain_id: str
    family_id: str

    async def start(self, *, onchain: bool = True) -> None: ...
    async def stop(self) -> None: ...


class MarketDataProvider(Protocol):
    chain_id: str
    family_id: str

    def get_markets(self) -> tuple[list[MarketRecord], dict[str, Any]]: ...


class DiscoveryProvider(Protocol):
    chain_id: str
    family_id: str

    def get_routes(self) -> list[RouteRecord]: ...


class ChainProvider(ProviderLifecycle, MarketDataProvider, DiscoveryProvider, Protocol):
    """Convenience contract for providers implementing the read-only surface."""

