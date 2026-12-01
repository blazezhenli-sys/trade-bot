"""Solana implementation of the chain provider contract."""

from __future__ import annotations

from typing import Any

from ...dex_market_data import SolanaDexMarketMonitor


class SolanaProvider:
    chain_id = "solana"
    family_id = "solana"

    def __init__(self, *, chain_id: str = "solana", monitor: SolanaDexMarketMonitor | None = None) -> None:
        self.chain_id = chain_id
        self.monitor = monitor or SolanaDexMarketMonitor()

    async def start(self, *, onchain: bool = True) -> None:
        await self.monitor.start(onchain=onchain)

    async def stop(self) -> None:
        await self.monitor.stop()

    def get_markets(self) -> tuple[list[Any], dict[str, Any]]:
        return self.monitor.snapshot()

    def get_routes(self) -> list[dict[str, Any]]:
        return self.monitor.route_opportunities_snapshot()

    def get_wallet(self) -> dict[str, Any]:
        """Wallet reporting remains implemented by the Solana dashboard endpoint."""
        raise NotImplementedError("Solana wallet reporting requires configured signer context")

    def simulate_route(self, route_id: str, **options: Any) -> dict[str, Any]:
        return self.monitor.simulate_route_transaction(route_id, **options)

    def execute_route(self, route_id: str, **options: Any) -> dict[str, Any]:
        return self.monitor.execute_route_transaction(route_id, **options)
