"""Chain-specific integrations exposed through a small dashboard boundary."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True)
class ChainCapabilities:
    markets: bool = True
    route_quotes: bool = True
    wallet: bool = False
    execution: bool = False


class ChainAdapter(Protocol):
    chain_id: str
    label: str
    capabilities: ChainCapabilities

    def metadata(self) -> dict[str, Any]: ...


class SolanaAdapter:
    """Metadata boundary for the existing Solana market monitor and execution."""

    chain_id = "solana"
    family_id = "solana"
    label = "Solana"
    capabilities = ChainCapabilities(wallet=True, execution=True)

    def metadata(self) -> dict[str, Any]:
        from .solana_config import solana_cluster
        from .dex_market_data import WRAPPED_SOL_MINT

        return {
            "id": self.chain_id,
            "family": self.family_id,
            "interfaces": ["lifecycle", "market_data", "discovery"],
            "label": self.label,
            "network": solana_cluster(),
            "base_asset": {"id": WRAPPED_SOL_MINT, "symbol": "SOL", "label": "wSOL"},
            "capabilities": {
                "markets": self.capabilities.markets,
                "route_quotes": self.capabilities.route_quotes,
                "wallet": self.capabilities.wallet,
                "execution": self.capabilities.execution,
            },
        }


SOLANA_ADAPTER = SolanaAdapter()


class EvmAdapter:
    """Chain metadata for an EVM network without implying wallet support."""

    chain_id = "base"
    family_id = "evm"
    label = "Base"
    capabilities = ChainCapabilities(wallet=False, execution=False)

    def metadata(self) -> dict[str, Any]:
        return {
            "id": self.chain_id, "family": self.family_id, "interfaces": ["lifecycle", "market_data", "discovery"],
            "label": self.label, "network": {"chain_id": 8453, "name": "Base", "native_symbol": "ETH"},
            "base_asset": {"id": "native:8453", "symbol": "ETH", "label": "Ether"},
            "capabilities": {"markets": True, "route_quotes": True, "wallet": False, "execution": False},
        }


BASE_ADAPTER = EvmAdapter()
