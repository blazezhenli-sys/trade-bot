"""EVM provider family extension point.

EVM networks should share a provider implementation and receive network
configuration (chain ID, RPC endpoints, and related settings) per instance.
No EVM adapter is implemented yet.
"""

FAMILY_ID = "evm"

__all__ = ["FAMILY_ID"]
