"""Shared EVM provider implementation and protocol adapters."""

FAMILY_ID = "evm"

from .provider import EvmProvider

__all__ = ["FAMILY_ID", "EvmProvider"]
