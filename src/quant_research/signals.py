"""Common signal objects and strategy interfaces."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Mapping, Protocol

import pandas as pd


@dataclass(frozen=True)
class SignalSet:
    """Target allocations and optional entry/exit diagnostics.

    ``target_weights`` are aligned to the input index and represent the desired
    portfolio allocation after the signal has been formed. Strategies shift their
    decisions by one bar before putting them here, so they cannot trade on a close
    that was not known when the decision was made.
    """

    target_weights: pd.DataFrame
    entries: pd.DataFrame = field(default_factory=pd.DataFrame)
    exits: pd.DataFrame = field(default_factory=pd.DataFrame)
    metadata: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.target_weights.index, pd.DatetimeIndex):
            raise TypeError("target_weights must use a DatetimeIndex")
        if self.target_weights.isna().any().any():
            raise ValueError("target_weights cannot contain NaN values")


class Strategy(Protocol):
    """Protocol implemented by every research strategy."""

    name: str

    def generate(self, prices: pd.DataFrame) -> SignalSet: ...
