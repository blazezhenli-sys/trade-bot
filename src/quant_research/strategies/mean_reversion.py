"""ETF rolling z-score mean-reversion strategy."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from ..signals import SignalSet


@dataclass(frozen=True)
class ETFMeanReversion:
    """Trade one ETF when its close deviates from a rolling mean.

    Indicators are computed from the close at or before each timestamp. Entries,
    exits, and target weights are shifted one bar, representing next-bar execution.
    """

    lookback: int = 20
    entry_z: float = 2.0
    exit_z: float = 0.5
    position_size: float = 1.0
    name: str = "etf_mean_reversion"

    def __post_init__(self) -> None:
        if self.lookback < 2:
            raise ValueError("lookback must be at least 2")
        if self.entry_z <= self.exit_z or self.exit_z < 0:
            raise ValueError("entry_z must be greater than non-negative exit_z")
        if not 0 < self.position_size <= 1:
            raise ValueError("position_size must be in (0, 1]")

    def generate(self, prices: pd.DataFrame) -> SignalSet:
        if prices.shape[1] != 1:
            raise ValueError("ETFMeanReversion expects exactly one price column")
        close = prices.iloc[:, 0].astype(float).rename(prices.columns[0])
        rolling = close.rolling(self.lookback, min_periods=self.lookback)
        mean = rolling.mean()
        std = rolling.std(ddof=0).replace(0, np.nan)
        zscore = ((close - mean) / std).fillna(0.0)

        long_entry = zscore <= -self.entry_z
        short_entry = zscore >= self.entry_z
        exit_signal = zscore.abs() <= self.exit_z
        # Stateful positions ensure a signal stays invested until an exit rather
        # than requiring the z-score to remain beyond the entry threshold.
        raw_weight = pd.Series(0.0, index=close.index, name=close.name)
        position = 0.0
        for timestamp in close.index:
            if position == 0.0:
                if bool(long_entry.loc[timestamp]):
                    position = self.position_size
                elif bool(short_entry.loc[timestamp]):
                    position = -self.position_size
            elif bool(exit_signal.loc[timestamp]):
                position = 0.0
            raw_weight.loc[timestamp] = position

        # The one-bar shift is the key anti-look-ahead boundary.
        target = raw_weight.shift(1).fillna(0.0).to_frame()
        entries = pd.DataFrame(
            {"long": long_entry, "short": short_entry}, index=close.index, dtype=bool
        ).shift(1, fill_value=False)
        exits = pd.DataFrame({"exit": exit_signal}, index=close.index, dtype=bool).shift(
            1, fill_value=False
        )
        return SignalSet(
            target_weights=target,
            entries=entries,
            exits=exits,
            metadata={"zscore": zscore, "rolling_mean": mean, "rolling_std": std},
        )
