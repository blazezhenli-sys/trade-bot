"""Rolling hedge-ratio statistical pairs strategy."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from ..signals import SignalSet


@dataclass(frozen=True)
class StatisticalPairsTrading:
    """Trade a mean-reverting two-asset spread with a rolling hedge ratio.

    The hedge ratio and z-score at each bar use only the rolling history ending at
    that bar. Allocations are then shifted one bar for execution.
    """

    lookback: int = 60
    entry_z: float = 2.0
    exit_z: float = 0.5
    gross_exposure: float = 1.0
    name: str = "statistical_pairs"

    def __post_init__(self) -> None:
        if self.lookback < 5:
            raise ValueError("lookback must be at least 5")
        if self.entry_z <= self.exit_z or self.exit_z < 0:
            raise ValueError("entry_z must be greater than non-negative exit_z")
        if not 0 < self.gross_exposure <= 2:
            raise ValueError("gross_exposure must be in (0, 2]")

    def generate(self, prices: pd.DataFrame) -> SignalSet:
        if prices.shape[1] != 2:
            raise ValueError("StatisticalPairsTrading expects exactly two price columns")
        first, second = prices.iloc[:, 0].astype(float), prices.iloc[:, 1].astype(float)
        log_first = np.log(first.replace(0, np.nan))
        log_second = np.log(second.replace(0, np.nan))
        rolling_cov = log_first.rolling(self.lookback, min_periods=self.lookback).cov(log_second)
        rolling_var = log_second.rolling(self.lookback, min_periods=self.lookback).var(ddof=0)
        hedge_ratio = (rolling_cov / rolling_var.replace(0, np.nan)).replace(
            [np.inf, -np.inf], np.nan
        )
        hedge_ratio = hedge_ratio.fillna(0.0)
        spread = log_first - hedge_ratio * log_second
        spread_mean = spread.rolling(self.lookback, min_periods=self.lookback).mean()
        spread_std = spread.rolling(self.lookback, min_periods=self.lookback).std(ddof=0)
        zscore = ((spread - spread_mean) / spread_std.replace(0, np.nan)).fillna(0.0)

        long_spread = zscore <= -self.entry_z
        short_spread = zscore >= self.entry_z
        exit_signal = zscore.abs() <= self.exit_z
        raw = pd.DataFrame(0.0, index=prices.index, columns=prices.columns)
        position = 0
        for timestamp in prices.index:
            if position == 0:
                if bool(long_spread.loc[timestamp]):
                    position = 1
                elif bool(short_spread.loc[timestamp]):
                    position = -1
            elif bool(exit_signal.loc[timestamp]):
                position = 0
            beta = float(hedge_ratio.loc[timestamp])
            denominator = 1.0 + abs(beta)
            if denominator and position:
                first_weight = self.gross_exposure / denominator
                second_weight = self.gross_exposure * abs(beta) / denominator
                raw.loc[timestamp] = [position * first_weight, -position * second_weight]

        target = raw.shift(1).fillna(0.0)
        entries = pd.DataFrame(
            {"long_spread": long_spread, "short_spread": short_spread},
            index=prices.index,
            dtype=bool,
        ).shift(1, fill_value=False)
        exits = pd.DataFrame({"exit": exit_signal}, index=prices.index, dtype=bool).shift(
            1, fill_value=False
        )
        return SignalSet(
            target_weights=target,
            entries=entries,
            exits=exits,
            metadata={
                "zscore": zscore,
                "spread": spread,
                "hedge_ratio": hedge_ratio,
            },
        )
