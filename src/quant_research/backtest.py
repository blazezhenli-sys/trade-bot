"""Vectorbt-backed portfolio execution and benchmark comparison."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Optional

import pandas as pd
import vectorbt as vbt

from .data import close_prices
from .metrics import PerformanceMetrics, calculate_metrics
from .signals import SignalSet, Strategy


@dataclass(frozen=True)
class BacktestConfig:
    initial_cash: float = 100_000.0
    fees: float = 0.001
    slippage: float = 0.0005
    freq: str = "1D"
    periods_per_year: int = 252

    def __post_init__(self) -> None:
        if self.initial_cash <= 0:
            raise ValueError("initial_cash must be positive")
        if not 0 <= self.fees < 1 or not 0 <= self.slippage < 1:
            raise ValueError("fees and slippage must be in [0, 1)")


@dataclass
class BacktestResult:
    strategy_name: str
    portfolio: Any
    equity: pd.Series
    benchmark_equity: pd.Series
    metrics: PerformanceMetrics
    benchmark_metrics: PerformanceMetrics
    signals: SignalSet

    def summary(self) -> Dict[str, Any]:
        values: Dict[str, Any] = {"strategy": self.strategy_name}
        values.update({f"strategy_{key}": value for key, value in self.metrics.as_dict().items()})
        values.update(
            {f"benchmark_{key}": value for key, value in self.benchmark_metrics.as_dict().items()}
        )
        return values


class BacktestEngine:
    """Execute strategy target weights using vectorbt's order simulator."""

    def __init__(self, config: Optional[BacktestConfig] = None) -> None:
        self.config = config or BacktestConfig()

    def run(self, prices: pd.DataFrame, strategy: Strategy) -> BacktestResult:
        close = close_prices(prices).dropna(how="all").ffill().dropna()
        if close.empty:
            raise ValueError("No usable prices supplied")
        signal_set = strategy.generate(close)
        signal = signal_set.target_weights.reindex(close.index).fillna(0.0)
        signal = signal.reindex(columns=close.columns, fill_value=0.0)
        portfolio = vbt.Portfolio.from_orders(
            close=close,
            size=signal,
            size_type="targetpercent",
            init_cash=self.config.initial_cash,
            fees=self.config.fees,
            slippage=self.config.slippage,
            freq=self.config.freq,
            cash_sharing=close.shape[1] > 1,
        )
        equity = _portfolio_equity(portfolio, close.index)
        # A repeated target-percent order would rebalance every day, so the
        # benchmark is explicitly buy-and-hold: equal capital at the first bar,
        # then no subsequent orders. Costs are applied to the initial purchase.
        benchmark_equity = _buy_and_hold_equity(close, self.config)
        return BacktestResult(
            strategy_name=getattr(strategy, "name", strategy.__class__.__name__),
            portfolio=portfolio,
            equity=equity,
            benchmark_equity=benchmark_equity,
            metrics=calculate_metrics(equity, self.config.periods_per_year),
            benchmark_metrics=calculate_metrics(benchmark_equity, self.config.periods_per_year),
            signals=signal_set,
        )


def _portfolio_equity(portfolio: Any, index: pd.Index) -> pd.Series:
    value = portfolio.value()
    if isinstance(value, pd.DataFrame):
        value = value.sum(axis=1)
    return pd.Series(value, index=index, name="equity").astype(float)


def _buy_and_hold_equity(close: pd.DataFrame, config: BacktestConfig) -> pd.Series:
    normalized = close / close.iloc[0]
    basket = normalized.mean(axis=1)
    initial_cost = 1.0 - config.fees - config.slippage
    return (config.initial_cash * initial_cost * basket).rename("benchmark_equity")
