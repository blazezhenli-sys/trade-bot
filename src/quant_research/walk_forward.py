"""Walk-forward parameter selection and out-of-sample evaluation."""

from __future__ import annotations

from dataclasses import dataclass
from itertools import product
from typing import Callable, Dict, Iterable, List, Mapping, Optional

import pandas as pd

from .backtest import BacktestEngine, BacktestResult
from .metrics import calculate_metrics


@dataclass
class WalkForwardFold:
    train_start: pd.Timestamp
    train_end: pd.Timestamp
    test_start: pd.Timestamp
    test_end: pd.Timestamp
    parameters: Mapping[str, object]
    train_score: float
    result: BacktestResult


@dataclass
class WalkForwardResult:
    folds: List[WalkForwardFold]

    @property
    def oos_equity(self) -> pd.Series:
        if not self.folds:
            return pd.Series(dtype=float, name="equity")
        pieces = [fold.result.equity for fold in self.folds]
        return pd.concat(pieces).loc[lambda series: ~series.index.duplicated(keep="first")]


def _parameter_grid(grid: Mapping[str, Iterable[object]]) -> Iterable[Dict[str, object]]:
    names = list(grid)
    return (dict(zip(names, values)) for values in product(*(list(grid[name]) for name in names)))


def walk_forward(
    prices: pd.DataFrame,
    strategy_factory: Callable[..., object],
    parameter_grid: Mapping[str, Iterable[object]],
    *,
    engine: Optional[BacktestEngine] = None,
    train_bars: int = 504,
    test_bars: int = 126,
    step_bars: Optional[int] = None,
    score: str = "sharpe_ratio",
    warmup_bars: int = 0,
) -> WalkForwardResult:
    """Select parameters on each train window and test once on the next window.

    ``warmup_bars`` supplies historical context for rolling indicators before each
    test window, while only test-window equity is retained. No test observations
    enter parameter selection.
    """
    if train_bars <= 0 or test_bars <= 0:
        raise ValueError("train_bars and test_bars must be positive")
    if warmup_bars < 0:
        raise ValueError("warmup_bars cannot be negative")
    engine = engine or BacktestEngine()
    frame = prices.sort_index()
    step = step_bars or test_bars
    folds: List[WalkForwardFold] = []
    train_start = 0
    while train_start + train_bars + test_bars <= len(frame):
        train_end = train_start + train_bars
        test_end = train_end + test_bars
        train = frame.iloc[train_start:train_end]
        best_params: Optional[Dict[str, object]] = None
        best_score = float("-inf")
        for params in _parameter_grid(parameter_grid):
            candidate = strategy_factory(**params)
            candidate_result = engine.run(train, candidate)
            candidate_score = float(getattr(candidate_result.metrics, score))
            if candidate_score > best_score:
                best_score, best_params = candidate_score, params
        assert best_params is not None
        context_start = max(0, train_end - warmup_bars)
        context = frame.iloc[context_start:test_end]
        selected = strategy_factory(**best_params)
        context_result = engine.run(context, selected)
        test_index = frame.iloc[train_end:test_end].index
        # Keep only the OOS portion. The first test mark is a valid starting equity
        # for comparison even when the context portfolio held a prior position.
        test_equity = context_result.equity.reindex(test_index).dropna()
        test_benchmark = context_result.benchmark_equity.reindex(test_index).dropna()
        oos = BacktestResult(
            strategy_name=context_result.strategy_name,
            portfolio=context_result.portfolio,
            equity=test_equity,
            benchmark_equity=test_benchmark,
            metrics=calculate_metrics(test_equity, engine.config.periods_per_year),
            benchmark_metrics=calculate_metrics(test_benchmark, engine.config.periods_per_year),
            signals=context_result.signals,
        )
        folds.append(
            WalkForwardFold(
                train_start=frame.index[train_start],
                train_end=frame.index[train_end - 1],
                test_start=frame.index[train_end],
                test_end=frame.index[test_end - 1],
                parameters=best_params,
                train_score=best_score,
                result=oos,
            )
        )
        train_start += step
    return WalkForwardResult(folds)
