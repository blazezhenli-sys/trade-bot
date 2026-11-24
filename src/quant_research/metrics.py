"""Performance and risk metrics independent of the backtesting engine."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Dict

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class PerformanceMetrics:
    total_return: float
    cagr: float
    sharpe_ratio: float
    max_drawdown: float
    volatility: float
    observations: int

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


def calculate_metrics(equity: pd.Series, periods_per_year: int = 252) -> PerformanceMetrics:
    """Calculate annualized metrics from an equity curve.

    The curve is assumed to be marked at each trading bar and start with a positive
    value. Undefined ratios (for example, a flat curve) are returned as zero.
    """
    values = pd.Series(equity, dtype=float).dropna()
    if values.empty:
        return PerformanceMetrics(0.0, 0.0, 0.0, 0.0, 0.0, 0)
    if (values <= 0).any():
        raise ValueError("equity must remain positive")
    returns = values.pct_change().dropna()
    total_return = float(values.iloc[-1] / values.iloc[0] - 1.0)
    years = max((len(values) - 1) / float(periods_per_year), 1.0 / periods_per_year)
    cagr = float((1.0 + total_return) ** (1.0 / years) - 1.0)
    volatility = float(returns.std(ddof=1) * np.sqrt(periods_per_year)) if len(returns) > 1 else 0.0
    mean_return = float(returns.mean()) if not returns.empty else 0.0
    std_return = float(returns.std(ddof=1)) if len(returns) > 1 else 0.0
    sharpe = mean_return / std_return * np.sqrt(periods_per_year) if std_return > 0 else 0.0
    drawdown = values / values.cummax() - 1.0
    max_drawdown = float(drawdown.min())
    return PerformanceMetrics(
        total_return, cagr, float(sharpe), max_drawdown, volatility, len(values)
    )
