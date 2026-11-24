import numpy as np
import pandas as pd

from quant_research.backtest import BacktestConfig, BacktestEngine
from quant_research.strategies import ETFMeanReversion


def test_vectorbt_backtest_returns_strategy_and_benchmark_metrics() -> None:
    index = pd.date_range("2015-01-01", periods=300, freq="B")
    values = 100 + np.sin(np.arange(300) / 5) * 4 + np.arange(300) * 0.03
    frame = pd.DataFrame({"ETF": values}, index=index)
    result = BacktestEngine(BacktestConfig(fees=0.001, slippage=0.0005)).run(
        frame, ETFMeanReversion(lookback=20, entry_z=1.5, exit_z=0.25)
    )
    assert len(result.equity) == len(frame)
    assert len(result.benchmark_equity) == len(frame)
    assert result.metrics.observations == len(frame)
    assert result.benchmark_equity.iloc[-1] > 0
