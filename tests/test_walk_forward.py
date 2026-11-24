import numpy as np
import pandas as pd

from quant_research.backtest import BacktestEngine
from quant_research.strategies import ETFMeanReversion
from quant_research.walk_forward import walk_forward


def test_walk_forward_keeps_test_windows_out_of_parameter_selection() -> None:
    index = pd.date_range("2010-01-01", periods=180, freq="B")
    values = 100 + np.sin(np.arange(180) / 4) * 3 + np.arange(180) * 0.01
    frame = pd.DataFrame({"ETF": values}, index=index)
    result = walk_forward(
        frame,
        ETFMeanReversion,
        {"lookback": [10, 20]},
        engine=BacktestEngine(),
        train_bars=80,
        test_bars=20,
        warmup_bars=20,
    )
    assert len(result.folds) == 5
    assert all(fold.test_start > fold.train_end for fold in result.folds)
    assert all(fold.parameters["lookback"] in {10, 20} for fold in result.folds)
    assert len(result.oos_equity) == 100
