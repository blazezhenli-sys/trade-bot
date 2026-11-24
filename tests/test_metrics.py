import numpy as np
import pandas as pd

from quant_research.metrics import calculate_metrics


def test_metrics_are_deterministic_for_flat_curve() -> None:
    index = pd.date_range("2020-01-01", periods=5, freq="D")
    metrics = calculate_metrics(pd.Series(100.0, index=index))
    assert metrics.total_return == 0.0
    assert metrics.cagr == 0.0
    assert metrics.sharpe_ratio == 0.0
    assert metrics.max_drawdown == 0.0


def test_metrics_capture_return_and_drawdown() -> None:
    index = pd.date_range("2020-01-01", periods=4, freq="D")
    metrics = calculate_metrics(pd.Series([100, 110, 90, 120], index=index))
    assert np.isclose(metrics.total_return, 0.2)
    assert np.isclose(metrics.max_drawdown, -20 / 110)
    assert metrics.observations == 4
