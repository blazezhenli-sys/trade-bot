import numpy as np
import pandas as pd

from quant_research.strategies import ETFMeanReversion, StatisticalPairsTrading


def prices(periods: int = 160) -> pd.DataFrame:
    index = pd.date_range("2020-01-01", periods=periods, freq="B")
    base = 100 + np.sin(np.arange(periods) / 4) * 3 + np.arange(periods) * 0.02
    return pd.DataFrame({"A": base, "B": base * 0.8 + 20}, index=index)


def test_mean_reversion_executes_one_bar_after_signal() -> None:
    frame = prices()[["A"]]
    strategy = ETFMeanReversion(lookback=10, entry_z=1.5, exit_z=0.25)
    signal = strategy.generate(frame)
    # A strategy cannot hold anything on the first bar, and all weights are finite.
    assert signal.target_weights.iloc[0, 0] == 0.0
    assert np.isfinite(signal.target_weights.to_numpy()).all()
    # Changing a future observation cannot change decisions already available.
    altered = frame.copy()
    altered.iloc[-1, 0] *= 10
    altered_signal = strategy.generate(altered)
    pd.testing.assert_frame_equal(
        signal.target_weights.iloc[:-1], altered_signal.target_weights.iloc[:-1]
    )


def test_pairs_strategy_has_two_legs_and_no_nan_allocations() -> None:
    signal = StatisticalPairsTrading(lookback=20, entry_z=1.5, exit_z=0.25).generate(prices())
    assert list(signal.target_weights.columns) == ["A", "B"]
    assert np.isfinite(signal.target_weights.to_numpy()).all()
    assert (signal.target_weights.abs().sum(axis=1) <= 1.0000001).all()
