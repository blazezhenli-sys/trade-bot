import pandas as pd

from quant_research.data import close_prices


def test_close_prices_handles_yfinance_style_columns() -> None:
    index = pd.date_range("2022-01-01", periods=2, freq="D")
    frame = pd.DataFrame(
        [[100, 101, 200, 201]],
        index=index[:1],
        columns=pd.MultiIndex.from_tuples(
            [("Close", "AAA"), ("Open", "AAA"), ("Close", "BBB"), ("Open", "BBB")]
        ),
    )
    result = close_prices(frame)
    assert list(result.columns) == ["AAA", "BBB"]
    assert result.iloc[0].tolist() == [100, 200]
