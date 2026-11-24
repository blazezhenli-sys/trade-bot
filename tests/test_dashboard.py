import pandas as pd
import pytest

from quant_research.crypto_data import CryptoQuoteSnapshot
from quant_research.dashboard import _net_cross_market_difference, _relative_chart_bars


def test_net_cross_market_difference_applies_fee_to_both_sides() -> None:
    result = _net_cross_market_difference(100.0, 101.0, 0.001)

    assert result == pytest.approx((101.0 * 0.999) / (100.0 * 1.001) - 1.0)


def test_net_cross_market_difference_can_use_different_market_fees() -> None:
    result = _net_cross_market_difference(100.0, 101.0, 0.002, 0.001)

    assert result == pytest.approx((101.0 * 0.999) / (100.0 * 1.002) - 1.0)


def test_relative_chart_bars_include_gross_and_after_fee_values() -> None:
    snapshots = [
        CryptoQuoteSnapshot(
            "cheap", "BTC/USDT", pd.Timestamp.now(tz="UTC"), 99.5, 100.5, 1.0, 1.0, "USDT"
        ),
        CryptoQuoteSnapshot(
            "rich", "BTC/USDT", pd.Timestamp.now(tz="UTC"), 101.0, 102.0, 1.0, 1.0, "USDT"
        ),
    ]

    rows = _relative_chart_bars(snapshots, {"cheap": 0.001, "rich": 0.002})

    assert rows[0]["symbol"] == "BTC/USDT"
    assert rows[0]["exchange"] == "cheap"
    assert rows[0]["direction"] == "Buy cheap → sell rich"
    assert rows[0]["gross"] == pytest.approx((101.0 / 100.5 - 1.0) * 100)
    assert rows[0]["net"] == pytest.approx(((101.0 * 0.998) / (100.5 * 1.001) - 1.0) * 100)
    assert rows[1]["exchange"] == "rich"
    assert rows[1]["direction"] == "Best sell market"
    assert rows[1]["gross"] == pytest.approx(0.0)
    assert rows[1]["net"] == pytest.approx(0.0)
