"""Historical market data access.

The provider deliberately keeps downloading separate from strategy code. This makes
experiments reproducible: a downloaded frame can be saved and passed to a strategy
without making another network request.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional, Sequence, Union

import pandas as pd
import yfinance as yf


class DataError(ValueError):
    """Raised when historical data is missing or malformed."""


def _as_symbols(symbols: Union[str, Iterable[str]]) -> list[str]:
    if isinstance(symbols, str):
        values = [item.strip().upper() for item in symbols.split(",") if item.strip()]
    else:
        values = [str(item).strip().upper() for item in symbols if str(item).strip()]
    if not values:
        raise DataError("At least one ticker symbol is required")
    return list(dict.fromkeys(values))


def _normalize_columns(frame: pd.DataFrame, symbols: Sequence[str]) -> pd.DataFrame:
    """Return a stable OHLCV frame with ticker columns for multi-asset data."""
    result = frame.copy()
    if isinstance(result.columns, pd.MultiIndex):
        # yfinance has used both (field, ticker) and (ticker, field) over time.
        fields = {"Open", "High", "Low", "Close", "Adj Close", "Volume"}
        if set(result.columns.get_level_values(0)).intersection(fields):
            result.columns = [f"{field}:{ticker}" for field, ticker in result.columns]
        else:
            result.columns = [f"{field}:{ticker}" for ticker, field in result.columns]
    elif len(symbols) == 1:
        result.columns = [f"{column}:{symbols[0]}" for column in result.columns]

    result.index = pd.DatetimeIndex(result.index)
    if result.index.tz is not None:
        result.index = result.index.tz_localize(None)
    result = result.sort_index()
    result = result.loc[~result.index.duplicated(keep="last")]
    result = result.dropna(how="all")
    if result.empty:
        raise DataError("The data source returned no rows")
    return result


def close_prices(frame: pd.DataFrame) -> pd.DataFrame:
    """Extract close prices from a normalized or ordinary OHLCV frame."""
    if isinstance(frame.columns, pd.MultiIndex):
        if "Close" in frame.columns.get_level_values(0):
            return frame["Close"].copy()
        if "Close" in frame.columns.get_level_values(1):
            return frame.xs("Close", axis=1, level=1).copy()
    close_columns = [column for column in frame.columns if str(column).startswith("Close:")]
    if close_columns:
        closes = frame[close_columns].copy()
        closes.columns = [str(column).split(":", 1)[1] for column in close_columns]
        return closes
    if "Close" in frame.columns:
        return frame[["Close"]].rename(columns={"Close": "asset"})
    # Also accept a simple price matrix, which is useful in tests and notebooks.
    if all(pd.api.types.is_numeric_dtype(frame[column]) for column in frame.columns):
        return frame.copy()
    raise DataError("Could not find close prices in the supplied data")


@dataclass(frozen=True)
class MarketDataProvider:
    """Download adjusted historical prices with an optional local parquet cache."""

    cache_dir: Optional[Path] = None

    def fetch(
        self,
        symbols: Union[str, Iterable[str]],
        start: Union[str, pd.Timestamp],
        end: Optional[Union[str, pd.Timestamp]] = None,
        *,
        interval: str = "1d",
        auto_adjust: bool = True,
        use_cache: bool = True,
    ) -> pd.DataFrame:
        ticker_list = _as_symbols(symbols)
        start_timestamp = pd.Timestamp(start).normalize()
        end_timestamp = pd.Timestamp(end).normalize() if end is not None else None
        if end_timestamp is not None and end_timestamp <= start_timestamp:
            raise DataError("end must be later than start")

        cache_path: Optional[Path] = None
        if self.cache_dir is not None:
            end_label = end_timestamp.strftime("%Y%m%d") if end_timestamp is not None else "latest"
            adjustment_label = "adjusted" if auto_adjust else "raw"
            cache_path = Path(self.cache_dir) / (
                f"{'_'.join(ticker_list)}_{start_timestamp:%Y%m%d}_{end_label}_"
                f"{interval}_{adjustment_label}.csv"
            )
            if use_cache and cache_path.exists():
                cached = pd.read_csv(cache_path, index_col=0, parse_dates=True)
                cached.index = pd.DatetimeIndex(cached.index)
                return cached

        downloaded = yf.download(
            tickers=ticker_list,
            start=start_timestamp.strftime("%Y-%m-%d"),
            end=end_timestamp.strftime("%Y-%m-%d") if end_timestamp is not None else None,
            interval=interval,
            auto_adjust=auto_adjust,
            progress=False,
            group_by="column",
            threads=False,
        )
        result = _normalize_columns(downloaded, ticker_list)
        if cache_path is not None:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            result.to_csv(cache_path)
        return result
