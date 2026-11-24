"""Provider-agnostic normalized market data and local Parquet storage."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping, Optional, Protocol, Sequence

import pandas as pd
import yfinance as yf

from .calendars import utc_timestamp
from .models import Instrument

STANDARD_COLUMNS = [
    "timestamp",
    "instrument_id",
    "venue_id",
    "currency",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "bid",
    "ask",
    "bid_size",
    "ask_size",
    "source_timestamp",
    "source",
]


@dataclass(frozen=True)
class DataQualityReport:
    rows: int
    duplicate_rows: int
    invalid_quotes: int
    missing_close: int
    stale_rows: int
    max_gap_seconds: float

    @property
    def usable(self) -> bool:
        return self.duplicate_rows == 0 and self.invalid_quotes == 0 and self.rows > 0


@dataclass
class MarketDataSet:
    """Long-format normalized market data with provenance and quality metadata."""

    frame: pd.DataFrame
    source: str
    resolution: str
    coverage_start: pd.Timestamp
    coverage_end: pd.Timestamp
    quality: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.frame = normalize_frame(self.frame)
        if self.frame.empty:
            raise ValueError("MarketDataSet cannot be empty")
        self.coverage_start = utc_timestamp(self.coverage_start)
        self.coverage_end = utc_timestamp(self.coverage_end)

    @property
    def instruments(self) -> tuple[str, ...]:
        return tuple(self.frame["instrument_id"].drop_duplicates())


class MarketDataProvider(Protocol):
    def fetch(
        self, instruments: Sequence[Instrument], start: object, end: object
    ) -> MarketDataSet: ...


def normalize_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Normalize timestamps and column types without silently inventing quotes."""
    result = frame.copy()
    missing = {"timestamp", "instrument_id"} - set(result.columns)
    if missing:
        raise ValueError(f"market data is missing required columns: {sorted(missing)}")
    result["timestamp"] = pd.to_datetime(result["timestamp"], format="mixed", utc=True)
    result["source_timestamp"] = (
        pd.to_datetime(result["source_timestamp"], format="mixed", utc=True)
        if "source_timestamp" in result
        else result["timestamp"]
    )
    defaults = {
        "venue_id": "",
        "currency": "",
        "open": float("nan"),
        "high": float("nan"),
        "low": float("nan"),
        "close": float("nan"),
        "volume": float("nan"),
        "bid": float("nan"),
        "ask": float("nan"),
        "bid_size": float("nan"),
        "ask_size": float("nan"),
        "source": "unknown",
    }
    for column, default in defaults.items():
        if column not in result:
            result[column] = default
    result = result[STANDARD_COLUMNS]
    result = result.sort_values(["timestamp", "instrument_id"]).reset_index(drop=True)
    return result


def validate_data_quality(
    frame: pd.DataFrame, *, max_quote_age: Optional[pd.Timedelta] = None
) -> DataQualityReport:
    """Report defects without silently dropping rows or substituting prices."""
    normalized = normalize_frame(frame)
    duplicate_rows = int(normalized.duplicated(["timestamp", "instrument_id"]).sum())
    invalid_quotes = int(
        (
            (normalized["bid"].notna() & normalized["ask"].notna())
            & (normalized["bid"] > normalized["ask"])
        ).sum()
    )
    missing_close = int(normalized["close"].isna().sum())
    stale_rows = 0
    if max_quote_age is not None:
        age = normalized["timestamp"] - normalized["source_timestamp"]
        stale_rows = int((age > max_quote_age).sum())
    gaps = normalized.groupby("instrument_id")["timestamp"].diff().dt.total_seconds().dropna()
    return DataQualityReport(
        rows=len(normalized),
        duplicate_rows=duplicate_rows,
        invalid_quotes=invalid_quotes,
        missing_close=missing_close,
        stale_rows=stale_rows,
        max_gap_seconds=float(gaps.max()) if not gaps.empty else 0.0,
    )


class YFinanceAdapter:
    """Initial exploratory adapter; the rest of the platform depends only on the protocol."""

    def fetch(self, instruments: Sequence[Instrument], start: object, end: object) -> MarketDataSet:
        if not instruments:
            raise ValueError("at least one instrument is required")
        symbols = [instrument.symbol for instrument in instruments]
        downloaded = yf.download(
            tickers=symbols,
            start=pd.Timestamp(start).strftime("%Y-%m-%d"),
            end=pd.Timestamp(end).strftime("%Y-%m-%d"),
            auto_adjust=True,
            progress=False,
            group_by="column",
            threads=False,
        )
        if downloaded.empty:
            raise ValueError("yfinance returned no rows")
        rows = []
        for instrument in instruments:
            if isinstance(downloaded.columns, pd.MultiIndex):
                if instrument.symbol in downloaded.columns.get_level_values(0):
                    fields = downloaded.xs(instrument.symbol, axis=1, level=0)
                elif instrument.symbol in downloaded.columns.get_level_values(1):
                    fields = downloaded.xs(instrument.symbol, axis=1, level=1)
                else:
                    raise ValueError(f"yfinance response has no columns for {instrument.symbol}")
            else:
                fields = downloaded
            for timestamp, values in fields.iterrows():
                rows.append(
                    {
                        "timestamp": utc_timestamp(timestamp),
                        "source_timestamp": utc_timestamp(timestamp),
                        "instrument_id": instrument.instrument_id,
                        "venue_id": instrument.venue_id,
                        "currency": instrument.currency,
                        "open": values.get("Open"),
                        "high": values.get("High"),
                        "low": values.get("Low"),
                        "close": values.get("Close"),
                        "volume": values.get("Volume"),
                        "source": "yfinance",
                    }
                )
        frame = normalize_frame(pd.DataFrame(rows))
        return MarketDataSet(
            frame,
            source="yfinance",
            resolution="1d",
            coverage_start=frame["timestamp"].min(),
            coverage_end=frame["timestamp"].max(),
            quality={"quotes_available": False, "adjusted_prices": True},
        )


@dataclass(frozen=True)
class CsvAdapter:
    """Read a normalized CSV dataset produced by an external collector."""

    path: Path
    source: str = "csv"
    resolution: str = "unknown"

    def fetch(self, instruments: Sequence[Instrument], start: object, end: object) -> MarketDataSet:
        frame = pd.read_csv(self.path)
        normalized = normalize_frame(frame)
        selected = normalized[
            (normalized["timestamp"] >= utc_timestamp(start))
            & (normalized["timestamp"] < utc_timestamp(end))
            & normalized["instrument_id"].isin(
                [instrument.instrument_id for instrument in instruments]
            )
        ]
        if selected.empty:
            raise ValueError("CSV contains no rows for the requested instruments and dates")
        return MarketDataSet(
            selected,
            source=self.source,
            resolution=self.resolution,
            coverage_start=selected["timestamp"].min(),
            coverage_end=selected["timestamp"].max(),
        )


@dataclass(frozen=True)
class ParquetStore:
    """Persist normalized bars plus a human-readable provenance sidecar."""

    def write(self, dataset: MarketDataSet, path: Path) -> None:
        destination = Path(path)
        destination.parent.mkdir(parents=True, exist_ok=True)
        dataset.frame.to_parquet(destination, index=False)
        metadata = {
            "source": dataset.source,
            "resolution": dataset.resolution,
            "coverage_start": dataset.coverage_start.isoformat(),
            "coverage_end": dataset.coverage_end.isoformat(),
            "quality": dict(dataset.quality),
            "instruments": list(dataset.instruments),
        }
        destination.with_suffix(destination.suffix + ".metadata.json").write_text(
            json.dumps(metadata, indent=2, sort_keys=True), encoding="utf-8"
        )

    def read(self, path: Path) -> MarketDataSet:
        destination = Path(path)
        frame = pd.read_parquet(destination)
        metadata_path = destination.with_suffix(destination.suffix + ".metadata.json")
        if not metadata_path.exists():
            raise ValueError(f"missing metadata sidecar: {metadata_path}")
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        return MarketDataSet(
            frame,
            source=metadata["source"],
            resolution=metadata["resolution"],
            coverage_start=metadata["coverage_start"],
            coverage_end=metadata["coverage_end"],
            quality=metadata.get("quality", {}),
        )


@dataclass(frozen=True)
class ParquetAdapter:
    """Read a Parquet dataset with its provenance sidecar."""

    path: Path
    store: ParquetStore = field(default_factory=ParquetStore)

    def fetch(self, instruments: Sequence[Instrument], start: object, end: object) -> MarketDataSet:
        dataset = self.store.read(self.path)
        selected = dataset.frame[
            (dataset.frame["timestamp"] >= utc_timestamp(start))
            & (dataset.frame["timestamp"] < utc_timestamp(end))
            & dataset.frame["instrument_id"].isin(
                [instrument.instrument_id for instrument in instruments]
            )
        ]
        if selected.empty:
            raise ValueError("Parquet contains no rows for the requested instruments and dates")
        return MarketDataSet(
            selected,
            dataset.source,
            dataset.resolution,
            selected["timestamp"].min(),
            selected["timestamp"].max(),
            dataset.quality,
        )
