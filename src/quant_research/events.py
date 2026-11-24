"""Timestamped events used by the global simulation clock."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

import pandas as pd

from .calendars import utc_timestamp


@dataclass(frozen=True)
class MarketEvent:
    timestamp: pd.Timestamp
    instrument_id: str
    sequence: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "timestamp", utc_timestamp(self.timestamp))


@dataclass(frozen=True)
class QuoteEvent(MarketEvent):
    bid: Optional[float] = None
    ask: Optional[float] = None
    bid_size: Optional[float] = None
    ask_size: Optional[float] = None
    currency: str = "USD"
    source_timestamp: Optional[pd.Timestamp] = None

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.bid is not None and self.ask is not None and self.bid > self.ask:
            raise ValueError("bid cannot exceed ask")
        if self.bid_size is not None and self.bid_size < 0:
            raise ValueError("bid_size cannot be negative")
        if self.ask_size is not None and self.ask_size < 0:
            raise ValueError("ask_size cannot be negative")
        if self.source_timestamp is not None:
            object.__setattr__(self, "source_timestamp", utc_timestamp(self.source_timestamp))

    @property
    def mid(self) -> Optional[float]:
        if self.bid is not None and self.ask is not None:
            return (self.bid + self.ask) / 2.0
        return self.bid if self.bid is not None else self.ask

    def is_fresh(self, now: object, max_age: pd.Timedelta) -> bool:
        return utc_timestamp(now) - self.timestamp <= max_age


@dataclass(frozen=True)
class BarEvent(MarketEvent):
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    close: float = 0.0
    volume: float = 0.0
    currency: str = "USD"


@dataclass(frozen=True)
class FxRateEvent(MarketEvent):
    base_currency: str = "USD"
    quote_currency: str = "USD"
    rate: float = 1.0

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.rate <= 0:
            raise ValueError("FX rate must be positive")
