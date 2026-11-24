"""Exchange-session calculations with explicit timezone normalization."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Iterable, Iterator, Optional, Tuple
from zoneinfo import ZoneInfo

import pandas as pd

from .models import Venue


def utc_timestamp(value: object) -> pd.Timestamp:
    """Convert an input timestamp to timezone-aware UTC without dropping the instant."""
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize("UTC")
    else:
        timestamp = timestamp.tz_convert("UTC")
    return timestamp


class TradingCalendar:
    """Regular session calendar for a venue, with explicit holidays."""

    def __init__(self, venue: Venue) -> None:
        self.venue = venue

    def is_session(self, session_date: date) -> bool:
        return (
            session_date.weekday() not in self.venue.weekend_days
            and session_date not in self.venue.holidays
        )

    def session_bounds(self, session_date: date) -> Optional[Tuple[pd.Timestamp, pd.Timestamp]]:
        if not self.is_session(session_date):
            return None
        zone = ZoneInfo(self.venue.timezone)
        start = pd.Timestamp(datetime.combine(session_date, self.venue.open_time, tzinfo=zone))
        end = pd.Timestamp(datetime.combine(session_date, self.venue.close_time, tzinfo=zone))
        return start.tz_convert("UTC"), end.tz_convert("UTC")

    def is_open(self, timestamp: object) -> bool:
        instant = utc_timestamp(timestamp)
        local = instant.tz_convert(self.venue.timezone)
        bounds = self.session_bounds(local.date())
        return bounds is not None and bounds[0] <= instant < bounds[1]

    def sessions(self, start: object, end: object) -> Iterator[Tuple[pd.Timestamp, pd.Timestamp]]:
        start_date = utc_timestamp(start).tz_convert(self.venue.timezone).date()
        end_date = utc_timestamp(end).tz_convert(self.venue.timezone).date()
        current = start_date
        while current <= end_date:
            bounds = self.session_bounds(current)
            if bounds is not None:
                yield bounds
            current += timedelta(days=1)

    def filter_open(self, timestamps: Iterable[object]) -> pd.DatetimeIndex:
        return pd.DatetimeIndex([utc_timestamp(ts) for ts in timestamps if self.is_open(ts)])
