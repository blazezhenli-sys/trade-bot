"""Domain models for venues, instruments, and economic equivalence."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, time
from enum import Enum
from typing import Dict, Mapping, Optional, Tuple
from zoneinfo import ZoneInfo


class AssetType(str, Enum):
    STOCK = "stock"
    ETF = "etf"
    ADR = "adr"
    FUTURE = "future"
    OPTION = "option"
    FOREX = "forex"
    CRYPTO = "crypto"


class RelationType(str, Enum):
    EQUIVALENT = "equivalent"
    ADR = "adr"
    ETF = "etf"
    STATISTICAL = "statistical"


@dataclass(frozen=True)
class Venue:
    """A trading venue's identity, timezone, currency, and regular session."""

    venue_id: str
    name: str
    timezone: str
    currency: str
    open_time: time = time(9, 30)
    close_time: time = time(16, 0)
    holidays: frozenset[date] = frozenset()
    weekend_days: frozenset[int] = frozenset({5, 6})

    @property
    def zone(self) -> ZoneInfo:
        return ZoneInfo(self.timezone)

    def __post_init__(self) -> None:
        if self.open_time >= self.close_time:
            raise ValueError("open_time must be earlier than close_time")
        if not self.currency or not 2 <= len(self.currency) <= 10:
            raise ValueError("currency must be a short currency or crypto-asset code")


@dataclass(frozen=True)
class Instrument:
    """Tradable instrument metadata required for normalization and accounting."""

    instrument_id: str
    symbol: str
    venue_id: str
    asset_type: AssetType
    currency: str
    tick_size: float = 0.01
    lot_size: float = 1.0
    contract_multiplier: float = 1.0
    settlement_lag_days: int = 0
    metadata: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.tick_size <= 0 or self.lot_size <= 0 or self.contract_multiplier <= 0:
            raise ValueError("tick_size, lot_size, and contract_multiplier must be positive")
        if not 2 <= len(self.currency) <= 10:
            raise ValueError("currency must be a short currency or crypto-asset code")


@dataclass(frozen=True)
class InstrumentRelation:
    """Economic relationship between two instruments.

    ``target_units_per_source`` means one unit of ``source_instrument`` represents
    this many units of ``target_instrument``. For example, an ADR with a 2:1
    depositary ratio has ``target_units_per_source=2`` when source is the ADR and
    target is the foreign-listed share.
    """

    relation_id: str
    source_instrument: str
    target_instrument: str
    relation_type: RelationType
    target_units_per_source: float = 1.0
    underlying_asset: Optional[str] = None
    metadata: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.target_units_per_source <= 0:
            raise ValueError("target_units_per_source must be positive")


class InstrumentRegistry:
    """In-memory registry that makes cross-market identity explicit."""

    def __init__(self) -> None:
        self._venues: Dict[str, Venue] = {}
        self._instruments: Dict[str, Instrument] = {}
        self._relations: Dict[str, InstrumentRelation] = {}

    def register_venue(self, venue: Venue) -> Venue:
        if venue.venue_id in self._venues:
            raise ValueError(f"venue already registered: {venue.venue_id}")
        self._venues[venue.venue_id] = venue
        return venue

    def register_instrument(self, instrument: Instrument) -> Instrument:
        if instrument.venue_id not in self._venues:
            raise KeyError(f"venue is not registered: {instrument.venue_id}")
        if instrument.instrument_id in self._instruments:
            raise ValueError(f"instrument already registered: {instrument.instrument_id}")
        self._instruments[instrument.instrument_id] = instrument
        return instrument

    def register_relation(self, relation: InstrumentRelation) -> InstrumentRelation:
        self.instrument(relation.source_instrument)
        self.instrument(relation.target_instrument)
        if relation.relation_id in self._relations:
            raise ValueError(f"relation already registered: {relation.relation_id}")
        self._relations[relation.relation_id] = relation
        return relation

    def venue(self, venue_id: str) -> Venue:
        try:
            return self._venues[venue_id]
        except KeyError as exc:
            raise KeyError(f"unknown venue: {venue_id}") from exc

    def instrument(self, instrument_id: str) -> Instrument:
        try:
            return self._instruments[instrument_id]
        except KeyError as exc:
            raise KeyError(f"unknown instrument: {instrument_id}") from exc

    def relation(self, relation_id: str) -> InstrumentRelation:
        try:
            return self._relations[relation_id]
        except KeyError as exc:
            raise KeyError(f"unknown relation: {relation_id}") from exc

    def instruments(self) -> Tuple[Instrument, ...]:
        return tuple(self._instruments.values())

    def relations(self) -> Tuple[InstrumentRelation, ...]:
        return tuple(self._relations.values())


def default_registry() -> InstrumentRegistry:
    """Return a small registry useful for examples and exploratory research."""
    registry = InstrumentRegistry()
    registry.register_venue(Venue("NYSE", "New York Stock Exchange", "America/New_York", "USD"))
    registry.register_venue(Venue("NASDAQ", "Nasdaq", "America/New_York", "USD"))
    registry.register_venue(
        Venue("LSE", "London Stock Exchange", "Europe/London", "GBP", time(8), time(16, 30))
    )
    registry.register_venue(
        Venue(
            "CRYPTO",
            "24/7 Crypto",
            "UTC",
            "USD",
            time(0),
            time(23, 59, 59),
            weekend_days=frozenset(),
        )
    )
    return registry
