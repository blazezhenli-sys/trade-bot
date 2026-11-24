import pandas as pd

from quant_research.accounting import FXRateBook
from quant_research.arbitrage import (
    CrossExchangeArbitrageStrategy,
    OpportunityCategory,
)
from quant_research.calendars import TradingCalendar
from quant_research.events import QuoteEvent
from quant_research.execution import OrderStatus
from quant_research.models import (
    AssetType,
    Instrument,
    InstrumentRegistry,
    InstrumentRelation,
    RelationType,
    Venue,
)
from quant_research.simulation import EventDrivenEngine


def registry_pair() -> tuple[InstrumentRegistry, InstrumentRelation]:
    registry = InstrumentRegistry()
    registry.register_venue(Venue("X1", "Exchange 1", "UTC", "USD"))
    registry.register_venue(Venue("X2", "Exchange 2", "UTC", "USD"))
    registry.register_instrument(Instrument("cheap", "CHEAP", "X1", AssetType.STOCK, "USD"))
    registry.register_instrument(Instrument("rich", "RICH", "X2", AssetType.STOCK, "USD"))
    relation = InstrumentRelation("pair", "cheap", "rich", RelationType.EQUIVALENT)
    registry.register_relation(relation)
    return registry, relation


def quote_events(target_size: float = 1.0) -> list[QuoteEvent]:
    timestamp = pd.Timestamp("2024-01-02 12:00:00", tz="UTC")
    return [
        QuoteEvent(timestamp, "cheap", bid=99.0, ask=100.0, bid_size=1.0, ask_size=1.0),
        QuoteEvent(timestamp, "rich", bid=102.0, ask=103.0, bid_size=target_size, ask_size=1.0),
        QuoteEvent(
            timestamp + pd.Timedelta(1, unit="s"),
            "cheap",
            bid=99.0,
            ask=100.0,
            bid_size=1.0,
            ask_size=1.0,
        ),
        QuoteEvent(
            timestamp + pd.Timedelta(1, unit="s"),
            "rich",
            bid=102.0,
            ask=103.0,
            bid_size=target_size,
            ask_size=1.0,
        ),
    ]


def test_cross_exchange_strategy_distinguishes_realized_execution() -> None:
    registry, relation = registry_pair()
    result = EventDrivenEngine(registry, initial_cash=1_000).run(
        quote_events(), [CrossExchangeArbitrageStrategy(relation)]
    )
    assert len(result.opportunities) == 1
    assert result.opportunities[0].category == OpportunityCategory.REALIZED
    assert len(result.fills) == 2
    assert all(order.status == OrderStatus.FILLED for order in result.orders)
    assert result.opportunities[0].realized_profit_base > 0


def test_partial_fill_leaves_non_atomic_unhedged_leg() -> None:
    registry, relation = registry_pair()
    result = EventDrivenEngine(registry, initial_cash=1_000).run(
        quote_events(target_size=0.5), [CrossExchangeArbitrageStrategy(relation)]
    )
    assert len(result.fills) == 2
    assert any(order.status == OrderStatus.PARTIALLY_FILLED for order in result.orders)
    assert result.portfolio.positions["cheap"].quantity == 1.0
    assert result.portfolio.positions["rich"].quantity == -0.5


def test_each_leg_requires_its_own_quote_event() -> None:
    registry, relation = registry_pair()
    result = EventDrivenEngine(registry, initial_cash=1_000).run(
        quote_events()[:3], [CrossExchangeArbitrageStrategy(relation)]
    )
    assert len(result.fills) == 1
    assert result.orders[0].status == OrderStatus.FILLED
    assert result.orders[1].status == OrderStatus.OPEN


def test_costs_and_stale_quotes_do_not_become_executable_opportunities() -> None:
    registry, relation = registry_pair()
    timestamp = pd.Timestamp("2024-01-02 12:00:00", tz="UTC")
    costly = [
        QuoteEvent(timestamp, "cheap", bid=99, ask=100, bid_size=1, ask_size=1),
        QuoteEvent(timestamp, "rich", bid=100.05, ask=101, bid_size=1, ask_size=1),
    ]
    strategy = CrossExchangeArbitrageStrategy(relation, commission_bps=10)
    result = EventDrivenEngine(registry, initial_cash=1_000).run(costly, [strategy])
    assert result.opportunities[0].category == OpportunityCategory.THEORETICAL
    assert "costs" in result.opportunities[0].reason
    stale = [
        QuoteEvent(
            timestamp - pd.Timedelta(10, unit="s"),
            "rich",
            bid=102,
            ask=103,
            bid_size=1,
            ask_size=1,
        ),
        QuoteEvent(timestamp, "cheap", bid=99, ask=100, bid_size=1, ask_size=1),
    ]
    stale_result = EventDrivenEngine(registry, initial_cash=1_000).run(
        stale, [CrossExchangeArbitrageStrategy(relation)]
    )
    assert stale_result.opportunities[0].category == OpportunityCategory.THEORETICAL
    assert "stale" in stale_result.opportunities[0].reason


def test_calendar_and_fx_are_explicit() -> None:
    venue = Venue(
        "TEST",
        "Test",
        "America/New_York",
        "USD",
        holidays=frozenset({pd.Timestamp("2024-01-01").date()}),
    )
    calendar = TradingCalendar(venue)
    assert not calendar.is_open(pd.Timestamp("2024-01-01 15:00:00", tz="UTC"))
    assert calendar.is_open(pd.Timestamp("2024-01-02 15:00:00", tz="UTC"))
    fx = FXRateBook()
    fx.set_rate("2024-01-02 00:00Z", "USD", "GBP", 0.8)
    assert fx.convert(8, "GBP", "USD", "2024-01-02 01:00Z") == 10
