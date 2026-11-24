"""End-to-end synthetic event-driven arbitrage simulation.

Synthetic data is explicit here because it demonstrates partial fills and clock
ordering deterministically. It is not a claim about executable market profit.
Run with: uv run python examples/cross_exchange_arbitrage.py
"""

import pandas as pd

from quant_research.arbitrage import CrossExchangeArbitrageStrategy
from quant_research.events import QuoteEvent
from quant_research.models import (
    AssetType,
    Instrument,
    InstrumentRegistry,
    InstrumentRelation,
    RelationType,
    Venue,
)
from quant_research.simulation import EventDrivenEngine

registry = InstrumentRegistry()
registry.register_venue(Venue("X1", "Exchange 1", "UTC", "USD"))
registry.register_venue(Venue("X2", "Exchange 2", "UTC", "USD"))
registry.register_instrument(Instrument("cheap", "CHEAP", "X1", AssetType.STOCK, "USD"))
registry.register_instrument(Instrument("rich", "RICH", "X2", AssetType.STOCK, "USD"))
relation = registry.register_relation(
    InstrumentRelation("cheap-rich", "cheap", "rich", RelationType.EQUIVALENT)
)
start = pd.Timestamp("2024-01-02 12:00:00", tz="UTC")
events = [
    QuoteEvent(start, "cheap", bid=99, ask=100, bid_size=1, ask_size=1),
    QuoteEvent(start, "rich", bid=102, ask=103, bid_size=0.5, ask_size=1),
    QuoteEvent(start + pd.Timedelta(1, unit="s"), "cheap", bid=99, ask=100, bid_size=1, ask_size=1),
    QuoteEvent(
        start + pd.Timedelta(1, unit="s"),
        "rich",
        bid=102,
        ask=103,
        bid_size=0.5,
        ask_size=1,
    ),
]
result = EventDrivenEngine(registry, initial_cash=1_000).run(
    events, [CrossExchangeArbitrageStrategy(relation)]
)
print(
    {
        "opportunities": len(result.opportunities),
        "fills": len(result.fills),
        "order_statuses": [order.status.value for order in result.orders],
        "unhedged_exposure": result.opportunities[0].unhedged_exposure_base,
    }
)
