"""Global event-driven multi-market simulation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, List, Mapping, Optional, Protocol, Sequence, Union

import pandas as pd

from .accounting import FXRateBook, MultiCurrencyPortfolio
from .arbitrage import ArbitrageOpportunity, OpportunityCategory
from .events import FxRateEvent, MarketEvent, QuoteEvent
from .execution import ExecutionConfig, ExecutionSimulator, Fill, Order
from .models import InstrumentRegistry


class EventStrategy(Protocol):
    strategy_id: str

    def on_event(self, event: MarketEvent, context: "SimulationContext") -> Iterable[Order]: ...


@dataclass
class SimulationContext:
    registry: InstrumentRegistry
    portfolio: MultiCurrencyPortfolio
    fx_rates: FXRateBook
    quotes: dict[str, QuoteEvent]
    execution: ExecutionSimulator
    opportunities: List[ArbitrageOpportunity] = field(default_factory=list)
    now: Optional[pd.Timestamp] = None


@dataclass
class SimulationResult:
    orders: Sequence[Order]
    fills: Sequence[Fill]
    opportunities: Sequence[ArbitrageOpportunity]
    snapshots: Sequence[object]
    portfolio: MultiCurrencyPortfolio
    events: Sequence[MarketEvent] = field(default_factory=tuple)

    @property
    def equity(self) -> pd.Series:
        return pd.Series(
            {snapshot.timestamp: snapshot.equity for snapshot in self.snapshots}, name="equity"
        ).sort_index()


class EventDrivenEngine:
    """Process all venues on one chronological clock; no event is assumed simultaneous."""

    def __init__(
        self,
        registry: InstrumentRegistry,
        *,
        base_currency: str = "USD",
        initial_cash: Union[float, Mapping[str, float]] = 100_000.0,
        execution_config: Optional[ExecutionConfig] = None,
        initial_fx_rates: Optional[Mapping[tuple[str, str], float]] = None,
        financing_bps_per_day: float = 0.0,
    ) -> None:
        self.registry = registry
        self.base_currency = base_currency.upper()
        self.initial_cash = initial_cash
        self.execution_config = execution_config or ExecutionConfig()
        self.initial_fx_rates = initial_fx_rates or {}
        self.financing_bps_per_day = financing_bps_per_day

    def run(
        self, events: Iterable[MarketEvent], strategies: Sequence[EventStrategy]
    ) -> SimulationResult:
        ordered = sorted(events, key=lambda event: (event.timestamp, event.sequence))
        fx_rates = FXRateBook()
        for (base, quote), rate in self.initial_fx_rates.items():
            fx_rates.set_rate(
                ordered[0].timestamp if ordered else pd.Timestamp.now(tz="UTC"), base, quote, rate
            )
        initial_balances = (
            {self.base_currency: self.initial_cash}
            if isinstance(self.initial_cash, (int, float))
            else dict(self.initial_cash)
        )
        portfolio = MultiCurrencyPortfolio(self.registry, self.base_currency, initial_balances)
        execution = ExecutionSimulator(self.registry, self.execution_config)
        context = SimulationContext(self.registry, portfolio, fx_rates, {}, execution)
        for event in ordered:
            context.now = event.timestamp
            if isinstance(event, FxRateEvent):
                fx_rates.set_rate(
                    event.timestamp, event.base_currency, event.quote_currency, event.rate
                )
            if isinstance(event, QuoteEvent):
                context.quotes[event.instrument_id] = event
            fills = execution.process_event(event, portfolio, fx_rates)
            self._update_realized(context.opportunities, fills, fx_rates)
            for strategy in strategies:
                for order in strategy.on_event(event, context):
                    execution.submit(order)
            if self.financing_bps_per_day and portfolio.snapshots:
                previous = portfolio.snapshots[-1].timestamp
                elapsed_days = max((event.timestamp - previous).total_seconds() / 86_400, 0.0)
                portfolio.charge_financing(
                    event.timestamp, fx_rates, self.financing_bps_per_day * elapsed_days
                )
            portfolio.mark_to_market(event.timestamp, context.quotes, fx_rates)
        if ordered:
            execution.expire(ordered[-1].timestamp)
        self._update_unhedged(context.opportunities, execution.orders, execution.fills)
        return SimulationResult(
            execution.orders,
            execution.fills,
            context.opportunities,
            portfolio.snapshots,
            portfolio,
            ordered,
        )

    @staticmethod
    def _update_unhedged(
        opportunities: Sequence[ArbitrageOpportunity],
        orders: Sequence[Order],
        fills: Sequence[Fill],
    ) -> None:
        filled_by_order = {fill.order_id: fill.quantity for fill in fills}
        for opportunity in opportunities:
            group_orders = [order for order in orders if order.group_id == opportunity.group_id]
            exposure = 0.0
            for leg in opportunity.legs:
                expected = next(
                    (order for order in group_orders if order.instrument_id == leg.instrument_id),
                    None,
                )
                actual = filled_by_order.get(expected.order_id, 0.0) if expected else 0.0
                exposure += max(leg.quantity - actual, 0.0) * (leg.reference_price or 0.0)
            opportunity.unhedged_exposure_base = exposure

    def _update_realized(
        self,
        opportunities: Sequence[ArbitrageOpportunity],
        fills: Sequence[Fill],
        fx_rates: FXRateBook,
    ) -> None:
        by_group = {
            opportunity.group_id: opportunity
            for opportunity in opportunities
            if opportunity.group_id
        }
        for fill in fills:
            opportunity = by_group.get(fill.group_id)
            if opportunity is None:
                continue
            signed_cash = (
                -1 if fill.side.value == "buy" else 1
            ) * fill.quantity * fill.price - fill.fee
            opportunity.realized_profit_base += fx_rates.convert(
                signed_cash, fill.currency, self.base_currency, fill.timestamp
            )
            opportunity.category = OpportunityCategory.REALIZED
