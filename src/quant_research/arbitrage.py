"""Arbitrage opportunity classification and initial event-driven strategies."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Dict, Iterable, Optional, Sequence

import numpy as np
import pandas as pd

from .events import MarketEvent, QuoteEvent
from .execution import Order, OrderType, Side
from .models import InstrumentRelation, RelationType

if TYPE_CHECKING:
    from .simulation import SimulationContext


class OpportunityCategory(str, Enum):
    THEORETICAL = "theoretical"
    POTENTIALLY_EXECUTABLE = "potentially_executable"
    REALIZED = "realized"


@dataclass(frozen=True)
class OpportunityLeg:
    instrument_id: str
    side: Side
    quantity: float
    reference_price: Optional[float]


@dataclass
class ArbitrageOpportunity:
    opportunity_id: str
    strategy_id: str
    timestamp: pd.Timestamp
    category: OpportunityCategory
    legs: Sequence[OpportunityLeg]
    gross_edge_base: float
    notional_base: float
    estimated_cost_base: float
    net_edge_base: float
    reason: str
    group_id: Optional[str] = None
    realized_profit_base: float = 0.0
    unhedged_exposure_base: float = 0.0
    metadata: Dict[str, object] = field(default_factory=dict)

    @property
    def edge_bps(self) -> float:
        denominator = max(abs(self.notional_base), 1e-12)
        return self.net_edge_base / denominator * 10_000


class ArbitrageStrategy:
    """Base class for strategies that submit independent multi-leg orders."""

    strategy_id = "arbitrage"

    def on_event(self, event: MarketEvent, context: SimulationContext) -> Iterable[Order]:
        return ()


class QuoteDiscrepancyStrategy(ArbitrageStrategy):
    """Base for quote-based pair opportunities with explicit execution checks."""

    relation_type: Optional[RelationType] = None

    def __init__(
        self,
        relation: InstrumentRelation,
        *,
        quantity: float = 1.0,
        max_quote_age: pd.Timedelta = pd.Timedelta(5, unit="s"),
        commission_bps: float = 1.0,
        slippage_bps: float = 0.0,
        cooldown: pd.Timedelta = pd.Timedelta(1, unit="s"),
    ) -> None:
        if self.relation_type is not None and relation.relation_type != self.relation_type:
            raise ValueError(f"relation must have type {self.relation_type.value}")
        if quantity <= 0:
            raise ValueError("quantity must be positive")
        self.relation = relation
        self.quantity = quantity
        self.max_quote_age = max_quote_age
        self.commission_bps = commission_bps
        self.slippage_bps = slippage_bps
        self.cooldown = cooldown
        self._counter = 0
        self._last_submission: Optional[pd.Timestamp] = None

    def on_event(self, event: MarketEvent, context: SimulationContext) -> Iterable[Order]:
        if not isinstance(event, QuoteEvent):
            return ()
        opportunity, orders = self.evaluate(event.timestamp, context)
        if opportunity is None:
            return ()
        if (
            opportunity.category == OpportunityCategory.POTENTIALLY_EXECUTABLE
            and self._last_submission is not None
            and opportunity.timestamp <= self._last_submission + self.cooldown
        ):
            return ()
        context.opportunities.append(opportunity)
        if opportunity.category != OpportunityCategory.POTENTIALLY_EXECUTABLE:
            return ()
        self._last_submission = opportunity.timestamp
        opportunity.group_id = orders[0].group_id if orders else None
        return orders

    def evaluate(
        self, timestamp: pd.Timestamp, context: SimulationContext
    ) -> tuple[Optional[ArbitrageOpportunity], list[Order]]:
        source = context.quotes.get(self.relation.source_instrument)
        target = context.quotes.get(self.relation.target_instrument)
        if source is None or target is None or source.mid is None or target.mid is None:
            return None, []
        source_instrument = context.registry.instrument(self.relation.source_instrument)
        target_instrument = context.registry.instrument(self.relation.target_instrument)
        source_to_target = self.relation.target_units_per_source
        candidates = []
        if source.ask is not None and target.bid is not None:
            cost = context.fx_rates.convert(
                source.ask * source_instrument.contract_multiplier,
                source.currency,
                context.portfolio.base_currency,
                timestamp,
            )
            proceeds = context.fx_rates.convert(
                target.bid * source_to_target * target_instrument.contract_multiplier,
                target.currency,
                context.portfolio.base_currency,
                timestamp,
            )
            candidates.append(
                (proceeds - cost, cost + proceeds, Side.BUY, Side.SELL, source.ask, target.bid)
            )
        if target.ask is not None and source.bid is not None:
            cost = context.fx_rates.convert(
                target.ask * source_to_target * target_instrument.contract_multiplier,
                target.currency,
                context.portfolio.base_currency,
                timestamp,
            )
            proceeds = context.fx_rates.convert(
                source.bid * source_instrument.contract_multiplier,
                source.currency,
                context.portfolio.base_currency,
                timestamp,
            )
            candidates.append(
                (proceeds - cost, cost + proceeds, Side.SELL, Side.BUY, source.bid, target.ask)
            )
        if not candidates:
            return None, []
        gross, notional, source_side, target_side, source_price, target_price = max(
            candidates, key=lambda item: item[0]
        )
        estimated_cost = notional * (self.commission_bps + self.slippage_bps) / 10_000
        net = gross - estimated_cost
        fresh = source.is_fresh(timestamp, self.max_quote_age) and target.is_fresh(
            timestamp, self.max_quote_age
        )
        if not fresh:
            category, reason = OpportunityCategory.THEORETICAL, "quote is stale or asynchronous"
        elif net <= 0:
            category, reason = (
                OpportunityCategory.THEORETICAL,
                "spread is consumed by estimated costs",
            )
        else:
            category, reason = (
                OpportunityCategory.POTENTIALLY_EXECUTABLE,
                "fresh two-sided quotes clear costs",
            )
        self._counter += 1
        opportunity_id = f"{self.strategy_id}-{self._counter}"
        source_quantity = self.quantity
        target_quantity = self.quantity * source_to_target
        if source_side == Side.SELL:
            source_quantity, target_quantity = source_quantity, target_quantity
        group_id = f"{opportunity_id}-legs"
        orders = [
            Order(
                self.relation.source_instrument,
                source_side,
                source_quantity,
                timestamp,
                OrderType.MARKET,
                strategy_id=self.strategy_id,
                group_id=group_id,
            ),
            Order(
                self.relation.target_instrument,
                target_side,
                target_quantity,
                timestamp,
                OrderType.MARKET,
                strategy_id=self.strategy_id,
                group_id=group_id,
            ),
        ]
        return (
            ArbitrageOpportunity(
                opportunity_id,
                self.strategy_id,
                timestamp,
                category,
                [
                    OpportunityLeg(
                        self.relation.source_instrument, source_side, source_quantity, source_price
                    ),
                    OpportunityLeg(
                        self.relation.target_instrument, target_side, target_quantity, target_price
                    ),
                ],
                gross,
                notional,
                estimated_cost,
                net,
                reason,
                group_id=group_id,
            ),
            orders,
        )


class CrossExchangeArbitrageStrategy(QuoteDiscrepancyStrategy):
    strategy_id = "cross_exchange_arbitrage"
    relation_type = RelationType.EQUIVALENT


class ADRArbitrageStrategy(QuoteDiscrepancyStrategy):
    strategy_id = "adr_arbitrage"
    relation_type = RelationType.ADR


class ETFRelativeValueStrategy(QuoteDiscrepancyStrategy):
    strategy_id = "etf_relative_value"
    relation_type = RelationType.ETF


class StatisticalArbitrageStrategy(ArbitrageStrategy):
    """Event-driven rolling z-score strategy for two related instruments."""

    strategy_id = "statistical_arbitrage"

    def __init__(
        self,
        relation: InstrumentRelation,
        *,
        lookback: int = 30,
        entry_z: float = 2.0,
        exit_z: float = 0.5,
        quantity: float = 1.0,
    ) -> None:
        if lookback < 5 or entry_z <= exit_z:
            raise ValueError("lookback must be at least 5 and entry_z must exceed exit_z")
        self.relation = relation
        self.lookback = lookback
        self.entry_z = entry_z
        self.exit_z = exit_z
        self.quantity = quantity
        self.history: list[tuple[pd.Timestamp, float]] = []
        self.active = False
        self._counter = 0

    def on_event(self, event: MarketEvent, context: SimulationContext) -> Iterable[Order]:
        if not isinstance(event, QuoteEvent):
            return ()
        source = context.quotes.get(self.relation.source_instrument)
        target = context.quotes.get(self.relation.target_instrument)
        if source is None or target is None or source.mid is None or target.mid is None:
            return ()
        if source.timestamp != target.timestamp:
            return ()
        target_value = target.mid * self.relation.target_units_per_source
        target_value_base = context.fx_rates.convert(
            target_value, target.currency, source.currency, event.timestamp
        )
        spread = float(np.log(source.mid) - np.log(target_value_base))
        self.history.append((event.timestamp, spread))
        window = pd.Series([value for _, value in self.history[-self.lookback :]])
        if len(window) < self.lookback or window.std(ddof=0) == 0:
            return ()
        zscore = (spread - window.mean()) / window.std(ddof=0)
        if not self.active and abs(zscore) >= self.entry_z:
            self.active = True
            return self._orders(event.timestamp, context, buy_source=zscore < 0)
        if self.active and abs(zscore) <= self.exit_z:
            self.active = False
            return self._orders(event.timestamp, context, buy_source=zscore > 0)
        return ()

    def _orders(
        self, timestamp: pd.Timestamp, context: SimulationContext, *, buy_source: bool
    ) -> list[Order]:
        self._counter += 1
        group_id = f"{self.strategy_id}-{self._counter}-legs"
        source_side = Side.BUY if buy_source else Side.SELL
        target_side = Side.SELL if buy_source else Side.BUY
        return [
            Order(
                self.relation.source_instrument,
                source_side,
                self.quantity,
                timestamp,
                strategy_id=self.strategy_id,
                group_id=group_id,
            ),
            Order(
                self.relation.target_instrument,
                target_side,
                self.quantity * self.relation.target_units_per_source,
                timestamp,
                strategy_id=self.strategy_id,
                group_id=group_id,
            ),
        ]
