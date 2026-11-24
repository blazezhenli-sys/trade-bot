"""Research analytics for realized opportunities and execution quality."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Dict

import numpy as np

from .arbitrage import OpportunityCategory
from .execution import OrderStatus
from .simulation import SimulationResult


@dataclass(frozen=True)
class ResearchMetrics:
    opportunities: int
    potentially_executable: int
    realized: int
    win_rate: float
    average_profit_per_trade: float
    profit_factor: float
    fill_rate: float
    failed_legs: int
    average_unhedged_exposure: float
    opportunity_frequency_per_day: float
    return_on_deployed_capital: float

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


def calculate_research_metrics(result: SimulationResult) -> ResearchMetrics:
    opportunities = list(result.opportunities)
    realized = [
        opportunity
        for opportunity in opportunities
        if opportunity.category == OpportunityCategory.REALIZED
    ]
    profits = [opportunity.realized_profit_base for opportunity in realized]
    positive = sum(value for value in profits if value > 0)
    negative = sum(-value for value in profits if value < 0)
    orders = list(result.orders)
    fills = list(result.fills)
    expected_quantity = sum(order.quantity for order in orders)
    filled_quantity = sum(fill.quantity for fill in fills)
    failed_legs = sum(
        order.status in {OrderStatus.EXPIRED, OrderStatus.REJECTED, OrderStatus.PARTIALLY_FILLED}
        for order in orders
    )
    snapshots = list(result.snapshots)
    deployed = [getattr(snapshot, "gross_exposure_base", 0.0) for snapshot in snapshots]
    average_deployed = float(np.mean(deployed)) if deployed else 0.0
    frequency = 0.0
    if opportunities:
        duration_days = max(
            (opportunities[-1].timestamp - opportunities[0].timestamp).total_seconds() / 86_400,
            1.0,
        )
        frequency = len(opportunities) / duration_days
    return ResearchMetrics(
        opportunities=len(opportunities),
        potentially_executable=sum(
            opportunity.category == OpportunityCategory.POTENTIALLY_EXECUTABLE
            for opportunity in opportunities
        ),
        realized=len(realized),
        win_rate=sum(value > 0 for value in profits) / len(profits) if profits else 0.0,
        average_profit_per_trade=float(np.mean(profits)) if profits else 0.0,
        profit_factor=positive / negative if negative else (float("inf") if positive else 0.0),
        fill_rate=filled_quantity / expected_quantity if expected_quantity else 0.0,
        failed_legs=failed_legs,
        average_unhedged_exposure=float(
            np.mean([opportunity.unhedged_exposure_base for opportunity in realized])
        )
        if realized
        else 0.0,
        opportunity_frequency_per_day=frequency,
        return_on_deployed_capital=sum(profits) / average_deployed if average_deployed else 0.0,
    )
