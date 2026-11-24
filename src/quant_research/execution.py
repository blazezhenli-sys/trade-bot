"""Non-atomic multi-leg execution simulation."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional
from uuid import uuid4

import pandas as pd

from .accounting import FillAccounting, FXRateBook, MultiCurrencyPortfolio
from .calendars import TradingCalendar, utc_timestamp
from .events import MarketEvent, QuoteEvent
from .models import InstrumentRegistry


class Side(str, Enum):
    BUY = "buy"
    SELL = "sell"


class OrderType(str, Enum):
    MARKET = "market"
    LIMIT = "limit"


class OrderStatus(str, Enum):
    OPEN = "open"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    EXPIRED = "expired"
    REJECTED = "rejected"


@dataclass
class Order:
    instrument_id: str
    side: Side
    quantity: float
    created_at: pd.Timestamp
    order_type: OrderType = OrderType.MARKET
    limit_price: Optional[float] = None
    strategy_id: str = "strategy"
    group_id: Optional[str] = None
    order_id: str = field(default_factory=lambda: uuid4().hex)
    status: OrderStatus = OrderStatus.OPEN
    filled_quantity: float = 0.0
    reject_reason: Optional[str] = None

    def __post_init__(self) -> None:
        self.created_at = utc_timestamp(self.created_at)
        if self.quantity <= 0:
            raise ValueError("order quantity must be positive")
        if self.order_type == OrderType.LIMIT and (
            self.limit_price is None or self.limit_price <= 0
        ):
            raise ValueError("limit orders require a positive limit_price")

    @property
    def remaining_quantity(self) -> float:
        return max(0.0, self.quantity - self.filled_quantity)


@dataclass(frozen=True)
class Fill:
    order_id: str
    group_id: Optional[str]
    strategy_id: str
    instrument_id: str
    side: Side
    quantity: float
    price: float
    currency: str
    fee: float
    timestamp: pd.Timestamp

    def accounting(self) -> FillAccounting:
        return FillAccounting(
            self.instrument_id,
            self.side.value,
            self.quantity,
            self.price,
            self.currency,
            self.fee,
        )


@dataclass(frozen=True)
class ExecutionConfig:
    latency: pd.Timedelta = pd.Timedelta(0)
    max_quote_age: pd.Timedelta = pd.Timedelta(5, unit="s")
    commission_bps: float = 1.0
    exchange_fee_bps: float = 0.0
    slippage_bps: float = 0.0
    max_fill_ratio: float = 1.0
    order_ttl: pd.Timedelta = pd.Timedelta(1, unit="min")
    max_position_quantities: Dict[str, float] = field(default_factory=dict)
    max_gross_exposure_base: Optional[float] = None

    def __post_init__(self) -> None:
        if not 0 < self.max_fill_ratio <= 1:
            raise ValueError("max_fill_ratio must be in (0, 1]")
        if min(self.commission_bps, self.exchange_fee_bps, self.slippage_bps) < 0:
            raise ValueError("execution costs cannot be negative")


class ExecutionSimulator:
    """Fill each leg independently against the latest non-stale quote."""

    def __init__(
        self, registry: InstrumentRegistry, config: Optional[ExecutionConfig] = None
    ) -> None:
        self.registry = registry
        self.config = config or ExecutionConfig()
        self.quotes: Dict[str, QuoteEvent] = {}
        self.orders: List[Order] = []
        self.fills: List[Fill] = []

    def submit(self, order: Order) -> Order:
        instrument = self.registry.instrument(order.instrument_id)
        self.orders.append(order)
        if order.quantity < instrument.lot_size:
            order.status = OrderStatus.REJECTED
            order.reject_reason = "quantity below lot size"
        return order

    def process_event(
        self,
        event: MarketEvent,
        portfolio: MultiCurrencyPortfolio,
        fx_rates: Optional[FXRateBook] = None,
    ) -> List[Fill]:
        if not isinstance(event, QuoteEvent):
            return []
        self.quotes[event.instrument_id] = event
        new_fills: List[Fill] = []
        for order in self.orders:
            if order.status not in {OrderStatus.OPEN, OrderStatus.PARTIALLY_FILLED}:
                continue
            if order.instrument_id != event.instrument_id:
                continue
            if event.timestamp < order.created_at + self.config.latency:
                continue
            if event.timestamp > order.created_at + self.config.order_ttl:
                order.status = OrderStatus.EXPIRED
                order.reject_reason = "order TTL elapsed"
                continue
            quote = self.quotes.get(order.instrument_id)
            if quote is None or not quote.is_fresh(event.timestamp, self.config.max_quote_age):
                continue
            venue = self.registry.venue(self.registry.instrument(order.instrument_id).venue_id)
            if not TradingCalendar(venue).is_open(event.timestamp):
                continue
            fill = self._try_fill(order, quote, event.timestamp)
            if fill is None:
                continue
            try:
                existing = portfolio.positions.get(order.instrument_id)
                signed = fill.quantity if order.side == Side.BUY else -fill.quantity
                resulting = (existing.quantity if existing else 0.0) + signed
                maximum = self.config.max_position_quantities.get(order.instrument_id)
                if maximum is not None and abs(resulting) > maximum + 1e-12:
                    raise ValueError("position limit exceeded")
                if self.config.max_gross_exposure_base is not None and fx_rates is not None:
                    current = portfolio.gross_exposure(event.timestamp, self.quotes, fx_rates)
                    instrument = self.registry.instrument(order.instrument_id)
                    increment = fx_rates.convert(
                        fill.quantity * fill.price * instrument.contract_multiplier,
                        instrument.currency,
                        portfolio.base_currency,
                        fill.timestamp,
                    )
                    if current + abs(increment) > self.config.max_gross_exposure_base + 1e-12:
                        raise ValueError("gross exposure limit exceeded")
                portfolio.apply_fill(fill.accounting(), fill.timestamp)
            except ValueError as exc:
                order.status = OrderStatus.REJECTED
                order.reject_reason = str(exc)
                continue
            order.filled_quantity += fill.quantity
            order.status = (
                OrderStatus.FILLED
                if order.remaining_quantity <= 1e-12
                else OrderStatus.PARTIALLY_FILLED
            )
            self.fills.append(fill)
            new_fills.append(fill)
        return new_fills

    def expire(self, timestamp: object) -> None:
        instant = utc_timestamp(timestamp)
        for order in self.orders:
            if (
                order.status in {OrderStatus.OPEN, OrderStatus.PARTIALLY_FILLED}
                and instant >= order.created_at + self.config.order_ttl
            ):
                order.status = OrderStatus.EXPIRED
                order.reject_reason = "simulation ended or order TTL elapsed"

    def _try_fill(self, order: Order, quote: QuoteEvent, timestamp: pd.Timestamp) -> Optional[Fill]:
        is_buy = order.side == Side.BUY
        price = quote.ask if is_buy else quote.bid
        available = quote.ask_size if is_buy else quote.bid_size
        if price is None or available is None or available <= 0:
            return None
        if order.order_type == OrderType.LIMIT:
            if is_buy and price > order.limit_price:
                return None
            if not is_buy and price < order.limit_price:
                return None
        quantity = min(order.remaining_quantity, available * self.config.max_fill_ratio)
        if quantity <= 0:
            return None
        if order.order_type == OrderType.MARKET and self.config.slippage_bps:
            multiplier = (
                1 + self.config.slippage_bps / 10_000
                if is_buy
                else 1 - self.config.slippage_bps / 10_000
            )
            price *= multiplier
        fee = (
            price * quantity * (self.config.commission_bps + self.config.exchange_fee_bps) / 10_000
        )
        return Fill(
            order.order_id,
            order.group_id,
            order.strategy_id,
            order.instrument_id,
            order.side,
            quantity,
            price,
            quote.currency,
            fee,
            timestamp,
        )
