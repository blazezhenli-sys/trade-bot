"""Multi-currency portfolio accounting and historical FX conversion."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Mapping, Optional, Tuple

import pandas as pd

from .calendars import utc_timestamp
from .events import QuoteEvent
from .models import InstrumentRegistry


class MissingFXRate(KeyError):
    """Raised when a portfolio cannot be valued in its base currency."""


@dataclass(frozen=True)
class FillAccounting:
    instrument_id: str
    side: str
    quantity: float
    price: float
    currency: str
    fee: float = 0.0


@dataclass
class FXRateBook:
    """As-of FX rates. Rates mean one unit of base currency buys quote currency."""

    _rates: Dict[Tuple[str, str], list[tuple[pd.Timestamp, float]]] = field(default_factory=dict)

    def set_rate(
        self, timestamp: object, base_currency: str, quote_currency: str, rate: float
    ) -> None:
        if rate <= 0:
            raise ValueError("FX rate must be positive")
        key = (base_currency.upper(), quote_currency.upper())
        self._rates.setdefault(key, []).append((utc_timestamp(timestamp), float(rate)))
        self._rates[key].sort(key=lambda item: item[0])

    def rate_at(self, timestamp: object, base_currency: str, quote_currency: str) -> float:
        base, quote = base_currency.upper(), quote_currency.upper()
        if base == quote:
            return 1.0
        instant = utc_timestamp(timestamp)
        direct = self._asof((base, quote), instant)
        if direct is not None:
            return direct
        inverse = self._asof((quote, base), instant)
        if inverse is not None:
            return 1.0 / inverse
        raise MissingFXRate(f"no FX rate for {base}/{quote} at {instant}")

    def convert(
        self, amount: float, from_currency: str, to_currency: str, timestamp: object
    ) -> float:
        return amount * self.rate_at(timestamp, from_currency, to_currency)

    def _asof(self, key: Tuple[str, str], timestamp: pd.Timestamp) -> Optional[float]:
        values = self._rates.get(key, [])
        eligible = [rate for observed, rate in values if observed <= timestamp]
        return eligible[-1] if eligible else None


@dataclass
class Position:
    quantity: float = 0.0
    average_price: float = 0.0
    realized_pnl: float = 0.0


@dataclass(frozen=True)
class PortfolioSnapshot:
    timestamp: pd.Timestamp
    base_currency: str
    cash: Mapping[str, float]
    positions: Mapping[str, float]
    equity: float
    gross_exposure_base: float
    unrealized_pnl: float
    realized_pnl: float


class MultiCurrencyPortfolio:
    """Cash, positions, P&L, margin, and exposure across currencies and venues."""

    def __init__(
        self,
        registry: InstrumentRegistry,
        base_currency: str = "USD",
        initial_cash: Optional[Mapping[str, float]] = None,
        *,
        allow_borrowing: bool = False,
        max_gross_exposure: Optional[float] = None,
    ) -> None:
        self.registry = registry
        self.base_currency = base_currency.upper()
        self.cash: Dict[str, float] = {
            key.upper(): float(value) for key, value in (initial_cash or {}).items()
        }
        self.positions: Dict[str, Position] = {}
        self.allow_borrowing = allow_borrowing
        self.max_gross_exposure = max_gross_exposure
        self.snapshots: list[PortfolioSnapshot] = []

    def cash_balance(self, currency: str) -> float:
        return self.cash.get(currency.upper(), 0.0)

    def charge_financing(
        self, timestamp: object, fx_rates: FXRateBook, bps_per_day: float
    ) -> float:
        """Charge financing on borrowed cash balances and return base-currency cost."""
        if bps_per_day < 0:
            raise ValueError("bps_per_day cannot be negative")
        cost_base = 0.0
        for currency, balance in list(self.cash.items()):
            if balance >= 0 or bps_per_day == 0:
                continue
            cost = -balance * bps_per_day / 10_000
            self.cash[currency] -= cost
            cost_base += fx_rates.convert(cost, currency, self.base_currency, timestamp)
        return cost_base

    def apply_fill(self, fill: FillAccounting, timestamp: object) -> float:
        instrument = self.registry.instrument(fill.instrument_id)
        if fill.quantity <= 0 or fill.price <= 0:
            raise ValueError("fill quantity and price must be positive")
        if fill.side not in {"buy", "sell"}:
            raise ValueError("side must be buy or sell")
        signed_quantity = fill.quantity if fill.side == "buy" else -fill.quantity
        notional = fill.quantity * fill.price * instrument.contract_multiplier
        cash_delta = -notional - fill.fee if fill.side == "buy" else notional - fill.fee
        currency = fill.currency.upper()
        new_cash = self.cash_balance(currency) + cash_delta
        if not self.allow_borrowing and new_cash < -1e-9:
            raise ValueError(f"insufficient {currency} cash for fill")
        self.cash[currency] = new_cash
        position = self.positions.setdefault(fill.instrument_id, Position())
        if position.quantity == 0 or position.quantity * signed_quantity > 0:
            total = abs(position.quantity) + abs(signed_quantity)
            position.average_price = (
                abs(position.quantity) * position.average_price + abs(signed_quantity) * fill.price
            ) / total
        else:
            closing_quantity = min(abs(position.quantity), abs(signed_quantity))
            direction = 1 if position.quantity > 0 else -1
            position.realized_pnl += (
                (fill.price - position.average_price) * closing_quantity * direction
            )
            remaining = position.quantity + signed_quantity
            if remaining == 0:
                position.average_price = 0.0
            elif position.quantity * remaining < 0:
                position.average_price = fill.price
        position.quantity += signed_quantity
        return cash_delta

    def mark_to_market(
        self,
        timestamp: object,
        quotes: Mapping[str, QuoteEvent],
        fx_rates: FXRateBook,
    ) -> PortfolioSnapshot:
        instant = utc_timestamp(timestamp)
        equity = 0.0
        for currency, balance in self.cash.items():
            equity += fx_rates.convert(balance, currency, self.base_currency, instant)
        unrealized = 0.0
        gross_exposure = 0.0
        position_values: Dict[str, float] = {}
        for instrument_id, position in self.positions.items():
            quote = quotes.get(instrument_id)
            if quote is None or quote.mid is None:
                continue
            instrument = self.registry.instrument(instrument_id)
            value = position.quantity * quote.mid * instrument.contract_multiplier
            position_values[instrument_id] = position.quantity
            equity += fx_rates.convert(value, instrument.currency, self.base_currency, instant)
            gross_exposure += abs(
                fx_rates.convert(value, instrument.currency, self.base_currency, instant)
            )
            unrealized += fx_rates.convert(
                (quote.mid - position.average_price)
                * position.quantity
                * instrument.contract_multiplier,
                instrument.currency,
                self.base_currency,
                instant,
            )
        realized = sum(
            fx_rates.convert(
                position.realized_pnl,
                self.registry.instrument(instrument_id).currency,
                self.base_currency,
                instant,
            )
            for instrument_id, position in self.positions.items()
        )
        snapshot = PortfolioSnapshot(
            timestamp=instant,
            base_currency=self.base_currency,
            cash=dict(self.cash),
            positions=position_values,
            equity=equity,
            gross_exposure_base=gross_exposure,
            unrealized_pnl=unrealized,
            realized_pnl=realized,
        )
        self.snapshots.append(snapshot)
        return snapshot

    def gross_exposure(
        self, timestamp: object, quotes: Mapping[str, QuoteEvent], fx_rates: FXRateBook
    ) -> float:
        instant = utc_timestamp(timestamp)
        total = 0.0
        for instrument_id, position in self.positions.items():
            quote = quotes.get(instrument_id)
            if quote is None or quote.mid is None:
                continue
            instrument = self.registry.instrument(instrument_id)
            total += abs(
                fx_rates.convert(
                    position.quantity * quote.mid * instrument.contract_multiplier,
                    instrument.currency,
                    self.base_currency,
                    instant,
                )
            )
        return total
