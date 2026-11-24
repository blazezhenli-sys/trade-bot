"""Command-line interface for repeatable research runs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

import pandas as pd
import typer
from rich.console import Console
from rich.table import Table

from .arbitrage import CrossExchangeArbitrageStrategy, OpportunityCategory
from .backtest import BacktestConfig, BacktestEngine
from .data import MarketDataProvider, close_prices
from .events import QuoteEvent
from .market_data import (
    ParquetStore,
    YFinanceAdapter,
    validate_data_quality,
)
from .models import (
    AssetType,
    Instrument,
    InstrumentRegistry,
    InstrumentRelation,
    RelationType,
    Venue,
)
from .simulation import EventDrivenEngine
from .strategies import ETFMeanReversion, StatisticalPairsTrading
from .walk_forward import walk_forward

app = typer.Typer(add_completion=False, help="Discover and backtest market inefficiencies.")
console = Console()


def _prices(
    symbols: str, start: str, end: Optional[str], cache_dir: Optional[Path]
) -> pd.DataFrame:
    raw = MarketDataProvider(cache_dir).fetch(symbols, start, end)
    return close_prices(raw)


def _make_strategy(
    strategy: str,
    close: pd.DataFrame,
    lookback: int,
    entry_z: float,
    exit_z: float,
    position_size: float,
) -> object:
    normalized = strategy.lower().replace("_", "-")
    if normalized in {"mean-reversion", "etf-mean-reversion"}:
        if close.shape[1] != 1:
            raise typer.BadParameter("mean-reversion requires exactly one symbol")
        return ETFMeanReversion(lookback, entry_z, exit_z, position_size)
    if normalized in {"pairs", "statistical-pairs"}:
        if close.shape[1] != 2:
            raise typer.BadParameter("pairs requires exactly two symbols")
        return StatisticalPairsTrading(lookback, entry_z, exit_z, position_size)
    raise typer.BadParameter(f"unknown strategy: {strategy}")


def _engine(initial_cash: float, fees: float, slippage: float) -> BacktestEngine:
    return BacktestEngine(BacktestConfig(initial_cash=initial_cash, fees=fees, slippage=slippage))


@app.command()
def backtest(
    strategy: str = typer.Option("mean-reversion", help="mean-reversion or pairs"),
    symbols: str = typer.Option("SPY", help="Comma-separated ticker symbols"),
    start: str = typer.Option("2010-01-01", help="Inclusive YYYY-MM-DD start date"),
    end: Optional[str] = typer.Option(None, help="Exclusive YYYY-MM-DD end date"),
    lookback: int = typer.Option(20, min=2),
    entry_z: float = typer.Option(2.0),
    exit_z: float = typer.Option(0.5),
    position_size: float = typer.Option(1.0),
    initial_cash: float = typer.Option(100_000.0),
    fees: float = typer.Option(0.001, help="One-way proportional fee"),
    slippage: float = typer.Option(0.0005, help="One-way proportional slippage"),
    cache_dir: Optional[Path] = typer.Option(Path("data/cache"), help="CSV cache directory"),
) -> None:
    """Download data and run one backtest."""
    close = _prices(symbols, start, end, cache_dir)
    selected = _make_strategy(strategy, close, lookback, entry_z, exit_z, position_size)
    result = _engine(initial_cash, fees, slippage).run(close, selected)
    console.print_json(json.dumps(result.summary(), default=str))


@app.command()
def compare(
    symbols: str = typer.Option("SPY", help="Comma-separated ticker symbols"),
    strategies: str = typer.Option("mean-reversion", help="Comma-separated strategies"),
    start: str = typer.Option("2010-01-01"),
    end: Optional[str] = typer.Option(None),
    lookback: int = typer.Option(20, min=2),
    entry_z: float = typer.Option(2.0),
    exit_z: float = typer.Option(0.5),
    position_size: float = typer.Option(1.0),
    initial_cash: float = typer.Option(100_000.0),
    fees: float = typer.Option(0.001),
    slippage: float = typer.Option(0.0005),
    cache_dir: Optional[Path] = typer.Option(Path("data/cache")),
) -> None:
    """Compare several strategies on the same downloaded price history."""
    close = _prices(symbols, start, end, cache_dir)
    engine = _engine(initial_cash, fees, slippage)
    table = Table("Strategy", "Total return", "CAGR", "Sharpe", "Max drawdown")
    for name in [item.strip() for item in strategies.split(",") if item.strip()]:
        if name.lower().replace("_", "-") in {"buy-and-hold", "benchmark"}:
            # Run any strategy to obtain the same benchmark configuration.
            benchmark_strategy = "mean-reversion" if close.shape[1] == 1 else "pairs"
            selected = _make_strategy(
                benchmark_strategy, close, lookback, entry_z, exit_z, position_size
            )
            result = engine.run(close, selected)
            metrics = result.benchmark_metrics
        else:
            selected = _make_strategy(name, close, lookback, entry_z, exit_z, position_size)
            metrics = engine.run(close, selected).metrics
        table.add_row(
            name,
            f"{metrics.total_return:.2%}",
            f"{metrics.cagr:.2%}",
            f"{metrics.sharpe_ratio:.2f}",
            f"{metrics.max_drawdown:.2%}",
        )
    console.print(table)


@app.command("walk-forward")
def walk_forward_command(
    strategy: str = typer.Option("mean-reversion"),
    symbols: str = typer.Option("SPY"),
    start: str = typer.Option("2005-01-01"),
    end: Optional[str] = typer.Option(None),
    train_bars: int = typer.Option(504, min=10),
    test_bars: int = typer.Option(126, min=2),
    lookbacks: str = typer.Option("10,20,40"),
    cache_dir: Optional[Path] = typer.Option(Path("data/cache")),
) -> None:
    """Select lookback on past data and report strictly out-of-sample folds."""
    close = _prices(symbols, start, end, cache_dir)
    if strategy.lower().replace("_", "-") not in {"mean-reversion", "etf-mean-reversion"}:
        raise typer.BadParameter("The CLI walk-forward example currently targets mean-reversion")
    values = [int(value.strip()) for value in lookbacks.split(",") if value.strip()]
    result = walk_forward(
        close,
        ETFMeanReversion,
        {"lookback": values},
        engine=BacktestEngine(),
        train_bars=train_bars,
        test_bars=test_bars,
        warmup_bars=max(values),
    )
    for number, fold in enumerate(result.folds, 1):
        console.print(
            f"fold {number}: train through {fold.train_end.date()}, "
            f"test {fold.test_start.date()}–{fold.test_end.date()}, "
            f"params={dict(fold.parameters)}, OOS Sharpe={fold.result.metrics.sharpe_ratio:.2f}"
        )


@app.command()
def download(
    symbols: str = typer.Argument(..., help="Comma-separated ticker symbols"),
    start: str = typer.Option("2010-01-01"),
    end: Optional[str] = typer.Option(None),
    output: Path = typer.Option(Path("data/prices.csv"), help="CSV output path"),
    cache_dir: Optional[Path] = typer.Option(Path("data/cache")),
) -> None:
    """Download adjusted historical bars for inspection or offline research."""
    raw = MarketDataProvider(cache_dir).fetch(symbols, start, end)
    output.parent.mkdir(parents=True, exist_ok=True)
    raw.to_csv(output)
    console.print(f"Wrote {len(raw):,} rows to {output}")


@app.command()
def collect(
    symbols: str = typer.Argument(..., help="Comma-separated symbols"),
    start: str = typer.Option("2010-01-01"),
    end: str = typer.Option(..., help="Exclusive YYYY-MM-DD end date"),
    venue: str = typer.Option("NYSE"),
    currency: str = typer.Option("USD"),
    asset_type: AssetType = typer.Option(AssetType.STOCK),
    output: Path = typer.Option(Path("data/market.parquet")),
) -> None:
    """Collect exploratory yfinance bars into normalized Parquet with provenance."""
    registry = InstrumentRegistry()
    registry.register_venue(Venue(venue, venue, "UTC", currency.upper()))
    instruments = [
        registry.register_instrument(
            Instrument(
                f"{venue}:{symbol.strip().upper()}",
                symbol.strip().upper(),
                venue,
                asset_type,
                currency.upper(),
            )
        )
        for symbol in symbols.split(",")
        if symbol.strip()
    ]
    dataset = YFinanceAdapter().fetch(instruments, start, end)
    ParquetStore().write(dataset, output)
    console.print(f"Wrote {len(dataset.frame):,} normalized rows to {output}")


@app.command("inspect-data")
def inspect_data(
    input_path: Path = typer.Argument(..., exists=True, help="Normalized CSV or Parquet file"),
    max_quote_age_seconds: Optional[float] = typer.Option(None),
) -> None:
    """Inspect coverage and quality without silently repairing bad market data."""
    if input_path.suffix.lower() == ".parquet":
        frame = ParquetStore().read(input_path).frame
    else:
        frame = pd.read_csv(input_path)
    report = validate_data_quality(
        frame,
        max_quote_age=pd.Timedelta(max_quote_age_seconds, unit="s")
        if max_quote_age_seconds is not None
        else None,
    )
    console.print_json(json.dumps(report.__dict__, default=str))


@app.command("inspect-opportunities")
def inspect_opportunities(
    input_path: Path = typer.Argument(..., exists=True, help="CSV quote events"),
    source: str = typer.Option(..., help="Source instrument id"),
    target: str = typer.Option(..., help="Target instrument id"),
    source_venue: str = typer.Option("SOURCE"),
    target_venue: str = typer.Option("TARGET"),
    currency: str = typer.Option("USD"),
    initial_cash: float = typer.Option(100_000.0),
) -> None:
    """Classify theoretical and executable discrepancies in a quote-event CSV."""
    frame = pd.read_csv(input_path)
    required = {"timestamp", "instrument_id", "bid", "ask", "bid_size", "ask_size"}
    missing = required - set(frame.columns)
    if missing:
        raise typer.BadParameter(f"quote CSV is missing columns: {sorted(missing)}")
    registry = InstrumentRegistry()
    registry.register_venue(Venue(source_venue, source_venue, "UTC", currency.upper()))
    registry.register_venue(Venue(target_venue, target_venue, "UTC", currency.upper()))
    registry.register_instrument(
        Instrument(source, source, source_venue, AssetType.STOCK, currency.upper())
    )
    registry.register_instrument(
        Instrument(target, target, target_venue, AssetType.STOCK, currency.upper())
    )
    registry.register_relation(
        InstrumentRelation("cli-relation", source, target, RelationType.EQUIVALENT)
    )
    events = [
        QuoteEvent(
            row.timestamp,
            row.instrument_id,
            bid=float(row.bid),
            ask=float(row.ask),
            bid_size=float(row.bid_size),
            ask_size=float(row.ask_size),
            currency=currency.upper(),
        )
        for row in frame.itertuples(index=False)
    ]
    result = EventDrivenEngine(registry, initial_cash=initial_cash).run(
        events, [CrossExchangeArbitrageStrategy(registry.relation("cli-relation"))]
    )
    console.print_json(
        json.dumps(
            {
                "opportunities": len(result.opportunities),
                "categories": {
                    category.value: sum(item.category == category for item in result.opportunities)
                    for category in OpportunityCategory
                },
                "fills": len(result.fills),
                "orders": len(result.orders),
            }
        )
    )


def main() -> None:
    app()
