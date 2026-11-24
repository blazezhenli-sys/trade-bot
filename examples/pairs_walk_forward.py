"""Run a two-ETF pairs backtest and inspect walk-forward folds."""

from quant_research.backtest import BacktestEngine
from quant_research.data import MarketDataProvider, close_prices
from quant_research.strategies import StatisticalPairsTrading
from quant_research.walk_forward import walk_forward

prices = close_prices(MarketDataProvider().fetch(["SPY", "QQQ"], "2010-01-01", "2024-01-01"))
engine = BacktestEngine()
result = engine.run(prices, StatisticalPairsTrading(lookback=60, entry_z=2.0, exit_z=0.5))
print(result.summary())

validation = walk_forward(
    prices,
    StatisticalPairsTrading,
    {"lookback": [40, 60, 90], "entry_z": [1.5, 2.0]},
    engine=engine,
    train_bars=504,
    test_bars=126,
    warmup_bars=90,
)
for fold in validation.folds:
    print(fold.test_start.date(), fold.test_end.date(), dict(fold.parameters), fold.result.metrics)
