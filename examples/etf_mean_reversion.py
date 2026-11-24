"""Run ETF mean reversion on adjusted SPY history.

Run with: uv run python examples/etf_mean_reversion.py
"""

from quant_research.backtest import BacktestEngine
from quant_research.data import MarketDataProvider, close_prices
from quant_research.strategies import ETFMeanReversion

prices = close_prices(MarketDataProvider().fetch("SPY", "2010-01-01", "2024-01-01"))
result = BacktestEngine().run(prices, ETFMeanReversion(lookback=20, entry_z=2.0, exit_z=0.5))
print(result.summary())
