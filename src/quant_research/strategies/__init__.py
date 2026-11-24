"""Built-in strategies."""

from .mean_reversion import ETFMeanReversion
from .pairs import StatisticalPairsTrading

__all__ = ["ETFMeanReversion", "StatisticalPairsTrading"]
