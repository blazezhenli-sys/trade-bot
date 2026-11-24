# Quant Research

Quant Research is a small, reproducible Python platform for researching market inefficiencies. The research engine still contains the original stock/ETF experiments, but the beginner dashboard is currently focused on crypto market data while the crypto workflow is developed.

This project is research-only. It has no live trading, broker, order-routing, or account integration.

## Quick start

Install [uv](https://docs.astral.sh/uv/), create the locked environment, and run the tests:

```bash
uv sync --extra dev
uv run pytest
```

Run a real-data backtest. yfinance downloads adjusted daily history and the default CSV cache makes repeated runs inspectable and reproducible:

```bash
uv run quant-research backtest \
  --strategy mean-reversion --symbols SPY \
  --start 2010-01-01 --end 2024-01-01 \
  --lookback 20 --entry-z 2 --exit-z 0.5

uv run quant-research backtest \
  --strategy pairs --symbols SPY,QQQ \
  --start 2010-01-01 --end 2024-01-01 \
  --lookback 60 --entry-z 2 --exit-z 0.5
```

## Beginner dashboard

If you prefer buttons and charts, start the local dashboard:

```bash
redis-cli ping  # should print PONG
uv run crypto-dashboard
```

Open `http://localhost:8501`. The dashboard is currently DEX-focused: centralized market discovery, CEX WebSocket shards, CEX quote publishing, Redis quote reads/writes, and exchange historical-price requests are disabled by default. Set `CENTRALIZED_MARKETS_ENABLED=1` to re-enable that older centralized workflow. When enabled, Redis stores the latest normalized quote snapshot so exchange workers and browser API processes can share state; set `REDIS_URL` if Redis is not on the local default. The DEX view discovers broad Solana pool coverage through free public market data and reports on-chain program-subscription coverage separately. It has no demo data, CSV upload, trading, or brokerage integration. The older Streamlit dashboard remains available for compatibility, but the browser dashboard is now the recommended interface.

Compare strategies and run rolling out-of-sample parameter selection:

```bash
uv run quant-research compare --symbols SPY \
  --strategies mean-reversion,buy-and-hold --start 2010-01-01

uv run quant-research walk-forward --symbols SPY \
  --start 2005-01-01 --train-bars 504 --test-bars 126 \
  --lookbacks 10,20,40
```

The same workflows are available as executable examples in `examples/`. Use `download` to save an explicit input file for offline inspection:

```bash
uv run quant-research download SPY,QQQ --start 2010-01-01 --output data/prices.csv
```

## Design and correctness

- `MarketDataProvider` owns yfinance access and normalizes dates and close columns. Strategies consume an in-memory DataFrame, so a saved input can be replayed without network access.
- `ETFMeanReversion` computes a rolling close z-score and `StatisticalPairsTrading` computes a rolling log-price hedge ratio and spread z-score. Both use stateful positions, not a look-ahead-prone “signal equals position” shortcut.
- Every strategy shifts its target allocation by one bar. A close observed at bar *t* can therefore only affect an order at bar *t+1*.
- `BacktestEngine` sends target percentages to vectorbt and applies proportional fees and slippage. The benchmark is an equal-weight buy-and-hold curve, not a daily rebalanced portfolio.
- `calculate_metrics` reports total return, CAGR, annualized Sharpe, annualized volatility, maximum drawdown, and observation count.
- `walk_forward` selects parameters only on a past training window, then evaluates once on the next test window. Optional warmup bars provide rolling-indicator context without using test observations for selection.

The defaults are deliberately modest. They are examples for research, not investment advice or evidence of a tradable edge. Results depend on adjusted-price conventions, data revisions, costs, parameter choices, and the chosen sample.

## Cross-market event-driven research

The cross-market layer is foundational and independent of the vectorbt daily-bar convenience path:

- `models.py` contains venues, exchange sessions, instruments, contract metadata, and explicit economic relations such as ADR conversion ratios.
- `market_data.py` defines normalized long-format data, provider adapters, UTC timestamps, quality reports, and Parquet storage with provenance sidecars. `YFinanceAdapter` is only one adapter; CSV and Parquet adapters are also available.
- `events.py`, `execution.py`, and `simulation.py` provide one global event clock. Existing quotes are processed before a strategy can react to the current event, and latency prevents same-event look-ahead.
- `accounting.py` tracks cash by currency, positions, realized/unrealized P&L, historical FX conversion, financing hooks, and exposure.
- `arbitrage.py` separates theoretical, potentially executable, and realized opportunities. A discrepancy is not reported as realized until simulated orders fill.
- `analytics.py` reports win rate, average profit, profit factor, fill rate, failed legs, unhedged exposure, opportunity frequency, and return on deployed capital.

Collect normalized exploratory data with explicit instrument metadata:

```bash
uv run quant-research collect SPY,QQQ \
  --venue NYSE --start 2015-01-01 --end 2024-01-01 \
  --output data/spy-qqq.parquet
uv run quant-research inspect-data data/spy-qqq.parquet
```

Inspect a quote-event dataset without conflating theoretical and executable opportunities. The browser dashboard reads public exchange quotes through CCXT; the unified interface exposes best bid, best ask, and available size without requiring trading credentials. CCXT documents `fetch_order_book` as the public L2 order-book method. [CCXT Manual](https://github.com/ccxt/ccxt/wiki/Manual)

```bash
uv run quant-research inspect-opportunities examples/synthetic_quotes.csv \
  --source CHEAP --target RICH
uv run python examples/cross_exchange_arbitrage.py
```

For crypto, start the browser dashboard and choose **Live opportunities** or **Historical prices**. Live opportunities compare each coin against its current best sell market using executable best ask/bid prices and each exchange's public default spot taker fee. Historical prices come from exchange OHLCV candles and show closing price over time. Historical candles are not historical bid/ask quotes and do not prove executable arbitrage.

The live market selector includes Binance, Kraken, OKX, Coinbase, Bybit, Bitfinex, KuCoin, CoinEx, MEXC, LBank, BitMart, XT.COM, Bitget, and Phemex when their public APIs are reachable. The live comparison chart updates in the browser from the local WebSocket feed; the surrounding tables refresh separately. AscendEX is intentionally not listed because AscendEX announced that it ceased operations on July 1, 2026.

### Solana DEX market visibility


Pool fees are displayed only when GeckoTerminal reports them or a supported protocol source resolves them. Raydium CPMM fees are looked up by the displayed pool address through Raydium API v3; PumpSwap fees are decoded from its GlobalConfig account; Meteora DBC fees use the pool's PoolConfig schedule and live volatility state. Unsupported DEX fee layouts and failed lookups remain unknown, and the dashboard shows overall and per-DEX fee coverage alongside lookup errors. Set `SOLANA_RPC_HTTP` to a Solana mainnet HTTP RPC endpoint if the default public RPC cannot return protocol accounts; restart the dashboard after changing it.

Meteora DLMM exact-input route quotes use the pinned official Rust `commons` SDK bridge. Build it before starting the dashboard with `cargo build --release --manifest-path native/dlmm-quote/Cargo.toml`. If the bridge is not built or required pair, bitmap, bin-array, mint, or epoch state is missing, the gross discrepancy remains visible and all-in sizing is unavailable.

DEX prices remain indicative pool observations for market visibility and discrepancy comparisons. The opportunities panel separately ranks positive exact-input USDC round trips over fresh Raydium CPMM and PumpSwap CPMM reserve state, at 10, 100, and 1,000 USDC, with at most four pool legs. It includes pool fees, classic SPL token transfer fees (zero), and reserve-based price impact; pools with unknown fees, unsupported token programs, or stale/incomplete reserve state are omitted. Solana network and priority fees are excluded, and the panel does not build or submit transactions. Tokens appearing on either side of at least two active pools remain visible; a pool is considered active only when it reports positive USD liquidity. Each pool can therefore appear under both its base and quote token cards, with the appropriate side price. Single-pool discoveries remain in the internal catalog so a later second pool can make the token eligible. No wallet, paid provider, or execution configuration is required. `SOLANA_DEX_ONCHAIN=0` disables the WebSocket coverage watcher while retaining public API market visibility; `SOLANA_DEX_MAX_MONITORED_POOLS`, `SOLANA_DEX_MAX_ACCOUNT_SUBSCRIPTIONS`, `SOLANA_DEX_DISCOVERY_PAGES`, `SOLANA_DEX_SCREENER_PROFILE_LIMIT`, `SOLANA_DEX_API_MIN_REQUEST_SECONDS`, `SOLANA_DEX_REFRESH_SECONDS`, and `SOLANA_DEX_DISCOVERY_SECONDS` control the free-infrastructure coverage tradeoff. Account subscriptions are bounded and paced because public RPC endpoints can reject bursts even when the final subscription count is modest.

The synthetic example is explicitly labeled and demonstrates a partial, non-atomic fill. Real yfinance exploratory bars generally do not contain contemporaneous bid/ask depth, exchange latency, borrow availability, or synchronized foreign-market quotes; they are therefore suitable for price research but not reliable proof of executable arbitrage.

## Adding a strategy

Implement the `Strategy` protocol in `quant_research.signals`: expose a `name` and a `generate(prices)` method returning `SignalSet(target_weights=...)`. Keep weights aligned to the input index and shift decisions to the next execution bar. The existing engine, metrics, benchmark, CLI pattern, and walk-forward evaluator can then be reused.

## Development

```bash
uv run pytest --cov=quant_research
uv run ruff check .
```

