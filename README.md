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
uv run crypto-dashboard
```

Open `http://localhost:8501`. The dashboard listens only to account updates for pools already in the persisted local catalog. It subscribes to each known pool account to load its current state, then follows related accounts used by the supported decoders. Run the separate finder in another terminal with `uv run solana-pool-finder`; it listens to DEX program notifications and writes newly decoded pool identities into the same catalog. The listener builds a mint-pool multigraph from those discoveries and allocates account subscriptions only to pools that participate in circular routes. The older Streamlit dashboard remains available for compatibility, but the browser dashboard is now the recommended interface.

For a minimal WebSocket diagnostic page, open `http://localhost:8501/diagnostics`. It connects to the same `/ws/quotes` endpoint as the main dashboard and counts each received message frame.

The local catalog is persisted in `data/solana_dex_catalog.sqlite3`. Both processes use this path; set `SOLANA_DEX_CATALOG_PATH` in both environments to move it. Set `SOLANA_WS_URL` to select one WebSocket RPC endpoint, or `SOLANA_WS_URLS` to a comma-separated list; account shards are distributed across the listed endpoints. For example, use PublicNode, Helius (`wss://mainnet.helius-rpc.com/?api-key=...`) and Alchemy (`wss://solana-mainnet.streaming.alchemy.com/v2/...`). Keep provider keys in local environment configuration and do not commit them. Use `SOLANA_WS_PROVIDER_CONFIG` for per-host limits, for example `SOLANA_WS_PROVIDER_CONFIG={"solana.api.onfinality.io":{"connections":1,"subscriptions_per_connection":80,"subscribe_delay":1.5}}`. `connections` is the number of WebSocket connections; `subscriptions_per_connection` is the cap for each connection; `subscribe_delay` is seconds between account subscription requests on each connection. Account addresses are assigned to shards in proportion to each connection’s configured subscription capacity, and route allocation uses those same per-shard limits. Unlisted hosts use the global shard, subscription, and delay settings. The listener uses 5 deterministic account shards with up to 80 targets each. Pool subscriptions are allocated to complete circular routes in the discovered mint-pool graph. Route ranking uses finder-observed program-account update frequency over the last 24 hours, reliable liquidity when available, and marginal account cost; shared accounts can serve multiple routes. Ten percent of each shard’s account capacity is reserved for exploration. Rankings refresh every 5 minutes, or at most once a minute after catalog growth. Update frequency is an activity proxy, not a transaction or trade count. Tune `SOLANA_ACCOUNT_SHARDS` and `SOLANA_ACCOUNT_SUBSCRIPTION_LIMIT` to change the shard limits.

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


Pool fees are shown when they can be decoded from subscribed on-chain account state; otherwise they remain unknown.

Meteora DLMM exact-input route quotes use the pinned official Rust `commons` SDK bridge. Build it before starting the dashboard with `cargo build --release --manifest-path native/dlmm-quote/Cargo.toml`. If the bridge is not built or required pair, bitmap, bin-array, mint, or epoch state is missing, the gross discrepancy remains visible and all-in sizing is unavailable.

DEX prices remain indicative pool observations for market visibility and discrepancy comparisons. The opportunities panel separately ranks positive exact-input USDC round trips over fresh Raydium CPMM and PumpSwap CPMM reserve state, at 10, 100, and 1,000 USDC, with at most four pool legs. It includes pool fees, classic SPL token transfer fees (zero), and reserve-based price impact; pools with unknown fees, unsupported token programs, or stale/incomplete reserve state are omitted. Solana network and priority fees are excluded, and the panel does not build or submit transactions. The dashboard loads the shared SQLite catalog at startup and processes WebSocket pool updates for pools currently in that catalog. Set `SOLANA_DEX_ONCHAIN=0` to stop program WebSocket updates.

The synthetic example is explicitly labeled and demonstrates a partial, non-atomic fill. Real yfinance exploratory bars generally do not contain contemporaneous bid/ask depth, exchange latency, borrow availability, or synchronized foreign-market quotes; they are therefore suitable for price research but not reliable proof of executable arbitrage.

## Adding a strategy

Implement the `Strategy` protocol in `quant_research.signals`: expose a `name` and a `generate(prices)` method returning `SignalSet(target_weights=...)`. Keep weights aligned to the input index and shift decisions to the next execution bar. The existing engine, metrics, benchmark, CLI pattern, and walk-forward evaluator can then be reused.

## Development

```bash
uv run pytest --cov=quant_research
uv run ruff check .
```

