# Crypto Market Explorer

Crypto market research dashboard and Solana DEX tools.

Install [uv](https://docs.astral.sh/uv/) and create the environment with `uv sync --extra dev`.

## Beginner dashboard

If you prefer buttons and charts, start the local dashboard:

```bash
uv run crypto-dashboard
```

Open `http://localhost:8501`. The dashboard listens only to account updates for pools already in the persisted local catalog. It subscribes to each known pool account to load its current state, then follows related accounts used by the supported decoders. Run `uv run pool-finder` to discover pools for `CHAIN_PROVIDER` (Solana by default, or Base). Solana performs a batched `getProgramAccounts` scan, validates pools, updates its catalog, and exits. Base uses `BASE_EVM_RPC_URL` to scan configured factory logs, upserts discovered pools into `data/base_evm_catalog.sqlite3`, and prints a JSON summary. The dashboard reads the same catalog. Use `uv run pool-finder --chain base` to select Base explicitly. Set `BASE_EVM_CATALOG_PATH` in both processes to move the Base catalog; the default path is anchored to the repository, so launching either process from another working directory still uses the same database. The listener allocates account subscriptions only to active Solana pools that participate in circular routes.

For a minimal WebSocket diagnostic page, open `http://localhost:8501/diagnostics`. It connects to the same `/ws/quotes` endpoint as the main dashboard and counts each received message frame.

The local catalog is persisted in `data/solana_dex_catalog.sqlite3`. Both processes use this path; set `SOLANA_DEX_CATALOG_PATH` in both environments to move it. Set `SOLANA_WS_URL` to select one WebSocket RPC endpoint, or `SOLANA_WS_URLS` to a comma-separated list; account shards are distributed across the listed endpoints. For example, use PublicNode, Helius (`wss://mainnet.helius-rpc.com/?api-key=...`) and Alchemy (`wss://solana-mainnet.streaming.alchemy.com/v2/...`). Keep provider keys in local environment configuration and do not commit them. Use `SOLANA_WS_PROVIDER_CONFIG` for per-host limits, for example `SOLANA_WS_PROVIDER_CONFIG={"solana.api.onfinality.io":{"connections":1,"subscriptions_per_connection":80,"subscribe_delay":1.5}}`. `connections` is the number of WebSocket connections; `subscriptions_per_connection` is the cap for each connection; `subscribe_delay` is the minimum gap between account subscription requests sent to that provider across all of its connections. Account addresses are assigned to shards in proportion to each connection’s configured subscription capacity, and route allocation uses those same per-shard limits. Unlisted hosts use the global shard, subscription, and delay settings. The listener uses 5 deterministic account shards with up to 80 targets each. Pool subscriptions are allocated to complete circular routes in the discovered mint-pool graph. Route ranking uses finder-observed program-account update frequency over the last 24 hours, reliable liquidity when available, and marginal account cost; shared accounts can serve multiple routes. Ten percent of each shard’s account capacity is reserved for exploration. Rankings refresh every 5 minutes, or at most once a minute after catalog growth. Update frequency is an activity proxy, not a transaction or trade count. Tune `SOLANA_ACCOUNT_SHARDS` and `SOLANA_ACCOUNT_SUBSCRIPTION_LIMIT` to change the shard limits.

### Devnet profile

Select Devnet for both the finder and dashboard with `SOLANA_CLUSTER=devnet`:

```bash
export SOLANA_CLUSTER=devnet
uv run solana-pool-finder
uv run crypto-dashboard
```

Devnet defaults to `https://api.devnet.solana.com` and `wss://api.devnet.solana.com`. It uses `data/solana_dex_catalog_devnet.sqlite3`; the finder checkpoint is stored beside that database. Mainnet remains the default and continues to use `data/solana_dex_catalog.sqlite3`. The dashboard health response includes the selected cluster and catalog path.

Export token labels for the selected cluster with `SOLANA_CLUSTER=devnet uv run python scripts/export_solana_token_map.py`. The exporter selects the Devnet catalog and writes `data/solana_token_map_devnet.json` by default. On Devnet it reads Token-2022 and Metaplex metadata from the selected cluster's RPC; Mainnet continues to use Carbium and Jupiter. Devnet mints without on-chain token metadata remain unlabeled rather than being guessed from Mainnet token registries. Pass `[catalog.sqlite3] [output.json]` to override the paths.

Devnet has cluster-scoped overrides: `SOLANA_DEVNET_HTTP_RPC_URL`, `SOLANA_DEVNET_WS_URL` or `SOLANA_DEVNET_WS_URLS`, `SOLANA_DEVNET_DEX_CATALOG_PATH`, `SOLANA_DEVNET_ROUTE_EXECUTOR_PROGRAM_ID`, and `SOLANA_DEVNET_POOL_MIN_QUOTE_RESERVE_SOL` (defaults to `0.1`; mainnet retains its `20` SOL default). The existing generic RPC, catalog, and route-executor variables remain the Mainnet settings, so a Mainnet `.env` does not silently redirect the Devnet process or mix the catalogs. The Devnet finder uses the Devnet indexes for Raydium pools, LaunchLab, and Meteora DAMM v2, then validates those addresses against Devnet RPC. PumpSwap has no configured Devnet index and is discovered with a filtered RPC program scan. Use `--full-rpc-scan` to scan all configured programs directly instead. Availability and pool coverage depend on which supported DEX programs and pools exist on that cluster.

For crypto, start the browser dashboard and choose **Live opportunities** or **Historical prices**. Live opportunities compare each coin against its current best sell market using executable best ask/bid prices and each exchange's public default spot taker fee. Historical prices come from exchange OHLCV candles and show closing price over time. Historical candles are not historical bid/ask quotes and do not prove executable arbitrage.

The live market selector includes Binance, Kraken, OKX, Coinbase, Bybit, Bitfinex, KuCoin, CoinEx, MEXC, LBank, BitMart, XT.COM, Bitget, and Phemex when their public APIs are reachable. The live comparison chart updates in the browser from the local WebSocket feed; the surrounding tables refresh separately.

### Solana DEX market visibility


Pool fees are shown when they can be decoded from subscribed on-chain account state; otherwise they remain unknown.

Meteora DLMM exact-input route quotes use the pinned official Rust `commons` SDK bridge. Build it before starting the dashboard with `cargo build --release --manifest-path native/dlmm-quote/Cargo.toml`. If the bridge is not built or required pair, bitmap, bin-array, mint, or epoch state is missing, the gross discrepancy remains visible and all-in sizing is unavailable.

DEX prices remain indicative pool observations for market visibility and discrepancy comparisons. The opportunities panel ranks exact-input wSOL round trips over fresh, supported pool state, using routes with at most four pool legs. Estimates include pool fees, classic SPL token transfer fees, reserve-based price impact, and estimated Solana network fees when available.

Route quote samples scale with the configured wallet's current wSOL token balance, matching `spl-token balance So11111111111111111111111111111111111111112`: 10%, 25%, 50%, and 95%. The dashboard sums the wallet's token accounts for that mint and refreshes the balance every 30 seconds; route sizing is recalculated when it changes. Pool depth may lower the quoteable maximum. Devnet automatic execution has its own configured per-trade and rolling-volume limits, which continue to cap submitted trades.

Auto-execution history reconciles stored signatures with finalized transactions from the selected cluster's RPC. RPC transaction metadata supplies actual fees and wallet wSOL balance changes; those values take precedence over estimates in performance totals. Attempts that never produced a chain signature remain in the local ledger. Mainnet and Devnet execution ledgers are kept separate.

The dashboard continues to simulate routes without signing on Mainnet. On Devnet, automatic execution is enabled when `SOLANA_DEVNET_ROUTE_EXECUTOR_PROGRAM_ID` is configured; set `SOLANA_DEVNET_AUTO_EXECUTE=0` to disable it. The worker scans both the initial dashboard snapshot and live route updates, then submits current wSOL cycles through executor-supported pools and classic SPL Token mints. If a required associated token account is missing, it can create it as part of the swap, subject to rent limits; the final on-chain minimum output covers input, the estimated network fee, account rent, and minimum profit. It defaults to at least 0.0005 SOL estimated net profit, a 60-second global interval, a five-minute per-route cooldown, a 90-second maximum quote age, 0.01 SOL ATA rent per trade, and 50 bps slippage. Attempts and rent reservations persist in `data/solana_devnet_auto_executions.sqlite3`; set `SOLANA_DEVNET_AUTO_EXECUTION_LEDGER_PATH` to move that ledger. Tune limits with `SOLANA_DEVNET_AUTO_MIN_NET_PROFIT_SOL`, `SOLANA_DEVNET_AUTO_MIN_INTERVAL_SECONDS`, `SOLANA_DEVNET_AUTO_ROUTE_COOLDOWN_SECONDS`, `SOLANA_DEVNET_AUTO_MAX_QUOTE_AGE_SECONDS`, `SOLANA_DEVNET_AUTO_MAX_ATA_RENT_PER_TRADE_SOL`, and `SOLANA_DEVNET_AUTO_SLIPPAGE_BPS`. Logs summarize Devnet route discovery and the best current candidate. `GET /api/dex/auto-execution` shows enablement, limits, recent signatures, route-scan counts, and the last route-update event. To submit one manual Devnet trade instead, use `scripts/execute_devnet_route.py`, which asks for a typed `SEND` confirmation. Estimates do not guarantee executable profit. The dashboard loads the cluster-specific SQLite catalog at startup and processes WebSocket pool updates for pools currently in that catalog. Set `SOLANA_DEX_ONCHAIN=0` to stop program WebSocket updates.

For multi-leg simulation with the actual output of each swap passed into the next, build and deploy the experimental on-chain route executor in `onchain/route-executor`:

```bash
cargo build-sbf --manifest-path onchain/route-executor/Cargo.toml
solana program deploy onchain/route-executor/target/deploy/route_executor.so \
  --url localhost \
  --program-id onchain/route-executor/target/deploy/route_executor-keypair.json
```

Run a local validator before the deploy command, then set the cluster-specific route-executor program ID to the ID printed by `solana program deploy`. The program ID and RPC used for simulation must be on the same cluster. Version 1 supports Raydium AMM v4, Raydium CP-Swap, Meteora DAMM v2, and PumpSwap V2 legs, up to four swaps. When the variable is unset, the simulator keeps using direct pool instructions; when it is set, unsupported multi-leg pools are rejected. The executor CPI calls the pool programs in one transaction and forwards the token balance increase from each leg to the next. See [onchain/route-executor](onchain/route-executor/README.md) for build and upgrade details.

## Development

```bash
uv run pytest --cov=quant_research
uv run ruff check .
```

