# Crypto Market Explorer

Crypto market research dashboard and Solana DEX tools.

Install [uv](https://docs.astral.sh/uv/) and create the environment with `uv sync --extra dev`.

## Beginner dashboard

Start the Python API backend and Node frontend in separate terminals:

```bash
FRONTEND_ORIGINS=http://localhost:5173 uv run dex-api
npm --prefix frontend start
```

Open `http://localhost:5173`. The Python service provides the dashboard API and WebSocket only; it does not serve frontend pages. The dashboard listens only to account updates for pools already in the persisted local catalog. It subscribes to each known pool account to load its current state, then follows related accounts used by the supported decoders. Run `uv run pool-finder` to discover pools for `CHAIN_PROVIDER` (Solana by default, or Base). Solana performs a batched `getProgramAccounts` scan, validates pools, updates its catalog, writes the matching rooted route plan to `pool_graph.json` beside the catalog, and exits. The dashboard reads that saved plan when its catalog fingerprint and route settings match, avoiding a second route search at startup. Base uses `BASE_EVM_RPC_URL` to scan configured factory logs, upserts discovered pools into `data/base_evm_catalog.sqlite3`, and prints a JSON summary. The dashboard reads the same catalog. Use `uv run pool-finder --chain base` to select Base explicitly. Set `BASE_EVM_CATALOG_PATH` in both processes to move the Base catalog; the default path is anchored to the repository, so launching either process from another working directory still uses the same database. The listener allocates account subscriptions only to active Solana pools that participate in circular routes.

For a minimal WebSocket diagnostic page, open `http://localhost:5173/diagnostics.html`. It connects to the same `/ws/quotes` endpoint as the main dashboard and counts each received message frame.

The local catalog is persisted in `data/solana_dex_catalog.sqlite3`. Both processes use this path; set `SOLANA_DEX_CATALOG_PATH` in both environments to move it. Set `SOLANA_WS_URL` to select one WebSocket RPC endpoint, or `SOLANA_WS_URLS` to a comma-separated list; account shards are distributed across the listed endpoints. For example, use PublicNode, Helius (`wss://mainnet.helius-rpc.com/?api-key=...`) and Alchemy (`wss://solana-mainnet.streaming.alchemy.com/v2/...`). Keep provider keys in local environment configuration and do not commit them. Use `SOLANA_WS_PROVIDER_CONFIG` for per-host limits and enablement, for example `SOLANA_WS_PROVIDER_CONFIG={"solana.api.onfinality.io":{"enabled":true,"connections":1,"subscriptions_per_connection":80,"subscribe_delay":1.5},"api.helius.xyz":{"enabled":false}}`. Provider `enabled` defaults to `true`; setting it to `false` excludes that host from subscriptions. `connections` is the number of WebSocket connections; `subscriptions_per_connection` is the cap for each connection; `subscribe_delay` is the minimum gap between account subscription requests sent to that provider across all of its connections (0.5 seconds by default; override with `SOLANA_ACCOUNT_SUBSCRIBE_DELAY` or per-host config). Account addresses are assigned to shards in proportion to each connection’s configured subscription capacity, and route allocation uses those same per-shard limits. Helius connections reserve 50 slots below its 1,000-subscription cap and the planner may add connections when needed to keep the full feed set within that headroom. Unlisted hosts use the global shard, subscription, and delay settings. The listener uses 5 deterministic account shards with up to 80 targets each. Pool subscriptions are allocated to complete circular routes in the discovered mint-pool graph. Route ranking uses finder-observed program-account update frequency over the last 24 hours, reliable liquidity when available, and marginal account cost; shared accounts can serve multiple routes. Ten percent of each shard’s account capacity is reserved for exploration. Rankings refresh every 5 minutes, or at most once a minute after catalog growth. Update frequency is an activity proxy, not a transaction or trade count. Tune `SOLANA_ACCOUNT_SHARDS` and `SOLANA_ACCOUNT_SUBSCRIPTION_LIMIT` to change the shard limits.

### Devnet profile

Select Devnet for both the finder and dashboard with `SOLANA_CLUSTER=devnet`:

```bash
export SOLANA_CLUSTER=devnet
uv run solana-pool-finder
FRONTEND_ORIGINS=http://localhost:5173 uv run dex-api
npm --prefix frontend start
```

Devnet defaults to `https://api.devnet.solana.com` and `wss://api.devnet.solana.com`. It uses `data/solana_dex_catalog_devnet.sqlite3`; the finder checkpoint is stored beside that database. Mainnet remains the default and continues to use `data/solana_dex_catalog.sqlite3`. The dashboard health response includes the selected cluster and catalog path.

Export provider-neutral token labels with `uv run python scripts/export_token_map.py`. It follows `CHAIN_PROVIDER` (Solana by default); for Base, set `CHAIN_PROVIDER=base` and `BASE_EVM_RPC_URL`. The Base exporter reads ERC-20 `symbol()` and `name()` metadata and writes `data/base_token_map.json` by default. Solana behavior remains cluster-aware, using Token-2022 and Metaplex metadata on Devnet and Carbium/Jupiter on Mainnet. Pass `[catalog.sqlite3] [output.json]` to override paths. The old `scripts/export_solana_token_map.py` entry point remains available for existing workflows.

Devnet has cluster-scoped overrides: `SOLANA_DEVNET_HTTP_RPC_URL`, `SOLANA_DEVNET_WS_URL` or `SOLANA_DEVNET_WS_URLS`, `SOLANA_DEVNET_DEX_CATALOG_PATH`, `SOLANA_DEVNET_ROUTE_EXECUTOR_PROGRAM_ID`, and `SOLANA_DEVNET_POOL_MIN_QUOTE_RESERVE_SOL` (defaults to `0.1`; mainnet retains its `20` SOL default). The existing generic RPC, catalog, and route-executor variables remain the Mainnet settings, so a Mainnet `.env` does not silently redirect the Devnet process or mix the catalogs. The Devnet finder uses the Devnet indexes for Raydium pools, LaunchLab, and Meteora DAMM v2, then validates those addresses against Devnet RPC. Pump.fun and PumpSwap discovery are Mainnet-only; Pump.fun uses DexPaprika's paginated Pump.fun pool index to derive candidate bonding-curve addresses, which are then validated against Mainnet RPC. PumpSwap has no configured Devnet index and is discovered with a filtered RPC program scan. Pump.fun discovery checkpoints each page, including its cursor and curve-to-mint identities, so interrupted scans resume instead of restarting. Use `--full-rpc-scan` to scan all configured programs directly instead. Availability and pool coverage depend on which supported DEX programs and pools exist on that cluster.

For crypto, start the browser dashboard and choose **Live opportunities** or **Historical prices**. Live opportunities compare each coin against its current best sell market using executable best ask/bid prices and each exchange's public default spot taker fee. Historical prices come from exchange OHLCV candles and show closing price over time. Historical candles are not historical bid/ask quotes and do not prove executable arbitrage.

The live market selector includes Binance, Kraken, OKX, Coinbase, Bybit, Bitfinex, KuCoin, CoinEx, MEXC, LBank, BitMart, XT.COM, Bitget, and Phemex when their public APIs are reachable. The live comparison chart updates in the browser from the local WebSocket feed; the surrounding tables refresh separately.

### Solana DEX market visibility


Pool fees are shown when they can be decoded from subscribed on-chain account state; otherwise they remain unknown.

Meteora DLMM exact-input route quotes use the pinned official Rust `commons` SDK bridge. Build it before starting the dashboard with `cargo build --release --manifest-path native/dlmm-quote/Cargo.toml`. If the bridge is not built or required pair, bitmap, bin-array, mint, or epoch state is missing, the gross discrepancy remains visible and all-in sizing is unavailable.

DEX prices remain indicative pool observations for market visibility and discrepancy comparisons. The opportunities panel ranks exact-input wSOL round trips over fresh, supported pool state, using routes with at most four pool legs. Estimates include pool fees, classic SPL token transfer fees, reserve-based price impact, and estimated Solana network fees when available.

Route quote samples scale with the configured wallet's current wSOL token balance, matching `spl-token balance So11111111111111111111111111111111111111112`: 10%, 25%, 50%, and 95%. The balance-based route budget is capped by the active cluster's `*_AUTO_MAX_INPUT_SOL` setting, so sizing and optimization use the lower of wallet balance and configured maximum; optimization can search up to that full cap. The dashboard sums the wallet's token accounts for that mint and refreshes the balance every 30 seconds; route sizing is recalculated when it changes. Pool depth may lower the quoteable maximum.

Auto-execution history reconciles stored signatures with finalized transactions from the selected cluster's RPC. RPC transaction metadata supplies actual fees and wallet wSOL balance changes; those values take precedence over estimates in performance totals. Attempts that never produced a chain signature remain in the local ledger. Mainnet and Devnet execution ledgers are kept separate.

The dashboard continues to simulate routes without signing on Mainnet by default. Automatic execution is opt-in on either cluster and requires the matching cluster route-executor program ID. Devnet uses `SOLANA_DEVNET_AUTO_*` settings; Mainnet uses separate `SOLANA_MAINNET_AUTO_*` settings and is disabled unless `SOLANA_MAINNET_AUTO_EXECUTE=1` is explicitly set. Both profiles default to a minimum estimated net profit of 2× estimated network fees (`*_AUTO_MIN_NET_PROFIT_FEE_MULTIPLE`), a 60-second minimum interval, five-minute route cooldown, and a 0.01 SOL ATA rent cap. Auto-execution uses the configured net-profit floor as its final output guard and does not apply per-swap slippage limits. The maximum input defaults to 1 SOL on Devnet and 0.01 SOL on Mainnet; configure the cluster-specific `*_AUTO_MAX_INPUT_SOL` to change it. Auto-execution requires a positive cached priority-fee sample no older than the network-fee cache lifetime (4 hours by default; configure `SOLANA_NETWORK_FEE_CACHE_SECONDS` to change it). Missing, zero, or stale priority-fee data causes the trade to be skipped. Mainnet fee lookups use the configured HTTP RPC and PublicNode by default, with deterministic route-account distribution and no minimum interval between requests by default. Override endpoints with `SOLANA_MAINNET_PRIORITY_FEE_RPC_URLS` (comma-separated), or set `SOLANA_PRIORITY_FEE_RPC_MIN_INTERVAL_SECONDS` to pace requests. Route recalculation debounce defaults to 0 seconds; set `SOLANA_ROUTE_RECOMPUTE_DEBOUNCE_SECONDS` to briefly batch pool updates. Attempts persist to a cluster-specific SQLite ledger, configurable with `SOLANA_MAINNET_AUTO_EXECUTION_LEDGER_PATH` or `SOLANA_DEVNET_AUTO_EXECUTION_LEDGER_PATH`. Mainnet signing can use `SOLANA_MAINNET_SIGNER_KEYPAIR`; keep this key separate and tightly funded. `GET /api/dex/auto-execution` shows enablement, limits, recent signatures, route-scan counts, and the last route-update event. This is experimental execution software: estimated profit is not guaranteed, and the per-trade cap is not a daily loss limit. Do not enable Mainnet automation until the executor is deployed and audited on Mainnet, the signer is isolated, and operational monitoring and independent spend/loss controls are in place. The dashboard loads the cluster-specific SQLite catalog at startup and processes WebSocket pool updates for pools currently in that catalog. Set `SOLANA_DEX_ONCHAIN=0` to stop program WebSocket updates.

For multi-leg simulation with the actual output of each swap passed into the next, build and deploy the experimental on-chain route executor in `onchain/route-executor`:

```bash
cargo build-sbf --manifest-path onchain/route-executor/Cargo.toml
solana program deploy onchain/route-executor/target/deploy/route_executor.so \
  --url localhost \
  --program-id onchain/route-executor/target/deploy/route_executor-keypair.json
```

Run a local validator before the deploy command, then set the cluster-specific route-executor program ID to the ID printed by `solana program deploy`. The program ID and RPC used for simulation must be on the same cluster. Version 2 supports Raydium AMM v4, Raydium CP-Swap, Meteora DAMM v2, and PumpSwap V2 legs, up to four swaps. When the variable is unset, the simulator keeps using direct pool instructions; when it is set, unsupported multi-leg pools are rejected. The executor CPI calls the pool programs in one transaction, forwards each leg's actual output to the next, and logs completed leg amounts. See [onchain/route-executor](onchain/route-executor/README.md) for build and upgrade details.

## Development

```bash
uv run pytest --cov=quant_research
uv run ruff check .
```

