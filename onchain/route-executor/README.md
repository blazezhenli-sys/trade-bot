# Dynamic route executor

This Solana program executes a sequence of exact-in pool swaps through CPI in one
transaction. After each swap it reads the output token account's balance increase
and patches that amount into the next pool instruction.

Version 2 supports Raydium AMM v4 `swapBaseIn`, Raydium CP-Swap
`swap_base_input`, Meteora DAMM v2 `swap2`, and PumpSwap V2 exact-quote buys and
sells, for two to four legs. It checks that each leg uses the same signer and
that each input account is the preceding leg's output account. It logs each
completed leg's actual input and output. When a route-level final-output floor
is supplied, the executor checks it after the last pool CPI and returns an error
if the actual output is too low; Solana then rolls back the full transaction.
It also accepts Pump.fun bonding-curve V3 `buy_exact_quote_in_v3` and `sell_v3`
instructions for token-paired curves. SOL-paired Pump.fun curves are not
supported by this token-account router because those instructions exchange
native lamports rather than the user's WSOL token-account balance.
The transaction builder also idempotently creates PumpSwap's buyback-recipient
ATA for the pool's quote mint when needed; the wallet pays its rent if that
account does not already exist.

Build and deploy the program to the same cluster used by the dashboard:

```bash
cargo build-sbf --manifest-path onchain/route-executor/Cargo.toml
solana program deploy onchain/route-executor/target/deploy/route_executor.so \
  --url devnet \
  --program-id onchain/route-executor/target/deploy/route_executor-keypair.json
```

When upgrading a deployed program, the CLI signer must be its upgrade authority.
Keep the same program ID and set `SOLANA_DEVNET_ROUTE_EXECUTOR_PROGRAM_ID` to
that ID in the dashboard environment. The executor and the dashboard RPC must
use the same cluster. The dashboard uses the executor for supported multi-leg
simulations; manual Devnet submission is available through
`scripts/execute_devnet_route.py`.
