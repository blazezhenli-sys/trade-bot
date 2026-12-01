use anchor_lang::AccountDeserialize;
use anyhow::{anyhow, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use pump_rust_client::{
    sdk::PumpSdk,
    state::pump_amm::{GlobalConfig, Pool},
};
use serde::Deserialize;
use solana_sdk::pubkey::Pubkey;
use std::io::{self, Read};

#[derive(Deserialize)]
struct Input {
    pool_address: String,
    pool_data: String,
    global_config_data: String,
    user: String,
    token_in: String,
    base_token_program: String,
    quote_token_program: String,
    amount_in: u64,
    minimum_amount_out: u64,
}

fn key(value: &str) -> Result<Pubkey> {
    value
        .parse()
        .with_context(|| format!("invalid pubkey {value}"))
}

fn decode_account<T: AccountDeserialize>(encoded: &str, label: &str) -> Result<T> {
    let data = STANDARD
        .decode(encoded)
        .with_context(|| format!("invalid base64 {label}"))?;
    T::try_deserialize(&mut data.as_slice()).with_context(|| format!("decode {label}"))
}

fn run(input: Input) -> Result<serde_json::Value> {
    let pool_address = key(&input.pool_address)?;
    let user = key(&input.user)?;
    let token_in = key(&input.token_in)?;
    let pool: Pool = decode_account(&input.pool_data, "PumpSwap pool")?;
    let global: GlobalConfig = decode_account(&input.global_config_data, "PumpSwap global config")?;
    if pool.base_mint == pool.quote_mint {
        return Err(anyhow!("PumpSwap pool has identical base and quote mints"));
    }
    if input.amount_in == 0 || input.minimum_amount_out == 0 {
        return Err(anyhow!("swap amounts must be positive"));
    }
    let sdk = PumpSdk;
    let buyback = PumpSdk::buyback_fee_recipient_from_amm_global(&global)
        .ok_or_else(|| anyhow!("PumpSwap global config has no buyback fee recipient"))?;
    let base_program = key(&input.base_token_program)?;
    let quote_program = key(&input.quote_token_program)?;
    let instruction = if token_in == pool.base_mint {
        sdk.sell_amm_v2_instruction(
            &pool,
            base_program,
            quote_program,
            user,
            buyback,
            input.amount_in,
            input.minimum_amount_out,
        )
    } else if token_in == pool.quote_mint {
        sdk.buy_exact_quote_in_amm_v2_instruction(
            &pool,
            base_program,
            quote_program,
            user,
            buyback,
            input.amount_in,
            input.minimum_amount_out,
        )
    } else {
        return Err(anyhow!("input mint is not in the PumpSwap pool"));
    };
    let accounts: Vec<_> = instruction
        .accounts
        .iter()
        .map(|meta| {
            serde_json::json!({
                "pubkey": meta.pubkey.to_string(),
                "is_signer": meta.is_signer,
                "is_writable": meta.is_writable,
            })
        })
        .collect();
    if !instruction
        .accounts
        .iter()
        .any(|meta| meta.pubkey == pool_address)
    {
        return Err(anyhow!(
            "decoded PumpSwap pool address does not match requested address"
        ));
    }
    Ok(serde_json::json!({
        "program_id": instruction.program_id.to_string(),
        "accounts": accounts,
        "data": STANDARD.encode(instruction.data),
        "label": "pumpswap_swap_v2",
        "buyback_fee_recipient": buyback.to_string(),
        "quote_mint": pool.quote_mint.to_string(),
    }))
}

fn main() -> Result<()> {
    let mut raw = String::new();
    io::stdin().read_to_string(&mut raw)?;
    let input: Input = serde_json::from_str(&raw)?;
    println!("{}", run(input)?);
    Ok(())
}
