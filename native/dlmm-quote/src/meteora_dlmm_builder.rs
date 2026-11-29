use anchor_lang::{InstructionData, ToAccountMetas};
use anyhow::{anyhow, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use commons::dlmm::accounts::{BinArray, LbPair};
use commons::{
    derive_bin_array_pda, derive_event_authority_pda, derive_oracle_pda, dlmm,
    pod_read_unaligned_skip_disc, BinArrayExtension,
};
use serde::Deserialize;
use solana_sdk::{
    instruction::{AccountMeta, Instruction},
    pubkey::Pubkey,
};
use std::io::{self, Read};

#[derive(Deserialize)]
struct Input {
    pool: String,
    pool_data: String,
    reserve_x: String,
    reserve_y: String,
    mint_x: String,
    mint_y: String,
    user_token_in: String,
    user_token_out: String,
    user: String,
    token_x_program: String,
    token_y_program: String,
    bin_arrays: Vec<AccountData>,
    bitmap_extension: Option<String>,
    swap_for_y: bool,
    amount_in: u64,
    min_amount_out: u64,
}

#[derive(Deserialize)]
struct AccountData {
    data: String,
}

fn key(value: &str) -> Result<Pubkey> {
    value
        .parse()
        .with_context(|| format!("invalid pubkey {value}"))
}

fn run(input: Input) -> Result<serde_json::Value> {
    if input.amount_in == 0 || input.min_amount_out == 0 {
        return Err(anyhow!("swap amounts must be positive"));
    }
    if input.bin_arrays.is_empty() {
        return Err(anyhow!("at least one live bin array is required"));
    }
    let pool = key(&input.pool)?;
    let pool_data = STANDARD
        .decode(&input.pool_data)
        .context("invalid pool data")?;
    let lb_pair: LbPair = pod_read_unaligned_skip_disc(&pool_data)?;
    let arrays = input
        .bin_arrays
        .iter()
        .map(|array| {
            let raw = STANDARD
                .decode(&array.data)
                .context("invalid bin-array data")?;
            let parsed: BinArray = pod_read_unaligned_skip_disc(&raw)?;
            Ok::<_, anyhow::Error>((parsed.index, parsed))
        })
        .collect::<Result<Vec<_>>>()?;
    let active_array = i64::from(BinArray::bin_id_to_bin_array_index(lb_pair.active_id)?);
    let increment = if input.swap_for_y { -1_i64 } else { 1_i64 };
    let mut ordered_array_indices: Vec<i64> = arrays.iter().map(|(index, _)| *index).collect();
    ordered_array_indices.sort_by_key(|index| {
        let delta = *index - active_array;
        (delta.abs(), -delta * increment)
    });
    let ordered_array_addresses: Vec<Pubkey> = ordered_array_indices
        .into_iter()
        .map(|index| derive_bin_array_pda(pool, index.into()).0)
        .collect();
    let (oracle, _) = derive_oracle_pda(pool);
    let (event_authority, _) = derive_event_authority_pda();
    let mut accounts = dlmm::client::accounts::Swap2 {
        lb_pair: pool,
        oracle,
        bin_array_bitmap_extension: input.bitmap_extension.as_deref().map(key).transpose()?,
        reserve_x: key(&input.reserve_x)?,
        reserve_y: key(&input.reserve_y)?,
        user_token_in: key(&input.user_token_in)?,
        user_token_out: key(&input.user_token_out)?,
        token_x_mint: key(&input.mint_x)?,
        token_y_mint: key(&input.mint_y)?,
        host_fee_in: None,
        user: key(&input.user)?,
        token_x_program: key(&input.token_x_program)?,
        token_y_program: key(&input.token_y_program)?,
        program: dlmm::ID,
        event_authority,
        memo_program: key("MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr")?,
    }
    .to_account_metas(None);
    accounts.extend(
        ordered_array_addresses
            .into_iter()
            .map(|address| AccountMeta::new(address, false)),
    );
    let instruction = Instruction {
        program_id: dlmm::ID,
        accounts,
        data: dlmm::client::args::Swap2 {
            amount_in: input.amount_in,
            min_amount_out: input.min_amount_out,
            remaining_accounts_info: dlmm::types::RemainingAccountsInfo { slices: vec![] },
        }
        .data(),
    };
    Ok(serde_json::json!({
        "program_id": instruction.program_id.to_string(),
        "accounts": instruction.accounts.iter().map(|meta| serde_json::json!({
            "pubkey": meta.pubkey.to_string(),
            "is_signer": meta.is_signer,
            "is_writable": meta.is_writable,
        })).collect::<Vec<_>>(),
        "data": STANDARD.encode(instruction.data),
        "label": "meteora_dlmm_swap2",
    }))
}

fn main() -> Result<()> {
    let mut raw = String::new();
    io::stdin().read_to_string(&mut raw)?;
    let input: Input = serde_json::from_str(&raw)?;
    println!("{}", run(input)?);
    Ok(())
}
