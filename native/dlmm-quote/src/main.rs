use anyhow::{anyhow, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use commons::dlmm::accounts::{BinArray, BinArrayBitmapExtension, LbPair};
use commons::{pod_read_unaligned_skip_disc, quote::quote_exact_in, LbPairExtension};
use serde::Deserialize;
use solana_sdk::{account::Account, clock::Clock, pubkey::Pubkey};
use std::{
    collections::HashMap,
    io::{self, BufRead, Read, Write},
};

#[derive(Clone, Deserialize)]
struct Input {
    pool: String,
    amount_in: u64,
    swap_for_y: bool,
    timestamp: i64,
    slot: u64,
    epoch: u64,
    lb_pair: String,
    bin_arrays: Vec<String>,
    bitmap_extension: Option<String>,
    mint_x: String,
    mint_y: String,
    mint_x_owner: String,
    mint_y_owner: String,
    #[serde(default)]
    find_max_input: bool,
}

fn pubkey(value: &str) -> Result<Pubkey> {
    value
        .parse()
        .with_context(|| format!("invalid public key: {value}"))
}

fn bytes(value: &str) -> Result<Vec<u8>> {
    STANDARD
        .decode(value)
        .context("invalid base64 account data")
}

fn token_account(data: &str, owner: &str) -> Result<Account> {
    Ok(Account {
        lamports: 1,
        data: bytes(data)?,
        owner: pubkey(owner)?,
        executable: false,
        rent_epoch: 0,
    })
}

fn run(input: Input) -> Result<serde_json::Value> {
    let pool = pubkey(&input.pool)?;
    let pair: LbPair = pod_read_unaligned_skip_disc(&bytes(&input.lb_pair)?)?;
    let mut arrays = HashMap::new();
    for encoded in &input.bin_arrays {
        let raw = bytes(encoded)?;
        let array: BinArray = pod_read_unaligned_skip_disc(&raw)?;
        let key = commons::derive_bin_array_pda(pool, array.index).0;
        arrays.insert(key, array);
    }
    let extension = input
        .bitmap_extension
        .as_deref()
        .map(bytes)
        .transpose()?
        .map(|raw| pod_read_unaligned_skip_disc::<BinArrayBitmapExtension>(&raw))
        .transpose()?;
    let mint_x = token_account(&input.mint_x, &input.mint_x_owner)?;
    let mint_y = token_account(&input.mint_y, &input.mint_y_owner)?;
    let clock = Clock {
        slot: input.slot,
        epoch: input.epoch,
        unix_timestamp: input.timestamp,
        ..Clock::default()
    };
    if input.find_max_input {
        let mut low = 0_u64;
        let mut high = u64::MAX;
        while low < high {
            let middle = low + (high - low) / 2 + 1;
            if quote_exact_in(
                pool,
                &pair,
                middle,
                input.swap_for_y,
                arrays.clone(),
                extension.as_ref(),
                &clock,
                &mint_x,
                &mint_y,
            )
            .is_ok()
            {
                low = middle;
            } else {
                high = middle - 1;
            }
        }
        return Ok(serde_json::json!({"maximum_input": low}));
    }
    let quote = quote_exact_in(
        pool,
        &pair,
        input.amount_in,
        input.swap_for_y,
        arrays,
        extension.as_ref(),
        &clock,
        &mint_x,
        &mint_y,
    )
    .map_err(|error| anyhow!("Meteora quote unavailable: {error:#}"))?;
    let fee_on_input = pair.fee_on_input(input.swap_for_y);
    Ok(serde_json::json!({
        "amount_out": quote.amount_out,
        "fee": quote.fee,
        "protocol_fee": quote.protocol_fee,
        "fee_on_input": fee_on_input,
    }))
}

fn serve() -> Result<()> {
    let stdout = io::stdout();
    let mut output = stdout.lock();
    writeln!(output, "{{\"ready\":true,\"protocol\":1}}")?;
    output.flush()?;

    for line in io::stdin().lock().lines() {
        let response = match line {
            Ok(line) => match serde_json::from_str::<Input>(&line)
                .context("invalid quote request")
                .and_then(run)
            {
                Ok(result) => serde_json::json!({"ok": true, "result": result}),
                Err(error) => serde_json::json!({"ok": false, "error": format!("{error:#}")}),
            },
            Err(error) => serde_json::json!({"ok": false, "error": error.to_string()}),
        };
        serde_json::to_writer(&mut output, &response)?;
        writeln!(output)?;
        output.flush()?;
    }
    Ok(())
}

fn main() -> Result<()> {
    if std::env::args().any(|argument| argument == "--server") {
        return serve();
    }
    let mut raw = String::new();
    io::stdin().read_to_string(&mut raw)?;
    let input: Input = serde_json::from_str(&raw)?;
    println!("{}", run(input)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const POOL: &str = "EtAdVRLFH22rjWh3mcUasKFF27WtHhsaCvK27tPFFWig";

    fn fixture_quote(amount: u64, swap_for_y: bool) -> Result<commons::quote::SwapExactInQuote> {
        let pool = pubkey(POOL)?;
        let pair_bytes = include_bytes!("../tests/fixtures/lb_pair.bin");
        let pair: LbPair = pod_read_unaligned_skip_disc(pair_bytes)?;
        let mut arrays = HashMap::new();
        for raw in [
            include_bytes!("../tests/fixtures/bin_array_1.bin").as_slice(),
            include_bytes!("../tests/fixtures/bin_array_2.bin").as_slice(),
        ] {
            let array: BinArray = pod_read_unaligned_skip_disc(raw)?;
            arrays.insert(commons::derive_bin_array_pda(pool, array.index).0, array);
        }
        let mint_bytes = include_bytes!("../tests/fixtures/token_x_mint.bin").to_vec();
        let mint = Account {
            lamports: 1,
            data: mint_bytes,
            owner: spl_token::ID,
            executable: false,
            rent_epoch: 0,
        };
        quote_exact_in(
            pool,
            &pair,
            amount,
            swap_for_y,
            arrays,
            None,
            &Clock {
                slot: 1,
                epoch: 0,
                unix_timestamp: 1_700_000_000,
                ..Clock::default()
            },
            &mint,
            &mint,
        )
        .map_err(|error| anyhow!("fixture SDK quote failed: {error:#}"))
    }

    #[test]
    fn official_sdk_quotes_both_directions_and_trade_sizes() {
        for direction in [false, true] {
            let small = fixture_quote(100_000, direction).unwrap();
            let large = fixture_quote(1_000_000, direction).unwrap();
            assert!(small.amount_out > 0);
            assert!(large.amount_out > small.amount_out);
            assert!(small.fee > 0);
            assert!(large.fee >= small.fee);
        }
    }

    #[test]
    fn maximum_quote_depth_is_executable_and_next_unit_is_rejected() {
        let fixture = |name: &str| {
            STANDARD
                .encode(std::fs::read(format!("tests/fixtures/{name}")).expect("upstream fixture"))
        };
        let input = Input {
            pool: POOL.to_owned(),
            amount_in: 0,
            swap_for_y: false,
            timestamp: 1_700_000_000,
            slot: 1,
            epoch: 0,
            lb_pair: fixture("lb_pair.bin"),
            bin_arrays: vec![fixture("bin_array_1.bin"), fixture("bin_array_2.bin")],
            bitmap_extension: None,
            mint_x: fixture("token_x_mint.bin"),
            mint_y: fixture("token_x_mint.bin"),
            mint_x_owner: "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA".to_owned(),
            mint_y_owner: "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA".to_owned(),
            find_max_input: true,
        };
        let maximum = run(input.clone()).unwrap()["maximum_input"]
            .as_u64()
            .unwrap();
        assert!(maximum > 0);
        let mut executable = input.clone();
        executable.find_max_input = false;
        executable.amount_in = maximum;
        assert!(run(executable.clone()).is_ok());
        executable.amount_in = maximum + 1;
        assert!(run(executable).is_err());
    }
}
