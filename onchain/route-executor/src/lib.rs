#![allow(unexpected_cfgs)]

use solana_program::{
    account_info::AccountInfo,
    entrypoint,
    entrypoint::ProgramResult,
    instruction::{AccountMeta, Instruction},
    msg,
    program::invoke,
    program_error::ProgramError,
    pubkey::Pubkey,
};
use std::convert::TryInto;

const ROUTE_DATA_VERSION: u8 = 2;
const MAX_LEGS: usize = 4;
const ROUTE_MINIMUM_OUTPUT_NOT_MET: u32 = 1;
const RAYDIUM_AMM_V4: Pubkey =
    solana_program::pubkey!("675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8");
const RAYDIUM_AMM_V4_DEVNET: Pubkey =
    solana_program::pubkey!("DRaya7Kj3aMWQSy19kSjvmuwq9docCHofyP9kanQGaav");
const RAYDIUM_CPMM: Pubkey =
    solana_program::pubkey!("CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C");
const RAYDIUM_CPMM_DEVNET: Pubkey =
    solana_program::pubkey!("DRaycpLY18LhpbydsBWbVJtxpNv9oXPgjRSfpF2bWpYb");
const METEORA_DAMM_V2: Pubkey =
    solana_program::pubkey!("cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG");
const PUMPSWAP: Pubkey = solana_program::pubkey!("pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA");
const PUMP_FUN: Pubkey = solana_program::pubkey!("6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P");
const WRAPPED_SOL: Pubkey = solana_program::pubkey!("So11111111111111111111111111111111111111112");
const SPL_TOKEN: Pubkey = solana_program::pubkey!("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");
const TOKEN_2022: Pubkey = solana_program::pubkey!("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb");
const METEORA_SWAP2_DISCRIMINATOR: [u8; 8] = [0x41, 0x4b, 0x3f, 0x4c, 0xeb, 0x5b, 0x5b, 0x88];
const RAYDIUM_CPMM_SWAP_BASE_INPUT_DISCRIMINATOR: [u8; 8] = [143, 190, 90, 218, 196, 30, 51, 222];
const PUMPSWAP_BUY_EXACT_QUOTE_IN_V2_DISCRIMINATOR: [u8; 8] = [194, 171, 28, 70, 104, 77, 91, 47];
const PUMPSWAP_SELL_V2_DISCRIMINATOR: [u8; 8] = [93, 246, 130, 60, 231, 233, 64, 178];
const PUMPFUN_BUY_EXACT_QUOTE_IN_V3_DISCRIMINATOR: [u8; 8] = [225, 247, 80, 30, 213, 179, 132, 136];
const PUMPFUN_SELL_V3_DISCRIMINATOR: [u8; 8] = [28, 146, 222, 119, 38, 196, 105, 213];

#[cfg(not(feature = "no-entrypoint"))]
entrypoint!(process_instruction);

#[derive(Clone, Copy)]
enum SwapVariant {
    RaydiumAmmV4,
    MeteoraDammV2,
    RaydiumCpmm,
    PumpSwapBuyV2,
    PumpSwapSellV2,
    PumpFunBuyExactQuoteInV3,
    PumpFunSellV3,
}

impl SwapVariant {
    fn from_tag(tag: u8) -> Result<Self, ProgramError> {
        match tag {
            0 => Ok(Self::RaydiumAmmV4),
            1 => Ok(Self::MeteoraDammV2),
            2 => Ok(Self::RaydiumCpmm),
            3 => Ok(Self::PumpSwapBuyV2),
            4 => Ok(Self::PumpSwapSellV2),
            5 => Ok(Self::PumpFunBuyExactQuoteInV3),
            6 => Ok(Self::PumpFunSellV3),
            _ => Err(ProgramError::InvalidInstructionData),
        }
    }

    fn supports_program_id(self, program_id: &Pubkey) -> bool {
        match self {
            Self::RaydiumAmmV4 => {
                program_id == &RAYDIUM_AMM_V4 || program_id == &RAYDIUM_AMM_V4_DEVNET
            }
            Self::MeteoraDammV2 => program_id == &METEORA_DAMM_V2,
            Self::RaydiumCpmm => program_id == &RAYDIUM_CPMM || program_id == &RAYDIUM_CPMM_DEVNET,
            Self::PumpSwapBuyV2 | Self::PumpSwapSellV2 => program_id == &PUMPSWAP,
            Self::PumpFunBuyExactQuoteInV3 | Self::PumpFunSellV3 => program_id == &PUMP_FUN,
        }
    }

    fn account_positions(self) -> (usize, usize, usize) {
        match self {
            Self::RaydiumAmmV4 => (14, 15, 16),
            Self::MeteoraDammV2 => (2, 3, 8),
            // CP-Swap: user, authority, config, pool, user input/output ATAs, ...
            Self::RaydiumCpmm => (4, 5, 0),
            // PumpSwap V2 has a shared account layout, with base/quote ATAs at 5/6.
            Self::PumpSwapBuyV2 => (6, 5, 1),
            Self::PumpSwapSellV2 => (5, 6, 1),
            // Pump bonding curve v3 account order: user base ATA, quote ATA, user signer.
            Self::PumpFunBuyExactQuoteInV3 => (10, 9, 8),
            Self::PumpFunSellV3 => (9, 10, 8),
        }
    }

    fn account_count(self) -> usize {
        match self {
            Self::RaydiumAmmV4 => 17,
            Self::MeteoraDammV2 => 14,
            Self::RaydiumCpmm => 13,
            Self::PumpSwapBuyV2 | Self::PumpSwapSellV2 => 17,
            Self::PumpFunBuyExactQuoteInV3 | Self::PumpFunSellV3 => 17,
        }
    }

    fn instruction_offsets(self, data: &[u8]) -> Result<(usize, usize), ProgramError> {
        match self {
            Self::RaydiumAmmV4 => {
                if data.len() != 17 || data[0] != 9 {
                    return Err(ProgramError::InvalidInstructionData);
                }
                Ok((1, 9))
            }
            Self::MeteoraDammV2 => {
                if data.len() != 25 || data[..8] != METEORA_SWAP2_DISCRIMINATOR || data[24] != 0 {
                    return Err(ProgramError::InvalidInstructionData);
                }
                Ok((8, 16))
            }
            Self::RaydiumCpmm => {
                if data.len() != 24 || data[..8] != RAYDIUM_CPMM_SWAP_BASE_INPUT_DISCRIMINATOR {
                    return Err(ProgramError::InvalidInstructionData);
                }
                Ok((8, 16))
            }
            Self::PumpSwapBuyV2 => {
                if data.len() != 24 || data[..8] != PUMPSWAP_BUY_EXACT_QUOTE_IN_V2_DISCRIMINATOR {
                    return Err(ProgramError::InvalidInstructionData);
                }
                Ok((8, 16))
            }
            Self::PumpSwapSellV2 => {
                if data.len() != 24 || data[..8] != PUMPSWAP_SELL_V2_DISCRIMINATOR {
                    return Err(ProgramError::InvalidInstructionData);
                }
                Ok((8, 16))
            }
            Self::PumpFunBuyExactQuoteInV3 => {
                if data.len() != 24 || data[..8] != PUMPFUN_BUY_EXACT_QUOTE_IN_V3_DISCRIMINATOR {
                    return Err(ProgramError::InvalidInstructionData);
                }
                Ok((8, 16))
            }
            Self::PumpFunSellV3 => {
                if data.len() != 24 || data[..8] != PUMPFUN_SELL_V3_DISCRIMINATOR {
                    return Err(ProgramError::InvalidInstructionData);
                }
                Ok((8, 16))
            }
        }
    }
}

#[derive(Clone, Copy)]
struct AccountRef {
    index: usize,
    writable: bool,
    signer: bool,
}

struct RouteLeg {
    variant: SwapVariant,
    program_index: usize,
    accounts: Vec<AccountRef>,
    data: Vec<u8>,
}

struct Cursor<'a> {
    data: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, offset: 0 }
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], ProgramError> {
        let end = self
            .offset
            .checked_add(count)
            .ok_or(ProgramError::InvalidInstructionData)?;
        if end > self.data.len() {
            return Err(ProgramError::InvalidInstructionData);
        }
        let output = &self.data[self.offset..end];
        self.offset = end;
        Ok(output)
    }

    fn u8(&mut self) -> Result<u8, ProgramError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, ProgramError> {
        Ok(u16::from_le_bytes(
            self.take(2)?
                .try_into()
                .map_err(|_| ProgramError::InvalidInstructionData)?,
        ))
    }

    fn route_legs(&mut self) -> Result<(Vec<RouteLeg>, u64), ProgramError> {
        let version = self.u8()?;
        if version != ROUTE_DATA_VERSION {
            return Err(ProgramError::InvalidInstructionData);
        }
        let count = usize::from(self.u8()?);
        let minimum_final_output = u64::from_le_bytes(
            self.take(8)?
                .try_into()
                .map_err(|_| ProgramError::InvalidInstructionData)?,
        );
        if !(2..=MAX_LEGS).contains(&count) {
            return Err(ProgramError::InvalidInstructionData);
        }

        let mut legs = Vec::with_capacity(count);
        for _ in 0..count {
            let variant = SwapVariant::from_tag(self.u8()?)?;
            let program_index = usize::from(self.u16()?);
            let account_count = usize::from(self.u8()?);
            if account_count == 0 {
                return Err(ProgramError::InvalidInstructionData);
            }
            let mut accounts = Vec::with_capacity(account_count);
            for _ in 0..account_count {
                let index = usize::from(self.u16()?);
                let flags = self.u8()?;
                if flags & !0b11 != 0 {
                    return Err(ProgramError::InvalidInstructionData);
                }
                accounts.push(AccountRef {
                    index,
                    writable: flags & 0b01 != 0,
                    signer: flags & 0b10 != 0,
                });
            }
            let data_len = usize::from(self.u16()?);
            let data = self.take(data_len)?.to_vec();
            legs.push(RouteLeg {
                variant,
                program_index,
                accounts,
                data,
            });
        }
        if self.offset != self.data.len() {
            return Err(ProgramError::InvalidInstructionData);
        }
        Ok((legs, minimum_final_output))
    }
}

struct TokenAccountState {
    mint: Pubkey,
    amount: u64,
}

fn route_mints_match(start_mint: Option<Pubkey>, end_mint: Option<Pubkey>) -> bool {
    start_mint.is_some() && start_mint == end_mint
}

fn token_account_state(account: &AccountInfo) -> Result<TokenAccountState, ProgramError> {
    if account.owner != &SPL_TOKEN && account.owner != &TOKEN_2022 {
        return Err(ProgramError::IncorrectProgramId);
    }
    let data = account.try_borrow_data()?;
    if data.len() < 72 {
        return Err(ProgramError::InvalidAccountData);
    }
    let mint = Pubkey::new_from_array(
        data[..32]
            .try_into()
            .map_err(|_| ProgramError::InvalidAccountData)?,
    );
    let amount = u64::from_le_bytes(
        data[64..72]
            .try_into()
            .map_err(|_| ProgramError::InvalidAccountData)?,
    );
    Ok(TokenAccountState { mint, amount })
}

fn account_at<'a, 'info>(
    accounts: &'a [AccountInfo<'info>],
    index: usize,
) -> Result<&'a AccountInfo<'info>, ProgramError> {
    accounts
        .get(index)
        .ok_or(ProgramError::NotEnoughAccountKeys)
}

fn process_route(
    accounts: &[AccountInfo],
    mut legs: Vec<RouteLeg>,
    minimum_final_output: u64,
) -> ProgramResult {
    let mut previous_output: Option<(Pubkey, Pubkey, u64)> = None;
    let mut route_authority: Option<Pubkey> = None;
    let mut start_mint: Option<Pubkey> = None;
    let leg_count = legs.len();

    for (leg_index, leg) in legs.iter_mut().enumerate() {
        let program_account = account_at(accounts, leg.program_index)?;
        if !leg.variant.supports_program_id(program_account.key) || !program_account.executable {
            return Err(ProgramError::IncorrectProgramId);
        }
        let expected_program = *program_account.key;

        let (input_position, output_position, authority_position) = leg.variant.account_positions();
        if leg.accounts.len() != leg.variant.account_count() {
            return Err(ProgramError::InvalidInstructionData);
        }
        let input_ref = leg.accounts[input_position];
        let output_ref = leg.accounts[output_position];
        let authority_ref = leg.accounts[authority_position];
        let input_account = account_at(accounts, input_ref.index)?;
        let output_account = account_at(accounts, output_ref.index)?;
        let authority_account = account_at(accounts, authority_ref.index)?;
        if matches!(leg.variant, SwapVariant::PumpFunBuyExactQuoteInV3 | SwapVariant::PumpFunSellV3) {
            // Pump.fun's SOL-paired curve instructions transfer native lamports;
            // they do not consume/produce the user's WSOL ATA. This token-balance
            // router only supports Pump.fun curves paired with a token mint.
            let quote_mint_ref = leg.accounts.get(2).ok_or(ProgramError::InvalidInstructionData)?;
            let quote_mint = account_at(accounts, quote_mint_ref.index)?;
            if quote_mint.key == &WRAPPED_SOL {
                return Err(ProgramError::InvalidInstructionData);
            }
        }

        if !input_ref.writable
            || !input_account.is_writable
            || !output_ref.writable
            || !output_account.is_writable
        {
            return Err(ProgramError::InvalidAccountData);
        }
        if !authority_ref.signer || !authority_account.is_signer {
            return Err(ProgramError::MissingRequiredSignature);
        }
        if let Some(previous) = route_authority {
            if authority_account.key != &previous {
                return Err(ProgramError::InvalidAccountData);
            }
        } else {
            route_authority = Some(*authority_account.key);
        }

        let input_state = token_account_state(input_account)?;
        let output_before = token_account_state(output_account)?;
        if start_mint.is_none() {
            start_mint = Some(input_state.mint);
        }
        if input_account.key == output_account.key || input_state.mint == output_before.mint {
            return Err(ProgramError::InvalidAccountData);
        }
        let (amount_in, minimum_out_offset) =
            if let Some((previous_output_key, previous_output_mint, amount_in)) =
                previous_output.take()
            {
                if input_account.key != &previous_output_key
                    || input_state.mint != previous_output_mint
                {
                    return Err(ProgramError::InvalidAccountData);
                }
                let (amount_offset, minimum_out_offset) =
                    leg.variant.instruction_offsets(&leg.data)?;
                leg.data[amount_offset..amount_offset + 8]
                    .copy_from_slice(&amount_in.to_le_bytes());
                (amount_in, minimum_out_offset)
            } else {
                let (amount_offset, minimum_out_offset) =
                    leg.variant.instruction_offsets(&leg.data)?;
                let amount_in = u64::from_le_bytes(
                    leg.data[amount_offset..amount_offset + 8]
                        .try_into()
                        .map_err(|_| ProgramError::InvalidInstructionData)?,
                );
                (amount_in, minimum_out_offset)
            };
        let minimum_out = u64::from_le_bytes(
            leg.data[minimum_out_offset..minimum_out_offset + 8]
                .try_into()
                .map_err(|_| ProgramError::InvalidInstructionData)?,
        );
        if amount_in == 0 || minimum_out == 0 {
            return Err(ProgramError::InvalidInstructionData);
        }
        msg!(
            "route_leg_attempt index={} input_raw={} minimum_out_raw={}",
            leg_index,
            amount_in,
            minimum_out
        );

        let mut inner_metas = Vec::with_capacity(leg.accounts.len());
        let mut inner_infos = Vec::with_capacity(leg.accounts.len() + 1);
        for account_ref in &leg.accounts {
            let account = account_at(accounts, account_ref.index)?;
            if account_ref.writable && !account.is_writable {
                return Err(ProgramError::InvalidAccountData);
            }
            if account_ref.signer && !account.is_signer {
                return Err(ProgramError::MissingRequiredSignature);
            }
            let meta = if account_ref.writable {
                AccountMeta::new(*account.key, account_ref.signer)
            } else {
                AccountMeta::new_readonly(*account.key, account_ref.signer)
            };
            inner_metas.push(meta);
            inner_infos.push(account.clone());
        }
        inner_infos.push(program_account.clone());
        invoke(
            &Instruction {
                program_id: expected_program,
                accounts: inner_metas,
                data: std::mem::take(&mut leg.data),
            },
            &inner_infos,
        )?;

        let output_after = token_account_state(output_account)?;
        if output_after.mint != output_before.mint || output_after.amount < output_before.amount {
            return Err(ProgramError::InvalidAccountData);
        }
        let received = output_after.amount - output_before.amount;
        if received == 0 {
            return Err(ProgramError::InsufficientFunds);
        }
        msg!(
            "route_leg_result index={} input_raw={} minimum_out_raw={} output_raw={}",
            leg_index,
            amount_in,
            minimum_out,
            received
        );
        if leg_index + 1 == leg_count
            && minimum_final_output > 0
            && received < minimum_final_output
        {
            msg!(
                "route_final_minimum_not_met output_raw={} minimum_out_raw={}",
                received,
                minimum_final_output
            );
            return Err(ProgramError::Custom(ROUTE_MINIMUM_OUTPUT_NOT_MET));
        }
        previous_output = Some((*output_account.key, output_after.mint, received));
    }
    if !route_mints_match(start_mint, previous_output.map(|(_, mint, _)| mint)) {
        return Err(ProgramError::InvalidAccountData);
    }
    Ok(())
}

pub fn process_instruction(
    _program_id: &Pubkey,
    accounts: &[AccountInfo],
    instruction_data: &[u8],
) -> ProgramResult {
    let mut cursor = Cursor::new(instruction_data);
    let (legs, minimum_final_output) = cursor.route_legs()?;
    process_route(accounts, legs, minimum_final_output)
}

#[cfg(test)]
mod tests {
    use super::route_mints_match;
    use solana_program::pubkey::Pubkey;

    #[test]
    fn accepts_route_ending_in_its_start_mint() {
        let mint = Pubkey::new_unique();
        assert!(route_mints_match(Some(mint), Some(mint)));
    }

    #[test]
    fn rejects_route_ending_in_a_different_mint() {
        assert!(!route_mints_match(
            Some(Pubkey::new_unique()),
            Some(Pubkey::new_unique())
        ));
    }

    #[test]
    fn rejects_missing_route_mints() {
        assert!(!route_mints_match(None, None));
        assert!(!route_mints_match(Some(Pubkey::new_unique()), None));
    }
}
