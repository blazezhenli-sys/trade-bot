"""Solana route transaction assembly, simulation, and signing helpers.

Protocol adapters produce ordinary Solana instructions. Signing is used only by
the explicit Devnet execution path; transaction submission is handled separately.
"""

from __future__ import annotations

import base64
import hashlib
import os
from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Protocol

from .solana_config import solana_program_id


DEFAULT_SIMULATION_PAYER = "9ev5ZMiCAvguyMs8r6HbmVDjbNcgdNLLTQors1PBfNZi"


@dataclass(frozen=True)
class AccountMeta:
    pubkey: str
    is_signer: bool = False
    is_writable: bool = False


@dataclass(frozen=True)
class SwapInstruction:
    program_id: str
    accounts: tuple[AccountMeta, ...]
    data: bytes
    label: str = "swap"
    setup_instructions: tuple[SwapInstruction, ...] = ()


class TransactionBuildError(ValueError):
    """Raised when an instruction set cannot be compiled safely."""


class PoolSwapBuilder(Protocol):
    """Build one exact-in pool swap using caller-supplied account context."""

    protocol: str

    def build_swap(
        self,
        pool: Mapping[str, Any],
        *,
        user: str,
        token_in: str,
        amount_in: int,
        minimum_amount_out: int,
        accounts: Mapping[str, Any],
    ) -> SwapInstruction: ...


_ROUTE_EXECUTOR_VERSION = 2
_ROUTE_EXECUTOR_MAX_LEGS = 4
_RAYDIUM_AMM_V4_PROGRAM_ID = solana_program_id(
    "raydium-amm-v4", "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"
)
_METEORA_DAMM_V2_PROGRAM_ID = solana_program_id(
    "meteora-damm-v2", "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG"
)
_RAYDIUM_CPMM_PROGRAM_ID = solana_program_id(
    "raydium-cpmm", "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
)
_PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
_PUMP_FUN_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
_RAYDIUM_CPMM_SWAP_BASE_INPUT_DISCRIMINATOR = hashlib.sha256(
    b"global:swap_base_input"
).digest()[:8]
_PUMPSWAP_BUY_EXACT_QUOTE_IN_V2_DISCRIMINATOR = hashlib.sha256(
    b"global:buy_exact_quote_in_v2"
).digest()[:8]
_PUMPSWAP_SELL_V2_DISCRIMINATOR = hashlib.sha256(b"global:sell_v2").digest()[:8]
_PUMPFUN_BUY_EXACT_QUOTE_IN_V3_DISCRIMINATOR = hashlib.sha256(
    b"global:buy_exact_quote_in_v3"
).digest()[:8]
_PUMPFUN_SELL_V3_DISCRIMINATOR = hashlib.sha256(b"global:sell_v3").digest()[:8]
_SUPPORTED_TOKEN_PROGRAM_IDS = {
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
}


def _dynamic_route_variant(
    instruction: SwapInstruction,
) -> tuple[int, int, int, int, int]:
    """Return variant, input account, output account, authority, and input offset."""
    if (
        instruction.program_id == _RAYDIUM_AMM_V4_PROGRAM_ID
        and instruction.label == "raydium_amm_v4_swap_base_in"
    ):
        if len(instruction.accounts) != 17 or len(instruction.data) != 17:
            raise TransactionBuildError("Raydium AMM v4 route instruction has an invalid layout")
        if instruction.data[0] != 9:
            raise TransactionBuildError("Raydium AMM v4 route instruction is not swapBaseIn")
        amount_offset = 1
        amount_out_offset = 9
        variant = 0
        input_position, output_position, authority_position = 14, 15, 16
    elif (
        instruction.program_id == _METEORA_DAMM_V2_PROGRAM_ID
        and instruction.label == "meteora_damm_v2_swap2"
    ):
        if len(instruction.accounts) != 14 or len(instruction.data) != 25:
            raise TransactionBuildError("Meteora DAMM v2 route instruction has an invalid layout")
        if (
            instruction.data[:8] != hashlib.sha256(b"global:swap2").digest()[:8]
            or instruction.data[24] != 0
        ):
            raise TransactionBuildError("Meteora DAMM v2 route instruction is not exact-in swap2")
        amount_offset = 8
        amount_out_offset = 16
        variant = 1
        input_position, output_position, authority_position = 2, 3, 8
    elif (
        instruction.program_id == _RAYDIUM_CPMM_PROGRAM_ID
        and instruction.label == "raydium_cpmm_swap_base_input"
    ):
        if (
            len(instruction.accounts) != 13
            or len(instruction.data) != 24
            or instruction.data[:8] != _RAYDIUM_CPMM_SWAP_BASE_INPUT_DISCRIMINATOR
        ):
            raise TransactionBuildError("Raydium CP-Swap route instruction has an invalid layout")
        amount_offset = 8
        amount_out_offset = 16
        variant = 2
        input_position, output_position, authority_position = 4, 5, 0
    elif (
        instruction.program_id == _PUMPSWAP_PROGRAM_ID
        and instruction.label == "pumpswap_swap_v2"
    ):
        if len(instruction.accounts) != 17 or len(instruction.data) != 24:
            raise TransactionBuildError("PumpSwap v2 route instruction has an invalid layout")
        amount_offset = 8
        amount_out_offset = 16
        if instruction.data[:8] == _PUMPSWAP_BUY_EXACT_QUOTE_IN_V2_DISCRIMINATOR:
            # Exact quote input buys the base token: quote ATA in, base ATA out.
            variant = 3
            input_position, output_position = 6, 5
        elif instruction.data[:8] == _PUMPSWAP_SELL_V2_DISCRIMINATOR:
            # Exact base input sells into the quote token.
            variant = 4
            input_position, output_position = 5, 6
        else:
            raise TransactionBuildError("PumpSwap v2 route instruction is not exact-in buy or sell")
        authority_position = 1
    elif (
        instruction.program_id == _PUMP_FUN_PROGRAM_ID
        and instruction.label == "pump_fun_bonding_curve_v3"
    ):
        if len(instruction.accounts) != 17 or len(instruction.data) != 24:
            raise TransactionBuildError("Pump.fun bonding curve v3 route instruction has an invalid layout")
        amount_offset = 8
        amount_out_offset = 16
        if instruction.data[:8] == _PUMPFUN_BUY_EXACT_QUOTE_IN_V3_DISCRIMINATOR:
            variant = 5
            input_position, output_position = 10, 9
        elif instruction.data[:8] == _PUMPFUN_SELL_V3_DISCRIMINATOR:
            variant = 6
            input_position, output_position = 9, 10
        else:
            raise TransactionBuildError("Pump.fun bonding curve route requires buy_exact_quote_in_v3 or sell_v3")
        authority_position = 8
    else:
        raise TransactionBuildError(
            f"dynamic route executor does not support {instruction.label}"
        )
    amount_in = int.from_bytes(
        instruction.data[amount_offset : amount_offset + 8], "little"
    )
    minimum_out = int.from_bytes(
        instruction.data[amount_out_offset : amount_out_offset + 8], "little"
    )
    if amount_in <= 0 or minimum_out <= 0:
        raise TransactionBuildError("dynamic route leg requires positive input and minimum output")
    if not instruction.accounts[authority_position].is_signer:
        raise TransactionBuildError("dynamic route leg authority must sign")
    return variant, input_position, output_position, authority_position, amount_offset


def build_dynamic_route_instruction(
    swaps: Iterable[SwapInstruction],
    *,
    program_id: str,
    minimum_final_output_raw: int | None = None,
) -> SwapInstruction:
    """Wrap supported pool swaps in one CPI router instruction.

    The route executor patches each later swap's input amount to the actual
    token-account balance increase from the preceding swap.
    """
    rows = tuple(swaps)
    if not 2 <= len(rows) <= _ROUTE_EXECUTOR_MAX_LEGS:
        raise TransactionBuildError(
            f"dynamic route executor supports 2 to {_ROUTE_EXECUTOR_MAX_LEGS} legs"
        )

    outer_accounts: list[AccountMeta] = []
    outer_indexes: dict[str, int] = {}

    def add_outer_account(meta: AccountMeta) -> int:
        index = outer_indexes.get(meta.pubkey)
        if index is None:
            index = len(outer_accounts)
            if index > 0xFFFF:
                raise TransactionBuildError("dynamic route has too many accounts")
            outer_indexes[meta.pubkey] = index
            outer_accounts.append(meta)
        else:
            previous = outer_accounts[index]
            outer_accounts[index] = AccountMeta(
                meta.pubkey,
                previous.is_signer or meta.is_signer,
                previous.is_writable or meta.is_writable,
            )
        return index

    minimum_final_output = max(0, int(minimum_final_output_raw or 0))
    route_data = bytearray((_ROUTE_EXECUTOR_VERSION, len(rows)))
    route_data.extend(minimum_final_output.to_bytes(8, "little"))
    readonly_program_accounts = {"11111111111111111111111111111111"}
    previous_output_account: str | None = None
    previous_authority: str | None = None
    for instruction in rows:
        (
            variant,
            input_position,
            output_position,
            authority_position,
            _amount_offset,
        ) = _dynamic_route_variant(instruction)
        input_account = instruction.accounts[input_position].pubkey
        output_account = instruction.accounts[output_position].pubkey
        authority = instruction.accounts[authority_position].pubkey
        if previous_output_account is not None and input_account != previous_output_account:
            raise TransactionBuildError(
                "dynamic route legs do not share the same intermediate token account"
            )
        if previous_authority is not None and authority != previous_authority:
            raise TransactionBuildError("dynamic route legs must use the same wallet authority")
        previous_output_account = output_account
        previous_authority = authority

        program_index = add_outer_account(AccountMeta(instruction.program_id))
        if len(instruction.accounts) > 0xFF:
            raise TransactionBuildError("dynamic route leg has too many pool accounts")
        route_data.append(variant)
        route_data.extend(program_index.to_bytes(2, "little"))
        route_data.append(len(instruction.accounts))
        for account in instruction.accounts:
            # Some SDK-generated pool instructions incorrectly request the
            # System Program as writable. It is a program account and must be
            # readonly when forwarded through the route executor CPI.
            serialized_account = AccountMeta(
                account.pubkey,
                account.is_signer,
                account.is_writable and account.pubkey not in readonly_program_accounts,
            )
            account_index = add_outer_account(serialized_account)
            route_data.extend(account_index.to_bytes(2, "little"))
            flags = int(serialized_account.is_writable) | (int(serialized_account.is_signer) << 1)
            route_data.append(flags)
        if len(instruction.data) > 0xFFFF:
            raise TransactionBuildError("dynamic route instruction data is too large")
        route_data.extend(len(instruction.data).to_bytes(2, "little"))
        route_data.extend(instruction.data)

    return SwapInstruction(
        program_id,
        tuple(outer_accounts),
        bytes(route_data),
        "dynamic_route_executor",
    )


class RouteInstructionBuilder:
    """Compose ordered per-pool swap instructions for a quoted route."""

    def __init__(self, builders: Iterable[PoolSwapBuilder]) -> None:
        rows = tuple(builders)
        self._builders = {
            (builder.protocol, getattr(builder, "pool_kind", "*")): builder for builder in rows
        }
        if len(self._builders) != len(rows):
            raise ValueError("only one swap builder may be registered per protocol and pool kind")

    def build(
        self,
        legs: Iterable[Mapping[str, Any]],
        *,
        user: str,
        accounts_by_pool: Mapping[str, Mapping[str, Any]],
        slippage_bps: int = 50,
        route_executor_program_id: str | None = None,
        minimum_final_output_raw: int | None = None,
        profit_floor_only: bool = False,
        existing_wsol_balance_raw: int | None = None,
        additional_wsol_sources: Iterable[tuple[str, int]] = (),
    ) -> tuple[SwapInstruction, ...]:
        """Build exact-in swaps from serialized quote legs in route order.

        Each leg must contain its protocol, pool address, input/output mints,
        and raw quoted input/output amounts. Adapter account resolvers should
        provide the protocol's complete required account map.
        """
        if not 0 <= slippage_bps < 10_000:
            raise ValueError("slippage_bps must be between 0 and 9999")
        legs = tuple(legs)
        swaps = []
        supported_protocols = {"pumpswap", "raydium", "meteora"}
        for index, leg in enumerate(legs):
            try:
                protocol = str(leg.get("protocol", leg.get("dex_id", ""))).lower()
                pool_kind = str(leg.get("kind", "*")).lower()
                pool_address = str(leg["pool_address"])
                token_in = str(leg["token_in"])
                amount_in = int(leg["amount_in_raw"])
                amount_out = int(leg["amount_out_raw"])
            except (KeyError, TypeError, ValueError) as exc:
                raise TransactionBuildError(f"route leg {index} is incomplete: {exc}") from exc
            builder = self._builders.get((protocol, pool_kind)) or self._builders.get(
                (protocol, "*")
            )
            if protocol not in supported_protocols:
                raise TransactionBuildError(
                    f"route leg {index} uses unsupported protocol {protocol or '(missing)'}"
                )
            if builder is None:
                raise TransactionBuildError(f"no transaction builder registered for {protocol}")
            if amount_in <= 0 or amount_out <= 0:
                raise TransactionBuildError(f"route leg {index} has a non-positive quote")
            minimum_out = (
                1
                if profit_floor_only
                else amount_out * (10_000 - slippage_bps) // 10_000
            )
            if index == len(legs) - 1 and minimum_final_output_raw is not None:
                if minimum_final_output_raw <= 0 or minimum_final_output_raw > amount_out:
                    raise TransactionBuildError(
                        "route final minimum output must be positive and no greater than its quote"
                    )
                if profit_floor_only:
                    # Let the final DEX CPI complete so the route executor can
                    # measure and log its actual output before enforcing the
                    # route-level floor. A failed floor still rolls back all CPIs.
                    minimum_out = 1
                else:
                    minimum_out = max(minimum_out, minimum_final_output_raw)
            if minimum_out <= 0:
                raise TransactionBuildError(
                    f"route leg {index} minimum output rounds down to zero"
                )
            accounts = accounts_by_pool.get(pool_address)
            if accounts is None:
                raise TransactionBuildError(f"missing account context for pool {pool_address}")
            swaps.append(
                builder.build_swap(
                    leg,
                    user=user,
                    token_in=token_in,
                    amount_in=amount_in,
                    minimum_amount_out=minimum_out,
                    accounts=accounts,
                )
            )
        if not swaps:
            raise TransactionBuildError("route has no swap legs")
        swap_setup_instructions = []
        seen_setup_instructions: set[tuple[str, tuple[str, ...], bytes]] = set()
        for swap in swaps:
            for setup_instruction in swap.setup_instructions:
                signature = (
                    setup_instruction.program_id,
                    tuple(meta.pubkey for meta in setup_instruction.accounts),
                    setup_instruction.data,
                )
                if signature not in seen_setup_instructions:
                    seen_setup_instructions.add(signature)
                    swap_setup_instructions.append(setup_instruction)
        token_programs = {
            mint: program
            for values in accounts_by_pool.values()
            for mint, program in (values.get("token_programs_by_mint") or {}).items()
        }
        setup = build_route_account_setup(
            user,
            legs,
            token_programs,
            existing_wsol_balance_raw=existing_wsol_balance_raw,
            additional_wsol_sources=additional_wsol_sources,
        )
        if route_executor_program_id and len(swaps) > 1:
            swaps = [
                build_dynamic_route_instruction(
                    swaps,
                    program_id=route_executor_program_id,
                    minimum_final_output_raw=(
                        minimum_final_output_raw if profit_floor_only else None
                    ),
                )
            ]
        return tuple(setup + swap_setup_instructions + swaps)


def _associated_token_account_create_instruction(
    *,
    payer: str,
    owner: str,
    mint: str,
    token_program: str,
    label: str,
) -> SwapInstruction:
    """Build an idempotent ATA create for an arbitrary token-account owner."""
    try:
        from solders.pubkey import Pubkey
    except ImportError as exc:
        raise TransactionBuildError(
            "associated token account setup requires the 'solana-execution' extra"
        ) from exc

    system_program = "11111111111111111111111111111111"
    associated_program = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
    ata, _ = Pubkey.find_program_address(
        [
            bytes(Pubkey.from_string(owner)),
            bytes(Pubkey.from_string(token_program)),
            bytes(Pubkey.from_string(mint)),
        ],
        Pubkey.from_string(associated_program),
    )
    return SwapInstruction(
        associated_program,
        (
            AccountMeta(payer, True, True),
            AccountMeta(str(ata), False, True),
            AccountMeta(owner),
            AccountMeta(mint),
            AccountMeta(system_program),
            AccountMeta(token_program),
        ),
        b"\x01",
        label,
    )


class PumpSwapV2Builder:
    """Build PumpSwap v2 exact-in swaps through Pump's maintained Rust SDK."""

    protocol = "pumpswap"
    pool_kind = "cpmm"

    def build_swap(
        self,
        pool: Mapping[str, Any],
        *,
        user: str,
        token_in: str,
        amount_in: int,
        minimum_amount_out: int,
        accounts: Mapping[str, Any],
    ) -> SwapInstruction:
        pool_address = str(pool["pool_address"])
        required = (
            "pool_data",
            "global_config_data",
            "base_token_program",
            "quote_token_program",
        )
        missing = [key for key in required if not accounts.get(key)]
        if missing:
            raise TransactionBuildError(
                f"PumpSwap pool {pool_address} is missing builder inputs: {', '.join(missing)}"
            )
        state = accounts.get("pool_state")
        if state is None or state.dex_id != "pumpswap":
            raise TransactionBuildError(f"PumpSwap pool {pool_address} state is unavailable")
        for role in ("base_token_program", "quote_token_program"):
            if str(accounts[role]) not in _SUPPORTED_TOKEN_PROGRAM_IDS:
                raise TransactionBuildError(
                    f"PumpSwap pool {pool_address} has unsupported {role}: {accounts[role]}"
                )
        from .pump_swap_bridge import build_pumpswap_instruction

        instruction, buyback_fee_recipient, quote_mint = build_pumpswap_instruction(
            pool_address=pool_address,
            pool_data=bytes(accounts["pool_data"]),
            global_config_data=bytes(accounts["global_config_data"]),
            user=user,
            token_in=token_in,
            base_token_program=str(accounts["base_token_program"]),
            quote_token_program=str(accounts["quote_token_program"]),
            amount_in=amount_in,
            minimum_amount_out=minimum_amount_out,
        )
        if quote_mint != state.mint_b:
            raise TransactionBuildError(
                f"PumpSwap pool {pool_address} quote mint disagrees with its live pool state"
            )
        setup = _associated_token_account_create_instruction(
            payer=user,
            owner=buyback_fee_recipient,
            mint=quote_mint,
            token_program=str(accounts["quote_token_program"]),
            label="create_pumpswap_buyback_fee_ata",
        )
        if (
            len(instruction.accounts) != 17
            or setup.accounts[1].pubkey != instruction.accounts[14].pubkey
        ):
            raise TransactionBuildError(
                f"PumpSwap pool {pool_address} buyback ATA derivation did not match the SDK"
            )
        return SwapInstruction(
            instruction.program_id,
            instruction.accounts,
            instruction.data,
            instruction.label,
            (setup,),
        )


class RaydiumCpmmBuilder:
    """Build Raydium CP-Swap exact-in instruction from its confirmed pool state."""

    protocol = "raydium"
    pool_kind = "cpmm"
    program_id = solana_program_id(
        "raydium-cpmm", "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
    )

    def build_swap(
        self,
        pool: Mapping[str, Any],
        *,
        user: str,
        token_in: str,
        amount_in: int,
        minimum_amount_out: int,
        accounts: Mapping[str, Any],
    ) -> SwapInstruction:
        from solders.pubkey import Pubkey

        state = accounts.get("pool_state")
        if state is not None and state.dex_id == "raydium-amm-v4":
            return RaydiumAmmV4Builder().build_swap(
                pool,
                user=user,
                token_in=token_in,
                amount_in=amount_in,
                minimum_amount_out=minimum_amount_out,
                accounts=accounts,
            )
        if state is not None and state.dex_id == "raydium-launchlab":
            return RaydiumLaunchLabBuilder().build_swap(
                pool,
                user=user,
                token_in=token_in,
                amount_in=amount_in,
                minimum_amount_out=minimum_amount_out,
                accounts=accounts,
            )
        if state is None or state.dex_id != "raydium-cpmm":
            raise TransactionBuildError(
                f"Raydium pool {pool.get('pool_address')} is not a supported CP-Swap pool"
            )
        required = ("amm_config", "token_programs_by_mint")
        missing = [key for key in required if not accounts.get(key)]
        if missing or not state.vault_a or not state.vault_b:
            raise TransactionBuildError(
                f"Raydium CP-Swap pool context is incomplete: {', '.join(missing) or 'vaults'}"
            )
        token_out = str(pool["token_out"])
        if token_in == state.mint_a and token_out == state.mint_b:
            input_vault, output_vault = state.vault_a, state.vault_b
        elif token_in == state.mint_b and token_out == state.mint_a:
            input_vault, output_vault = state.vault_b, state.vault_a
        else:
            raise TransactionBuildError("route leg mints do not match Raydium pool")
        programs = accounts["token_programs_by_mint"]
        input_program, output_program = programs.get(token_in), programs.get(token_out)
        if not input_program or not output_program:
            raise TransactionBuildError("Raydium token program owner is unavailable")
        observation, _ = Pubkey.find_program_address(
            [b"observation", bytes(Pubkey.from_string(str(pool["pool_address"])))],
            Pubkey.from_string(self.program_id),
        )
        authority, _ = Pubkey.find_program_address(
            [b"vault_and_lp_mint_auth_seed"], Pubkey.from_string(self.program_id)
        )

        def ata(owner: str, mint: str, token_program: str) -> str:
            derived, _ = Pubkey.find_program_address(
                [
                    bytes(Pubkey.from_string(owner)),
                    bytes(Pubkey.from_string(token_program)),
                    bytes(Pubkey.from_string(mint)),
                ],
                Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"),
            )
            return str(derived)

        accounts_out = (
            AccountMeta(user, True, True),
            AccountMeta(str(authority)),
            AccountMeta(str(accounts["amm_config"])),
            AccountMeta(str(pool["pool_address"]), False, True),
            AccountMeta(ata(user, token_in, input_program), False, True),
            AccountMeta(ata(user, token_out, output_program), False, True),
            AccountMeta(input_vault, False, True),
            AccountMeta(output_vault, False, True),
            AccountMeta(input_program),
            AccountMeta(output_program),
            AccountMeta(token_in),
            AccountMeta(token_out),
            AccountMeta(str(observation), False, True),
        )
        data = (
            hashlib.sha256(b"global:swap_base_input").digest()[:8]
            + int(amount_in).to_bytes(8, "little")
            + int(minimum_amount_out).to_bytes(8, "little")
        )
        return SwapInstruction(self.program_id, accounts_out, data, "raydium_cpmm_swap_base_input")


class RaydiumAmmV4Builder:
    """Build legacy Raydium AMM v4 swapBaseIn instructions."""

    protocol = "raydium"
    pool_kind = "cpmm"
    program_id = _RAYDIUM_AMM_V4_PROGRAM_ID

    def build_swap(
        self,
        pool: Mapping[str, Any],
        *,
        user: str,
        token_in: str,
        amount_in: int,
        minimum_amount_out: int,
        accounts: Mapping[str, Any],
    ) -> SwapInstruction:
        from solders.pubkey import Pubkey

        state = accounts.get("pool_state")
        market = accounts.get("market_data") or {}
        raw = market.get("data")
        if state is None or state.dex_id != "raydium-amm-v4":
            raise TransactionBuildError("Raydium AMM v4 pool state is missing")
        missing_market_fields = [
            name
            for name, value in (
                ("market address", state.market),
                ("market program", state.market_program),
                ("open orders account", state.open_orders),
                ("market account data", raw),
            )
            if not value
        ]
        if missing_market_fields:
            market_address = state.market or "unknown"
            raise TransactionBuildError(
                "Raydium AMM v4 transaction data missing "
                f"{', '.join(missing_market_fields)} for pool {pool.get('pool_address')} "
                f"(market={market_address})"
            )
        market_owner = market.get("owner")
        # Some Devnet AMM v4 pool states leave marketProgramId zeroed even
        # though their referenced Serum/OpenBook market is initialized. In
        # that case the fetched account's owner is the authoritative program
        # for both the CPI account and market vault signer derivation.
        system_program = "11111111111111111111111111111111"
        market_program = (
            market_owner
            if state.market_program == system_program
            else state.market_program
        )
        if not market_program or market_owner != market_program or market_program == system_program:
            raise TransactionBuildError(
                "Raydium AMM v4 market account owner mismatch "
                f"(pool={pool.get('pool_address')}, market={state.market}, "
                f"expected={state.market_program}, actual={market_owner})"
            )
        raw = bytes(raw)
        if len(raw) < 349 or raw[:5] != b"serum":
            raise TransactionBuildError("Serum market account layout is invalid")
        market_key = Pubkey.from_string(state.market)
        if raw[13:45] != bytes(market_key):
            raise TransactionBuildError("Serum market account address mismatch")
        flags = int.from_bytes(raw[5:13], "little")
        if flags & 3 != 3:
            raise TransactionBuildError("Serum market is not initialized")
        nonce = int.from_bytes(raw[45:53], "little")
        coin_vault, pc_vault = str(Pubkey.from_bytes(raw[117:149])), str(Pubkey.from_bytes(raw[165:197]))
        event_queue = str(Pubkey.from_bytes(raw[253:285]))
        bids, asks = str(Pubkey.from_bytes(raw[285:317])), str(Pubkey.from_bytes(raw[317:349]))
        market_vault_signer = Pubkey.create_program_address(
            [bytes(market_key), nonce.to_bytes(8, "little")],
            Pubkey.from_string(market_program),
        )
        authority, _ = Pubkey.find_program_address(
            [b"amm authority"], Pubkey.from_string(self.program_id)
        )
        token_out = str(pool["token_out"])
        if not (
            (token_in == state.mint_a and token_out == state.mint_b)
            or (token_in == state.mint_b and token_out == state.mint_a)
        ):
            raise TransactionBuildError("route mints do not match Raydium AMM v4 pool")
        programs = accounts.get("token_programs_by_mint") or {}
        spl_token = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        if programs.get(token_in) != spl_token or programs.get(token_out) != spl_token:
            raise TransactionBuildError("Raydium AMM v4 requires classic SPL token mints")

        def ata(mint: str) -> str:
            derived, _ = Pubkey.find_program_address(
                [bytes(Pubkey.from_string(user)), bytes(Pubkey.from_string(spl_token)), bytes(Pubkey.from_string(mint))],
                Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"),
            )
            return str(derived)

        metas = (
            AccountMeta(spl_token),
            AccountMeta(str(pool["pool_address"]), False, True),
            AccountMeta(str(authority)),
            AccountMeta(state.open_orders, False, True),
            # Raydium expects its fixed coin/pc vault order. The user accounts
            # below carry the direction of the swap.
            AccountMeta(state.vault_a, False, True),
            AccountMeta(state.vault_b, False, True),
            AccountMeta(market_program),
            AccountMeta(state.market, False, True),
            AccountMeta(bids, False, True),
            AccountMeta(asks, False, True),
            AccountMeta(event_queue, False, True),
            AccountMeta(coin_vault, False, True),
            AccountMeta(pc_vault, False, True),
            AccountMeta(str(market_vault_signer)),
            AccountMeta(ata(token_in), False, True),
            AccountMeta(ata(token_out), False, True),
            AccountMeta(user, True),
        )
        data = b"\x09" + int(amount_in).to_bytes(8, "little") + int(minimum_amount_out).to_bytes(8, "little")
        return SwapInstruction(self.program_id, metas, data, "raydium_amm_v4_swap_base_in")


class RaydiumLaunchLabBuilder:
    """Build Raydium LaunchLab exact-in swaps from the confirmed pool state."""

    protocol = "raydium"
    pool_kind = "cpmm"
    program_id = solana_program_id(
        "raydium-launchlab", "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj"
    )

    def build_swap(
        self,
        pool: Mapping[str, Any],
        *,
        user: str,
        token_in: str,
        amount_in: int,
        minimum_amount_out: int,
        accounts: Mapping[str, Any],
    ) -> SwapInstruction:
        from solders.pubkey import Pubkey

        state = accounts.get("pool_state")
        raw = accounts.get("pool_data")
        if state is None or state.dex_id != "raydium-launchlab":
            raise TransactionBuildError("Raydium LaunchLab pool state is missing")
        if not isinstance(raw, bytes) or len(raw) < 367:
            raise TransactionBuildError("Raydium LaunchLab raw pool account is incomplete")
        if raw[:8] != hashlib.sha256(b"account:PoolState").digest()[:8]:
            raise TransactionBuildError("Raydium LaunchLab pool discriminator is invalid")

        config = str(Pubkey.from_bytes(raw[141:173]))
        platform = str(Pubkey.from_bytes(raw[173:205]))
        creator = str(Pubkey.from_bytes(raw[333:365]))
        if state.curve_config != config:
            raise TransactionBuildError("Raydium LaunchLab config does not match pool state")
        if (
            str(Pubkey.from_bytes(raw[205:237])) != state.mint_a
            or str(Pubkey.from_bytes(raw[237:269])) != state.mint_b
            or str(Pubkey.from_bytes(raw[269:301])) != state.vault_a
            or str(Pubkey.from_bytes(raw[301:333])) != state.vault_b
        ):
            raise TransactionBuildError("Raydium LaunchLab pool account fields do not match state")

        token_out = str(pool["token_out"])
        if token_in == state.mint_a and token_out == state.mint_b:
            instruction_name = "sell_exact_in"
            discriminator = bytes((149, 39, 222, 155, 211, 124, 152, 26))
            user_base_mint, user_quote_mint = state.mint_a, state.mint_b
        elif token_in == state.mint_b and token_out == state.mint_a:
            instruction_name = "buy_exact_in"
            discriminator = bytes((250, 234, 13, 123, 213, 156, 19, 236))
            user_base_mint, user_quote_mint = state.mint_a, state.mint_b
        else:
            raise TransactionBuildError("route leg mints do not match Raydium LaunchLab pool")
        programs = accounts.get("token_programs_by_mint") or {}
        base_program, quote_program = programs.get(state.mint_a), programs.get(state.mint_b)
        if not base_program or not quote_program:
            raise TransactionBuildError("Raydium LaunchLab token program owners are unavailable")

        def ata(mint: str, token_program: str) -> str:
            address, _ = Pubkey.find_program_address(
                [
                    bytes(Pubkey.from_string(user)),
                    bytes(Pubkey.from_string(token_program)),
                    bytes(Pubkey.from_string(mint)),
                ],
                Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"),
            )
            return str(address)

        program = Pubkey.from_string(self.program_id)
        authority, _ = Pubkey.find_program_address([b"vault_auth_seed"], program)
        event_authority, _ = Pubkey.find_program_address([b"__event_authority"], program)
        platform_fee_vault, _ = Pubkey.find_program_address(
            [bytes(Pubkey.from_string(platform)), bytes(Pubkey.from_string(state.mint_b))],
            program,
        )
        creator_fee_vault, _ = Pubkey.find_program_address(
            [bytes(Pubkey.from_string(creator)), bytes(Pubkey.from_string(state.mint_b))],
            program,
        )
        metas = (
            AccountMeta(user, True, True),
            AccountMeta(str(authority)),
            AccountMeta(config),
            AccountMeta(platform),
            AccountMeta(str(pool["pool_address"]), False, True),
            AccountMeta(ata(user_base_mint, base_program), False, True),
            AccountMeta(ata(user_quote_mint, quote_program), False, True),
            AccountMeta(state.vault_a, False, True),
            AccountMeta(state.vault_b, False, True),
            AccountMeta(state.mint_a),
            AccountMeta(state.mint_b),
            AccountMeta(base_program),
            AccountMeta(quote_program),
            AccountMeta(str(event_authority)),
            AccountMeta(self.program_id),
            AccountMeta("11111111111111111111111111111111"),
            AccountMeta(str(platform_fee_vault), False, True),
            AccountMeta(str(creator_fee_vault), False, True),
        )
        data = (
            discriminator
            + int(amount_in).to_bytes(8, "little")
            + int(minimum_amount_out).to_bytes(8, "little")
            + (0).to_bytes(8, "little")
        )
        return SwapInstruction(
            self.program_id, metas, data, f"raydium_launchlab_{instruction_name}"
        )


class RaydiumClmmBuilder:
    """Build Raydium CLMM SwapV2 with subscribed tick arrays."""

    protocol = "raydium"
    pool_kind = "clmm"
    program_id = solana_program_id(
        "raydium-clmm", "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK"
    )

    def build_swap(
        self,
        pool: Mapping[str, Any],
        *,
        user: str,
        token_in: str,
        amount_in: int,
        minimum_amount_out: int,
        accounts: Mapping[str, Any],
    ) -> SwapInstruction:
        from solders.pubkey import Pubkey

        state = accounts.get("pool_state")
        if state is None or state.dex_id != "raydium-clmm":
            raise TransactionBuildError("only Raydium CLMM pools are supported by this builder")
        token_out = str(pool["token_out"])
        if token_in == state.mint_a and token_out == state.mint_b:
            input_vault, output_vault = state.vault_a, state.vault_b
        elif token_in == state.mint_b and token_out == state.mint_a:
            input_vault, output_vault = state.vault_b, state.vault_a
        else:
            raise TransactionBuildError("route leg mints do not match Raydium CLMM pool")
        programs = accounts.get("token_programs_by_mint") or {}
        if not programs.get(token_in) or not programs.get(token_out):
            raise TransactionBuildError("Raydium CLMM token program owner is unavailable")
        if not state.fee_config_address or not state.vault_a or not state.vault_b:
            raise TransactionBuildError("Raydium CLMM config or vault accounts are missing")
        pool_key = Pubkey.from_string(str(pool["pool_address"]))
        program_key = Pubkey.from_string(self.program_id)
        observation, _ = Pubkey.find_program_address([b"observation", bytes(pool_key)], program_key)
        tick_arrays = list(accounts.get("tick_arrays") or ())
        if not tick_arrays:
            raise TransactionBuildError("Raydium CLMM has no live tick array accounts")
        direction = -1 if token_in == state.mint_a else 1
        tick_arrays.sort(key=lambda item: direction * int(item["start_index"]))

        def ata(mint: str, token_program: str) -> str:
            derived, _ = Pubkey.find_program_address(
                [
                    bytes(Pubkey.from_string(user)),
                    bytes(Pubkey.from_string(token_program)),
                    bytes(Pubkey.from_string(mint)),
                ],
                Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"),
            )
            return str(derived)

        token_program_id = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
        token_2022_program_id = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
        memo_program_id = "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"
        metas = [
            AccountMeta(user, True, True),
            AccountMeta(state.fee_config_address),
            AccountMeta(str(pool_key), False, True),
            AccountMeta(ata(token_in, programs[token_in]), False, True),
            AccountMeta(ata(token_out, programs[token_out]), False, True),
            AccountMeta(input_vault, False, True),
            AccountMeta(output_vault, False, True),
            AccountMeta(str(observation), False, True),
            AccountMeta(token_program_id),
            AccountMeta(token_2022_program_id),
            AccountMeta(memo_program_id),
            AccountMeta(token_in),
            AccountMeta(token_out),
        ]
        # Raydium's optional bitmap extension precedes all ordered tick arrays.
        bitmap = accounts.get("tick_array_bitmap_extension")
        if bitmap:
            metas.append(AccountMeta(str(bitmap)))
        metas.extend(AccountMeta(str(array["address"]), False, True) for array in tick_arrays)
        data = (
            hashlib.sha256(b"global:swap_v2").digest()[:8]
            + int(amount_in).to_bytes(8, "little")
            + int(minimum_amount_out).to_bytes(8, "little")
            + (0).to_bytes(16, "little")
            + b"\x01"
        )
        return SwapInstruction(self.program_id, tuple(metas), data, "raydium_clmm_swap_v2")


class MeteoraDlmmBuilder:
    """Build Meteora DLMM Swap2 instructions with the official pinned Rust SDK."""

    protocol = "meteora"
    pool_kind = "dlmm"

    def build_swap(
        self,
        pool: Mapping[str, Any],
        *,
        user: str,
        token_in: str,
        amount_in: int,
        minimum_amount_out: int,
        accounts: Mapping[str, Any],
    ) -> SwapInstruction:
        from solders.pubkey import Pubkey

        state = accounts.get("pool_state")
        if state is None or state.dex_id != "meteora-dlmm":
            raise TransactionBuildError("only Meteora DLMM pools are supported by this builder")
        if token_in == state.mint_a:
            token_out = state.mint_b
            user_in_mint, user_out_mint = state.mint_a, state.mint_b
            swap_for_y = True
        elif token_in == state.mint_b:
            token_out = state.mint_a
            user_in_mint, user_out_mint = state.mint_b, state.mint_a
            swap_for_y = False
        else:
            raise TransactionBuildError("route input mint is not in the Meteora DLMM pool")
        if str(pool.get("token_out")) != token_out:
            raise TransactionBuildError("route output mint does not match Meteora DLMM direction")
        programs = accounts.get("token_programs_by_mint") or {}
        if not programs.get(state.mint_a) or not programs.get(state.mint_b):
            raise TransactionBuildError("Meteora DLMM token program owners are unavailable")
        if not state.vault_a or not state.vault_b:
            raise TransactionBuildError("Meteora DLMM reserves are missing")
        arrays = tuple(accounts.get("bin_arrays") or ())
        pool_data = accounts.get("pool_data")
        if not isinstance(pool_data, bytes) or not arrays:
            raise TransactionBuildError("Meteora DLMM raw pool or bin-array accounts are missing")
        bitmap = accounts.get("bitmap_extension") or {}

        def ata(mint: str) -> str:
            token_program = programs.get(mint)
            if not token_program:
                raise TransactionBuildError(f"token program owner is unknown for mint {mint}")
            derived, _ = Pubkey.find_program_address(
                [
                    bytes(Pubkey.from_string(user)),
                    bytes(Pubkey.from_string(token_program)),
                    bytes(Pubkey.from_string(mint)),
                ],
                Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"),
            )
            return str(derived)

        from .meteora_dlmm_instruction_bridge import build_meteora_dlmm_instruction

        return build_meteora_dlmm_instruction(
            pool=str(pool["pool_address"]),
            pool_data=pool_data,
            reserve_x=state.vault_a,
            reserve_y=state.vault_b,
            mint_x=state.mint_a,
            mint_y=state.mint_b,
            user_token_in=ata(user_in_mint),
            user_token_out=ata(user_out_mint),
            user=user,
            token_x_program=programs.get(state.mint_a, ""),
            token_y_program=programs.get(state.mint_b, ""),
            bin_arrays=arrays,
            bitmap_extension=bitmap.get("address"),
            bitmap_extension_data=bitmap.get("data"),
            swap_for_y=swap_for_y,
            amount_in=amount_in,
            min_amount_out=minimum_amount_out,
        )


class MeteoraDammV2Builder:
    """Build Meteora DAMM v2 exact-in swap2 instruction."""

    protocol = "meteora"
    pool_kind = "dynamic_amm"
    program_id = "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG"

    def build_swap(
        self,
        pool: Mapping[str, Any],
        *,
        user: str,
        token_in: str,
        amount_in: int,
        minimum_amount_out: int,
        accounts: Mapping[str, Any],
    ) -> SwapInstruction:
        from solders.pubkey import Pubkey

        state = accounts.get("pool_state")
        if state is None or state.dex_id != "meteora-damm-v2":
            raise TransactionBuildError("only Meteora DAMM v2 pools are supported by this builder")
        token_out = str(pool["token_out"])
        if token_in == state.mint_a and token_out == state.mint_b:
            input_mint, output_mint = state.mint_a, state.mint_b
        elif token_in == state.mint_b and token_out == state.mint_a:
            input_mint, output_mint = state.mint_b, state.mint_a
        else:
            raise TransactionBuildError("route leg mints do not match Meteora DAMM pool")
        if not state.vault_a or not state.vault_b:
            raise TransactionBuildError("Meteora DAMM v2 pool vaults are missing")
        programs = accounts.get("token_programs_by_mint") or {}
        if not programs.get(state.mint_a) or not programs.get(state.mint_b):
            raise TransactionBuildError("Meteora DAMM v2 token program owners are unavailable")

        def ata(mint: str) -> str:
            program = programs[mint]
            derived, _ = Pubkey.find_program_address(
                [
                    bytes(Pubkey.from_string(user)),
                    bytes(Pubkey.from_string(program)),
                    bytes(Pubkey.from_string(mint)),
                ],
                Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"),
            )
            return str(derived)

        pool_key = Pubkey.from_string(str(pool["pool_address"]))
        program_key = Pubkey.from_string(self.program_id)
        pool_authority, _ = Pubkey.find_program_address([b"pool_authority"], program_key)
        event_authority, _ = Pubkey.find_program_address([b"__event_authority"], program_key)
        metas = (
            AccountMeta(str(pool_authority)),
            AccountMeta(str(pool_key), False, True),
            AccountMeta(ata(input_mint), False, True),
            AccountMeta(ata(output_mint), False, True),
            AccountMeta(state.vault_a, False, True),
            AccountMeta(state.vault_b, False, True),
            AccountMeta(state.mint_a),
            AccountMeta(state.mint_b),
            AccountMeta(user, True, True),
            AccountMeta(programs[state.mint_a]),
            AccountMeta(programs[state.mint_b]),
            # Anchor optional account sentinel when no referral is attached.
            AccountMeta(self.program_id),
            AccountMeta(str(event_authority)),
            AccountMeta(self.program_id),
        )
        data = (
            hashlib.sha256(b"global:swap2").digest()[:8]
            + int(amount_in).to_bytes(8, "little")
            + int(minimum_amount_out).to_bytes(8, "little")
            + b"\x00"  # SwapMode::ExactIn
        )
        return SwapInstruction(self.program_id, metas, data, "meteora_damm_v2_swap2")


class MeteoraDynamicBondingCurveBuilder:
    """Build Meteora DBC swap2 instructions for standard virtual pools."""

    protocol = "meteora"
    pool_kind = "dynamic_bonding_curve"
    program_id = "dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN"

    def build_swap(
        self,
        pool: Mapping[str, Any],
        *,
        user: str,
        token_in: str,
        amount_in: int,
        minimum_amount_out: int,
        accounts: Mapping[str, Any],
    ) -> SwapInstruction:
        from solders.pubkey import Pubkey

        state = accounts.get("pool_state")
        if state is None or state.dex_id != "meteora-dbc":
            raise TransactionBuildError("only Meteora DBC virtual pools are supported")
        token_out = str(pool["token_out"])
        if token_in == state.mint_a and token_out == state.mint_b:
            input_mint, output_mint = state.mint_a, state.mint_b
        elif token_in == state.mint_b and token_out == state.mint_a:
            input_mint, output_mint = state.mint_b, state.mint_a
        else:
            raise TransactionBuildError("route leg mints do not match Meteora DBC pool")
        config = state.config_address or state.curve_config
        if not config or not state.vault_a or not state.vault_b:
            raise TransactionBuildError("Meteora DBC config or vault accounts are missing")
        programs = accounts.get("token_programs_by_mint") or {}
        if not programs.get(state.mint_a) or not programs.get(state.mint_b):
            raise TransactionBuildError("Meteora DBC token program owners are unavailable")

        def ata(mint: str) -> str:
            derived, _ = Pubkey.find_program_address(
                [
                    bytes(Pubkey.from_string(user)),
                    bytes(Pubkey.from_string(programs[mint])),
                    bytes(Pubkey.from_string(mint)),
                ],
                Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"),
            )
            return str(derived)

        program_key = Pubkey.from_string(self.program_id)
        pool_authority, _ = Pubkey.find_program_address([b"pool_authority"], program_key)
        event_authority, _ = Pubkey.find_program_address([b"__event_authority"], program_key)
        metas = (
            AccountMeta(str(pool_authority)),
            AccountMeta(config),
            AccountMeta(str(pool["pool_address"]), False, True),
            AccountMeta(ata(input_mint), False, True),
            AccountMeta(ata(output_mint), False, True),
            AccountMeta(state.vault_a, False, True),
            AccountMeta(state.vault_b, False, True),
            AccountMeta(state.mint_a),
            AccountMeta(state.mint_b),
            AccountMeta(user, True, True),
            AccountMeta(programs[state.mint_a]),
            AccountMeta(programs[state.mint_b]),
            # No referral account: Anchor optional-account sentinel.
            AccountMeta(self.program_id),
            AccountMeta(str(event_authority)),
            AccountMeta(self.program_id),
        )
        data = (
            hashlib.sha256(b"global:swap2").digest()[:8]
            + int(amount_in).to_bytes(8, "little")
            + int(minimum_amount_out).to_bytes(8, "little")
            + b"\x00"  # SwapMode::ExactIn
        )
        return SwapInstruction(self.program_id, metas, data, "meteora_dbc_swap2")


def simulate_profitable_route(
    rpc: Any,
    opportunity: Mapping[str, Any],
    *,
    payer: str | None = None,
    builder: RouteInstructionBuilder,
    accounts_by_pool: Mapping[str, Mapping[str, Any]] | None = None,
    transaction_context: Mapping[str, Any] | None = None,
    slippage_bps: int = 50,
    require_profitable: bool = True,
    route_executor_program_id: str | None = None,
) -> dict[str, Any]:
    """Build and simulate a current quoted route; never submit it."""
    payer = payer or os.environ.get("SOLANA_SIMULATION_PAYER", DEFAULT_SIMULATION_PAYER)
    instructions = build_route_instructions(
        opportunity,
        payer=payer,
        builder=builder,
        accounts_by_pool=accounts_by_pool,
        transaction_context=transaction_context,
        slippage_bps=slippage_bps,
        require_profitable=require_profitable,
        route_executor_program_id=route_executor_program_id,
    )
    result = rpc.simulate_instructions(payer, instructions)
    result["instructionLabels"] = [instruction.label for instruction in instructions]
    result["routeExecutionMode"] = (
        "dynamic_cpi_router"
        if route_executor_program_id and len(opportunity.get("legs") or ()) > 1
        else "direct_pool_instructions"
    )
    return result


def build_route_instructions(
    opportunity: Mapping[str, Any],
    *,
    payer: str,
    builder: RouteInstructionBuilder,
    accounts_by_pool: Mapping[str, Mapping[str, Any]] | None = None,
    transaction_context: Mapping[str, Any] | None = None,
    slippage_bps: int = 50,
    require_profitable: bool = True,
    route_executor_program_id: str | None = None,
    minimum_final_output_raw: int | None = None,
    profit_floor_only: bool = False,
    existing_wsol_balance_raw: int | None = None,
    additional_wsol_sources: Iterable[tuple[str, int]] = (),
) -> tuple[SwapInstruction, ...]:
    """Build swap and account-setup instructions for a quoted route."""
    amount_in = opportunity.get("amount_in_raw")
    amount_out = opportunity.get("amount_out_raw")
    if amount_in is None or amount_out is None:
        raise TransactionBuildError("route has no quoted input or output amount")
    if require_profitable and int(amount_out) <= int(amount_in):
        raise TransactionBuildError("route is not currently profitable by its quote")
    legs = opportunity.get("legs")
    if not isinstance(legs, (tuple, list)) or not legs:
        raise TransactionBuildError("route has no quoted swap legs to simulate")
    if accounts_by_pool is None:
        if transaction_context is None:
            raise TransactionBuildError("live transaction account context is required")
        accounts_by_pool = route_account_inputs_from_context(legs, transaction_context)
    return builder.build(
        legs,
        user=payer,
        accounts_by_pool=accounts_by_pool,
        slippage_bps=slippage_bps,
        route_executor_program_id=route_executor_program_id,
        minimum_final_output_raw=minimum_final_output_raw,
        profit_floor_only=profit_floor_only,
        existing_wsol_balance_raw=existing_wsol_balance_raw,
        additional_wsol_sources=additional_wsol_sources,
    )


def route_account_inputs_from_context(
    legs: Iterable[Mapping[str, Any]], context: Mapping[str, Any]
) -> dict[str, dict[str, Any]]:
    """Select raw account bytes and mint programs for builders from monitor context."""
    states = context.get("pool_states") or {}
    accounts = context.get("accounts") or {}
    token_programs = context.get("token_programs_by_mint") or {}
    inputs: dict[str, dict[str, Any]] = {}
    for leg in legs:
        pool_address = str(leg.get("pool_address") or "")
        state = states.get(pool_address)
        pool_account = accounts.get(pool_address)
        if state is None or pool_account is None:
            raise TransactionBuildError(
                f"pool {pool_address or '(missing)'} has no live account snapshot"
            )
        pool_data = pool_account.get("data")
        if not isinstance(pool_data, bytes) or not pool_data:
            raise TransactionBuildError(f"pool {pool_address} has no raw account bytes")
        values: dict[str, Any] = {
            "pool_data": pool_data,
            "pool_state": state,
            "token_programs_by_mint": {
                mint: token_programs[mint]
                for mint in (state.mint_a, state.mint_b)
                if mint in token_programs
            },
        }
        if state.dex_id == "raydium-cpmm":
            values["amm_config"] = state.fee_config_address
        if state.dex_id == "raydium-clmm":
            values["amm_config"] = state.fee_config_address
            values["tick_arrays"] = (context.get("raydium_tick_arrays") or {}).get(
                pool_address, ()
            )
            values["tick_array_bitmap_extension"] = (
                context.get("raydium_tick_array_bitmap_extensions") or {}
            ).get(pool_address)
        if state.dex_id == "meteora-dlmm":
            values["bin_arrays"] = (context.get("meteora_bin_arrays") or {}).get(
                pool_address, ()
            )
            values["bitmap_extension"] = (
                context.get("meteora_bitmap_extensions") or {}
            ).get(pool_address)
        if state.dex_id == "raydium-amm-v4":
            values["market_data"] = (context.get("raydium_v4_market_data") or {}).get(
                pool_address
            )
        if str(leg.get("dex_id", "")).lower() == "pumpswap":
            global_config = context.get("pump_global_config_data")
            if not isinstance(global_config, bytes) or not global_config:
                raise TransactionBuildError("PumpSwap global config snapshot is unavailable")
            base_program = token_programs.get(state.mint_a)
            quote_program = token_programs.get(state.mint_b)
            if not base_program or not quote_program:
                raise TransactionBuildError(
                    f"PumpSwap token program owner is unknown for pool {pool_address}"
                )
            values.update(
                global_config_data=global_config,
                base_token_program=base_program,
                quote_token_program=quote_program,
            )
        inputs[pool_address] = values
    return inputs


def build_route_account_setup(
    user: str,
    legs: Iterable[Mapping[str, Any]],
    token_programs_by_mint: Mapping[str, str],
    *,
    existing_wsol_balance_raw: int | None = None,
    additional_wsol_sources: Iterable[tuple[str, int]] = (),
) -> list[SwapInstruction]:
    """Create idempotent user ATAs and wrap starting SOL for a wSOL route."""
    try:
        from solders.pubkey import Pubkey
    except ImportError as exc:
        raise TransactionBuildError("route setup requires the 'solana-execution' extra") from exc

    rows = tuple(legs)
    if not rows:
        return []
    user_key = Pubkey.from_string(user)
    system_program = "11111111111111111111111111111111"
    associated_program = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
    wsol_mint = "So11111111111111111111111111111111111111112"
    mints = list(dict.fromkeys(
        str(mint)
        for leg in rows
        for mint in (leg.get("token_in"), leg.get("token_out"))
        if mint
    ))
    instructions: list[SwapInstruction] = [
        SwapInstruction(
            "ComputeBudget111111111111111111111111111111",
            (),
            b"\x02" + (1_400_000).to_bytes(4, "little"),
            "set_compute_unit_limit",
        )
    ]
    wsol_ata: str | None = None
    for mint in mints:
        token_program = token_programs_by_mint.get(mint)
        if not token_program:
            raise TransactionBuildError(f"token program owner is unknown for mint {mint}")
        mint_key = Pubkey.from_string(mint)
        token_program_key = Pubkey.from_string(token_program)
        ata, _ = Pubkey.find_program_address(
            [bytes(user_key), bytes(token_program_key), bytes(mint_key)],
            Pubkey.from_string(associated_program),
        )
        instructions.append(
            SwapInstruction(
                associated_program,
                (
                    AccountMeta(user, True, True),
                    AccountMeta(str(ata), False, True),
                    AccountMeta(user),
                    AccountMeta(mint),
                    AccountMeta(system_program),
                    AccountMeta(token_program),
                ),
                b"\x01",
                "create_associated_token_account_idempotent",
            )
        )
        if mint == wsol_mint:
            wsol_ata = str(ata)
    if rows[0].get("token_in") == wsol_mint:
        if wsol_ata is None:
            raise TransactionBuildError("wSOL associated token account was not derived")
        amount_in = int(rows[0].get("amount_in_raw") or 0)
        if amount_in <= 0:
            raise TransactionBuildError("wSOL route input must be positive")
        wsol_deficit = max(
            0, amount_in - max(0, int(existing_wsol_balance_raw or 0))
        )
        wsol_transfer_instructions = []
        for source_address, source_balance_raw in additional_wsol_sources:
            if wsol_deficit <= 0:
                break
            if str(source_address) == wsol_ata:
                continue
            transfer_raw = min(wsol_deficit, max(0, int(source_balance_raw)))
            if transfer_raw <= 0:
                continue
            wsol_transfer_instructions.append(
                SwapInstruction(
                    token_programs_by_mint[wsol_mint],
                    (
                        AccountMeta(str(source_address), False, True),
                        AccountMeta(wsol_ata, False, True),
                        AccountMeta(user, True, False),
                    ),
                    b"\x03" + transfer_raw.to_bytes(8, "little"),
                    "transfer_existing_wsol_to_route_ata",
                )
            )
            wsol_deficit -= transfer_raw
        instructions.extend(wsol_transfer_instructions)
        native_sol_top_up = wsol_deficit
        if native_sol_top_up:
            instructions.append(
                SwapInstruction(
                    system_program,
                    (AccountMeta(user, True, True), AccountMeta(wsol_ata, False, True)),
                    (2).to_bytes(4, "little") + native_sol_top_up.to_bytes(8, "little"),
                    "fund_wrapped_sol_input",
                )
            )
            token_program = token_programs_by_mint[wsol_mint]
            instructions.append(
                SwapInstruction(
                    token_program,
                    (AccountMeta(wsol_ata, False, True),),
                    b"\x11",
                    "sync_native",
                )
            )
    return instructions


def compile_unsigned_transaction(
    payer: str,
    recent_blockhash: str,
    instructions: Iterable[SwapInstruction],
) -> str:
    """Compile instructions into a base64 unsigned v1 transaction for simulation.

    The returned transaction is intentionally unsigned. RPC callers must use
    ``sigVerify=False`` and ``replaceRecentBlockhash=True`` when simulating it.
    """
    rows = tuple(instructions)
    if not rows:
        raise TransactionBuildError("at least one instruction is required")
    try:
        from solders.hash import Hash
        from solders.instruction import AccountMeta as SoldersAccountMeta
        from solders.instruction import Instruction
        from solders.message import MessageV1, TransactionConfig
        from solders.pubkey import Pubkey
        from solders.signature import Signature
        from solders.transaction import VersionedTransaction
    except ImportError as exc:  # keep the quote/discovery-only install lightweight
        raise TransactionBuildError(
            "transaction assembly requires the 'solana-execution' extra (solders)"
        ) from exc

    try:
        payer_key = Pubkey.from_string(payer)
        blockhash = Hash.from_string(recent_blockhash)
        compiled = [
            Instruction(
                Pubkey.from_string(row.program_id),
                bytes(row.data),
                [
                    SoldersAccountMeta(
                        Pubkey.from_string(meta.pubkey), meta.is_signer, meta.is_writable
                    )
                    for meta in row.accounts
                ],
            )
            for row in rows
        ]
        message = MessageV1.try_compile(
            payer_key,
            compiled,
            blockhash,
            TransactionConfig(
                compute_unit_limit=1_400_000,
                loaded_accounts_data_size_limit=64 * 1024 * 1024,
            ),
        )
        if len(message.account_keys) > 64:
            raise TransactionBuildError(
                f"v1 transaction uses {len(message.account_keys)} accounts; limit is 64"
            )
        if len(message.instructions) > 64:
            raise TransactionBuildError(
                f"v1 transaction has {len(message.instructions)} instructions; limit is 64"
            )
        transaction = VersionedTransaction.populate(
            message,
            [Signature.default() for _ in range(message.header.num_required_signatures)],
        )
        serialized = bytes(transaction)
        if len(serialized) > 4096:
            raise TransactionBuildError(
                f"serialized v1 transaction is {len(serialized)} bytes; Solana limit is 4096"
            )
        return base64.b64encode(serialized).decode("ascii")
    except TransactionBuildError:
        raise
    except (ValueError, TypeError) as exc:
        raise TransactionBuildError(f"invalid transaction instruction: {exc}") from exc


def compile_signed_transaction(
    payer_keypair: Any,
    recent_blockhash: str,
    instructions: Iterable[SwapInstruction],
    *,
    compute_unit_limit: int,
) -> tuple[str, str]:
    """Compile and sign a v1 transaction, returning base64 bytes and signature."""
    rows = tuple(instructions)
    if not rows:
        raise TransactionBuildError("at least one instruction is required")
    if not 1 <= compute_unit_limit <= 1_400_000:
        raise TransactionBuildError("compute unit limit must be between 1 and 1,400,000")
    if not callable(getattr(payer_keypair, "pubkey", None)):
        raise TransactionBuildError("a Solana keypair is required to sign the transaction")
    try:
        from solders.hash import Hash
        from solders.instruction import AccountMeta as SoldersAccountMeta
        from solders.instruction import Instruction
        from solders.message import MessageV1, TransactionConfig
        from solders.pubkey import Pubkey
        from solders.transaction import VersionedTransaction
    except ImportError as exc:  # keep the quote/discovery-only install lightweight
        raise TransactionBuildError(
            "transaction assembly requires the 'solana-execution' extra (solders)"
        ) from exc

    try:
        compiled = [
            Instruction(
                Pubkey.from_string(row.program_id),
                bytes(row.data),
                [
                    SoldersAccountMeta(
                        Pubkey.from_string(meta.pubkey), meta.is_signer, meta.is_writable
                    )
                    for meta in row.accounts
                ],
            )
            for row in rows
        ]
        message = MessageV1.try_compile(
            payer_keypair.pubkey(),
            compiled,
            Hash.from_string(recent_blockhash),
            TransactionConfig(
                compute_unit_limit=compute_unit_limit,
                loaded_accounts_data_size_limit=64 * 1024 * 1024,
            ),
        )
        if message.header.num_required_signatures != 1:
            raise TransactionBuildError(
                "route transaction must require only the configured wallet signature"
            )
        if len(message.account_keys) > 64:
            raise TransactionBuildError(
                f"v1 transaction uses {len(message.account_keys)} accounts; limit is 64"
            )
        if len(message.instructions) > 64:
            raise TransactionBuildError(
                f"v1 transaction has {len(message.instructions)} instructions; limit is 64"
            )
        transaction = VersionedTransaction(message, [payer_keypair])
        if not all(transaction.verify_with_results()):
            raise TransactionBuildError("compiled route transaction signature did not verify")
        serialized = bytes(transaction)
        if len(serialized) > 4096:
            raise TransactionBuildError(
                f"serialized v1 transaction is {len(serialized)} bytes; Solana limit is 4096"
            )
        signature = str(transaction.signatures[0])
        return base64.b64encode(serialized).decode("ascii"), signature
    except TransactionBuildError:
        raise
    except (ValueError, TypeError) as exc:
        raise TransactionBuildError(f"invalid signed transaction: {exc}") from exc
