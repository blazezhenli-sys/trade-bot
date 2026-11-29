"""Solana transaction assembly primitives for quote-to-RPC simulation.

Protocol adapters produce ordinary Solana instructions; this module is deliberately
limited to compiling them. It never calls sendTransaction or signs with a wallet.
"""

from __future__ import annotations

import base64
import hashlib
import os
from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Protocol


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
    ) -> tuple[SwapInstruction, ...]:
        """Build exact-in swaps from serialized quote legs in route order.

        Each leg must contain its protocol, pool address, input/output mints,
        and raw quoted input/output amounts. Adapter account resolvers should
        provide the protocol's complete required account map.
        """
        if not 0 <= slippage_bps < 10_000:
            raise ValueError("slippage_bps must be between 0 and 9999")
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
            minimum_out = amount_out * (10_000 - slippage_bps) // 10_000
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
        token_programs = {
            mint: program
            for values in accounts_by_pool.values()
            for mint, program in (values.get("token_programs_by_mint") or {}).items()
        }
        setup = build_route_account_setup(user, legs, token_programs)
        return tuple(setup + swaps)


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
        from .pump_swap_bridge import build_pumpswap_instruction

        return build_pumpswap_instruction(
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


class RaydiumCpmmBuilder:
    """Build Raydium CP-Swap exact-in instruction from its confirmed pool state."""

    protocol = "raydium"
    pool_kind = "cpmm"
    program_id = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"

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
    program_id = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"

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
        if not all((state.market, state.market_program, state.open_orders, raw)):
            raise TransactionBuildError("Raydium AMM v4 market account data is incomplete")
        if market.get("owner") != state.market_program:
            raise TransactionBuildError("Raydium AMM v4 market account owner mismatch")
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
            Pubkey.from_string(state.market_program),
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
            AccountMeta(state.market_program),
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
    program_id = "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj"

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
    program_id = "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK"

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
) -> dict[str, Any]:
    """Build and simulate the current best quoted opportunity; never submit it."""
    payer = payer or os.environ.get("SOLANA_SIMULATION_PAYER", DEFAULT_SIMULATION_PAYER)
    amount_in = opportunity.get("amount_in_raw")
    amount_out = opportunity.get("amount_out_raw")
    if amount_in is None or amount_out is None or int(amount_out) <= int(amount_in):
        raise TransactionBuildError("route is not currently profitable by its quote")
    legs = opportunity.get("legs")
    if not isinstance(legs, (tuple, list)) or not legs:
        raise TransactionBuildError("profitable route has no quoted swap legs")
    if accounts_by_pool is None:
        if transaction_context is None:
            raise TransactionBuildError("live transaction account context is required")
        accounts_by_pool = route_account_inputs_from_context(legs, transaction_context)
    instructions = builder.build(
        legs,
        user=payer,
        accounts_by_pool=accounts_by_pool,
        slippage_bps=slippage_bps,
    )
    result = rpc.simulate_instructions(payer, instructions)
    result["instructionLabels"] = [instruction.label for instruction in instructions]
    return result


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
        instructions.append(
            SwapInstruction(
                system_program,
                (AccountMeta(user, True, True), AccountMeta(wsol_ata, False, True)),
                (2).to_bytes(4, "little") + amount_in.to_bytes(8, "little"),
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
    """Compile instructions into base64 legacy transaction bytes for RPC simulation.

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
        from solders.message import Message
        from solders.pubkey import Pubkey
        from solders.transaction import Transaction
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
        message = Message.new_with_blockhash(compiled, payer_key, blockhash)
        transaction = Transaction.new_unsigned(message)
        serialized = bytes(transaction)
        if len(serialized) > 1232:
            raise TransactionBuildError(
                f"serialized transaction is {len(serialized)} bytes; Solana limit is 1232"
            )
        return base64.b64encode(serialized).decode("ascii")
    except TransactionBuildError:
        raise
    except (ValueError, TypeError) as exc:
        raise TransactionBuildError(f"invalid transaction instruction: {exc}") from exc
