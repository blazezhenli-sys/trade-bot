"""Offline bridge to Pump's maintained Rust client for PumpSwap instruction data."""

from __future__ import annotations

import base64
import json
import os
import subprocess
from pathlib import Path
from typing import Any

from .solana_transactions import AccountMeta, SwapInstruction, TransactionBuildError


_NATIVE_DIR = Path(__file__).resolve().parents[2] / "native" / "dlmm-quote"


def _builder_binary() -> Path:
    configured = os.environ.get("PUMP_SWAP_BUILDER")
    if configured:
        path = Path(configured)
        if not path.is_file():
            raise TransactionBuildError(f"PumpSwap builder binary does not exist: {path}")
        return path
    candidates = (
        _NATIVE_DIR / "target" / "release" / "pump-swap-builder",
        _NATIVE_DIR / "target" / "debug" / "pump-swap-builder",
    )
    for path in candidates:
        if path.is_file():
            return path
    try:
        subprocess.run(
            ["cargo", "build", "--bin", "pump-swap-builder"],
            cwd=_NATIVE_DIR,
            check=True,
            capture_output=True,
            text=True,
            timeout=600,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        detail = getattr(exc, "stderr", None) or str(exc)
        raise TransactionBuildError(f"could not build PumpSwap Rust client: {detail}") from exc
    path = _NATIVE_DIR / "target" / "debug" / "pump-swap-builder"
    if not path.is_file():
        raise TransactionBuildError("cargo build completed without producing PumpSwap builder")
    return path


def build_pumpswap_instruction(
    *,
    pool_address: str,
    pool_data: bytes,
    global_config_data: bytes,
    user: str,
    token_in: str,
    base_token_program: str,
    quote_token_program: str,
    amount_in: int,
    minimum_amount_out: int,
) -> tuple[SwapInstruction, str, str]:
    """Build a PumpSwap v2 instruction and return its buyback wallet and quote mint."""
    payload = {
        "pool_address": pool_address,
        "pool_data": base64.b64encode(pool_data).decode("ascii"),
        "global_config_data": base64.b64encode(global_config_data).decode("ascii"),
        "user": user,
        "token_in": token_in,
        "base_token_program": base_token_program,
        "quote_token_program": quote_token_program,
        "amount_in": amount_in,
        "minimum_amount_out": minimum_amount_out,
    }
    try:
        result = subprocess.run(
            [_builder_binary().as_posix()],
            input=json.dumps(payload),
            text=True,
            capture_output=True,
            check=True,
            timeout=30,
        )
        raw: Any = json.loads(result.stdout)
        if not raw.get("buyback_fee_recipient") or not raw.get("quote_mint"):
            raise TransactionBuildError(
                "PumpSwap Rust builder is outdated; rebuild native/dlmm-quote"
            )
        data = base64.b64decode(raw["data"], validate=True)
        accounts = tuple(
            AccountMeta(
                str(account["pubkey"]),
                bool(account["is_signer"]),
                bool(account["is_writable"]),
            )
            for account in raw["accounts"]
        )
        return (
            SwapInstruction(str(raw["program_id"]), accounts, data, str(raw["label"])),
            str(raw["buyback_fee_recipient"]),
            str(raw["quote_mint"]),
        )
    except TransactionBuildError:
        raise
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as exc:
        detail = getattr(exc, "stderr", None) or str(exc)
        raise TransactionBuildError(f"PumpSwap instruction build failed: {detail}") from exc
