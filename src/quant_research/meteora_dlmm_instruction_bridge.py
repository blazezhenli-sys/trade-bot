"""Bridge to the pinned Meteora Rust SDK's generated DLMM instruction client."""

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
    configured = os.environ.get("METEORA_DLMM_BUILDER")
    if configured:
        path = Path(configured)
        if not path.is_file():
            raise TransactionBuildError(f"Meteora DLMM builder binary does not exist: {path}")
        return path
    candidates = (
        _NATIVE_DIR / "target" / "release" / "meteora-dlmm-builder",
        _NATIVE_DIR / "target" / "debug" / "meteora-dlmm-builder",
    )
    for path in candidates:
        if path.is_file():
            return path
    try:
        subprocess.run(
            ["cargo", "build", "--bin", "meteora-dlmm-builder"],
            cwd=_NATIVE_DIR,
            check=True,
            capture_output=True,
            text=True,
            timeout=600,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        detail = getattr(exc, "stderr", None) or str(exc)
        raise TransactionBuildError(f"could not build Meteora DLMM client: {detail}") from exc
    path = _NATIVE_DIR / "target" / "debug" / "meteora-dlmm-builder"
    if not path.is_file():
        raise TransactionBuildError("cargo build completed without Meteora DLMM builder")
    return path


def build_meteora_dlmm_instruction(**values: Any) -> SwapInstruction:
    payload = dict(values)
    payload["pool_data"] = base64.b64encode(payload["pool_data"]).decode("ascii")
    if payload.get("bitmap_extension_data"):
        payload["bitmap_extension_data"] = base64.b64encode(
            payload["bitmap_extension_data"]
        ).decode("ascii")
    payload["bin_arrays"] = [
        {"data": base64.b64encode(array["data"]).decode("ascii")}
        for array in payload["bin_arrays"]
    ]
    try:
        result = subprocess.run(
            [_builder_binary().as_posix()],
            input=json.dumps(payload),
            text=True,
            capture_output=True,
            check=True,
            timeout=30,
        )
        raw = json.loads(result.stdout)
        return SwapInstruction(
            str(raw["program_id"]),
            tuple(
                AccountMeta(
                    str(meta["pubkey"]),
                    bool(meta["is_signer"]),
                    bool(meta["is_writable"]),
                )
                for meta in raw["accounts"]
            ),
            base64.b64decode(raw["data"], validate=True),
            str(raw["label"]),
        )
    except TransactionBuildError:
        raise
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as exc:
        detail = getattr(exc, "stderr", None) or str(exc)
        raise TransactionBuildError(f"Meteora DLMM instruction build failed: {detail}") from exc
