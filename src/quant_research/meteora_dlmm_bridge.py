"""Process bridge to Meteora's pinned official Rust quote implementation."""

from __future__ import annotations

import base64
import json
import os
import subprocess
from pathlib import Path
from typing import Any, Mapping


class MeteoraBridgeUnavailable(ValueError):
    """Raised when official SDK quoting cannot be performed safely."""


def _bridge_binary() -> Path:
    configured = os.environ.get("METEORA_DLMM_BRIDGE")
    if configured:
        return Path(configured)
    release = (
        Path(__file__).resolve().parents[2]
        / "native"
        / "dlmm-quote"
        / "target"
        / "release"
        / "dlmm-quote-bridge"
    )
    debug = release.parents[1] / "debug" / "dlmm-quote-bridge"
    return release if release.is_file() else debug


def quote_exact_in(
    *,
    pool: str,
    amount_in: int,
    swap_for_y: bool,
    timestamp: int,
    slot: int,
    epoch: int,
    lb_pair: bytes,
    bin_arrays: tuple[bytes, ...],
    bitmap_extension: bytes | None,
    mint_x: bytes,
    mint_y: bytes,
    mint_x_owner: str,
    mint_y_owner: str,
    find_max_input: bool = False,
) -> Mapping[str, Any]:
    binary = _bridge_binary()
    if not binary.is_file():
        raise MeteoraBridgeUnavailable(
            "official Meteora Rust bridge is not built; run cargo build --release "
            "--manifest-path native/dlmm-quote/Cargo.toml"
        )

    def encode(value: bytes) -> str:
        return base64.b64encode(value).decode("ascii")

    payload = {
        "pool": pool,
        "amount_in": amount_in,
        "swap_for_y": swap_for_y,
        "timestamp": timestamp,
        "slot": slot,
        "epoch": epoch,
        "lb_pair": encode(lb_pair),
        "bin_arrays": [encode(item) for item in bin_arrays],
        "bitmap_extension": encode(bitmap_extension) if bitmap_extension else None,
        "mint_x": encode(mint_x),
        "mint_y": encode(mint_y),
        "mint_x_owner": mint_x_owner,
        "mint_y_owner": mint_y_owner,
        "find_max_input": find_max_input,
    }
    try:
        result = subprocess.run(
            [str(binary)],
            input=json.dumps(payload),
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise MeteoraBridgeUnavailable(f"official Meteora quote bridge failed: {exc}") from exc
    if result.returncode:
        raise MeteoraBridgeUnavailable(result.stderr.strip() or "Meteora quote failed")
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise MeteoraBridgeUnavailable("Meteora quote bridge returned invalid JSON") from exc
