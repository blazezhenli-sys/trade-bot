"""Process bridge to Meteora's pinned official Rust quote implementation."""

from __future__ import annotations

import base64
import atexit
import json
import os
import select
import subprocess
import threading
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping


class MeteoraBridgeUnavailable(ValueError):
    """Raised when official SDK quoting cannot be performed safely."""


_BRIDGE_LOCK = threading.Lock()
_BRIDGE_PROCESS: subprocess.Popen[str] | None = None
_SERVER_MODE_SUPPORTED: bool | None = None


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


def _stop_server() -> None:
    global _BRIDGE_PROCESS
    with _BRIDGE_LOCK:
        process = _BRIDGE_PROCESS
        _BRIDGE_PROCESS = None
        if process is None:
            return
        if process.stdin is not None:
            try:
                process.stdin.close()
            except OSError:
                pass
        try:
            process.wait(timeout=1)
        except subprocess.TimeoutExpired:
            process.terminate()
            try:
                process.wait(timeout=1)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


atexit.register(_stop_server)


@lru_cache(maxsize=64)
def _encode_account_bytes(value: bytes) -> str:
    return base64.b64encode(value).decode("ascii")


def _start_server(binary: Path) -> bool:
    """Start a persistent bridge, falling back for an older one-shot binary."""
    global _BRIDGE_PROCESS, _SERVER_MODE_SUPPORTED
    process = subprocess.Popen(
        [str(binary), "--server"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        bufsize=1,
    )
    assert process.stdout is not None
    readable, _, _ = select.select([process.stdout], [], [], 0.5)
    if not readable:
        process.kill()
        process.wait()
        _SERVER_MODE_SUPPORTED = False
        return False
    try:
        ready = json.loads(process.stdout.readline())
    except (json.JSONDecodeError, OSError):
        ready = None
    if not isinstance(ready, dict) or ready.get("ready") is not True:
        process.kill()
        process.wait()
        _SERVER_MODE_SUPPORTED = False
        return False
    _BRIDGE_PROCESS = process
    _SERVER_MODE_SUPPORTED = True
    return True


def _persistent_request(binary: Path, payload: dict[str, Any]) -> Mapping[str, Any] | None:
    """Send one request to the warm bridge; return None for legacy binaries."""
    global _BRIDGE_PROCESS
    with _BRIDGE_LOCK:
        if _SERVER_MODE_SUPPORTED is False:
            return None
        if _BRIDGE_PROCESS is None or _BRIDGE_PROCESS.poll() is not None:
            _BRIDGE_PROCESS = None
            if not _start_server(binary):
                return None
        process = _BRIDGE_PROCESS
        assert process is not None and process.stdin is not None and process.stdout is not None
        try:
            process.stdin.write(json.dumps(payload) + "\n")
            process.stdin.flush()
            readable, _, _ = select.select([process.stdout], [], [], 5)
            if not readable:
                raise TimeoutError("Meteora quote bridge timed out")
            response = json.loads(process.stdout.readline())
        except (BrokenPipeError, OSError, json.JSONDecodeError, TimeoutError) as exc:
            process.kill()
            process.wait()
            _BRIDGE_PROCESS = None
            raise MeteoraBridgeUnavailable(f"official Meteora quote bridge failed: {exc}") from exc
        if not isinstance(response, dict) or response.get("ok") is not True:
            error = response.get("error", "invalid bridge response") if isinstance(response, dict) else "invalid bridge response"
            raise MeteoraBridgeUnavailable(str(error))
        result = response.get("result")
        if not isinstance(result, dict):
            raise MeteoraBridgeUnavailable("Meteora bridge returned an invalid quote result")
        return result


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

    payload = {
        "pool": pool,
        "amount_in": amount_in,
        "swap_for_y": swap_for_y,
        "timestamp": timestamp,
        "slot": slot,
        "epoch": epoch,
        "lb_pair": _encode_account_bytes(lb_pair),
        "bin_arrays": [_encode_account_bytes(item) for item in bin_arrays],
        "bitmap_extension": _encode_account_bytes(bitmap_extension) if bitmap_extension else None,
        "mint_x": _encode_account_bytes(mint_x),
        "mint_y": _encode_account_bytes(mint_y),
        "mint_x_owner": mint_x_owner,
        "mint_y_owner": mint_y_owner,
        "find_max_input": find_max_input,
    }
    try:
        persistent_result = _persistent_request(binary, payload)
        if persistent_result is not None:
            return persistent_result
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
