#!/usr/bin/env python3
"""Manually submit one simulated wSOL route through the local Devnet dashboard.

Example:
    uv run python scripts/execute_devnet_route.py \
      --route-id 'So111...:POOL_A>POOL_B' --input-sol 0.001

The dashboard must be running with SOLANA_CLUSTER=devnet and the desired
SOLANA_DEVNET_ROUTE_EXECUTOR_PROGRAM_ID. It uses
~/.config/solana/id.json by default; set SOLANA_SIGNER_KEYPAIR in the dashboard
environment to choose another keypair. The script previews first and only
submits after the operator types SEND.
"""

from __future__ import annotations

import argparse
import ipaddress
import json
import sys
from decimal import Decimal, InvalidOperation
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
from typing import Any


WSOL_MINT = "So11111111111111111111111111111111111111112"
LAMPORTS_PER_SOL = Decimal(1_000_000_000)


def _post_json(base_url: str, path: str, payload: dict[str, Any]) -> dict[str, Any]:
    request = Request(
        base_url.rstrip("/") + path,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urlopen(request, timeout=90) as response:
            body = json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        try:
            detail = json.loads(exc.read().decode("utf-8")).get("detail")
        except Exception:
            detail = None
        raise RuntimeError(f"dashboard returned HTTP {exc.code}: {detail or exc.reason}") from exc
    except (URLError, TimeoutError) as exc:
        raise RuntimeError(f"could not contact the local dashboard: {exc}") from exc
    if not isinstance(body, dict):
        raise RuntimeError("dashboard returned an invalid JSON response")
    return body


def _get_json(base_url: str, path: str) -> dict[str, Any]:
    request = Request(base_url.rstrip("/") + path, headers={"Accept": "application/json"})
    try:
        with urlopen(request, timeout=10) as response:
            body = json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError) as exc:
        raise RuntimeError(f"could not read dashboard config: {exc}") from exc
    if not isinstance(body, dict):
        raise RuntimeError("dashboard returned an invalid config response")
    return body


def _format_sol(raw_amount: int) -> str:
    return f"{Decimal(raw_amount) / LAMPORTS_PER_SOL:.9f} SOL"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--route-id", required=True, help="current route ID shown by the dashboard")
    parser.add_argument(
        "--input-sol",
        required=True,
        help="exact wSOL input amount in SOL units, with up to 9 decimals",
    )
    parser.add_argument("--slippage-bps", type=int, default=50)
    parser.add_argument("--api-url", default="http://127.0.0.1:8501")
    args = parser.parse_args()

    endpoint = urlsplit(args.api_url)
    if endpoint.scheme not in {"http", "https"} or not endpoint.hostname:
        parser.error("--api-url must be an HTTP(S) URL")
    try:
        loopback = endpoint.hostname.lower() == "localhost" or ipaddress.ip_address(
            endpoint.hostname
        ).is_loopback
    except ValueError:
        loopback = False
    if not loopback:
        parser.error("--api-url must point to localhost; route execution is local-only")
    if not 0 <= args.slippage_bps < 10_000:
        parser.error("--slippage-bps must be between 0 and 9999")
    try:
        input_sol = Decimal(args.input_sol)
    except InvalidOperation:
        parser.error("--input-sol must be a decimal SOL amount")
    input_lamports = input_sol * LAMPORTS_PER_SOL
    if not input_sol.is_finite() or input_lamports <= 0:
        parser.error("--input-sol must be positive and finite")
    if input_lamports != input_lamports.to_integral_value():
        parser.error("--input-sol supports at most 9 decimal places")
    input_amount_raw = int(input_lamports)
    route_id = args.route_id.removeprefix("route=")
    if route_id != args.route_id:
        print("Ignoring the copied log prefix 'route='.")

    try:
        config = _get_json(args.api_url, "/api/config")
        cluster = (config.get("dex") or {}).get("cluster")
        if cluster != "devnet":
            raise RuntimeError(f"dashboard cluster is {cluster!r}; this command requires devnet")

        payload = {
            "route_id": route_id,
            "input_amount_raw": input_amount_raw,
            "slippage_bps": args.slippage_bps,
        }
        preview = _post_json(args.api_url, "/api/dex/routes/prepare-execution", payload)
        simulation = preview.get("simulation") or {}
        if not preview.get("success"):
            raise RuntimeError(
                f"route simulation failed: {simulation.get('err')}\n"
                + "\n".join(simulation.get("logs") or ())
            )
        if simulation.get("startMint") != WSOL_MINT or simulation.get("endMint") != WSOL_MINT:
            raise RuntimeError("this command only submits wSOL-rooted cycle routes")
        if int(simulation.get("amountInRaw") or 0) != input_amount_raw:
            raise RuntimeError("preview input amount did not match the requested amount")

        amount_out_raw = int(simulation.get("amountOutRaw") or 0)
        minimum_output_raw = int(preview.get("minimum_output_raw") or 0)
        print("Devnet route preview")
        print(f"  Route: {route_id}")
        print(f"  Wallet: {preview.get('wallet')}")
        print(f"  Input: {_format_sol(input_amount_raw)}")
        print(f"  Quoted output: {_format_sol(amount_out_raw)}")
        print(f"  Minimum output: {_format_sol(minimum_output_raw)}")
        print(f"  Slippage: {args.slippage_bps} bps")
        print(f"  Simulated compute: {simulation.get('unitsConsumed')} CU")
        print(f"  Execution mode: {simulation.get('routeExecutionMode')}")
        if any(leg.get("dex_id") == "pumpswap" for leg in simulation.get("legs") or ()):
            print(
                "  Possible one-time rent: a missing PumpSwap buyback token account "
                "may be created by this transaction."
            )
        print("  Pools:")
        for leg in simulation.get("legs") or ():
            print(
                f"    {leg.get('dex_id')} / {leg.get('kind')}: "
                f"{leg.get('pool_address')}"
            )

        confirmation = input("Type SEND to submit this one Devnet transaction: ").strip()
        if confirmation != "SEND":
            print("Cancelled; no transaction was submitted.")
            return 0

        result = _post_json(
            args.api_url,
            "/api/dex/routes/execute",
            {
                **payload,
                "minimum_output_raw": minimum_output_raw,
                "wallet": preview.get("wallet"),
                "confirm": True,
            },
        )
        print("Transaction confirmed")
        print(f"  Signature: {result['signature']}")
        print(f"  Status: {result['confirmation']} (slot {result.get('slot')})")
        print(f"  Compute: {result['units_consumed']} / {result['compute_unit_limit']} CU")
        print(f"  Minimum output: {_format_sol(int(result['minimum_output_raw']))}")
        return 0
    except (RuntimeError, KeyError, TypeError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
