"""Solana RPC and Raydium CPMM market plumbing.

The discovery API is used only to find pool identities and static metadata.
Executable reserves come from the pool's SPL token vault accounts through
Solana RPC.  No API price or ticker is converted into a bid/ask quote.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import time
import threading
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Iterable, Mapping

import pandas as pd

logger = logging.getLogger(__name__)

from .solana_config import solana_program_id

from .dex import (
    ConstantProductQuoteAdapter,
    ConstantProductState,
    DexProtocol,
    PoolKind,
    PoolMarket,
    PoolMetadata,
    PoolStateSnapshot,
    PumpSwapQuoteAdapter,
    SolanaToken,
    TokenTransferFeeConfig,
    TransferFeeSchedule,
)

RAYDIUM_CPMM_PROGRAM_ID = solana_program_id(
    "raydium-cpmm", "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
)
RAYDIUM_CLMM_PROGRAM_ID = solana_program_id(
    "raydium-clmm", "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK"
)
PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
PUMPSWAP_GLOBAL_CONFIG = "ADyA8hdefvWN2dbGGWFotbzWxrAvLW83WG6QCVXvJKqw"
PUMPSWAP_FEE_CONFIG = "5PHirr8joyTMp9JMm6nW7hNDVyEYdkzDqazxPD7RaTjx"
PUMP_FEES_PROGRAM_ID = "pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojVZ"
PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
WRAPPED_SOL_MINT = "So11111111111111111111111111111111111111112"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDT_MINT = "Es9vMFrzaCERmJfrF4H2FYD4qv8fXfYt4JxY8D9uJc5"
SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
_PDA_MARKER = b"ProgramDerivedAddress"
_ED25519_P = 2**255 - 19
_ED25519_D = (-121665 * pow(121666, _ED25519_P - 2, _ED25519_P)) % _ED25519_P
_BASE58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


class SolanaRpcError(RuntimeError):
    """Raised when a Solana JSON-RPC request fails."""


@dataclass(frozen=True)
class SolanaAccount:
    address: str
    owner: str
    data: bytes
    lamports: int


@dataclass(frozen=True)
class MultipleAccountsResult:
    slot: int
    accounts: tuple[SolanaAccount | None, ...]


@dataclass(frozen=True)
class PumpFeeTier:
    market_cap_threshold: int
    lp_fee_bps: int
    protocol_fee_bps: int
    creator_fee_bps: int

    @property
    def components(self) -> tuple[int, int, int]:
        return self.lp_fee_bps, self.protocol_fee_bps, self.creator_fee_bps


@dataclass(frozen=True)
class PumpSwapFeeConfig:
    flat_fees: tuple[int, int, int]
    fee_tiers: tuple[PumpFeeTier, ...]
    stable_fee_tiers: tuple[PumpFeeTier, ...]

    def fees_for_bonding_curve(self, market_cap: int) -> tuple[int, int]:
        """Return Pump bonding-curve protocol and creator fees for market cap."""

        if market_cap < 0 or not self.fee_tiers:
            raise SolanaRpcError("Pump bonding-curve fee tier is unavailable")
        selected = self.fee_tiers[0]
        for tier in self.fee_tiers:
            if tier.market_cap_threshold > market_cap:
                break
            selected = tier
        return selected.protocol_fee_bps, selected.creator_fee_bps

    def fees_for_pool(
        self, *, canonical: bool, market_cap: int | None, quote_mint: str
    ) -> tuple[int, int, int]:
        if not canonical:
            return self.flat_fees
        if market_cap is None:
            raise SolanaRpcError("PumpSwap canonical-pool market cap is unavailable")
        if quote_mint == WRAPPED_SOL_MINT:
            tiers = self.fee_tiers
        elif quote_mint in {USDC_MINT, USDT_MINT}:
            tiers = self.stable_fee_tiers
        else:
            raise SolanaRpcError("PumpSwap fee tier is unknown for this quote mint")
        if not tiers:
            raise SolanaRpcError("PumpSwap fee schedule is empty")
        selected = tiers[0]
        for tier in tiers:
            if tier.market_cap_threshold > market_cap:
                break
            selected = tier
        return selected.components


def parse_pumpswap_fee_config(data: bytes) -> PumpSwapFeeConfig:
    """Decode the Pump Fees program's Borsh ``FeeConfig`` account."""

    if len(data) < 69 or data[:8] != _anchor_discriminator("FeeConfig"):
        raise SolanaRpcError("PumpSwap FeeConfig is missing or has an invalid discriminator")

    def read_fees(offset: int) -> tuple[tuple[int, int, int], int]:
        if offset + 24 > len(data):
            raise SolanaRpcError("PumpSwap FeeConfig fee fields are truncated")
        fees = tuple(
            int.from_bytes(data[offset + index : offset + index + 8], "little")
            for index in (0, 8, 16)
        )
        if sum(fees) >= 10_000 or any(rate >= 10_000 for rate in fees):
            raise SolanaRpcError("PumpSwap FeeConfig contains invalid fee rates")
        return fees, offset + 24

    flat_fees, offset = read_fees(41)

    def read_tiers(position: int) -> tuple[tuple[PumpFeeTier, ...], int]:
        if position + 4 > len(data):
            raise SolanaRpcError("PumpSwap FeeConfig tier count is truncated")
        count = int.from_bytes(data[position : position + 4], "little")
        position += 4
        if count > 256 or position + count * 40 > len(data):
            raise SolanaRpcError("PumpSwap FeeConfig tier list is invalid or truncated")
        tiers: list[PumpFeeTier] = []
        for _ in range(count):
            threshold = int.from_bytes(data[position : position + 16], "little")
            rates, _ = read_fees(position + 16)
            tiers.append(PumpFeeTier(threshold, *rates))
            position += 40
        thresholds = [tier.market_cap_threshold for tier in tiers]
        if thresholds != sorted(set(thresholds)):
            raise SolanaRpcError("PumpSwap FeeConfig thresholds are not strictly ascending")
        return tuple(tiers), position

    fee_tiers, offset = read_tiers(offset)
    stable_fee_tiers, _ = read_tiers(offset)
    return PumpSwapFeeConfig(flat_fees, fee_tiers, stable_fee_tiers)


def _base58_decode(value: str) -> bytes:
    number = 0
    for char in value:
        try:
            number = number * 58 + _BASE58_ALPHABET.index(char)
        except ValueError as exc:
            raise ValueError(f"invalid base58 value: {value}") from exc
    decoded = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    return b"\x00" * (len(value) - len(value.lstrip("1"))) + decoded


def _base58_encode(value: bytes) -> str:
    number = int.from_bytes(value, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = _BASE58_ALPHABET[remainder] + encoded
    return _BASE58_ALPHABET[0] * (len(value) - len(value.lstrip(b"\x00"))) + (encoded or "")


def _ed25519_is_on_curve(value: bytes) -> bool:
    if len(value) != 32:
        return False
    encoded_y = int.from_bytes(value, "little")
    y = encoded_y & ((1 << 255) - 1)
    if y >= _ED25519_P:
        return False
    x_squared = ((y * y - 1) * pow(_ED25519_D * y * y + 1, _ED25519_P - 2, _ED25519_P)) % _ED25519_P
    x = pow(x_squared, (_ED25519_P + 3) // 8, _ED25519_P)
    if (x * x - x_squared) % _ED25519_P != 0:
        x = (x * pow(2, (_ED25519_P - 1) // 4, _ED25519_P)) % _ED25519_P
    return (x * x - x_squared) % _ED25519_P == 0


def find_program_address(seeds: Iterable[bytes], program_id: str) -> str:
    """Derive a Solana PDA without requiring a Solana SDK dependency."""

    seed_values = tuple(seeds)
    if len(seed_values) > 16 or any(len(seed) > 32 for seed in seed_values):
        raise ValueError("Solana PDA seeds exceed protocol limits")
    program_bytes = _base58_decode(program_id)
    if len(program_bytes) != 32:
        raise ValueError("program id must decode to 32 bytes")
    for bump in range(255, -1, -1):
        digest = hashlib.sha256(
            b"".join(seed_values) + bytes([bump]) + program_bytes + _PDA_MARKER
        ).digest()
        if not _ed25519_is_on_curve(digest):
            return _base58_encode(digest)
    raise ValueError("unable to derive a program address")


def _utc_now() -> pd.Timestamp:
    return pd.Timestamp(datetime.now(timezone.utc))


class SolanaRpcClient:
    """Small synchronous JSON-RPC client for discovery, simulation, and submission."""

    _cache_lock = threading.Lock()
    _genesis_hash_cache: dict[str, str] = {}
    # Rent exemption is a cluster-wide value. Discovery and transaction RPCs
    # may use different endpoints, so do not key this cache by endpoint URL.
    _rent_exemption_cache: dict[tuple[int, str], int] = {}
    _blockhash_cache: dict[tuple[str, str], tuple[str, int, float]] = {}
    _blockhash_refreshers: set[tuple[str, str]] = set()
    _blockhash_refresh_seconds = 15.0
    _blockhash_max_age_seconds = 30.0

    def __init__(self, url: str, *, timeout_seconds: float = 15.0) -> None:
        if not url.startswith(("http://", "https://")):
            raise ValueError("Solana RPC URL must use HTTP or HTTPS")
        self.url = url
        self.timeout_seconds = timeout_seconds
        self._request_id = 0

    def call(self, method: str, params: list[Any]) -> Any:
        self._request_id += 1
        payload = json.dumps(
            {"jsonrpc": "2.0", "id": self._request_id, "method": method, "params": params}
        ).encode()
        request = urllib.request.Request(
            self.url,
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        started = time.perf_counter()
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                body = json.loads(response.read())
        except Exception as exc:
            raise SolanaRpcError(f"{method} failed: {exc}") from exc
        if body.get("error") is not None:
            raise SolanaRpcError(f"{method} failed: {body['error']}")
        if "result" not in body:
            raise SolanaRpcError(f"{method} returned no result")
        self.last_latency_ms = (time.perf_counter() - started) * 1000.0
        return body["result"]

    def latest_blockhash(self, *, commitment: str = "confirmed") -> tuple[str, int]:
        """Return a shared cached recent blockhash, refreshed every 15 seconds."""
        key = (self.url, commitment)
        now = time.monotonic()
        with self._cache_lock:
            cached = self._blockhash_cache.get(key)
        if cached is None:
            value = self._fetch_latest_blockhash(commitment)
            with self._cache_lock:
                cached = self._blockhash_cache.setdefault(key, (*value, time.monotonic()))
        self._ensure_blockhash_refresher(key)
        age = time.monotonic() - cached[2]
        if age > self._blockhash_max_age_seconds:
            # A stale cache must never make a transaction with an expired hash.
            value = self._fetch_latest_blockhash(commitment)
            with self._cache_lock:
                self._blockhash_cache[key] = (*value, time.monotonic())
            cached = self._blockhash_cache[key]
            age = time.monotonic() - cached[2]
        logger.debug("Using cached Solana blockhash: age_seconds=%.2f commitment=%s", age, commitment)
        return cached[0], cached[1]

    def _fetch_latest_blockhash(self, commitment: str) -> tuple[str, int]:
        result = self.call("getLatestBlockhash", [{"commitment": commitment}])
        try:
            value = result["value"]
            return str(value["blockhash"]), int(value["lastValidBlockHeight"])
        except (KeyError, TypeError, ValueError) as exc:
            raise SolanaRpcError("getLatestBlockhash returned an invalid value") from exc

    @classmethod
    def _ensure_blockhash_refresher(cls, key: tuple[str, str]) -> None:
        with cls._cache_lock:
            if key in cls._blockhash_refreshers:
                return
            cls._blockhash_refreshers.add(key)

        def refresh() -> None:
            while True:
                time.sleep(cls._blockhash_refresh_seconds)
                try:
                    # Use a dedicated client so the refresh thread never races
                    # request IDs with a transaction's synchronous RPC calls.
                    client = cls(key[0])
                    value = client._fetch_latest_blockhash(key[1])
                    with cls._cache_lock:
                        cls._blockhash_cache[key] = (*value, time.monotonic())
                except Exception as exc:
                    logger.warning("Solana blockhash cache refresh failed: %s", exc)

        threading.Thread(
            target=refresh,
            name="solana-blockhash-refresh",
            daemon=True,
        ).start()

    def genesis_hash(self) -> str:
        """Return and cache this RPC endpoint's immutable cluster genesis hash."""
        with self._cache_lock:
            cached = self._genesis_hash_cache.get(self.url)
        if cached is not None:
            return cached
        value = self.call("getGenesisHash", [])
        if not isinstance(value, str) or not value:
            raise SolanaRpcError("getGenesisHash returned an invalid value")
        with self._cache_lock:
            return self._genesis_hash_cache.setdefault(self.url, value)

    def cached_genesis_hash(self) -> str:
        with self._cache_lock:
            value = self._genesis_hash_cache.get(self.url)
        if value is None:
            # A transaction-only RPC endpoint may differ from the discovery
            # endpoint and therefore have no warmed entry yet.
            value = self.genesis_hash()
        return value

    def minimum_balance_for_rent_exemption(
        self, data_size: int, *, commitment: str = "confirmed"
    ) -> int:
        """Return a cached rent exemption amount for immutable account sizing."""
        size = int(data_size)
        key = (size, commitment)
        with self._cache_lock:
            cached = self._rent_exemption_cache.get(key)
        if cached is not None:
            return cached
        value = self.call(
            "getMinimumBalanceForRentExemption", [size, {"commitment": commitment}]
        )
        try:
            amount = int(value)
        except (TypeError, ValueError) as exc:
            raise SolanaRpcError("getMinimumBalanceForRentExemption returned an invalid value") from exc
        with self._cache_lock:
            return self._rent_exemption_cache.setdefault(key, amount)

    def cached_minimum_balance_for_rent_exemption(
        self, data_size: int, *, commitment: str = "confirmed"
    ) -> int:
        key = (int(data_size), commitment)
        with self._cache_lock:
            amount = self._rent_exemption_cache.get(key)
        if amount is None:
            raise SolanaRpcError("token-account rent exemption amount has not been preloaded")
        return amount

    def send_transaction(
        self, transaction_base64: str, *, skip_preflight: bool = False
    ) -> str:
        """Submit a signed base64 transaction with RPC preflight enabled."""
        if not transaction_base64:
            raise ValueError("serialized transaction is required")
        signature = self.call(
            "sendTransaction",
            [
                transaction_base64,
                {
                    "encoding": "base64",
                    "skipPreflight": bool(skip_preflight),
                    "preflightCommitment": "confirmed",
                    "maxRetries": 3,
                },
            ],
        )
        if not isinstance(signature, str) or not signature:
            raise SolanaRpcError("sendTransaction returned no signature")
        return signature

    def signature_status(self, signature: str) -> dict[str, Any] | None:
        """Return the latest status for a signature, if the RPC has seen it."""
        result = self.call(
            "getSignatureStatuses", [[signature], {"searchTransactionHistory": True}]
        )
        values = result.get("value") if isinstance(result, dict) else None
        if not isinstance(values, list) or not values:
            raise SolanaRpcError("getSignatureStatuses returned an invalid value")
        status = values[0]
        return status if isinstance(status, dict) else None

    def simulate_transaction(
        self,
        transaction_base64: str,
        *,
        sig_verify: bool = False,
        replace_recent_blockhash: bool = True,
        commitment: str = "processed",
    ) -> dict[str, Any]:
        """Ask the RPC node to execute a serialized transaction without submitting it."""
        if not transaction_base64:
            raise ValueError("serialized transaction is required")
        result = self.call(
            "simulateTransaction",
            [
                transaction_base64,
                {
                    "encoding": "base64",
                    "sigVerify": sig_verify,
                    "replaceRecentBlockhash": replace_recent_blockhash,
                    "commitment": commitment,
                    "innerInstructions": True,
                },
            ],
        )
        value = result.get("value")
        if not isinstance(value, dict):
            raise SolanaRpcError("simulateTransaction returned no value")
        # Keep the RPC response context (including its bank slot) with the
        # simulation result so callers can compare execution state to quotes.
        response = dict(value)
        context = result.get("context")
        if isinstance(context, dict):
            response["context"] = context
        return response

    def simulate_instructions(
        self,
        payer: str,
        instructions: Iterable[Any],
        *,
        recent_blockhash: str | None = None,
        commitment: str = "processed",
    ) -> dict[str, Any]:
        """Compile unsigned instructions and simulate them at the configured RPC."""
        if recent_blockhash is None:
            blockhash_result = self.call(
                "getLatestBlockhash", [{"commitment": commitment}]
            )
            try:
                recent_blockhash = blockhash_result["value"]["blockhash"]
            except (KeyError, TypeError) as exc:
                raise SolanaRpcError("getLatestBlockhash returned no blockhash") from exc
        from .solana_transactions import compile_unsigned_transaction

        encoded = compile_unsigned_transaction(payer, recent_blockhash, instructions)
        return self.simulate_transaction(
            encoded, sig_verify=False, replace_recent_blockhash=True, commitment=commitment
        )

    def get_multiple_accounts(self, addresses: Iterable[str]) -> MultipleAccountsResult:
        address_list = tuple(addresses)
        result = self.call(
            "getMultipleAccounts",
            [address_list, {"encoding": "base64", "commitment": "confirmed"}],
        )
        accounts = []
        for address, raw in zip(address_list, result.get("value", [])):
            if raw is None:
                accounts.append(None)
                continue
            encoded, encoding = raw.get("data", ["", "base64"])
            if encoding != "base64":
                raise SolanaRpcError(f"unexpected account encoding {encoding}")
            accounts.append(
                SolanaAccount(
                    address,
                    raw.get("owner", ""),
                    base64.b64decode(encoded),
                    int(raw.get("lamports", 0)),
                )
            )
        return MultipleAccountsResult(
            int(result.get("context", {}).get("slot", 0)), tuple(accounts)
        )

    def get_program_accounts(
        self, program_id: str, *, filters: list[dict[str, Any]] | None = None
    ) -> tuple[SolanaAccount, ...]:
        """Return program-owned accounts with their raw bytes.

        This is intentionally a thin RPC method.  Discovery code decides what
        account layout is valid; no RPC/API price is interpreted as a quote.
        """

        config: dict[str, Any] = {"encoding": "base64", "commitment": "confirmed"}
        if filters:
            config["filters"] = filters
        result = self.call("getProgramAccounts", [program_id, config])
        accounts: list[SolanaAccount] = []
        for row in result:
            raw = row.get("account", {})
            encoded, encoding = raw.get("data", ["", "base64"])
            if encoding != "base64":
                raise SolanaRpcError(f"unexpected program-account encoding {encoding}")
            accounts.append(
                SolanaAccount(
                    row.get("pubkey", ""),
                    raw.get("owner", ""),
                    base64.b64decode(encoded),
                    int(raw.get("lamports", 0)),
                )
            )
        return tuple(accounts)

    def current_epoch(self) -> int:
        result = self.call("getEpochInfo", [{"commitment": "confirmed"}])
        try:
            return int(result["epoch"])
        except (KeyError, TypeError, ValueError) as exc:
            raise SolanaRpcError("getEpochInfo returned an invalid epoch") from exc

    def recent_prioritization_fees(self, accounts: Iterable[str] = ()) -> tuple[int, ...]:
        # Supplying the route's writable account set makes the RPC sample reflect
        # contention for the accounts that route actually locks.
        params = [list(dict.fromkeys(accounts))] if accounts else []
        result = self.call("getRecentPrioritizationFees", params)
        if not isinstance(result, list):
            raise SolanaRpcError("getRecentPrioritizationFees returned an invalid result")
        fees: list[int] = []
        for row in result:
            try:
                fee = int(row["prioritizationFee"])
            except (KeyError, TypeError, ValueError):
                continue
            if fee >= 0:
                fees.append(fee)
        if not fees:
            raise SolanaRpcError("no recent priority-fee samples are available")
        return tuple(fees)


def token_account_amount(account: SolanaAccount) -> int:
    """Decode the amount field from an SPL Token account."""

    if account.owner not in {SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
        raise SolanaRpcError(f"{account.address} is not an SPL token account")
    if len(account.data) < 72:
        raise SolanaRpcError(f"{account.address} has an invalid token account payload")
    return int.from_bytes(account.data[64:72], "little")


def mint_decimals(account: SolanaAccount) -> int:
    """Decode the decimals byte from an SPL Mint account."""

    if account.owner not in {SPL_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}:
        raise SolanaRpcError(f"{account.address} is not an SPL mint account")
    if len(account.data) < 45:
        raise SolanaRpcError(f"{account.address} has an invalid mint payload")
    return account.data[44]


def parse_token_2022_transfer_fee_config(
    data: bytes,
) -> tuple[TokenTransferFeeConfig | None, bool]:
    """Read the TransferFeeConfig mint extension without guessing on bad bytes.

    The boolean reports whether the extension TLV was parsed completely. A
    valid mint with no TransferFeeConfig has known zero transfer fee; malformed
    extension data remains unknown to callers.
    """

    if len(data) == 82:
        return None, True
    # Extended Token-2022 mints keep the 82-byte base mint layout, pad it to
    # the 165-byte token-account base size, then store AccountType and TLVs.
    if len(data) < 166 or any(data[82:165]) or data[165] != 1:  # AccountType::Mint
        return None, False
    cursor = 166
    config: TokenTransferFeeConfig | None = None
    while cursor < len(data):
        if not any(data[cursor:]):
            break
        if cursor + 4 > len(data):
            return None, False
        extension_type = int.from_bytes(data[cursor : cursor + 2], "little")
        extension_length = int.from_bytes(data[cursor + 2 : cursor + 4], "little")
        cursor += 4
        end = cursor + extension_length
        if extension_type == 0 or end > len(data):
            return None, False
        if extension_type == 1:  # ExtensionType::TransferFeeConfig
            if extension_length != 108:
                return None, False
            older = data[cursor + 72 : cursor + 90]
            newer = data[cursor + 90 : cursor + 108]
            config = TokenTransferFeeConfig(
                TransferFeeSchedule(
                    int.from_bytes(older[0:8], "little"),
                    int.from_bytes(older[8:16], "little"),
                    int.from_bytes(older[16:18], "little"),
                ),
                TransferFeeSchedule(
                    int.from_bytes(newer[0:8], "little"),
                    int.from_bytes(newer[8:16], "little"),
                    int.from_bytes(newer[16:18], "little"),
                ),
            )
        cursor = end
    return config, True


def token_2022_mint_extensions_supported(data: bytes) -> bool:
    """Return whether a Token-2022 mint has only metadata-only extensions.

    Extension IDs are the upstream Token-2022 ExtensionType discriminants:
    MetadataPointer (18) and TokenMetadata (19). Unknown or malformed TLV
    entries fail closed.
    """
    if len(data) == 82:
        return True
    if len(data) < 166 or any(data[82:165]) or data[165] != 1:
        return False
    cursor = 166
    seen: set[int] = set()
    while cursor < len(data):
        if not any(data[cursor:]):
            return True
        if cursor + 4 > len(data):
            return False
        extension_type = int.from_bytes(data[cursor:cursor + 2], "little")
        length = int.from_bytes(data[cursor + 2:cursor + 4], "little")
        end = cursor + 4 + length
        if extension_type not in {18, 19} or extension_type in seen or end > len(data):
            return False
        seen.add(extension_type)
        cursor = end
    return True


def _anchor_discriminator(account_name: str) -> bytes:
    return hashlib.sha256(f"account:{account_name}".encode()).digest()[:8]


@dataclass(frozen=True)
class PumpSwapPoolInfo:
    """Static addresses decoded from a PumpSwap ``Pool`` account."""

    address: str
    base_mint: str
    quote_mint: str
    base_vault: str
    quote_vault: str
    creator: str | None = None
    virtual_quote_reserves: int = 0


class PumpSwapDiscovery:
    """Discover and quote PumpSwap CPMM pools directly from Solana accounts.

    Pool balances are read from the two stored vault accounts.  The program's
    global LP and protocol fees are read from ``GlobalConfig`` each discovery
    pass, so this does not bake a fee from a web page into executable math.
    """

    def __init__(self, rpc: SolanaRpcClient) -> None:
        self.rpc = rpc
        self.adapter = PumpSwapQuoteAdapter()

    def _global_fee_bps(self) -> int:
        account = self.rpc.get_multiple_accounts((PUMPSWAP_GLOBAL_CONFIG,)).accounts[0]
        if account is None or len(account.data) < 56:
            raise SolanaRpcError("PumpSwap GlobalConfig account is unavailable or invalid")
        if account.data[:8] != _anchor_discriminator("GlobalConfig"):
            raise SolanaRpcError("PumpSwap GlobalConfig discriminator mismatch")
        lp_fee = int.from_bytes(account.data[40:48], "little")
        protocol_fee = int.from_bytes(account.data[48:56], "little")
        fee_bps = lp_fee + protocol_fee
        if fee_bps >= 10_000:
            raise SolanaRpcError(f"invalid PumpSwap fee: {fee_bps} bps")
        return fee_bps

    def fee_bps(self) -> int:
        """Return the current global PumpSwap LP plus protocol fee."""

        return self._global_fee_bps()

    def fee_config(self) -> PumpSwapFeeConfig:
        """Read the live PumpSwap fee schedule from its protocol PDA."""

        account = self.rpc.get_multiple_accounts((PUMPSWAP_FEE_CONFIG,)).accounts[0]
        if account is None:
            raise SolanaRpcError("PumpSwap FeeConfig account is unavailable")
        if account.owner != PUMP_FEES_PROGRAM_ID:
            raise SolanaRpcError("PumpSwap FeeConfig account has an unexpected owner")
        return parse_pumpswap_fee_config(account.data)

    @staticmethod
    def _decode_pool(account: SolanaAccount) -> PumpSwapPoolInfo | None:
        data = account.data
        if len(data) < 211 or data[:8] != _anchor_discriminator("Pool"):
            return None
        # Anchor fields: bump, index, creator, base mint, quote mint, LP mint,
        # base vault, quote vault, lp supply.  Only the swap-relevant addresses
        # are retained here.
        return PumpSwapPoolInfo(
            account.address,
            _base58_encode(data[43:75]),
            _base58_encode(data[75:107]),
            _base58_encode(data[139:171]),
            _base58_encode(data[171:203]),
            _base58_encode(data[11:43]),
            int.from_bytes(data[245:261], "little", signed=True) if len(data) >= 261 else 0,
        )

    def discover(self, *, max_pools: int | None = None) -> tuple[PoolMarket, ...]:
        try:
            fee_config = self.fee_config()
        except SolanaRpcError:
            fee_config = None
        accounts = self.rpc.get_program_accounts(
            PUMPSWAP_PROGRAM_ID,
            filters=[
                {
                    "memcmp": {
                        "offset": 0,
                        "bytes": _base58_encode(_anchor_discriminator("Pool")),
                    }
                },
            ],
        )
        pools = [info for account in accounts if (info := self._decode_pool(account)) is not None]
        if max_pools is not None:
            pools = pools[:max_pools]
        if not pools:
            return ()
        mints = tuple({mint for pool in pools for mint in (pool.base_mint, pool.quote_mint)})
        mint_accounts = self.rpc.get_multiple_accounts(mints).accounts
        decimals = {
            mint: mint_decimals(account)
            for mint, account in zip(mints, mint_accounts)
            if account is not None
        }
        mint_supply = {
            mint: int.from_bytes(account.data[36:44], "little")
            for mint, account in zip(mints, mint_accounts)
            if account is not None and len(account.data) >= 44
        }
        try:
            current_epoch = self.rpc.current_epoch()
        except SolanaRpcError:
            current_epoch = None

        def token_for(mint: str, account: SolanaAccount) -> SolanaToken:
            if account.owner == TOKEN_2022_PROGRAM_ID and not token_2022_mint_extensions_supported(account.data):
                return SolanaToken(mint, decimals[mint], transfer_fee_known=False, token_program=account.owner)
            if account.owner == SPL_TOKEN_PROGRAM_ID:
                return SolanaToken(mint, decimals[mint], token_program=account.owner)
            if account.owner != TOKEN_2022_PROGRAM_ID:
                return SolanaToken(mint, decimals[mint], transfer_fee_known=False, token_program=account.owner)
            transfer_config, parsed = parse_token_2022_transfer_fee_config(account.data)
            if transfer_config is None:
                return SolanaToken(
                    mint,
                    decimals[mint],
                    transfer_fee_known=parsed,
                    token_program=account.owner,
                )
            if current_epoch is None:
                return SolanaToken(mint, decimals[mint], transfer_fee_known=False)
            return SolanaToken(
                mint,
                decimals[mint],
                transfer_fee_config=transfer_config,
                transfer_fee_epoch=current_epoch,
                transfer_fee_known=parsed,
                token_program=account.owner,
            )

        vaults = tuple(vault for pool in pools for vault in (pool.base_vault, pool.quote_vault))
        balances = self.rpc.get_multiple_accounts(vaults)
        markets: list[PoolMarket] = []
        for pool, base_account, quote_account in zip(
            pools, balances.accounts[::2], balances.accounts[1::2]
        ):
            if base_account is None or quote_account is None:
                continue
            if pool.base_mint not in decimals or pool.quote_mint not in decimals:
                continue
            reserve_a = token_account_amount(base_account)
            reserve_b = token_account_amount(quote_account)
            if reserve_a <= 0 or reserve_b <= 0:
                continue
            fees = None
            if fee_config is not None and pool.creator is not None:
                try:
                    canonical_creator = find_program_address(
                        [b"pool-authority", _base58_decode(pool.base_mint)], PUMP_PROGRAM_ID
                    )
                    canonical = pool.creator == canonical_creator
                    effective_quote_reserve = reserve_b + pool.virtual_quote_reserves
                    market_cap = (
                        mint_supply[pool.base_mint] * effective_quote_reserve // reserve_a
                        if canonical
                        and effective_quote_reserve > 0
                        and pool.base_mint in mint_supply
                        else None
                    )
                    fees = fee_config.fees_for_pool(
                        canonical=canonical,
                        market_cap=market_cap,
                        quote_mint=pool.quote_mint,
                    )
                except (SolanaRpcError, ValueError):
                    fees = None
            components = (
                {"lp": fees[0], "protocol": fees[1], "creator": fees[2]}
                if fees is not None
                else None
            )
            metadata = PoolMetadata(
                pool.address,
                DexProtocol.PUMPSWAP,
                PoolKind.CPMM,
                token_for(pool.base_mint, mint_accounts[mints.index(pool.base_mint)]),
                token_for(pool.quote_mint, mint_accounts[mints.index(pool.quote_mint)]),
                sum(fees) if fees is not None else None,
                metadata={
                    "vault_a": pool.base_vault,
                    "vault_b": pool.quote_vault,
                    "source": "pumpswap_rpc",
                    "fee_source": "pumpswap-fee-config" if fees is not None else None,
                    "fee_components_bps": components,
                },
            )
            markets.append(
                PoolMarket(
                    metadata,
                    PoolStateSnapshot(
                        balances.slot,
                        _utc_now(),
                        ConstantProductState(reserve_a, reserve_b, pool.virtual_quote_reserves),
                    ),
                    self.adapter,
                )
            )
        return tuple(markets)


class RaydiumCpmmDiscovery:
    """Discover Raydium CPMM pools, then source reserves from Solana RPC."""

    def __init__(
        self,
        rpc: SolanaRpcClient,
        *,
        api_base_url: str = "https://api-v3.raydium.io",
        page_size: int = 1000,
    ) -> None:
        if not 1 <= page_size <= 1000:
            raise ValueError("Raydium page size must be between 1 and 1000")
        self.rpc = rpc
        self.api_base_url = api_base_url.rstrip("/")
        self.page_size = page_size
        self.adapter = ConstantProductQuoteAdapter()

    def _api_page(self, page: int) -> dict[str, Any]:
        query = urllib.parse.urlencode(
            {
                "poolType": "standard",
                "poolSortField": "liquidity",
                "sortType": "desc",
                "pageSize": self.page_size,
                "page": page,
            }
        )
        request = urllib.request.Request(
            f"{self.api_base_url}/pools/info/list?{query}",
            headers={"User-Agent": "quant-research/0.1"},
        )
        try:
            with urllib.request.urlopen(request, timeout=self.rpc.timeout_seconds) as response:
                payload = json.loads(response.read())
        except Exception as exc:
            raise SolanaRpcError(f"Raydium pool discovery failed: {exc}") from exc
        if not payload.get("success"):
            raise SolanaRpcError(f"Raydium pool discovery failed: {payload}")
        return payload.get("data", {})

    def _api_ids(self, pool_addresses: Iterable[str]) -> list[Mapping[str, Any]]:
        addresses = tuple(address for address in pool_addresses if address)
        if not addresses:
            return []
        query = urllib.parse.urlencode({"ids": ",".join(addresses)})
        request = urllib.request.Request(
            f"{self.api_base_url}/pools/info/ids?{query}",
            headers={"User-Agent": "quant-research/0.1"},
        )
        try:
            with urllib.request.urlopen(request, timeout=self.rpc.timeout_seconds) as response:
                payload = json.loads(response.read())
        except Exception as exc:
            raise SolanaRpcError(f"Raydium pool fee lookup failed: {exc}") from exc
        if not payload.get("success"):
            raise SolanaRpcError(f"Raydium pool fee lookup failed: {payload}")
        rows = payload.get("data", [])
        return [row for row in rows if isinstance(row, Mapping)] if isinstance(rows, list) else []

    def fee_rates(self, pool_addresses: Iterable[str]) -> dict[str, int]:
        """Read per-pool feeRate metadata for Raydium CPMM and CLMM pools."""

        targets = {address for address in pool_addresses if address}
        if not targets:
            return {}
        rates: dict[str, int] = {}
        sorted_targets = sorted(targets)
        for offset in range(0, len(sorted_targets), 100):
            addresses = sorted_targets[offset : offset + 100]
            rows = self._api_ids(addresses)
            for row in rows:
                if not isinstance(row, Mapping) or str(row.get("programId")) not in {
                    RAYDIUM_CPMM_PROGRAM_ID,
                    RAYDIUM_CLMM_PROGRAM_ID,
                }:
                    continue
                address = str(row.get("id") or "")
                if address not in targets or row.get("feeRate") is None:
                    continue
                try:
                    fee_rate = float(row["feeRate"])
                except (TypeError, ValueError):
                    continue
                fee_bps = round(fee_rate * 10_000)
                if 0 <= fee_bps < 10_000:
                    rates[address] = fee_bps
        return rates

    def discover(self, *, max_pages: int | None = None) -> tuple[PoolMarket, ...]:
        markets: list[PoolMarket] = []
        page = 1
        while max_pages is None or page <= max_pages:
            data = self._api_page(page)
            rows = data.get("data", [])
            if not rows:
                break
            for row in rows:
                if not self._is_cpmm(row):
                    continue
                market = self._load_market(row)
                if market is not None:
                    markets.append(market)
            if not data.get("hasNextPage"):
                break
            page += 1
        return tuple(markets)

    @staticmethod
    def _is_cpmm(row: Mapping[str, Any]) -> bool:
        pool_types = {str(value).lower() for value in row.get("pooltype", [])}
        return str(row.get("programId")) == RAYDIUM_CPMM_PROGRAM_ID and "cpmm" in pool_types

    def _load_market(self, row: Mapping[str, Any]) -> PoolMarket | None:
        pool_address = str(row.get("id", ""))
        mint_a = row.get("mintA") or {}
        mint_b = row.get("mintB") or {}
        address_a = str(mint_a.get("address", ""))
        address_b = str(mint_b.get("address", ""))
        if not pool_address or not address_a or not address_b:
            return None
        token_a = SolanaToken(address_a, int(mint_a.get("decimals", 0)), mint_a.get("symbol"))
        token_b = SolanaToken(address_b, int(mint_b.get("decimals", 0)), mint_b.get("symbol"))
        vault_a = find_program_address(
            [b"pool_vault", _base58_decode(pool_address), _base58_decode(address_a)],
            RAYDIUM_CPMM_PROGRAM_ID,
        )
        vault_b = find_program_address(
            [b"pool_vault", _base58_decode(pool_address), _base58_decode(address_b)],
            RAYDIUM_CPMM_PROGRAM_ID,
        )
        account_result = self.rpc.get_multiple_accounts((vault_a, vault_b))
        if len(account_result.accounts) != 2 or any(
            account is None for account in account_result.accounts
        ):
            return None
        reserve_a = token_account_amount(account_result.accounts[0])
        reserve_b = token_account_amount(account_result.accounts[1])
        if reserve_a <= 0 or reserve_b <= 0:
            return None
        if row.get("feeRate") is None:
            return None
        try:
            fee_bps = round(float(row["feeRate"]) * 10_000)
        except (TypeError, ValueError):
            return None
        if not 0 <= fee_bps < 10_000:
            return None
        metadata = PoolMetadata(
            pool_address,
            DexProtocol.RAYDIUM,
            PoolKind.CPMM,
            token_a,
            token_b,
            fee_bps,
            liquidity_usd=float(row["tvl"]) if row.get("tvl") is not None else None,
            metadata={"vault_a": vault_a, "vault_b": vault_b, "source": "raydium_api_v3"},
        )
        snapshot = PoolStateSnapshot(
            account_result.slot,
            _utc_now(),
            ConstantProductState(reserve_a, reserve_b),
        )
        return PoolMarket(metadata, snapshot, self.adapter)

    def refresh_market(self, market: PoolMarket) -> PoolMarket:
        metadata = market.metadata.metadata or {}
        vaults = (metadata.get("vault_a"), metadata.get("vault_b"))
        if not all(isinstance(value, str) for value in vaults):
            raise SolanaRpcError(f"Raydium market {market.metadata.address} has no vault metadata")
        result = self.rpc.get_multiple_accounts(vaults)
        if any(account is None for account in result.accounts):
            raise SolanaRpcError(f"Raydium market {market.metadata.address} vault is missing")
        state = ConstantProductState(
            token_account_amount(result.accounts[0]),
            token_account_amount(result.accounts[1]),
        )
        return PoolMarket(
            market.metadata,
            PoolStateSnapshot(result.slot, _utc_now(), state),
            market.adapter,
        )


AccountUpdateHandler = Callable[[str, int, bytes], Awaitable[None]]


class SolanaAccountWatcher:
    """Reconnectable accountSubscribe watcher for pool/vault state updates."""

    def __init__(self, websocket_url: str, *, reconnect_delay: float = 1.0) -> None:
        self.websocket_url = websocket_url
        self.reconnect_delay = reconnect_delay

    async def run(
        self,
        addresses: Iterable[str],
        on_update: AccountUpdateHandler,
        stop_event: asyncio.Event,
    ) -> None:
        try:
            from websockets.asyncio.client import connect
        except ImportError as exc:
            raise RuntimeError("websockets is required for Solana account monitoring") from exc
        address_list = tuple(dict.fromkeys(addresses))
        if not address_list:
            return
        while not stop_event.is_set():
            try:
                async with connect(
                    self.websocket_url,
                    ping_interval=20,
                    ping_timeout=60,
                ) as socket:
                    subscriptions: dict[int, str] = {}
                    for request_id, address in enumerate(address_list, start=1):
                        await socket.send(
                            json.dumps(
                                {
                                    "jsonrpc": "2.0",
                                    "id": request_id,
                                    "method": "accountSubscribe",
                                    "params": [
                                        address,
                                        {"encoding": "base64", "commitment": "processed"},
                                    ],
                                }
                            )
                        )
                    while not stop_event.is_set():
                        message = json.loads(await asyncio.wait_for(socket.recv(), timeout=30))
                        if message.get("method") != "accountNotification":
                            if "result" in message and isinstance(message["result"], int):
                                subscriptions[message.get("id")] = address_list[message["id"] - 1]
                            continue
                        params = message.get("params", {})
                        result = params.get("result", {})
                        value = result.get("value") or {}
                        encoded, encoding = value.get("data", ["", "base64"])
                        if encoding != "base64":
                            continue
                        subscription = params.get("subscription")
                        address = subscriptions.get(subscription)
                        if address is None:
                            continue
                        await on_update(
                            address,
                            int(result.get("context", {}).get("slot", 0)),
                            base64.b64decode(encoded),
                        )
            except asyncio.CancelledError:
                raise
            except Exception:
                if not stop_event.is_set():
                    await asyncio.sleep(self.reconnect_delay)
