"""RPC-backed, chain-neutral EVM market discovery provider.

Discovery reads factory creation logs and pool state directly from JSON-RPC.
The protocol adapters own event decoding and pool-state interpretation.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import sqlite3
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

logger = logging.getLogger(__name__)

BASE_WETH = "0x4200000000000000000000000000000000000006"


def _cycle_pool_ids(pools: list[dict[str, Any]], max_hops: int) -> set[str]:
    """Return valid pool IDs in bounded cycles rooted at Base wETH."""
    adjacency: dict[str, list[tuple[str, str]]] = {}
    for pool in pools:
        if not pool.get("validation", {}).get("valid", True):
            continue
        left, right, pool_id = pool["token0"].lower(), pool["token1"].lower(), pool["id"]
        if left == right:
            continue
        adjacency.setdefault(left, []).append((right, pool_id))
        adjacency.setdefault(right, []).append((left, pool_id))

    included: set[str] = set()
    root = BASE_WETH

    def walk(token: str, path: tuple[str, ...]) -> None:
        if len(path) >= max_hops:
            return
        for target, pool_id in adjacency.get(token, ()):
            if pool_id in path:
                continue
            if target == root and path:
                included.update((*path, pool_id))
            elif target != root:
                walk(target, (*path, pool_id))

    walk(root, ())
    return included


def _word(data: str, index: int) -> int:
    raw = data[2:] if data.startswith("0x") else data
    start = index * 64
    return int(raw[start : start + 64], 16)


def _address(value: int) -> str:
    return "0x" + format(value, "040x")


class JsonRpcClient:
    """Minimal synchronous JSON-RPC client, injectable for tests."""

    def __init__(self, url: str, timeout: float = 15, transport: Any = None) -> None:
        self.url, self.timeout = url, timeout
        self.transport = transport
        self._request_id = 0

    def call(self, method: str, params: list[Any]) -> Any:
        self._request_id += 1
        body = json.dumps(
            {"jsonrpc": "2.0", "id": self._request_id, "method": method, "params": params}
        ).encode()
        if self.transport:
            response = self.transport(self.url, body, self.timeout)
            payload = json.loads(response) if isinstance(response, (str, bytes)) else response
        else:
            request = urllib.request.Request(
                self.url, data=body, headers={"Content-Type": "application/json"}
            )
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                payload = json.loads(response.read())
        if "error" in payload:
            raise RuntimeError(f"EVM RPC {method} failed: {payload['error']}")
        return payload["result"]


class ProtocolAdapter(Protocol):
    protocol_id: str
    factory: str
    event_topic: str

    def decode_pool(
        self, log: dict[str, Any], rpc: JsonRpcClient, chain_id: str
    ) -> dict[str, Any] | None: ...
    def quote(
        self, pool: dict[str, Any], token_in: str, amount_in: int, rpc: JsonRpcClient
    ) -> dict[str, Any]: ...


@dataclass
class UniswapV3Adapter:
    factory: str = "0x33128a8fC17869897dcE68Ed026d694621f6FDfD"
    quoter: str = "0x3d4e44eb1374240ce5f1b871ab261cd16335b76a"
    protocol_id: str = "uniswap_v3"
    event_topic: str = "0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118"

    def decode_pool(
        self, log: dict[str, Any], rpc: JsonRpcClient, chain_id: str
    ) -> dict[str, Any] | None:
        topics, data = log.get("topics", []), log.get("data", "0x")
        if len(topics) < 4:
            return None
        token0, token1 = "0x" + topics[1][-40:], "0x" + topics[2][-40:]
        fee = int(topics[3], 16)
        # PoolCreated data is (int24 tickSpacing, address pool).
        tick_spacing = _word(data, 0)
        if tick_spacing & (1 << 23):
            tick_spacing -= 1 << 24
        pool = _address(_word(data, 1))
        return {
            "id": f"{chain_id}:{self.protocol_id}:{pool.lower()}",
            "chain_id": chain_id,
            "protocol": self.protocol_id,
            "address": pool,
            "token0": token0.lower(),
            "token1": token1.lower(),
            "fee": fee,
            "liquidity": None,
            "metadata": {"tick_spacing": tick_spacing},
        }

    def quote(self, pool: dict[str, Any], token_in: str, amount_in: int, rpc: JsonRpcClient) -> dict[str, Any]:
        token_out = pool["token1"] if token_in.lower() == pool["token0"].lower() else pool["token0"]
        args = (int(token_in, 16), int(token_out, 16), amount_in, int(pool["fee"]), 0)
        calldata = "0xc6a5026a" + "".join(format(value, "064x") for value in args)
        result = rpc.call("eth_call", [{"to": self.quoter, "data": calldata}, "latest"])
        return {"status": "quoted", "amount_in": amount_in,
                "amount_out": int(result[2:66], 16), "token_in": token_in,
                "token_out": token_out, "pool_id": pool["id"]}

@dataclass
class UniswapV2Adapter:
    """Uniswap V2 compatible PairCreated factory event decoder."""

    factory: str
    protocol_id: str = "uniswap_v2"
    event_topic: str = "0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9"

    def decode_pool(self, log: dict[str, Any], rpc: JsonRpcClient, chain_id: str) -> dict[str, Any] | None:
        topics = log.get("topics", [])
        if len(topics) < 3 or len(log.get("data", "0x")) < 130:
            return None
        token0, token1 = "0x" + topics[1][-40:], "0x" + topics[2][-40:]
        pair = _address(_word(log["data"], 0))
        return {"id": f"{chain_id}:{self.protocol_id}:{pair.lower()}", "chain_id": chain_id,
                "protocol": self.protocol_id, "address": pair, "token0": token0.lower(),
                "token1": token1.lower(), "fee": None, "liquidity": None,
                "metadata": {"pair_index": _word(log["data"], 1)}}

    def quote(self, pool: dict[str, Any], token_in: str, amount_in: int, rpc: JsonRpcClient) -> dict[str, Any]:
        token_in = token_in.lower()
        if token_in not in (pool["token0"].lower(), pool["token1"].lower()):
            raise ValueError("token_in is not in pool")
        result = rpc.call("eth_call", [{"to": pool["address"], "data": "0x0902f1ac"}, "latest"])
        reserve0, reserve1 = _word(result, 0), _word(result, 1)
        reserve_in, reserve_out = (reserve0, reserve1) if token_in == pool["token0"].lower() else (reserve1, reserve0)
        amount_with_fee = amount_in * 997
        amount_out = amount_with_fee * reserve_out // (reserve_in * 1000 + amount_with_fee)
        return {"status": "quoted", "amount_in": amount_in, "amount_out": amount_out,
                "token_in": token_in, "token_out": pool["token1"].lower() if token_in == pool["token0"].lower() else pool["token0"].lower(),
                "pool_id": pool["id"]}


@dataclass
class AerodromeSlipstreamAdapter(UniswapV3Adapter):
    """Slipstream indexes tick spacing, not fee, in PoolCreated."""

    protocol_id: str = "aerodrome_slipstream"
    quoter: str = "0x254cf9e1e6e233aa1ac962cb9b05b2cfeaae15b0"

    def decode_pool(self, log: dict[str, Any], rpc: JsonRpcClient, chain_id: str) -> dict[str, Any] | None:
        topics, data = log.get("topics", []), log.get("data", "0x")
        if len(topics) < 4 or len(data) < 66:
            return None
        pool = _address(_word(data, 0))
        spacing = int(topics[3], 16)
        if spacing & (1 << 23):
            spacing -= 1 << 24
        token0, token1 = "0x" + topics[1][-40:], "0x" + topics[2][-40:]
        return {"id": f"{chain_id}:{self.protocol_id}:{pool.lower()}", "chain_id": chain_id,
                "protocol": self.protocol_id, "address": pool, "token0": token0.lower(),
                "token1": token1.lower(), "fee": None, "liquidity": None,
                "metadata": {"tick_spacing": spacing}}


    def quote(
        self, pool: dict[str, Any], token_in: str, amount_in: int, rpc: JsonRpcClient
    ) -> dict[str, Any]:
        token_out = pool["token1"] if token_in.lower() == pool["token0"].lower() else pool["token0"]
        args = (int(token_in, 16), int(token_out, 16), amount_in,
                int(pool["metadata"]["tick_spacing"]), 0)
        calldata = "0x9e7defe6" + "".join(format(value, "064x") for value in args)
        result = rpc.call("eth_call", [{"to": self.quoter, "data": calldata}, "latest"])
        return {
            "status": "quoted",
            "amount_in": amount_in,
            "amount_out": int(result[2:66], 16),
            "token_in": token_in,
            "token_out": token_out,
            "pool_id": pool["id"],
        }


@dataclass
class UniswapV4Adapter:
    """Uniswap v4 singleton PoolManager Initialize event decoder and quoter."""

    factory: str = "0x498581ff718922c3f8e6a244956af099b2652b2b"
    quoter: str = "0x0d5e0f971ed27fbff6c2837bf31316121532048d"
    state_view: str = "0xa3c0c9b65bad0b08107aa264b0f3db444b867a71"
    protocol_id: str = "uniswap_v4"
    event_topic: str = "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438"

    def decode_pool(self, log: dict[str, Any], rpc: JsonRpcClient, chain_id: str) -> dict[str, Any] | None:
        topics, data = log.get("topics", []), log.get("data", "0x")
        if len(topics) < 4 or len(data) < 2 + 5 * 64:
            return None
        pool_id, token0, token1 = topics[1], "0x" + topics[2][-40:], "0x" + topics[3][-40:]
        fee, spacing, hooks = _word(data, 0), _word(data, 1), _address(_word(data, 2))
        return {"id": f"{chain_id}:{self.protocol_id}:{pool_id.lower()}", "chain_id": chain_id,
                "protocol": self.protocol_id, "address": self.factory, "pool_id": pool_id,
                "token0": token0.lower(), "token1": token1.lower(), "fee": fee,
                "liquidity": None, "metadata": {"tick_spacing": spacing, "hooks": hooks}}

    def quote(self, pool: dict[str, Any], token_in: str, amount_in: int, rpc: JsonRpcClient) -> dict[str, Any]:
        zero_for_one = token_in.lower() == pool["token0"].lower()
        # V4 QuoterV2 quoteExactInputSingle((PoolKey,bool,uint128,uint160,bytes))
        key = (int(pool["token0"], 16), int(pool["token1"], 16), int(pool["fee"]),
               int(pool["metadata"]["tick_spacing"]), int(pool["metadata"]["hooks"], 16))
        # ABI encode the single dynamic tuple argument, including the empty hookData tail.
        params = (32,) + key + (int(zero_for_one), amount_in, 256, 0)
        calldata = "0xaa9d21cb" + "".join(format(value, "064x") for value in params)
        result = rpc.call("eth_call", [{"to": self.quoter, "data": calldata}, "latest"])
        return {"status": "quoted", "amount_in": amount_in,
                "amount_out": int(result[2:66], 16), "token_in": token_in,
                "token_out": pool["token1"] if zero_for_one else pool["token0"], "pool_id": pool["id"]}


@dataclass
class AerodromeAdapter:
    """Aerodrome volatile/stable factory event adapter; factory is configurable."""

    factory: str = "0x420dd381b31aef6683db6b902084cb0ffece40da"
    protocol_id: str = "aerodrome"
    event_topic: str = "0x2128d88d14c80cb081c1252a5acff7a264671bf199ce226b53788fb26065005e"

    def decode_pool(
        self, log: dict[str, Any], rpc: JsonRpcClient, chain_id: str
    ) -> dict[str, Any] | None:
        topics, data = log.get("topics", []), log.get("data", "0x")
        if len(topics) < 4 or len(data) < 130:
            return None
        token0, token1 = "0x" + topics[1][-40:], "0x" + topics[2][-40:]
        stable, pool = bool(int(topics[3], 16)), _address(_word(data, 0))
        return {
            "id": f"{chain_id}:{self.protocol_id}:{pool.lower()}",
            "chain_id": chain_id,
            "protocol": self.protocol_id,
            "address": pool,
            "token0": token0.lower(),
            "token1": token1.lower(),
            "fee": None,
            "liquidity": None,
            "metadata": {"stable": stable},
        }

    def quote(
        self, pool: dict[str, Any], token_in: str, amount_in: int, rpc: JsonRpcClient
    ) -> dict[str, Any]:
        calldata = "0x1f00ca74" + format(amount_in, "064x") + format(int(token_in, 16), "064x")
        result = rpc.call("eth_call", [{"to": pool["address"], "data": calldata}, "latest"])
        token_out = pool["token1"] if token_in.lower() == pool["token0"].lower() else pool["token0"]
        return {
            "status": "quoted",
            "amount_in": amount_in,
            "amount_out": int(result, 16),
            "token_in": token_in,
            "token_out": token_out,
            "pool_id": pool["id"],
        }


class EvmProvider:
    family_id = "evm"
    NETWORKS = {"base": {"chain_id": 8453, "label": "Base", "native_symbol": "ETH"}}

    def __init__(
        self,
        *,
        chain_id: str = "base",
        rpc_url: str | None = None,
        timeout: float = 15,
        rpc: JsonRpcClient | None = None,
        adapters: list[ProtocolAdapter] | None = None,
        from_block: int | None = None,
        max_blocks: int = 20_000,
        max_route_hops: int = 4,
        max_routes: int = 10_000,
        log_block_chunk: int = 2_000,
        catalog_path: str | None = None,
        refresh_interval: float = 5.0,
        event_callback: Any = None,
    ) -> None:
        self.chain_id = chain_id
        self.network = self.NETWORKS.get(chain_id, {})
        self.rpc = rpc or JsonRpcClient(
            rpc_url
            or os.getenv(
                f"{chain_id.upper()}_EVM_RPC_URL",
                "https://mainnet.base.org" if chain_id == "base" else "",
            ),
            timeout,
        )
        self.adapters = adapters or [
            UniswapV3Adapter(),
            UniswapV4Adapter(),
            UniswapV2Adapter("0x8909dc15e40173ff4699343b6eb8132c65e18ec6", "uniswap_v2"),
            UniswapV3Adapter(factory="0x0bfbcf9fa4f9c56b0f40a671ad40e0805a091865", quoter="0xb048bbc1ee6b733fffcfb9e9cef7375518e25997", protocol_id="pancakeswap_v3"),
            AerodromeAdapter(),
            # Slipstream uses the Uniswap V3 PoolCreated event layout.
            AerodromeSlipstreamAdapter(factory="0x5e7bb104d84c7cb9b682aac2f3d509f5f406809a"),
            AerodromeSlipstreamAdapter(factory="0xf8f2eb4940cfe7d13603dddd87f123820fc061ef", protocol_id="aerodrome_slipstream_gauges_v3"),
            AerodromeSlipstreamAdapter(factory="0x9cb220581b91b0c83223012fe69688b92ad07a76", protocol_id="aerodrome_slipstream_aero"),
            UniswapV2Adapter("0xfda619b6d20975be80a10332cd39b9a4b0faa8bb", "baseswap_v2"),
        ]
        self.from_block, self.max_blocks = from_block, max_blocks
        self.max_route_hops, self.max_routes = max(2, max_route_hops), max_routes
        self.log_block_chunk = max(1, log_block_chunk)
        self.refresh_interval = max(0.25, float(refresh_interval))
        self.event_callback = event_callback
        configured_catalog = catalog_path or os.getenv(f"{chain_id.upper()}_EVM_CATALOG_PATH")
        # Resolve the default relative to the repository, not the process cwd, so
        # pool-finder and the dashboard always open the same catalog when launched
        # from different directories.
        repository_root = Path(__file__).resolve().parents[4]
        self.catalog_path = Path(configured_catalog) if configured_catalog else (
            repository_root / "data" / f"{chain_id}_evm_catalog.sqlite3"
        )
        self._initialize_catalog()
        self._markets: list[dict[str, Any]] = []
        self._discovered_markets: list[dict[str, Any]] = []
        self._routes: list[dict[str, Any]] = []
        self._quote_samples_cache: tuple[float, list[dict[str, Any]]] = (0.0, [])
        self._health: dict[str, Any] = {"ready": False, "chain_id": self.network.get("chain_id")}
        self._last_success_at: float | None = None
        self._last_head_block: int | None = None
        self._markets = self._load_catalog()
        self._discovered_markets = self._load_discovered_pools()
        if not self._discovered_markets:
            self._discovered_markets = list(self._markets)
        self._routes = self._calculate_routes()

    def _connect_catalog(self) -> sqlite3.Connection:
        self.catalog_path.parent.mkdir(parents=True, exist_ok=True)
        return sqlite3.connect(self.catalog_path)

    def _initialize_catalog(self) -> None:
        with self._connect_catalog() as connection:
            connection.execute(
                "CREATE TABLE IF NOT EXISTS pools (id TEXT PRIMARY KEY, payload TEXT NOT NULL)"
            )
            connection.execute(
                "CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            connection.execute(
                "CREATE TABLE IF NOT EXISTS discovered_pools (id TEXT PRIMARY KEY, payload TEXT NOT NULL)"
            )

    def _last_scanned_block(self, protocol_id: str) -> int | None:
        with self._connect_catalog() as connection:
            row = connection.execute(
                "SELECT value FROM metadata WHERE key=?",
                (f"last_scanned_block:{protocol_id}",),
            ).fetchone()
        return int(row[0]) if row else None

    def _save_scanned_block(self, protocol_id: str, block: int) -> None:
        with self._connect_catalog() as connection:
            connection.execute(
                "INSERT INTO metadata(key,value) VALUES(?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (f"last_scanned_block:{protocol_id}", str(block)),
            )

    def reset_discovery_checkpoints(self) -> None:
        """Forget EVM scan progress while preserving all discovered pool data."""
        with self._connect_catalog() as connection:
            connection.execute(
                "DELETE FROM metadata WHERE key='last_scanned_block' "
                "OR key LIKE 'last_scanned_block:%'"
            )

    def _load_catalog(self) -> list[dict[str, Any]]:
        with self._connect_catalog() as connection:
            return [
                json.loads(row[0])
                for row in connection.execute("SELECT payload FROM pools ORDER BY id")
            ]

    def _save_pools(self, pools: list[dict[str, Any]]) -> None:
        with self._connect_catalog() as connection:
            connection.execute("DELETE FROM pools")
            connection.executemany(
                "INSERT INTO pools(id,payload) VALUES(?,?) "
                "ON CONFLICT(id) DO UPDATE SET payload=excluded.payload",
                [(pool["id"], json.dumps(pool)) for pool in pools],
            )

    def _load_discovered_pools(self) -> list[dict[str, Any]]:
        with self._connect_catalog() as connection:
            return [json.loads(row[0]) for row in connection.execute(
                "SELECT payload FROM discovered_pools ORDER BY id"
            )]

    def _save_discovered_pools(self, pools: list[dict[str, Any]]) -> None:
        if not pools:
            return
        with self._connect_catalog() as connection:
            connection.executemany(
                "INSERT INTO discovered_pools(id,payload) VALUES(?,?) "
                "ON CONFLICT(id) DO UPDATE SET payload=excluded.payload",
                [(pool["id"], json.dumps(pool)) for pool in pools],
            )

    async def start(self, *, onchain: bool = True) -> None:
        if not onchain:
            return
        while True:
            await asyncio.to_thread(self.refresh)
            await asyncio.sleep(self.refresh_interval)

    async def stop(self) -> None:
        return None

    def refresh(self) -> None:
        refresh_started = time.monotonic()
        try:
            actual = int(self.rpc.call("eth_chainId", []), 16)
            expected = self.network.get("chain_id", actual)
            if actual != expected:
                raise ValueError(f"RPC chain ID mismatch: expected {expected}, received {actual}")
            head = int(self.rpc.call("eth_blockNumber", []), 16)
            observed_at = time.time()
            initial_start = (
                self.from_block if self.from_block is not None else head - self.max_blocks
            )
            total_chunks = (
                sum(
                    max(0, math.ceil((head - max(
                        0, initial_start,
                        (checkpoint + 1 if (checkpoint := self._last_scanned_block(adapter.protocol_id)) is not None else 0),
                    ) + 1) / self.log_block_chunk))
                    for adapter in self.adapters if adapter.event_topic != "0x"
                )
            )
            logger.info(
                "Base pool discovery started: from_block=%d head_block=%d factories=%d "
                "chunk_size=%d total_chunks=%d checkpoint=%s",
                initial_start,
                head,
                sum(adapter.event_topic != "0x" for adapter in self.adapters),
                self.log_block_chunk,
                total_chunks,
                "per-factory",
            )
            pools = []
            completed_chunks = 0
            for adapter in self.adapters:
                if adapter.event_topic == "0x":
                    continue
                checkpoint = self._last_scanned_block(adapter.protocol_id)
                chunk_start = max(
                    0, initial_start, checkpoint + 1 if checkpoint is not None else 0
                )
                adapter_pool_count = 0
                while chunk_start <= head:
                    chunk_end = min(head, chunk_start + self.log_block_chunk - 1)
                    logs = self.rpc.call(
                        "eth_getLogs",
                        [
                            {
                                "fromBlock": hex(chunk_start),
                                "toBlock": hex(chunk_end),
                                "address": adapter.factory,
                                "topics": [adapter.event_topic],
                            }
                        ],
                    )
                    decoded = [
                        pool
                        for log in logs
                        if (pool := adapter.decode_pool(log, self.rpc, self.chain_id))
                    ]
                    pools.extend(decoded)
                    # Persist decoded rows before advancing this factory's
                    # checkpoint so interruption cannot skip unsaved pools.
                    self._save_discovered_pools(decoded)
                    adapter_pool_count += len(decoded)
                    completed_chunks += 1
                    logger.info(
                        "Base pool discovery progress: protocol=%s blocks=%d-%d "
                        "chunk=%d/%d logs=%d decoded_pools=%d",
                        adapter.protocol_id,
                        chunk_start,
                        chunk_end,
                        completed_chunks,
                        total_chunks,
                        len(logs),
                        adapter_pool_count,
                    )
                    # Persist per-factory progress only after a chunk succeeds;
                    # a restart resumes that factory without skipping others.
                    self._save_scanned_block(adapter.protocol_id, chunk_end)
                    chunk_start = chunk_end + 1
            known = {pool["id"] for pool in self._discovered_markets}
            new_pools = [pool for pool in pools if pool["id"] not in known]
            # Factory logs find new pools, but existing pools change on every
            # trade. Refresh their on-chain balances on each polling cycle so
            # dashboard prices and liquidity stay current as well.
            refreshed_pools = [*self._discovered_markets, *new_pools]
            logger.info(
                "Base pool discovery complete: discovered=%d new=%d existing=%d; "
                "refreshing pool state",
                len(pools),
                len(new_pools),
                len(self._markets),
            )
            for index, pool in enumerate(refreshed_pools, start=1):
                self._enrich_pool(pool)
                self._validate_pool(pool, head, observed_at)
                if index % 100 == 0 or index == len(refreshed_pools):
                    logger.info(
                        "Base pool state progress: refreshed=%d/%d",
                        index,
                        len(refreshed_pools),
                    )
            self._save_discovered_pools(refreshed_pools)
            self._discovered_markets = self._load_discovered_pools()
            # Older catalog rows predate validation metadata. Validate them from
            # their stored balances and mark their observation time as unknown.
            for pool in self._discovered_markets:
                pool.setdefault("validation", self._pool_validation(pool))
                pool.setdefault("observed_block", None)
                pool.setdefault("observed_at", None)
            cycle_pool_ids = _cycle_pool_ids(self._discovered_markets, self.max_route_hops)
            self._markets = [
                pool for pool in self._discovered_markets if pool["id"] in cycle_pool_ids
            ]
            for pool in self._markets:
                pool["graph_eligible"] = True
            # `pools` is the canonical finder graph consumed by the app,
            # exporter, and route generator. Raw discovery candidates stay in
            # their own table so future pools can close existing cycles.
            self._save_pools(self._markets)
            self._routes = self._calculate_routes()
            self._quote_samples_cache = (0.0, [])
            # Freshness describes completion of this refresh, not its start.
            # A one-shot block scan may take longer than the dashboard polling
            # interval while still returning a fresh catalog.
            completed_at = time.time()
            self._last_success_at = completed_at
            self._last_head_block = head
            valid_count = sum(pool["validation"]["valid"] for pool in self._markets)
            self._health = {
                "ready": True,
                "chain_id": actual,
                "head_block": head,
                "market_count": len(self._markets),
                "new_pools": len(new_pools),
                "route_count": len(self._routes),
                "from_block": initial_start,
                "last_scanned_block": head,
                "catalog_path": str(self.catalog_path),
                "observed_at": completed_at,
                "freshness_seconds": 0.0,
                "last_success_at": observed_at,
                "validated_market_count": valid_count,
                "invalid_market_count": len(self._markets) - valid_count,
                "cycle_eligible_pool_count": len(cycle_pool_ids),
                "diagnostics": self._market_diagnostics(self._markets),
            }
            logger.info(
                "Base pool refresh ready: markets=%d new=%d routes=%d elapsed=%.1fs",
                len(self._markets),
                len(new_pools),
                len(self._routes),
                time.monotonic() - refresh_started,
            )
        except Exception as exc:
            logger.exception("Base pool refresh failed")
            age = max(0.0, time.time() - self._last_success_at) if self._last_success_at else None
            self._health = {
                "ready": False, "error": str(exc), "market_count": len(self._markets),
                "head_block": self._last_head_block, "last_success_at": self._last_success_at,
                "freshness_seconds": age, "stale": True,
                "diagnostics": self._market_diagnostics(self._markets),
            }
        if self.event_callback is not None:
            self.event_callback()

    def _eth_call(self, address: str, calldata: str) -> str:
        return self.rpc.call("eth_call", [{"to": address, "data": calldata}, "latest"])

    def _enrich_pool(self, pool: dict[str, Any]) -> None:
        def token_value(token: str, selector: str, default: Any) -> Any:
            try:
                result = self._eth_call(token, selector)
                raw = result[2:]
                if selector == "0x95d89b41":
                    size = int(raw[:64], 16)
                    return bytes.fromhex(raw[64 : 64 + size * 2]).decode("utf-8", "replace")
                return int(raw[-64:], 16)
            except Exception:
                return default

        tokens = []
        for index, key in enumerate(("token0", "token1")):
            token = pool[key]
            if pool.get("protocol") == "uniswap_v4" and token.lower() == "0x" + "0" * 40:
                tokens.append({"address": token, "symbol": "ETH", "decimals": 18,
                               "balance_raw": None, "balance": None})
                continue
            symbol = token_value(token, "0x95d89b41", token[:8])
            decimals = token_value(token, "0x313ce567", 18)
            balance_data = "0x70a08231" + format(int(pool["address"], 16), "064x")
            balance = token_value(token, balance_data, None)
            tokens.append(
                {
                    "address": token,
                    "symbol": symbol,
                    "decimals": decimals,
                    "balance_raw": balance,
                    "balance": balance / (10**decimals) if balance is not None else None,
                }
            )
        pool["tokens"] = tokens
        pool["token0_symbol"], pool["token1_symbol"] = tokens[0]["symbol"], tokens[1]["symbol"]
        pool["liquidity"] = [token["balance"] for token in tokens]
        price = None
        if all(isinstance(token.get("decimals"), int) for token in tokens):
            if pool.get("protocol") == "uniswap_v4":
                try:
                    pool_id = pool["pool_id"][2:]
                    state_view = UniswapV4Adapter.state_view
                    state = self._eth_call(state_view, "0xc815641c" + pool_id)
                    sqrt_price_x96 = _word(state, 0)
                    pool["active_liquidity"] = int(self._eth_call(
                        state_view, "0xfa6793d5" + pool_id), 16)
                    price = (sqrt_price_x96 / (2**96)) ** 2 * 10 ** (
                        tokens[0]["decimals"] - tokens[1]["decimals"]
                    )
                except Exception:
                    pool["price_validation_error"] = "V4 StateView data unavailable"
            elif pool.get("protocol", "").endswith("_v3"):
                try:
                    # Uniswap V3 slot0.sqrtPriceX96 is the actual pool price;
                    # ERC20 balances include unallocated positions and are not reserves.
                    slot0 = self._eth_call(pool["address"], "0x3850c7bd")
                    sqrt_price_x96 = int(slot0[2:66], 16)
                    price = (sqrt_price_x96 / (2**96)) ** 2 * 10 ** (
                        tokens[0]["decimals"] - tokens[1]["decimals"]
                    )
                except Exception:
                    pool["price_validation_error"] = "V3 slot0 price unavailable"
            elif tokens[0].get("balance") and tokens[1].get("balance") is not None:
                price = tokens[1]["balance"] / tokens[0]["balance"]
        pool["price_token1_per_token0"] = price

    @staticmethod
    def _pool_validation(pool: dict[str, Any]) -> dict[str, Any]:
        reasons = []
        tokens = pool.get("tokens")
        if not isinstance(pool.get("address"), str) or not pool["address"].startswith("0x"):
            reasons.append("missing or malformed pool address")
        if not isinstance(tokens, list) or len(tokens) != 2:
            reasons.append("token metadata unavailable")
        else:
            addresses = [token.get("address", "").lower() for token in tokens]
            if not all(address.startswith("0x") and len(address) == 42 for address in addresses):
                reasons.append("missing or malformed token address")
            if len(set(addresses)) != 2:
                reasons.append("pool tokens are identical")
            for index, token in enumerate(tokens):
                decimals, balance = token.get("decimals"), token.get("balance_raw")
                if not isinstance(decimals, int) or not 0 <= decimals <= 36:
                    reasons.append(f"token{index} decimals unavailable or out of range")
                if pool.get("protocol") != "uniswap_v4" and (
                    not isinstance(balance, int) or balance < 0
                ):
                    reasons.append(f"token{index} balance unavailable")
        if pool.get("protocol") == "uniswap_v4":
            liquidity = pool.get("active_liquidity")
            if not isinstance(liquidity, int) or liquidity <= 0:
                reasons.append("active liquidity unavailable or empty")
        price = pool.get("price_token1_per_token0")
        if not isinstance(price, (int, float)) or not math.isfinite(price) or price <= 0:
            reasons.append(pool.pop("price_validation_error", "pool price unavailable or invalid"))
        else:
            pool.pop("price_validation_error", None)
        return {"valid": not reasons, "reasons": reasons}

    @classmethod
    def _validate_pool(cls, pool: dict[str, Any], block: int, observed_at: float) -> None:
        pool["validation"] = cls._pool_validation(pool)
        pool["observed_block"] = block
        pool["observed_at"] = observed_at

    @staticmethod
    def _market_diagnostics(markets: list[dict[str, Any]]) -> dict[str, Any]:
        invalid = [pool for pool in markets if not pool.get("validation", {}).get("valid", False)]
        return {
            "invalid_market_ids": [pool.get("id") for pool in invalid[:100]],
            "invalid_market_reasons": {
                pool.get("id"): pool.get("validation", {}).get("reasons", []) for pool in invalid[:100]
            },
            "unobserved_market_count": sum(pool.get("observed_at") is None for pool in markets),
        }

    def get_markets(self) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        health = dict(self._health)
        if self._last_success_at is not None:
            health["freshness_seconds"] = max(0.0, time.time() - self._last_success_at)
            health["stale"] = health["freshness_seconds"] > self.refresh_interval * 3
        return list(self._markets), health

    def get_routes(self) -> list[dict[str, Any]]:
        return [dict(route) for route in self._routes]

    def _calculate_routes(self) -> list[dict[str, Any]]:
        adjacency: dict[str, list[tuple[dict[str, Any], str]]] = {}
        for pool in self._markets:
            adjacency.setdefault(pool["token0"].lower(), []).append((pool, pool["token1"].lower()))
            adjacency.setdefault(pool["token1"].lower(), []).append((pool, pool["token0"].lower()))
        routes, seen = [], set()

        def walk(root: str, token: str, path: list[dict[str, Any]], visited: set[str]) -> None:
            if len(routes) >= self.max_routes:
                return
            for pool, target in adjacency.get(token, ()):
                if any(item["pool_id"] == pool["id"] for item in path):
                    continue
                next_path = path + [{"pool_id": pool["id"], "token_in": token, "token_out": target}]
                if target == root and len(next_path) >= 2:
                    directed = tuple((item["pool_id"], item["token_in"]) for item in next_path)
                    rotations = [
                        directed[index:] + directed[:index] for index in range(len(directed))
                    ]
                    reverse = tuple(
                        (item["pool_id"], item["token_out"]) for item in reversed(next_path)
                    )
                    reverse_rotations = [
                        reverse[index:] + reverse[:index] for index in range(len(reverse))
                    ]
                    signature = min(rotations + reverse_rotations)
                    if signature in seen:
                        continue
                    seen.add(signature)
                    route_id = f"{self.chain_id}:cycle:{len(routes)}"
                    routes.append(
                        {
                            "id": route_id,
                            "chain_id": self.chain_id,
                            "protocol": "multi",
                            "pool_ids": [item["pool_id"] for item in next_path],
                            "tokens": [root] + [item["token_out"] for item in next_path],
                            "hops": next_path,
                            "token_in": root,
                            "token_out": root,
                            "quoteable": True,
                            "route_type": "cycle",
                        }
                    )
                elif target not in visited and len(next_path) < self.max_route_hops:
                    walk(root, target, next_path, visited | {target})

        root = BASE_WETH
        if root in adjacency:
            walk(root, root, [], {root})
        return routes

    def set_route_graph_max_depth(self, depth: int) -> bool:
        normalized = max(2, min(8, int(depth)))
        if normalized == self.max_route_hops:
            return False
        self.max_route_hops = normalized
        self._routes = self._calculate_routes()
        self._quote_samples_cache = (0.0, [])
        return True

    def quote_route(self, route_id: str, token_in: str, amount_in: int) -> dict[str, Any]:
        route = next((row for row in self._routes if row["id"] == route_id), None)
        if route is None:
            raise KeyError(route_id)
        token = token_in.lower()
        amount = amount_in
        quotes = []
        pool_by_id = {pool["id"]: pool for pool in self._markets}
        for hop in route["hops"]:
            if token != hop["token_in"]:
                raise ValueError("token_in does not match route start")
            pool = pool_by_id[hop["pool_id"]]
            adapter = next(
                adapter for adapter in self.adapters if adapter.protocol_id == pool["protocol"]
            )
            quote = adapter.quote(pool, token, amount, self.rpc)
            if quote.get("status") != "quoted":
                return quote
            quotes.append(quote)
            amount, token = quote["amount_out"], hop["token_out"]
        return {
            "status": "quoted",
            "route_id": route_id,
            "amount_in": amount_in,
            "amount_out": amount,
            "token_in": token_in,
            "token_out": token,
            "profitable": token == token_in.lower() and amount > amount_in,
            "hops": quotes,
        }

    def simulate_route(
        self, route_id: str, *, token_in: str, amount_in_raw: int, slippage_bps: int = 50, **_: Any
    ) -> dict[str, Any]:
        """Read-only route simulation using each venue's on-chain quote call."""
        if amount_in_raw <= 0:
            raise ValueError("amount_in_raw must be positive")
        if not 0 <= slippage_bps < 10_000:
            raise ValueError("slippage_bps must be between 0 and 9999")
        quote = self.quote_route(route_id, token_in, amount_in_raw)
        if quote.get("status") != "quoted":
            return {"success": False, "route_id": route_id, "quote": quote}
        quote["minimum_amount_out"] = quote["amount_out"] * (10_000 - slippage_bps) // 10_000
        return {
            "success": True,
            "route_id": route_id,
            "quote": quote,
            "simulation_type": "read_only_eth_call",
            "transaction_submitted": False,
        }

    def quote_cycle_samples(self, *, limit: int = 100) -> list[dict[str, Any]]:
        """Quote one whole token through each cycle for a comparable indicative sample."""
        cached_at, cached = self._quote_samples_cache
        if time.monotonic() - cached_at < 30:
            return list(cached)
        pools = {pool["id"]: pool for pool in self._markets}
        samples = []
        for route in self._routes:
            if route.get("route_type") != "cycle" or len(samples) >= limit:
                continue
            token = route["token_in"]
            first_pool = pools[route["pool_ids"][0]]
            decimals = next(
                (
                    item.get("decimals", 18)
                    for item in first_pool.get("tokens", [])
                    if item.get("address", "").lower() == token.lower()
                ),
                18,
            )
            amount_in = 10 ** int(decimals)
            try:
                quote = self.quote_route(route["id"], token, amount_in)
                if quote.get("status") != "quoted":
                    continue
                amount_out = quote["amount_out"]
                samples.append(
                    {
                        "route_id": route["id"],
                        "pool_addresses": [pools[item]["address"] for item in route["pool_ids"]],
                        "start_mint": token,
                        "end_mint": token,
                        "token_symbol": next(
                            (
                                item.get("symbol")
                                for item in first_pool.get("tokens", [])
                                if item.get("address", "").lower() == token.lower()
                            ),
                            token[:8],
                        ),
                        "amount_in": 1.0,
                        "amount_out": amount_out / amount_in,
                        "profit_pct": (amount_out / amount_in - 1) * 100,
                        "all_in_available": False,
                        "evm_quote": True,
                    }
                )
            except Exception:
                continue
        self._quote_samples_cache = (time.monotonic(), samples)
        return list(samples)
