from __future__ import annotations

from quant_research.providers import get_provider, list_providers
from quant_research.providers.evm.provider import (
    AerodromeAdapter, AerodromeSlipstreamAdapter, BASE_WETH, EvmProvider, JsonRpcClient,
    UniswapV2Adapter, UniswapV3Adapter, UniswapV4Adapter,
)


def test_base_registry_and_chain_neutral_market_discovery(tmp_path) -> None:
    log = {
        "topics": [
            "0x" + "00" * 32,
            "0x" + "00" * 12 + "11" * 20,
            "0x" + "00" * 12 + "22" * 20,
            "0x" + format(3000, "064x"),
        ],
        "data": "0x" + format(60, "064x") + format(int("33" * 20, 16), "064x"),
    }

    class Rpc:
        def call(self, method, params):
            if method == "eth_chainId":
                return hex(8453)
            if method == "eth_blockNumber":
                return hex(100)
            if method == "eth_getLogs":
                return [log] if params[0]["fromBlock"] == "0x1" else []
            if method == "eth_call":
                return "0x" + format(1, "064x")
            raise AssertionError(method)

    provider = get_provider(
        "base",
        rpc=Rpc(),
        adapters=[UniswapV3Adapter()],
        from_block=1,
        catalog_path=str(tmp_path / "base.sqlite3"),
        log_block_chunk=20,
    )
    assert isinstance(provider, EvmProvider)
    provider.refresh()
    markets, health = provider.get_markets()
    assert health["ready"] is True
    assert markets[0]["protocol"] == "uniswap_v3"
    assert markets[0]["fee"] == 3000
    assert markets[0]["address"] == "0x" + "33" * 20
    assert markets[0]["metadata"]["tick_spacing"] == 60
    assert markets[0]["token0"] == "0x" + "11" * 20
    assert provider.get_routes() == []
    assert "base" in list_providers()


def test_rpc_client_surfaces_remote_errors() -> None:
    rpc = JsonRpcClient(
        "https://rpc.invalid", transport=lambda *_: {"error": {"message": "offline"}}
    )
    try:
        rpc.call("eth_chainId", [])
    except RuntimeError as exc:
        assert "offline" in str(exc)
    else:
        raise AssertionError("expected RPC error")


def test_default_base_adapters_cover_v2_v3_and_slipstream(tmp_path) -> None:
    provider = EvmProvider(catalog_path=str(tmp_path / "coverage.sqlite3"))
    protocols = {adapter.protocol_id for adapter in provider.adapters}
    assert {"uniswap_v2", "uniswap_v3", "pancakeswap_v3", "aerodrome",
            "aerodrome_slipstream", "baseswap_v2"} <= protocols


def test_v2_pair_created_decoder() -> None:
    adapter = UniswapV2Adapter("0x" + "44" * 20)
    log = {
        "topics": [adapter.event_topic, "0x" + "00" * 12 + "11" * 20,
                   "0x" + "00" * 12 + "22" * 20],
        "data": "0x" + format(int("33" * 20, 16), "064x") + format(7, "064x"),
    }
    pool = adapter.decode_pool(log, None, "base")
    assert pool["address"] == "0x" + "33" * 20
    assert pool["token0"] == "0x" + "11" * 20
    assert pool["metadata"]["pair_index"] == 7


def test_slipstream_pool_created_decodes_indexed_tick_spacing() -> None:
    adapter = AerodromeSlipstreamAdapter(factory="0x" + "44" * 20)
    log = {
        "topics": [adapter.event_topic, "0x" + "00" * 12 + "11" * 20,
                   "0x" + "00" * 12 + "22" * 20, "0x" + format(100, "064x")],
        "data": "0x" + format(int("33" * 20, 16), "064x"),
    }
    pool = adapter.decode_pool(log, None, "base")
    assert pool["address"] == "0x" + "33" * 20
    assert pool["fee"] is None
    assert pool["metadata"]["tick_spacing"] == 100


def test_uniswap_v4_initialize_decoder_preserves_pool_key(tmp_path) -> None:
    adapter = UniswapV4Adapter()
    log = {"topics": [adapter.event_topic, "0x" + "aa" * 32,
                       "0x" + "00" * 12 + "11" * 20, "0x" + "00" * 12 + "22" * 20],
           "data": "0x" + format(3000, "064x") + format(60, "064x") +
                   format(int("33" * 20, 16), "064x") + format(0, "064x") + format(0, "064x")}
    pool = adapter.decode_pool(log, None, "base")
    assert pool["pool_id"] == "0x" + "aa" * 32
    assert pool["address"] == adapter.factory
    assert pool["metadata"] == {"tick_spacing": 60, "hooks": "0x" + "33" * 20}


def test_uniswap_v4_quote_uses_v4_quoter_tuple_encoding() -> None:
    adapter = UniswapV4Adapter()
    pool = {"id": "p", "pool_id": "0x" + "aa" * 32,
            "token0": "0x" + "11" * 20, "token1": "0x" + "22" * 20,
            "fee": 3000, "metadata": {"tick_spacing": 60, "hooks": "0x" + "33" * 20}}
    class Rpc:
        def call(self, method, params):
            assert method == "eth_call"
            assert params[0]["to"] == adapter.quoter
            assert params[0]["data"].startswith("0xaa9d21cb")
            return "0x" + format(123, "064x") + format(456, "064x")
    result = adapter.quote(pool, pool["token0"], 1000, Rpc())
    assert result["amount_out"] == 123
    assert result["token_out"] == pool["token1"]


def test_uniswap_v4_validation_uses_pool_manager_liquidity() -> None:
    pool = {
        "protocol": "uniswap_v4",
        "address": "0x" + "11" * 20,
        "tokens": [
            {"address": "0x" + "22" * 20, "decimals": 18, "balance_raw": None},
            {"address": "0x" + "33" * 20, "decimals": 6, "balance_raw": None},
        ],
        "active_liquidity": 1,
        "price_token1_per_token0": 1.0,
    }
    assert EvmProvider._pool_validation(pool)["valid"] is True
    pool["active_liquidity"] = 0
    assert EvmProvider._pool_validation(pool)["valid"] is False


def test_evm_pool_catalog_survives_provider_restart(tmp_path) -> None:
    catalog = str(tmp_path / "base.sqlite3")
    first = EvmProvider(catalog_path=catalog)
    pool = {
        "id": "base:uniswap_v3:pool",
        "chain_id": "base",
        "token0": "0x01",
        "token1": "0x02",
        "protocol": "uniswap_v3",
    }
    first._save_pools([pool])
    second = EvmProvider(catalog_path=catalog)
    assert second.get_markets()[0] == [pool]


def test_chain_mismatch_is_reported_as_unhealthy(tmp_path) -> None:
    class Rpc:
        def call(self, method, params):
            return hex(1)

    provider = EvmProvider(chain_id="base", rpc=Rpc(), catalog_path=str(tmp_path / "base.sqlite3"))
    provider.refresh()
    assert provider.get_markets()[1]["ready"] is False
    assert "mismatch" in provider.get_markets()[1]["error"]


def test_refresh_updates_existing_pool_balances_and_notifies_dashboard(tmp_path) -> None:
    balance = {"value": 10}

    class Rpc:
        def call(self, method, params):
            if method == "eth_chainId":
                return hex(8453)
            if method == "eth_blockNumber":
                return hex(100)
            if method == "eth_getLogs":
                return []
            if method == "eth_call":
                calldata = params[0]["data"]
                if calldata.startswith("0x70a08231"):
                    balance["value"] += 1
                    return "0x" + format(balance["value"], "064x")
                if calldata == "0x313ce567":
                    return "0x" + format(0, "064x")
                return "0x" + format(1, "064x")
            raise AssertionError(method)

    notifications = []
    provider = EvmProvider(
        rpc=Rpc(),
        adapters=[UniswapV3Adapter()],
        catalog_path=str(tmp_path / "base.sqlite3"),
        event_callback=lambda: notifications.append(True),
    )
    pool = {
        "id": "base:uniswap_v3:pool",
        "chain_id": "base",
        "protocol": "uniswap_v3",
        "address": "0x" + "33" * 20,
        "token0": "0x" + "11" * 20,
        "token1": "0x" + "22" * 20,
        "fee": 3000,
    }
    provider._save_pools([pool])
    provider._markets = provider._load_catalog()

    provider.refresh()

    markets, health = provider.get_markets()
    assert health["ready"] is True
    assert markets[0]["tokens"][0]["balance_raw"] == 11
    assert markets[0]["tokens"][1]["balance_raw"] == 12
    assert markets[0]["observed_block"] == 100
    assert notifications == [True]


def test_evm_route_graph_finds_cycles_and_quotes_each_hop(tmp_path) -> None:
    class Rpc:
        def call(self, method, params):
            assert method == "eth_call"
            return "0x" + format(110, "064x")

    provider = EvmProvider(rpc=Rpc(), adapters=[], catalog_path=str(tmp_path / "base.sqlite3"))
    provider._markets = [
        {"id": "p1", "protocol": "mock", "token0": BASE_WETH, "token1": "0xbb"},
        {"id": "p2", "protocol": "mock", "token0": "0xbb", "token1": BASE_WETH},
    ]
    provider.adapters = [
        type(
            "MockAdapter",
            (),
            {
                "protocol_id": "mock",
                "quote": lambda self, pool, token, amount, rpc: {
                    "status": "quoted",
                    "amount_out": amount + 10,
                },
            },
        )()
    ]
    provider._routes = provider._calculate_routes()
    assert provider._routes
    assert all(route["tokens"][0] == BASE_WETH == route["tokens"][-1] for route in provider._routes)
    quote = provider.quote_route(provider._routes[0]["id"], BASE_WETH, 100)
    assert quote["status"] == "quoted"
    assert quote["amount_out"] == 120
    assert quote["profitable"] is True
    assert provider.set_route_graph_max_depth(4) is False
    assert provider.set_route_graph_max_depth(5) is True
    assert provider.max_route_hops == 5


def test_evm_simulation_returns_minimum_output_without_submission(tmp_path) -> None:
    class Rpc:
        def call(self, method, params):
            return "0x" + format(110, "064x")

    provider = EvmProvider(rpc=Rpc(), adapters=[], catalog_path=str(tmp_path / "base.sqlite3"))
    provider._markets = [
        {"id": "p1", "protocol": "mock", "token0": BASE_WETH, "token1": "0xbb"},
        {"id": "p2", "protocol": "mock", "token0": "0xbb", "token1": BASE_WETH},
    ]
    provider.adapters = [type("MockAdapter", (), {
        "protocol_id": "mock", "quote": lambda self, pool, token, amount, rpc:
        {"status": "quoted", "amount_out": amount + 10}
    })()]
    provider._routes = provider._calculate_routes()
    result = provider.simulate_route(provider._routes[0]["id"], token_in=BASE_WETH, amount_in_raw=100)
    assert result["success"] is True
    assert result["quote"]["minimum_amount_out"] == 119
    assert result["transaction_submitted"] is False
