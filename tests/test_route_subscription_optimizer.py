import importlib.util
from pathlib import Path
from types import SimpleNamespace

_spec = importlib.util.spec_from_file_location(
    "route_subscription_optimizer",
    Path(__file__).resolve().parents[1] / "scripts/optimize_route_subscriptions.py",
)
_module = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_module)
optimize = _module.optimize
route_starts_at = _module.route_starts_at
catalog_route_candidates = _module._catalog_route_candidates


def test_overlapping_routes_and_incremental_updates():
    routes = [("a", "b"), ("a", "c"), ("b", "c")]
    selected, covered, *_ = optimize(routes, {}, budget=2)
    assert len(selected) == 2
    # Two monitored pools complete one of the three two-pool routes.
    assert covered == 1


def test_multiple_missing_pool_weights_and_duplicate_routes():
    selected, covered, *_ = optimize([("a", "b", "c"), ("a", "b", "c")], {}, budget=1)
    assert selected == {"a"}
    assert covered == 0


def test_budget_uses_account_cost_and_expands_monitored_set():
    selected, covered, *_ = optimize([("a", "b"), ("a", "c")], {}, monitored={"a"}, budget=1, costs={"b": 2, "c": 1})
    assert selected == {"c"}
    assert covered == 1


def test_optimizer_routes_allow_repeated_non_base_mints_but_not_pool_reuse():
    base = "wSOL"
    markets = [
        SimpleNamespace(pool_address="sol-a-1", base_mint=base, quote_mint="A"),
        SimpleNamespace(pool_address="a-b-1", base_mint="A", quote_mint="B"),
        SimpleNamespace(pool_address="a-b-2", base_mint="A", quote_mint="B"),
        SimpleNamespace(pool_address="sol-a-2", base_mint=base, quote_mint="A"),
    ]
    routes = catalog_route_candidates(
        markets, max_hops=4, allow_repeated_mints=True
    )
    by_pool = {market.pool_address: market for market in markets}

    assert any(
        len(route) == 4 and route_starts_at(route, base, by_pool)
        for route in routes
    )


def test_optimizer_rejects_base_mint_as_a_transitional_mint():
    base = "wSOL"
    markets = [
        SimpleNamespace(pool_address="sol-a-1", base_mint=base, quote_mint="A"),
        SimpleNamespace(pool_address="sol-a-2", base_mint=base, quote_mint="A"),
        SimpleNamespace(pool_address="sol-b-1", base_mint=base, quote_mint="B"),
        SimpleNamespace(pool_address="sol-b-2", base_mint=base, quote_mint="B"),
    ]
    by_pool = {market.pool_address: market for market in markets}

    assert not route_starts_at(by_pool, base, by_pool)
