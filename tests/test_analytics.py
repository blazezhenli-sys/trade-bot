from quant_research.analytics import calculate_research_metrics
from quant_research.simulation import SimulationResult


def test_empty_research_result_is_safe() -> None:
    result = SimulationResult([], [], [], [], type("Portfolio", (), {"snapshots": []})())
    metrics = calculate_research_metrics(result)
    assert metrics.opportunities == 0
    assert metrics.win_rate == 0.0
    assert metrics.fill_rate == 0.0
