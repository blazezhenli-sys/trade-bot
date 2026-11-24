import json

import pandas as pd

from quant_research.market_data import MarketDataSet, ParquetStore, normalize_frame


def test_normalization_preserves_utc_and_parquet_provenance(tmp_path) -> None:
    frame = pd.DataFrame(
        {
            "timestamp": ["2024-01-02 09:30:00", "2024-01-02 09:31:00+00:00"],
            "instrument_id": ["a", "a"],
            "close": [100, 101],
        }
    )
    normalized = normalize_frame(frame)
    assert str(normalized["timestamp"].dt.tz) == "UTC"
    dataset = MarketDataSet(
        normalized,
        "test",
        "1m",
        normalized["timestamp"].min(),
        normalized["timestamp"].max(),
        {"quality": "synthetic-explicit"},
    )
    path = tmp_path / "bars.parquet"
    ParquetStore().write(dataset, path)
    restored = ParquetStore().read(path)
    assert restored.source == "test"
    assert restored.instruments == ("a",)
    metadata = json.loads(path.with_suffix(".parquet.metadata.json").read_text())
    assert metadata["resolution"] == "1m"
