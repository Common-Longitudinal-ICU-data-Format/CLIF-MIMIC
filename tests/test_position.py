import pandas as pd

from src.tables.position import _map_positions


def test_swimmers_positions_are_prone_and_keep_the_original_name():
    positions = [
        "Prone",
        "Swimmers Position - L ",
        "Swimmers Position - R",
        " swimmers position - r ",
        " PRONE ",
        "Semi-prone",
        "Supine",
        "Left Side",
        "Right Side",
        "Rotating",
        "Sitting",
        "Reverse T-berg",
    ]
    events = pd.DataFrame({
        "hadm_id": range(len(positions)),
        "time": pd.date_range("2000-01-01", periods=len(positions), freq="h"),
        "value": positions,
    })

    result = _map_positions(events).sort_values("recorded_dttm")

    assert result["position_name"].tolist() == positions
    assert result["position_category"].tolist() == ["prone"] * 5 + ["not_prone"] * 7
