"""
Data lake helpers for the AeroSense REST API.
"""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd


def default_lake_root() -> Path:
    return Path(os.getenv("DATA_LAKE_ROOT", "D:/tmp/datalake" if os.name == "nt" else "/tmp/datalake"))


def curated_path() -> Path:
    return default_lake_root() / "curated" / "domain=iot"


def load_curated() -> pd.DataFrame:
    path = curated_path()
    if not path.exists():
        raise FileNotFoundError(f"Curated data lake path not found: {path}")
    return pd.read_parquet(path)


def list_sensor_types() -> list[str]:
    df = load_curated()
    if "sensor_type" not in df.columns:
        return []
    return sorted(str(value) for value in df["sensor_type"].dropna().unique())


def daily_stats(sensor_type: str, days: int) -> list[dict]:
    df = load_curated()
    df = df[df["sensor_type"] == sensor_type].copy()
    if df.empty:
        return []

    grouped = (
        df.groupby(["year", "month", "day"], as_index=False)
        .agg(
            observation_count=("value", "count"),
            mean_value=("value", "mean"),
            min_value=("value", "min"),
            max_value=("value", "max"),
            anomaly_count=("is_anomaly", "sum"),
        )
        .sort_values(["year", "month", "day"], ascending=False)
        .head(days)
        .sort_values(["year", "month", "day"])
    )

    grouped["anomaly_rate_pct"] = grouped.apply(
        lambda row: round(100.0 * row["anomaly_count"] / row["observation_count"], 2)
        if row["observation_count"]
        else 0.0,
        axis=1,
    )

    numeric_cols = ["mean_value", "min_value", "max_value"]
    for column in numeric_cols:
        grouped[column] = grouped[column].round(2)

    return grouped.to_dict(orient="records")

