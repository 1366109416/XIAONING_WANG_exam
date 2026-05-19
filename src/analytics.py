"""
Spark SQL analytics over the AeroSense curated data lake.

The script prints the required analytical results and exports them as CSV
files under outputs/analytics.
"""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, date_trunc, round as spark_round


DEFAULT_LAKE_ROOT = "D:/tmp/datalake" if os.name == "nt" else "/tmp/datalake"
DATA_LAKE_ROOT = Path(os.getenv("DATA_LAKE_ROOT", DEFAULT_LAKE_ROOT))
OUTPUT_ROOT = Path(os.getenv("ANALYTICS_OUTPUT_ROOT", "outputs/analytics"))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Spark SQL analytics over the data lake.")
    parser.add_argument("--lake-root", default=str(DATA_LAKE_ROOT), help="Root of the local data lake.")
    parser.add_argument("--output-root", default=str(OUTPUT_ROOT), help="Directory for CSV analytics outputs.")
    return parser.parse_args()


def make_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("AeroSenseAnalytics")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.hadoop.io.native.lib.available", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def spark_path(path: Path) -> str:
    return "file:///" + str(path.resolve()).replace("\\", "/").replace(" ", "%20")


def write_csv(df: DataFrame, output_root: Path, name: str) -> None:
    target = output_root / f"{name}.csv"
    df.toPandas().to_csv(target, index=False)


def show_and_save(df: DataFrame, output_root: Path, name: str, title: str) -> None:
    print(f"\n=== {title} ===")
    df.show(truncate=False)
    write_csv(df, output_root, name)


def timed_count(df: DataFrame) -> tuple[int, float]:
    started = time.perf_counter()
    total = df.count()
    elapsed = time.perf_counter() - started
    return total, elapsed


def main() -> int:
    args = parse_args()
    lake_root = Path(args.lake_root)
    output_root = Path(args.output_root)
    output_root.mkdir(parents=True, exist_ok=True)

    spark = make_spark()
    curated_path = lake_root / "curated" / "domain=iot"

    if not curated_path.exists():
        raise FileNotFoundError(f"Curated data not found: {curated_path}")

    curated = spark.read.parquet(spark_path(curated_path))
    curated.createOrReplaceTempView("sensor_curated")

    top_anomaly_hours = spark.sql(
        """
        SELECT
            date_trunc('hour', event_time) AS hour_bucket,
            COUNT(*) AS anomaly_count
        FROM sensor_curated
        WHERE is_anomaly = true
        GROUP BY date_trunc('hour', event_time)
        ORDER BY anomaly_count DESC, hour_bucket ASC
        LIMIT 5
        """
    )
    show_and_save(top_anomaly_hours, output_root, "top_anomaly_hours", "Top 5 hours with most anomalies")

    sensor_summary = spark.sql(
        """
        SELECT
            sensor_type,
            COUNT(*) AS observation_count,
            ROUND(AVG(value), 2) AS mean_value,
            ROUND(MIN(value), 2) AS min_value,
            ROUND(MAX(value), 2) AS max_value,
            ROUND(STDDEV(value), 2) AS stddev_value,
            ROUND(100.0 * SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) / COUNT(*), 2) AS anomaly_rate_pct
        FROM sensor_curated
        GROUP BY sensor_type
        ORDER BY sensor_type
        """
    )
    show_and_save(sensor_summary, output_root, "sensor_summary", "Sensor summary statistics")

    temperature_daily = spark.sql(
        """
        SELECT
            year,
            month,
            day,
            COUNT(*) AS observation_count,
            ROUND(AVG(value), 2) AS mean_temperature,
            SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) AS anomaly_count
        FROM sensor_curated
        WHERE sensor_type = 'temperature'
        GROUP BY year, month, day
        ORDER BY year, month, day
        """
    )
    show_and_save(temperature_daily, output_root, "temperature_daily", "Daily temperature evolution")

    full_df = spark.read.parquet(spark_path(curated_path)).where(col("value").isNotNull())
    pruned_df = spark.read.parquet(spark_path(curated_path)).where(
        (col("sensor_type") == "temperature") & (col("year") == 2026) & (col("month") == 5)
    )

    full_count, full_seconds = timed_count(full_df)
    pruned_count, pruned_seconds = timed_count(pruned_df)
    speedup = full_seconds / pruned_seconds if pruned_seconds > 0 else 0.0

    pruning_result = spark.createDataFrame(
        [
            (
                "full_scan",
                full_count,
                round(full_seconds, 4),
                None,
            ),
            (
                "partition_pruned_scan",
                pruned_count,
                round(pruned_seconds, 4),
                round(speedup, 2),
            ),
        ],
        ["query_type", "row_count", "elapsed_seconds", "speedup_vs_full_scan"],
    )

    show_and_save(pruning_result, output_root, "partition_pruning", "Partition pruning timing")

    print("\n=== Partition pruning execution plan ===")
    pruned_df.explain(True)

    spark.stop()
    print(f"\nAnalytics CSV files written under {output_root.resolve()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
