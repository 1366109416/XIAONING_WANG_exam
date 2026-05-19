"""
Spark Structured Streaming pipeline for AeroSense sensor events.

The job reads JSON events from Kafka, writes raw records, curated records,
and 5-minute aggregate windows to a local three-zone data lake.
"""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    dayofmonth,
    from_json,
    hour,
    max as spark_max,
    min as spark_min,
    month,
    stddev,
    sum as spark_sum,
    timestamp_millis,
    to_date,
    when,
    window,
    year,
)
from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType


TOPIC = "sensor-events"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9094,localhost:9096")
DEFAULT_LAKE_ROOT = "D:/tmp/datalake" if os.name == "nt" else "/tmp/datalake"
DEFAULT_CHECKPOINT_ROOT = "D:/tmp/aerosense-checkpoints" if os.name == "nt" else "/tmp/aerosense-checkpoints"

DATA_LAKE_ROOT = Path(os.getenv("DATA_LAKE_ROOT", DEFAULT_LAKE_ROOT))
CHECKPOINT_ROOT = Path(os.getenv("CHECKPOINT_ROOT", DEFAULT_CHECKPOINT_ROOT))

PHYSICAL_RANGES = {
    "temperature": (15.0, 45.0),
    "humidity": (30.0, 95.0),
    "pressure": (980.0, 1040.0),
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the AeroSense Spark streaming pipeline.")
    parser.add_argument(
        "--duration",
        type=int,
        default=90,
        help="Number of seconds to run before stopping. Use 0 to run until interrupted.",
    )
    parser.add_argument("--trigger", default="10 seconds", help="Structured Streaming trigger interval.")
    return parser.parse_args()


def make_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("AeroSenseSensorPipeline")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.hadoop.io.native.lib.available", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def event_schema() -> StructType:
    return StructType(
        [
            StructField("sensor", StringType(), nullable=False),
            StructField("value", DoubleType(), nullable=False),
            StructField("unit", StringType(), nullable=False),
            StructField("timestamp", LongType(), nullable=False),
            StructField("source", StringType(), nullable=False),
            StructField("anomaly", BooleanType(), nullable=False),
        ]
    )


def ensure_directories() -> None:
    for path in [
        DATA_LAKE_ROOT / "raw",
        DATA_LAKE_ROOT / "curated",
        DATA_LAKE_ROOT / "consumption",
        CHECKPOINT_ROOT / "raw",
        CHECKPOINT_ROOT / "curated",
        CHECKPOINT_ROOT / "consumption",
    ]:
        path.mkdir(parents=True, exist_ok=True)


def spark_path(path: Path) -> str:
    return "file:///" + str(path.resolve()).replace("\\", "/").replace(" ", "%20")


def read_kafka(spark: SparkSession):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def build_streams(kafka_df, schema: StructType):
    base = kafka_df.select(
        col("key").cast("string").alias("message_key"),
        col("value").cast("string").alias("raw_json"),
        col("topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingestion_time"),
    )

    raw = (
        base.withColumn("year", year("ingestion_time"))
        .withColumn("month", month("ingestion_time"))
        .withColumn("day", dayofmonth("ingestion_time"))
        .withColumn("hour", hour("ingestion_time"))
    )

    parsed = base.withColumn("payload", from_json(col("raw_json"), schema)).where(col("payload").isNotNull())

    curated = parsed.select(
        col("payload.sensor").alias("sensor_type"),
        col("payload.value").alias("value"),
        col("payload.unit").alias("unit"),
        timestamp_millis(col("payload.timestamp")).alias("event_time"),
        col("payload.source").alias("source"),
        col("payload.anomaly").alias("producer_anomaly"),
        col("message_key"),
        col("kafka_partition"),
        col("kafka_offset"),
        col("ingestion_time"),
        col("raw_json"),
    )

    valid = curated.where(
        (
            (col("sensor_type") == "temperature")
            & col("value").between(PHYSICAL_RANGES["temperature"][0], PHYSICAL_RANGES["temperature"][1])
        )
        | (
            (col("sensor_type") == "humidity")
            & col("value").between(PHYSICAL_RANGES["humidity"][0], PHYSICAL_RANGES["humidity"][1])
        )
        | (
            (col("sensor_type") == "pressure")
            & col("value").between(PHYSICAL_RANGES["pressure"][0], PHYSICAL_RANGES["pressure"][1])
        )
    )

    enriched = (
        valid.withColumn(
            "is_anomaly",
            when((col("sensor_type") == "temperature") & (col("value") > 35.0), True)
            .when((col("sensor_type") == "humidity") & (col("value") > 90.0), True)
            .when((col("sensor_type") == "pressure") & ((col("value") < 990.0) | (col("value") > 1030.0)), True)
            .otherwise(False),
        )
        .withColumn("event_date", to_date("event_time"))
        .withColumn("year", year("event_time"))
        .withColumn("month", month("event_time"))
        .withColumn("day", dayofmonth("event_time"))
    )

    aggregates = (
        enriched.withWatermark("event_time", "2 minutes")
        .groupBy(window("event_time", "5 minutes"), col("sensor_type"))
        .agg(
            avg("value").alias("mean_value"),
            spark_min("value").alias("min_value"),
            spark_max("value").alias("max_value"),
            stddev("value").alias("stddev_value"),
            count("*").alias("observation_count"),
            spark_sum(when(col("is_anomaly"), 1).otherwise(0)).alias("anomaly_count"),
        )
        .select(
            col("sensor_type"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("mean_value"),
            col("min_value"),
            col("max_value"),
            col("stddev_value"),
            col("observation_count"),
            col("anomaly_count"),
        )
        .withColumn("year", year("window_start"))
        .withColumn("month", month("window_start"))
    )

    return raw, enriched, aggregates


def start_queries(raw, curated, aggregates, trigger: str):
    raw_path = DATA_LAKE_ROOT / "raw" / "source=kafka" / "topic=sensor-events"
    curated_path = DATA_LAKE_ROOT / "curated" / "domain=iot"
    consumption_path = DATA_LAKE_ROOT / "consumption" / "use_case=sensor_averages"

    raw_query = (
        raw.writeStream.format("parquet")
        .outputMode("append")
        .option("path", spark_path(raw_path))
        .option("checkpointLocation", spark_path(CHECKPOINT_ROOT / "raw"))
        .partitionBy("year", "month", "day", "hour")
        .trigger(processingTime=trigger)
        .queryName("raw_sensor_events")
        .start()
    )

    curated_query = (
        curated.writeStream.format("parquet")
        .outputMode("append")
        .option("path", spark_path(curated_path))
        .option("checkpointLocation", spark_path(CHECKPOINT_ROOT / "curated"))
        .partitionBy("sensor_type", "year", "month", "day")
        .trigger(processingTime=trigger)
        .queryName("curated_sensor_events")
        .start()
    )

    def write_consumption_batch(batch_df, batch_id: int) -> None:
        del batch_id
        if batch_df.take(1):
            (
                batch_df.write.mode("append")
                .partitionBy("sensor_type", "year", "month")
                .parquet(spark_path(consumption_path))
            )

    consumption_query = (
        aggregates.writeStream.outputMode("update")
        .option("checkpointLocation", spark_path(CHECKPOINT_ROOT / "consumption"))
        .foreachBatch(write_consumption_batch)
        .trigger(processingTime=trigger)
        .queryName("sensor_average_windows")
        .start()
    )

    return [raw_query, curated_query, consumption_query]


def main() -> int:
    args = parse_args()
    ensure_directories()

    spark = make_spark()
    kafka_df = read_kafka(spark)
    raw, curated, aggregates = build_streams(kafka_df, event_schema())
    queries = start_queries(raw, curated, aggregates, args.trigger)

    print(f"Spark pipeline started. data_lake={DATA_LAKE_ROOT} checkpoints={CHECKPOINT_ROOT}")
    print("Queries:", ", ".join(query.name for query in queries))

    try:
        if args.duration == 0:
            spark.streams.awaitAnyTermination()
        else:
            deadline = time.time() + args.duration
            while time.time() < deadline and all(query.isActive for query in queries):
                time.sleep(2)
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()

    failed = [query for query in queries if query.exception() is not None]
    if failed:
        for query in failed:
            print(f"Query failed: {query.name}: {query.exception()}", flush=True)
        return 1

    print("Spark pipeline stopped cleanly.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
