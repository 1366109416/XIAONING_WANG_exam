"""
Kafka helpers for the AeroSense REST API.
"""

from __future__ import annotations

import json
import time
import uuid
from typing import Iterable

from kafka import KafkaConsumer, KafkaProducer, TopicPartition


TOPIC = "sensor-events"
BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9096"


def _decode_record(record) -> dict | None:
    try:
        payload = json.loads(record.value.decode("utf-8"))
        payload["_kafka"] = {
            "partition": record.partition,
            "offset": record.offset,
            "key": record.key.decode("utf-8") if record.key else None,
        }
        return payload
    except (UnicodeDecodeError, json.JSONDecodeError, AttributeError):
        return None


def latest_reading(sensor_type: str) -> dict | None:
    """
    Return the latest Kafka reading for a sensor type.

    The exam data volume is small, so a bounded scan from the beginning is
    simple and deterministic for local review.
    """
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=f"aerosense-api-latest-{uuid.uuid4()}",
        consumer_timeout_ms=3500,
    )

    latest = None
    try:
        for record in consumer:
            payload = _decode_record(record)
            if payload and payload.get("sensor") == sensor_type:
                latest = payload
    finally:
        consumer.close()

    return latest


def recent_anomalies(sensor_type: str | None = None, limit: int = 20) -> list[dict]:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=f"aerosense-api-anomalies-{uuid.uuid4()}",
        consumer_timeout_ms=3500,
    )

    anomalies: list[dict] = []
    try:
        for record in consumer:
            payload = _decode_record(record)
            if not payload or not payload.get("anomaly", False):
                continue
            if sensor_type and payload.get("sensor") != sensor_type:
                continue
            anomalies.append(payload)
    finally:
        consumer.close()

    return anomalies[-limit:]


def publish_reading(reading: dict) -> dict:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        linger_ms=20,
        batch_size=32768,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
    )

    try:
        future = producer.send(TOPIC, key=reading["sensor"], value=reading)
        metadata = future.get(timeout=15)
        producer.flush(timeout=15)
        return {"partition": metadata.partition, "offset": metadata.offset}
    finally:
        producer.close(timeout=10)

