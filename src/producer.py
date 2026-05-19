"""
Kafka producer for AeroSense sensor events.

The script generates realistic IoT readings and publishes them to the
sensor-events topic using reliable Kafka producer settings.
"""

from __future__ import annotations

import argparse
import json
import random
import signal
import sys
import time
from dataclasses import dataclass
from typing import Dict, Tuple

from kafka import KafkaProducer
from kafka.errors import KafkaError


BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9096"
TOPIC = "sensor-events"

SENSOR_RANGES: Dict[str, Tuple[float, float, str]] = {
    "temperature": (15.0, 45.0, "C"),
    "humidity": (30.0, 95.0, "%"),
    "pressure": (980.0, 1040.0, "hPa"),
}

NORMAL_RANGES: Dict[str, Tuple[float, float]] = {
    "temperature": (15.0, 35.0),
    "humidity": (30.0, 90.0),
    "pressure": (990.0, 1030.0),
}

ANOMALY_RANGES: Dict[str, Tuple[Tuple[float, float], ...]] = {
    "temperature": (36.0, 45.0),
    "humidity": (91.0, 95.0),
    "pressure": ((980.0, 989.0), (1031.0, 1040.0)),
}


@dataclass
class ProducerStats:
    sent: int = 0
    anomalies: int = 0
    failed: int = 0


running = True


def stop_gracefully(signum, frame) -> None:
    del signum, frame
    global running
    running = False


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Produce AeroSense sensor events to Kafka.")
    parser.add_argument("--count", type=int, default=100, help="Number of events to produce.")
    parser.add_argument("--rate", type=float, default=20.0, help="Target events per second.")
    parser.add_argument("--source", default="site-A-rack-12", help="Sensor site identifier.")
    parser.add_argument(
        "--anomaly-ratio",
        type=float,
        default=0.12,
        help="Approximate anomaly ratio. Must be at least 0.10 for the exam.",
    )
    return parser.parse_args()


def validate_args(args: argparse.Namespace) -> None:
    if args.count < 1:
        raise ValueError("--count must be greater than 0.")
    if args.rate <= 0:
        raise ValueError("--rate must be greater than 0.")
    if args.anomaly_ratio < 0.10 or args.anomaly_ratio > 1.0:
        raise ValueError("--anomaly-ratio must be between 0.10 and 1.0.")
    if not args.source.strip():
        raise ValueError("--source must not be empty.")


def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        linger_ms=20,
        batch_size=32768,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
    )


def build_anomaly_plan(count: int, anomaly_ratio: float) -> list[bool]:
    anomaly_count = max(int(count * anomaly_ratio), int(count * 0.10 + 0.999))
    plan = [True] * anomaly_count + [False] * (count - anomaly_count)
    random.shuffle(plan)
    return plan


def generate_event(source: str, is_anomaly: bool) -> dict:
    sensor = random.choice(list(SENSOR_RANGES))
    _low, _high, unit = SENSOR_RANGES[sensor]

    if is_anomaly:
        anomaly_range = ANOMALY_RANGES[sensor]
        if isinstance(anomaly_range[0], tuple):
            anomaly_low, anomaly_high = random.choice(anomaly_range)
        else:
            anomaly_low, anomaly_high = anomaly_range
        value = random.uniform(anomaly_low, anomaly_high)
    else:
        low, high = NORMAL_RANGES[sensor]
        value = random.uniform(low, high)

    return {
        "sensor": sensor,
        "value": round(value, 2),
        "unit": unit,
        "timestamp": int(time.time() * 1000),
        "source": source,
        "anomaly": is_anomaly,
    }


def on_success(stats: ProducerStats, event: dict, metadata) -> None:
    stats.sent += 1
    if event["anomaly"]:
        stats.anomalies += 1
    print(
        "sent "
        f"sensor={event['sensor']} value={event['value']} anomaly={event['anomaly']} "
        f"partition={metadata.partition} offset={metadata.offset}"
    )


def on_error(stats: ProducerStats, exc: BaseException) -> None:
    stats.failed += 1
    print(f"send failed: {exc}", file=sys.stderr)


def main() -> int:
    signal.signal(signal.SIGINT, stop_gracefully)
    signal.signal(signal.SIGTERM, stop_gracefully)

    args = parse_args()
    validate_args(args)

    stats = ProducerStats()
    delay = 1.0 / args.rate
    producer = make_producer()
    anomaly_plan = build_anomaly_plan(args.count, args.anomaly_ratio)

    print(
        f"Producing {args.count} events to {TOPIC} at {args.rate} event/s "
        f"from source={args.source}"
    )

    try:
        for is_anomaly in anomaly_plan:
            if not running:
                break

            event = generate_event(args.source, is_anomaly)
            future = producer.send(TOPIC, key=event["sensor"], value=event)
            future.add_callback(lambda metadata, e=event: on_success(stats, e, metadata))
            future.add_errback(lambda exc: on_error(stats, exc))
            time.sleep(delay)

        producer.flush(timeout=30)
    except KafkaError as exc:
        print(f"Kafka error: {exc}", file=sys.stderr)
        return 2
    finally:
        producer.close(timeout=10)

    print(
        f"Finished. sent={stats.sent} anomalies={stats.anomalies} "
        f"failed={stats.failed} anomaly_ratio={stats.anomalies / max(stats.sent, 1):.2%}"
    )
    return 0 if stats.failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
