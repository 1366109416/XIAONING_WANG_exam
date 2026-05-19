# Architecture

## Overview

The project implements a small but complete data engineering platform for IoT sensor readings. It follows the path required in the exam:

```text
Generation -> Kafka ingestion -> Spark processing -> Data Lake -> Analytics -> REST API
```

## Components

### Python Producer

`src/producer.py` generates realistic events for `temperature`, `humidity`, and `pressure`. It uses the sensor type as the Kafka key so that all records of the same type are routed consistently. The producer is configured with `acks=all`, `retries=5`, and `max_in_flight_requests_per_connection=1`.

### Kafka Cluster

The Kafka cluster runs with three brokers in KRaft mode. The `sensor-events` topic has three partitions and a replication factor of three. This allows one broker to fail while the topic remains available.

### Spark Streaming Pipeline

`src/spark_pipeline.py` subscribes to `sensor-events`, parses the JSON payload using an explicit schema, filters invalid physical values, computes an independent anomaly flag, and creates 5-minute sensor averages with a 2-minute watermark.

The job writes to three zones:

```text
raw/source=kafka/topic=sensor-events/year=YYYY/month=M/day=D/hour=H
curated/domain=iot/sensor_type=<type>/year=YYYY/month=M/day=D
consumption/use_case=sensor_averages/sensor_type=<type>/year=YYYY/month=M
```

Each sink has its own checkpoint directory.

### Spark SQL Analytics

`src/analytics.py` reads the Curated zone and computes the required analytical outputs. It also compares a full count with a count filtered on partition columns to demonstrate partition pruning.

### Flask API

`src/api/app.py` exposes the platform through REST endpoints. It reads latest/anomaly records from Kafka and daily statistics from the Curated data lake.

## Data Contract

Kafka messages use the following schema:

```json
{
  "sensor": "temperature",
  "value": 27.45,
  "unit": "C",
  "timestamp": 1779154986709,
  "source": "site-A-rack-12",
  "anomaly": false
}
```

Spark recomputes `is_anomaly` instead of trusting the producer flag. This gives the processing layer its own validation logic.
