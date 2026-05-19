# AeroSense IoT Data Engineering Platform

Final practical assessment for **Big Data Engineering - XICS404**.

Student: **Wang Xiaoning**  
Exam project: end-to-end data engineering platform for industrial IoT sensor data.

## 1. Overview

This project implements a local data engineering platform for AeroSense, a company that monitors industrial environments with IoT sensors. The platform covers the full path from sensor event generation to Kafka ingestion, Spark processing, local data lake storage, analytical queries, and REST API exposure.

The project uses:

- Docker Compose and Confluent Kafka 7.5.0 for the three-broker Kafka cluster.
- Python 3.9+ and `kafka-python-ng` for event generation and API publishing.
- PySpark 3.5.3 for Structured Streaming and Spark SQL analytics.
- Parquet with Snappy compression for the local data lake.
- Flask 3.1.3 for the REST API.

The implementation keeps the schema and conventions from the course sessions, but the exam code was written from scratch for this project.

## 2. Architecture

```text
+-------------------+       +-------------------------------+
| Python producer   | ----> | Kafka cluster                  |
| src/producer.py   |       | topic: sensor-events           |
+-------------------+       | partitions=3, RF=3, min ISR=2 |
                            +---------------+---------------+
                                            |
                                            v
                            +---------------+---------------+
                            | Spark Structured Streaming     |
                            | src/spark_pipeline.py          |
                            | parse JSON, validate, detect   |
                            | anomalies, aggregate windows   |
                            +---------------+---------------+
                                            |
                                            v
                            +---------------+---------------+
                            | Local data lake                |
                            | raw / curated / consumption    |
                            | Parquet + Hive-style partitions|
                            +---------------+---------------+
                                            |
                         +------------------+------------------+
                         |                                     |
                         v                                     v
              +----------+----------+              +-----------+----------+
              | Spark SQL analytics |              | Flask REST API       |
              | src/analytics.py    |              | src/api/app.py       |
              +---------------------+              +----------------------+
```

Main data flow:

```text
sensor events -> Kafka -> Spark streaming -> Parquet data lake
                                      -> Spark SQL CSV outputs
                                      -> Flask API responses
```

## 3. Repository Structure

```text
WANG_XIAONING_exam/
|-- README.md
|-- docker-compose.yml
|-- requirements.txt
|-- docs/
|   |-- architecture.md
|   |-- fault_tolerance.md
|   |-- analytics.md
|   `-- reflection.md
|-- src/
|   |-- producer.py
|   |-- consumer.py
|   |-- spark_pipeline.py
|   |-- analytics.py
|   `-- api/
|       |-- app.py
|       |-- kafka_utils.py
|       `-- lake_utils.py
|-- outputs/
|   |-- analytics/
|   `-- screenshots/
`-- tests/
    `-- test_curl_commands.sh
```

## 4. Prerequisites

Required tools:

- Docker and Docker Compose v2
- Python 3.9+
- Java available for Spark
- PySpark 3.5.3

Install Python dependencies:

```bash
python -m pip install -r requirements.txt
```

On Windows, Spark also needs Hadoop native utilities. In my local exam environment I used:

```powershell
$env:HADOOP_HOME="D:\hadoop"
$env:PATH="$env:HADOOP_HOME\bin;$env:PATH"
```

The directory contained `winutils.exe` and `hadoop.dll`. On Linux/macOS this step is not required.

## 5. Execution Instructions

### 5.1 Start Kafka

```bash
docker compose up -d
docker compose ps
```

Create and inspect the topic:

```bash
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --create --topic sensor-events --partitions 3 --replication-factor 3
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic sensor-events
```

Kafka UI is available at:

```text
http://localhost:8080
```

### 5.2 Run the Producer

```bash
python src/producer.py --count 80 --rate 20 --source site-A-rack-12
```

The producer emits JSON messages with this schema:

```json
{
  "sensor": "temperature",
  "value": 38.5,
  "unit": "C",
  "timestamp": 1779154986709,
  "source": "site-A-rack-12",
  "anomaly": true
}
```

### 5.3 Run the Spark Streaming Pipeline

Default data lake paths:

- Windows: `D:\tmp\datalake`
- Linux/macOS: `/tmp/datalake`

These can be overridden with `DATA_LAKE_ROOT` and `CHECKPOINT_ROOT`.

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 src/spark_pipeline.py --duration 90
```

Check the three zones:

```powershell
Get-ChildItem D:\tmp\datalake\raw -Recurse -File | Select-Object -First 5 FullName
Get-ChildItem D:\tmp\datalake\curated -Recurse -File | Select-Object -First 5 FullName
Get-ChildItem D:\tmp\datalake\consumption -Recurse -File | Select-Object -First 5 FullName
```

Expected layout:

```text
raw/source=kafka/topic=sensor-events/year=YYYY/month=M/day=D/hour=H
curated/domain=iot/sensor_type=temperature/year=YYYY/month=M/day=D
consumption/use_case=sensor_averages/sensor_type=temperature/year=YYYY/month=M
```

### 5.4 Run Analytics

```bash
spark-submit src/analytics.py
```

CSV files are written to:

```text
outputs/analytics/
```

Generated files:

- `top_anomaly_hours.csv`
- `sensor_summary.csv`
- `temperature_daily.csv`
- `partition_pruning.csv`

### 5.5 Run the REST API

In one terminal:

```powershell
$env:DATA_LAKE_ROOT="D:\tmp\datalake"
python src/api/app.py
```

In another terminal:

```bash
curl -s http://localhost:5000/api/v1/health
curl -s http://localhost:5000/api/v1/sensors
curl -s http://localhost:5000/api/v1/sensors/temperature/latest
curl -s "http://localhost:5000/api/v1/sensors/temperature/stats?days=7"
curl -s "http://localhost:5000/api/v1/anomalies?sensor=temperature&limit=5"
```

For POST testing on Windows PowerShell, writing the JSON body to a file avoids quoting problems:

```powershell
Set-Content -Path .\outputs\post_reading.json -Value '{"sensor":"temperature","value":38.5,"source":"curl-test"}' -NoNewline -Encoding ascii
curl.exe -s -X POST "http://localhost:5000/api/v1/readings" -H "Content-Type: application/json" --data-binary "@outputs/post_reading.json"
```

Error handling examples:

```bash
curl -i "http://localhost:5000/api/v1/sensors/temperature/stats?days=abc"
```

```powershell
Set-Content -Path .\outputs\bad_reading.json -Value '{"sensor":"co2","value":500,"source":"curl-test"}' -NoNewline -Encoding ascii
curl.exe -i -X POST "http://localhost:5000/api/v1/readings" -H "Content-Type: application/json" --data-binary "@outputs/bad_reading.json"
```

## 6. Technical Choices

### Curated Zone Partitioning Strategy

The Curated zone is partitioned by `sensor_type/year/month/day`. I chose `sensor_type` first because most queries compare one sensor family at a time, for example temperature daily evolution or anomaly inspection for one sensor. The date fields are then used for time filtering. I avoided partitioning by `source` or raw timestamp because those fields would create many small partitions and make the small-file problem worse. A possible alternative would be `year/month/day/sensor_type`, which is better for pure time-range scans but less direct for sensor-specific queries.

### Spark Structured Streaming Output Mode

For Raw and Curated data, I used `append` mode because each valid event is immutable once parsed. For the windowed Consumption output, the aggregation uses watermarking and writes batches through `foreachBatch`. This made the local exam run more reliable because the job can materialize window updates in a short test duration. A stricter production design could use append mode after the watermark has closed windows, but it would require waiting longer before seeing output.

### Replication Factor and `min.insync.replicas`

The Kafka topic uses replication factor `3` and `min.insync.replicas=2`. This matches the three-broker cluster and allows the topic to remain available after one broker failure while still requiring more than one synchronized copy for reliable writes. A replication factor of `1` would be faster but would not demonstrate fault tolerance. A higher replication factor is impossible here because the cluster only has three brokers.

### Event Time vs Ingestion Time

The Raw zone is partitioned by ingestion time because it records when the platform received the event. This is useful for troubleshooting ingestion delays and replay behavior. The Curated zone uses event time because analytical questions are about when the sensor measurement happened. The Consumption zone also uses window start time, since averages are business-time aggregates rather than file arrival summaries.

### End-to-End Delivery Semantics

The platform is closest to at-least-once delivery. The producer uses `acks=all`, retries, and `max_in_flight_requests_per_connection=1`, which reduces message loss risk. Spark Structured Streaming uses checkpoints for offset tracking and sink progress. However, with separate sinks for Raw, Curated, and Consumption, a failure between sinks can still create partial output unless replay and idempotent write policies are carefully managed. Exactly-once semantics would require stronger transactional guarantees across all sinks, which is beyond the scope of this local exam project.

## 7. Results

### Kafka and Producer

- Topic: `sensor-events`
- Partitions: `3`
- Replication factor: `3`
- `min.insync.replicas=2`
- Producer run: `80` events, `9` anomalies, `0` failures, anomaly ratio `11.25%`.
- Kafka key is the sensor type, which keeps events of the same sensor family ordered within their partition.

### Spark Pipeline

The Spark run started three queries:

```text
raw_sensor_events
curated_sensor_events
sensor_average_windows
```

The three data lake zones were populated under `D:\tmp\datalake` in the required Hive-style layout.

### Analytics

Latest analytics run:

- Top anomaly hour: `2026-05-19 08:00:00`, with `34` anomalies.
- Temperature daily summary: `115` observations, mean `26.74`, anomaly count `16`.
- Partition pruning:
  - Full scan: `300` rows in `0.2228` seconds.
  - Pruned scan: `115` rows in `0.0772` seconds.
  - Speedup: `2.89x`.

The Spark plan showed `PartitionFilters`, confirming that Spark applied partition pruning.

### REST API

All required endpoints were implemented:

```text
GET  /api/v1/health
GET  /api/v1/sensors
GET  /api/v1/sensors/<type>/latest
GET  /api/v1/sensors/<type>/stats?days=N
GET  /api/v1/anomalies?sensor=<type>&limit=N
POST /api/v1/readings
```

The POST endpoint successfully published a reading to Kafka and returned `partition=2`, `offset=212` during testing. The API also returned `400` for malformed query parameters and `422` for semantically invalid sensor types.

## 8. Screenshot Evidence

Screenshots should be stored under `outputs/screenshots/` with English file names. Suggested names:

- `01_docker_compose_ps.png`
- `02_kafka_topic_create.png`
- `03_kafka_topic_describe_before_failure.png`
- `04_kafka_topic_describe_after_failure.png`
- `05_kafka_topic_describe_after_recovery.png`
- `06_producer_run.png`
- `07_kafka_console_consumer_schema.png`
- `08_pyspark_version.png`
- `09_spark_environment_hadoop_files.png`
- `10_spark_pipeline_started_stopped.png`
- `11_datalake_three_zones.png`
- `12_analytics_tables.png`
- `13_analytics_execution_plan.png`
- `14_analytics_csv_files.png`
- `15_api_server_start.png`
- `16_api_get_health_and_sensors.png`
- `17_api_get_latest_stats_anomalies.png`
- `18_api_post_success.png`
- `19_api_error_400_422.png`

## 9. Limitations and Improvements

This project is intentionally local and small-scale. The data volume is enough to demonstrate the architecture, but it does not represent several thousand events per second. With two more days, I would add automated integration tests, Dockerize the API and Spark environment more fully, and add compaction logic for the data lake. I would also make the multi-sink streaming writes more robust by introducing idempotent output keys or a table format such as Delta Lake or Iceberg.
