# Reflection Questions

## 1. Crash after Raw write but before Curated write

If the pipeline crashes after writing to Raw but before writing to Curated, the platform may contain the same event only in Raw. This is not data loss, because Raw keeps the original Kafka payload, but it is an inconsistent state between zones. Separate checkpoints per sink help Spark resume each sink from its last committed progress. In a production system I would also add idempotent output keys or a table format such as Delta Lake/Iceberg so replay can safely rebuild Curated without duplicates.

## 2. Scaling the producer to 50,000 messages per second

The first bottlenecks would probably be Kafka partition throughput, producer batching/network I/O, and Spark micro-batch processing time. With only three partitions, parallelism is limited. I would increase the number of partitions, tune producer batch size and linger time, and run Spark with more executors. I would also monitor consumer lag because sustained lag growth would show that Spark cannot keep up with ingestion.

## 3. Kafka as source of truth vs Parquet data lake

Kafka is a good short-term source of truth for replaying recent event streams and decoupling producers from consumers. It is less convenient for long historical analysis because retention is usually limited and querying raw Kafka offsets is not analyst-friendly. A Parquet data lake is better for months of history, SQL analytics, compression, and partition pruning. I would use Kafka for real-time ingestion and replay windows, and Parquet as the long-term analytical source of truth.

## 4. Broken sensor emitting aberrant values for 2 hours

The current architecture detects this with the Spark anomaly rule: high temperature, high humidity, or pressure outside the expected operational range. These records are not deleted; they remain in Raw and Curated with `is_anomaly=true`. To isolate the issue better, I would add a quarantine or quality layer containing the sensor id/source, anomaly reason, and time interval. This would let analysts exclude bad points from normal aggregates without losing auditability.

## 5. Adding a new `co2` sensor type

The following files would need changes:

- `src/producer.py`: add `co2` to the sensor ranges, unit, and anomaly generation.
- `src/spark_pipeline.py`: extend the schema validation and anomaly rule for CO2 thresholds.
- `src/api/app.py`: add `co2` to `VALID_SENSORS` and `UNITS`.
- `src/api/lake_utils.py`: no structural change if the Curated data contains `sensor_type=co2`.
- `README.md`: update the data contract, endpoint examples, and limitations.
- Tests/curl examples: add at least one valid CO2 POST and one stats query.

The data lake partitioning by `sensor_type` can naturally support `sensor_type=co2`, so no directory redesign is needed.
