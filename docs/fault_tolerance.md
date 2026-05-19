# Fault Tolerance Evidence

This document records the Kafka topic state before, during, and after a single broker failure test.

## Topic Configuration

Topic: `sensor-events`

- Partitions: `3`
- Replication factor: `3`
- Minimum in-sync replicas: `2`
- Bootstrap server used for inspection: `kafka1:29092` before the failure, then `kafka2:29092` while `kafka1` was stopped.

## Before Broker Failure

Command:

```bash
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic sensor-events
```

Observed state:

```text
Topic: sensor-events  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=2
Topic: sensor-events  Partition: 0  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
Topic: sensor-events  Partition: 1  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
Topic: sensor-events  Partition: 2  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
```

Before the failure, all three partitions had all three brokers in the ISR. The leaders were distributed across brokers `3`, `1`, and `2`.

## Failure Test

Command:

```bash
docker stop kafka1
Start-Sleep -Seconds 10
docker exec kafka2 kafka-topics --bootstrap-server kafka2:29092 --describe --topic sensor-events
```

Observed state:

```text
Topic: sensor-events  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=2
Topic: sensor-events  Partition: 0  Leader: 3  Replicas: 3,1,2  Isr: 3,2
Topic: sensor-events  Partition: 1  Leader: 2  Replicas: 1,2,3  Isr: 2,3
Topic: sensor-events  Partition: 2  Leader: 2  Replicas: 2,3,1  Isr: 2,3
```

Partition `1` originally had broker `1` as leader. After stopping `kafka1`, Kafka elected broker `2` as the new leader for this partition. Broker `1` disappeared from the ISR lists, while the topic remained available through brokers `2` and `3`.

## Recovery

Command:

```bash
docker start kafka1
Start-Sleep -Seconds 15
docker exec kafka2 kafka-topics --bootstrap-server kafka2:29092 --describe --topic sensor-events
```

Observed state:

```text
Topic: sensor-events  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=2
Topic: sensor-events  Partition: 0  Leader: 3  Replicas: 3,1,2  Isr: 3,2,1
Topic: sensor-events  Partition: 1  Leader: 2  Replicas: 1,2,3  Isr: 2,3,1
Topic: sensor-events  Partition: 2  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
```

After restarting `kafka1`, broker `1` rejoined the ISR for all partitions. The leader did not automatically move back to broker `1`, which is normal Kafka behavior.

## Interpretation

The test demonstrates Kafka fault tolerance with replication factor `3` and `min.insync.replicas=2`. When one broker failed, the topic stayed available because two replicas were still synchronized. Kafka automatically re-elected a leader for the affected partition, and the recovered broker rejoined the ISR after catching up.
