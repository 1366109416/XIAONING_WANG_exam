import argparse
import json

from kafka import KafkaConsumer


def build_consumer(topic: str, bootstrap_servers: str, group_id: str) -> KafkaConsumer:
    return KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Small Kafka consumer used for local testing.")
    parser.add_argument("--topic", default="sensor-events")
    parser.add_argument("--bootstrap-server", default="localhost:9092")
    parser.add_argument("--group-id", default="aerosense-debug-consumer")
    parser.add_argument("--max-messages", type=int, default=10)
    args = parser.parse_args()

    consumer = build_consumer(args.topic, args.bootstrap_server, args.group_id)
    print(f"Consuming up to {args.max_messages} messages from {args.topic}")

    try:
        for index, message in enumerate(consumer, start=1):
            print(
                f"{index}: key={message.key} partition={message.partition} "
                f"offset={message.offset} value={message.value}"
            )
            if index >= args.max_messages:
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
