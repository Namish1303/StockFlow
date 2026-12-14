"""Read JSON order events from the local Kafka orders topic."""

import json
import os
import argparse

from confluent_kafka import Consumer, KafkaError


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--max-messages",
        type=int,
        help="Stop after receiving this many valid JSON events.",
    )
    args = parser.parse_args()
    if args.max_messages is not None and args.max_messages <= 0:
        parser.error("--max-messages must be greater than zero")

    bootstrap_server = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_ORDERS_TOPIC", "orders")
    group_id = os.getenv("KAFKA_CONSUMER_GROUP", "phase2-order-consumer")

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_server,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])

    print(f"Listening to topic '{topic}' as consumer group '{group_id}'.")
    print("Press Ctrl+C to stop.")

    valid_message_count = 0
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Kafka consumer error: {message.error()}")
                continue

            try:
                event = json.loads(message.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                print(f"Received invalid JSON at offset {message.offset()}: {error}")
                continue

            print(
                f"Received partition={message.partition()} "
                f"offset={message.offset()}: {json.dumps(event)}"
            )
            valid_message_count += 1
            if args.max_messages is not None and valid_message_count >= args.max_messages:
                print(f"Received {valid_message_count} valid event(s); stopping.")
                break
    except KeyboardInterrupt:
        print("Stopping consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
