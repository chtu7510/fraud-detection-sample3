"""
Replay helper: consume from a source Kafka topic and re-publish to a target topic.
Usage:
  PYTHONPATH=. KAFKA_BROKERS=localhost:9092 SOURCE=transactions TARGET=transactions-replay python utils/replay_topic.py
Optional env:
  GROUP_ID (default: replay-tool)
  AUTO_OFFSET_RESET (default: earliest)
  MAX_MESSAGES (int, optional): stop after this many messages
"""
import json
import os
import sys
from typing import Optional

from kafka import KafkaConsumer, KafkaProducer


def main():
    brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
    source = os.getenv("SOURCE")
    target = os.getenv("TARGET")
    group_id = os.getenv("GROUP_ID", "replay-tool")
    auto_reset = os.getenv("AUTO_OFFSET_RESET", "earliest")
    max_messages: Optional[int] = None
    try:
        max_messages_env = os.getenv("MAX_MESSAGES")
        if max_messages_env:
            max_messages = int(max_messages_env)
    except ValueError:
        print("MAX_MESSAGES must be an integer", file=sys.stderr)
        sys.exit(1)

    if not source or not target:
        print("SOURCE and TARGET env vars are required", file=sys.stderr)
        sys.exit(1)

    consumer = KafkaConsumer(
        source,
        bootstrap_servers=brokers.split(","),
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset=auto_reset,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    producer = KafkaProducer(
        bootstrap_servers=brokers.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    count = 0
    try:
        for msg in consumer:
            producer.send(target, msg.value, key=msg.key)
            count += 1
            if max_messages and count >= max_messages:
                break
    finally:
        producer.flush()
        producer.close()
        consumer.close()
        print(f"Replayed {count} messages from {source} to {target}")


if __name__ == "__main__":
    main()
