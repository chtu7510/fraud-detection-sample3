"""
Consume enriched transactions from Kafka and persist them to Postgres.

Usage:
  PYTHONPATH=. POSTGRES_DSN=postgres://user:pass@host:5432/db \
  KAFKA_BROKERS=localhost:9092 \
  python utils/persist_enriched.py

Env:
  POSTGRES_DSN    Required Postgres DSN
  KAFKA_BROKERS   Kafka brokers (default localhost:9092)
  INPUT_TOPIC     Kafka topic (default enriched-transactions)
  GROUP_ID        Consumer group (default enricher-sink)
  POLL_TIMEOUT_MS Poll timeout (default 1000)
  BATCH_SIZE      Buffer size before flush (default 200)
  TABLE_NAME      Postgres table name (default enriched_history)
"""
import asyncio
import json
import os
import sys
from typing import Any, Dict, List

from aiokafka import AIOKafkaConsumer

try:
    import psycopg2  # type: ignore
    from psycopg2.extras import execute_batch  # type: ignore
except Exception:
    psycopg2 = None
    execute_batch = None


def ensure_table(conn, table: str):
    with conn.cursor() as cur:
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {table} (
                transaction_id TEXT PRIMARY KEY,
                payload JSONB NOT NULL,
                inserted_at TIMESTAMPTZ DEFAULT NOW()
            );
            """
        )
    conn.commit()


def flush_batch(conn, table: str, rows: List[Dict[str, Any]]):
    if not rows:
        return
    values = [(row.get("TransactionID"), json.dumps(row)) for row in rows if row.get("TransactionID")]
    if not values:
        return
    with conn.cursor() as cur:
        execute_batch(
            cur,
            f"""
            INSERT INTO {table} (transaction_id, payload)
            VALUES (%s, %s)
            ON CONFLICT (transaction_id) DO UPDATE
            SET payload = EXCLUDED.payload,
                inserted_at = NOW();
            """,
            values,
        )
    conn.commit()


async def main():
    if not psycopg2 or not execute_batch:
        print("psycopg2 is required for Postgres persistence", file=sys.stderr)
        sys.exit(1)
    dsn = os.getenv("POSTGRES_DSN")
    if not dsn:
        print("POSTGRES_DSN is required", file=sys.stderr)
        sys.exit(1)
    brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
    input_topic = os.getenv("INPUT_TOPIC", "enriched-transactions")
    group_id = os.getenv("GROUP_ID", "enricher-sink")
    poll_timeout_ms = int(os.getenv("POLL_TIMEOUT_MS", "1000"))
    batch_size = int(os.getenv("BATCH_SIZE", "200"))
    table = os.getenv("TABLE_NAME", "enriched_history")

    conn = psycopg2.connect(dsn)
    ensure_table(conn, table)

    consumer = AIOKafkaConsumer(
        input_topic,
        bootstrap_servers=brokers,
        group_id=group_id,
        enable_auto_commit=True,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    await consumer.start()
    print(f"[persist] consuming {input_topic} -> Postgres table {table}")
    buffer: List[Dict[str, Any]] = []
    try:
        while True:
            batch = await consumer.getmany(timeout_ms=poll_timeout_ms)
            if not batch:
                continue
            for _, messages in batch.items():
                for msg in messages:
                    buffer.append(msg.value)
                    if len(buffer) >= batch_size:
                        flush_batch(conn, table, buffer)
                        buffer.clear()
            if buffer:
                flush_batch(conn, table, buffer)
                buffer.clear()
    except asyncio.CancelledError:
        print("[persist] shutdown requested")
    finally:
        if buffer:
            flush_batch(conn, table, buffer)
        await consumer.stop()
        conn.close()


if __name__ == "__main__":
    asyncio.run(main())
