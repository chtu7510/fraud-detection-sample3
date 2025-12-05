import asyncio
import json
import logging
import os
import time
import uuid
from typing import Any, Dict, Optional

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from prometheus_client import Counter, Histogram, start_http_server  # type: ignore

try:
    import redis  # type: ignore
except Exception:  # pragma: no cover - optional dependency
    redis = None

try:
    import psycopg2  # type: ignore
except Exception:  # pragma: no cover - optional dependency
    psycopg2 = None


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("enricher")

# Environment configuration
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "transactions")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "enriched-transactions")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "transactions-dlq")
GROUP_ID = os.getenv("GROUP_ID", "enricher-group")
POLL_TIMEOUT_MS = int(os.getenv("POLL_TIMEOUT_MS", "1000"))
REDIS_URL = os.getenv("REDIS_URL")  # e.g., redis://localhost:6379/0
POSTGRES_DSN = os.getenv("POSTGRES_DSN")  # e.g., postgres://user:pass@host:5432/db
CUSTOMER_TABLE = os.getenv("CUSTOMER_TABLE", "customer_metadata")
MERCHANT_TABLE = os.getenv("MERCHANT_TABLE", "merchant_metadata")
METRICS_PORT = int(os.getenv("METRICS_PORT", "9101"))

redis_client: Optional["redis.Redis"] = None
pg_conn = None
_memory_activity: Dict[str, Dict[str, Any]] = {}
_metadata_cache: Dict[str, Dict[str, Any]] = {}

ENRICH_COUNTER = Counter("enricher_messages_total", "Messages processed", ["status"])
ENRICH_DURATION = Histogram("enricher_process_seconds", "Enrichment duration", buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1))


def _bucket_amount(amount: Any) -> str:
    try:
        amt = float(amount)
    except Exception:
        return "unknown"
    if amt < 50:
        return "low"
    if amt < 200:
        return "medium"
    if amt < 1000:
        return "high"
    return "very_high"


async def _init_clients():
    global redis_client, pg_conn
    if REDIS_URL and redis_client is None:
        if not redis:
            logger.warning("redis package not installed; skipping Redis integration")
        else:
            try:
                redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
                # simple ping to validate connectivity
                redis_client.ping()
                logger.info("Connected to Redis at %s", REDIS_URL)
            except Exception:
                redis_client = None
                logger.exception("Failed to connect to Redis; proceeding without it")
    if POSTGRES_DSN and pg_conn is None:
        if not psycopg2:
            logger.warning("psycopg2 not installed; skipping Postgres integration")
        else:
            try:
                pg_conn = psycopg2.connect(POSTGRES_DSN)
                pg_conn.autocommit = True
                logger.info("Connected to Postgres")
            except Exception:
                pg_conn = None
                logger.exception("Failed to connect to Postgres; proceeding without it")


def _activity_key(entity: str, entity_id: Any) -> str:
    return f"{entity}:{entity_id}"


async def _fetch_recent_activity(entity: str, entity_id: Any) -> Dict[str, Any]:
    """
    Query Redis for recent activity for an entity (account or merchant), fallback to in-memory summary.
    """
    entity_key = _activity_key(entity, entity_id)
    loop = asyncio.get_running_loop()
    if redis_client:
        try:
            keys = [f"{entity_key}:last_amt", f"{entity_key}:last_ts", f"{entity_key}:count_1h", f"{entity_key}:sum_1h"]
            vals = await loop.run_in_executor(None, lambda: redis_client.mget(keys))
            result = {
                "last_amount": float(vals[0]) if vals[0] is not None else None,
                "last_ts": float(vals[1]) if vals[1] is not None else None,
                "count_1h": int(vals[2]) if vals[2] is not None else 0,
                "sum_1h": float(vals[3]) if vals[3] is not None else 0.0,
            }
            return result
        except Exception:
            logger.exception("Redis recent activity lookup failed")
    # Fallback in-memory
    return _memory_activity.get(entity_key, {"last_amount": None, "last_ts": None, "count_1h": 0, "sum_1h": 0.0})


async def _update_recent_activity(entity: str, entity_id: Any, amount: float, ts_ms: int):
    """
    Update Redis/in-memory with latest activity snapshot.
    """
    entity_key = _activity_key(entity, entity_id)
    loop = asyncio.get_running_loop()
    if redis_client:
        try:
            def _update():
                pipe = redis_client.pipeline()
                pipe.set(f"{entity_key}:last_amt", amount, ex=3600)
                pipe.set(f"{entity_key}:last_ts", ts_ms, ex=3600)
                pipe.incr(f"{entity_key}:count_1h")
                pipe.expire(f"{entity_key}:count_1h", 3600)
                pipe.incrbyfloat(f"{entity_key}:sum_1h", amount)
                pipe.expire(f"{entity_key}:sum_1h", 3600)
                pipe.execute()
            await loop.run_in_executor(None, _update)
            return
        except Exception:
            logger.exception("Redis recent activity update failed")
    # Fallback in-memory
    entry = _memory_activity.setdefault(entity_key, {"last_amount": None, "last_ts": None, "count_1h": 0, "sum_1h": 0.0})
    entry["last_amount"] = amount
    entry["last_ts"] = ts_ms
    entry["count_1h"] = entry.get("count_1h", 0) + 1
    entry["sum_1h"] = entry.get("sum_1h", 0.0) + amount


async def _fetch_metadata(account_id: Any, merchant_id: Any) -> Dict[str, Any]:
    """
    Query Postgres for customer/merchant metadata with simple caching; fallback to defaults.
    """
    cache_key = f"{account_id}:{merchant_id}"
    if cache_key in _metadata_cache:
        return _metadata_cache[cache_key]
    default = {
        "customer": {"risk_band": "unknown", "segment": "unknown", "country": None},
        "merchant": {"risk_band": "unknown", "category": None, "country": None},
    }
    if not pg_conn:
        _metadata_cache[cache_key] = default
        return default

    loop = asyncio.get_running_loop()

    def _query():
        customer = default["customer"].copy()
        merchant = default["merchant"].copy()
        try:
            with pg_conn.cursor() as cur:
                cur.execute(
                    f"SELECT risk_band, segment, country FROM {CUSTOMER_TABLE} WHERE account_id = %s LIMIT 1",
                    (account_id,),
                )
                row = cur.fetchone()
                if row:
                    customer = {"risk_band": row[0], "segment": row[1], "country": row[2]}
        except Exception:
            pass
        try:
            with pg_conn.cursor() as cur:
                cur.execute(
                    f"SELECT risk_band, category, country FROM {MERCHANT_TABLE} WHERE merchant_id = %s LIMIT 1",
                    (merchant_id,),
                )
                row = cur.fetchone()
                if row:
                    merchant = {"risk_band": row[0], "category": row[1], "country": row[2]}
        except Exception:
            pass
        return {"customer": customer, "merchant": merchant}

    try:
        result = await loop.run_in_executor(None, _query)
    except Exception:
        logger.exception("Postgres metadata lookup failed")
        result = default
    _metadata_cache[cache_key] = result
    return result


def _geo_features(payload: Dict[str, Any]) -> Dict[str, Any]:
    addr1 = payload.get("addr1")
    addr2 = payload.get("addr2")
    # Simple deterministic mapping for demo purposes.
    regions = ["NA", "EU", "APAC", "LATAM", "MEA"]
    region = regions[hash(str(addr1)) % len(regions)] if addr1 is not None else "unknown"
    subnet = None
    if payload.get("card1") is not None:
        subnet = f"10.{int(payload['card1']) % 256}.{int(addr1 or 0) % 256}.0/24"
    return {"region": region, "subnet": subnet}


async def _enrich(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Enrich with trace_id, metadata from Postgres, recent activity from Redis, geo/subnet,
    and simple derived fields.
    """
    now_ms = int(time.time() * 1000)
    account_id = payload.get("card1")
    merchant_id = payload.get("addr1")
    acct_activity = await _fetch_recent_activity("acct", account_id)
    merch_activity = await _fetch_recent_activity("merchant", merchant_id)
    metadata = await _fetch_metadata(account_id, merchant_id)
    geo = _geo_features(payload)

    await _update_recent_activity("acct", account_id, float(payload.get("TransactionAmt", 0.0)), now_ms)
    await _update_recent_activity("merchant", merchant_id, float(payload.get("TransactionAmt", 0.0)), now_ms)

    return {
        **payload,
        "trace_id": str(uuid.uuid4()),
        "ingested_at_ms": now_ms,
        "amount_bucket": _bucket_amount(payload.get("TransactionAmt")),
        "device_type": payload.get("DeviceType"),
        "recent_activity": acct_activity,  # backward compat (account)
        "recent_activity_account": acct_activity,
        "recent_activity_merchant": merch_activity,
        "customer_metadata": metadata.get("customer"),
        "merchant_metadata": metadata.get("merchant"),
        "geo": geo,
    }


async def run():
    consumer = AIOKafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        enable_auto_commit=True,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=5,
        retry_backoff_ms=250,
    )

    await consumer.start()
    await producer.start()
    await _init_clients()
    try:
        start_http_server(METRICS_PORT)
        logger.info("Enricher metrics exporter running on port %d", METRICS_PORT)
    except Exception:
        logger.exception("Failed to start Prometheus metrics exporter")
    logger.info(
        "Enricher consuming from %s and producing to %s (DLQ=%s)",
        INPUT_TOPIC,
        OUTPUT_TOPIC,
        DLQ_TOPIC,
    )
    try:
        while True:
            batch = await consumer.getmany(timeout_ms=POLL_TIMEOUT_MS)
            if not batch:
                continue
            for tp, messages in batch.items():
                for msg in messages:
                    try:
                        start_time = time.time()
                        enriched = await _enrich(msg.value)
                        await producer.send_and_wait(OUTPUT_TOPIC, enriched)
                        ENRICH_COUNTER.labels("success").inc()
                        ENRICH_DURATION.observe(time.time() - start_time)
                        logger.info(
                            "Enriched tx=%s amount=%.2f topic=%s->%s",
                            enriched.get("TransactionID"),
                            enriched.get("TransactionAmt", -1.0),
                            tp.topic,
                            OUTPUT_TOPIC,
                        )
                    except Exception as exc:
                        logger.exception("Enrichment failed; routing to DLQ")
                        ENRICH_COUNTER.labels("failure").inc()
                        dlq_payload = {"error": str(exc), "tx": msg.value}
                        if DLQ_TOPIC:
                            try:
                                await producer.send_and_wait(DLQ_TOPIC, dlq_payload)
                            except Exception:
                                logger.exception("Failed to send to DLQ; dropping message")
                        # continue processing next messages
    except asyncio.CancelledError:
        logger.info("Enricher shutdown requested")
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(run())
