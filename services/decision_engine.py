import asyncio
import json
import logging
import os
import time
from typing import Any, Dict, List, Tuple, Optional

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter, Histogram, start_http_server  # type: ignore

try:
    import redis  # type: ignore
except Exception:  # pragma: no cover
    redis = None

try:
    import psycopg2  # type: ignore
except Exception:  # pragma: no cover
    psycopg2 = None

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("decision-engine")

# Environment configuration
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "scored-transactions")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "decisions")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "transactions-dlq")
GROUP_ID = os.getenv("GROUP_ID", "decision-engine-group")
POLL_TIMEOUT_MS = int(os.getenv("POLL_TIMEOUT_MS", "1000"))

# Simple thresholds for demo purposes.
ALLOW_THRESHOLD = float(os.getenv("ALLOW_THRESHOLD", "0.3"))
HOLD_THRESHOLD = float(os.getenv("HOLD_THRESHOLD", "0.7"))
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
AUDIT_DSN = os.getenv("AUDIT_DSN")  # optional Postgres for audit log
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "decisions_audit")
METRICS_PORT = int(os.getenv("METRICS_PORT", "9103"))
MAX_TX_AMOUNT = float(os.getenv("MAX_TX_AMOUNT", "10000"))
VELOCITY_COUNT = int(os.getenv("VELOCITY_COUNT", "10"))
VELOCITY_WINDOW_SEC = int(os.getenv("VELOCITY_WINDOW_SEC", "5"))
AMOUNT_JUMP_FACTOR = float(os.getenv("AMOUNT_JUMP_FACTOR", "5.0"))
IMPOSSIBLE_TRAVEL_WINDOW_SEC = int(os.getenv("IMPOSSIBLE_TRAVEL_WINDOW_SEC", "300"))
HIGH_RISK_REGIONS = set(filter(None, os.getenv("HIGH_RISK_REGIONS", "RU,IR,KR").split(",")))
HIGH_RISK_MCC = set(filter(None, os.getenv("HIGH_RISK_MCC", "gambling,crypto").split(",")))

redis_client: Optional["redis.Redis"] = None
audit_conn = None
_memory_last_region: Dict[str, Tuple[str, int]] = {}
_memory_velocity: Dict[str, List[int]] = {}
_memory_amounts: Dict[str, Tuple[float, int]] = {}

DECISION_COUNTER = Counter("fraud_decisions_total", "Decisions by type", ["decision"])
DECISION_SCORE_HIST = Histogram(
    "fraud_hybrid_score",
    "Hybrid scores",
    buckets=[0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0],
)


def _decide(payload: Dict[str, Any]) -> Dict[str, Any]:
    score = float(payload.get("hybrid_score", 0))
    amount = float(payload.get("TransactionAmt", 0))
    amount_bucket = payload.get("amount_bucket", "unknown")
    reasons: List[str] = []

    if score >= HOLD_THRESHOLD or amount_bucket in {"very_high", "high"} or amount > 500:
        decision = "Decline"
        reasons.append("high_score_or_amount")
    elif score >= ALLOW_THRESHOLD:
        decision = "Hold"
        reasons.append("moderate_score")
    else:
        decision = "Allow"
        reasons.append("low_score")

    if payload.get("isFraud"):
        decision = "Decline"
        reasons.append("flagged_fraud")

def _update_velocity(entity_key: str, now_ms: int) -> int:
    if redis_client:
        try:
            key = f"vel:{entity_key}"
            count = redis_client.incr(key)
            redis_client.expire(key, VELOCITY_WINDOW_SEC)
            return int(count)
        except Exception:
            logger.exception("Redis velocity update failed")
    # in-memory fallback
    window_start = now_ms - VELOCITY_WINDOW_SEC * 1000
    events = _memory_velocity.get(entity_key, [])
    events = [t for t in events if t >= window_start]
    events.append(now_ms)
    _memory_velocity[entity_key] = events
    return len(events)


def _update_amount_stats(entity_key: str, amount: float) -> Optional[float]:
    """
    Update rolling mean (sum/count) and return previous mean if available.
    """
    if redis_client:
        try:
            key = f"amt:{entity_key}"
            pipe = redis_client.pipeline()
            pipe.hget(key, "sum")
            pipe.hget(key, "count")
            prev_sum, prev_count = pipe.execute()
            prev_mean = float(prev_sum) / float(prev_count) if prev_sum and prev_count else None
            pipe = redis_client.pipeline()
            pipe.hincrbyfloat(key, "sum", amount)
            pipe.hincrby(key, "count", 1)
            pipe.expire(key, 3600)
            pipe.execute()
            return prev_mean
        except Exception:
            logger.exception("Redis amount stats update failed")
    prev_sum, prev_count = _memory_amounts.get(entity_key, (0.0, 0))
    prev_mean = prev_sum / prev_count if prev_count else None
    _memory_amounts[entity_key] = (prev_sum + amount, prev_count + 1)
    return prev_mean


def _update_last_region(entity_key: str, region: str, now_ms: int) -> Tuple[Optional[str], Optional[int]]:
    if redis_client:
        try:
            key = f"loc:{entity_key}"
            pipe = redis_client.pipeline()
            pipe.hget(key, "region")
            pipe.hget(key, "ts")
            last_region, last_ts = pipe.execute()
            pipe = redis_client.pipeline()
            pipe.hset(key, mapping={"region": region, "ts": now_ms})
            pipe.expire(key, 3600)
            pipe.execute()
            return (last_region, int(last_ts) if last_ts else None)
        except Exception:
            logger.exception("Redis last region update failed")
    last_region, last_ts = _memory_last_region.get(entity_key, (None, None))
    _memory_last_region[entity_key] = (region, now_ms)
    return last_region, last_ts


def _apply_rules(payload: Dict[str, Any]) -> Tuple[str, List[str]]:
    """
    Apply rule-based overrides (amount limits, velocity, location anomalies).
    Returns a target decision severity and reasons.
    """
    reasons: List[str] = []
    decision = "Allow"
    now_ms = int(time.time() * 1000)
    account_id = str(payload.get("card1") or "unknown")
    merchant_id = str(payload.get("addr1") or "unknown")
    amount = float(payload.get("TransactionAmt", 0))
    region = (payload.get("geo") or {}).get("region")

    # Amount limit
    if amount > MAX_TX_AMOUNT:
        decision = "Decline"
        reasons.append("amount_limit_exceeded")

    # Amount spike vs typical
    prev_mean = _update_amount_stats(account_id, amount)
    if prev_mean and amount > prev_mean * AMOUNT_JUMP_FACTOR:
        decision = "Hold" if decision != "Decline" else decision
        reasons.append("amount_spike")

    # Velocity per account
    vel_count = _update_velocity(account_id, now_ms)
    if vel_count > VELOCITY_COUNT:
        decision = "Hold" if decision != "Decline" else decision
        reasons.append("velocity_spike")

    # Location anomalies
    if region:
        last_region, last_ts = _update_last_region(account_id, region, now_ms)
        if last_region and last_region != region:
            if last_ts and (now_ms - last_ts) / 1000.0 < IMPOSSIBLE_TRAVEL_WINDOW_SEC:
                decision = "Decline"
                reasons.append("impossible_travel")
            elif region in HIGH_RISK_REGIONS:
                decision = "Hold" if decision != "Decline" else decision
                reasons.append("new_high_risk_region")
        elif region in HIGH_RISK_REGIONS and not last_region:
            decision = "Hold" if decision != "Decline" else decision
            reasons.append("high_risk_region")

    # Merchant risk/category
    merch_meta = payload.get("merchant_metadata") or {}
    if merch_meta.get("risk_band") == "high":
        decision = "Hold" if decision != "Decline" else decision
        reasons.append("high_risk_merchant")
    category = merch_meta.get("category")
    if category and str(category).lower() in HIGH_RISK_MCC:
        decision = "Hold" if decision != "Decline" else decision
        reasons.append("high_risk_mcc")

    return decision, reasons


def _severity(decision: str) -> int:
    order = {"Allow": 0, "Hold": 1, "Decline": 2}
    return order.get(decision, 0)


def _decide(payload: Dict[str, Any]) -> Dict[str, Any]:
    score = float(payload.get("hybrid_score", 0))
    amount = float(payload.get("TransactionAmt", 0))
    amount_bucket = payload.get("amount_bucket", "unknown")
    reasons: List[str] = []

    # Base decision from score/amount
    if score >= HOLD_THRESHOLD or amount_bucket in {"very_high", "high"} or amount > 500:
        decision = "Decline"
        reasons.append("high_score_or_amount")
    elif score >= ALLOW_THRESHOLD:
        decision = "Hold"
        reasons.append("moderate_score")
    else:
        decision = "Allow"
        reasons.append("low_score")

    if payload.get("isFraud"):
        decision = "Decline"
        reasons.append("flagged_fraud")

    # Apply rule-based overrides
    rule_decision, rule_reasons = _apply_rules(payload)
    if _severity(rule_decision) > _severity(decision):
        decision = rule_decision
    reasons.extend(rule_reasons)

    return {
        **payload,
        "decision": decision,
        "decision_reasons": reasons,
        "decided_at_ms": int(time.time() * 1000),
    }


async def _init_clients():
    global redis_client, audit_conn
    if redis_client is None:
        if not redis:
            logger.error("redis package not installed; idempotency required. Exiting.")
            raise RuntimeError("Redis dependency missing")
        try:
            redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
            redis_client.ping()
            logger.info("Decision engine connected to Redis for idempotency")
        except Exception as exc:
            redis_client = None
            logger.exception("Failed to connect to Redis at %s", REDIS_URL)
            raise
    if AUDIT_DSN and audit_conn is None:
        if not psycopg2:
            logger.warning("psycopg2 not installed; skipping audit DB")
        else:
            try:
                audit_conn = psycopg2.connect(AUDIT_DSN)
                audit_conn.autocommit = True
                with audit_conn.cursor() as cur:
                    cur.execute(
                        f"""
                        CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
                            transaction_id TEXT PRIMARY KEY,
                            decision TEXT,
                            hybrid_score DOUBLE PRECISION,
                            payload JSONB,
                            decided_at TIMESTAMP DEFAULT NOW()
                        );
                        """
                    )
                logger.info("Connected to audit DB and ensured table %s", AUDIT_TABLE)
            except Exception:
                audit_conn = None
                logger.exception("Failed to connect/init audit DB; proceeding without audit logging")


def _seen_before(tx_id: str) -> bool:
    if not tx_id:
        return False
    if not redis_client:
        raise RuntimeError("Redis not initialized for idempotency")
    try:
        added = redis_client.setnx(f"decision:{tx_id}", 1)
        if added:
            redis_client.expire(f"decision:{tx_id}", 3600)
        return not added
    except Exception:
        logger.exception("Redis idempotency check failed")
        raise


def _audit_log(decision: Dict[str, Any]):
    if not audit_conn:
        return
    try:
        with audit_conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {AUDIT_TABLE} (transaction_id, decision, hybrid_score, payload)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (transaction_id) DO NOTHING;
                """,
                (
                    decision.get("TransactionID"),
                    decision.get("decision"),
                    decision.get("hybrid_score"),
                    json.dumps(decision),
                ),
            )
    except Exception:
        logger.exception("Audit log insert failed")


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

    start_http_server(METRICS_PORT)
    await _init_clients()

    await consumer.start()
    await producer.start()
    logger.info(
        "Decision engine consuming from %s and producing to %s (DLQ=%s)",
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
                        tx_id = msg.value.get("TransactionID")
                        if _seen_before(tx_id):
                            logger.info("Duplicate decision tx=%s skipped", tx_id)
                            continue
                        decided = _decide(msg.value)
                        DECISION_COUNTER.labels(decided.get("decision")).inc()
                        DECISION_SCORE_HIST.observe(decided.get("hybrid_score", 0.0))
                        _audit_log(decided)
                        await producer.send_and_wait(OUTPUT_TOPIC, decided)
                        logger.info(
                            "Decided tx=%s decision=%s score=%.3f",
                            decided.get("TransactionID"),
                            decided.get("decision"),
                            decided.get("hybrid_score", -1.0),
                        )
                    except Exception as exc:
                        logger.exception("Decision failed; routing to DLQ")
                        dlq_payload = {"error": str(exc), "tx": msg.value}
                        if DLQ_TOPIC:
                            try:
                                await producer.send_and_wait(DLQ_TOPIC, dlq_payload)
                            except Exception:
                                logger.exception("Failed to send to DLQ; dropping message")
    except asyncio.CancelledError:
        logger.info("Decision engine shutdown requested")
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(run())
