import asyncio
import json
import logging
import os
import random
import time
from typing import Any, Dict, Optional

import requests
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from sklearn.feature_extraction import DictVectorizer  # type: ignore
from sklearn.linear_model import LogisticRegression  # type: ignore
from prometheus_client import Counter, Histogram, start_http_server  # type: ignore
import psycopg2  # type: ignore

try:
    import joblib  # type: ignore
except Exception:  # pragma: no cover
    joblib = None

try:
    import xgboost as xgb  # type: ignore
except Exception:  # pragma: no cover
    xgb = None

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("risk-adapter")

# Environment configuration
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "enriched-transactions")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "scored-transactions")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "transactions-dlq")
GROUP_ID = os.getenv("GROUP_ID", "risk-adapter-group")
POLL_TIMEOUT_MS = int(os.getenv("POLL_TIMEOUT_MS", "1000"))
MODEL_DIR = os.getenv("MODEL_DIR", "models")
LOGREG_PATH = os.path.join(MODEL_DIR, "logreg.pkl")
XGB_PATH = os.path.join(MODEL_DIR, "xgb.pkl")
VECTORIZER_PATH = os.path.join(MODEL_DIR, "vectorizer.pkl")
RISK_API_URL = os.getenv("RISK_API_URL")
RISK_API_KEY = os.getenv("RISK_API_KEY")
RISK_API_TIMEOUT = float(os.getenv("RISK_API_TIMEOUT", "1.5"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "9102"))
AUDIT_DSN = os.getenv("AUDIT_DSN", os.getenv("POSTGRES_DSN"))
AUDIT_TABLE = os.getenv("RISK_AUDIT_TABLE", "risk_scores")

vectorizer: Optional[DictVectorizer] = None
logreg_model: Optional[LogisticRegression] = None
xgb_model = None
_last_model_check = 0.0
MODEL_RELOAD_INTERVAL = float(os.getenv("MODEL_RELOAD_INTERVAL_SEC", "20"))
_model_mtimes: Dict[str, float] = {}
_audit_conn = None

SCORE_COUNTER = Counter("risk_adapter_messages_total", "Messages processed", ["status"])
SCORE_DURATION = Histogram("risk_adapter_latency_seconds", "Scoring latency", buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1))


def _load_models():
    global vectorizer, logreg_model, xgb_model
    if not joblib:
        logger.warning("joblib not installed; skipping model load")
        return
    if os.path.exists(VECTORIZER_PATH):
        vectorizer = joblib.load(VECTORIZER_PATH)
        logger.info("Loaded vectorizer from %s", VECTORIZER_PATH)
    if os.path.exists(LOGREG_PATH):
        logreg_model = joblib.load(LOGREG_PATH)
        logger.info("Loaded logistic regression model from %s", LOGREG_PATH)
    if xgb and os.path.exists(XGB_PATH):
        xgb_model = joblib.load(XGB_PATH)
        logger.info("Loaded XGBoost model from %s", XGB_PATH)
    for path in (VECTORIZER_PATH, LOGREG_PATH, XGB_PATH):
        if os.path.exists(path):
            _model_mtimes[path] = os.path.getmtime(path)


def _init_audit():
    global _audit_conn
    if not AUDIT_DSN:
        return
    try:
        _audit_conn = psycopg2.connect(AUDIT_DSN)
        _audit_conn.autocommit = True
        with _audit_conn.cursor() as cur:
            cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
                    transaction_id TEXT PRIMARY KEY,
                    hybrid_score DOUBLE PRECISION,
                    rules_score DOUBLE PRECISION,
                    ml_score DOUBLE PRECISION,
                    external_score DOUBLE PRECISION,
                    payload JSONB,
                    scored_at TIMESTAMPTZ DEFAULT NOW()
                );
                """
            )
        logger.info("Risk adapter audit DB connected, table ensured: %s", AUDIT_TABLE)
    except Exception:
        _audit_conn = None
        logger.exception("Failed to init audit DB; proceeding without score logging")


def _audit_score(scored: Dict[str, Any]):
    if not _audit_conn:
        return
    try:
        with _audit_conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {AUDIT_TABLE} (transaction_id, hybrid_score, rules_score, ml_score, external_score, payload)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (transaction_id) DO UPDATE
                SET hybrid_score = EXCLUDED.hybrid_score,
                    rules_score = EXCLUDED.rules_score,
                    ml_score = EXCLUDED.ml_score,
                    external_score = EXCLUDED.external_score,
                    payload = EXCLUDED.payload,
                    scored_at = NOW();
                """,
                (
                    scored.get("TransactionID"),
                    scored.get("hybrid_score"),
                    scored.get("rules_score"),
                    scored.get("ml_score"),
                    scored.get("external_score"),
                    json.dumps(scored),
                ),
            )
    except Exception:
        logger.exception("Failed to write score audit")


def _maybe_reload_models():
    global _last_model_check
    now = time.time()
    if now - _last_model_check < MODEL_RELOAD_INTERVAL:
        return
    _last_model_check = now
    for path in (VECTORIZER_PATH, LOGREG_PATH, XGB_PATH):
        if not os.path.exists(path):
            continue
        mtime = os.path.getmtime(path)
        if path not in _model_mtimes or _model_mtimes[path] < mtime:
            logger.info("Detected updated model artifact %s; reloading", path)
            _load_models()
            break


def _amount_bucket(amount: float) -> str:
    if amount < 50:
        return "low"
    if amount < 200:
        return "medium"
    if amount < 1000:
        return "high"
    return "very_high"


def _build_features(payload: Dict[str, Any]) -> Dict[str, Any]:
    amt = float(payload.get("TransactionAmt", 0))
    acct_activity = payload.get("recent_activity_account") or payload.get("recent_activity") or {}
    merch_activity = payload.get("recent_activity_merchant") or {}
    return {
        "TransactionAmt": amt,
        "amount_bucket": payload.get("amount_bucket") or _amount_bucket(amt),
        "DeviceType": payload.get("DeviceType"),
        "geo_region": (payload.get("geo") or {}).get("region"),
        "acct_count_1h": acct_activity.get("count_1h", 0),
        "acct_sum_1h": acct_activity.get("sum_1h", 0.0),
        "acct_last_amt": acct_activity.get("last_amount") or 0.0,
        "merch_count_1h": merch_activity.get("count_1h", 0),
        "merch_sum_1h": merch_activity.get("sum_1h", 0.0),
        "merch_last_amt": merch_activity.get("last_amount") or 0.0,
        "customer_risk_band": (payload.get("customer_metadata") or {}).get("risk_band"),
        "merchant_risk_band": (payload.get("merchant_metadata") or {}).get("risk_band"),
    }


def _ml_score(payload: Dict[str, Any]) -> Optional[float]:
    if not vectorizer:
        return None
    feats = _build_features(payload)
    try:
        X = vectorizer.transform([feats])
    except Exception:
        logger.exception("Vectorization failed")
        return None
    if logreg_model is not None:
        try:
            prob = logreg_model.predict_proba(X)[0][1]
            return float(prob)
        except Exception:
            logger.exception("LogReg scoring failed")
    if xgb_model is not None:
        try:
            dmatrix = xgb.DMatrix(X)
            prob = float(xgb_model.predict(dmatrix)[0])
            return prob
        except Exception:
            logger.exception("XGB scoring failed")
    return None


def _rules_score(payload: Dict[str, Any]) -> float:
    base = min(max(float(payload.get("TransactionAmt", 0)) / 500.0, 0), 1)
    boost = 0.2 if payload.get("isFraud") else 0
    device = payload.get("DeviceType")
    if device == "desktop":
        boost += 0.05
    if payload.get("amount_bucket") in {"high", "very_high"}:
        boost += 0.1
    return min(base + boost, 1.0)


def _call_external_api(payload: Dict[str, Any]) -> Optional[float]:
    if not RISK_API_URL:
        return None
    headers = {"Content-Type": "application/json"}
    if RISK_API_KEY:
        headers["x-api-key"] = RISK_API_KEY
    try:
        resp = requests.post(RISK_API_URL, json=payload, headers=headers, timeout=RISK_API_TIMEOUT)
        resp.raise_for_status()
        data = resp.json()
        ext_score = data.get("score")
        return float(ext_score) if ext_score is not None else None
    except Exception as exc:
        logger.warning("External risk API failed: %s", exc)
        return None


def _score(payload: Dict[str, Any]) -> Dict[str, Any]:
    _maybe_reload_models()
    start_t = time.time()
    rules = _rules_score(payload)
    ml = _ml_score(payload)
    external = _call_external_api(payload)

    scores = [s for s in (rules, ml, external) if s is not None]
    hybrid = sum(scores) / len(scores) if scores else rules

    reason = []
    if payload.get("TransactionAmt", 0) > 200:
        reason.append("high_amount")
    if payload.get("isFraud"):
        reason.append("flagged_fraud")
    if ml is not None:
        reason.append("ml_score_used")
    if external is not None:
        reason.append("external_score_used")
    if not reason:
        reason.append("baseline")

    return {
        **payload,
        "rules_score": round(rules, 4),
        "ml_score": round(ml, 4) if ml is not None else None,
        "external_score": round(external, 4) if external is not None else None,
        "hybrid_score": round(hybrid, 4),
        "risk_reason": reason,
        "scored_at_ms": int(time.time() * 1000),
        "score_latency_ms": int((time.time() - start_t) * 1000),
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

    _load_models()
    _init_audit()

    await consumer.start()
    await producer.start()
    try:
        start_http_server(METRICS_PORT)
        logger.info("Risk adapter metrics exporter running on port %d", METRICS_PORT)
    except Exception:
        logger.exception("Failed to start Prometheus metrics exporter")
    logger.info(
        "Risk adapter consuming from %s and producing to %s (DLQ=%s)",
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
                        scored = _score(msg.value)
                        await producer.send_and_wait(OUTPUT_TOPIC, scored)
                        _audit_score(scored)
                        SCORE_COUNTER.labels("success").inc()
                        SCORE_DURATION.observe(scored.get("score_latency_ms", 0) / 1000.0)
                        logger.info(
                            "Scored tx=%s hybrid=%.3f topic=%s->%s",
                            scored.get("TransactionID"),
                            scored.get("hybrid_score", -1.0),
                            tp.topic,
                            OUTPUT_TOPIC,
                        )
                    except Exception as exc:
                        logger.exception("Scoring failed; routing to DLQ")
                        SCORE_COUNTER.labels("failure").inc()
                        dlq_payload = {"error": str(exc), "tx": msg.value}
                        if DLQ_TOPIC:
                            try:
                                await producer.send_and_wait(DLQ_TOPIC, dlq_payload)
                            except Exception:
                                logger.exception("Failed to send to DLQ; dropping message")
    except asyncio.CancelledError:
        logger.info("Risk adapter shutdown requested")
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(run())
