import json
import os
from collections import deque
from typing import Deque, Dict, List

import requests
import kafka
import streamlit as st
import psycopg2  # type: ignore


KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
DECISIONS_TOPIC = os.getenv("DECISIONS_TOPIC", "decisions")
MAX_RECORDS = int(os.getenv("MAX_RECORDS", "200"))
POLL_TIMEOUT_MS = int(os.getenv("POLL_TIMEOUT_MS", "2000"))
AUDIT_DSN = os.getenv("AUDIT_DSN", "postgres://user:pass@localhost:5432/db")  # required for audit view
AUDIT_TABLE = os.getenv("AUDIT_TABLE", "decisions_audit")
GATEWAY_METRICS = os.getenv("GATEWAY_METRICS_URL", "http://localhost:9100/metrics")
DECISION_METRICS = os.getenv("DECISION_METRICS_URL", "http://localhost:9103/metrics")


def fetch_recent() -> List[Dict]:
    """
    Consume up to MAX_RECORDS messages from the beginning and close the consumer.
    Avoids reusing the generator across Streamlit reruns.
    """
    consumer = kafka.KafkaConsumer(
        DECISIONS_TOPIC,
        bootstrap_servers=KAFKA_BROKERS.split(","),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=POLL_TIMEOUT_MS,
    )
    buffer: Deque[Dict] = deque(maxlen=MAX_RECORDS)
    try:
        for msg in consumer:
            buffer.append(msg.value)
            if len(buffer) >= MAX_RECORDS:
                break
    finally:
        consumer.close()
    return list(buffer)


def fetch_flagged_from_audit(limit: int = 50) -> List[Dict]:
    """
    Pull recent flagged alerts from Postgres audit table if configured.
    """
    try:
        conn = psycopg2.connect(AUDIT_DSN)
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT transaction_id, decision, hybrid_score, payload::text, decided_at
                FROM {AUDIT_TABLE}
                WHERE decision IN ('Decline','Hold')
                ORDER BY decided_at DESC
                LIMIT %s
                """,
                (limit,),
            )
            rows = cur.fetchall()
        conn.close()
    except Exception:
        return []
    results = []
    for tx_id, decision, score, payload, decided_at in rows:
        try:
            obj = json.loads(payload)
        except Exception:
            obj = {}
        obj["TransactionID"] = tx_id or obj.get("TransactionID")
        obj["decision"] = decision
        obj["hybrid_score"] = score
        obj["decided_at"] = str(decided_at)
        results.append(obj)
    return results


def scrape_metrics(url: str, keys: List[str]) -> Dict[str, float]:
    """
    Fetch Prometheus text format and extract selected counters/gauges.
    """
    out: Dict[str, float] = {}
    try:
        resp = requests.get(url, timeout=2)
        resp.raise_for_status()
        lines = resp.text.splitlines()
        for line in lines:
            if line.startswith("#"):
                continue
            for key in keys:
                if line.startswith(key):
                    try:
                        out[key] = float(line.split()[-1])
                    except Exception:
                        pass
    except Exception:
        pass
    return out


def main():
    st.set_page_config(page_title="Fraud Decisions", layout="wide")
    st.title("Fraud Decisions Stream")
    st.caption(f"Topic: {DECISIONS_TOPIC} | Brokers: {KAFKA_BROKERS} | Audit DB: {AUDIT_DSN}")

    records = fetch_recent()

    st.metric("Records fetched", len(records))

    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Recent decisions")
        if not records:
            st.info("No decisions yet. Send transactions to see activity.")
        else:
            records_display = list(reversed(records))
            cols = [
                "TransactionID",
                "decision",
                "hybrid_score",
                "TransactionAmt",
                "amount_bucket",
                "risk_reason",
                "decision_reasons",
                "trace_id",
            ]
            table = []
            for r in records_display:
                row = {k: r.get(k) for k in cols}
                table.append(row)
            st.dataframe(table, use_container_width=True, hide_index=True)

    with col2:
        st.subheader("Summary")
        if records:
            scores = [r.get("hybrid_score", 0) for r in records if r.get("hybrid_score") is not None]
            decisions = [r.get("decision", "unknown") for r in records]
            st.metric("Avg hybrid score", f"{sum(scores)/len(scores):.3f}" if scores else "n/a")
            st.metric("Declines", decisions.count("Decline"))
            st.metric("Holds", decisions.count("Hold"))
            st.metric("Allows", decisions.count("Allow"))

    st.subheader("Flagged alerts (Hold/Decline)")
    flagged = [r for r in records if r.get("decision") in {"Decline", "Hold"}]
    # Merge with audit DB if configured
    flagged.extend(fetch_flagged_from_audit())
    if not flagged:
        st.info("No flagged alerts yet.")
    else:
        flagged_cols = ["TransactionID", "decision", "hybrid_score", "TransactionAmt", "amount_bucket", "decision_reasons", "decided_at"]
        flagged_table = []
        for r in flagged:
            row = {k: r.get(k) for k in flagged_cols}
            flagged_table.append(row)
        st.dataframe(flagged_table, use_container_width=True, hide_index=True)

    st.subheader("System metrics (Prometheus scrape)")
    gw_metrics = scrape_metrics(GATEWAY_METRICS, ["gateway_publish_total"])
    dec_metrics = scrape_metrics(DECISION_METRICS, ["fraud_decisions_total"])
    colm1, colm2 = st.columns(2)
    with colm1:
        st.metric("Gateway publishes", gw_metrics.get("gateway_publish_total", 0))
    with colm2:
        st.metric("Decisions total", dec_metrics.get("fraud_decisions_total", 0))


if __name__ == "__main__":
    main()
