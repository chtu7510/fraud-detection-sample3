"""
Apache Beam streaming pipeline: consume scored/enriched transactions from Kafka, compute
windowed velocity metrics, flag suspicious activity, and write alerts to BigQuery (or stdout).

Usage (DirectRunner, local dev):
  PYTHONPATH=. INPUT_TOPIC=scored-transactions KAFKA_BROKERS=localhost:9092 python stream_processing/beam_pipeline.py

Common env vars:
  INPUT_TOPIC (default: scored-transactions)
  KAFKA_BROKERS (default: localhost:9092)
  WINDOW_SECS (default: 60)
  ALERT_THRESHOLD_COUNT (default: 20)  # per-account count in window
  ALERT_THRESHOLD_AMOUNT (default: 2000)  # per-account sum in window
  BQ_PROJECT, BQ_DATASET, BQ_TABLE (optional): if set, alerts go to BigQuery
  RUNNER (default: DirectRunner) set to DataflowRunner with standard Dataflow args to deploy.
"""
import json
import os
from typing import Any, Dict, Iterable, Tuple

import apache_beam as beam  # type: ignore
from apache_beam.options.pipeline_options import PipelineOptions  # type: ignore

try:
    import psycopg2  # type: ignore
except Exception:
    psycopg2 = None


def parse_message(msg: Tuple[Any, Any]) -> Dict[str, Any]:
    _, value = msg
    try:
        return json.loads(value.decode("utf-8"))
    except Exception:
        return {}


def add_keys(record: Dict[str, Any]) -> Tuple[str, Dict[str, Any]]:
    account = str(record.get("card1") or "unknown")
    return account, record


class ComputeMetrics(beam.DoFn):
    def __init__(self):
        super().__init__()

    def process(self, element, window=beam.DoFn.WindowParam):
        account, records = element
        count = len(records)
        amount_sum = sum(float(r.get("TransactionAmt", 0)) for r in records)
        window_end = int(window.end.to_utc_datetime().timestamp() * 1000)
        yield {
            "account_id": account,
            "count": count,
            "amount_sum": amount_sum,
            "window_end_ms": window_end,
            "latest_tx": records[-1] if records else {},
        }


class FlagSuspicious(beam.DoFn):
    def __init__(self, count_threshold: int, amount_threshold: float):
        super().__init__()
        self.count_threshold = count_threshold
        self.amount_threshold = amount_threshold

    def process(self, metric: Dict[str, Any]):
        reasons = []
        if metric["count"] >= self.count_threshold:
            reasons.append("high_velocity")
        if metric["amount_sum"] >= self.amount_threshold:
            reasons.append("high_volume")
        if reasons:
            alert = {
                "account_id": metric["account_id"],
                "reasons": reasons,
                "count": metric["count"],
                "amount_sum": metric["amount_sum"],
                "window_end_ms": metric["window_end_ms"],
                "latest_tx": metric["latest_tx"],
            }
            yield alert


class PostgresSink(beam.DoFn):
    def __init__(self, dsn: str, table: str):
        super().__init__()
        self.dsn = dsn
        self.table = table
        self.conn = None

    def setup(self):
        if not psycopg2:
            raise RuntimeError("psycopg2 not installed; cannot write alerts to Postgres")
        self.conn = psycopg2.connect(self.dsn)
        with self.conn.cursor() as cur:
            cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {self.table} (
                    id SERIAL PRIMARY KEY,
                    account_id TEXT,
                    reasons TEXT[],
                    count INTEGER,
                    amount_sum DOUBLE PRECISION,
                    window_end_ms BIGINT,
                    latest_tx JSONB,
                    inserted_at TIMESTAMPTZ DEFAULT NOW()
                );
                """
            )
        self.conn.commit()

    def process(self, alert: Dict[str, Any]):
        if not self.conn:
            return
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    f"""
                    INSERT INTO {self.table} (account_id, reasons, count, amount_sum, window_end_ms, latest_tx)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (
                        alert.get("account_id"),
                        alert.get("reasons"),
                        alert.get("count"),
                        alert.get("amount_sum"),
                        alert.get("window_end_ms"),
                        json.dumps(alert.get("latest_tx")),
                    ),
                )
            self.conn.commit()
        except Exception:
            # Best-effort; ignore per-alert failures
            if self.conn:
                self.conn.rollback()

    def teardown(self):
        if self.conn:
            try:
                self.conn.close()
            except Exception:
                pass


def run():
    input_topic = os.getenv("INPUT_TOPIC", "scored-transactions")
    brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
    window_secs = int(os.getenv("WINDOW_SECS", "60"))
    count_thresh = int(os.getenv("ALERT_THRESHOLD_COUNT", "20"))
    amount_thresh = float(os.getenv("ALERT_THRESHOLD_AMOUNT", "2000"))
    runner = os.getenv("RUNNER", "DirectRunner")
    bq_project = os.getenv("BQ_PROJECT")
    bq_dataset = os.getenv("BQ_DATASET")
    bq_table = os.getenv("BQ_TABLE")
    pg_dsn = os.getenv("POSTGRES_DSN")
    pg_table = os.getenv("ALERT_TABLE", "alert_history")

    options = {
        "runner": runner,
        "streaming": True,
    }
    pipeline_options = PipelineOptions(flags=[], **options)

    with beam.Pipeline(options=pipeline_options) as p:
        messages = (
            p
            | "ReadFromKafka"
            >> beam.io.ReadFromKafka(
                consumer_config={"bootstrap.servers": brokers},
                topics=[input_topic],
            )
        )

        alerts = (
            messages
            | "ParseJSON" >> beam.Map(parse_message)
            | "KeyByAccount" >> beam.Map(add_keys)
            | "Window"
            >> beam.WindowInto(
                beam.window.FixedWindows(window_secs),
                trigger=beam.trigger.AfterWatermark(
                    early=beam.trigger.AfterProcessingTime(5)
                ),
                accumulation_mode=beam.trigger.AccumulationMode.DISCARDING,
            )
            | "GroupPerWindow" >> beam.GroupByKey()
            | "ComputeMetrics" >> beam.ParDo(ComputeMetrics())
            | "FlagSuspicious" >> beam.ParDo(FlagSuspicious(count_thresh, amount_thresh))
        )

        if bq_project and bq_dataset and bq_table:
            table_spec = f"{bq_project}:{bq_dataset}.{bq_table}"
            alerts | "ToBigQuery" >> beam.io.WriteToBigQuery(
                table_spec,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            )
        elif pg_dsn and psycopg2:
            alerts | "ToPostgres" >> beam.ParDo(PostgresSink(pg_dsn, pg_table))
        else:
            alerts | "LogAlerts" >> beam.Map(print)


if __name__ == "__main__":
    run()
