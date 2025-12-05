# Fraud Detection System - Streaming Ingress

Project description (per proposal): build a datacenter-based fraud detection system that ingests high-throughput payment transactions, validates them at an API gateway, and routes them into a message queue for downstream enrichment/scoring. This repo currently covers producers, the API gateway/ingress, and a Kafka-backed queue (assumes a running Kafka broker; defaults to `localhost:9092`).

## Setup
- Python 3.10+ recommended.
- Create a venv and install deps: `python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt` (or `make venv`).
- Optional Redis for enricher velocity lookups: `brew install redis` then `make redis-start` (or `brew services start redis`). Set `REDIS_URL=redis://localhost:6379/0` when running `make enricher-full`.
- Optional Postgres for metadata lookups: `brew install postgresql` then `make postgres-start` (or `brew services start postgresql`). Default listen is `localhost:5432`. Example setup:
  - Create DB/user: `createdb frauddb` and `createuser frauduser` (set a password via psql if needed).
  - DSN example: `POSTGRES_DSN=postgres://frauduser:secret@localhost:5432/frauddb`.
  - Seed tables once after setting up Postgres: `POSTGRES_DSN=... make seed-metadata` (creates/loads `customer_metadata`/`merchant_metadata`). A convenience target uses the example DSN: `make seed-metadata-local`.
  - Run enricher with Postgres: `POSTGRES_DSN=... make enricher-full` (optionally also set `REDIS_URL`).
- Periodic Spark-assisted retrain: `make spark-retrain` (uses `make spark-export-features` with your BQ/CSV/Postgres settings, then `FEATURES_PATH=$(FEATURES_OUT) make train-model` to update the scikit artifacts the risk adapter uses).
- Structured Streaming feature export (for continuous parquet slices): `make spark-stream-export` reads `enriched-transactions` via Spark Structured Streaming and writes partitioned parquet to `SINK_PATH` (env, default `models/stream_features`). You can train on these slices via `FEATURES_PATH=<slice> make train-model`.
- Postgres sink for enriched events (to build a training history): `POSTGRES_DSN=... make persist-enriched` consumes `enriched-transactions` and writes JSON payloads into a Postgres table (`TABLE_NAME`, default `enriched_history`), enabling Spark to read historical enriched data.
- Shortcuts: `POSTGRES_DSN=... make persist-enriched-bg` to start the sink in the background (logs to `persist-enriched.log`, pid in `persist-enriched.pid`), and `POSTGRES_DSN=... FEATURES_OUT=... make persist-and-retrain` to start the sink and immediately run Spark export + train in one command.
- Common overrides for the above commands:
  - `POSTGRES_DSN=postgres://user:pass@host:5432/db`
  - `FEATURES_OUT=models/spark_features.parquet` (or another path)
  - BigQuery: `BQ_TABLE=project.dataset.table BQ_TEMP_BUCKET=gs://temp-bucket`
  - Postgres via JDBC for Spark: `POSTGRES_JDBC_URL=jdbc:postgresql://host:5432/db POSTGRES_JDBC_TABLE=transactions POSTGRES_JDBC_USER=user POSTGRES_JDBC_PASSWORD=pass`
- Beam pipeline (stream processing): `make beam-pipeline` (logs alerts or writes to BigQuery if configured), or `POSTGRES_DSN=... ALERT_TABLE=alert_history make beam-pipeline-pg` to store alerts in Postgres.

## What’s done so far
- Synthetic transaction producers (TCP/UDP/HTTP/gRPC) with realistic fields (TransactionID, amount, fraud flag, account/location/device, timestamp, optional currency/category/account_age).
- Resilient data loader that auto-generates realistic values if datasets are missing.
- API Gateway / Ingress (FastAPI): schema validation, API key auth, per-client rate limiting, request logging; publishes to Kafka with DLQ fallback on errors.
- Kafka topics expected: `transactions`, `transactions-dlq`, `enriched-transactions`, `scored-transactions`, `decisions`. Point `KAFKA_BROKERS` to your broker (default `localhost:9092`).
- Reliability: gateway publishes to Kafka with a per-account key (`card1`) for ordering within account; failures route to `transactions-dlq`; replay is available via Kafka offsets/retention; downstream services (enricher, risk, decision) can be started via `make` targets.
- Enricher: pulls recent activity from Redis (optional), customer/merchant metadata from Postgres (optional), adds geo/subnet and derived features, and forwards to the risk adapter. Falls back to in-memory defaults if external stores are unavailable.

## Quick start (local, no Docker)
1) Start Kafka on `localhost:9092`. Create topics if auto-creation is disabled: `make kafka-topics` (default 5 partitions; set `TOPIC_PARTITIONS=1 make kafka-topics` or use `make kafka-topics-single` for single-partition runs when you want strict ordering or baseline throughput comparison).
2) Start the API gateway: `make gateway` (default `API_KEY=changeme`, override via `API_KEY=... make gateway`). Health: `curl -s localhost:8080/healthz`.
3) Choose a producer path:
   - TCP adapter → gateway: `make tcp-server` (listener) and `make tcp-client` (traffic generator).
4) Optional downstream services (Kafka consumers):
   - `make enricher` (base features) or `make enricher-full` (with Redis/Postgres lookups)
   - `make risk`
   - `make decision`
   - `make dashboard` (visit http://localhost:8501)
   Enricher optional env: `REDIS_URL=redis://localhost:6379/0`, `POSTGRES_DSN=postgres://user:pass@host:5432/db`, `CUSTOMER_TABLE`, `MERCHANT_TABLE`.
5) Inspect the queue: `kafka-console-consumer --bootstrap-server localhost:9092 --topic transactions --from-beginning --timeout-ms 5000`

All `make` targets live in the repo root. Override defaults inline (e.g., `KAFKA_BROKERS=broker:9092 make enricher`, `GATEWAY_ENDPOINT=... make tcp-server`).

## Metadata seeding (Postgres, optional)
- Prepare Postgres: `make seed-metadata POSTGRES_DSN=postgres://user:pass@host:5432/db`
- Mapping: `card1` -> customers (`account_id`), `addr1` -> merchants (`merchant_id`). `addr2` remains a secondary location field.
- This creates `customer_metadata` and `merchant_metadata` tables (override via `CUSTOMER_TABLE`/`MERCHANT_TABLE`) and seeds sample rows from the loader’s lists (real datasets if present, otherwise synthetic). Override sample sizes via `SAMPLE_SIZE_ACCOUNTS`/`SAMPLE_SIZE_MERCHANTS`.

## Replay helper (optional)
- Replay messages between topics: `make replay SOURCE=transactions TARGET=transactions-replay` (override `MAX_MESSAGES`, `GROUP_ID`, `AUTO_OFFSET_RESET` as needed).

## Stream processing (Beam/Dataflow, optional)
- Windowed velocity + alerts: `make beam-pipeline INPUT_TOPIC=scored-transactions` (defaults to DirectRunner; set `RUNNER=DataflowRunner` with standard Dataflow args).
- Env: `KAFKA_BROKERS` (default localhost:9092), `WINDOW_SECS`, `ALERT_THRESHOLD_COUNT`, `ALERT_THRESHOLD_AMOUNT`, `BQ_PROJECT/BQ_DATASET/BQ_TABLE` to write alerts to BigQuery; otherwise alerts are logged.

## Metrics (Prometheus)
- Gateway: exports metrics on `METRICS_PORT` (default 9100)
- Enricher: `METRICS_PORT` (default 9101)
- Risk adapter: `METRICS_PORT` (default 9102)
- Decision engine: `METRICS_PORT` (default 9103) plus Prometheus counters/histograms

## Batch analytics & training (Spark/Dataproc, optional)
- Train a Spark Logistic Regression model from historical data: `make spark-train` (uses `spark-submit --master local[*] batch/spark_train.py`).
- Env: `HIST_PATH` (default `data/train_transaction.csv`), `FORMAT` (`csv`/`parquet`), `POSTGRES_JDBC_URL`/`POSTGRES_JDBC_TABLE`/`POSTGRES_JDBC_USER`/`POSTGRES_JDBC_PASSWORD` to read from Postgres, or `BQ_TABLE` + `BQ_TEMP_BUCKET` to read from BigQuery, `LABEL_COL` (default `isFraud`), `OUTPUT_DIR` (default `models/spark_logreg`).
- Export Spark features for local model training: `make spark-export-features FEATURES_OUT=models/spark_features.parquet` then `FEATURES_PATH=models/spark_features.parquet make train-model` to produce vectorizer/logreg/xgb artifacts usable by the risk adapter. Shortcut: `make train-from-spark FEATURES_OUT=models/spark_features.parquet`.
- Postgres shortcut: `POSTGRES_JDBC_URL=jdbc:postgresql://host:5432/db POSTGRES_JDBC_TABLE=transactions POSTGRES_JDBC_USER=user POSTGRES_JDBC_PASSWORD=pass make train-from-postgres` (exports to `models/spark_features.parquet` then trains and drops artifacts in `models/` for the risk adapter to reload).

## gRPC pipeline
- Server: `python grpc/grpc-server.py`
- Client: `python grpc/grpc-client.py`
- Regenerate stubs after proto change: `make -C grpc grpc`

## Data
- If `data/creditcard.csv`, `data/train_transaction.csv`, or `data/train_identity.csv` exist they are used.
- Otherwise synthetic values are generated so producers always work.

## ML scoring & training
- Train models from local datasets: `make train-model` (Logistic Regression baseline; saves to `models/`). XGBoost is trained if the dependency is available.
- Risk adapter will load `models/vectorizer.pkl` + `models/logreg.pkl`/`xgb.pkl` and blend ML score, external API score (`RISK_API_URL`/`RISK_API_KEY`), and rules into a hybrid score.
- Set `MODEL_DIR` if you store models elsewhere; set `RISK_API_URL`/`RISK_API_KEY` for external scoring.
- If model files are missing, the risk adapter falls back to rules + external API; run `make train-model` first to enable ML scoring.
- REST scoring endpoint (no Kafka) for online scoring: `make model-server` (FastAPI at port 8090). Uses the same models/hybrid scoring as the risk adapter; set `API_KEY` if needed.

## Decision engine rules/metrics
- Thresholds: `ALLOW_THRESHOLD`, `HOLD_THRESHOLD`, `MAX_TX_AMOUNT`, `VELOCITY_COUNT`, `VELOCITY_WINDOW_SEC`, `AMOUNT_JUMP_FACTOR`, `IMPOSSIBLE_TRAVEL_WINDOW_SEC`, `HIGH_RISK_REGIONS` (comma-separated), `HIGH_RISK_MCC` (comma-separated).
- Optional idempotency via Redis (`REDIS_URL`), audit logging to Postgres (`AUDIT_DSN`/`AUDIT_TABLE`), Prometheus metrics (`METRICS_PORT`).

## Next steps (per proposal)
- Add observability (metrics, structured logs, trace IDs) and a minimal dashboard to view decisions.
- Persist decisions/alerts (DB/BigQuery/Cloud Storage) and add basic alerting. 
