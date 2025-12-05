PYTHON ?= python
UVICORN ?= uvicorn
REDIS_URL ?= redis://localhost:6379/0
POSTGRES_DSN ?= postgres://frauduser:secret@localhost:5432/frauddb
AUDIT_DSN ?= $(POSTGRES_DSN)
CUSTOMER_TABLE ?= customer_metadata
MERCHANT_TABLE ?= merchant_metadata
KAFKA_BROKERS ?= localhost:9092
POSTGRES_JDBC_URL ?= $(if $(POSTGRES_DSN),$(patsubst postgres://%,jdbc:postgresql://%,$(POSTGRES_DSN)),)
TOPIC_PARTITIONS ?= 5

.PHONY: gateway tcp-server tcp-client grpc-server grpc-client enricher enricher-full risk decision dashboard venv kafka-topics seed-metadata seed-metadata-local replay train-model beam-pipeline beam-pipeline-pg spark-train spark-export-features spark-stream-export train-from-spark train-from-postgres model-server redis-start redis-stop postgres-start postgres-stop spark-retrain persist-enriched persist-enriched-bg persist-and-retrain ml-step1 ml-step2 ml-step3

gateway:
	PYTHONPATH=. $(UVICORN) gateway.app:app --host 0.0.0.0 --port 8080

tcp-server:
	PYTHONPATH=. $(PYTHON) Generators/tcp_server.py

tcp-client:
	PYTHONPATH=. $(PYTHON) Generators/tcp_client.py

grpc-server:
	PYTHONPATH=. $(PYTHON) grpc/grpc-server.py

grpc-client:
	PYTHONPATH=. $(PYTHON) grpc/grpc-client.py

enricher:
	PYTHONPATH=. KAFKA_BROKERS=$(KAFKA_BROKERS) $(PYTHON) services/enricher.py

enricher-full:
	PYTHONPATH=. KAFKA_BROKERS=$(KAFKA_BROKERS) REDIS_URL=$(REDIS_URL) POSTGRES_DSN=$(POSTGRES_DSN) CUSTOMER_TABLE=$(CUSTOMER_TABLE) MERCHANT_TABLE=$(MERCHANT_TABLE) $(PYTHON) services/enricher.py

risk:
	PYTHONPATH=. KAFKA_BROKERS=$(KAFKA_BROKERS) $(PYTHON) services/risk_adapter.py

decision:
	PYTHONPATH=. KAFKA_BROKERS=$(KAFKA_BROKERS) $(PYTHON) services/decision_engine.py

dashboard:
	PYTHONPATH=. KAFKA_BROKERS=$(KAFKA_BROKERS) DECISIONS_TOPIC=decisions streamlit run dashboard/app.py

venv:
	$(PYTHON) -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt

kafka-topics:
	@echo "Creating topics with partitions=$(TOPIC_PARTITIONS)"
	kafka-topics --bootstrap-server $(KAFKA_BROKERS) --create --if-not-exists --partitions $(TOPIC_PARTITIONS) --topic transactions
	kafka-topics --bootstrap-server $(KAFKA_BROKERS) --create --if-not-exists --partitions $(TOPIC_PARTITIONS) --topic transactions-dlq
	kafka-topics --bootstrap-server $(KAFKA_BROKERS) --create --if-not-exists --partitions $(TOPIC_PARTITIONS) --topic enriched-transactions
	kafka-topics --bootstrap-server $(KAFKA_BROKERS) --create --if-not-exists --partitions $(TOPIC_PARTITIONS) --topic scored-transactions
	kafka-topics --bootstrap-server $(KAFKA_BROKERS) --create --if-not-exists --partitions $(TOPIC_PARTITIONS) --topic decisions

kafka-topics-single:
	@echo "Creating topics with partitions=1"
	TOPIC_PARTITIONS=1 $(MAKE) kafka-topics

seed-metadata:
	PYTHONPATH=. POSTGRES_DSN=$(POSTGRES_DSN) CUSTOMER_TABLE=$(CUSTOMER_TABLE) MERCHANT_TABLE=$(MERCHANT_TABLE) $(PYTHON) utils/seed_metadata.py

seed-metadata-local:
	PYTHONPATH=. POSTGRES_DSN=postgres://frauduser:secret@localhost:5432/frauddb CUSTOMER_TABLE=$(CUSTOMER_TABLE) MERCHANT_TABLE=$(MERCHANT_TABLE) $(PYTHON) utils/seed_metadata.py

replay:
	PYTHONPATH=. KAFKA_BROKERS=$(KAFKA_BROKERS) SOURCE=$(SOURCE) TARGET=$(TARGET) MAX_MESSAGES=$(MAX_MESSAGES) GROUP_ID=$(GROUP_ID) AUTO_OFFSET_RESET=$(AUTO_OFFSET_RESET) $(PYTHON) utils/replay_topic.py

train-model:
	PYTHONPATH=. $(PYTHON) utils/train_model.py

beam-pipeline:
	PYTHONPATH=. INPUT_TOPIC=scored-transactions KAFKA_BROKERS=localhost:9092 WINDOW_SECS=60 ALERT_THRESHOLD_COUNT=20 ALERT_THRESHOLD_AMOUNT=5000 BQ_PROJECT=$(BQ_PROJECT) BQ_DATASET=$(BQ_DATASET) BQ_TABLE=$(BQ_TABLE) RUNNER=$(RUNNER) $(PYTHON) stream_processing/beam_pipeline.py

beam-pipeline-pg:
	PYTHONPATH=. INPUT_TOPIC=scored-transactions KAFKA_BROKERS=localhost:9092 WINDOW_SECS=60 ALERT_THRESHOLD_COUNT=20 ALERT_THRESHOLD_AMOUNT=5000 POSTGRES_DSN=postgres://user:pass@localhost:5432/db ALERT_TABLE=$(ALERT_TABLE) RUNNER=$(RUNNER) $(PYTHON) stream_processing/beam_pipeline.py

spark-train:
	SPARK_SUBMIT?=spark-submit; $$SPARK_SUBMIT --master local[*] batch/spark_train.py

spark-export-features:
	SPARK_SUBMIT?=spark-submit; $$SPARK_SUBMIT --master local[*] batch/spark_export_features.py

spark-stream-export:
	SPARK_SUBMIT?=spark-submit; $$SPARK_SUBMIT --master local[*] batch/stream_export_features.py

persist-enriched:
	PYTHONPATH=. POSTGRES_DSN=$(POSTGRES_DSN) KAFKA_BROKERS=$(KAFKA_BROKERS) INPUT_TOPIC=$(INPUT_TOPIC) GROUP_ID=$(GROUP_ID) TABLE_NAME=$(TABLE_NAME) BATCH_SIZE=$(BATCH_SIZE) $(PYTHON) utils/persist_enriched.py

persist-enriched-bg:
	@if [ -z "$(POSTGRES_DSN)" ]; then echo "POSTGRES_DSN is required"; exit 1; fi
	@echo "Starting persist-enriched in background (logs: persist-enriched.log; pid: persist-enriched.pid)..."
	@ (PYTHONPATH=. POSTGRES_DSN=$(POSTGRES_DSN) KAFKA_BROKERS=$(KAFKA_BROKERS) INPUT_TOPIC=$(INPUT_TOPIC) GROUP_ID=$(GROUP_ID) TABLE_NAME=$(TABLE_NAME) BATCH_SIZE=$(BATCH_SIZE) $(PYTHON) utils/persist_enriched.py > persist-enriched.log 2>&1 &) && echo $$! > persist-enriched.pid

persist-and-retrain:
	@$(MAKE) persist-enriched-bg POSTGRES_DSN="$(POSTGRES_DSN)" KAFKA_BROKERS="$(KAFKA_BROKERS)" INPUT_TOPIC="$(INPUT_TOPIC)" GROUP_ID="$(GROUP_ID)" TABLE_NAME="$(TABLE_NAME)" BATCH_SIZE="$(BATCH_SIZE)"
	@echo "Running spark-retrain..."
	FEATURES_OUT=$(FEATURES_OUT) HIST_PATH=$(HIST_PATH) FORMAT=$(FORMAT) BQ_TABLE=$(BQ_TABLE) BQ_TEMP_BUCKET=$(BQ_TEMP_BUCKET) POSTGRES_JDBC_URL=$(POSTGRES_JDBC_URL) POSTGRES_JDBC_TABLE=$(POSTGRES_JDBC_TABLE) POSTGRES_JDBC_USER=$(POSTGRES_JDBC_USER) POSTGRES_JDBC_PASSWORD=$(POSTGRES_JDBC_PASSWORD) $(MAKE) spark-export-features
	FEATURES_PATH=$(FEATURES_OUT) $(MAKE) train-model

# Simple ML steps (set POSTGRES_DSN for step2/step3)
ml-step1:
	$(MAKE) train-model

ml-step2:
	@if [ -z "$(POSTGRES_DSN)" ]; then echo "POSTGRES_DSN is required"; exit 1; fi
	$(MAKE) persist-enriched POSTGRES_DSN=$(POSTGRES_DSN)

ml-step3:
	@if [ -z "$(POSTGRES_DSN)" ]; then echo "POSTGRES_DSN is required"; exit 1; fi
	FEATURES_OUT=$(FEATURES_OUT) POSTGRES_DSN=$(POSTGRES_DSN) $(MAKE) spark-retrain

train-from-spark:
	make spark-export-features FEATURES_OUT=$(FEATURES_OUT)
	FEATURES_PATH=$(FEATURES_OUT) make train-model

train-from-postgres:
	SPARK_SUBMIT?=spark-submit; POSTGRES_JDBC_URL=$(POSTGRES_JDBC_URL) POSTGRES_JDBC_TABLE=$(POSTGRES_JDBC_TABLE) POSTGRES_JDBC_USER=$(POSTGRES_JDBC_USER) POSTGRES_JDBC_PASSWORD=$(POSTGRES_JDBC_PASSWORD) $$SPARK_SUBMIT --master local[*] batch/spark_export_features.py
	FEATURES_PATH=models/spark_features.parquet make train-model

model-server:
	PYTHONPATH=. $(UVICORN) services.model_server:app --host 0.0.0.0 --port 8090

redis-start:
	@echo "Starting Redis via Homebrew (requires brew + redis installed)..."
	brew services start redis

redis-stop:
	@echo "Stopping Redis via Homebrew..."
	brew services stop redis

postgres-start:
	@echo "Starting PostgreSQL via Homebrew (requires brew + postgresql installed)..."
	brew services start postgresql

postgres-stop:
	@echo "Stopping PostgreSQL via Homebrew..."
	brew services stop postgresql

spark-retrain:
	FEATURES_OUT=$(FEATURES_OUT) HIST_PATH=$(HIST_PATH) FORMAT=$(FORMAT) BQ_TABLE=$(BQ_TABLE) BQ_TEMP_BUCKET=$(BQ_TEMP_BUCKET) POSTGRES_JDBC_URL=$(POSTGRES_JDBC_URL) POSTGRES_JDBC_TABLE=$(POSTGRES_JDBC_TABLE) POSTGRES_JDBC_USER=$(POSTGRES_JDBC_USER) POSTGRES_JDBC_PASSWORD=$(POSTGRES_JDBC_PASSWORD) $(MAKE) spark-export-features
	FEATURES_PATH=$(FEATURES_OUT) $(MAKE) train-model
