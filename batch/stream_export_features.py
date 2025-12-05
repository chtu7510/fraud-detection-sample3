"""
Structured Streaming job: read enriched transactions from Kafka and write feature snapshots.

Usage (Spark local):
  SPARK_SUBMIT=/path/to/spark-submit \
  KAFKA_BROKERS=localhost:9092 \
  INPUT_TOPIC=enriched-transactions \
  SINK_PATH=models/stream_features \
  CHECKPOINT_PATH=models/stream_features/_checkpoint \
  python batch/stream_export_features.py

Env:
  KAFKA_BROKERS   Kafka bootstrap (default localhost:9092)
  INPUT_TOPIC     Kafka topic (default enriched-transactions)
  SINK_PATH       Parquet/Delta sink for features (default models/stream_features)
  CHECKPOINT_PATH Streaming checkpoint (default models/stream_features/_checkpoint)
  TRIGGER_SECONDS Processing time trigger in seconds (default 30)
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    date_format,
    from_json,
    lit,
    log,
    when,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    LongType,
)


def build_spark() -> SparkSession:
    return SparkSession.builder.appName("fraud-stream-export").getOrCreate()


def amount_bucket_col(amount_col):
    return (
        when(amount_col.isNull(), lit("unknown"))
        .when(amount_col < 50, lit("low"))
        .when(amount_col < 200, lit("medium"))
        .when(amount_col < 1000, lit("high"))
        .otherwise(lit("very_high"))
    )


def main():
    brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
    topic = os.getenv("INPUT_TOPIC", "enriched-transactions")
    sink_path = os.getenv("SINK_PATH", "models/stream_features")
    checkpoint_path = os.getenv("CHECKPOINT_PATH", os.path.join(sink_path, "_checkpoint"))
    trigger_seconds = int(os.getenv("TRIGGER_SECONDS", "30"))

    spark = build_spark()

    schema = StructType(
        [
            StructField("TransactionID", StringType()),
            StructField("TransactionAmt", DoubleType()),
            StructField("isFraud", IntegerType()),
            StructField("card1", IntegerType()),
            StructField("addr1", IntegerType()),
            StructField("addr2", IntegerType()),
            StructField("DeviceType", StringType()),
            StructField("geo", StructType([StructField("region", StringType())])),
        ]
    )

    df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", brokers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
    amount_col = col("TransactionAmt")
    feats = (
        parsed.withColumn("log_amount", log(amount_col + lit(1)))
        .withColumn("amount_bucket", amount_bucket_col(amount_col))
        .withColumn("geo_region", col("geo.region"))
        .withColumn("acct_count_1h", lit(0.0))
        .withColumn("acct_sum_1h", lit(0.0))
        .withColumn("acct_last_amt", lit(0.0))
        .withColumn("merch_count_1h", lit(0.0))
        .withColumn("merch_sum_1h", lit(0.0))
        .withColumn("merch_last_amt", lit(0.0))
        .withColumn("customer_risk_band", lit("unknown"))
        .withColumn("merchant_risk_band", lit("unknown"))
        .withColumn("ingest_ts", current_timestamp())
        .withColumn("ingest_date", date_format(col("ingest_ts"), "yyyy-MM-dd"))
        .withColumn("ingest_hour", date_format(col("ingest_ts"), "HH"))
    )

    (
        feats.writeStream.outputMode("append")
        .format("parquet")
        .option("path", sink_path)
        .option("checkpointLocation", checkpoint_path)
        .partitionBy("ingest_date", "ingest_hour")
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
