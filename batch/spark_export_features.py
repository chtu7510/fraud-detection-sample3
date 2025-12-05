"""
Export engineered features using Spark for downstream scikit model training.

Usage:
  SPARK_SUBMIT=/path/to/spark-submit \
  FEATURES_OUT=models/spark_features.parquet \
  HIST_PATH=data/train_transaction.csv \
  python batch/spark_export_features.py

Env:
  HIST_PATH      Local file path (default data/train_transaction.csv)
  FORMAT         csv|parquet (default csv)
  BQ_TABLE       Optional BigQuery table to read instead (project.dataset.table)
  BQ_TEMP_BUCKET Required if using BQ_TABLE
  POSTGRES_DSN   Optional Postgres DSN; used if POSTGRES_JDBC_URL is not set
  FEATURES_OUT   Output path (default models/spark_features.parquet)
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, udf, log
from pyspark.sql.types import StringType


def build_spark() -> SparkSession:
    bq_table = os.getenv("BQ_TABLE")
    builder = SparkSession.builder.appName("fraud-export-features")
    if bq_table:
        builder = builder \
            .config("viewsEnabled", "true") \
            .config("materializationDataset", "temp_ds")
    return builder.getOrCreate()


def load_data(spark: SparkSession):
    bq_table = os.getenv("BQ_TABLE")
    jdbc_url = os.getenv("POSTGRES_JDBC_URL") or os.getenv("POSTGRES_DSN")
    if jdbc_url and jdbc_url.startswith("postgres://"):
        jdbc_url = jdbc_url.replace("postgres://", "jdbc:postgresql://", 1)
    jdbc_table = os.getenv("POSTGRES_JDBC_TABLE", "transactions")
    jdbc_user = os.getenv("POSTGRES_JDBC_USER")
    jdbc_password = os.getenv("POSTGRES_JDBC_PASSWORD")
    fmt = os.getenv("FORMAT", "csv")
    path = os.getenv("HIST_PATH", "data/train_transaction.csv")
    if bq_table:
        return spark.read.format("bigquery").option("table", bq_table).load()
    if jdbc_url and jdbc_user and jdbc_password:
        return (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", jdbc_table)
            .option("user", jdbc_user)
            .option("password", jdbc_password)
            .load()
        )
    if fmt == "parquet":
        return spark.read.parquet(path)
    return spark.read.option("header", True).option("inferSchema", True).csv(path)


def geo_region(addr1):
    regions = ["NA", "EU", "APAC", "LATAM", "MEA"]
    try:
        return regions[int(addr1) % len(regions)]
    except Exception:
        return "unknown"


def main():
    out_path = os.getenv("FEATURES_OUT", "models/spark_features.parquet")
    spark = build_spark()
    df = load_data(spark)

    geo_udf = udf(geo_region, StringType())
    stats = df.selectExpr("avg(TransactionAmt) as mean_amt", "stddev(TransactionAmt) as std_amt").first()
    mean_amt = stats.mean_amt or 0.0
    std_amt = stats.std_amt or 1.0

    def amount_bucket(amount):
        if amount is None:
            return "unknown"
        if amount < 50:
            return "low"
        if amount < 200:
            return "medium"
        if amount < 1000:
            return "high"
        return "very_high"

    bucket_udf = udf(amount_bucket, StringType())

    feats = (
        df.select(
            col("TransactionAmt"),
            col("DeviceType"),
            col("isFraud"),
            col("addr1"),
            col("addr2"),
        )
        .withColumn("log_amount", log(col("TransactionAmt") + lit(1)))
        .withColumn("amount_zscore", (col("TransactionAmt") - lit(mean_amt)) / lit(std_amt))
        .withColumn("amount_bucket", bucket_udf(col("TransactionAmt")))
        .withColumn("geo_region", geo_udf(col("addr1")))
        .withColumn("acct_count_1h", lit(0.0))
        .withColumn("acct_sum_1h", lit(0.0))
        .withColumn("acct_last_amt", lit(0.0))
        .withColumn("merch_count_1h", lit(0.0))
        .withColumn("merch_sum_1h", lit(0.0))
        .withColumn("merch_last_amt", lit(0.0))
        .withColumn("customer_risk_band", lit("unknown"))
        .withColumn("merchant_risk_band", lit("unknown"))
    )

    feats.write.mode("overwrite").parquet(out_path)
    print(f"Wrote Spark features to {out_path}")
    spark.stop()


if __name__ == "__main__":
    main()
