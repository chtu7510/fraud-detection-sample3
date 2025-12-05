"""
PySpark batch trainer for fraud detection.

Loads historical transactions (CSV/Parquet or BigQuery), performs simple feature
engineering, and trains a Logistic Regression model. Saves the Spark model under
models/spark_logreg for potential real-time scoring endpoints.

Usage (Spark local):
  SPARK_SUBMIT=/path/to/spark-submit \
  HIST_PATH=data/train_transaction.csv \
  python batch/spark_train.py

Environment variables:
  HIST_PATH          Path to CSV/Parquet with historical transactions (default data/train_transaction.csv).
  FORMAT             csv|parquet (default csv).
  BQ_TABLE           Optional BigQuery table (project.dataset.table) to read instead of local file.
  BQ_TEMP_BUCKET     GCS bucket for BigQuery connector temp data (required if BQ_TABLE set).
  LABEL_COL          Label column (default isFraud).
  OUTPUT_DIR         Where to save the Spark model (default models/spark_logreg).
"""
import os
from typing import List

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit


def build_spark() -> SparkSession:
    bq_table = os.getenv("BQ_TABLE")
    builder = SparkSession.builder.appName("fraud-batch-train")
    if bq_table:
        builder = builder \
            .config("viewsEnabled", "true") \
            .config("materializationDataset", "temp_ds")
    return builder.getOrCreate()


def load_data(spark: SparkSession):
    bq_table = os.getenv("BQ_TABLE")
    jdbc_url = os.getenv("POSTGRES_JDBC_URL")
    jdbc_table = os.getenv("POSTGRES_JDBC_TABLE", "transactions")
    jdbc_user = os.getenv("POSTGRES_JDBC_USER")
    jdbc_password = os.getenv("POSTGRES_JDBC_PASSWORD")
    fmt = os.getenv("FORMAT", "csv")
    path = os.getenv("HIST_PATH", "data/train_transaction.csv")
    if bq_table:
        # Requires spark-bigquery connector on the classpath and BQ_TEMP_BUCKET set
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


def add_feature_columns(df):
    stats = df.selectExpr("avg(TransactionAmt) as mean_amt", "stddev(TransactionAmt) as std_amt").first()
    mean_amt = stats.mean_amt or 0.0
    std_amt = stats.std_amt or 1.0
    def amount_bucket(amount: float) -> str:
        if amount is None:
            return "unknown"
        if amount < 50:
            return "low"
        if amount < 200:
            return "medium"
        if amount < 1000:
            return "high"
        return "very_high"
    from pyspark.sql.functions import udf, log
    from pyspark.sql.types import StringType
    bucket_udf = udf(amount_bucket, StringType())
    df = df.withColumn("log_amount", log(col("TransactionAmt") + lit(1)))
    df = df.withColumn("amount_zscore", (col("TransactionAmt") - lit(mean_amt)) / lit(std_amt))
    df = df.withColumn("amount_bucket", bucket_udf(col("TransactionAmt")))
    return df


def train(df, label_col: str, output_dir: str):
    # Minimal feature set; adapt as needed
    df = add_feature_columns(df)
    numeric_cols: List[str] = ["TransactionAmt", "log_amount", "amount_zscore", "card1", "addr1", "addr2"]
    cat_cols: List[str] = ["DeviceType", "amount_bucket"]

    indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in cat_cols]
    encoders = [OneHotEncoder(inputCols=[f"{c}_idx"], outputCols=[f"{c}_oh"]) for c in cat_cols]

    feature_cols = numeric_cols + [f"{c}_oh" for c in cat_cols]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")

    lr = LogisticRegression(featuresCol="features", labelCol=label_col, maxIter=50, elasticNetParam=0.0)

    stages = []
    stages.extend(indexers)
    stages.extend(encoders)
    stages.append(assembler)
    stages.append(lr)

    pipeline = Pipeline(stages=stages)

    train_df = df.select(*numeric_cols, *cat_cols, label_col).dropna()
    model = pipeline.fit(train_df)
    model.write().overwrite().save(output_dir)
    print(f"Saved Spark model to {output_dir}")


def main():
    label_col = os.getenv("LABEL_COL", "isFraud")
    output_dir = os.getenv("OUTPUT_DIR", "models/spark_logreg")

    spark = build_spark()
    df = load_data(spark)
    train(df, label_col, output_dir)
    spark.stop()


if __name__ == "__main__":
    main()
