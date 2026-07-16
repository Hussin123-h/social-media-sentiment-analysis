"""
Gold Layer Batch Aggregation Pipeline
=====================================

Reads enriched data from the HDFS Silver layer, computes historical aggregations,
writes results to HDFS Gold layer as Parquet, and synchronizes the PostgreSQL tables.

Running:
    spark-submit \\
        --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.8 \\
        /project/spark/batch/gold_aggregation.py
"""

import os
import sys
import logging

# Add project root to sys.path to resolve imports for sql, config, models
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    coalesce,
    to_date,
    to_timestamp,
    date_format,
    count,
    sum as spark_sum,
    avg,
    when,
    explode,
)

from config.config import get_settings
from sql import crud

# Setup logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger("GoldAggregationPipeline")


def run_batch_aggregation():
    settings = get_settings()

    logger.info("Initializing Spark Session for Gold Batch Aggregation...")
    spark = (
        SparkSession.builder
        .appName("SocialMediaSentimentBatch")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(settings.spark.log_level)

    silver_path = settings.hdfs.silver_base_path
    gold_base = settings.hdfs.gold_base_path

    logger.info(f"Reading silver dataset from HDFS: {silver_path}")
    try:
        silver_df = spark.read.parquet(silver_path)
    except Exception as e:
        logger.error(f"Failed to read silver dataset or HDFS folder empty: {e}")
        spark.stop()
        sys.exit(0)

    if silver_df.rdd.isEmpty():
        logger.warning("Silver dataset is empty. Skipping aggregation.")
        spark.stop()
        sys.exit(0)

    # Coalesce published_at with ingestion_time to handle missing temporal values safely
    ts_col = coalesce(col("published_at"), col("ingestion_time"))
    date_col = to_date(ts_col)
    hour_col = to_timestamp(date_format(ts_col, "yyyy-MM-dd HH:00:00"))

    # =========================================================================
    # 1. DAILY SUMMARY AGGREGATION
    # =========================================================================
    logger.info("Aggregating Daily Sentiment Summaries...")
    daily_df = (
        silver_df
        .groupBy(date_col.alias("date"), col("brand"), col("source"))
        .agg(
            count("*").alias("total_posts"),
            spark_sum(when(col("sentiment") == "Positive", 1).otherwise(0)).alias("positive_posts"),
            spark_sum(when(col("sentiment") == "Neutral", 1).otherwise(0)).alias("neutral_posts"),
            spark_sum(when(col("sentiment") == "Negative", 1).otherwise(0)).alias("negative_posts"),
            avg(col("sentiment_score")).alias("average_sentiment_score")
        )
    )

    daily_gold_df = (
        daily_df
        .withColumn("year", date_format(col("date"), "yyyy"))
        .withColumn("month", date_format(col("date"), "MM"))
    )

    gold_daily_path = os.path.join(gold_base, "daily_summary")
    logger.info(f"Writing daily summaries to HDFS Gold: {gold_daily_path}")
    daily_gold_df.write.mode("overwrite").partitionBy("year", "month").parquet(gold_daily_path)

    # Sync to PostgreSQL
    logger.info("Syncing daily summaries to PostgreSQL...")
    daily_records = [row.asDict() for row in daily_df.collect()]
    crud.overwrite_daily_summary(daily_records)

    # =========================================================================
    # 2. HOURLY SUMMARY AGGREGATION
    # =========================================================================
    logger.info("Aggregating Hourly Sentiment Summaries...")
    hourly_df = (
        silver_df
        .groupBy(hour_col.alias("hour"), col("brand"))
        .agg(
            spark_sum(when(col("sentiment") == "Positive", 1).otherwise(0)).alias("positive_posts"),
            spark_sum(when(col("sentiment") == "Neutral", 1).otherwise(0)).alias("neutral_posts"),
            spark_sum(when(col("sentiment") == "Negative", 1).otherwise(0)).alias("negative_posts")
        )
    )

    hourly_gold_df = (
        hourly_df
        .withColumn("year", date_format(col("hour"), "yyyy"))
        .withColumn("month", date_format(col("hour"), "MM"))
    )

    gold_hourly_path = os.path.join(gold_base, "hourly_summary")
    logger.info(f"Writing hourly summaries to HDFS Gold: {gold_hourly_path}")
    hourly_gold_df.write.mode("overwrite").partitionBy("year", "month").parquet(gold_hourly_path)

    # Sync to PostgreSQL
    logger.info("Syncing hourly summaries to PostgreSQL...")
    hourly_records = [row.asDict() for row in hourly_df.collect()]
    crud.overwrite_hourly_summary(hourly_records)

    # =========================================================================
    # 3. KEYWORD STATISTICS AGGREGATION
    # =========================================================================
    logger.info("Aggregating Keyword Frequencies...")
    exploded_df = (
        silver_df
        .select(
            explode(col("keywords")).alias("keyword"),
            col("source"),
            date_col.alias("date")
        )
        .filter(col("keyword").isNotNull() & (col("keyword") != ""))
    )

    keyword_df = (
        exploded_df
        .groupBy(col("keyword"), col("source"), col("date"))
        .agg(count("*").alias("frequency"))
    )

    keyword_gold_df = (
        keyword_df
        .withColumn("year", date_format(col("date"), "yyyy"))
        .withColumn("month", date_format(col("date"), "MM"))
    )

    gold_keyword_path = os.path.join(gold_base, "keyword_statistics")
    logger.info(f"Writing keyword frequencies to HDFS Gold: {gold_keyword_path}")
    keyword_gold_df.write.mode("overwrite").partitionBy("year", "month").parquet(gold_keyword_path)

    # Sync to PostgreSQL
    logger.info("Syncing keyword statistics to PostgreSQL...")
    keyword_records = [row.asDict() for row in keyword_df.collect()]
    crud.overwrite_keyword_statistics(keyword_records)

    logger.info("Gold Batch Aggregation completed successfully.")
    spark.stop()


if __name__ == "__main__":
    run_batch_aggregation()
