"""
Silver Layer HDFS Writer
========================

Writes enriched DataFrames to HDFS as Parquet files in the Silver layer.

Responsibilities:
    1. Extract date partitioning columns from published_at.
    2. Write Parquet to HDFS Silver path with proper partitioning.
    3. Handle write errors gracefully without crashing the stream.

HDFS Path Convention:
    /data/social_media_sentiment/silver/{source}/{year}/{month}/{day}/

Example:
    /data/social_media_sentiment/silver/newsapi/2026/07/03/
    /data/social_media_sentiment/silver/hackernews/2026/07/03/

Design Decisions:
    - Parquet format for columnar storage, compression, and predicate pushdown.
    - Partitioned by source + date for efficient downstream batch queries.
    - Append mode to support continuous streaming writes.
    - Date components extracted from published_at (not processing_time)
      to partition data by when the event happened, not when we processed it.

Connections:
    - Receives: DataFrame conforming to SILVER_SCHEMA (from sentiment.py).
    - Called by: kafka_stream.py (main orchestrator) inside foreachBatch.
    - No downstream module depends on this — it's a terminal sink.
"""

import logging

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    year,
    month,
    dayofmonth,
    lpad,
    coalesce,
    current_timestamp,
)

logger = logging.getLogger(__name__)


def write_to_silver(
    df: DataFrame,
    silver_base_path: str,
    batch_id: int,
) -> None:
    """
    Write an enriched DataFrame to the HDFS Silver layer as Parquet.

    Extracts year/month/day from published_at to construct the
    partitioned output path:
        {silver_base_path}/{source}/{year}/{month}/{day}/

    Args:
        df: DataFrame conforming to SILVER_SCHEMA.
        silver_base_path: Base HDFS path for the Silver layer.
                         Example: /data/social_media_sentiment/silver
        batch_id: Spark Structured Streaming micro-batch ID for logging.

    Returns:
        None. Writes to HDFS as a side effect.
    """
    if df.rdd.isEmpty():
        logger.info("Batch %d: No records to write to Silver layer.", batch_id)
        return

    record_count = df.count()
    logger.info(
        "Batch %d: Writing %d records to Silver layer at %s",
        batch_id, record_count, silver_base_path,
    )

    try:
        # Extract date partitioning columns from published_at.
        # Fall back to current_timestamp if published_at is null.
        partition_ts = coalesce(col("published_at"), current_timestamp())

        partitioned_df = (
            df
            .withColumn("year", year(partition_ts).cast("string"))
            .withColumn(
                "month",
                lpad(month(partition_ts).cast("string"), 2, "0"),
            )
            .withColumn(
                "day",
                lpad(dayofmonth(partition_ts).cast("string"), 2, "0"),
            )
        )

        # Write Parquet partitioned by source and date components.
        # The partition columns are used as directory structure:
        # {silver_base_path}/source=newsapi/year=2026/month=07/day=03/
        (
            partitioned_df
            .write
            .mode("append")
            .partitionBy("source", "year", "month", "day")
            .parquet(silver_base_path)
        )

        logger.info(
            "Batch %d: Successfully wrote %d records to Silver layer.",
            batch_id, record_count,
        )

    except Exception as e:
        logger.error(
            "Batch %d: Failed to write to Silver layer: %s",
            batch_id, str(e),
            exc_info=True,
        )
        # Do NOT re-raise — allow the stream to continue processing.
        # The checkpoint will not advance for this batch, so the data
        # will be retried on the next trigger.
        raise
