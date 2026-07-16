"""
PostgreSQL Spark Writer (foreachBatch Sink)
===========================================

Implements the foreachBatch callback for Spark Structured Streaming
to write enriched data into PostgreSQL.

Responsibilities:
    1. Convert each micro-batch Spark DataFrame to a list of Python dicts.
    2. Call CRUD operations for all 4 PostgreSQL tables:
       - live_posts (individual records)
       - daily_summary (daily aggregation)
       - hourly_summary (hourly aggregation)
       - keyword_statistics (keyword frequency)
    3. Handle errors per batch gracefully — never crash the stream.

Design Decisions:
    - foreachBatch is used instead of the JDBC sink because:
      a) We need to write to MULTIPLE tables from a single DataFrame.
      b) We need upsert (ON CONFLICT) semantics, not plain inserts.
      c) We need to aggregate before writing to summary tables.
    - The DataFrame is collected to the driver for CRUD operations.
      This is acceptable because micro-batch sizes are small (hundreds of
      records) and the PostgreSQL writes are lightweight.
    - Each table write is independent — a failure in keyword_statistics
      does not prevent live_posts from being written.

Connections:
    - Uses: sql/crud.py for all database write operations.
    - Called by: kafka_stream.py (registered as foreachBatch callback).
"""

import logging
from typing import List, Dict, Any

from pyspark.sql import DataFrame

from sql import crud

logger = logging.getLogger(__name__)


def write_to_postgres(df: DataFrame, batch_id: int) -> None:
    """
    foreachBatch callback: Write a micro-batch to PostgreSQL.

    This function is called by Spark Structured Streaming for each
    micro-batch. It converts the DataFrame to Python dicts and
    writes to all 4 PostgreSQL tables.

    Args:
        df: Micro-batch DataFrame conforming to SILVER_SCHEMA.
        batch_id: Spark Structured Streaming micro-batch identifier.
    """
    if df.rdd.isEmpty():
        logger.info("Batch %d: Empty — skipping PostgreSQL write.", batch_id)
        return

    record_count = df.count()
    logger.info(
        "Batch %d: Writing %d records to PostgreSQL.", batch_id, record_count,
    )

    # Collect the micro-batch to the driver as a list of dicts.
    # Safe for streaming micro-batches (typically 10s-100s of records).
    records = _dataframe_to_dicts(df)

    if not records:
        logger.warning("Batch %d: DataFrame conversion produced 0 records.", batch_id)
        return

    # Write to each table independently.
    # Failures in one table do not block others.
    _write_live_posts(records, batch_id)
    _write_daily_summary(records, batch_id)
    _write_hourly_summary(records, batch_id)
    _write_keyword_statistics(records, batch_id)

    logger.info("Batch %d: PostgreSQL write complete.", batch_id)


def _dataframe_to_dicts(df: DataFrame) -> List[Dict[str, Any]]:
    """
    Convert a Spark DataFrame to a list of Python dictionaries.

    Handles type conversions:
        - Spark Row objects → plain dicts.
        - Spark ArrayType → Python lists.
        - Spark TimestampType → Python datetime.

    Args:
        df: Spark DataFrame.

    Returns:
        List of dictionaries, one per row.
    """
    try:
        rows = df.collect()
        return [row.asDict(recursive=True) for row in rows]
    except Exception as e:
        logger.error("Failed to collect DataFrame to dicts: %s", str(e))
        return []


def _write_live_posts(records: List[Dict[str, Any]], batch_id: int) -> None:
    """Write individual enriched records to live_posts."""
    try:
        inserted = crud.upsert_live_posts(records)
        logger.info(
            "Batch %d: live_posts — inserted %d records.", batch_id, inserted,
        )
    except Exception as e:
        logger.error(
            "Batch %d: live_posts write FAILED: %s", batch_id, str(e),
            exc_info=True,
        )


def _write_daily_summary(records: List[Dict[str, Any]], batch_id: int) -> None:
    """Aggregate and upsert daily sentiment summary."""
    try:
        upserted = crud.upsert_daily_summary(records)
        logger.info(
            "Batch %d: daily_summary — upserted %d rows.", batch_id, upserted,
        )
    except Exception as e:
        logger.error(
            "Batch %d: daily_summary write FAILED: %s", batch_id, str(e),
            exc_info=True,
        )


def _write_hourly_summary(records: List[Dict[str, Any]], batch_id: int) -> None:
    """Aggregate and upsert hourly sentiment summary."""
    try:
        upserted = crud.upsert_hourly_summary(records)
        logger.info(
            "Batch %d: hourly_summary — upserted %d rows.", batch_id, upserted,
        )
    except Exception as e:
        logger.error(
            "Batch %d: hourly_summary write FAILED: %s", batch_id, str(e),
            exc_info=True,
        )


def _write_keyword_statistics(records: List[Dict[str, Any]], batch_id: int) -> None:
    """Explode keywords and upsert frequency statistics."""
    try:
        upserted = crud.upsert_keyword_statistics(records)
        logger.info(
            "Batch %d: keyword_statistics — upserted %d rows.", batch_id, upserted,
        )
    except Exception as e:
        logger.error(
            "Batch %d: keyword_statistics write FAILED: %s", batch_id, str(e),
            exc_info=True,
        )
