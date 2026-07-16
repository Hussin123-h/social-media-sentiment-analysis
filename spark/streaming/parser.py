"""
Kafka Message Parser & Schema Normalizer
=========================================

Responsibilities:
    1. Parse raw JSON strings from the Kafka value column.
    2. Detect the data source (newsapi / hackernews) via the 'source' field.
    3. Map source-specific field names to the unified normalized schema.
    4. Generate a deterministic record ID (SHA-256 of source + url + published_at).
    5. Add the brand constant and ingestion timestamp.

Design Decisions:
    - Uses a single broad union schema (KAFKA_RAW_SCHEMA) to parse ALL sources
      in one pass, avoiding multiple parse operations or UNIONs.
    - Source detection is done via WHEN/OTHERWISE on the 'source' column,
      making it trivially extensible for new sources.
    - Deterministic ID generation ensures that reprocessing the same Kafka
      offset range produces identical IDs (idempotency).

Connections:
    - Receives: Raw Kafka DataFrame (single STRING column: json_data).
    - Returns:  DataFrame conforming to NORMALIZED_SCHEMA.
    - Called by: kafka_stream.py (main orchestrator).
    - Output consumed by: cleaner.py.
"""

import logging
from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    from_json,
    col,
    when,
    sha2,
    concat_ws,
    to_timestamp,
    current_timestamp,
    lit,
    trim,
    coalesce,
)

from schemas import KAFKA_RAW_SCHEMA

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Field Mapping Constants
# ---------------------------------------------------------------------------
# These define how each source's raw fields map to the normalized schema.
# Adding a new source requires only adding a new mapping here and a
# corresponding WHEN clause in _normalize_fields().
# ---------------------------------------------------------------------------

_NEWSAPI_FIELD_MAP = {
    "title": "title",
    "content": "content",
    "published_at": "publishedAt",
    "url": "url",
}

_HACKERNEWS_FIELD_MAP = {
    "title": "story_title",
    "content": "comment_text",
    "published_at": "created_at",
    "url": "story_url",
}


def parse_kafka_messages(
    raw_df: DataFrame,
    brand: str = "Tesla",
) -> DataFrame:
    """
    Parse raw Kafka messages and normalize to the unified schema.

    Args:
        raw_df: DataFrame with a single column 'json_data' containing
                JSON strings from the Kafka value.
        brand: Brand name to assign to all records.

    Returns:
        DataFrame conforming to NORMALIZED_SCHEMA with columns:
        id, source, brand, title, content, published_at, url, ingestion_time.

    Raises:
        ValueError: If raw_df does not contain the expected 'json_data' column.
    """
    if "json_data" not in raw_df.columns:
        raise ValueError(
            f"Expected column 'json_data' in input DataFrame. "
            f"Got columns: {raw_df.columns}"
        )

    logger.info("Parsing Kafka messages and normalizing schema.")

    # Step 1: Parse JSON using the union schema
    parsed_df = _parse_json(raw_df)

    # Step 2: Normalize source-specific fields to unified names
    normalized_df = _normalize_fields(parsed_df, brand)

    # Step 3: Generate deterministic IDs
    result_df = _generate_ids(normalized_df)

    logger.info("Schema normalization complete.")
    return result_df


def _parse_json(raw_df: DataFrame) -> DataFrame:
    """
    Parse the raw JSON string column into structured columns.

    Uses the broad KAFKA_RAW_SCHEMA to extract all possible fields.
    Fields not present in a given source's JSON will be null.
    """
    return (
        raw_df
        .select(
            from_json(col("json_data"), KAFKA_RAW_SCHEMA).alias("data")
        )
        .select("data.*")
    )


def _normalize_fields(parsed_df: DataFrame, brand: str) -> DataFrame:
    """
    Map source-specific field names to the unified normalized schema.

    NewsAPI:
        title       -> title
        content     -> content
        publishedAt -> published_at
        url         -> url

    HackerNews:
        story_title  -> title
        comment_text -> content
        created_at   -> published_at
        story_url    -> url

    Unknown sources are kept with whatever fields match, providing
    forward compatibility.
    """
    return (
        parsed_df
        .select(
            # Source — pass through directly
            trim(col("source")).alias("source"),

            # Brand — constant for this project
            lit(brand).alias("brand"),

            # Title — pick based on source
            when(col("source") == "newsapi", col("title"))
            .when(col("source") == "hackernews", col("story_title"))
            .otherwise(coalesce(col("title"), col("story_title")))
            .alias("title"),

            # Content — pick based on source
            when(col("source") == "newsapi", col("content"))
            .when(col("source") == "hackernews", col("comment_text"))
            .otherwise(coalesce(col("content"), col("comment_text")))
            .alias("content"),

            # Published At — parse ISO 8601 to TimestampType
            to_timestamp(
                when(col("source") == "newsapi", col("publishedAt"))
                .when(col("source") == "hackernews", col("created_at"))
                .otherwise(coalesce(col("publishedAt"), col("created_at")))
            ).alias("published_at"),

            # URL — pick based on source
            when(col("source") == "newsapi", col("url"))
            .when(col("source") == "hackernews", col("story_url"))
            .otherwise(coalesce(col("url"), col("story_url")))
            .alias("url"),

            # Ingestion timestamp — when Spark first processes this record
            current_timestamp().alias("ingestion_time"),
        )
    )


def _generate_ids(normalized_df: DataFrame) -> DataFrame:
    """
    Generate a deterministic unique ID for each record.

    ID = SHA-256(source || url || published_at)

    This ensures:
        - Same record reprocessed = same ID (idempotent).
        - Different records = different IDs (collision-resistant).
        - No dependency on external ID generators.
    """
    return (
        normalized_df
        .withColumn(
            "id",
            sha2(
                concat_ws(
                    "||",
                    col("source"),
                    coalesce(col("url"), lit("")),
                    coalesce(col("published_at").cast("string"), lit("")),
                ),
                256,
            ),
        )
        .select(
            "id", "source", "brand", "title", "content",
            "published_at", "url", "ingestion_time",
        )
    )
