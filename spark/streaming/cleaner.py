"""
Data Cleaner Module
===================

Professional data cleaning pipeline for the normalized DataFrame.

Responsibilities:
    1. Remove HTML tags (<p>, <ul>, <li>, <br>, <a>, etc.).
    2. Decode HTML entities (&amp;, &lt;, &gt;, &quot;, &#39;, etc.).
    3. Strip control characters (\\r, \\n, \\t).
    4. Collapse excessive whitespace into single spaces.
    5. Trim leading/trailing spaces on all string columns.
    6. Remove records with null/empty title AND content.
    7. Validate URLs (must start with http:// or https://).
    8. Drop exact duplicates by ID.
    9. Filter records exceeding max content length.

Design Decisions:
    - All cleaning is done with native Spark SQL functions (regexp_replace,
      trim, etc.) for distributed performance — no Python UDFs needed.
    - Cleaning steps are applied sequentially via a pipeline pattern,
      making it easy to add/remove/reorder steps.
    - URL validation sets invalid URLs to null rather than dropping the
      entire record, preserving content for analysis.

Connections:
    - Receives: DataFrame conforming to NORMALIZED_SCHEMA (from parser.py).
    - Returns:  Cleaned DataFrame still conforming to NORMALIZED_SCHEMA.
    - Called by: kafka_stream.py (main orchestrator).
    - Output consumed by: sentiment.py.
"""

import logging
from typing import List

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    regexp_replace,
    trim,
    length,
    when,
    lit,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# HTML Patterns
# ---------------------------------------------------------------------------
# Regex pattern to match all HTML tags (opening, closing, self-closing).
_HTML_TAG_PATTERN = r"<[^>]+>"

# Common HTML entities and their replacements.
# We handle the most frequent ones explicitly, then catch numeric entities.
_HTML_ENTITIES = [
    (r"&amp;", "&"),
    (r"&lt;", "<"),
    (r"&gt;", ">"),
    (r"&quot;", '"'),
    (r"&#39;", "'"),
    (r"&apos;", "'"),
    (r"&nbsp;", " "),
    (r"&#x27;", "'"),
    (r"&#x2F;", "/"),
    (r"&#\d+;", ""),       # Catch-all for remaining numeric entities
    (r"&[a-zA-Z]+;", ""),  # Catch-all for remaining named entities
]

# Control characters to strip
_CONTROL_CHARS = [
    (r"\r\n", " "),    # Windows line breaks first
    (r"\r", " "),      # Carriage returns
    (r"\n", " "),      # Line feeds
    (r"\t", " "),      # Tabs
]


def clean_dataframe(
    df: DataFrame,
    max_content_length: int = 5000,
) -> DataFrame:
    """
    Apply the full cleaning pipeline to a normalized DataFrame.

    Args:
        df: DataFrame conforming to NORMALIZED_SCHEMA.
        max_content_length: Maximum allowed content length. Records
                           exceeding this are filtered out.

    Returns:
        Cleaned DataFrame conforming to NORMALIZED_SCHEMA.
    """
    logger.info("Starting data cleaning pipeline.")

    # Apply cleaning steps sequentially
    df = _remove_html_tags(df)
    df = _decode_html_entities(df)
    df = _strip_control_characters(df)
    df = _collapse_whitespace(df)
    df = _trim_all_string_columns(df)
    df = _filter_empty_records(df)
    df = _validate_urls(df)
    df = _filter_long_content(df, max_content_length)
    df = _deduplicate(df)

    logger.info("Data cleaning pipeline complete.")
    return df


# ---------------------------------------------------------------------------
# Individual Cleaning Steps
# ---------------------------------------------------------------------------

def _remove_html_tags(df: DataFrame) -> DataFrame:
    """
    Remove all HTML tags from title and content columns.

    Handles: <p>, </p>, <ul>, <li>, <br>, <br/>, <a href="...">, etc.
    """
    logger.debug("Removing HTML tags from title and content.")
    return (
        df
        .withColumn("title", regexp_replace(col("title"), _HTML_TAG_PATTERN, ""))
        .withColumn("content", regexp_replace(col("content"), _HTML_TAG_PATTERN, ""))
    )


def _decode_html_entities(df: DataFrame) -> DataFrame:
    """
    Decode common HTML entities in title and content.

    Handles: &amp; &lt; &gt; &quot; &#39; &nbsp; and numeric entities.
    """
    logger.debug("Decoding HTML entities.")
    for pattern, replacement in _HTML_ENTITIES:
        df = (
            df
            .withColumn("title", regexp_replace(col("title"), pattern, replacement))
            .withColumn("content", regexp_replace(col("content"), pattern, replacement))
        )
    return df


def _strip_control_characters(df: DataFrame) -> DataFrame:
    """
    Replace \\r\\n, \\r, \\n, \\t with spaces in title and content.
    """
    logger.debug("Stripping control characters.")
    for pattern, replacement in _CONTROL_CHARS:
        df = (
            df
            .withColumn("title", regexp_replace(col("title"), pattern, replacement))
            .withColumn("content", regexp_replace(col("content"), pattern, replacement))
        )
    return df


def _collapse_whitespace(df: DataFrame) -> DataFrame:
    """
    Collapse multiple consecutive spaces into a single space.
    """
    logger.debug("Collapsing excessive whitespace.")
    return (
        df
        .withColumn("title", regexp_replace(col("title"), r"\s{2,}", " "))
        .withColumn("content", regexp_replace(col("content"), r"\s{2,}", " "))
    )


def _trim_all_string_columns(df: DataFrame) -> DataFrame:
    """
    Trim leading and trailing whitespace from all string columns.
    """
    logger.debug("Trimming whitespace on string columns.")
    string_columns: List[str] = [
        field.name
        for field in df.schema.fields
        if str(field.dataType) == "StringType()"
    ]

    for col_name in string_columns:
        df = df.withColumn(col_name, trim(col(col_name)))

    return df


def _filter_empty_records(df: DataFrame) -> DataFrame:
    """
    Remove records where BOTH title AND content are null or empty.

    Records with at least one non-empty text field are kept,
    as they can still be useful for sentiment analysis.
    """
    logger.debug("Filtering out empty records.")
    return df.filter(
        (
            col("title").isNotNull() & (length(col("title")) > 0)
        ) | (
            col("content").isNotNull() & (length(col("content")) > 0)
        )
    )


def _validate_urls(df: DataFrame) -> DataFrame:
    """
    Validate URL format. Invalid URLs are set to null.

    A valid URL must start with http:// or https://.
    """
    logger.debug("Validating URLs.")
    return df.withColumn(
        "url",
        when(
            col("url").rlike(r"^https?://\S+"),
            col("url"),
        ).otherwise(lit(None)),
    )


def _filter_long_content(df: DataFrame, max_length: int) -> DataFrame:
    """
    Filter out records with content exceeding the max length.

    Extremely long content is likely garbage data or full article dumps
    that would degrade model performance.
    """
    logger.debug("Filtering content exceeding %d characters.", max_length)
    return df.filter(
        col("content").isNull() | (length(col("content")) <= max_length)
    )


def _deduplicate(df: DataFrame) -> DataFrame:
    """
    Remove exact duplicates based on the deterministic record ID.

    Since the ID is a SHA-256 hash of (source, url, published_at),
    identical records produce the same ID and are deduplicated.
    """
    logger.debug("Deduplicating records by ID.")
    return df.dropDuplicates(["id"])
