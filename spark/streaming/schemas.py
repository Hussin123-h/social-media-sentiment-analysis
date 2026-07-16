"""
Spark Schema Definitions
========================

Pure data contract definitions for the streaming pipeline.

This module contains ONLY StructType schema definitions — no processing logic.
Every schema used throughout the pipeline is defined here so that:
    1. There is a single source of truth for data shapes.
    2. Schema changes are localized to one file.
    3. Other modules import schemas without circular dependencies.

Schemas Defined:
    - KAFKA_RAW_SCHEMA: Broad union schema for parsing incoming JSON from Kafka.
    - NORMALIZED_SCHEMA: Unified schema after source-agnostic normalization.
    - SILVER_SCHEMA: Final enriched schema written to HDFS Silver and PostgreSQL.

Connections:
    - parser.py uses KAFKA_RAW_SCHEMA and NORMALIZED_SCHEMA.
    - cleaner.py operates on NORMALIZED_SCHEMA.
    - sentiment.py outputs SILVER_SCHEMA.
    - silver_writer.py and postgres_writer.py consume SILVER_SCHEMA.
"""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    FloatType,
    IntegerType,
    ArrayType,
    TimestampType,
)


# ---------------------------------------------------------------------------
# RAW KAFKA SCHEMA
# ---------------------------------------------------------------------------
# A broad union schema that covers fields from ALL data sources.
# Spark's from_json will set missing fields to null, which the parser
# uses to detect the source and map to the normalized schema.
#
# NewsAPI fields:   source, title, description, content, publishedAt, url
# HackerNews fields: source, objectID, story_title, comment_text, created_at, story_url
# ---------------------------------------------------------------------------
KAFKA_RAW_SCHEMA = StructType([
    # Common field (present in both sources)
    StructField("source", StringType(), nullable=True),

    # --- NewsAPI-specific fields ---
    StructField("title", StringType(), nullable=True),
    StructField("description", StringType(), nullable=True),
    StructField("content", StringType(), nullable=True),
    StructField("publishedAt", StringType(), nullable=True),
    StructField("url", StringType(), nullable=True),

    # --- HackerNews-specific fields ---
    StructField("objectID", StringType(), nullable=True),
    StructField("story_title", StringType(), nullable=True),
    StructField("comment_text", StringType(), nullable=True),
    StructField("created_at", StringType(), nullable=True),
    StructField("story_url", StringType(), nullable=True),
])


# ---------------------------------------------------------------------------
# NORMALIZED SCHEMA
# ---------------------------------------------------------------------------
# After parsing and normalization, every record — regardless of source —
# conforms to this unified schema. Downstream modules never need to know
# which API produced the data.
# ---------------------------------------------------------------------------
NORMALIZED_SCHEMA = StructType([
    StructField("id", StringType(), nullable=False),
    StructField("source", StringType(), nullable=False),
    StructField("brand", StringType(), nullable=False),
    StructField("title", StringType(), nullable=True),
    StructField("content", StringType(), nullable=True),
    StructField("published_at", TimestampType(), nullable=True),
    StructField("url", StringType(), nullable=True),
    StructField("ingestion_time", TimestampType(), nullable=False),
])


# ---------------------------------------------------------------------------
# SILVER SCHEMA
# ---------------------------------------------------------------------------
# After cleaning and AI enrichment (sentiment analysis + keyword extraction),
# every record conforms to this schema before being written to HDFS Silver
# layer and PostgreSQL.
# ---------------------------------------------------------------------------
SILVER_SCHEMA = StructType([
    StructField("id", StringType(), nullable=False),
    StructField("source", StringType(), nullable=False),
    StructField("brand", StringType(), nullable=False),
    StructField("title", StringType(), nullable=True),
    StructField("content", StringType(), nullable=True),
    StructField("published_at", TimestampType(), nullable=True),
    StructField("url", StringType(), nullable=True),
    StructField("ingestion_time", TimestampType(), nullable=False),
    StructField("sentiment", StringType(), nullable=True),
    StructField("sentiment_score", FloatType(), nullable=True),
    StructField("keywords", ArrayType(StringType()), nullable=True),
    StructField("content_length", IntegerType(), nullable=True),
    StructField("processing_time", TimestampType(), nullable=False),
])
