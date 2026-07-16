"""
CRUD Operations Module
======================

Database write operations for all 4 PostgreSQL tables.

Responsibilities:
    1. Bulk insert live posts with ON CONFLICT DO NOTHING (dedup).
    2. Upsert daily sentiment summaries (increment counts).
    3. Upsert hourly sentiment summaries (increment counts).
    4. Upsert keyword statistics (increment frequencies).

Design Decisions:
    - Uses PostgreSQL-native INSERT ... ON CONFLICT for atomic upserts,
      avoiding SELECT-then-INSERT race conditions.
    - Retry logic with exponential backoff (via tenacity) handles
      transient database errors without crashing the stream.
    - All operations accept a list of dicts (from Spark DataFrame rows)
      rather than individual records, for batch efficiency.
    - Summary tables are incrementally updated — each micro-batch's
      counts are ADDED to existing totals, not replaced.

Connections:
    - Uses: sql/database.py (get_session).
    - Uses: models/ (LivePost, DailySummary, HourlySummary, KeywordStatistic).
    - Called by: spark/streaming/postgres_writer.py.
"""

import logging
from datetime import datetime, date
from typing import List, Dict, Any
from collections import Counter

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log,
)

from sql.database import get_session
from models.live_posts import LivePost
from models.daily_summary import DailySummary
from models.hourly_summary import HourlySummary
from models.keyword_statistics import KeywordStatistic

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Retry Configuration
# ---------------------------------------------------------------------------
_RETRY_DECORATOR = retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((SQLAlchemyError, ConnectionError)),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)


# ---------------------------------------------------------------------------
# 1. Live Posts — Bulk Insert with Deduplication
# ---------------------------------------------------------------------------

@_RETRY_DECORATOR
def upsert_live_posts(records: List[Dict[str, Any]]) -> int:
    """
    Bulk insert live sentiment records into the live_posts table.

    Uses INSERT ... ON CONFLICT DO NOTHING to skip records that
    already exist (matched by primary key 'id').

    Args:
        records: List of dicts, each containing all SILVER_SCHEMA fields.

    Returns:
        Number of records successfully inserted (excludes duplicates).
    """
    if not records:
        logger.debug("No records to insert into live_posts.")
        return 0

    inserted = 0
    with get_session() as session:
        for record in records:
            stmt = pg_insert(LivePost).values(
                id=record.get("id"),
                source=record.get("source"),
                brand=record.get("brand"),
                title=record.get("title"),
                content=record.get("content"),
                published_at=record.get("published_at"),
                url=record.get("url"),
                ingestion_time=record.get("ingestion_time"),
                sentiment=record.get("sentiment"),
                sentiment_score=record.get("sentiment_score"),
                keywords=record.get("keywords", []),
                content_length=record.get("content_length"),
                processing_time=record.get("processing_time"),
            ).on_conflict_do_nothing(
                index_elements=["id"],
            )

            result = session.execute(stmt)
            if result.rowcount > 0:
                inserted += 1

        session.commit()

    logger.info(
        "live_posts: Inserted %d of %d records (%d duplicates skipped).",
        inserted, len(records), len(records) - inserted,
    )
    return inserted


# ---------------------------------------------------------------------------
# 2. Daily Summary — Incremental Upsert
# ---------------------------------------------------------------------------

@_RETRY_DECORATOR
def upsert_daily_summary(records: List[Dict[str, Any]]) -> int:
    """
    Aggregate a micro-batch and upsert into daily_summary.

    Groups records by (date, brand, source), counts sentiment classes,
    and uses ON CONFLICT DO UPDATE to increment existing totals.

    Args:
        records: List of dicts with at least: published_at, brand, source, sentiment,
                 sentiment_score.

    Returns:
        Number of daily summary rows upserted.
    """
    if not records:
        return 0

    # Aggregate the micro-batch by (date, brand, source)
    aggregated = _aggregate_daily(records)
    upserted = 0

    with get_session() as session:
        for key, stats in aggregated.items():
            record_date, brand, source = key

            stmt = pg_insert(DailySummary).values(
                date=record_date,
                brand=brand,
                source=source,
                total_posts=stats["total"],
                positive_posts=stats["positive"],
                neutral_posts=stats["neutral"],
                negative_posts=stats["negative"],
                average_sentiment_score=stats["avg_score"],
            ).on_conflict_do_update(
                constraint="uq_daily_summary_date_brand_source",
                set_={
                    "total_posts": DailySummary.total_posts + stats["total"],
                    "positive_posts": DailySummary.positive_posts + stats["positive"],
                    "neutral_posts": DailySummary.neutral_posts + stats["neutral"],
                    "negative_posts": DailySummary.negative_posts + stats["negative"],
                    # Weighted average: not perfect for streaming but reasonable
                    "average_sentiment_score": stats["avg_score"],
                    "created_at": datetime.utcnow(),
                },
            )

            session.execute(stmt)
            upserted += 1

        session.commit()

    logger.info("daily_summary: Upserted %d rows.", upserted)
    return upserted


def _aggregate_daily(records: List[Dict[str, Any]]) -> Dict:
    """
    Aggregate records into daily buckets.

    Returns:
        Dict keyed by (date, brand, source) with sentiment counts and avg score.
    """
    buckets: Dict = {}

    for record in records:
        published_at = record.get("published_at")
        if published_at is None:
            continue

        if isinstance(published_at, datetime):
            record_date = published_at.date()
        elif isinstance(published_at, date):
            record_date = published_at
        else:
            continue

        brand = record.get("brand", "Tesla")
        source = record.get("source", "unknown")
        sentiment = record.get("sentiment", "Neutral")
        score = record.get("sentiment_score", 0.0) or 0.0

        key = (record_date, brand, source)

        if key not in buckets:
            buckets[key] = {
                "total": 0,
                "positive": 0,
                "neutral": 0,
                "negative": 0,
                "score_sum": 0.0,
            }

        buckets[key]["total"] += 1
        buckets[key]["score_sum"] += float(score)

        if sentiment == "Positive":
            buckets[key]["positive"] += 1
        elif sentiment == "Negative":
            buckets[key]["negative"] += 1
        else:
            buckets[key]["neutral"] += 1

    # Compute averages
    for key, stats in buckets.items():
        if stats["total"] > 0:
            stats["avg_score"] = round(stats["score_sum"] / stats["total"], 4)
        else:
            stats["avg_score"] = 0.0

    return buckets


# ---------------------------------------------------------------------------
# 3. Hourly Summary — Incremental Upsert
# ---------------------------------------------------------------------------

@_RETRY_DECORATOR
def upsert_hourly_summary(records: List[Dict[str, Any]]) -> int:
    """
    Aggregate a micro-batch and upsert into hourly_summary.

    Groups records by (truncated_hour, brand), counts sentiment classes,
    and uses ON CONFLICT DO UPDATE to increment existing totals.

    Args:
        records: List of dicts with at least: published_at, brand, sentiment.

    Returns:
        Number of hourly summary rows upserted.
    """
    if not records:
        return 0

    aggregated = _aggregate_hourly(records)
    upserted = 0

    with get_session() as session:
        for key, stats in aggregated.items():
            hour_ts, brand = key

            stmt = pg_insert(HourlySummary).values(
                hour=hour_ts,
                brand=brand,
                positive_posts=stats["positive"],
                neutral_posts=stats["neutral"],
                negative_posts=stats["negative"],
            ).on_conflict_do_update(
                constraint="uq_hourly_summary_hour_brand",
                set_={
                    "positive_posts": HourlySummary.positive_posts + stats["positive"],
                    "neutral_posts": HourlySummary.neutral_posts + stats["neutral"],
                    "negative_posts": HourlySummary.negative_posts + stats["negative"],
                    "created_at": datetime.utcnow(),
                },
            )

            session.execute(stmt)
            upserted += 1

        session.commit()

    logger.info("hourly_summary: Upserted %d rows.", upserted)
    return upserted


def _aggregate_hourly(records: List[Dict[str, Any]]) -> Dict:
    """
    Aggregate records into hourly buckets.

    Returns:
        Dict keyed by (truncated_hour, brand) with sentiment counts.
    """
    buckets: Dict = {}

    for record in records:
        published_at = record.get("published_at")
        if published_at is None:
            continue

        if isinstance(published_at, datetime):
            # Truncate to hour
            hour_ts = published_at.replace(minute=0, second=0, microsecond=0)
        else:
            continue

        brand = record.get("brand", "Tesla")
        sentiment = record.get("sentiment", "Neutral")

        key = (hour_ts, brand)

        if key not in buckets:
            buckets[key] = {
                "positive": 0,
                "neutral": 0,
                "negative": 0,
            }

        if sentiment == "Positive":
            buckets[key]["positive"] += 1
        elif sentiment == "Negative":
            buckets[key]["negative"] += 1
        else:
            buckets[key]["neutral"] += 1

    return buckets


# ---------------------------------------------------------------------------
# 4. Keyword Statistics — Frequency Upsert
# ---------------------------------------------------------------------------

@_RETRY_DECORATOR
def upsert_keyword_statistics(records: List[Dict[str, Any]]) -> int:
    """
    Explode keyword arrays and upsert into keyword_statistics.

    For each record, extracts all keywords and counts their frequencies
    per (keyword, source, date). Uses ON CONFLICT DO UPDATE to increment
    the frequency counter.

    Args:
        records: List of dicts with at least: keywords, source, published_at.

    Returns:
        Number of keyword rows upserted.
    """
    if not records:
        return 0

    # Explode keywords and count frequencies
    keyword_counts = _aggregate_keywords(records)
    upserted = 0

    with get_session() as session:
        for key, frequency in keyword_counts.items():
            keyword, source, record_date = key

            stmt = pg_insert(KeywordStatistic).values(
                keyword=keyword,
                source=source,
                date=record_date,
                frequency=frequency,
            ).on_conflict_do_update(
                constraint="uq_keyword_statistics_keyword_source_date",
                set_={
                    "frequency": KeywordStatistic.frequency + frequency,
                    "created_at": datetime.utcnow(),
                },
            )

            session.execute(stmt)
            upserted += 1

        session.commit()

    logger.info("keyword_statistics: Upserted %d keyword rows.", upserted)
    return upserted


def _aggregate_keywords(records: List[Dict[str, Any]]) -> Dict:
    """
    Explode keyword arrays and count frequencies per (keyword, source, date).

    Returns:
        Dict keyed by (keyword, source, date) with integer frequency values.
    """
    counter: Counter = Counter()

    for record in records:
        keywords = record.get("keywords")
        if not keywords or not isinstance(keywords, (list, tuple)):
            continue

        published_at = record.get("published_at")
        if published_at is None:
            continue

        if isinstance(published_at, datetime):
            record_date = published_at.date()
        elif isinstance(published_at, date):
            record_date = published_at
        else:
            continue

        source = record.get("source", "unknown")

        for keyword in keywords:
            if keyword and isinstance(keyword, str) and keyword.strip():
                counter[(keyword.strip().lower(), source, record_date)] += 1

    return dict(counter)


# ---------------------------------------------------------------------------
# Batch Overwrite functions for Gold layer aggregation sync
# ---------------------------------------------------------------------------

@_RETRY_DECORATOR
def overwrite_daily_summary(records: List[Dict[str, Any]]) -> int:
    """
    Overwrites the daily_summary table with the provided list of records.
    First deletes all existing records, then performs a bulk insert.
    """
    with get_session() as session:
        session.query(DailySummary).delete()
        if records:
            objects = []
            for rec in records:
                rec_date = rec.get("date")
                if isinstance(rec_date, datetime):
                    rec_date = rec_date.date()
                elif isinstance(rec_date, str):
                    rec_date = datetime.strptime(rec_date, "%Y-%m-%d").date()
                
                objects.append(DailySummary(
                    date=rec_date,
                    brand=rec.get("brand"),
                    source=rec.get("source"),
                    total_posts=rec.get("total_posts", 0),
                    positive_posts=rec.get("positive_posts", 0),
                    neutral_posts=rec.get("neutral_posts", 0),
                    negative_posts=rec.get("negative_posts", 0),
                    average_sentiment_score=rec.get("average_sentiment_score"),
                ))
            session.bulk_save_objects(objects)
        session.commit()
    logger.info("daily_summary: Overwrote table with %d records from batch.", len(records))
    return len(records)


@_RETRY_DECORATOR
def overwrite_hourly_summary(records: List[Dict[str, Any]]) -> int:
    """
    Overwrites the hourly_summary table with the provided list of records.
    First deletes all existing records, then performs a bulk insert.
    """
    with get_session() as session:
        session.query(HourlySummary).delete()
        if records:
            objects = []
            for rec in records:
                rec_hour = rec.get("hour")
                if isinstance(rec_hour, str):
                    rec_hour = datetime.strptime(rec_hour, "%Y-%m-%d %H:%M:%S")
                
                objects.append(HourlySummary(
                    hour=rec_hour,
                    brand=rec.get("brand"),
                    positive_posts=rec.get("positive_posts", 0),
                    neutral_posts=rec.get("neutral_posts", 0),
                    negative_posts=rec.get("negative_posts", 0),
                ))
            session.bulk_save_objects(objects)
        session.commit()
    logger.info("hourly_summary: Overwrote table with %d records from batch.", len(records))
    return len(records)


@_RETRY_DECORATOR
def overwrite_keyword_statistics(records: List[Dict[str, Any]]) -> int:
    """
    Overwrites the keyword_statistics table with the provided list of records.
    First deletes all existing records, then performs a bulk insert.
    """
    with get_session() as session:
        session.query(KeywordStatistic).delete()
        if records:
            objects = []
            for rec in records:
                rec_date = rec.get("date")
                if isinstance(rec_date, datetime):
                    rec_date = rec_date.date()
                elif isinstance(rec_date, str):
                    rec_date = datetime.strptime(rec_date, "%Y-%m-%d").date()
                
                objects.append(KeywordStatistic(
                    keyword=rec.get("keyword"),
                    source=rec.get("source"),
                    date=rec_date,
                    frequency=rec.get("frequency", 0),
                ))
            session.bulk_save_objects(objects)
        session.commit()
    logger.info("keyword_statistics: Overwrote table with %d records from batch.", len(records))
    return len(records)
