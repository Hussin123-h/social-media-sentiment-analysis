"""
DailySummary ORM Model — daily_summary Table
=============================================

Stores daily aggregated sentiment statistics per brand and source.

Each row represents the sentiment distribution for one day,
for one brand, from one source.

Unique Constraint:
    (date, brand, source) — ensures one row per day per brand per source.
    CRUD operations use ON CONFLICT DO UPDATE to merge new micro-batch
    counts with existing daily totals.

Indexes:
    - ix_daily_summary_date:   Time-range queries.
    - ix_daily_summary_brand:  Filter by brand.
    - ix_daily_summary_source: Filter by data source.

Connections:
    - Written to by: sql/crud.py (upsert_daily_summary).
    - Read by: Streamlit dashboard for daily trend charts.
"""

from sqlalchemy import (
    Column,
    String,
    Integer,
    Float,
    Date,
    DateTime,
    UniqueConstraint,
    func,
)

from models import Base


class DailySummary(Base):
    """ORM model for the daily_summary table."""

    __tablename__ = "daily_summary"

    # --- Primary Key ---
    id = Column(
        Integer,
        primary_key=True,
        autoincrement=True,
        comment="Auto-incrementing surrogate key",
    )

    # --- Dimensions ---
    date = Column(
        Date,
        nullable=False,
        index=True,
        comment="Calendar date of the aggregation",
    )

    brand = Column(
        String(50),
        nullable=False,
        index=True,
        comment="Brand being tracked (Tesla)",
    )

    source = Column(
        String(50),
        nullable=False,
        index=True,
        comment="Data source identifier (newsapi, hackernews)",
    )

    # --- Aggregated Metrics ---
    total_posts = Column(
        Integer,
        nullable=False,
        default=0,
        comment="Total number of posts for this day/brand/source",
    )

    positive_posts = Column(
        Integer,
        nullable=False,
        default=0,
        comment="Count of posts with Positive sentiment",
    )

    neutral_posts = Column(
        Integer,
        nullable=False,
        default=0,
        comment="Count of posts with Neutral sentiment",
    )

    negative_posts = Column(
        Integer,
        nullable=False,
        default=0,
        comment="Count of posts with Negative sentiment",
    )

    average_sentiment_score = Column(
        Float,
        nullable=True,
        comment="Mean sentiment score across all posts for this day/brand/source",
    )

    # --- Metadata ---
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        comment="Row creation/last-update timestamp",
    )

    # --- Constraints ---
    __table_args__ = (
        UniqueConstraint(
            "date", "brand", "source",
            name="uq_daily_summary_date_brand_source",
        ),
    )

    def __repr__(self) -> str:
        return (
            f"<DailySummary(date={self.date}, brand={self.brand}, "
            f"source={self.source}, total={self.total_posts})>"
        )
