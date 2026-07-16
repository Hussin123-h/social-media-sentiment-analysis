"""
KeywordStatistic ORM Model — keyword_statistics Table
=====================================================

Tracks keyword frequency per source and date.

Each row represents how many times a specific keyword appeared
on a given date from a given source.

Unique Constraint:
    (keyword, source, date) — ensures one row per keyword per source per day.
    CRUD operations use ON CONFLICT DO UPDATE to increment frequency.

Indexes:
    - ix_keyword_statistics_keyword:  Search/filter by keyword.
    - ix_keyword_statistics_source:   Filter by data source.
    - ix_keyword_statistics_date:     Time-range queries.
    - ix_keyword_statistics_frequency: Sort by frequency (top keywords).

Connections:
    - Written to by: sql/crud.py (upsert_keyword_statistics).
    - Read by: Streamlit dashboard for keyword cloud and trend charts.
"""

from sqlalchemy import (
    Column,
    String,
    Integer,
    Date,
    DateTime,
    UniqueConstraint,
    func,
)

from models import Base


class KeywordStatistic(Base):
    """ORM model for the keyword_statistics table."""

    __tablename__ = "keyword_statistics"

    # --- Primary Key ---
    id = Column(
        Integer,
        primary_key=True,
        autoincrement=True,
        comment="Auto-incrementing surrogate key",
    )

    # --- Dimensions ---
    keyword = Column(
        String(200),
        nullable=False,
        index=True,
        comment="Extracted keyword or keyphrase",
    )

    source = Column(
        String(50),
        nullable=False,
        index=True,
        comment="Data source identifier (newsapi, hackernews)",
    )

    date = Column(
        Date,
        nullable=False,
        index=True,
        comment="Calendar date of the keyword occurrence",
    )

    # --- Metrics ---
    frequency = Column(
        Integer,
        nullable=False,
        default=1,
        index=True,
        comment="Number of times this keyword appeared on this date from this source",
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
            "keyword", "source", "date",
            name="uq_keyword_statistics_keyword_source_date",
        ),
    )

    def __repr__(self) -> str:
        return (
            f"<KeywordStatistic(keyword={self.keyword}, source={self.source}, "
            f"date={self.date}, frequency={self.frequency})>"
        )
