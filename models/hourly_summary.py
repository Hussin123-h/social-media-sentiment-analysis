"""
HourlySummary ORM Model — hourly_summary Table
===============================================

Stores hourly aggregated sentiment statistics per brand.

Each row represents the sentiment distribution for one hour,
for one brand (across all sources combined).

Unique Constraint:
    (hour, brand) — ensures one row per hour per brand.
    CRUD operations use ON CONFLICT DO UPDATE to merge counts.

Indexes:
    - ix_hourly_summary_hour:  Time-range queries.
    - ix_hourly_summary_brand: Filter by brand.

Connections:
    - Written to by: sql/crud.py (upsert_hourly_summary).
    - Read by: Streamlit dashboard for hourly trend charts.
"""

from sqlalchemy import (
    Column,
    String,
    Integer,
    DateTime,
    UniqueConstraint,
    func,
)

from models import Base


class HourlySummary(Base):
    """ORM model for the hourly_summary table."""

    __tablename__ = "hourly_summary"

    # --- Primary Key ---
    id = Column(
        Integer,
        primary_key=True,
        autoincrement=True,
        comment="Auto-incrementing surrogate key",
    )

    # --- Dimensions ---
    hour = Column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
        comment="Truncated hour timestamp (e.g., 2026-07-03 14:00:00)",
    )

    brand = Column(
        String(50),
        nullable=False,
        index=True,
        comment="Brand being tracked (Tesla)",
    )

    # --- Aggregated Metrics ---
    positive_posts = Column(
        Integer,
        nullable=False,
        default=0,
        comment="Count of posts with Positive sentiment in this hour",
    )

    neutral_posts = Column(
        Integer,
        nullable=False,
        default=0,
        comment="Count of posts with Neutral sentiment in this hour",
    )

    negative_posts = Column(
        Integer,
        nullable=False,
        default=0,
        comment="Count of posts with Negative sentiment in this hour",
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
            "hour", "brand",
            name="uq_hourly_summary_hour_brand",
        ),
    )

    def __repr__(self) -> str:
        return (
            f"<HourlySummary(hour={self.hour}, brand={self.brand}, "
            f"+={self.positive_posts}, 0={self.neutral_posts}, "
            f"-={self.negative_posts})>"
        )
