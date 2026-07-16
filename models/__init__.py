"""
SQLAlchemy ORM Models Package
=============================

Contains one file per database table:
    - live_posts.py          : Individual enriched sentiment records.
    - daily_summary.py       : Daily aggregated sentiment statistics.
    - hourly_summary.py      : Hourly aggregated sentiment statistics.
    - keyword_statistics.py  : Keyword frequency tracking.

All models share a common declarative Base defined in this __init__.
"""

from sqlalchemy.orm import declarative_base

Base = declarative_base()

# Import all models so that Base.metadata.create_all() discovers them.
from models.live_posts import LivePost
from models.daily_summary import DailySummary
from models.hourly_summary import HourlySummary
from models.keyword_statistics import KeywordStatistic

__all__ = [
    "Base",
    "LivePost",
    "DailySummary",
    "HourlySummary",
    "KeywordStatistic",
]
