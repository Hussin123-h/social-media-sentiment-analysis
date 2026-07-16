"""
Database Connectivity Module
============================

Manages SQLAlchemy engine, session factory, and table initialization.

Responsibilities:
    1. Create a connection-pooled SQLAlchemy engine from configuration.
    2. Provide a scoped session factory (SessionLocal).
    3. Provide a context manager (get_session) for safe session lifecycle.
    4. Create all ORM tables via init_db().

Design Decisions:
    - Connection pooling (pool_size + max_overflow) prevents connection
      exhaustion under high micro-batch throughput.
    - The context manager pattern ensures sessions are always closed,
      even if exceptions occur during CRUD operations.
    - Engine is created as a module-level singleton to avoid redundant
      connection pool creation.

Connections:
    - Used by: sql/crud.py for all database operations.
    - Used by: spark/streaming/postgres_writer.py to initialize the DB.
    - Models imported from: models/ package (Base.metadata).
"""

import logging
from contextlib import contextmanager
from typing import Generator

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.exc import SQLAlchemyError

from config.config import get_settings
from models import Base

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Engine & Session Factory (Singleton)
# ---------------------------------------------------------------------------
_engine = None
_SessionLocal = None


def get_engine():
    """
    Get or create the SQLAlchemy engine singleton.

    Uses connection pooling parameters from the configuration.

    Returns:
        sqlalchemy.engine.Engine: The database engine.
    """
    global _engine
    if _engine is None:
        settings = get_settings()
        pg = settings.postgresql

        logger.info(
            "Creating PostgreSQL engine: %s:%d/%s (pool_size=%d, max_overflow=%d)",
            pg.host, pg.port, pg.database, pg.pool_size, pg.max_overflow,
        )

        _engine = create_engine(
            pg.connection_url,
            pool_size=pg.pool_size,
            max_overflow=pg.max_overflow,
            pool_pre_ping=True,         # Verify connections before use
            pool_recycle=3600,           # Recycle connections every hour
            echo=False,                 # Set to True for SQL debugging
        )

        logger.info("PostgreSQL engine created successfully.")

    return _engine


def _get_session_factory() -> sessionmaker:
    """
    Get or create the session factory singleton.

    Returns:
        sessionmaker: Configured session factory.
    """
    global _SessionLocal
    if _SessionLocal is None:
        _SessionLocal = sessionmaker(
            bind=get_engine(),
            autocommit=False,
            autoflush=False,
            expire_on_commit=False,
        )
    return _SessionLocal


@contextmanager
def get_session() -> Generator[Session, None, None]:
    """
    Context manager that provides a transactional database session.

    Usage:
        with get_session() as session:
            session.add(record)
            # Session is committed on successful exit.
            # Session is rolled back on exception.
            # Session is always closed.

    Yields:
        Session: A SQLAlchemy session.
    """
    factory = _get_session_factory()
    session = factory()
    try:
        yield session
        session.commit()
        logger.debug("Session committed successfully.")
    except SQLAlchemyError as e:
        session.rollback()
        logger.error("Session rolled back due to error: %s", str(e))
        raise
    except Exception as e:
        session.rollback()
        logger.error("Session rolled back due to unexpected error: %s", str(e))
        raise
    finally:
        session.close()


def init_db() -> None:
    """
    Create all database tables defined in the ORM models.

    Uses Base.metadata.create_all() which is idempotent — tables
    that already exist are not modified.

    This should be called once at application startup.
    """
    engine = get_engine()
    logger.info("Initializing database tables...")

    try:
        Base.metadata.create_all(bind=engine)
        logger.info(
            "Database tables initialized successfully. Tables: %s",
            list(Base.metadata.tables.keys()),
        )
    except SQLAlchemyError as e:
        logger.error("Failed to initialize database tables: %s", str(e))
        raise
