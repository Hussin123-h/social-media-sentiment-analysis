"""
SQL Package
===========

Database connectivity and CRUD operations for PostgreSQL.

Modules:
    - database.py : Engine, session factory, and table initialization.
    - crud.py     : Create/upsert operations for all 4 tables.
"""

from sql.database import init_db, get_session, get_engine

__all__ = ["init_db", "get_session", "get_engine"]
