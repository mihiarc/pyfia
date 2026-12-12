"""
Database backend implementations for pyFIA.

This module provides database backends for FIA data access:
- DuckDBBackend: Local DuckDB file access
- MotherDuckBackend: Cloud-based MotherDuck access
- PostgresBackend: Read-only PostgreSQL access through DuckDB
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .base import DatabaseBackend, QueryResult
from .duckdb_backend import DuckDBBackend
from .motherduck_backend import MOTHERDUCK_PREFIXES, MotherDuckBackend
from .postgres_backend import POSTGRES_PREFIXES, PostgresBackend

__all__ = [
    "DatabaseBackend",
    "DuckDBBackend",
    "MotherDuckBackend",
    "PostgresBackend",
    "QueryResult",
    "create_backend",
    "create_motherduck_backend",
    "is_remote_uri",
]


def is_remote_uri(db_path: str | Path) -> bool:
    """Return True if ``db_path`` names a MotherDuck or PostgreSQL database."""
    return str(db_path).startswith(MOTHERDUCK_PREFIXES + POSTGRES_PREFIXES)


def create_backend(db_path: str | Path, **kwargs: Any) -> DatabaseBackend:
    """
    Create a database backend (DuckDB, MotherDuck or PostgreSQL).

    Parameters
    ----------
    db_path : str | Path
        Path to the database. Supports:
        - Local file path: "path/to/database.duckdb"
        - MotherDuck: "md:database_name" or "motherduck:database_name"
        - PostgreSQL: "postgresql://user@host:5432/dbname" (or "postgres://")
    **kwargs : Any
        Additional backend configuration options:
        - read_only: bool, default True
        - memory_limit: str, e.g., "8GB"
        - threads: int
        - motherduck_token: str (for MotherDuck connections)
        - schema: str (for PostgreSQL; default "public")

    Returns
    -------
    DatabaseBackend
        DuckDB, MotherDuck or PostgreSQL backend instance

    Examples
    --------
    >>> backend = create_backend("path/to/database.duckdb")

    >>> # MotherDuck connection
    >>> backend = create_backend("md:fia_ga_eval2023")

    >>> # PostgreSQL mirror, tables in schema "fia"
    >>> backend = create_backend("postgresql://reader@host/fiadb", schema="fia")

    >>> # With memory limit
    >>> backend = create_backend(
    ...     "path/to/database.duckdb",
    ...     memory_limit="8GB",
    ...     threads=4
    ... )
    """
    db_str = str(db_path)

    if db_str.startswith(POSTGRES_PREFIXES):
        return PostgresBackend(db_str, **kwargs)

    if db_str.startswith(MOTHERDUCK_PREFIXES):
        # Extract database name from prefix
        if db_str.startswith("md:"):
            database = db_str[3:]
        else:
            database = db_str[11:]

        motherduck_token = kwargs.pop("motherduck_token", None)
        return MotherDuckBackend(database, motherduck_token=motherduck_token, **kwargs)

    return DuckDBBackend(Path(db_path), **kwargs)


def create_motherduck_backend(
    database: str,
    motherduck_token: str | None = None,
    **kwargs: Any,
) -> MotherDuckBackend:
    """
    Create a MotherDuck database backend.

    Parameters
    ----------
    database : str
        Name of the MotherDuck database (e.g., 'fia_ga')
    motherduck_token : str | None
        MotherDuck authentication token. If not provided, uses
        MOTHERDUCK_TOKEN environment variable.
    **kwargs : Any
        Additional backend configuration options

    Returns
    -------
    MotherDuckBackend
        MotherDuck backend instance

    Examples
    --------
    >>> backend = create_motherduck_backend("fia_ga")

    >>> # With explicit token
    >>> backend = create_motherduck_backend(
    ...     "fia_ga",
    ...     motherduck_token="your_token_here"
    ... )
    """
    return MotherDuckBackend(database, motherduck_token=motherduck_token, **kwargs)
