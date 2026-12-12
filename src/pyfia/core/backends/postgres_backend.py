"""
PostgreSQL backend for pyFIA.

Reads a FIADB mirror on a PostgreSQL server through DuckDB's ``postgres``
extension, so query execution, Polars conversion and the spatial extension
are the DuckDB backend's.
"""

from __future__ import annotations

import logging
from typing import Any
from urllib.parse import parse_qs, unquote

import duckdb

from pyfia.validation import validate_sql_identifier

from ..exceptions import ConnectionError
from .duckdb_backend import DuckDBBackend

logger = logging.getLogger(__name__)

POSTGRES_PREFIXES = ("postgresql://", "postgres://")


def _split_password(uri: str) -> tuple[str, str, str]:
    """Split ``uri`` around its password: ``(scheme://user, password, @host...)``.

    The password runs to the last ``@``, so it may hold an unencoded ``/``,
    ``?``, ``#`` or ``@``.
    """
    head, at, tail = uri.rpartition("@")
    scheme, sep, userinfo = head.partition("://")
    user, _, password = userinfo.partition(":")
    return f"{scheme}{sep}{user}", password, at + tail


def _split_secrets(uri: str) -> tuple[str, list[str]]:
    """Return ``uri`` without its password and query string, and the secrets.

    A ``password`` query parameter counts as a secret too.
    """
    before, password, after = _split_password(uri)
    redacted = before + after.split("?")[0].split("#")[0]
    secrets = parse_qs(uri.partition("?")[2]).get("password", [])
    if password:
        secrets += [password, unquote(password)]
    for secret in secrets:
        redacted = redacted.replace(secret, "***")
    return redacted, secrets


def redact_uri(uri: str) -> str:
    """Return ``uri`` without its password and query string."""
    return _split_secrets(uri)[0]


class PostgresBackend(DuckDBBackend):
    """
    Read-only access to a FIADB mirror on PostgreSQL.

    An in-memory DuckDB attaches the server and sets ``schema`` as the
    default, so pyFIA's unqualified table names resolve against it.
    PostgreSQL folds unquoted names to lower case; this backend reports
    table and column names in upper case, as FIADB and the estimators use
    them.
    """

    def __init__(
        self,
        uri: str,
        schema: str = "public",
        memory_limit: str | None = None,
        threads: int | None = None,
        **kwargs: Any,
    ):
        """
        Initialize the backend without connecting.

        Parameters
        ----------
        uri : str
            libpq connection URI, ``postgresql://user@host:5432/dbname``.
        schema : str, default "public"
            PostgreSQL schema that holds the FIADB tables.
        memory_limit : str | None
            Memory limit for DuckDB (e.g., '4GB').
        threads : int | None
            Number of threads for DuckDB to use.
        **kwargs : Any
            Ignored; accepted for parity with the other backends.
        """
        # libpq misparses an unencoded '/' or '@' in the password and quotes
        # part of the password in its error. A URI with no password but an '@'
        # in a query parameter is misread as having one.
        before, password, after = _split_password(uri)
        if password:
            password = password.replace("/", "%2F").replace("@", "%40")
            uri = f"{before}:{password}{after}"
        # DatabaseBackend.__init__ requires a file on disk, so it is not called.
        self._uri = uri
        self.db_path = redact_uri(uri)  # type: ignore[assignment]
        self.schema = validate_sql_identifier(schema, "schema")
        self.memory_limit = memory_limit
        self.threads = threads
        self._connection: duckdb.DuckDBPyConnection | None = None
        self._schema_cache: dict[str, dict[str, str]] = {}
        self._spatial_loaded = False

    def connect(self) -> None:
        """Attach the PostgreSQL database to an in-memory DuckDB."""
        if self._connection is not None:
            return

        config: dict[str, Any] = {}
        if self.memory_limit:
            config["memory_limit"] = self.memory_limit
        if self.threads:
            config["threads"] = self.threads

        con = duckdb.connect(":memory:", config=config)
        uri = self._uri.replace("'", "''")
        try:
            con.execute("INSTALL postgres")
            con.execute("LOAD postgres")
            # By default each read is split into ctid page ranges, one query per
            # range, so Postgres walks the whole table and can't use the PLT_CN
            # indexes that pyFIA's batched filters are written for.
            con.execute("SET pg_use_ctid_scan = false")
            con.execute(f"ATTACH '{uri}' AS fiadb (TYPE postgres, READ_ONLY)")
            con.execute(f'USE fiadb."{self.schema}"')
        except duckdb.Error as e:
            con.close()
            raise ConnectionError(str(self.db_path), self._redact(str(e))) from None

        self._connection = con
        logger.info(f"Connected to PostgreSQL: {self.db_path} (schema {self.schema})")

    def _redact(self, message: str) -> str:
        """Remove the URI's password from an error message."""
        for secret in _split_secrets(self._uri)[1]:
            message = message.replace(secret, "***")
        return message

    def get_table_schema(self, table_name: str) -> dict[str, str]:
        """
        Get a table's columns and DuckDB types, keyed by upper-case name.

        Parameters
        ----------
        table_name : str
            Name of the table, in any case.

        Returns
        -------
        dict[str, str]
            Upper-case column names mapped to DuckDB type names.
        """
        if table_name in self._schema_cache:
            return self._schema_cache[table_name]

        if not self._connection:
            self.connect()
        assert self._connection is not None

        rows = self._connection.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_catalog = 'fiadb' AND table_schema = ? "
            "AND lower(table_name) = lower(?) ORDER BY ordinal_position",
            [self.schema, table_name],
        ).fetchall()
        if not rows:
            raise duckdb.CatalogException(
                f"Table {table_name} does not exist in schema {self.schema}"
            )
        schema = {name.upper(): dtype for name, dtype in rows}
        self._schema_cache[table_name] = schema
        return schema

    def table_exists(self, table_name: str) -> bool:
        """
        Check whether the schema holds a table, comparing names case-insensitively.

        Parameters
        ----------
        table_name : str
            Name of the table.

        Returns
        -------
        bool
            True if the table exists.
        """
        try:
            self.get_table_schema(table_name)
        except duckdb.CatalogException:
            return False
        return True

    def build_select_clause(
        self, table_name: str, columns: list[str] | None = None
    ) -> str:
        """
        Build a SELECT list that returns upper-case column names.

        CN columns are cast to VARCHAR, and DECIMAL columns with a fractional
        scale to DOUBLE, the types pyFIA's DuckDB databases store.

        Parameters
        ----------
        table_name : str
            Name of the table.
        columns : list[str] | None
            Columns to select; all columns when None.

        Returns
        -------
        str
            SELECT list.
        """
        schema = self.get_table_schema(table_name)
        parts = []
        for col in columns or list(schema):
            name = validate_sql_identifier(col, "column name").upper()
            dtype = schema.get(name, "")
            if self.is_cn_column(name):
                expr = f'CAST("{name}" AS VARCHAR)'
            elif dtype.startswith("DECIMAL(") and not dtype.endswith(",0)"):
                expr = f'CAST("{name}" AS DOUBLE)'
            else:
                expr = f'"{name}"'
            parts.append(f'{expr} AS "{name}"')
        return ", ".join(parts)
