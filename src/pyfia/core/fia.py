"""
Core FIA database class and functionality for pyFIA.

This module provides the main FIA class that handles database connections,
EVALID-based filtering, and common FIA data operations.
"""

from __future__ import annotations

import logging
import warnings
from pathlib import Path
from typing import TYPE_CHECKING, Any

import polars as pl

from ..validation import sanitize_sql_path
from .backends import is_remote_uri
from .backends.postgres_backend import redact_uri
from .data_reader import FIADataReader
from .exceptions import (
    DatabaseError,
    NoEVALIDError,
    NoSpatialFilterError,
    SpatialExtensionError,
    SpatialFileError,
)

if TYPE_CHECKING:
    from .backends import MotherDuckBackend

logger = logging.getLogger(__name__)


# Mapping of user-facing ``eval_type`` tokens to the FIA ``POP_EVAL_TYP.EVAL_TYP``
# codes they select. Most tokens map to a single ``EXP<token>`` code. ``"GRM"`` is
# a convenience alias for the growth/removal/mortality family: those three
# evaluation types share one annual EVALID per state, so resolving the family and
# taking the common most-recent EVALID gives the documented one-call ergonomics
# (see issue #102).
EVAL_TYPE_ALIASES: dict[str, list[str]] = {
    "ALL": ["EXPALL"],
    "VOL": ["EXPVOL"],
    "GRM": ["EXPGROW", "EXPMORT", "EXPREMV"],
    "GROW": ["EXPGROW"],
    "MORT": ["EXPMORT"],
    "REMV": ["EXPREMV"],
    "CHNG": ["EXPCHNG"],
    "DWM": ["EXPDWM"],
    "REGEN": ["EXPREGEN"],
    "INV": ["EXPINV"],
    "CURR": ["EXPCURR"],
}

# All recognized raw EVAL_TYP codes, so callers may pass a code (e.g. "EXPALL")
# directly in addition to the friendly tokens above.
KNOWN_EVAL_TYP_CODES: frozenset[str] = frozenset(
    code for codes in EVAL_TYPE_ALIASES.values() for code in codes
)


def resolve_eval_typ_codes(eval_type: str) -> list[str]:
    """Resolve an ``eval_type`` token to its FIA ``EVAL_TYP`` code(s).

    Accepts both friendly tokens (``"VOL"``, ``"GRM"``, ``"GROW"`` ...) and raw
    ``EVAL_TYP`` codes (``"EXPVOL"`` ...). ``"GRM"`` expands to the full
    growth/removal/mortality family.

    Parameters
    ----------
    eval_type : str
        Evaluation type token or raw ``EVAL_TYP`` code (case-insensitive).

    Returns
    -------
    list of str
        One or more ``EVAL_TYP`` codes to match against ``POP_EVAL_TYP``.

    Raises
    ------
    ValueError
        If the token is not a recognized evaluation type, with a message
        listing the valid options.
    """
    token = eval_type.strip().upper()
    if token in EVAL_TYPE_ALIASES:
        return list(EVAL_TYPE_ALIASES[token])
    if token in KNOWN_EVAL_TYP_CODES:
        return [token]
    valid = ", ".join(sorted(EVAL_TYPE_ALIASES))
    raise ValueError(
        f"Unknown eval_type {eval_type!r}. Valid options: {valid}. "
        "Use 'GRM' for growth/removal/mortality together, or the specific "
        "'GROW', 'MORT', or 'REMV' for a single GRM component."
    )


class FIA:
    """
    Main FIA database class for working with Forest Inventory and Analysis data.

    This class provides methods for loading FIA data from DuckDB databases,
    filtering by EVALID, and preparing data for estimation functions.

    Attributes
    ----------
    db_path : str | Path
        Path to the DuckDB database, MotherDuck connection string, or
        PostgreSQL URI without its password.
    tables : dict[str, pl.LazyFrame]
        Loaded FIA tables as lazy frames.
    evalid : list of int or None
        Active EVALID filter.
    most_recent : bool
        Whether to use most recent evaluations.
    """

    db_path: str | Path

    def __init__(
        self, db_path: str | Path, engine: str | None = None, **backend_kwargs: Any
    ):
        """
        Initialize FIA database connection.

        Parameters
        ----------
        db_path : str or Path
            Path to FIA database. Supports:
            - Local file: "path/to/database.duckdb"
            - MotherDuck: "md:database_name" or "motherduck:database_name"
            - PostgreSQL: "postgresql://user@host:5432/dbname" (read-only;
              see the "Connecting to PostgreSQL" guide)
        engine : str, optional
            Database engine ('duckdb', 'sqlite', or None for auto-detect).
        **backend_kwargs
            Backend options, such as ``schema`` for PostgreSQL (default
            "public") or ``memory_limit`` and ``threads`` for DuckDB.
        """
        # As given, password included, for reopening; db_path omits the password.
        self._source = db_path
        self._backend_kwargs = backend_kwargs
        if is_remote_uri(db_path):
            self.db_path = redact_uri(str(db_path))
        else:
            self.db_path = Path(db_path)
            if not self.db_path.exists():
                raise FileNotFoundError(f"Database not found: {db_path}")

        # Initialize with appropriate engine
        self.tables: dict[str, pl.LazyFrame] = {}
        self.evalid: list[int] | None = None
        self.most_recent: bool = False
        self.state_filter: list[int] | None = None  # Add state filter
        self._valid_plot_cns: list[str] | None = None  # Cache for EVALID plot filtering
        # Spatial filter attributes
        self._spatial_plot_cns: list[str] | None = None  # Cache for spatial filtering
        self._polygon_path: str | None = None  # Path to polygon file
        # Polygon attribute join (for grp_by support)
        self._polygon_attributes: pl.DataFrame | None = (
            None  # CN → polygon attributes mapping
        )
        # Connection managed by FIADataReader
        self._reader = FIADataReader(db_path, engine=engine, **backend_kwargs)

    @classmethod
    def from_download(
        cls,
        states: str | list[str],
        dir: str | Path | None = None,
        common: bool = True,
        tables: list[str] | None = None,
        force: bool = False,
        show_progress: bool = True,
    ) -> FIA:
        """
        Download FIA data and return a connected FIA instance.

        This is a convenience method that combines downloading data from
        the FIA DataMart with opening a database connection.

        Parameters
        ----------
        states : str or list of str
            State abbreviations (e.g., 'GA', 'NC') or 'REF' for reference tables.
            Supports multiple states: ['GA', 'FL', 'SC']
        dir : str or Path, optional
            Directory to save downloaded data. Defaults to ~/.pyfia/data/
        common : bool, default True
            If True, download only tables required for pyFIA functions.
        tables : list of str, optional
            Specific tables to download. Overrides `common` parameter.
        force : bool, default False
            If True, re-download even if files exist locally.
        show_progress : bool, default True
            Show download progress bars.

        Returns
        -------
        FIA
            Connected FIA database instance.

        Examples
        --------
        >>> # Download and open Georgia data
        >>> db = FIA.from_download("GA")
        >>> db.clip_most_recent()
        >>> result = db.area()
        >>>
        >>> # Download multiple states
        >>> db = FIA.from_download(["GA", "FL", "SC"])
        """
        from pyfia.downloader import download

        db_path = download(
            states=states,
            dir=dir,
            common=common,
            tables=tables,
            force=force,
            show_progress=show_progress,
        )

        return cls(db_path)

    def __enter__(self):
        """Context manager entry."""
        # Connection managed by FIADataReader
        return self

    def __exit__(self, _exc_type, _exc_val, _exc_tb):
        """Context manager exit."""
        # Connection cleanup handled by FIADataReader
        pass

    def query(self, sql: str) -> pl.DataFrame:
        """Execute a read-only SQL query against the FIA database.

        Runs a raw SQL query against the underlying database connection.
        Only SELECT statements are allowed.

        Parameters
        ----------
        sql : str
            SQL SELECT query to execute.

        Returns
        -------
        pl.DataFrame
            Query results as a Polars DataFrame.

        Raises
        ------
        ValueError
            If the query is not a SELECT statement.

        Examples
        --------
        >>> with FIA("data/georgia.duckdb") as db:
        ...     result = db.query("SELECT FORTYPCD, COUNT(*) as n FROM COND GROUP BY FORTYPCD")
        """
        stripped = sql.strip().upper()
        if not stripped.startswith("SELECT") and not stripped.startswith("WITH"):
            raise ValueError(
                "Only SELECT queries are allowed. "
                "Use SELECT or WITH ... SELECT statements."
            )
        return self._reader._backend.execute_query(sql)

    def provenance(self, checksum: bool = False) -> dict[str, object]:
        """Describe the software, data and evaluations behind results.

        Stamp this onto anything derived from the database (saved tables,
        figures, model inputs) so a result can be traced to the pyFIA
        release, the FIADB release and the evaluations that produced it, and
        so a later run can check it uses the same database file.

        Parameters
        ----------
        checksum : bool, default False
            If True, also compute the SHA-256 of the database file. This
            reads the whole file (roughly ten seconds per gigabyte), so it is
            off by default; the file's size and modification time identify
            it cheaply.

        Returns
        -------
        dict
            With keys:

            - **pyfia_version** : str - installed pyFIA version
            - **fiadb_version** : str or None - most recent release in the
              database's REF_FIADB_VERSION (e.g. 'FIADB_1.9.4.00'), None if
              the table is missing
            - **evalids** : list of int or None - evaluations the instance is
              clipped to, None if unclipped
            - **state_filter** : list of int or None - states it is clipped to
            - **database** : str - database path, MotherDuck name or
              PostgreSQL URI without its password
            - **database_bytes** : int or None - file size
            - **database_modified** : str or None - file modification time,
              ISO 8601 in UTC
            - **database_sha256** : str or None - file SHA-256 when
              ``checksum=True``
            - **datamart_files** : list of dict or None - the DataMart files
              :func:`pyfia.download` built the database from, each with
              ``url``, ``last_modified`` (DataMart's date for the file) and
              ``sha256``; None if the database carries no download stamp

        Examples
        --------
        >>> with FIA("data/georgia.duckdb") as db:
        ...     db.clip_most_recent(eval_type="GRM")
        ...     stamp = db.provenance()
        >>> stamp["fiadb_version"], stamp["evalids"]
        ('FIADB_1.9.4.00', [132403])
        """
        import hashlib
        from datetime import datetime, timezone

        from .. import __version__

        try:
            versions = self._reader.read_table(
                "REF_FIADB_VERSION", columns=["VERSION", "CREATED_DATE"], lazy=False
            )
            fiadb_version = (
                versions.sort("CREATED_DATE", nulls_last=True)["VERSION"][-1]
                if versions.height
                else None
            )
        except Exception:  # table missing in this database
            fiadb_version = None

        try:
            stamp = self._reader.read_table(
                "PYFIA_PROVENANCE",
                columns=["URL", "LAST_MODIFIED", "SHA256"],
                lazy=False,
            )
            datamart_files: list[dict[str, object]] | None = [
                {"url": u, "last_modified": m, "sha256": h}
                for u, m, h in stamp.iter_rows()
            ]
        except Exception:  # built before pyFIA stamped downloads
            datamart_files = None

        database_bytes = database_modified = database_sha256 = None
        if isinstance(self.db_path, Path):
            stat = self.db_path.stat()
            database_bytes = stat.st_size
            database_modified = datetime.fromtimestamp(
                stat.st_mtime, tz=timezone.utc
            ).isoformat()
            if checksum:
                digest = hashlib.sha256()
                with open(self.db_path, "rb") as f:
                    for block in iter(lambda: f.read(1 << 20), b""):
                        digest.update(block)
                database_sha256 = digest.hexdigest()

        return {
            "pyfia_version": __version__,
            "fiadb_version": fiadb_version,
            "evalids": list(self.evalid) if self.evalid else None,
            "state_filter": list(self.state_filter) if self.state_filter else None,
            "database": str(self.db_path),
            "database_bytes": database_bytes,
            "database_modified": database_modified,
            "database_sha256": database_sha256,
            "datamart_files": datamart_files,
        }

    def _single_evalid(self) -> int | None:
        """The evaluation this instance is clipped to, if exactly one."""
        return int(self.evalid[0]) if self.evalid and len(self.evalid) == 1 else None

    # Connection management moved to FIADataReader with backend support

    def _get_valid_plot_cns(self) -> list[str] | None:
        """
        Get plot CNs valid for the current EVALID filter.

        This method caches the result to avoid repeated database queries.

        Returns
        -------
        list of str or None
            List of plot CNs or None if no EVALID filter is set.
        """
        if self.evalid is None:
            return None

        if self._valid_plot_cns is not None:
            return self._valid_plot_cns

        # Query PLT_CNs from POP_PLOT_STRATUM_ASSGN for the EVALID
        evalid_str = ", ".join(str(e) for e in self.evalid)
        ppsa = self._reader.read_table(
            "POP_PLOT_STRATUM_ASSGN",
            columns=["PLT_CN"],
            where=f"EVALID IN ({evalid_str})",
            lazy=True,  # Get as LazyFrame
        ).collect()  # Then collect

        self._valid_plot_cns = ppsa["PLT_CN"].unique().to_list()
        return self._valid_plot_cns

    def _apply_spatial_filter(self, df: pl.LazyFrame, table_name: str) -> pl.LazyFrame:
        """
        Apply spatial filter to a LazyFrame if spatial filtering is active.

        Parameters
        ----------
        df : pl.LazyFrame
            The LazyFrame to filter.
        table_name : str
            Name of the table being filtered (e.g., 'PLOT', 'TREE', 'COND').

        Returns
        -------
        pl.LazyFrame
            Filtered LazyFrame if spatial filter is set, otherwise unchanged.
        """
        if self._spatial_plot_cns is None:
            return df
        if table_name == "PLOT":
            return df.filter(pl.col("CN").is_in(self._spatial_plot_cns))
        # Filter any table with a PLT_CN column by the spatial plot CNs
        schema = self._reader.get_table_schema(table_name)
        if "PLT_CN" in schema:
            return df.filter(pl.col("PLT_CN").is_in(self._spatial_plot_cns))
        return df

    def _get_evalid_filtered_plot_cns(self) -> pl.LazyFrame | None:
        """
        Get plot CNs filtered by current EVALID, or None if no EVALID filter.

        This helper is used by get_trees() and get_conditions() to filter
        data to only plots included in the current evaluation.

        Returns
        -------
        pl.LazyFrame or None
            LazyFrame with plot CNs column if EVALID filter is set, else None.
        """
        if not self.evalid:
            return None
        if "PLOT" not in self.tables:
            self.load_table("PLOT")
        plot_query = self.tables["PLOT"].select("CN")
        evalid_str = ", ".join(str(e) for e in self.evalid)
        ppsa = self._reader.read_table(
            "POP_PLOT_STRATUM_ASSGN",
            columns=["PLT_CN"],
            where=f"EVALID IN ({evalid_str})",
            lazy=True,
        ).unique()
        return plot_query.join(ppsa, left_on="CN", right_on="PLT_CN", how="inner")

    def load_table(
        self,
        table_name: str,
        columns: list[str] | None = None,
        where: str | None = None,
    ) -> pl.LazyFrame:
        """
        Load a table from the FIA database as a lazy frame.

        Parameters
        ----------
        table_name : str
            Name of the FIA table to load (e.g., 'PLOT', 'TREE', 'COND').
        columns : list of str, optional
            Columns to load. Loads all columns if None.
        where : str, optional
            Additional SQL WHERE clause to apply (without 'WHERE' keyword).
            Used for database-side filtering to reduce memory usage.

        Returns
        -------
        pl.LazyFrame
            Polars LazyFrame of the requested table.
        """
        # Inspect table schema to determine which filters apply
        table_schema = self._reader.get_table_schema(table_name)
        table_columns = set(table_schema.keys())
        has_plt_cn = "PLT_CN" in table_columns
        has_statecd = "STATECD" in table_columns

        # Build base WHERE clause for state filter (any table with STATECD)
        base_where_clause = None
        if self.state_filter and has_statecd:
            state_list = ", ".join(str(s) for s in self.state_filter)
            base_where_clause = f"STATECD IN ({state_list})"

        # Add user-provided WHERE clause
        if where:
            if base_where_clause:
                base_where_clause = f"{base_where_clause} AND ({where})"
            else:
                base_where_clause = where

        # EVALID filter via PLT_CN for any table that has a PLT_CN column
        # This is a critical optimization - it reduces data load by 90%+
        if self.evalid and has_plt_cn:
            valid_plot_cns = self._get_valid_plot_cns()
            if valid_plot_cns:
                from .utils import batch_query_by_values

                def query_batch(batch: list) -> pl.LazyFrame:
                    cn_str = ", ".join(f"'{cn}'" for cn in batch)
                    plt_cn_where = f"PLT_CN IN ({cn_str})"
                    # Combine with base where clause if present
                    if base_where_clause:
                        where_clause = f"{base_where_clause} AND {plt_cn_where}"
                    else:
                        where_clause = plt_cn_where
                    return self._reader.read_table(
                        table_name,
                        columns=columns,
                        where=where_clause,
                        lazy=True,
                    )

                batch_result = batch_query_by_values(valid_plot_cns, query_batch)
                # batch_query_by_values returns DataFrame | LazyFrame, but
                # query_batch always returns LazyFrame so the result is LazyFrame
                result: pl.LazyFrame = (
                    batch_result
                    if isinstance(batch_result, pl.LazyFrame)
                    else batch_result.lazy()
                )

                # Join polygon attributes for PLOT table if available
                if table_name == "PLOT" and self._polygon_attributes is not None:
                    result = result.join(
                        self._polygon_attributes.lazy(),
                        on="CN",
                        how="left",
                    )

                # Apply spatial filter if set (clip_by_polygon)
                result = self._apply_spatial_filter(result, table_name)

                self.tables[table_name] = result
                return self.tables[table_name]

        # Default path - no EVALID filtering or table has no PLT_CN column
        df = self._reader.read_table(
            table_name,
            columns=columns,
            where=base_where_clause,
            lazy=True,
        )

        # Join polygon attributes for PLOT table if available
        if table_name == "PLOT" and self._polygon_attributes is not None:
            df = df.join(
                self._polygon_attributes.lazy(),
                on="CN",
                how="left",
            )

        # Apply spatial filter if set (clip_by_polygon)
        df = self._apply_spatial_filter(df, table_name)

        self.tables[table_name] = df
        return self.tables[table_name]

    def find_evalid(
        self,
        most_recent: bool = True,
        state: int | list[int] | None = None,
        year: int | list[int] | None = None,
        eval_type: str | None = None,
    ) -> list[int]:
        """
        Find EVALID values matching criteria.

        Identify evaluation IDs for filtering FIA data based on specific criteria.

        Parameters
        ----------
        most_recent : bool, default True
            If True, return only most recent evaluations per state.
        state : int or list of int, optional
            State FIPS code(s) to filter by.
        year : int or list of int, optional
            End inventory year(s) to filter by.
        eval_type : str, optional
            Evaluation type token. One of 'ALL', 'VOL', 'GRM', 'GROW', 'MORT',
            'REMV', 'CHNG', 'DWM', 'REGEN', 'INV', 'CURR', or a raw EVAL_TYP
            code (e.g. 'EXPVOL'). 'GRM' is an alias for the growth/removal/
            mortality family. Unknown tokens raise ValueError.

        Returns
        -------
        list of int
            EVALID values matching the specified criteria.
        """
        # Load required tables if not already loaded
        try:
            if "POP_EVAL" not in self.tables:
                self.load_table("POP_EVAL")
            if "POP_EVAL_TYP" not in self.tables:
                self.load_table("POP_EVAL_TYP")

            # Get the data
            pop_eval = self.tables["POP_EVAL"].collect()
            pop_eval_typ = self.tables["POP_EVAL_TYP"].collect()

            # Check if EVALID exists in POP_EVAL
            if "EVALID" not in pop_eval.columns:
                raise ValueError(
                    f"EVALID column not found in POP_EVAL table. Available columns: {pop_eval.columns}"
                )

            # Join on CN = EVAL_CN
            df = pop_eval.join(
                pop_eval_typ, left_on="CN", right_on="EVAL_CN", how="left"
            )
        except Exception as e:
            # Log the error and raise a more specific exception
            logger.debug(f"Failed to load evaluation tables: {e}")
            raise DatabaseError(
                f"Could not load evaluation tables (POP_EVAL, POP_EVAL_TYP): {e}. "
                "Ensure the database contains FIA population tables."
            )

        # Apply filters
        if state is not None:
            if isinstance(state, int):
                state = [state]
            df = df.filter(pl.col("STATECD").is_in(state))

        if year is not None:
            if isinstance(year, int):
                year = [year]
            df = df.filter(pl.col("END_INVYR").is_in(year))

        if eval_type is not None:
            # Resolve the token to its EVAL_TYP code(s). "GRM" expands to the
            # EXPGROW/EXPMORT/EXPREMV family (which share one EVALID per state),
            # and unknown tokens raise a helpful ValueError. See issue #102.
            eval_typ_codes = resolve_eval_typ_codes(eval_type)
            df = df.filter(pl.col("EVAL_TYP").is_in(eval_typ_codes))

        if most_recent:
            # Sort by END_INVYR from POP_EVAL to find the most recent evaluation.
            # END_INVYR is an unambiguous 4-digit year, unlike EVALID which encodes
            # the year as 2 digits with variable-width state codes (single-digit
            # FIPS codes like AL=1 produce 5-digit EVALIDs that break positional parsing).

            # Special handling for Texas (STATECD=48)
            # Texas has separate East/West evaluations, but we want the full state
            # Prefer evaluations with "Texas" (not "Texas(EAST)" or "Texas(West)")
            df_texas = df.filter(pl.col("STATECD") == 48)
            df_other = df.filter(pl.col("STATECD") != 48)

            if not df_texas.is_empty():
                # For Texas, prefer full state evaluations over regional ones
                # Check LOCATION_NM to identify full state vs regional
                if "LOCATION_NM" in df_texas.columns:
                    # Mark full state evaluations (just "Texas" without parentheses)
                    df_texas = df_texas.with_columns(
                        pl.when(pl.col("LOCATION_NM") == "Texas")
                        .then(1)
                        .otherwise(0)
                        .alias("IS_FULL_STATE")
                    )
                    df_texas = (
                        df_texas.sort(
                            ["EVAL_TYP", "IS_FULL_STATE", "END_INVYR", "EVALID"],
                            descending=[False, True, True, True],
                            # A NULL END_INVYR marks an old periodic eval (no
                            # 4-digit end year recorded). nulls_last keeps it
                            # from outranking a real annual eval under
                            # descending sort; see issue #130.
                            nulls_last=True,
                        )
                        .group_by(["STATECD", "EVAL_TYP"])
                        .first()
                        .drop(["IS_FULL_STATE"])
                    )
                else:
                    df_texas = (
                        df_texas.sort(
                            ["STATECD", "EVAL_TYP", "END_INVYR", "EVALID"],
                            descending=[False, False, True, True],
                            nulls_last=True,
                        )
                        .group_by(["STATECD", "EVAL_TYP"])
                        .first()
                    )

            if not df_other.is_empty():
                df_other = (
                    df_other.sort(
                        ["STATECD", "EVAL_TYP", "END_INVYR", "EVALID"],
                        descending=[False, False, True, True],
                        nulls_last=True,
                    )
                    .group_by(["STATECD", "EVAL_TYP"])
                    .first()
                )

            # Combine Texas and other states
            df_list = []
            if not df_texas.is_empty():
                df_list.append(df_texas)
            if not df_other.is_empty():
                df_list.append(df_other)

            if df_list:
                df = pl.concat(df_list)

        # Extract unique EVALIDs
        evalids = df.select("EVALID").unique().sort("EVALID")["EVALID"].to_list()

        return evalids

    def clip_by_evalid(self, evalid: int | list[int]) -> FIA:
        """
        Filter FIA data by EVALID (evaluation ID).

        This is the core filtering method that ensures statistically valid
        plot groupings by evaluation.

        Parameters
        ----------
        evalid : int or list of int
            Single EVALID or list of EVALIDs to filter by.

        Returns
        -------
        FIA
            Self for method chaining.
        """
        # Normalize to a list and coerce to int. The type contract is
        # int | list[int]; coercing here enforces it and neutralizes any
        # untrusted value before it reaches the f-string IN (...) clause.
        if not isinstance(evalid, (list, tuple)):
            evalid = [evalid]
        try:
            evalid = [int(e) for e in evalid]
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"clip_by_evalid expects an int or list of ints; "
                f"got an invalid EVALID value ({exc})"
            ) from exc

        self.evalid = evalid
        # Clear plot CN caches when EVALID changes
        self._valid_plot_cns = None
        self._spatial_plot_cns = None
        # Clear loaded tables to ensure they use the new filter
        self.tables.clear()
        return self

    def clip_by_state(
        self,
        state: int | list[int],
        most_recent: bool = True,
        eval_type: str | None = "ALL",
    ) -> FIA:
        """
        Filter FIA data by state code(s).

        This method efficiently filters data at the database level by:
        1. Setting a state filter for direct table queries
        2. Finding appropriate EVALIDs for the state(s)
        3. Combining both filters for optimal performance

        Parameters
        ----------
        state : int or list of int
            Single state FIPS code or list of codes.
        most_recent : bool, default True
            If True, use only most recent evaluations.
        eval_type : str, optional, default 'ALL'
            Evaluation type to use. Default 'ALL' for EXPALL which is
            appropriate for area estimation. Use None to get all types.

        Returns
        -------
        FIA
            Self for method chaining.
        """
        # Normalize to a list and coerce to int. The type contract is
        # int | list[int]; coercing here enforces it and neutralizes any
        # untrusted value before it reaches the f-string IN (...) clause.
        if not isinstance(state, (list, tuple)):
            state = [state]
        try:
            state = [int(s) for s in state]
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"clip_by_state expects an int or list of ints; "
                f"got an invalid state code ({exc})"
            ) from exc

        self.state_filter = state

        # Find EVALIDs for proper statistical grouping
        if eval_type is not None:
            # Get specific evaluation type (e.g., "ALL" for EXPALL)
            evalids = self.find_evalid(
                state=state, most_recent=most_recent, eval_type=eval_type
            )
            if evalids:
                # Use only the first EVALID to ensure single evaluation
                self.clip_by_evalid([evalids[0]] if len(evalids) > 1 else evalids)
        else:
            # Get all evaluation types (old behavior - can cause overcounting)
            evalids = self.find_evalid(state=state, most_recent=most_recent)
            if evalids:
                self.clip_by_evalid(evalids)

        return self

    def clip_most_recent(self, eval_type: str = "VOL") -> FIA:
        """
        Filter to most recent evaluation of specified type.

        Parameters
        ----------
        eval_type : str, default 'VOL'
            Evaluation type token. 'VOL' for volume/biomass/TPA/area;
            'GRM' for growth, removals, and mortality together (or the
            component-specific 'GROW', 'MORT', 'REMV'); 'CHNG' for change.
            See find_evalid for the full list of accepted tokens.

        Returns
        -------
        FIA
            Self for method chaining.
        """
        self.most_recent = True
        # Include state filter if it exists
        state_filter = getattr(self, "state_filter", None)
        evalids = self.find_evalid(
            most_recent=True,
            eval_type=eval_type,
            state=state_filter,  # Pass state filter to find_evalid
        )

        if not evalids:
            raise NoEVALIDError(
                operation=f"clip_most_recent(eval_type='{eval_type}')",
                suggestion=f"No evaluations found for type '{eval_type}'. "
                "Check that the database contains evaluation data for this type, "
                "or use find_evalid() to see available evaluations.",
            )

        # When most_recent is True, we get one EVALID per state
        # This is correct - we want the most recent evaluation for EACH state
        return self.clip_by_evalid(evalids)

    def clip_by_polygon(
        self,
        polygon: str | Path,
        predicate: str = "intersects",
    ) -> FIA:
        """
        Filter FIA plots to those within or intersecting a polygon boundary.

        Uses DuckDB spatial extension for efficient point-in-polygon filtering.
        Supports Shapefiles, GeoJSON, GeoPackage, and GeoParquet formats.

        Parameters
        ----------
        polygon : str or Path
            Path to spatial file containing polygon(s). Supported formats:
            - Shapefile (.shp)
            - GeoJSON (.geojson, .json)
            - GeoPackage (.gpkg)
            - GeoParquet (.parquet with geometry)
            - Any format supported by GDAL/OGR
        predicate : str, default 'intersects'
            Spatial predicate for filtering:
            - 'intersects': Plots that intersect the polygon (recommended)
            - 'within': Plots completely within the polygon

        Returns
        -------
        FIA
            Self for method chaining.

        Raises
        ------
        SpatialFileError
            If the polygon file cannot be read or does not exist.
        SpatialExtensionError
            If the DuckDB spatial extension cannot be loaded.
        NoSpatialFilterError
            If no plots fall within the polygon boundary.

        Notes
        -----
        - FIA plot coordinates (LAT/LON) are in EPSG:4326 (WGS84)
        - The polygon file should use EPSG:4326 or will be transformed automatically
        - Public FIA coordinates are fuzzed up to 1 mile for privacy, so precision
          below ~1 mile is not meaningful
        - This filter combines with state and EVALID filters

        Examples
        --------
        >>> with FIA("southeast.duckdb") as db:
        ...     db.clip_by_state(37)  # North Carolina
        ...     db.clip_by_polygon("my_region.geojson")
        ...     result = db.tpa()

        >>> # Using a shapefile
        >>> with FIA("data.duckdb") as db:
        ...     db.clip_by_polygon("counties.shp")
        ...     result = db.area()
        """
        # Validate inputs
        polygon_path = Path(polygon)
        if not polygon_path.exists():
            raise SpatialFileError(
                str(polygon),
                reason="File not found",
                supported_formats=[".shp", ".geojson", ".json", ".gpkg", ".parquet"],
            )

        # Ensure we're using DuckDB backend (spatial requires DuckDB)
        if not self._reader.supports_spatial():
            raise SpatialExtensionError(
                "Spatial operations require DuckDB backend. "
                "SQLite does not support spatial queries."
            )

        # Store polygon path for reference
        self._polygon_path = str(polygon_path)

        # Sanitize the path for safe SQL interpolation (prevents SQL injection)
        safe_path = sanitize_sql_path(polygon_path)

        # Build the spatial query
        # Note: FIA stores coordinates as LAT, LON but we need to create POINT(LON, LAT)
        # because ST_Point expects (x, y) = (longitude, latitude)
        predicate_fn = "ST_Intersects" if predicate == "intersects" else "ST_Within"

        # Query to find plot CNs within the polygon
        # Using ST_Read to load the polygon file and ST_Point to create points from LAT/LON
        query = f"""
            WITH boundary AS (
                SELECT ST_Union_Agg(geom) as geom
                FROM ST_Read('{safe_path}')
            )
            SELECT CAST(p.CN AS VARCHAR) as CN
            FROM PLOT p, boundary b
            WHERE {predicate_fn}(
                ST_Point(p.LON, p.LAT),
                b.geom
            )
        """

        # Add state filter if present
        if self.state_filter:
            state_list = ", ".join(str(s) for s in self.state_filter)
            query = f"""
                WITH boundary AS (
                    SELECT ST_Union_Agg(geom) as geom
                    FROM ST_Read('{safe_path}')
                )
                SELECT CAST(p.CN AS VARCHAR) as CN
                FROM PLOT p, boundary b
                WHERE p.STATECD IN ({state_list})
                AND {predicate_fn}(
                    ST_Point(p.LON, p.LAT),
                    b.geom
                )
            """

        try:
            # Execute spatial query
            result = self._reader.execute_spatial_query(query)  # type: ignore[attr-defined]

            if result.is_empty():
                raise NoSpatialFilterError(str(polygon_path))

            # Store filtered plot CNs
            self._spatial_plot_cns = result["CN"].to_list()
            logger.info(
                f"Spatial filter applied: {len(self._spatial_plot_cns)} plots "
                f"within polygon from '{polygon_path}'"
            )

        except NoSpatialFilterError:
            raise
        except SpatialExtensionError:
            raise
        except Exception as e:
            error_msg = str(e)
            if "ST_Read" in error_msg or "GDAL" in error_msg:
                raise SpatialFileError(
                    str(polygon_path),
                    reason=f"Could not read spatial data: {error_msg}",
                    supported_formats=[
                        ".shp",
                        ".geojson",
                        ".json",
                        ".gpkg",
                        ".parquet",
                    ],
                )
            raise

        # Clear loaded tables to ensure they use the new filter
        self.tables.clear()
        return self

    def _get_spatial_plot_cns(self) -> list[str] | None:
        """
        Get plot CNs that match the spatial filter.

        Returns
        -------
        list of str or None
            List of plot CNs within the spatial boundary, or None if no
            spatial filter is set.
        """
        return self._spatial_plot_cns

    def intersect_polygons(
        self,
        polygon: str | Path,
        attributes: list[str],
    ) -> FIA:
        """
        Perform spatial join between plots and polygons, adding polygon
        attributes to plots for use in grp_by.

        This method joins polygon attributes to FIA plots based on spatial
        intersection. The resulting attributes can be used as grouping
        variables in estimator functions.

        Parameters
        ----------
        polygon : str or Path
            Path to spatial file containing polygon(s). Supported formats:
            - Shapefile (.shp)
            - GeoJSON (.geojson, .json)
            - GeoPackage (.gpkg)
            - GeoParquet (.parquet with geometry)
            - Any format supported by GDAL/OGR
        attributes : list of str
            Polygon attribute columns to add to plots. These columns must
            exist in the polygon file and will be available for grp_by.

        Returns
        -------
        FIA
            Self for method chaining.

        Raises
        ------
        SpatialFileError
            If the polygon file cannot be read or does not exist.
        SpatialExtensionError
            If the DuckDB spatial extension cannot be loaded.
        ValueError
            If requested attributes don't exist in the polygon file.

        Notes
        -----
        - Plots that don't intersect any polygon will have NULL values
        - If a plot intersects multiple polygons, the first match is used
        - Attributes are available immediately for grp_by in estimators
        - This method is independent of clip_by_polygon (can use both)

        Examples
        --------
        >>> with FIA("southeast.duckdb") as db:
        ...     db.clip_by_state(37)  # North Carolina
        ...     db.intersect_polygons("counties.shp", attributes=["NAME", "FIPS"])
        ...     # Group TPA estimates by county
        ...     result = tpa(db, grp_by=["NAME"])

        >>> # Use multiple attributes for grouping
        >>> with FIA("data.duckdb") as db:
        ...     db.intersect_polygons("regions.geojson", ["REGION", "DISTRICT"])
        ...     result = area(db, grp_by=["REGION", "DISTRICT"])
        """
        # Validate inputs
        polygon_path = Path(polygon)
        if not polygon_path.exists():
            raise SpatialFileError(
                str(polygon),
                reason="File not found",
                supported_formats=[".shp", ".geojson", ".json", ".gpkg", ".parquet"],
            )

        if not attributes:
            raise ValueError(
                "attributes parameter must contain at least one column name"
            )

        # Ensure we're using DuckDB backend (spatial requires DuckDB)
        if not self._reader.supports_spatial():
            raise SpatialExtensionError(
                "Spatial operations require DuckDB backend. "
                "SQLite does not support spatial queries."
            )

        # Sanitize the path for safe SQL interpolation (prevents SQL injection)
        safe_path = sanitize_sql_path(polygon_path)

        # First, check what columns exist in the polygon file
        try:
            check_query = f"SELECT * FROM ST_Read('{safe_path}') LIMIT 0"
            schema_result = self._reader.execute_spatial_query(check_query)
            available_cols = schema_result.columns
        except Exception as e:
            raise SpatialFileError(
                str(polygon_path),
                reason=f"Could not read spatial data: {e}",
                supported_formats=[".shp", ".geojson", ".json", ".gpkg", ".parquet"],
            )

        # Validate requested attributes exist
        missing_attrs = [attr for attr in attributes if attr not in available_cols]
        if missing_attrs:
            raise ValueError(
                f"Attributes not found in polygon file: {missing_attrs}. "
                f"Available columns: {[c for c in available_cols if c != 'geom']}"
            )

        # Build attribute selection for SQL
        attr_select = ", ".join(f"poly.{attr}" for attr in attributes)

        # Build the spatial join query
        # Use DISTINCT ON equivalent to get first match for each plot
        # When a plot intersects multiple polygons, select the smallest one
        # (smallest area is typically the most specific, e.g., city vs. state)
        query = f"""
            WITH ranked AS (
                SELECT
                    CAST(p.CN AS VARCHAR) as CN,
                    {attr_select},
                    ROW_NUMBER() OVER (PARTITION BY p.CN ORDER BY ST_Area(poly.geom) ASC) as rn
                FROM PLOT p
                JOIN ST_Read('{safe_path}') poly
                ON ST_Intersects(ST_Point(p.LON, p.LAT), poly.geom)
        """

        # Add state filter if present
        if self.state_filter:
            state_list = ", ".join(str(s) for s in self.state_filter)
            query += f"        WHERE p.STATECD IN ({state_list})\n"

        query += (
            """
            )
            SELECT CN, """
            + ", ".join(attributes)
            + """
            FROM ranked
            WHERE rn = 1
        """
        )

        try:
            # Execute spatial join query
            result = self._reader.execute_spatial_query(query)

            # Store polygon attributes
            self._polygon_attributes = result
            n_matched = len(result)

            logger.info(
                f"Intersect polygons: {n_matched} plots matched with attributes "
                f"{attributes} from '{polygon_path}'"
            )

            if n_matched == 0:
                warnings.warn(
                    f"No plots intersected with polygons from '{polygon_path}'. "
                    "All polygon attribute values will be NULL.",
                    UserWarning,
                )

        except SpatialExtensionError:
            raise
        except Exception as e:
            error_msg = str(e)
            if "ST_Read" in error_msg or "GDAL" in error_msg:
                raise SpatialFileError(
                    str(polygon_path),
                    reason=f"Could not read spatial data: {error_msg}",
                    supported_formats=[
                        ".shp",
                        ".geojson",
                        ".json",
                        ".gpkg",
                        ".parquet",
                    ],
                )
            raise

        # Clear loaded tables to ensure they include polygon attributes
        self.tables.clear()
        return self

    def get_plots(self, columns: list[str] | None = None) -> pl.DataFrame:
        """
        Get PLOT table filtered by current EVALID, state, and spatial settings.

        Parameters
        ----------
        columns : list of str, optional
            Columns to return. Returns all columns if None.

        Returns
        -------
        pl.DataFrame
            Filtered PLOT dataframe.
        """
        # Load PLOT table if needed (with state filter applied)
        if "PLOT" not in self.tables:
            self.load_table("PLOT")

        # If we have EVALID filter, we need to join with assignments
        if self.evalid:
            # Load assignment table with EVALID filter directly
            evalid_str = ", ".join(str(e) for e in self.evalid)
            ppsa = self._reader.read_table(
                "POP_PLOT_STRATUM_ASSGN",
                columns=["PLT_CN", "STRATUM_CN", "EVALID"],
                where=f"EVALID IN ({evalid_str})",
                lazy=True,
            )

            # Filter plots to those in the evaluation
            plots = self.tables["PLOT"].join(
                ppsa.select(["PLT_CN", "EVALID"]).unique(),
                left_on="CN",
                right_on="PLT_CN",
                how="inner",
            )
        else:
            plots = self.tables["PLOT"]

        # Apply spatial filter if set
        if self._spatial_plot_cns is not None:
            plots = plots.filter(pl.col("CN").is_in(self._spatial_plot_cns))

        # Select columns if specified
        if columns:
            plots = plots.select(columns)

        # Materialize results
        plots_df = plots.collect()

        # Ensure PLT_CN is always available for downstream joins
        if "PLT_CN" not in plots_df.columns and "CN" in plots_df.columns:
            plots_df = plots_df.with_columns(pl.col("CN").alias("PLT_CN"))

        return plots_df

    def get_trees(self, columns: list[str] | None = None) -> pl.DataFrame:
        """
        Get TREE table filtered by current EVALID and state settings.

        Parameters
        ----------
        columns : list of str, optional
            Columns to return. Returns all columns if None.

        Returns
        -------
        pl.DataFrame
            Filtered TREE dataframe.
        """
        # Load TREE table if needed (with state filter applied)
        if "TREE" not in self.tables:
            self.load_table("TREE")

        # Filter by EVALID if set
        evalid_plot_cns = self._get_evalid_filtered_plot_cns()
        if evalid_plot_cns is not None:
            trees = self.tables["TREE"].join(
                evalid_plot_cns.select("CN"),
                left_on="PLT_CN",
                right_on="CN",
                how="inner",
            )
        else:
            trees = self.tables["TREE"]

        # Select columns if specified
        if columns:
            trees = trees.select(columns)

        return trees.collect()

    def get_conditions(self, columns: list[str] | None = None) -> pl.DataFrame:
        """
        Get COND table filtered by current EVALID and state settings.

        Parameters
        ----------
        columns : list of str, optional
            Columns to return. Returns all columns if None.

        Returns
        -------
        pl.DataFrame
            Filtered COND dataframe.
        """
        # Load COND table if needed (with state filter applied)
        if "COND" not in self.tables:
            self.load_table("COND")

        # Filter by EVALID if set
        evalid_plot_cns = self._get_evalid_filtered_plot_cns()
        if evalid_plot_cns is not None:
            conds = self.tables["COND"].join(
                evalid_plot_cns.select("CN"),
                left_on="PLT_CN",
                right_on="CN",
                how="inner",
            )
        else:
            conds = self.tables["COND"]

        # Select columns if specified
        if columns:
            conds = conds.select(columns)

        return conds.collect()

    def prepare_estimation_data(
        self, include_trees: bool = True
    ) -> dict[str, pl.DataFrame]:
        """
        Prepare standard set of tables for estimation functions.

        This method loads and filters the core tables needed for most
        FIA estimation procedures, properly filtered by EVALID.

        Parameters
        ----------
        include_trees : bool, default True
            Whether to include the TREE table. Set to False for area
            estimation which doesn't need tree data (saves significant
            memory on constrained environments).

        Returns
        -------
        dict[str, pl.DataFrame]
            Dictionary with filtered dataframes for estimation containing:
            'plot', 'tree', 'cond', 'pop_plot_stratum_assgn',
            'pop_stratum', 'pop_estn_unit'.
            If include_trees=False, 'tree' will be an empty DataFrame.
        """
        # Ensure we have an EVALID filter
        if not self.evalid and not self.most_recent:
            warnings.warn("No EVALID filter set. Using most recent volume evaluation.")
            self.clip_most_recent(eval_type="VOL")

        # Load population tables
        if "POP_STRATUM" not in self.tables:
            self.load_table("POP_STRATUM")
        if "POP_PLOT_STRATUM_ASSGN" not in self.tables:
            self.load_table("POP_PLOT_STRATUM_ASSGN")
        if "POP_ESTN_UNIT" not in self.tables:
            self.load_table("POP_ESTN_UNIT")

        # Get filtered core tables
        plots = self.get_plots()
        # Only load TREE table if needed (volume, biomass, TPA, mortality, etc.)
        # Area estimation doesn't need tree data - skip to save memory
        trees = self.get_trees() if include_trees else pl.DataFrame()
        conds = self.get_conditions()

        # Get stratum assignments for filtered plots
        plot_cns = plots["CN"].to_list()
        if self.evalid is None:
            raise NoEVALIDError(
                operation="get_estimation_data",
                suggestion="Use clip_by_evalid() or clip_most_recent() before calling estimation functions.",
            )
        ppsa = (
            self.tables["POP_PLOT_STRATUM_ASSGN"]
            .filter(pl.col("PLT_CN").is_in(plot_cns))
            .filter(pl.col("EVALID").is_in(self.evalid))
            .collect()
        )

        # Get strata for these assignments
        stratum_cns = ppsa["STRATUM_CN"].unique().to_list()
        pop_stratum = (
            self.tables["POP_STRATUM"].filter(pl.col("CN").is_in(stratum_cns)).collect()
        )

        # Get estimation units
        estn_unit_cns = pop_stratum["ESTN_UNIT_CN"].unique().to_list()
        pop_estn_unit = (
            self.tables["POP_ESTN_UNIT"]
            .filter(pl.col("CN").is_in(estn_unit_cns))
            .collect()
        )

        return {
            "plot": plots,
            "tree": trees,
            "cond": conds,
            "pop_plot_stratum_assgn": ppsa,
            "pop_stratum": pop_stratum,
            "pop_estn_unit": pop_estn_unit,
        }

    def tpa(self, **kwargs) -> pl.DataFrame:
        """
        Estimate trees per acre.

        See tpa() function for full parameter documentation.
        """
        from pyfia.estimation import tpa

        result: pl.DataFrame = tpa(self, **kwargs)
        return result

    def biomass(self, **kwargs) -> pl.DataFrame:
        """
        Estimate biomass.

        See biomass() function for full parameter documentation.
        """
        from pyfia.estimation import biomass

        result: pl.DataFrame = biomass(self, **kwargs)
        return result

    def volume(self, **kwargs) -> pl.DataFrame:
        """
        Estimate volume.

        See volume() function for full parameter documentation.
        """
        from pyfia.estimation import volume

        result: pl.DataFrame = volume(self, **kwargs)
        return result

    def mortality(self, **kwargs) -> pl.DataFrame:
        """
        Estimate mortality.

        See mortality() function for full parameter documentation.
        """
        from pyfia.estimation import mortality

        return mortality(self, **kwargs)

    def area(self, **kwargs) -> pl.DataFrame:
        """
        Estimate forest area.

        See area() function for full parameter documentation.
        """
        from pyfia.estimation import area

        return area(self, **kwargs)

    def growth(self, **kwargs) -> pl.DataFrame:
        """
        Estimate annual growth.

        See growth() function for full parameter documentation.
        """
        from pyfia.estimation import growth

        return growth(self, **kwargs)

    def removals(self, **kwargs) -> pl.DataFrame:
        """
        Estimate annual removals/harvest.

        See removals() function for full parameter documentation.
        """
        from pyfia.estimation import removals

        return removals(self, **kwargs)

    def carbon_flux(self, **kwargs) -> pl.DataFrame:
        """
        Estimate annual net carbon flux.

        Calculates net carbon sequestration as net growth less removals:
            Net Carbon Flux = Growth_carbon - Removals_carbon

        Growth is net growth, which already deducts mortality, so mortality
        is not subtracted again.

        Positive values indicate net carbon sequestration (carbon sink).
        Negative values indicate net carbon emission (carbon source).

        See carbon_flux() function for full parameter documentation.
        """
        from pyfia.estimation import carbon_flux

        return carbon_flux(self, **kwargs)

    def area_change(self, **kwargs) -> pl.DataFrame:
        """
        Estimate area change.

        See area_change() function for full parameter documentation.
        """
        from pyfia.estimation import area_change

        return area_change(self, **kwargs)


class MotherDuckFIA(FIA):
    """
    FIA database class for MotherDuck cloud-based access.

    This class provides the same interface as FIA but connects to MotherDuck
    instead of a local DuckDB file. MotherDuck is a serverless cloud data
    warehouse built on DuckDB.

    Attributes
    ----------
    database : str
        Name of the MotherDuck database (e.g., 'fia_ga')
    motherduck_token : str
        MotherDuck authentication token

    Examples
    --------
    >>> from pyfia import MotherDuckFIA
    >>> db = MotherDuckFIA("fia_ga", motherduck_token="your_token")
    >>> db.clip_most_recent()
    >>> result = db.area()

    >>> # Use with context manager
    >>> with MotherDuckFIA("fia_nc", motherduck_token="token") as db:
    ...     db.clip_most_recent()
    ...     print(db.area())
    """

    def __init__(self, database: str, motherduck_token: str | None = None):
        """
        Initialize MotherDuck FIA connection.

        Parameters
        ----------
        database : str
            Name of the MotherDuck database (e.g., 'fia_ga', 'fia_nc')
        motherduck_token : str | None
            MotherDuck authentication token. If not provided, uses
            MOTHERDUCK_TOKEN environment variable.
        """
        from .backends import MotherDuckBackend

        self.database = database
        self.motherduck_token = motherduck_token

        # Initialize attributes that FIA.__init__ would set
        self.tables: dict[str, pl.LazyFrame] = {}
        self.evalid: list[int] | None = None
        self.most_recent: bool = False
        self.state_filter: list[int] | None = None
        self._valid_plot_cns: list[str] | None = None
        self._spatial_plot_cns: list[str] | None = None
        self._polygon_path: str | None = None
        self._polygon_attributes: pl.DataFrame | None = None

        # Create MotherDuck backend directly
        self._backend = MotherDuckBackend(database, motherduck_token=motherduck_token)
        self._backend.connect()

        # Create a minimal reader-like wrapper for compatibility
        self._reader = _MotherDuckReaderWrapper(self._backend)  # type: ignore[assignment]

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, _exc_type, _exc_val, _exc_tb):
        """Context manager exit."""
        self.close()

    def close(self):
        """Close MotherDuck connection."""
        if hasattr(self, "_backend") and self._backend:
            self._backend.disconnect()

    def __del__(self):
        """Clean up MotherDuck connection."""
        try:
            if hasattr(self, "_backend") and self._backend:
                self._backend.disconnect()
        except (AttributeError, RuntimeError):
            # AttributeError: backend may not be fully initialized
            # RuntimeError: can occur during interpreter shutdown
            pass
        except Exception as e:
            logger.debug("Error during MotherDuckFIA cleanup: %s", e)


class _MotherDuckReaderWrapper:
    """
    Minimal wrapper to provide FIADataReader-like interface for MotherDuck.

    This wrapper allows MotherDuckFIA to use the same internal methods as FIA
    without requiring a full FIADataReader instance.
    """

    def __init__(self, backend: MotherDuckBackend) -> None:
        self._backend = backend

    def get_table_schema(self, table_name: str) -> dict[str, str]:
        """Get schema for a table from the MotherDuck database."""
        return self._backend.get_table_schema(table_name)

    def read_table(
        self,
        table_name: str,
        columns: list[str] | None = None,
        where: str | None = None,
        lazy: bool = True,
    ) -> pl.DataFrame | pl.LazyFrame:
        """Read a table from the MotherDuck database."""
        select_clause = self._backend.build_select_clause(table_name, columns)
        # Use qualified table name for reference tables (cross-database query)
        qualified_name = self._backend._get_qualified_table_name(table_name)
        query = f"SELECT {select_clause} FROM {qualified_name}"

        if where:
            query += f" WHERE {where}"

        df = self._backend.execute_query(query)

        if lazy:
            return df.lazy()
        return df

    def supports_spatial(self) -> bool:
        """
        Check if the backend supports spatial operations.

        Returns
        -------
        bool
            Always False for MotherDuck - spatial operations not supported.
        """
        return False
