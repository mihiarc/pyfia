"""FIA on a PostgreSQL URI.

CI has no PostgreSQL server, so the mirror is simulated: ``connect()`` is
patched to attach a DuckDB copy of the Alabama fixture as catalog ``fiadb``,
with lower-case table and column names in schema ``fia``. PostgreSQL folds
unquoted names to lower case, so a mirror whose tables were created without
quoting (``CREATE TABLE PLOT ...``) has them that way. Schema ``fia_upper``
holds the same tables created with quoted upper-case names.
"""

from __future__ import annotations

import duckdb
import polars as pl
import pytest

from pyfia import FIA, area, tpa
from pyfia.core.backends import PostgresBackend
from pyfia.core.exceptions import ConnectionError

URI = "postgresql://reader:s3cret@db.example.org:5432/fiadb"


@pytest.fixture(scope="module")
def mirror_path(fiadb_fixture_path, tmp_path_factory):
    """DuckDB file shaped like a PostgreSQL mirror of the fixture."""
    path = tmp_path_factory.mktemp("pg") / "mirror.duckdb"
    with duckdb.connect(str(path)) as con:
        con.execute(f"ATTACH '{fiadb_fixture_path}' AS src (READ_ONLY)")
        tables = [
            r[0]
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_catalog = 'src'"
            ).fetchall()
        ]
        # fia: lower-case names, as unquoted CREATE TABLE leaves them;
        # fia_upper: names created quoted, in upper case.
        for schema, case in (("fia", str.lower), ("fia_upper", str.upper)):
            con.execute(f"CREATE SCHEMA {schema}")
            for table in tables:
                cols = [r[0] for r in con.execute(f'DESCRIBE src."{table}"').fetchall()]
                select = ", ".join(
                    # numeric(12,6), as a mirror might store FIADB REAL columns
                    f'CAST("{c}" AS DECIMAL(12,6)) AS "{case(c)}"'
                    if c == "TPA_UNADJ"
                    else f'"{c}" AS "{case(c)}"'
                    for c in cols
                )
                con.execute(
                    f'CREATE TABLE {schema}."{case(table)}" '
                    f'AS SELECT {select} FROM src."{table}"'
                )
    return path


@pytest.fixture
def pg_mirror(mirror_path, monkeypatch):
    def connect(self):
        if self._connection is None:
            con = duckdb.connect(":memory:")
            con.execute(f"ATTACH '{mirror_path}' AS fiadb (READ_ONLY)")
            con.execute(f"USE fiadb.{self.schema}")
            self._connection = con

    monkeypatch.setattr(PostgresBackend, "connect", connect)


def _canonical(df: pl.DataFrame) -> pl.DataFrame:
    """Drop the jittery uncertainty columns, round floats to 8 significant figures."""
    df = df.drop([c for c in df.columns if c.endswith(("_SE", "_VARIANCE", "_CV"))])
    return df.with_columns(pl.selectors.float().round_sig_figs(8))


@pytest.mark.parametrize("scheme", ["postgresql", "postgres"])
def test_estimates_match_duckdb(pg_mirror, fiadb_fixture, scheme):
    with FIA(URI.replace("postgresql", scheme, 1), schema="fia") as pg:
        pg.clip_most_recent(eval_type="VOL")
        fiadb_fixture.clip_most_recent(eval_type="VOL")
        for estimator in (area, tpa):
            assert _canonical(estimator(pg)).equals(
                _canonical(estimator(fiadb_fixture))
            )


@pytest.mark.parametrize("schema", ["fia", "fia_upper"])
def test_tables_load_with_fiadb_names_and_types(pg_mirror, fiadb_fixture, schema):
    with FIA(URI, schema=schema) as pg:
        pg.load_table("TREE", columns=["CN", "PLT_CN", "TPA_UNADJ"])
        fiadb_fixture.load_table("TREE", columns=["CN", "PLT_CN", "TPA_UNADJ"])
        assert pg.tables["TREE"].collect_schema() == {
            "CN": pl.Utf8,
            "PLT_CN": pl.Utf8,
            "TPA_UNADJ": pl.Float64,
        }
        assert pg.tables["TREE"].collect_schema() == (
            fiadb_fixture.tables["TREE"].collect_schema()
        )


def test_provenance(pg_mirror):
    with FIA(URI + "?sslmode=require", schema="fia") as pg:
        stamp = pg.provenance()
    # The password and query string are scrubbed from the reported URI
    assert stamp["database"] == "postgresql://reader@db.example.org:5432/fiadb"
    # REF_FIADB_VERSION was read through the mirror (provenance() hides errors)
    assert stamp["fiadb_version"] == "FIADB_1.9.4.00"


@pytest.mark.network  # INSTALL postgres downloads the extension on first use
def test_connection_error_omits_password():
    with pytest.raises(ConnectionError) as exc:
        FIA("postgresql://reader:s3cret@127.0.0.1:1/fiadb")
    assert "s3cret" not in str(exc.value)
