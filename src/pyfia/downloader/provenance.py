"""
Provenance stamped into every database ``download()`` builds.

FIA DataMart can change FIADB data within a release without changing the
release label, and it publishes no checksums. A database built from DataMart
therefore records where each of its files came from: the URL, DataMart's
Last-Modified date, size and ETag, the file's SHA-256, and each archived
table's size and CRC-32. The record lives in the database as the table
``PYFIA_PROVENANCE``, one row per downloaded file, so it travels with the
file wherever it is copied.

References
----------
- FIA DataMart: https://apps.fs.usda.gov/fia/datamart/datamart.html
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

PROVENANCE_TABLE = "PYFIA_PROVENANCE"

_COLUMNS = (
    ("URL", "VARCHAR"),
    ("LAST_MODIFIED", "VARCHAR"),
    ("CONTENT_LENGTH", "BIGINT"),
    ("ETAG", "VARCHAR"),
    ("BYTES", "BIGINT"),
    ("SHA256", "VARCHAR"),
    ("MEMBERS", "VARCHAR"),
    ("MEMBERS_CRC32", "VARCHAR"),
    ("AFTER_LAST_MODIFIED", "VARCHAR"),
    ("AFTER_CONTENT_LENGTH", "BIGINT"),
    ("AFTER_ETAG", "VARCHAR"),
    ("UNCHANGED_DURING_DOWNLOAD", "BOOLEAN"),
    ("PYFIA_VERSION", "VARCHAR"),
    ("BUILT_UTC", "VARCHAR"),
    ("DOWNLOAD_CALL", "VARCHAR"),
)


def write_provenance(db_path: Path, archives: list[dict[str, Any]], call: str) -> None:
    """
    Write the ``PYFIA_PROVENANCE`` table into a built database.

    Parameters
    ----------
    db_path : Path
        The DuckDB database ``download()`` built.
    archives : list of dict
        The records :class:`~pyfia.downloader.client.DataMartClient` kept in
        ``archives``, one per downloaded file.
    call : str
        The ``download()`` call that built the database, as text.
    """
    import duckdb

    from pyfia import __version__

    built = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rows = []
    for a in archives:
        before = a.get("datamart_before") or {}
        after = a.get("datamart_after") or {}
        members = a.get("members")
        crcs = a.get("members_crc32")
        rows.append(
            (
                a["url"],
                before.get("last_modified"),
                before.get("content_length"),
                before.get("etag"),
                a.get("bytes"),
                a.get("sha256"),
                json.dumps(members, sort_keys=True) if members is not None else None,
                json.dumps(crcs, sort_keys=True) if crcs is not None else None,
                after.get("last_modified"),
                after.get("content_length"),
                after.get("etag"),
                a.get("unchanged_during_download"),
                __version__,
                built,
                call,
            )
        )
    columns = ", ".join(f'"{name}" {kind}' for name, kind in _COLUMNS)
    placeholders = ", ".join("?" for _ in _COLUMNS)
    with duckdb.connect(str(db_path)) as conn:
        conn.execute(f'DROP TABLE IF EXISTS "{PROVENANCE_TABLE}"')
        conn.execute(f'CREATE TABLE "{PROVENANCE_TABLE}" ({columns})')
        if rows:
            conn.executemany(
                f'INSERT INTO "{PROVENANCE_TABLE}" VALUES ({placeholders})', rows
            )
        conn.execute("CHECKPOINT")


def read_provenance(db_path: str | Path) -> list[dict[str, Any]] | None:
    """
    Read the download provenance stamped into a database.

    Parameters
    ----------
    db_path : str or Path
        A DuckDB database built by :func:`pyfia.download`.

    Returns
    -------
    list of dict or None
        One record per file the database was built from, in the shape
        :class:`~pyfia.downloader.client.DataMartClient` records them
        (``url``, ``datamart_before``, ``bytes``, ``sha256``, ``members``,
        ``members_crc32``, ``datamart_after``, ``unchanged_during_download``),
        plus ``pyfia_version``, ``built_utc`` and ``download_call``. None if
        the database has no ``PYFIA_PROVENANCE`` table (built before pyFIA
        stamped provenance, or not by ``download()``).

    Examples
    --------
    >>> from pyfia.downloader.provenance import read_provenance
    >>> for a in read_provenance("ri.duckdb"):
    ...     print(a["url"], a["datamart_before"]["last_modified"], a["sha256"])
    """
    import duckdb

    with duckdb.connect(str(db_path), read_only=True) as conn:
        exists = conn.execute(
            "SELECT count(*) FROM information_schema.tables WHERE table_name = ?",
            [PROVENANCE_TABLE],
        ).fetchone()
        if not exists or not exists[0]:
            return None
        cursor = conn.execute(f'SELECT * FROM "{PROVENANCE_TABLE}" ORDER BY rowid')
        names = [d[0] for d in cursor.description]
        rows = [dict(zip(names, r)) for r in cursor.fetchall()]

    records = []
    for r in rows:
        after = (
            None
            if r["AFTER_LAST_MODIFIED"] is None and r["AFTER_CONTENT_LENGTH"] is None
            else {
                "last_modified": r["AFTER_LAST_MODIFIED"],
                "content_length": r["AFTER_CONTENT_LENGTH"],
                "etag": r["AFTER_ETAG"],
            }
        )
        record: dict[str, Any] = {
            "url": r["URL"],
            "datamart_before": {
                "last_modified": r["LAST_MODIFIED"],
                "content_length": r["CONTENT_LENGTH"],
                "etag": r["ETAG"],
            },
            "bytes": r["BYTES"],
            "sha256": r["SHA256"],
        }
        if r["MEMBERS"] is not None:
            record["members"] = json.loads(r["MEMBERS"])
        if r["MEMBERS_CRC32"] is not None:
            record["members_crc32"] = json.loads(r["MEMBERS_CRC32"])
        record["datamart_after"] = after
        record["unchanged_during_download"] = r["UNCHANGED_DURING_DOWNLOAD"]
        record["pyfia_version"] = r["PYFIA_VERSION"]
        record["built_utc"] = r["BUILT_UTC"]
        record["download_call"] = r["DOWNLOAD_CALL"]
        records.append(record)
    return records
