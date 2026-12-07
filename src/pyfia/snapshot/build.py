"""
Build a dated FIADB snapshot: one DuckDB per state and a manifest.

A snapshot is an immutable folder ``<root>/<release>/<download date>/``
holding ``<ST>.duckdb`` for each state and ``manifest.json``, which records
where every file came from. Storing or uploading the folder is left to the
user.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import platform
import shutil
import stat
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyfia.downloader.client import DATAMART_CSV_BASE
from pyfia.downloader.tables import validate_state_code
from pyfia.snapshot.datamart import RELEASE_URL, _get, new_session, parse_release

logger = logging.getLogger(__name__)

MANIFEST = "manifest.json"
PARTIAL_MANIFEST = "manifest.partial.json"
DOWNLOAD_CALL = "pyfia.download(state, common=False, force=True, use_cache=False)"


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _read_only(path: Path) -> None:
    mode = path.stat().st_mode
    path.chmod(mode & ~(stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH))


def _build_state(state: str, folder: Path) -> dict[str, Any]:
    """Download one state into ``folder`` and describe what was built."""
    import duckdb

    import pyfia
    from pyfia.downloader import download
    from pyfia.downloader.provenance import read_provenance

    staging = folder / ".staging" / state.lower()
    staging.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    produced = Path(
        download(
            state,
            dir=staging,
            common=False,
            force=True,
            show_progress=False,
            use_cache=False,
        )
    )
    final = folder / f"{state}.duckdb"
    if final.exists():
        final.chmod(final.stat().st_mode | stat.S_IWUSR)
        final.unlink()
    shutil.move(str(produced), str(final))
    shutil.rmtree(staging, ignore_errors=True)

    archives = []
    built = None
    for a in read_provenance(final) or []:
        a = dict(a)
        built = a.pop("built_utc", None)
        a.pop("pyfia_version", None)
        a.pop("download_call", None)
        archives.append(a)

    with duckdb.connect(str(final), read_only=True) as con:
        tables = [
            r[0]
            for r in con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main' AND table_name <> 'PYFIA_PROVENANCE' "
                "ORDER BY 1"
            ).fetchall()
        ]
        rows = {
            t: con.execute(f'SELECT count(*) FROM "{t}"').fetchone()[0]  # type: ignore[index]
            for t in tables
        }
        ver = con.execute(
            "SELECT VERSION, CREATED_DATE FROM REF_FIADB_VERSION "
            "ORDER BY CREATED_DATE DESC LIMIT 1"
        ).fetchone()
        grp = None
        if "DATAMART_MOST_RECENT_INV" in tables:
            r = con.execute(
                "SELECT EVAL_GRPS FROM DATAMART_MOST_RECENT_INV WHERE STATEAB = ?",
                [state],
            ).fetchone()
            grp = str(r[0]) if r and r[0] is not None else None
    _read_only(final)
    return {
        "state": state,
        "file": final.name,
        "bytes": final.stat().st_size,
        "sha256": _sha256(final),
        "fiadb_version": ver[0] if ver else None,
        "fiadb_version_created": str(ver[1]) if ver else None,
        "most_recent_eval_grp": grp,
        "archives": archives,
        "table_rows": rows,
        "pyfia_version": pyfia.__version__,
        "built_utc": built or datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "build_seconds": round(time.time() - t0),
    }


def build(
    states: list[str],
    root: str | Path,
    max_workers: int = 2,
    release: str | None = None,
) -> Path:
    """
    Build a dated FIADB snapshot from FIA DataMart.

    Each state is downloaded with ``pyfia.download(state, common=False)``
    into ``<root>/<release>/<today, UTC>/<ST>.duckdb``, and ``manifest.json``
    records, for each state, the DataMart archives it came from (URL,
    Last-Modified date, size, ETag, SHA-256, and each table's size and
    CRC-32), the database's SHA-256 and row counts, its FIADB release and
    most recent evaluation group, and the pyFIA version that built it.

    A snapshot is immutable: the databases and the manifest are made
    read-only, and building into a folder that has a manifest fails. If a
    state fails, the states that built are kept with ``manifest.partial.json``
    and the error is raised; building again the same day reuses them.

    Parameters
    ----------
    states : list of str
        State abbreviations.
    root : str or Path
        Folder that holds snapshots, one subfolder per FIADB release.
    max_workers : int, default 2
        States built at once. Each holds its CSVs in a temporary folder
        while it builds, which for a large state is several gigabytes.
    release : str, optional
        The FIADB release DataMart serves. Read from DataMart's
        ``REF_FIADB_VERSION.csv`` when not given.

    Returns
    -------
    Path
        The snapshot folder.

    Raises
    ------
    FileExistsError
        If the folder already holds a finished snapshot.
    RuntimeError
        If a state fails to build, or holds a different FIADB release than
        the folder is named for (DataMart published a release mid-build).

    Examples
    --------
    >>> from pyfia.snapshot import build
    >>> folder = build(["RI", "CT"], "~/fiadb/snapshots")
    >>> folder.name  # the download date
    '2026-12-07'
    """
    from pyfia import __version__

    codes = sorted({validate_state_code(s) for s in states})
    if release is None:
        release = parse_release(_get(new_session(), RELEASE_URL).text)["version"]
    date = datetime.now(timezone.utc).date().isoformat()
    folder = Path(root).expanduser() / release / date
    if (folder / MANIFEST).exists():
        raise FileExistsError(
            f"{folder} already holds a snapshot; snapshots are immutable"
        )
    folder.mkdir(parents=True, exist_ok=True)

    results: dict[str, Any] = {}
    partial = folder / PARTIAL_MANIFEST
    if partial.exists():
        for st, entry in json.loads(partial.read_text()).get("states", {}).items():
            db = folder / entry["file"]
            if (
                st in codes
                and entry.get("fiadb_version") == release
                and db.exists()
                and _sha256(db) == entry["sha256"]
            ):
                results[st] = entry
                logger.info(f"{st}: reusing the database built earlier today")

    failed: dict[str, str] = {}
    todo = [s for s in codes if s not in results]
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(_build_state, s, folder): s for s in todo}
        for f in as_completed(futures):
            st = futures[f]
            try:
                entry = f.result()
            except Exception as e:  # report every state, then fail
                failed[st] = repr(e)
                logger.error(f"{st}: {e!r}")
                continue
            if entry["fiadb_version"] != release:
                failed[st] = (
                    f"holds {entry['fiadb_version']}, not {release}; DataMart "
                    "may have published a release during the build"
                )
            results[st] = entry
            logger.info(
                f"{st}: {entry['bytes'] / 2**20:.0f} MiB in {entry['build_seconds']} s"
            )
    shutil.rmtree(folder / ".staging", ignore_errors=True)

    manifest = {
        "snapshot": date,
        "fiadb_versions": sorted(
            {r["fiadb_version"] for r in results.values() if r["fiadb_version"]}
        ),
        "source": DATAMART_CSV_BASE,
        "builder": {
            "package": "pyfia",
            "version": __version__,
            "call": DOWNLOAD_CALL,
            "python": platform.python_version(),
        },
        "created_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "states": {s: results[s] for s in sorted(results)},
        "failed": failed,
    }
    text = json.dumps(manifest, indent=1, default=str) + "\n"
    if failed:
        partial.write_text(text)
        raise RuntimeError(
            f"{len(failed)} of {len(codes)} states failed ({', '.join(sorted(failed))}); "
            f"see {partial}. Build again today to retry only those."
        )
    tmp = folder / (MANIFEST + ".tmp")
    tmp.write_text(text)
    os.replace(tmp, folder / MANIFEST)
    partial.unlink(missing_ok=True)
    _read_only(folder / MANIFEST)
    return folder
