"""
What FIA DataMart currently publishes, read as the signals a snapshot check
compares.

FIA DataMart publishes no checksums and sends no notices, and it can change
data within a FIADB release without changing the release label. Four signals
show what changed, each with a blind spot the others cover:

- **Release:** the newest row of ``REF_FIADB_VERSION.csv``. It changes only
  with a new FIADB release.
- **Evaluation groups:** ``DATAMART_MOST_RECENT_INV.csv``, the most recent
  evaluation group of each state. It changes when a state's new inventory
  year is loaded, but not when data are corrected.
- **Update history:** FIA's FIADB Update History page, which logs loads and
  fixes by state and date. It doesn't log every regeneration of an archive.
- **Table contents:** the size and CRC-32 of every table in each state's
  ``<ST>_CSV.zip`` and in ``FIADB_REFERENCE.zip``, read from the archive's
  ZIP directory with one HTTP range request, without downloading the
  archive. DataMart rewrites a state's archive whenever it regenerates the
  state, so a new Last-Modified date alone doesn't mean the data changed;
  a table's size or CRC-32 does.

References
----------
- FIA DataMart: https://apps.fs.usda.gov/fia/datamart/datamart.html
- FIADB Update History: https://apps.fs.usda.gov/fiadb-api/fiadb_update_history
"""

from __future__ import annotations

import csv
import io
import re
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from html.parser import HTMLParser
from typing import Any

import requests

from pyfia.downloader.client import DATAMART_CSV_BASE
from pyfia.downloader.tables import STATE_FIPS_CODES

UPDATE_HISTORY_URL = "https://apps.fs.usda.gov/fiadb-api/fiadb_update_history"
RELEASE_URL = f"{DATAMART_CSV_BASE}REF_FIADB_VERSION.csv"
EVAL_GROUPS_URL = f"{DATAMART_CSV_BASE}DATAMART_MOST_RECENT_INV.csv"
REFERENCE_ARCHIVE = "REF"
"""Key of ``FIADB_REFERENCE.zip`` among a state's archives."""

OBSERVATION_KIND = "pyfia-datamart-observation"

_TIMEOUT = 60
_TAIL_BYTES = 1 << 16
_STATE_BY_FIPS = {fips: st for st, fips in STATE_FIPS_CODES.items()}


class DataMartError(Exception):
    """DataMart or the update-history page returned something unexpected."""


def new_session() -> requests.Session:
    """An HTTP session identifying pyFIA, as the downloader's client does."""
    from pyfia import __version__

    session = requests.Session()
    session.headers.update({"User-Agent": f"pyFIA/{__version__} (snapshot check)"})
    return session


def archive_url(archive: str) -> str:
    """URL of a state's archive, or of ``FIADB_REFERENCE.zip`` for ``"REF"``."""
    if archive == REFERENCE_ARCHIVE:
        return f"{DATAMART_CSV_BASE}FIADB_REFERENCE.zip"
    return f"{DATAMART_CSV_BASE}{archive}_CSV.zip"


def archive_key(url: str) -> str | None:
    """The archive key (``"RI"``, ``"REF"``) of a DataMart archive URL."""
    name = url.rsplit("/", 1)[-1].upper()
    if name == "FIADB_REFERENCE.ZIP":
        return REFERENCE_ARCHIVE
    m = re.fullmatch(r"([A-Z]{2})_CSV\.ZIP", name)
    return m.group(1) if m else None


def _get(session: requests.Session, url: str) -> requests.Response:
    last: Exception | None = None
    for _ in range(3):
        try:
            r = session.get(url, timeout=_TIMEOUT)
            r.raise_for_status()
            return r
        except requests.exceptions.RequestException as e:
            last = e
    raise DataMartError(f"{url}: {last}")


def _read_csv(text: str) -> list[dict[str, str]]:
    return list(csv.DictReader(io.StringIO(text.lstrip("﻿"))))


def parse_release(text: str) -> dict[str, str]:
    """The newest release in a ``REF_FIADB_VERSION.csv``."""
    rows = [r for r in _read_csv(text) if r.get("VERSION") and r.get("CREATED_DATE")]
    if not rows:
        raise DataMartError("REF_FIADB_VERSION.csv has no releases")
    newest = max(rows, key=lambda r: r["CREATED_DATE"])
    return {"version": newest["VERSION"], "created": newest["CREATED_DATE"]}


def parse_eval_groups(text: str) -> dict[str, str]:
    """State abbreviation to most recent evaluation group(s), as DataMart lists."""
    rows = _read_csv(text)
    if not rows or "STATEAB" not in rows[0] or "EVAL_GRPS" not in rows[0]:
        raise DataMartError("DATAMART_MOST_RECENT_INV.csv lacks STATEAB/EVAL_GRPS")
    return {
        r["STATEAB"].strip().upper(): r["EVAL_GRPS"].strip()
        for r in rows
        if r["STATEAB"]
    }


class _Cells(HTMLParser):
    """Collect the text of every table cell, in order.

    The update-history page opens each row's first cell with ``<th>`` and
    closes it with ``</td>``, and has no ``<tr>`` per row, so cells are
    collected flat and grouped afterwards.
    """

    def __init__(self) -> None:
        super().__init__()
        self.cells: list[str] = []
        self._buf: list[str] = []
        self._on = False

    def handle_starttag(self, tag: str, attrs: Any) -> None:
        if tag in ("td", "th"):
            if self._on:  # a cell opened before the last one closed
                self._close()
            self._on, self._buf = True, []

    def handle_endtag(self, tag: str) -> None:
        if tag in ("td", "th") and self._on:
            self._close()

    def handle_data(self, data: str) -> None:
        if self._on:
            self._buf.append(data)

    def _close(self) -> None:
        self.cells.append(" ".join("".join(self._buf).split()))
        self._on = False


_HISTORY_HEADER = ["STATECD", "TERRITORY", "DATE", "UPDATE_NOTES"]


def parse_update_history(html: str) -> list[dict[str, Any]]:
    """
    Parse FIA's FIADB Update History page.

    Parameters
    ----------
    html : str
        The page's HTML.

    Returns
    -------
    list of dict
        One entry per logged update, each with ``statecd`` (int), ``state``
        (abbreviation, or None for a code pyFIA doesn't know), ``territory``
        (the page's name for it), ``date`` (``YYYY-MM-DD``) and ``notes``.

    Raises
    ------
    DataMartError
        If the page's table doesn't have the expected columns, or a row
        doesn't hold a state code and a date where expected. Parsing stops
        rather than guess, so a changed page layout reports the history as
        unavailable instead of misreading it.
    """
    parser = _Cells()
    parser.feed(html)
    cells = parser.cells
    try:
        start = next(
            i for i in range(len(cells)) if cells[i : i + 4] == _HISTORY_HEADER
        )
    except StopIteration:
        raise DataMartError(
            "the update-history page has no STATECD/TERRITORY/DATE/UPDATE_NOTES table"
        ) from None
    body = cells[start + 4 :]
    if len(body) % 4:
        raise DataMartError(
            f"the update-history table has {len(body)} cells, not a multiple of 4"
        )
    entries = []
    for i in range(0, len(body), 4):
        code, territory, date, notes = body[i : i + 4]
        if not code.isdigit() or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
            raise DataMartError(
                f"update-history row {i // 4 + 1} doesn't parse: {body[i : i + 4]!r}"
            )
        entries.append(
            {
                "statecd": int(code),
                "state": _STATE_BY_FIPS.get(int(code)),
                "territory": territory,
                "date": date,
                "notes": notes,
            }
        )
    return entries


class _RemoteFile(io.RawIOBase):
    """A read-only, seekable view of a remote file, read by HTTP range requests.

    Opening it reads the file's last 64 KiB, which holds a ZIP's directory
    for any DataMart archive; reads elsewhere fetch the bytes they need.
    Every response must carry the first one's ETag, so a file DataMart
    rewrites while it is being read raises rather than mixing two versions.
    """

    def __init__(self, session: requests.Session, url: str):
        self.session, self.url, self.pos = session, url, 0
        r = self._range(f"bytes=-{_TAIL_BYTES}")
        self.headers = r.headers
        self.etag = r.headers.get("ETag")
        m = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", r.headers.get("Content-Range", ""))
        if not m:
            raise DataMartError(f"{url}: no Content-Range in the range response")
        self.size = int(m.group(3))
        self.chunks = [(int(m.group(1)), r.content)]

    def _range(self, spec: str) -> requests.Response:
        last: Exception | None = None
        for _ in range(3):
            try:
                r = self.session.get(
                    self.url, headers={"Range": spec}, timeout=_TIMEOUT, stream=True
                )
                break
            except requests.exceptions.RequestException as e:
                last = e
        else:
            raise DataMartError(f"{self.url}: {last}")
        if r.status_code == 404:
            r.close()
            raise DataMartError(f"{self.url}: not found (HTTP 404)")
        if r.status_code != 206:
            r.close()
            raise DataMartError(
                f"{self.url}: range request answered with HTTP {r.status_code}"
            )
        if getattr(self, "etag", None) and r.headers.get("ETag") != self.etag:
            r.close()
            raise DataMartError(f"{self.url}: rewritten while being read")
        return r

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.pos

    def seek(self, offset: int, whence: int = 0) -> int:
        base = {0: 0, 1: self.pos, 2: self.size}[whence]
        self.pos = base + offset
        return self.pos

    def readinto(self, b: Any) -> int:
        n = min(len(b), self.size - self.pos)
        if n <= 0:
            return 0
        for start, data in self.chunks:
            if start <= self.pos and self.pos + n <= start + len(data):
                off = self.pos - start
                b[:n] = data[off : off + n]
                self.pos += n
                return n
        end = min(self.size, self.pos + max(n, _TAIL_BYTES)) - 1
        r = self._range(f"bytes={self.pos}-{end}")
        m = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", r.headers.get("Content-Range", ""))
        if not m or int(m.group(1)) != self.pos or len(r.content) < n:
            raise DataMartError(
                f"{self.url}: range reply doesn't hold bytes {self.pos}-{end}"
            )
        self.chunks.append((self.pos, r.content))
        return self.readinto(b)


def read_archive(
    archive: str, session: requests.Session | None = None
) -> dict[str, Any]:
    """
    Read a DataMart archive's headers and per-table sizes and CRC-32s.

    Only the archive's ZIP directory is fetched, by HTTP range request.

    Parameters
    ----------
    archive : str
        A state abbreviation, or ``"REF"`` for ``FIADB_REFERENCE.zip``.
    session : requests.Session, optional
        Session to use.

    Returns
    -------
    dict
        ``url``, ``last_modified``, ``content_length``, ``etag``, and
        ``members`` (file name to size in bytes) and ``members_crc32`` (file
        name to CRC-32 as 8 hex digits), as the download stamp records them.
    """
    session = session or new_session()
    url = archive_url(archive)
    f = _RemoteFile(session, url)
    with zipfile.ZipFile(io.BufferedReader(f, buffer_size=1 << 16)) as zf:
        infos = zf.infolist()
    return {
        "url": url,
        "last_modified": f.headers.get("Last-Modified"),
        "content_length": f.size,
        "etag": f.etag,
        "members": {i.filename: i.file_size for i in infos},
        "members_crc32": {i.filename: f"{i.CRC:08x}" for i in infos},
    }


def observe(
    states: list[str] | None = None,
    session: requests.Session | None = None,
    max_workers: int = 4,
) -> dict[str, Any]:
    """
    Record what DataMart publishes now, for a later check to compare with.

    Parameters
    ----------
    states : list of str, optional
        States whose archives to read. Defaults to every state DataMart lists
        in ``DATAMART_MOST_RECENT_INV.csv``.
    session : requests.Session, optional
        Session to use.
    max_workers : int, default 4
        Archives read at once.

    Returns
    -------
    dict
        An observation: ``release``, ``eval_grps``, ``update_history`` and
        ``archives`` (keyed by state, plus ``"REF"``). A signal that couldn't
        be read is None, with the reason in ``errors``; an archive that
        couldn't be read is left out, with the reason under
        ``errors["archive <key>"]``.
    """
    session = session or new_session()
    errors: dict[str, str] = {}
    obs: dict[str, Any] = {
        "kind": OBSERVATION_KIND,
        "format": 1,
        "observed_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": DATAMART_CSV_BASE,
    }
    for key, url, parse in (
        ("release", RELEASE_URL, parse_release),
        ("eval_grps", EVAL_GROUPS_URL, parse_eval_groups),
        ("update_history", UPDATE_HISTORY_URL, parse_update_history),
    ):
        try:
            obs[key] = parse(_get(session, url).text)
        except DataMartError as e:
            obs[key], errors[key] = None, str(e)

    if states is None:
        states = sorted(obs["eval_grps"] or STATE_FIPS_CODES)
    keys = [s.upper() for s in states] + [REFERENCE_ARCHIVE]

    def read(key: str) -> tuple[str, dict[str, Any] | None, str | None]:
        try:
            return key, read_archive(key, session), None
        except (DataMartError, zipfile.BadZipFile, ValueError, OSError) as e:
            return key, None, str(e) or type(e).__name__

    archives: dict[str, Any] = {}
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for key, entry, err in pool.map(read, keys):
            if entry is not None:
                archives[key] = entry
            else:
                errors[f"archive {key}"] = err or "unreadable"
    obs["archives"] = archives
    obs["states"] = sorted(s.upper() for s in states)
    obs["errors"] = errors
    return obs
