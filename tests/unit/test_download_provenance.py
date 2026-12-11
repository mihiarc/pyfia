"""download() stamps the DataMart provenance of its files into the database.

DataMart is stubbed at the HTTP session, so the client's real download path
(streaming, hashing, the HEAD after the download) runs offline.
"""

from __future__ import annotations

import hashlib
import io
import zipfile

import duckdb
import pytest

import pyfia
from pyfia.downloader import PROVENANCE_TABLE, download, read_provenance
from pyfia.downloader import client as client_module

LAST_MODIFIED = "Fri, 04 Dec 2026 08:51:40 GMT"


def _zip(members: dict[str, str]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, text in members.items():
            zf.writestr(name, text)
    return buf.getvalue()


STATE_ZIP = _zip(
    {
        "RI_PLOT.csv": "CN,STATECD,INVYR\n1,44,2020\n2,44,2021\n",
        "RI_SURVEY.csv": "CN,STATECD,INVYR\n10,44,2020\n",
    }
)
REFERENCE_ZIP = _zip(
    {
        "REF_SPECIES.csv": "SPCD,COMMON_NAME\n693,blackgum\n",
        "REF_SPECIES_GROUP.csv": "SPGRPCD,NAME\n1,pines\n",
        "REF_FOREST_TYPE.csv": "VALUE,MEANING\n101,Jack pine\n",
        "REF_FOREST_TYPE_GROUP.csv": "VALUE,MEANING\n100,White / red / jack pine\n",
        "REF_OWNGRPCD.csv": "OWNGRPCD,MEANING\n10,Forest Service\n",
        "REF_UNIT.csv": "VALUE,MEANING\n1,Southern\n",
        "REF_FIADB_VERSION.csv": (
            "VERSION,CREATED_DATE\nFIADB_1.9.5.00,2026-04-06 15:38:00\n"
        ),
    }
)
FILES = {
    "https://apps.fs.usda.gov/fia/datamart/CSV/RI_CSV.zip": STATE_ZIP,
    "https://apps.fs.usda.gov/fia/datamart/CSV/FIADB_REFERENCE.zip": REFERENCE_ZIP,
}


def _headers(body: bytes) -> dict[str, str]:
    return {
        "Content-Length": str(len(body)),
        "Last-Modified": LAST_MODIFIED,
        "ETag": '"8a58d6adcc83dd1:0"',
    }


class _Response:
    def __init__(self, body: bytes):
        self.status_code = 200
        self.headers = _headers(body)
        self._body = body

    def raise_for_status(self) -> None:
        pass

    def iter_content(self, chunk_size: int = 1):
        for i in range(0, len(self._body), 7):  # several chunks
            yield self._body[i : i + 7]


class _Session:
    def __init__(self):
        self.headers: dict[str, str] = {}

    def get(self, url, **kwargs):
        return _Response(FILES[url])

    def head(self, url, **kwargs):
        return _Response(FILES[url])


@pytest.fixture
def stub_datamart(monkeypatch):
    monkeypatch.setattr(client_module.requests, "Session", _Session)


class TestStamp:
    def test_every_archive_is_recorded(self, tmp_path, stub_datamart):
        db = download(
            "RI", dir=tmp_path, common=False, show_progress=False, use_cache=False
        )
        records = read_provenance(db)
        assert records is not None
        assert [r["url"] for r in records] == list(FILES)
        for r in records:
            body = FILES[r["url"]]
            assert r["sha256"] == hashlib.sha256(body).hexdigest()
            assert r["bytes"] == len(body)
            assert r["datamart_before"] == {
                "last_modified": LAST_MODIFIED,
                "content_length": len(body),
                "etag": '"8a58d6adcc83dd1:0"',
            }
            assert r["datamart_after"] == r["datamart_before"]
            assert r["unchanged_during_download"] is True
            assert r["pyfia_version"] == pyfia.__version__
            assert r["built_utc"].endswith("+00:00")
            assert r["download_call"].startswith("pyfia.download(['RI']")
        state = records[0]
        assert state["members"]["RI_PLOT.csv"] == len(
            "CN,STATECD,INVYR\n1,44,2020\n2,44,2021\n"
        )
        with zipfile.ZipFile(io.BytesIO(STATE_ZIP)) as zf:
            crc = zf.getinfo("RI_PLOT.csv").CRC
        assert state["members_crc32"]["RI_PLOT.csv"] == f"{crc:08x}"

    def test_data_tables_are_untouched(self, tmp_path, stub_datamart):
        db = download(
            "RI", dir=tmp_path, common=False, show_progress=False, use_cache=False
        )
        with duckdb.connect(str(db), read_only=True) as conn:
            assert conn.execute("SELECT count(*) FROM PLOT").fetchone() == (2,)
            n = conn.execute(f"SELECT count(*) FROM {PROVENANCE_TABLE}").fetchone()
        assert n == (2,)

    def test_rewritten_mid_download_is_flagged(
        self, tmp_path, stub_datamart, monkeypatch
    ):
        def head(self, url, **kwargs):
            r = _Response(FILES[url])
            r.headers["Last-Modified"] = "Sat, 05 Dec 2026 01:00:00 GMT"
            return r

        monkeypatch.setattr(_Session, "head", head)
        db = download(
            "RI", dir=tmp_path, common=False, show_progress=False, use_cache=False
        )
        records = read_provenance(db)
        assert records is not None
        assert all(r["unchanged_during_download"] is False for r in records)

    def test_fia_provenance_reports_the_files(self, tmp_path, stub_datamart):
        db = download(
            "RI", dir=tmp_path, common=False, show_progress=False, use_cache=False
        )
        with pyfia.FIA(db) as fia:
            files = fia.provenance()["datamart_files"]
        assert [f["url"] for f in files] == list(FILES)
        assert files[0]["last_modified"] == LAST_MODIFIED
        assert files[0]["sha256"] == hashlib.sha256(STATE_ZIP).hexdigest()

    def test_database_without_stamp(self, tmp_path):
        path = tmp_path / "old.duckdb"
        with duckdb.connect(str(path)) as conn:
            conn.execute("CREATE TABLE PLOT (CN VARCHAR)")
        assert read_provenance(path) is None
