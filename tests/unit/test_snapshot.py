"""pyfia.snapshot: the update-history parser, the check's classification,
manifest diffs, the archive-directory reader and the build, all offline."""

from __future__ import annotations

import copy
import io
import json
import stat
import zipfile
from pathlib import Path

import pytest

from pyfia import snapshot
from pyfia.snapshot import datamart
from pyfia.snapshot.compare import (
    CHANGED,
    NO_CHANGE,
    UNAVAILABLE,
    compare,
    diff_manifests,
    merge_for_baseline,
    observation_from_manifest,
    render_markdown,
)
from pyfia.snapshot.datamart import DataMartError, parse_update_history

FIXTURES = Path(__file__).parents[1] / "fixtures" / "datamart"
BASE = "https://apps.fs.usda.gov/fia/datamart/CSV/"
DEC_04 = "Fri, 04 Dec 2026 08:51:40 GMT"
NOV_10 = "Tue, 10 Nov 2026 08:00:00 GMT"


# ---------------------------------------------------------------------------
# Synthetic manifests and observations
# ---------------------------------------------------------------------------


def _archive(url, last_modified, members, crcs=None):
    entry = {
        "url": url,
        "datamart_before": {
            "last_modified": last_modified,
            "content_length": sum(members.values()),
            "etag": '"x"',
        },
        "bytes": sum(members.values()),
        "sha256": "0" * 64,
        "members": dict(members),
        "datamart_after": None,
        "unchanged_during_download": True,
    }
    if crcs is not None:
        entry["members_crc32"] = dict(crcs)
    return entry


REF_MEMBERS = {"REF_SPECIES.csv": 600, "DATAMART_MOST_RECENT_INV.csv": 1400}


def _state(st, grp, members, last_modified=NOV_10, crcs=None, rows=None):
    return {
        "state": st,
        "file": f"{st}.duckdb",
        "bytes": 1000,
        "sha256": f"{st}-sha",
        "fiadb_version": "FIADB_1.9.5.00",
        "fiadb_version_created": "2026-04-06 15:38:00",
        "most_recent_eval_grp": grp,
        "archives": [
            _archive(f"{BASE}{st}_CSV.zip", last_modified, members, crcs),
            _archive(f"{BASE}FIADB_REFERENCE.zip", NOV_10, REF_MEMBERS),
        ],
        "table_rows": rows or {"TREE": 100, "PLOT": 10},
        "pyfia_version": "1.8.0",
        "built_utc": "2026-11-20T00:00:00+00:00",
        "build_seconds": 1,
    }


TN_MEMBERS = {"TN_TREE.csv": 5000, "TN_PLOT.csv": 300, "TN_FVS_TREEINIT_PLOT.csv": 70}
RI_MEMBERS = {"RI_TREE.csv": 4000, "RI_PLOT.csv": 200}


def _manifest():
    return {
        "snapshot": "2026-11-20",
        "fiadb_versions": ["FIADB_1.9.5.00"],
        "source": BASE,
        "builder": {"package": "pyfia", "version": "1.8.0"},
        "created_utc": "2026-11-20T00:00:00+00:00",
        "states": {
            "TN": _state("TN", "472024", TN_MEMBERS),
            "RI": _state("RI", "442025", RI_MEMBERS),
        },
        "failed": {},
    }


def _now(**changes):
    """An observation of DataMart matching the manifest, then changed."""
    obs = {
        "kind": datamart.OBSERVATION_KIND,
        "observed_utc": "2026-12-07T18:00:00+00:00",
        "release": {"version": "FIADB_1.9.5.00", "created": "2026-04-06 15:38:00"},
        "eval_grps": {"TN": "472024", "RI": "442025", "AL": "12025"},
        "update_history": [
            {
                "statecd": 1,
                "state": "AL",
                "territory": "Alabama",
                "date": "2026-11-25",
                "notes": "Addition of 12025 data",
            }
        ],
        "archives": {
            "TN": {
                "url": f"{BASE}TN_CSV.zip",
                "last_modified": NOV_10,
                "content_length": 5370,
                "members": dict(TN_MEMBERS),
                "members_crc32": None,
            },
            "RI": {
                "url": f"{BASE}RI_CSV.zip",
                "last_modified": NOV_10,
                "content_length": 4200,
                "members": dict(RI_MEMBERS),
                "members_crc32": None,
            },
            "REF": {
                "url": f"{BASE}FIADB_REFERENCE.zip",
                "last_modified": NOV_10,
                "content_length": 2000,
                "members": dict(REF_MEMBERS),
                "members_crc32": None,
            },
        },
        "states": ["AL", "RI", "TN"],
        "errors": {},
    }
    for key, value in changes.items():
        obs[key] = value
    return obs


# ---------------------------------------------------------------------------
# Update history
# ---------------------------------------------------------------------------


class TestUpdateHistoryParser:
    def test_trimmed_page(self):
        entries = parse_update_history(
            (FIXTURES / "update_history_sample.html").read_text()
        )
        assert len(entries) == 6
        assert entries[0] == {
            "statecd": 78,
            "state": "VI",
            "territory": "US Virgin Islands",
            "date": "2026-12-01",
            "notes": "Addition of 782025 data",
        }
        tn = entries[2]
        assert (tn["state"], tn["date"], tn["notes"]) == (
            "TN",
            "2026-11-17",
            "Addition of 472025 data",
        )
        assert entries[4]["notes"] == "Fixed REMPER = NULL on KINDCD = 2 plots."

    def test_misaligned_row_raises(self):
        html = (FIXTURES / "update_history_sample.html").read_text()
        broken = html.replace("<td>2026-11-17</td>", "", 1)
        with pytest.raises(DataMartError):
            parse_update_history(broken)

    def test_page_without_table_raises(self):
        with pytest.raises(DataMartError):
            parse_update_history("<html><body>Service unavailable</body></html>")


# ---------------------------------------------------------------------------
# Check classification
# ---------------------------------------------------------------------------


class TestCheck:
    def test_unchanged(self):
        report = compare(observation_from_manifest(_manifest()), _now())
        assert report["states"] == ["RI", "TN"]
        assert report["changed"] is False
        assert {s["status"] for s in report["signals"].values()} == {NO_CHANGE}

    def test_new_evaluation_group_is_flagged(self):
        now = _now(eval_grps={"TN": "472025", "RI": "442025"})
        report = compare(observation_from_manifest(_manifest()), now)
        assert report["changed"] is True
        ev = report["signals"]["evaluations"]
        assert ev["status"] == CHANGED
        assert ev["changes"] == [{"state": "TN", "before": "472024", "after": "472025"}]
        assert report["signals"]["release"]["status"] == NO_CHANGE
        assert "**TN**: 472024 → 472025" in render_markdown(report)

    def test_release_change(self):
        now = _now(release={"version": "FIADB_1.9.6.00", "created": "2027-04-01"})
        report = compare(observation_from_manifest(_manifest()), now)
        assert report["signals"]["release"]["status"] == CHANGED
        assert "FIADB_1.9.5.00 → FIADB_1.9.6.00" in render_markdown(report)

    def test_rewritten_archive_with_same_tables_is_not_a_change(self):
        now = _now()
        now["archives"]["RI"]["last_modified"] = DEC_04
        report = compare(observation_from_manifest(_manifest()), now)
        tables = report["signals"]["tables"]
        assert tables["status"] == NO_CHANGE
        assert tables["rewritten_unchanged"] == ["RI"]
        assert report["changed"] is False

    def test_table_size_change_names_the_table(self):
        now = _now()
        now["archives"]["TN"]["last_modified"] = DEC_04
        now["archives"]["TN"]["members"]["TN_FVS_TREEINIT_PLOT.csv"] = 71
        now["archives"]["TN"]["members"]["TN_SOILS_LAB.csv"] = 9
        report = compare(observation_from_manifest(_manifest()), now)
        tables = report["signals"]["tables"]
        assert tables["status"] == CHANGED
        [tn] = tables["changes"]
        assert tn["archive"] == "TN"
        assert tn["compared_by"] == "size"
        assert [(t["table"], t["change"]) for t in tn["tables"]] == [
            ("FVS_TREEINIT_PLOT", "changed"),
            ("SOILS_LAB", "added"),
        ]

    def test_same_size_content_change_is_caught_by_crc(self):
        crcs = {m: "00000001" for m in RI_MEMBERS}
        manifest = _manifest()
        manifest["states"]["RI"] = _state("RI", "442025", RI_MEMBERS, crcs=crcs)
        now = _now()
        now["archives"]["RI"]["members_crc32"] = dict(
            crcs, **{"RI_TREE.csv": "0000beef"}
        )
        report = compare(observation_from_manifest(manifest), now)
        [ri] = report["signals"]["tables"]["changes"]
        assert ri["compared_by"] == "size and CRC-32"
        assert [t["table"] for t in ri["tables"]] == ["TREE"]
        assert "TREE: content changed, same size" in render_markdown(report)

    def test_unread_archive_is_unavailable_not_unchanged(self):
        now = _now()
        del now["archives"]["TN"]
        now["errors"] = {"archive TN": "HTTP 503"}
        report = compare(observation_from_manifest(_manifest()), now)
        assert report["signals"]["tables"]["status"] == UNAVAILABLE
        assert report["signals"]["tables"]["unavailable"] == ["TN"]
        assert "archive TN: HTTP 503" in render_markdown(report)

    def test_history_since_the_snapshots_archive_date(self):
        entry = {
            "statecd": 47,
            "state": "TN",
            "territory": "Tennessee",
            "date": "2026-11-17",
            "notes": "Addition of 472025 data",
        }
        older = dict(entry, date="2026-11-01", notes="Fixed something earlier")
        report = compare(
            observation_from_manifest(_manifest()),
            _now(update_history=[entry, older]),
        )
        uh = report["signals"]["update_history"]
        assert uh["status"] == CHANGED
        assert uh["entries"] == [entry]  # AL is outside the snapshot

    def test_history_unavailable(self):
        report = compare(
            observation_from_manifest(_manifest()), _now(update_history=None)
        )
        assert report["signals"]["update_history"]["status"] == UNAVAILABLE

    def test_against_an_earlier_observation(self):
        before = _now()
        entry = {
            "statecd": 47,
            "state": "TN",
            "territory": "Tennessee",
            "date": "2026-12-01",
            "notes": "Fixed TREE.DIA",
        }
        after = _now(update_history=before["update_history"] + [entry])
        report = compare(before, after)
        assert report["states"] == ["AL", "RI", "TN"]
        assert report["signals"]["update_history"]["entries"] == [entry]
        assert compare(after, after)["changed"] is False

    def test_check_observes_only_the_snapshots_states(self, monkeypatch):
        seen = {}

        def fake_observe(states=None, max_workers=4):
            seen["states"] = states
            return _now(eval_grps={"TN": "472025", "RI": "442025"})

        monkeypatch.setattr(snapshot, "observe", fake_observe)
        report = snapshot.check(observation_from_manifest(_manifest()))
        assert seen["states"] == ["RI", "TN"]
        assert report["signals"]["evaluations"]["changes"][0]["after"] == "472025"
        assert report["observation"]["eval_grps"]["TN"] == "472025"

    def test_first_observation_reports_nothing_changed(self, monkeypatch):
        monkeypatch.setattr(
            snapshot, "observe", lambda states=None, max_workers=4: _now()
        )
        report = snapshot.check(None)
        assert report["changed"] is False
        assert "first observation" in render_markdown(report)


class TestBaseline:
    def test_unread_signals_keep_last_weeks_values(self):
        old = _now()
        new = _now(update_history=None, release=None)
        del new["archives"]["TN"]
        merged = merge_for_baseline(new, old)
        assert merged["update_history"] == old["update_history"]
        assert merged["release"] == old["release"]
        assert merged["archives"]["TN"] == old["archives"]["TN"]
        assert merged["observed_utc"] == new["observed_utc"]

    def test_no_old_baseline(self):
        new = _now()
        assert merge_for_baseline(new, None) is new


# ---------------------------------------------------------------------------
# Manifest diff
# ---------------------------------------------------------------------------


class TestDiff:
    def test_identical(self):
        report = diff_manifests(_manifest(), _manifest())
        assert report["changed"] is False
        assert "update_history" not in report["signals"]
        assert "The snapshots hold the same data" in render_markdown(report)

    def test_changes_between_snapshots(self):
        before = _manifest()
        after = copy.deepcopy(before)
        after["snapshot"] = "2026-12-07"
        tn = after["states"]["TN"]
        tn["most_recent_eval_grp"] = "472025"
        tn["archives"][0]["members"]["TN_TREE.csv"] = 5200
        tn["table_rows"]["TREE"] = 104
        tn["sha256"] = "TN-new"
        report = diff_manifests(before, after)
        assert report["changed"] is True
        sig = report["signals"]
        assert sig["evaluations"]["changes"] == [
            {"state": "TN", "before": "472024", "after": "472025"}
        ]
        assert [t["table"] for t in sig["tables"]["changes"][0]["tables"]] == ["TREE"]
        assert sig["table_rows"]["changes"] == [
            {"state": "TN", "table": "TREE", "before": 100, "after": 104}
        ]
        assert [d["state"] for d in report["databases"]["differ"]] == ["TN"]

    def test_limited_to_states(self):
        before, after = _manifest(), _manifest()
        after["states"]["TN"]["table_rows"]["TREE"] = 1
        assert diff_manifests(before, after, states=["RI"])["changed"] is False

    def test_files_on_disk(self, tmp_path):
        a, b = tmp_path / "a.json", tmp_path / "b.json"
        a.write_text(json.dumps(_manifest()))
        b.write_text(json.dumps(_manifest()))
        assert snapshot.diff(a, b)["changed"] is False


# ---------------------------------------------------------------------------
# Reading an archive's directory by range request
# ---------------------------------------------------------------------------


def _big_zip() -> bytes:
    """A ZIP whose directory alone is larger than the first 64 KiB read."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for i in range(1500):
            zf.writestr(f"RI_TABLE_WITH_A_LONG_NAME_{i:05d}.csv", f"CN\n{i}\n")
    return buf.getvalue()


class _RangeResponse:
    def __init__(self, status, content=b"", headers=None):
        self.status_code, self.content, self.headers = status, content, headers or {}

    def close(self):
        pass


class _RangeSession:
    def __init__(self, body: bytes, honour_range: bool = True):
        self.body, self.honour_range, self.requests = body, honour_range, []

    def get(self, url, headers=None, **kwargs):
        spec = (headers or {}).get("Range", "")
        self.requests.append(spec)
        if not self.honour_range:
            return _RangeResponse(200, self.body)
        n = len(self.body)
        lo, hi = spec[len("bytes=") :].split("-")
        if lo == "":
            start, end = max(0, n - int(hi)), n - 1
        else:
            start, end = int(lo), min(int(hi), n - 1)
        return _RangeResponse(
            206,
            self.body[start : end + 1],
            {
                "Content-Range": f"bytes {start}-{end}/{n}",
                "ETag": '"e1"',
                "Last-Modified": DEC_04,
            },
        )


class TestReadArchive:
    def test_directory_sizes_and_crcs(self):
        body = _big_zip()
        session = _RangeSession(body)
        entry = datamart.read_archive("RI", session=session)
        assert entry["url"] == f"{BASE}RI_CSV.zip"
        assert entry["last_modified"] == DEC_04
        assert entry["content_length"] == len(body)
        with zipfile.ZipFile(io.BytesIO(body)) as zf:
            infos = zf.infolist()
        assert entry["members"] == {i.filename: i.file_size for i in infos}
        assert entry["members_crc32"] == {i.filename: f"{i.CRC:08x}" for i in infos}
        assert len(session.requests) > 1  # the directory needed a second read
        assert sum(len(r) for r in session.requests) < 200  # never the whole file

    def test_server_ignoring_range_raises(self):
        with pytest.raises(DataMartError, match="HTTP 200"):
            datamart.read_archive("RI", session=_RangeSession(b"x", honour_range=False))


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def _zip(members: dict[str, str]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, text in members.items():
            zf.writestr(name, text)
    return buf.getvalue()


_FILES = {
    f"{BASE}RI_CSV.zip": _zip(
        {"RI_PLOT.csv": "CN,STATECD,INVYR\n1,44,2020\n2,44,2021\n"}
    ),
    f"{BASE}FIADB_REFERENCE.zip": _zip(
        {
            "REF_SPECIES.csv": "SPCD,COMMON_NAME\n693,blackgum\n",
            "REF_SPECIES_GROUP.csv": "SPGRPCD,NAME\n1,pines\n",
            "REF_FOREST_TYPE.csv": "VALUE,MEANING\n101,Jack pine\n",
            "REF_FOREST_TYPE_GROUP.csv": "VALUE,MEANING\n100,pines\n",
            "REF_OWNGRPCD.csv": "OWNGRPCD,MEANING\n10,Forest Service\n",
            "REF_UNIT.csv": "VALUE,MEANING\n1,Southern\n",
            "REF_FIADB_VERSION.csv": "VERSION,CREATED_DATE\nFIADB_1.9.5.00,2026-04-06 15:38:00\n",
            "DATAMART_MOST_RECENT_INV.csv": "STATECD,EVAL_GRPS,COMMENTS,STATEAB\n44,442025,Rhode Island,RI\n",
        }
    ),
}


class _DownloadResponse:
    def __init__(self, body: bytes):
        self.status_code, self._body = 200, body
        self.headers = {
            "Content-Length": str(len(body)),
            "Last-Modified": DEC_04,
            "ETag": '"e"',
        }

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size=1):
        yield self._body


class _DownloadSession:
    def __init__(self):
        self.headers = {}

    def get(self, url, **kwargs):
        return _DownloadResponse(_FILES[url])

    def head(self, url, **kwargs):
        return _DownloadResponse(_FILES[url])


class TestBuild:
    def test_manifest_and_immutability(self, tmp_path, monkeypatch):
        from pyfia.downloader import client as client_module

        monkeypatch.setattr(client_module.requests, "Session", _DownloadSession)
        folder = snapshot.build(["ri"], tmp_path, release="FIADB_1.9.5.00")
        assert folder.parent.name == "FIADB_1.9.5.00"
        manifest = json.loads((folder / "manifest.json").read_text())
        assert manifest["fiadb_versions"] == ["FIADB_1.9.5.00"]
        assert manifest["failed"] == {}
        assert manifest["builder"]["package"] == "pyfia"
        ri = manifest["states"]["RI"]
        assert ri["most_recent_eval_grp"] == "442025"
        assert ri["table_rows"]["PLOT"] == 2
        assert "PYFIA_PROVENANCE" not in ri["table_rows"]
        assert [a["url"] for a in ri["archives"]] == list(_FILES)
        assert ri["archives"][0]["datamart_before"]["last_modified"] == DEC_04
        assert "members_crc32" in ri["archives"][0]
        for name in ("RI.duckdb", "manifest.json"):
            assert not (folder / name).stat().st_mode & stat.S_IWUSR
        assert not (folder / ".staging").exists()
        with pytest.raises(FileExistsError):
            snapshot.build(["RI"], tmp_path, release="FIADB_1.9.5.00")

    def test_release_mismatch_fails_and_keeps_a_partial_manifest(
        self, tmp_path, monkeypatch
    ):
        from pyfia.downloader import client as client_module

        monkeypatch.setattr(client_module.requests, "Session", _DownloadSession)
        with pytest.raises(RuntimeError, match="1 of 1 states failed"):
            snapshot.build(["RI"], tmp_path, release="FIADB_1.9.6.00")
        folder = next((tmp_path / "FIADB_1.9.6.00").iterdir())
        assert not (folder / "manifest.json").exists()
        partial = json.loads((folder / "manifest.partial.json").read_text())
        assert "FIADB_1.9.5.00" in partial["failed"]["RI"]


# ---------------------------------------------------------------------------
# Regressions from review
# ---------------------------------------------------------------------------


class TestReviewRegressions:
    def test_render_without_labels(self):
        report = compare(_now(), _now())  # raw observations carry no label
        assert "No change on DataMart" in render_markdown(report)

    def test_diff_reports_a_state_in_only_one_snapshot(self):
        before, after = _manifest(), _manifest()
        del after["states"]["TN"]
        report = diff_manifests(before, after)
        assert report["changed"] is True
        assert report["databases"]["missing"] == ["TN"]
        assert "In only one snapshot: TN" in render_markdown(report)

    def test_unmapped_territories_stay_out_of_a_state_check(self):
        palau = {
            "statecd": 70,
            "state": None,
            "territory": "Palau",
            "date": "2026-12-01",
            "notes": "Addition of 702025 data",
        }
        before = _now()
        after = _now(update_history=before["update_history"] + [palau])
        assert compare(before, after, states=["RI"])["changed"] is False
        assert compare(before, after)["signals"]["update_history"]["entries"] == [palau]

    def test_archive_without_a_date_uses_the_snapshot_date(self):
        manifest = _manifest()
        manifest["states"]["TN"]["archives"][0]["datamart_before"]["last_modified"] = (
            None
        )
        obs = observation_from_manifest(manifest)
        assert obs["history_since"]["TN"] == "2026-11-20"

    def test_long_report_fits_a_limit(self):
        now = _now()
        members = {f"TN_T{i:03d}.csv": i for i in range(300)}
        now["archives"]["TN"]["members"] = members
        report = compare(observation_from_manifest(_manifest()), now)
        full = render_markdown(report)
        short = render_markdown(report, limit=2000)
        assert len(full) > 2000 >= len(short)
        assert "more tables" in short or "cut short" in short

    def test_short_range_reply_raises(self):
        body = _big_zip()

        class Short(_RangeSession):
            def get(self, url, headers=None, **kwargs):
                r = super().get(url, headers=headers, **kwargs)
                if not headers["Range"].startswith("bytes=-"):
                    r.content = r.content[:10]
                return r

        with pytest.raises(DataMartError, match="range reply"):
            datamart.read_archive("RI", session=Short(body))
