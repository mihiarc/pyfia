"""
Compare a snapshot or an earlier observation of DataMart with another one.

The comparison reports each change and the tables it touches. It doesn't
judge whether a change matters: whether to build a new snapshot depends on
which tables and states a user reads.
"""

from __future__ import annotations

import json
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

from pyfia.snapshot.datamart import (
    OBSERVATION_KIND,
    REFERENCE_ARCHIVE,
    archive_key,
)

REPORT_KIND = "pyfia-datamart-report"

NO_CHANGE, CHANGED, UNAVAILABLE = "no change", "changed", "unavailable"


def _http_date(value: str | None) -> str | None:
    """``YYYY-MM-DD`` of an HTTP date, in UTC."""
    if not value:
        return None
    try:
        return parsedate_to_datetime(value).date().isoformat()
    except (TypeError, ValueError):
        return None


def _http_time(value: str | None) -> float:
    try:
        return parsedate_to_datetime(value).timestamp() if value else 0.0
    except (TypeError, ValueError):
        return 0.0


def observation_from_manifest(manifest: dict[str, Any]) -> dict[str, Any]:
    """
    Express a snapshot manifest as an observation of DataMart.

    The release, evaluation groups and archives are those the snapshot was
    built from. The manifest holds no update history; instead each state's
    ``history_since`` is the date of its archive on DataMart, so entries
    logged on or after it may postdate the snapshot.
    """
    states = manifest.get("states", {})
    archives: dict[str, Any] = {}
    since: dict[str, str] = {}
    created = None
    for st, entry in sorted(states.items()):
        created = created or entry.get("fiadb_version_created")
        for a in entry.get("archives", []):
            key = archive_key(a["url"])
            if key is None:
                continue
            before = a.get("datamart_before") or {}
            record = {
                "url": a["url"],
                "last_modified": before.get("last_modified"),
                "content_length": before.get("content_length", a.get("bytes")),
                "etag": before.get("etag"),
                "members": a.get("members", {}),
                "members_crc32": a.get("members_crc32"),
            }
            if key == st:
                since[st] = (
                    _http_date(record["last_modified"])
                    or str(manifest.get("created_utc") or "")[:10]
                )
            # Each state's build downloaded the reference archive; keep the
            # newest copy.
            old = archives.get(key)
            if old is None or _http_time(record["last_modified"]) > _http_time(
                old["last_modified"]
            ):
                archives[key] = record
    versions = manifest.get("fiadb_versions") or []
    return {
        "kind": "pyfia-snapshot-manifest",
        "label": f"snapshot {manifest.get('snapshot', '?')}",
        "observed_utc": manifest.get("created_utc"),
        "release": {"version": max(versions), "created": created} if versions else None,
        "eval_grps": {
            st: e.get("most_recent_eval_grp")
            for st, e in states.items()
            if e.get("most_recent_eval_grp") is not None
        },
        "update_history": None,
        "history_since": since,
        "archives": archives,
        "states": sorted(states),
        "errors": {},
    }


def load_reference(path: str | Path) -> dict[str, Any]:
    """
    Read a snapshot manifest or a saved observation as an observation.

    Parameters
    ----------
    path : str or Path
        A snapshot's ``manifest.json``, or an observation saved by
        ``pyfia-snapshot check --save-observation``.
    """
    data: dict[str, Any] = json.loads(Path(path).read_text())
    if data.get("kind") == OBSERVATION_KIND:
        data.setdefault("label", "the earlier observation")
        return data
    if "states" in data and "fiadb_versions" in data:
        return observation_from_manifest(data)
    raise ValueError(f"{path} is neither a snapshot manifest nor an observation")


def merge_for_baseline(
    new: dict[str, Any], old: dict[str, Any] | None
) -> dict[str, Any]:
    """
    The observation to keep as next time's baseline.

    A signal or archive that couldn't be read this time keeps its earlier
    value, so a failed request doesn't make next week's check report
    everything as new.
    """
    if not old:
        return new
    merged = dict(new)
    for key in ("release", "eval_grps", "update_history"):
        if merged.get(key) is None:
            merged[key] = old.get(key)
    archives = dict(old.get("archives") or {})
    archives.update(new.get("archives") or {})
    merged["archives"] = archives
    return merged


def _table_name(member: str, archive: str) -> str:
    name = member.rsplit("/", 1)[-1]
    if name.lower().endswith(".csv"):
        name = name[:-4]
    prefix = f"{archive}_"
    if archive != REFERENCE_ARCHIVE and name.upper().startswith(prefix):
        name = name[len(prefix) :]
    return name.upper()


def _compare_archive(
    key: str, before: dict[str, Any], after: dict[str, Any]
) -> dict[str, Any]:
    b_sizes, a_sizes = before.get("members") or {}, after.get("members") or {}
    b_crc, a_crc = before.get("members_crc32"), after.get("members_crc32")
    use_crc = bool(b_crc) and bool(a_crc)
    tables = []
    for member in sorted(set(b_sizes) | set(a_sizes)):
        name = _table_name(member, key)
        if member not in a_sizes:
            tables.append(
                {
                    "table": name,
                    "change": "removed",
                    "before_bytes": b_sizes[member],
                    "after_bytes": None,
                }
            )
        elif member not in b_sizes:
            tables.append(
                {
                    "table": name,
                    "change": "added",
                    "before_bytes": None,
                    "after_bytes": a_sizes[member],
                }
            )
        elif b_sizes[member] != a_sizes[member] or (
            use_crc and b_crc.get(member) != a_crc.get(member)  # type: ignore[union-attr]
        ):
            tables.append(
                {
                    "table": name,
                    "change": "changed",
                    "before_bytes": b_sizes[member],
                    "after_bytes": a_sizes[member],
                }
            )
    return {
        "archive": key,
        "url": after.get("url") or before.get("url"),
        "before_last_modified": before.get("last_modified"),
        "after_last_modified": after.get("last_modified"),
        "rewritten": before.get("last_modified") != after.get("last_modified")
        or before.get("content_length") != after.get("content_length"),
        "compared_by": "size and CRC-32" if use_crc else "size",
        "tables": tables,
    }


def compare(
    before: dict[str, Any],
    after: dict[str, Any],
    states: list[str] | None = None,
) -> dict[str, Any]:
    """
    Report what changed between two observations of DataMart.

    Parameters
    ----------
    before : dict
        The reference: an observation, or a manifest read with
        :func:`load_reference`.
    after : dict
        The newer observation.
    states : list of str, optional
        States to compare. Defaults to the reference's states, so a check
        against a snapshot covers the snapshot's states.

    Returns
    -------
    dict
        ``changed`` (bool) and, under ``signals``, one entry per signal with
        its ``status`` (``"no change"``, ``"changed"`` or ``"unavailable"``)
        and what changed: ``release``, ``evaluations``, ``update_history``
        and ``tables``.
    """
    scope = sorted(
        s.upper() for s in (states or before.get("states") or after.get("states") or [])
    )
    signals: dict[str, Any] = {}

    # Release
    b_rel, a_rel = before.get("release"), after.get("release")
    if b_rel is None or a_rel is None:
        signals["release"] = {"status": UNAVAILABLE, "before": b_rel, "after": a_rel}
    else:
        same = b_rel.get("version") == a_rel.get("version")
        signals["release"] = {
            "status": NO_CHANGE if same else CHANGED,
            "before": b_rel,
            "after": a_rel,
        }

    # Evaluation groups
    b_ev, a_ev = before.get("eval_grps"), after.get("eval_grps")
    if b_ev is None or a_ev is None:
        signals["evaluations"] = {"status": UNAVAILABLE, "changes": []}
    else:
        changes = [
            {"state": st, "before": b_ev.get(st), "after": a_ev.get(st)}
            for st in scope
            if (st in b_ev or st in a_ev) and b_ev.get(st) != a_ev.get(st)
        ]
        signals["evaluations"] = {
            "status": CHANGED if changes else NO_CHANGE,
            "changes": changes,
        }

    # Update history
    a_hist = after.get("update_history")
    if a_hist is None:
        signals["update_history"] = {"status": UNAVAILABLE, "entries": []}
    elif before.get("update_history") is not None:
        seen = {(e["statecd"], e["date"], e["notes"]) for e in before["update_history"]}
        wanted = set(scope)
        # Entries for codes pyFIA doesn't map to a state (FM, MH, PW) belong
        # to no state's scope, so they're reported only for a whole check.
        everything = states is None
        new = [
            e
            for e in a_hist
            if (e["statecd"], e["date"], e["notes"]) not in seen
            and (e["state"] in wanted or (e["state"] is None and everything))
        ]
        signals["update_history"] = {
            "status": CHANGED if new else NO_CHANGE,
            "entries": new,
        }
    elif before.get("history_since") is not None:
        since = before["history_since"]
        new = [
            e for e in a_hist if e["state"] in since and e["date"] >= since[e["state"]]
        ]
        signals["update_history"] = {
            "status": CHANGED if new else NO_CHANGE,
            "entries": new,
            "note": "entries dated on or after the day DataMart wrote each state's archive",
        }
    else:
        signals["update_history"] = {"status": UNAVAILABLE, "entries": []}

    # Table contents
    b_arc, a_arc = before.get("archives") or {}, after.get("archives") or {}
    changes, rewritten, unavailable = [], [], []
    for key in scope + [REFERENCE_ARCHIVE]:
        if key not in b_arc and key not in a_arc:
            continue
        if key not in a_arc or key not in b_arc:
            if key in a_arc and not before.get("errors", {}).get(f"archive {key}"):
                changes.append(
                    _compare_archive(key, {"members": {}}, a_arc[key])
                    | {"new_archive": True}
                )
            else:
                unavailable.append(key)
            continue
        result = _compare_archive(key, b_arc[key], a_arc[key])
        if result["tables"]:
            changes.append(result)
        elif result["rewritten"]:
            rewritten.append(key)
    signals["tables"] = {
        # An archive not read is never reported as "no change".
        "status": CHANGED if changes else (UNAVAILABLE if unavailable else NO_CHANGE),
        "changes": changes,
        "rewritten_unchanged": rewritten,
        "unavailable": unavailable,
    }

    changed = any(s["status"] == CHANGED for s in signals.values())
    return {
        "kind": REPORT_KIND,
        "before": {
            "label": before.get("label"),
            "observed_utc": before.get("observed_utc"),
        },
        "after": {
            "label": after.get("label", "DataMart now"),
            "observed_utc": after.get("observed_utc"),
        },
        "states": scope,
        "changed": changed,
        "signals": signals,
        "errors": after.get("errors", {}),
    }


def diff_manifests(
    before: dict[str, Any],
    after: dict[str, Any],
    states: list[str] | None = None,
) -> dict[str, Any]:
    """
    Compare two snapshot manifests.

    Parameters
    ----------
    before, after : dict
        Two manifests, as read from ``manifest.json``.
    states : list of str, optional
        States to compare. Defaults to the states in both.

    Returns
    -------
    dict
        The :func:`compare` report of the data each snapshot was built
        from, without the update history (manifests don't hold it), plus
        ``table_rows``: tables whose row count differs between the built
        databases, and ``databases``: states whose database file differs.
    """
    b_states, a_states = before.get("states", {}), after.get("states", {})
    scope = (
        sorted(s.upper() for s in states)
        if states
        else sorted(set(b_states) | set(a_states))
    )
    report = compare(
        observation_from_manifest(before), observation_from_manifest(after), scope
    )
    report["signals"].pop("update_history", None)

    rows, files, missing = [], [], []
    for st in scope:
        b, a = b_states.get(st), a_states.get(st)
        if b is None or a is None:
            missing.append(st)
            continue
        if b.get("sha256") != a.get("sha256"):
            files.append(
                {
                    "state": st,
                    "before_sha256": b.get("sha256"),
                    "after_sha256": a.get("sha256"),
                    "before_pyfia": b.get("pyfia_version"),
                    "after_pyfia": a.get("pyfia_version"),
                }
            )
        b_rows, a_rows = b.get("table_rows", {}), a.get("table_rows", {})
        for t in sorted(set(b_rows) | set(a_rows)):
            if b_rows.get(t) != a_rows.get(t):
                rows.append(
                    {
                        "state": st,
                        "table": t,
                        "before": b_rows.get(t),
                        "after": a_rows.get(t),
                    }
                )
    report["signals"]["table_rows"] = {
        "status": CHANGED if rows else NO_CHANGE,
        "changes": rows,
    }
    report["databases"] = {"differ": files, "missing": missing}
    report["before"] = {
        "label": f"snapshot {before.get('snapshot', '?')}",
        "observed_utc": before.get("created_utc"),
    }
    report["after"] = {
        "label": f"snapshot {after.get('snapshot', '?')}",
        "observed_utc": after.get("created_utc"),
    }
    report["changed"] = any(
        s["status"] == CHANGED for s in report["signals"].values()
    ) or bool(missing)
    return report


_SIGNAL_TITLES = {
    "release": "FIADB release",
    "evaluations": "Evaluation groups",
    "update_history": "Update history",
    "tables": "Table contents",
    "table_rows": "Table row counts",
}


def _fmt_bytes(n: int | None) -> str:
    return "none" if n is None else f"{n:,}"


def _states_phrase(states: list[str]) -> str:
    if not states:
        return "no states"
    if len(states) == 1:
        return f"1 state ({states[0]})"
    return f"{len(states)} states ({', '.join(states)})"


def render_markdown(report: dict[str, Any], limit: int | None = None) -> str:
    """
    The report as Markdown, for a terminal, an issue or a PR comment.

    Parameters
    ----------
    report : dict
        A :func:`compare` or :func:`diff_manifests` report.
    limit : int, optional
        Most characters to return. A longer report lists at most ten changed
        tables per archive, and if it is still too long it is cut short with
        a note; GitHub, for one, refuses an issue over 65,536 characters.
    """
    text = _render(report, max_tables=None)
    if limit is None or len(text) <= limit:
        return text
    text = _render(report, max_tables=10)
    if len(text) <= limit:
        return text
    note = "\n\n*The report was cut short here; the full report is in the JSON.*\n"
    return text[: limit - len(note)] + note


def _render(report: dict[str, Any], max_tables: int | None) -> str:
    sig = report["signals"]
    before, after = report["before"], report["after"]
    head = "DataMart changed" if report["changed"] else "No change on DataMart"
    b_label, a_label = before.get("label") or "", after.get("label") or ""
    if b_label.startswith("nothing earlier"):
        head = "DataMart observed; nothing earlier to compare with"
    if b_label.startswith("snapshot") and a_label.startswith("snapshot"):
        head = (
            "The snapshots differ"
            if report["changed"]
            else "The snapshots hold the same data"
        )
    lines = [
        f"## {head}",
        "",
        f"Compared {a_label or 'DataMart now'} ({after.get('observed_utc')}) with "
        f"{b_label or 'the reference'}"
        + (f" ({before['observed_utc']})" if before.get("observed_utc") else "")
        + f", for {_states_phrase(report['states'])}.",
        "",
        "| Signal | Status |",
        "|---|---|",
    ]
    for key, title in _SIGNAL_TITLES.items():
        if key not in sig:
            continue
        s = sig[key]
        detail = ""
        if key == "release" and s.get("after"):
            b = (s.get("before") or {}).get("version")
            a = s["after"].get("version")
            detail = f" ({a})" if a == b else f" ({b} → {a})"
        elif key == "evaluations" and s["changes"]:
            detail = f" ({len(s['changes'])} states)"
        elif key == "update_history" and s["entries"]:
            detail = f" ({len(s['entries'])} entries)"
        elif key == "tables" and s["changes"]:
            n = sum(len(c["tables"]) for c in s["changes"])
            detail = f" ({n} tables in {len(s['changes'])} archives)"
        elif key == "table_rows" and s["changes"]:
            detail = f" ({len(s['changes'])} tables)"
        lines.append(f"| {title} | {s['status']}{detail} |")

    ev = sig.get("evaluations", {})
    if ev.get("changes"):
        lines += ["", "### Evaluation groups", ""]
        lines += [
            f"- **{c['state']}**: {c['before'] or 'none'} → {c['after'] or 'none'}"
            for c in ev["changes"]
        ]

    uh = sig.get("update_history", {})
    if uh.get("entries"):
        lines += ["", "### Update history", ""]
        if uh.get("note"):
            lines += [f"Listed: {uh['note']}.", ""]
        for e in sorted(uh["entries"], key=lambda e: (e["date"], e["statecd"])):
            st = e["state"] or str(e["statecd"])
            lines.append(f"- {e['date']} **{st}** ({e['territory']}): {e['notes']}")

    tb = sig.get("tables", {})
    if tb.get("changes"):
        lines += ["", "### Table contents", ""]
        for c in tb["changes"]:
            name = (
                "FIADB_REFERENCE.zip"
                if c["archive"] == REFERENCE_ARCHIVE
                else f"{c['archive']}_CSV.zip"
            )
            lines.append(
                f"**{c['archive']}** (`{name}`, DataMart date {c['before_last_modified'] or 'none'}"
                f" → {c['after_last_modified']}; compared by {c['compared_by']})"
            )
            lines.append("")
            shown = c["tables"] if max_tables is None else c["tables"][:max_tables]
            for t in shown:
                if t["change"] == "changed" and t["before_bytes"] == t["after_bytes"]:
                    lines.append(
                        f"- {t['table']}: content changed, same size ({_fmt_bytes(t['after_bytes'])} bytes)"
                    )
                elif t["change"] == "changed":
                    lines.append(
                        f"- {t['table']}: {_fmt_bytes(t['before_bytes'])} → {_fmt_bytes(t['after_bytes'])} bytes"
                    )
                else:
                    lines.append(f"- {t['table']}: {t['change']}")
            if len(shown) < len(c["tables"]):
                lines.append(f"- and {len(c['tables']) - len(shown)} more tables")
            lines.append("")
    if tb.get("rewritten_unchanged"):
        lines += [
            "",
            "Archives DataMart rewrote with every table unchanged: "
            + ", ".join(tb["rewritten_unchanged"])
            + ".",
        ]

    tr = sig.get("table_rows", {})
    if tr.get("changes"):
        lines += ["", "### Table row counts", ""]
        lines += [
            f"- {c['state']} {c['table']}: {_fmt_bytes(c['before'])} → {_fmt_bytes(c['after'])}"
            for c in tr["changes"]
        ]

    db = report.get("databases")
    if db and (db["differ"] or db["missing"]):
        lines += ["", "### Database files", ""]
        for d in db["differ"]:
            lines.append(
                f"- {d['state']}: the database files differ (pyFIA "
                f"{d['before_pyfia']} → {d['after_pyfia']}); two builds of the "
                "same data differ byte for byte, so compare the rows above"
            )
        if db["missing"]:
            lines.append(f"- In only one snapshot: {', '.join(db['missing'])}")

    unread = dict(report.get("errors") or {})
    for key in tb.get("unavailable", []):
        unread.setdefault(f"archive {key}", "not read on one side")
    if unread:
        lines += ["", "### Not read", ""]
        lines += [f"- {k}: {v}" for k, v in sorted(unread.items())]
    return "\n".join(lines) + "\n"
