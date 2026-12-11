"""
Dated FIADB snapshots, and a check for changes on FIA DataMart.

FIA DataMart can change FIADB data within a release without changing the
release label, and it sends no notices. This module builds dated,
immutable snapshots that record where their data came from, and compares
DataMart, or another snapshot, with them.

- :func:`build` downloads states into ``<root>/<release>/<date>/`` with a
  ``manifest.json``.
- :func:`check` reads what DataMart publishes now and reports what changed
  since a snapshot, or since an earlier observation.
- :func:`diff` compares two snapshot manifests.

The same commands run from the shell as ``pyfia-snapshot build``, ``check``
and ``diff``.

Examples
--------
>>> from pyfia import snapshot
>>> folder = snapshot.build(["RI"], "~/fiadb/snapshots")
>>> report = snapshot.check(folder / "manifest.json")
>>> report["changed"]
False
>>> print(snapshot.render_markdown(report))
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pyfia.snapshot.build import build
from pyfia.snapshot.compare import (
    compare,
    diff_manifests,
    load_reference,
    merge_for_baseline,
    observation_from_manifest,
    render_markdown,
)
from pyfia.snapshot.datamart import (
    DataMartError,
    observe,
    parse_update_history,
    read_archive,
)


def check(
    against: str | Path | dict[str, Any] | None,
    states: list[str] | None = None,
    max_workers: int = 4,
) -> dict[str, Any]:
    """
    Report what DataMart changed since a snapshot or an earlier observation.

    Each signal (release, evaluation groups, update history, table contents)
    is reported with what changed and the tables it touches; deciding
    whether a change matters is left to the reader.

    Parameters
    ----------
    against : str, Path, dict or None
        A snapshot's ``manifest.json``, an observation saved from an earlier
        check, or either already loaded with :func:`load_reference`. None
        observes DataMart without comparing.
    states : list of str, optional
        States to check. Defaults to the snapshot's states; against an
        observation, or None, every state DataMart lists.
    max_workers : int, default 4
        Archives read at once.

    Returns
    -------
    dict
        The :func:`compare` report, with the new observation under
        ``"observation"`` so it can be saved as the next baseline.
    """
    reference = load_reference(against) if isinstance(against, (str, Path)) else against
    if states is None and reference is not None:
        if reference.get("kind") != "pyfia-datamart-observation":
            states = reference.get("states")
    now = observe(states=states, max_workers=max_workers)
    if reference is None:
        # Nothing to compare with: report the observation against itself,
        # so every signal reads its current state and nothing as changed.
        report = compare(now, now, states)
        report["before"] = {
            "label": "nothing earlier (this is the first observation)",
            "observed_utc": None,
        }
    else:
        report = compare(reference, now, states)
    report["observation"] = now
    return report


def diff(
    before: str | Path, after: str | Path, states: list[str] | None = None
) -> dict[str, Any]:
    """
    Compare two snapshot manifests.

    Parameters
    ----------
    before, after : str or Path
        Paths to two ``manifest.json`` files.
    states : list of str, optional
        States to compare. Defaults to the states in both.

    Returns
    -------
    dict
        The report of :func:`pyfia.snapshot.compare.diff_manifests`.
    """
    return diff_manifests(
        json.loads(Path(before).read_text()),
        json.loads(Path(after).read_text()),
        states,
    )


__all__ = [
    "DataMartError",
    "build",
    "check",
    "compare",
    "diff",
    "diff_manifests",
    "load_reference",
    "merge_for_baseline",
    "observation_from_manifest",
    "observe",
    "parse_update_history",
    "read_archive",
    "render_markdown",
]
