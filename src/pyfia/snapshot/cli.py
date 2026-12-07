"""
``pyfia-snapshot``: build FIADB snapshots and check DataMart for changes.

Examples
--------
Build a snapshot of two states::

    pyfia-snapshot build --states RI,CT --root ~/fiadb/snapshots

Check DataMart against it::

    pyfia-snapshot check --against ~/fiadb/snapshots/FIADB_1.9.5.00/2026-12-07/manifest.json

Watch DataMart week to week, keeping each observation as the next baseline::

    pyfia-snapshot check --against baseline.json --save-observation baseline.json

Compare two snapshots::

    pyfia-snapshot diff old/manifest.json new/manifest.json --states RI
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path


def _states(text: str | None) -> list[str] | None:
    if not text:
        return None
    return [s.strip().upper() for s in text.split(",") if s.strip()]


def _write(path: str | None, text: str) -> None:
    if path:
        Path(path).write_text(text)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="pyfia-snapshot",
        description="Build dated FIADB snapshots and check FIA DataMart for changes.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_build = sub.add_parser(
        "build", help="download states into <root>/<release>/<date>/ with a manifest"
    )
    p_build.add_argument("--states", required=True, help="comma-separated, e.g. RI,CT")
    p_build.add_argument("--root", required=True, help="folder that holds snapshots")
    p_build.add_argument("--workers", type=int, default=2, help="states built at once")

    p_check = sub.add_parser(
        "check", help="report what DataMart changed since a snapshot or observation"
    )
    p_check.add_argument(
        "--against",
        help="a snapshot's manifest.json or a saved observation; omit for a first observation",
    )
    p_check.add_argument(
        "--states", help="comma-separated; defaults to the reference's"
    )
    p_check.add_argument("--json", help="write the report as JSON here")
    p_check.add_argument("--markdown", help="write the report as Markdown here")
    p_check.add_argument(
        "--markdown-limit",
        type=int,
        help="shorten the Markdown file to at most this many characters",
    )
    p_check.add_argument(
        "--save-observation",
        help="write what DataMart publishes now here, as the next check's baseline",
    )
    p_check.add_argument("--workers", type=int, default=4, help="archives read at once")

    p_diff = sub.add_parser("diff", help="compare two snapshot manifests")
    p_diff.add_argument("before", help="the earlier manifest.json")
    p_diff.add_argument("after", help="the later manifest.json")
    p_diff.add_argument("--states", help="comma-separated; defaults to states in both")
    p_diff.add_argument("--json", help="write the report as JSON here")
    p_diff.add_argument("--markdown", help="write the report as Markdown here")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    logging.getLogger("pyfia.snapshot").setLevel(logging.INFO)

    from pyfia import snapshot

    if args.command == "build":
        try:
            folder = snapshot.build(
                _states(args.states) or [], args.root, max_workers=args.workers
            )
        except (FileExistsError, RuntimeError) as e:
            print(f"pyfia-snapshot: {e}", file=sys.stderr)
            return 1
        print(folder / "manifest.json")
        return 0

    if args.command == "check":
        reference = None
        if args.against:
            if not Path(args.against).exists():
                print(f"pyfia-snapshot: {args.against} not found", file=sys.stderr)
                return 2
            reference = snapshot.load_reference(args.against)
        report = snapshot.check(
            reference, states=_states(args.states), max_workers=args.workers
        )
        observation = report.pop("observation")
        if args.save_observation:
            old = (
                reference
                if reference and reference.get("kind") == observation["kind"]
                else None
            )
            baseline = snapshot.merge_for_baseline(observation, old)
            _write(args.save_observation, json.dumps(baseline, indent=1) + "\n")
    else:
        report = snapshot.diff(args.before, args.after, _states(args.states))

    markdown = snapshot.render_markdown(report)
    _write(args.json, json.dumps(report, indent=1) + "\n")
    limit = getattr(args, "markdown_limit", None)
    _write(
        args.markdown, snapshot.render_markdown(report, limit) if limit else markdown
    )
    print(markdown)
    return 0


if __name__ == "__main__":
    sys.exit(main())
