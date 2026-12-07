---
name: pr-checks
description: How to verify a change in pyFIA end to end before opening a PR: CI's unit tests, mypy and ruff, the pre-commit format gate, a real DataMart download through the estimators, and EVALIDator validation when estimates change. Run it before every PR; the PR's `Verified by:` line reports what it showed.
---

# Verify a change in pyFIA

Setup once per clone or worktree: `uv sync --extra dev` and `uv run pre-commit install`.

## Fast checks (every change; CI runs the first three on Python 3.11–3.14)
- `uv run pytest tests/unit -q`: unit tests, including the committed Alabama FIADB fixture; passes with 0 failed (about 1,220 pass, 9 skip). About 25 s.
- `uv run mypy src/pyfia/`: passes on `Success: no issues found`. About 10 s.
- `uv run ruff check src/pyfia/`: passes on `All checks passed!`.
- `uv run ruff format --check src/pyfia tests`: CI doesn't check formatting, so this (or the pre-commit hook) is the only format gate.
- `uv run pytest tests/integration -q`: fixture-backed integration tests; under 1 s.

## End-to-end check (a library: real input, known answer)
1. `uv run pytest tests/e2e -m "" -q`: downloads Rhode Island from FIA DataMart, builds the DuckDB, opens it with `FIA` and runs `area()`. Passes with 7 passed, 1 skipped. About 90 s; needs network.
2. For a change to the downloader or the snapshot tooling, also run it on RI into a temp folder: `uv run pyfia-snapshot build --states RI --root <tmp>` (about 30 s; writes `<tmp>/<release>/<date>/RI.duckdb` and `manifest.json`), then `uv run pyfia-snapshot check --against <tmp>/<release>/<date>/manifest.json`, which should report no change on every signal.

## When the change touches estimates
- Compare with EVALIDator, the known answer: `PYFIA_DATABASE_PATH=$HOME/Data/fiadb/GA.duckdb uv run pytest tests/validation/<file>.py -m "" -q` for the estimator's file (`test_area.py` passes 2 in about 3 s). `make validate` runs them all; it calls the EVALIDator API.
- For a refactor, diff output before and after per CLAUDE.md "Regression guardrails" (drop `*_SE`/`*_VARIANCE`/`*_CV`, round to 8 significant figures), never by hashing.

## When the change touches the public API or its docstrings
- `./scripts/gen_api_docs.sh` and commit the regenerated `docs/api/*.mdx`; update the "API Reference" tab in `docs/docs.json` if a page is added or removed. On a clean main the script only appends a trailing blank line to about 13 pages; `git checkout -- docs/` those if nothing else changed.

## Needs
- Network for `tests/e2e` (FIA DataMart) and for `make validate` (EVALIDator API). No credentials.
- A full state database for validation, such as `$HOME/Data/fiadb/GA.duckdb`; build one with `pyfia.download("GA")` if there is none.

## Known gaps
- `make test` and plain `uv run pytest` deselect `slow` and `network`, so the e2e and validation suites never run in CI.

## Report
End the PR body with: `Verified by: <fast checks> pass; <end-to-end check and what it showed>`, or `none` and why. Once the PR's independent review is done, a `Reviewed by:` line goes just above it: who reviewed, what they found and what was fixed, or `none` and why.
