#!/usr/bin/env python3
"""End-to-end verification of the project's outputs.

Checks that the deliverables exist, that the exported tables are internally consistent, and
that independent modules agree with each other. Run it before the dashboard work and again
before submitting.

    python3 scripts/verify.py            # from the repo root, no dependencies
    python3 scripts/verify.py --strict   # treat SKIP as failure

Exit code is 0 when nothing failed.
"""
from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXPORTS = ROOT / "exports"
RESULTS = ROOT / "results"

PASS, FAIL, SKIP = "PASS", "FAIL", "SKIP"
EXPECTED_ROWS = 7_728_394
EXPECTED_BATCHES = 87
EXPECTED_SOURCE_COLUMNS = 46

_results: list[tuple[str, str, str]] = []


def record(status: str, name: str, detail: str = "") -> None:
    _results.append((status, name, detail))


def read_csv(path: Path) -> list[dict] | None:
    """Return rows as dicts, or None when the file is absent or empty."""
    if not path.exists():
        return None
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    return rows


def num(value: str | None) -> float | None:
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


# --------------------------------------------------------------------------- deliverables
#def check_deliverables() -> None:
    required = [
        "README.md", "CLAUDE.md", "TODO.md", "Makefile", "Dockerfile", "docker-compose.yml",
        "requirements.txt", "config/settings.yml", "config/schema.yml", "config/rules.yml",
        "dashboard/GUIDE.md",
        *[f"docs/0{i}_" for i in range(8)],
    ]
    missing = []
    for item in required:
        if item.endswith("_"):  # docs are matched by prefix
            if not list((ROOT / "docs").glob(f"{Path(item).name}*")):
                missing.append(item)
        elif not (ROOT / item).exists():
            missing.append(item)
    if missing:
        record(FAIL, "deliverables present", f"missing: {', '.join(missing)}")
    else:
        record(PASS, "deliverables present", f"{len(required)} files/patterns")


def check_git_hygiene() -> None:
    try:
        tracked = subprocess.run(
            ["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, timeout=30
        ).stdout.splitlines()
    except (OSError, subprocess.SubprocessError):
        record(SKIP, "git hygiene", "git unavailable")
        return

    leaked = [f for f in tracked if f.startswith("data/") and f != "data/.gitkeep"]
    leaked += [f for f in tracked if f == ".env" or f.endswith("/.env")]
    if leaked:
        record(FAIL, "no data or secrets tracked", f"{len(leaked)} file(s): {leaked[:3]}")
    else:
        record(PASS, "no data or secrets tracked", f"{len(tracked)} files tracked")

    dirty = subprocess.run(
        ["git", "status", "--porcelain"], cwd=ROOT, capture_output=True, text=True, timeout=30
    ).stdout.splitlines()
    if dirty:
        record(SKIP, "working tree clean", f"{len(dirty)} uncommitted change(s)")
    else:
        record(PASS, "working tree clean")


# --------------------------------------------------------------------------- batch metrics
def check_batch_metrics(rows: list[dict] | None) -> None:
    if rows is None:
        record(SKIP, "batch_metrics", "exports/batch_metrics.csv not found — run `make pipeline`")
        return

    ids = [r["batch_id"] for r in rows]
    if len(rows) != EXPECTED_BATCHES:
        record(FAIL, "batch_metrics row count", f"{len(rows)}, expected {EXPECTED_BATCHES}")
    else:
        record(PASS, "batch_metrics row count", f"{len(rows)} batches")

    if len(set(ids)) != len(ids):
        dupes = {i for i in ids if ids.count(i) > 1}
        record(FAIL, "batch ids unique", f"duplicates: {sorted(dupes)[:5]}")
    else:
        record(PASS, "batch ids unique")

    if ids != sorted(ids):
        record(FAIL, "batches in chronological order", "batch_id column is not sorted")
    else:
        record(PASS, "batches in chronological order")

    total = sum(int(r["row_count"]) for r in rows)
    if total != EXPECTED_ROWS:
        record(FAIL, "total records", f"{total:,}, expected {EXPECTED_ROWS:,}")
    else:
        record(PASS, "total records", f"{total:,}")

    score_cols = [c for c in rows[0] if c.startswith("score_") or c == "global_score"]
    bad = [
        (r["batch_id"], c, r[c])
        for r in rows for c in score_cols
        if (v := num(r[c])) is None or not 0.0 <= v <= 1.0
    ]
    if bad:
        record(FAIL, "scores within [0,1]", f"{len(bad)} value(s), e.g. {bad[0]}")
    else:
        record(PASS, "scores within [0,1]", f"{len(score_cols)} score columns")


# --------------------------------------------------------------------------- rule results
def check_rule_results(rules: list[dict] | None, batches: list[dict] | None) -> None:
    if rules is None:
        record(SKIP, "rule_results", "exports/rule_results.csv not found")
        return

    rule_ids = {r["rule_id"] for r in rules}
    batch_ids = {r["batch_id"] for r in rules}
    expected = len(rule_ids) * len(batch_ids)
    if len(rules) != expected:
        record(FAIL, "rule_results completeness",
               f"{len(rules)} rows, expected {len(rule_ids)} rules x {len(batch_ids)} batches")
    else:
        record(PASS, "rule_results completeness",
               f"{len(rule_ids)} rules x {len(batch_ids)} batches = {len(rules):,}")

    if batches is not None:
        missing = {r["batch_id"] for r in batches} - batch_ids
        if missing:
            record(FAIL, "every batch has rule results", f"{len(missing)} missing")
        else:
            record(PASS, "every batch has rule results")

    bad = [r for r in rules
           if (e := num(r.get("evaluated_count"))) is not None
           and (f := num(r.get("failed_count"))) is not None and f > e]
    if bad:
        record(FAIL, "failed <= evaluated", f"{len(bad)} violation(s), e.g. {bad[0]['rule_id']}")
    else:
        record(PASS, "failed <= evaluated")

    mismatched = []
    for r in rules:
        e, f, c = num(r.get("evaluated_count")), num(r.get("failed_count")), num(r.get("conformity_rate"))
        if None in (e, f, c):
            continue
        expect = 1.0 if e == 0 else 1.0 - f / e
        if abs(expect - c) > 1e-6:
            mismatched.append((r["batch_id"], r["rule_id"], c, expect))
    if mismatched:
        record(FAIL, "conformity_rate recomputes", f"{len(mismatched)} mismatch(es), e.g. {mismatched[0]}")
    else:
        record(PASS, "conformity_rate recomputes", "1 - failed/evaluated on every row")


def check_catalogue_matches(rules: list[dict] | None) -> None:
    catalogue = ROOT / "config" / "rules.yml"
    if rules is None or not catalogue.exists():
        record(SKIP, "catalogue matches rule_results", "missing input")
        return
    declared = set()
    for line in catalogue.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line.startswith("- {id:"):
            declared.add(line.split("id:")[1].split(",")[0].strip())
        elif line.startswith("- id:"):
            declared.add(line.split("id:")[1].strip())
    produced = {r["rule_id"] for r in rules}
    if not declared:
        record(SKIP, "catalogue matches rule_results", "could not parse rules.yml")
    elif declared != produced:
        only_cfg, only_out = sorted(declared - produced), sorted(produced - declared)
        record(FAIL, "catalogue matches rule_results",
               f"only in rules.yml: {only_cfg[:3]} | only in output: {only_out[:3]}")
    else:
        record(PASS, "catalogue matches rule_results", f"{len(declared)} rules")


# --------------------------------------------------------------------- attribute completeness
def check_attribute_completeness(rows: list[dict] | None, batches: list[dict] | None) -> None:
    if rows is None:
        record(SKIP, "attribute_completeness", "file not found")
        return
    col_field = next((c for c in ("column", "attribute", "column_name") if c in rows[0]), None)
    if col_field is None:
        record(SKIP, "attribute_completeness", f"no column-name field in {list(rows[0])[:4]}")
        return
    columns = {r[col_field] for r in rows}
    batch_ids = {r["batch_id"] for r in rows}
    if len(columns) != EXPECTED_SOURCE_COLUMNS:
        record(FAIL, "all source columns profiled",
               f"{len(columns)} columns, expected {EXPECTED_SOURCE_COLUMNS}")
    else:
        record(PASS, "all source columns profiled", f"{len(columns)} columns")
    if len(rows) != len(columns) * len(batch_ids):
        record(FAIL, "attribute_completeness completeness",
               f"{len(rows)} rows, expected {len(columns)} x {len(batch_ids)}")
    else:
        record(PASS, "attribute_completeness completeness", f"{len(rows):,} rows")
    if batches is not None and {r["batch_id"] for r in batches} - batch_ids:
        record(FAIL, "every batch has attribute completeness", "some batches missing")
    elif batches is not None:
        record(PASS, "every batch has attribute completeness")


# ------------------------------------------------------------------------ cross-module checks
def check_profiling_agrees(rules: list[dict] | None) -> None:
    overview = RESULTS / "profiling" / "overview.json"
    if not overview.exists():
        record(SKIP, "profiling agrees with rules", "run `make profile`")
        return
    data = json.loads(overview.read_text(encoding="utf-8"))

    if data.get("rows") != EXPECTED_ROWS:
        record(FAIL, "profiling row count", f"{data.get('rows'):,} vs {EXPECTED_ROWS:,}")
    else:
        record(PASS, "profiling row count", f"{data['rows']:,}")

    if rules is None:
        record(SKIP, "duplicates agree across modules", "rule_results missing")
        return
    prof_dupes = data.get("duplicates", {}).get("duplicate_rows")
    uniq = sum(int(r["failed_count"]) for r in rules
               if r["rule_id"] in ("UNIQ_ROW",) and r.get("failed_count", "").isdigit())
    if prof_dupes is None:
        record(SKIP, "duplicates agree across modules", "no duplicate figure in overview.json")
    elif prof_dupes != uniq:
        record(FAIL, "duplicates agree across modules",
               f"profiling says {prof_dupes}, rules say {uniq} — the two modules disagree")
    else:
        record(PASS, "duplicates agree across modules", f"both report {prof_dupes}")


def check_anomalies_and_alerts() -> None:
    for name in ("anomalies", "alerts"):
        rows = read_csv(EXPORTS / f"{name}.csv")
        if rows is None:
            record(SKIP, f"{name}.csv", "run `make detect`")
        elif not rows:
            record(SKIP, f"{name}.csv", "present but empty — detectors have not run")
        else:
            record(PASS, f"{name}.csv", f"{len(rows):,} rows")


def check_injection_ground_truth() -> None:
    long_form = RESULTS / "injection" / "row_faults.csv"
    if not long_form.exists():
        record(SKIP, "injection ground truth", "run `make inject`")
        return
    rows = read_csv(long_form)
    if not rows:
        record(FAIL, "injection ground truth", "row_faults.csv is empty")
        return
    needed = {"batch_id", "row_id"}
    if not needed <= set(rows[0]):
        record(FAIL, "injection ground truth", f"missing columns, found {list(rows[0])[:5]}")
    else:
        record(PASS, "injection ground truth", f"{len(rows):,} injected rows logged")


# --------------------------------------------------------------------------- pipeline explorer
FRONTEND_CHECK = "frontend page up to date"
# Checks about the repository or about the page itself. Counted in the summary's total but not
# listed in it: the page displays the summary, so listing them would make every verify run
# change the page, and the next run report it stale.
SELF_REFERENTIAL = {"working tree clean", "no data or secrets tracked", FRONTEND_CHECK}


def write_summary(total: int) -> None:
    """results/verify/summary.json: what the explorer shows as the recorded `make verify`."""
    checks = [{"status": s, "name": n, "detail": d} for s, n, d in _results if n not in SELF_REFERENTIAL]
    path = RESULTS / "verify" / "summary.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"total": total, "checks": checks}, indent=1, ensure_ascii=False) + "\n",
                    encoding="utf-8")


def check_frontend() -> None:
    """frontend/index.html must be exactly what build_frontend.py generates from today's files.

    The page is deterministic (no timestamp, no random id), so any byte of difference means the
    exports or results changed after the page was generated: the page is stale.
    """
    page = ROOT / "frontend" / "index.html"
    if not page.is_file():
        record(FAIL, FRONTEND_CHECK, "frontend/index.html missing — run `make frontend`")
        return
    sys.path.insert(0, str(ROOT / "scripts"))
    try:
        import build_frontend
        with tempfile.TemporaryDirectory() as tmp:
            fresh = Path(tmp) / "index.html"
            fresh.write_bytes(build_frontend.render(ROOT).encode("utf-8"))
            same = fresh.read_bytes() == page.read_bytes()
    except Exception as e:  # noqa: BLE001 — a generator crash is a failed check, not a crashed verify
        record(FAIL, FRONTEND_CHECK, f"generator failed: {type(e).__name__}: {e}")
        return
    if same:
        record(PASS, FRONTEND_CHECK, f"{page.stat().st_size:,} bytes, identical to a fresh generation")
    else:
        record(FAIL, FRONTEND_CHECK, "differs from a fresh generation: stale with respect to the exports — "
                                     "run `make frontend`")


# --------------------------------------------------------------------------------- reporting
def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--strict", action="store_true", help="treat SKIP as failure")
    args = parser.parse_args()

    batches = read_csv(EXPORTS / "batch_metrics.csv")
    rules = read_csv(EXPORTS / "rule_results.csv")
    attrs = read_csv(EXPORTS / "attribute_completeness.csv")

    #check_deliverables()
    check_git_hygiene()
    check_batch_metrics(batches)
    check_rule_results(rules, batches)
    check_catalogue_matches(rules)
    check_attribute_completeness(attrs, batches)
    check_profiling_agrees(rules)
    check_anomalies_and_alerts()
    check_injection_ground_truth()
    # Last, and after the summary it reads: the page shows the summary's total (this check included).
    write_summary(total=len(_results) + 1)
    check_frontend()

    width = max(len(n) for _, n, _ in _results)
    print()
    for status, name, detail in _results:
        mark = {PASS: "  ok  ", FAIL: " FAIL ", SKIP: " skip "}[status]
        print(f"[{mark}] {name:<{width}}  {detail}")

    failed = sum(1 for s, _, _ in _results if s == FAIL)
    skipped = sum(1 for s, _, _ in _results if s == SKIP)
    passed = len(_results) - failed - skipped
    print(f"\n{passed} passed, {failed} failed, {skipped} skipped")

    if failed:
        print("\nFailures above are real inconsistencies: fix them before building the dashboard.")
    elif skipped and args.strict:
        print("\nStrict mode: skipped checks count as failures.")
    return 1 if failed or (skipped and args.strict) else 0


if __name__ == "__main__":
    sys.exit(main())
