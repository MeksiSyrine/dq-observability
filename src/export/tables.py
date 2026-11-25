"""Export tables consumed by Power BI: declared schemas and append/replace by batch.

Every table is one CSV file under exports/ (UTF-8, header, `.` as decimal separator), keyed by
`batch_id`. CSV rather than Parquet: Power BI Desktop reads it natively from a folder, and the
tables are small (a few thousand rows for the whole dataset).

Writes are atomic (temporary file + rename), so an interrupted run never leaves a half-written
table. A batch's rows are always *replaced*, never duplicated: writing batch X first removes any
row of batch X already present (left by an interrupted run or being recomputed with --overwrite).
"""
from __future__ import annotations

import csv
import os
from pathlib import Path

# ---- schemas -------------------------------------------------------------------------------
# Column order is the contract with the dashboard. Types are documentation for Power Query.

RULE_RESULTS = {
    "batch_id": "text",
    "rule_id": "text",
    "dimension": "text",
    "severity": "text",
    "evaluated_count": "int",
    "failed_count": "int",
    "conformity_rate": "decimal",
    "batch_row_count": "int",
    "coverage": "decimal",
}

ATTRIBUTE_COMPLETENESS = {
    "batch_id": "text",
    "column": "text",
    "expected_type": "text",
    "row_count": "int",
    "null_count": "int",
    "blank_count": "int",
    "missing_count": "int",
    "completeness_rate": "decimal",
}

# Written by part 3 (src/anomaly/detect.py), which rewrites both tables on every run: they are
# derived from the whole batch history, not appended batch by batch.
#
# One row per (batch, detector, metric, reference, column) EVALUATION, normal ones included,
# so the dashboard can plot a detector's score over time and show why a batch was not scored.
ANOMALIES = {
    "batch_id": "text",
    "detector": "text",     # volume | score_drop | completeness_drift | distribution_drift | categorical_drift | schema_drift
    "metric": "text",       # row_count | global_score | missing_rate | psi | ks | js_distance
                            # | missing_column | unexpected_column | type_changed (schema_drift)
    "reference": "text",    # rolling | baseline | seasonal | contract  (added: detectors report every reference)
    "column": "text",       # source column, empty for batch-level metrics (added)
    "observed": "decimal",
    "expected": "decimal",  # rolling median / baseline value; empty for divergences
    "score": "decimal",     # robust z, absolute deviation, PSI, KS D or JS distance
    "severity": "text",     # none | info | warning | critical
    "status": "text",       # scored | insufficient_history | skipped_small_batch | skipped_no_values (added)
    "confidence": "text",   # seasonal reference only: high (>= 2 prior years) | low (1 prior year)
    "details": "text",
}

# One row per ALERT EPISODE: an ongoing condition stays one open alert, not one per batch.
ALERTS = {
    "batch_id": "text",         # batch where the alert opened (= first_seen)
    "alert_id": "text",
    "incident_id": "text",      # shared by alerts opening on the same batch (one root cause)
    "source_detector": "text",
    "metric": "text",           # added, with reference and column: what the alert is about
    "reference": "text",
    "column": "text",
    "severity": "text",         # worst severity reached during the episode
    "message": "text",
    "first_seen": "text",
    "last_seen": "text",        # added: last batch where the condition held
    "batches": "int",           # added: scored batches in the episode
    "still_open": "bool",
}


# Written by src/export/explain.py from rule_results (rewritten on every run). One row per
# (batch, rule) for every batch but the first, ranked within a batch by |contribution_delta|.
# Floats are written at full precision: rounding them would break sum(contribution_delta) ==
# change of the global score, which is the point of the table.
SCORE_CONTRIBUTIONS = {
    "batch_id": "text",
    "rule_id": "text",
    "dimension": "text",
    "column": "text",                 # rule's target column(s), ";"-joined; empty for expression rules
    "severity": "text",
    "conformity_rate_prev": "decimal",
    "conformity_rate": "decimal",
    "delta_conformity": "decimal",
    "contribution_delta": "decimal",  # this rule's part of the global_score change
    "share_of_change": "decimal",     # contribution_delta / total change; empty if no change
}


def batch_metrics_schema(dimensions: list[str]) -> dict[str, str]:
    """batch_metrics has one score and one records_affected column per catalogue dimension."""
    schema = {
        "batch_id": "text",
        "year": "int",
        "month": "int",
        "processed_at_utc": "datetime",
        "row_count": "int",
        "global_score": "decimal",
    }
    for d in dimensions:
        schema[f"score_{d}"] = "decimal"
    for d in dimensions:
        schema[f"records_affected_{d}"] = "int"
    schema.update({"rules_failing": "int", "seconds": "decimal", "peak_rss_mb": "decimal"})
    return schema


# ---- I/O -----------------------------------------------------------------------------------


class SchemaMismatch(RuntimeError):
    """An existing table has a different header than the declared schema."""


def _read(path: Path, columns: list[str]) -> list[dict]:
    if not path.exists():
        return []
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != columns:
            raise SchemaMismatch(
                f"{path} has columns {reader.fieldnames}, expected {columns}. "
                "The schema changed: delete the table and rerun the pipeline."
            )
        return list(reader)


def _write_atomic(path: Path, columns: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, path)


def ensure_table(path: Path, schema: dict[str, str]) -> None:
    """Create an empty table (header only) if it does not exist; check its header otherwise."""
    if path.exists():
        _read(path, list(schema))
    else:
        _write_atomic(path, list(schema), [])


def replace_batch(path: Path, schema: dict[str, str], batch_id: str, rows: list[dict]) -> None:
    """Remove every row of `batch_id` from the table, then append `rows`."""
    columns = list(schema)
    kept = [r for r in _read(path, columns) if r["batch_id"] != batch_id]
    merged = kept + [{c: r.get(c) for c in columns} for r in rows]
    # Chronological whatever the processing order (resume, --overwrite of an old month).
    # "YYYY-MM" sorts as text; "undated" sorts after every digit. Stable: rule order is kept.
    merged.sort(key=lambda r: r["batch_id"])
    _write_atomic(path, columns, merged)


def write_table(path: Path, schema: dict[str, str], rows: list[dict]) -> None:
    """Replace the whole table (tables derived from the full history, e.g. anomalies)."""
    columns = list(schema)
    _write_atomic(path, columns, [{c: r.get(c) for c in columns} for r in rows])


def batch_ids(path: Path, schema: dict[str, str]) -> set[str]:
    return {r["batch_id"] for r in _read(path, list(schema))}


def read_table(path: Path, schema: dict[str, str]) -> list[dict]:
    return _read(path, list(schema))
