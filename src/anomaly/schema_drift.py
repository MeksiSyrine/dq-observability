"""Schema drift: each batch against the data contract (config/schema.yml).

Three checks per batch, written to anomalies.csv with detector = "schema_drift" and
reference = "contract":

  missing_column     a contract column absent from the batch's Parquet files
  unexpected_column  a column in the batch's files that the contract does not declare
  type_changed       a typed contract column whose present values fail to cast to the contract
                     type at a rate above anomaly.schema_drift.type_changed_rate

Where each observation comes from, and why:
  * Columns: the footers of the batch's OWN files. A Spark read of the whole dataset merges the
    schemas of all partitions, so a column dropped from one month would appear there as all
    NULL, indistinguishable from a column that is present but empty. That is a completeness
    defect, already measured by completeness_drift; a missing column is a different one.
  * Types: the values. Bronze stores every column as string (CLAUDE.md, decision 1), so the
    physical Parquet type never changes; a retyped source shows up as values that stop casting.
    Below the threshold, unreadable values are a conformity defect, counted row by row by the
    CONF_* rules; above it, the column itself has changed type.

Healthy evaluations are written too (severity none): one missing_column row per contract column
and batch, one type_changed row per typed column and batch, and one unexpected_column row with
an empty column when nothing outside the contract was found. A clean history is then visible
in the data as 87 × 46 checks that passed, not inferred from the absence of rows.

Unlike the statistical detectors, every batch is evaluated whatever its size: a column missing
from a 7-row batch is just as missing.
"""
from __future__ import annotations

import logging
from collections import defaultdict
from pathlib import Path

import pyarrow.parquet as pq

from anomaly.detect import CONTRACT, NO_VALUES, Settings, _row
from common.schema import ColumnSpec
from pipeline.run_batches import PARTITION_COLUMNS, list_batches

log = logging.getLogger("anomaly.schema")

DETECTOR = "schema_drift"


def observe_columns(root: Path) -> dict[str, frozenset[str]]:
    """batch_id -> columns found in the footers of the batch's Parquet files (no data read)."""
    observed = {}
    for batch in list_batches(root):
        if batch.year is None:
            continue  # the undated partition has no place in the batch series
        files = sorted(batch.path.glob("*.parquet"))
        if not files:
            log.warning("Batch %s: no Parquet file under %s", batch.batch_id, batch.path)
            continue
        names: set[str] = set()
        for f in files:
            names.update(pq.read_schema(f).names)
        observed[batch.batch_id] = frozenset(names - set(PARTITION_COLUMNS))
    return observed


def count_unreadable(spark, root: Path, contract: list[ColumnSpec],
                     batch_ids: list[str] | None = None) -> dict[str, dict[str, tuple[int, int]]]:
    """batch_id -> column -> (present, unreadable) for every typed contract column. One Spark job.

    mergeSchema: a batch whose files lack a column must not make the whole read fail; that
    column is NULL there, hence has no present value, and missing_column reports it.
    Same cast as profiling and the CONF_* rules (ANSI off: a bad cast returns NULL).
    `batch_ids` restricts the scan to those partitions (pruned: only their files are read).
    """
    from pyspark.sql import functions as F

    df = spark.read.option("mergeSchema", "true").parquet(str(root))
    if batch_ids is not None:
        wanted = [int(b[:4]) * 100 + int(b[5:7]) for b in batch_ids]
        df = df.filter((F.col("start_year") * 100 + F.col("start_month")).isin(wanted))
    typed = [c for c in contract if c.type != "string" and c.name in df.columns]
    batch_id = F.format_string("%04d-%02d", F.col("start_year"), F.col("start_month")).alias("batch_id")
    exprs = []
    for c in typed:
        present = F.col(c.name).isNotNull() & (F.trim(F.col(c.name)) != "")
        exprs += [F.count(F.when(present, 1)).alias(f"{c.name}|p"),
                  F.count(F.when(present & F.col(c.name).cast(c.type).isNull(), 1)).alias(f"{c.name}|u")]
    log.info("Counting unreadable values of %d typed columns per batch (one Spark job)...", len(typed))
    out: dict[str, dict[str, tuple[int, int]]] = defaultdict(dict)
    for r in df.filter(F.col("start_year").isNotNull()).groupBy(batch_id).agg(*exprs).collect():
        for c in typed:
            out[r["batch_id"]][c.name] = (r[f"{c.name}|p"], r[f"{c.name}|u"])
    return dict(out)


def detect_schema(
    batch_ids: list[str],
    columns: dict[str, frozenset[str]],
    unreadable: dict[str, dict[str, tuple[int, int]]] | None,
    contract: list[ColumnSpec],
    s: Settings,
) -> list[dict]:
    """Evaluation rows of the three schema checks. `unreadable` None = type check not run."""
    rows = []
    declared = {c.name for c in contract}
    threshold = s.schema_type_changed_rate
    # Columns seen outside the contract in an earlier batch. Each later batch must evaluate them
    # again, healthy when they are gone: otherwise their alert condition would never see a
    # normal batch and could never close.
    seen_unexpected: set[str] = set()
    for bid in sorted(batch_ids):
        observed = columns.get(bid)
        if observed is None:
            log.warning("Batch %s has metrics but no files: schema not evaluated", bid)
            continue
        for c in contract:
            absent = c.name not in observed
            rows.append(_row(
                bid, DETECTOR, "missing_column", CONTRACT, c.name,
                observed=float(absent), expected=0.0, score=float(absent),
                sev=s.schema_severity["missing_column"] if absent else "none",
                details="absent from the batch's files" if absent else "present"))
            if c.type == "string" or unreadable is None:
                continue  # a string column cannot fail to be a string
            if absent:
                rows.append(_row(bid, DETECTOR, "type_changed", CONTRACT, c.name, status=NO_VALUES,
                                 details="column absent: reported by missing_column"))
                continue
            present, bad = unreadable.get(bid, {}).get(c.name, (0, 0))
            if present == 0:
                rows.append(_row(bid, DETECTOR, "type_changed", CONTRACT, c.name, status=NO_VALUES,
                                 details="no present value in this batch"))
                continue
            rate = bad / present
            rows.append(_row(
                bid, DETECTOR, "type_changed", CONTRACT, c.name,
                observed=rate, expected=0.0, score=rate,
                sev=s.schema_severity["type_changed"] if rate > threshold else "none",
                details=f"{bad:,} of {present:,} present values do not cast to {c.type} "
                        f"(threshold {threshold:.0%})"))
        extra = sorted(observed - declared)
        for name in extra:
            rows.append(_row(bid, DETECTOR, "unexpected_column", CONTRACT, name,
                             observed=1.0, expected=0.0, score=1.0,
                             sev=s.schema_severity["unexpected_column"],
                             details="not declared in config/schema.yml"))
        for name in sorted(seen_unexpected - set(extra)):
            rows.append(_row(bid, DETECTOR, "unexpected_column", CONTRACT, name,
                             observed=0.0, expected=0.0, score=0.0,
                             details="seen in an earlier batch, absent from this one"))
        seen_unexpected.update(extra)
        if not extra:
            rows.append(_row(bid, DETECTOR, "unexpected_column", CONTRACT, "",
                             observed=0.0, expected=0.0, score=0.0,
                             details="no column outside the contract"))
    return rows


def summary_line(rows: list[dict], contract: list[ColumnSpec]) -> str:
    """One line stating the outcome, healthy or not: silence is not reported as health."""
    batches = sorted({r["batch_id"] for r in rows})
    if not batches:
        return "schema_drift: not evaluated"
    deviations = [r for r in rows if r["severity"] != "none"]
    by_metric = defaultdict(list)
    for r in deviations:
        by_metric[r["metric"]].append(f"{r['batch_id']}:{r['column']}")
    type_checked = any(r["metric"] == "type_changed" for r in rows)
    clean = len(batches) - len({r["batch_id"] for r in deviations})
    line = (f"schema_drift: {clean}/{len(batches)} batches match the contract "
            f"({len(contract)} columns; "
            + ", ".join(f"{len(by_metric[m])} {label}" for m, label in
                        (("missing_column", "missing"), ("unexpected_column", "unexpected"),
                         ("type_changed", "retyped")))
            + ")")
    if not type_checked:
        line += " — type check NOT run (no Spark pass)"
    for m in ("missing_column", "unexpected_column", "type_changed"):
        if by_metric[m]:
            line += f"\n  {m}: " + ", ".join(by_metric[m])
    return line
