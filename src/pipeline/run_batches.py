"""Part 4 — micro-batch simulator.

Replays the bronze layer one monthly partition at a time, oldest first, as if each month had
just arrived. For each batch: quality rules, scores, per-attribute completeness, time and peak
memory; results are appended to the export tables read by Power BI.

Usage:
    python -m pipeline.run_batches                              # every batch, resuming
    python -m pipeline.run_batches --from 2017-01 --to 2017-12  # a range (inclusive)
    python -m pipeline.run_batches --overwrite                  # recompute batches already done

Resume: a batch is done once its row is in batch_metrics, which is written last. Rerunning
skips done batches, so an interrupted 87-batch run (~25 min) continues where it stopped.
"""
from __future__ import annotations

import argparse
import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import CONFIG_DIR, path_from_settings
from common.schema import load_contract
from common.spark import get_spark
from common.timing import measure
from export import tables
from profiling.profile import PARTITION_COLUMNS
from rules.engine import Catalogue, compute_scores, evaluate_batch, load_catalogue

log = logging.getLogger("pipeline")

HIVE_NULL = "__HIVE_DEFAULT_PARTITION__"
UNDATED = "undated"
_PARTITION_RE = re.compile(r"^start_month=(\d+)$")


@dataclass(frozen=True)
class Batch:
    batch_id: str  # "YYYY-MM", or "undated"
    year: int | None
    month: int | None
    path: Path


def list_batches(root: Path) -> list[Batch]:
    """Monthly partitions found on disk, oldest first, the undated partition (if any) last.

    Listing directories costs nothing, unlike asking Spark for the distinct partition values.
    Rows with an unreadable start_time are kept in the Hive default partition (docs/00): they
    form their own batch, processed last because they have no place in time.
    """
    dated, undated = [], []
    for year_dir in root.glob("start_year=*"):
        year_raw = year_dir.name.split("=", 1)[1]
        for month_dir in year_dir.glob("start_month=*"):
            month_raw = month_dir.name.split("=", 1)[1]
            if year_raw == HIVE_NULL or month_raw == HIVE_NULL:
                undated.append(Batch(UNDATED, None, None, month_dir))
            elif _PARTITION_RE.match(month_dir.name):
                y, m = int(year_raw), int(month_raw)
                dated.append(Batch(f"{y:04d}-{m:02d}", y, m, month_dir))
    dated.sort(key=lambda b: (b.year, b.month))
    if len(undated) > 1:
        raise RuntimeError(f"Several undated partitions: {[str(b.path) for b in undated]}")
    return dated + undated


def select_batches(batches: list[Batch], start: str | None, end: str | None) -> list[Batch]:
    """Keep batches whose id is within [start, end] (YYYY-MM, inclusive).

    The undated batch has no position in time: it is only included when no range is given.
    """
    if start is None and end is None:
        return batches
    return [
        b for b in batches
        if b.year is not None
        and (start is None or b.batch_id >= start)
        and (end is None or b.batch_id <= end)
    ]


def read_batch(spark: SparkSession, root: Path, batch: Batch) -> DataFrame:
    # Reading the partition directory itself means Spark lists and scans only that month.
    # basePath keeps start_year/start_month as columns, as in a read of the whole dataset.
    return spark.read.option("basePath", str(root)).parquet(str(batch.path))


def attribute_completeness(df: DataFrame, batch_id: str) -> list[dict]:
    """Null, blank and missing counts of every source column, in one wide aggregation.

    Covers all source columns, not only those with a completeness rule: the dashboard shows
    completeness per attribute. Same presence definition as profiling and the rule engine.
    """
    types = {c.name: c.type for c in load_contract()}
    cols = [c for c in df.columns if c not in PARTITION_COLUMNS]
    exprs = [F.count(F.lit(1)).alias("rows")]
    for i, c in enumerate(cols):
        exprs += [
            F.count(F.when(F.col(c).isNull(), 1)).alias(f"{i}|null"),
            F.count(F.when(F.col(c).isNotNull() & (F.trim(F.col(c)) == ""), 1)).alias(f"{i}|blank"),
        ]
    row = df.agg(*exprs).first().asDict()

    total = row["rows"]
    out = []
    for i, c in enumerate(cols):
        nulls, blanks = row[f"{i}|null"], row[f"{i}|blank"]
        missing = nulls + blanks
        out.append(
            {
                "batch_id": batch_id,
                "column": c,
                "expected_type": types.get(c, "string"),
                "row_count": total,
                "null_count": nulls,
                "blank_count": blanks,
                "missing_count": missing,
                "completeness_rate": round(1 - missing / total, 6) if total else None,
            }
        )
    return out


def process_batch(df: DataFrame, catalogue: Catalogue, batch: Batch) -> tuple[dict, list, list]:
    """Rules, scores and completeness of one batch. Returns (metrics, rule rows, completeness)."""
    with measure() as m:
        evaluation = evaluate_batch(df, catalogue, batch.batch_id)
        rule_rows = [r.asDict() for r in evaluation.results.collect()]
        scores = compute_scores(evaluation.results, catalogue)
        completeness = attribute_completeness(df, batch.batch_id)

    metrics = {
        "batch_id": batch.batch_id,
        "year": batch.year,
        "month": batch.month,
        "processed_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "row_count": evaluation.batch_row_count,
        "global_score": round(scores["global_score"], 6),
        "rules_failing": sum(1 for r in rule_rows if r["failed_count"] > 0),
        "seconds": m["seconds"],
        "peak_rss_mb": m["peak_rss_mb"],
    }
    for d, s in scores["dimensions"].items():
        metrics[f"score_{d}"] = round(s, 6)
    for d, n in evaluation.records_affected.items():
        metrics[f"records_affected_{d}"] = n
    return metrics, rule_rows, completeness


@dataclass(frozen=True)
class ExportPaths:
    batch_metrics: Path
    rule_results: Path
    attribute_completeness: Path
    anomalies: Path
    alerts: Path

    @classmethod
    def under(cls, root: Path) -> "ExportPaths":
        return cls(*(root / f"{name}.csv" for name in cls.__dataclass_fields__))


def run_pipeline(
    spark: SparkSession,
    input_root: Path,
    exports_dir: Path,
    catalogue: Catalogue,
    start: str | None = None,
    end: str | None = None,
    overwrite: bool = False,
) -> list[str]:
    """Process the selected batches in order. Returns the ids of the batches processed."""
    paths = ExportPaths.under(exports_dir)
    metrics_schema = tables.batch_metrics_schema(list(catalogue.dimensions))
    tables.ensure_table(paths.batch_metrics, metrics_schema)
    tables.ensure_table(paths.rule_results, tables.RULE_RESULTS)
    tables.ensure_table(paths.attribute_completeness, tables.ATTRIBUTE_COMPLETENESS)
    tables.ensure_table(paths.anomalies, tables.ANOMALIES)
    tables.ensure_table(paths.alerts, tables.ALERTS)

    batches = select_batches(list_batches(input_root), start, end)
    if not batches:
        log.warning("No batch to process under %s (range %s..%s)", input_root, start, end)
        return []
    done = tables.batch_ids(paths.batch_metrics, metrics_schema)
    todo = [b for b in batches if overwrite or b.batch_id not in done]
    log.info("%d batches selected, %d already exported, %d to process%s",
             len(batches), len(batches) - len(todo), len(todo),
             " (overwrite)" if overwrite else "")

    processed = []
    n = len(batches)
    for i, batch in enumerate(batches, start=1):
        if batch not in todo:
            log.info("[%d/%d] %s skipped (already exported)", i, n, batch.batch_id)
            continue
        df = read_batch(spark, input_root, batch)
        metrics, rule_rows, completeness = process_batch(df, catalogue, batch)

        # batch_metrics last: it is the marker that the batch is complete (see module doc).
        tables.replace_batch(paths.rule_results, tables.RULE_RESULTS, batch.batch_id, rule_rows)
        tables.replace_batch(paths.attribute_completeness, tables.ATTRIBUTE_COMPLETENESS,
                             batch.batch_id, completeness)
        tables.replace_batch(paths.batch_metrics, metrics_schema, batch.batch_id, [metrics])
        processed.append(batch.batch_id)

        log.info("[%d/%d] %s  %s rows  score %.4f  %d rules failing  %.1f s  %.0f MB",
                 i, n, batch.batch_id, f"{metrics['row_count']:,}", metrics["global_score"],
                 metrics["rules_failing"], metrics["seconds"], metrics["peak_rss_mb"])
    return processed


def _month(value: str) -> str:
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", value):
        raise argparse.ArgumentTypeError(f"expected YYYY-MM, got {value!r}")
    return value


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--input", type=Path, default=path_from_settings("parquet_dir"))
    parser.add_argument("--exports", type=Path, default=path_from_settings("exports_dir"))
    parser.add_argument("--rules", type=Path, default=CONFIG_DIR / "rules.yml")
    parser.add_argument("--from", dest="start", type=_month, help="first batch, YYYY-MM")
    parser.add_argument("--to", dest="end", type=_month, help="last batch, YYYY-MM")
    parser.add_argument("--overwrite", action="store_true",
                        help="recompute batches already present in the export tables")
    args = parser.parse_args()
    if args.start and args.end and args.start > args.end:
        parser.error("--from is after --to")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    catalogue = load_catalogue(args.rules)
    spark = get_spark("pipeline")
    with measure() as m:
        processed = run_pipeline(spark, args.input, args.exports, catalogue,
                                 args.start, args.end, args.overwrite)
    log.info("Done: %d batches processed in %.1f s (peak RSS %.0f MB). Tables in %s",
             len(processed), m["seconds"], m["peak_rss_mb"], args.exports)


if __name__ == "__main__":
    main()
