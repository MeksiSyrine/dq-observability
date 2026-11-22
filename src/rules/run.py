"""Quality rules entry point (part 2).

Usage:
    python -m rules.run                         # whole dataset, batch_id "all"
    python -m rules.run --year 2022 --month 6   # one partition, batch_id "2022-06"

Writes results/rules/<batch_id>/rule_results.csv and scores.json.
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.config import CONFIG_DIR, path_from_settings
from common.spark import get_spark
from common.timing import measure
from rules.engine import Catalogue, compute_scores, evaluate_batch, load_catalogue

log = logging.getLogger("rules.run")


# Rules judging less than this share of the batch are flagged: their conformity rate describes
# a minority of the records and must not be read as a statement about the whole batch.
LOW_COVERAGE = 0.5


def batch_id_for(year: int | None, month: int | None) -> str:
    return f"{year:04d}-{month:02d}" if year is not None and month is not None else "all"


def run_rules(df: DataFrame, catalogue: Catalogue, batch_id: str, out_dir: Path) -> dict:
    """Evaluate the catalogue on `df`, write the two output files, return the scores document."""
    with measure() as m:
        evaluation = evaluate_batch(df, catalogue, batch_id)
        results = evaluation.results
        rows = [r.asDict() for r in results.collect()]
        scores = compute_scores(results, catalogue)

    out_dir.mkdir(parents=True, exist_ok=True)
    with open(out_dir / "rule_results.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=results.columns)
        writer.writeheader()
        writer.writerows(rows)

    document = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        **scores,
        "batch_row_count": evaluation.batch_row_count,
        # Reported, not scored on: see compute_scores.
        "records_affected": evaluation.records_affected,
        "records_affected_lower_bound": list(evaluation.records_affected_lower_bound),
        "rules_total": len(rows),
        "rules_failing": sum(1 for r in rows if r["failed_count"] > 0),
        "rules_low_coverage": sorted(r["rule_id"] for r in rows if r["coverage"] < LOW_COVERAGE),
        "evaluation_seconds": m["seconds"],
        "evaluation_peak_rss_mb": m["peak_rss_mb"],
    }
    (out_dir / "scores.json").write_text(json.dumps(document, indent=2), encoding="utf-8")
    document["rule_results"] = rows  # for the summary only, not written to scores.json
    return document


def _rule_line(r: dict) -> str:
    flag = "  <- low coverage" if r["coverage"] < LOW_COVERAGE else ""
    return (
        f"  {r['rule_id']:<24} {r['dimension']:<13} {r['severity']:<9} "
        f"{r['failed_count']:>12,} {r['evaluated_count']:>12,} {r['coverage']:>9.1%} "
        f"{r['conformity_rate']:>10.4f}{flag}"
    )


RULE_HEADER = (f"  {'rule_id':<24} {'dimension':<13} {'severity':<9} "
               f"{'failed':>12} {'evaluated':>12} {'coverage':>9} {'conformity':>10}")


def format_summary(document: dict, catalogue: Catalogue) -> str:
    rows_total = document["batch_row_count"]
    lower = set(document["records_affected_lower_bound"])
    lines = [
        f"\n=== Quality rules — batch {document['batch_id']} ({rows_total:,} records) ===",
        f"Global score: {document['global_score']:.4f}",
        "",
        f"  {'dimension':<14} {'score':>7} {'weight':>7} {'records affected':>18} {'share':>7}",
    ]
    for dim, score in document["dimensions"].items():
        affected = document["records_affected"][dim]
        shown = f"{'>=' if dim in lower else ''}{affected:,}"
        share = f"{affected / rows_total:.1%}" if rows_total else "-"
        lines.append(f"  {dim:<14} {score:>7.4f} {catalogue.dimensions[dim]:>7.2f} "
                     f"{shown:>18} {share:>7}")

    rules = document["rule_results"]
    failing = sorted((r for r in rules if r["failed_count"] > 0),
                     key=lambda r: (-r["failed_count"], r["rule_id"]))
    lines += ["", f"Rules with failures: {len(failing)} / {len(rules)}"]
    if failing:
        lines.append(RULE_HEADER)
        lines += [_rule_line(r) for r in failing]

    # Listed even without failures: a conformity of 1.0 on a few % of the batch is the
    # misleading case this section exists for.
    low = sorted((r for r in rules if r["coverage"] < LOW_COVERAGE),
                 key=lambda r: (r["coverage"], r["rule_id"]))
    if low:
        lines += ["", f"Low coverage (< {LOW_COVERAGE:.0%} of the batch evaluated): {len(low)}",
                  RULE_HEADER]
        lines += [_rule_line(r) for r in low]

    lines.append(f"\nEvaluation: {document['evaluation_seconds']} s, "
                 f"peak RSS {document['evaluation_peak_rss_mb']} MB")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--input", type=Path, default=path_from_settings("parquet_dir"))
    parser.add_argument("--rules", type=Path, default=CONFIG_DIR / "rules.yml")
    parser.add_argument("--out", type=Path, default=path_from_settings("results_dir") / "rules")
    parser.add_argument("--year", type=int, default=None)
    parser.add_argument("--month", type=int, default=None)
    args = parser.parse_args()

    # A year alone would be labelled "all" while covering one year: refuse the ambiguity.
    if (args.year is None) != (args.month is None):
        parser.error("--year and --month must be given together")
    if args.month is not None and not 1 <= args.month <= 12:
        parser.error("--month must be between 1 and 12")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    catalogue = load_catalogue(args.rules)
    log.info("Catalogue: %d rules over %d dimensions", len(catalogue.rules), len(catalogue.dimensions))

    batch_id = batch_id_for(args.year, args.month)
    if args.year is not None:
        # Without this check a missing partition would yield an empty batch scored 1.0 everywhere.
        partition = args.input / f"start_year={args.year}" / f"start_month={args.month}"
        if not partition.is_dir():
            raise SystemExit(f"No partition at {partition}")

    spark = get_spark("rules")
    log.info("Reading %s", args.input)
    df = spark.read.parquet(str(args.input))
    if args.year is not None:
        # Filtering on the partition columns lets Spark prune to a single directory.
        df = df.filter((F.col("start_year") == args.year) & (F.col("start_month") == args.month))

    log.info("Evaluating batch %s...", batch_id)
    out_dir = args.out / batch_id
    document = run_rules(df, catalogue, batch_id, out_dir)

    print(format_summary(document, catalogue))
    print(f"\nFiles written to {out_dir}")


if __name__ == "__main__":
    main()
