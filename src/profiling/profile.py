"""Part 1 — data profiling.

Everything in the bronze layer is stored as text (see docs/00), so profiling answers two
different questions for each column:
  * is the value *present*?      -> null / empty counts
  * is the value *readable* as its expected type? -> cast success rate

The module is written to keep the number of Spark jobs low: columns are profiled together in
wide aggregations rather than in a Python loop over 46 columns, which would launch 46 scans.

Outputs (written under results/profiling/):
    overview.json          dataset shape, period, duplicates
    columns.csv            per column: presence, readability, approximate cardinality
    numeric_stats.csv      per numeric column: min/max/mean/stddev, quartiles, IQR outliers
    categorical_top.csv    most frequent values of the low-cardinality columns
    volume_by_month.csv    records per month (baseline for volume anomaly detection)
    baseline/              reference distributions used later for drift detection
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common.schema import load_contract

log = logging.getLogger("profiling")

# Columns added by the ingestion step, not part of the source data.
PARTITION_COLUMNS = ("start_year", "start_month")

# A column is profiled as categorical when it has at most this many distinct values.
CATEGORICAL_MAX_CARDINALITY = 200
TOP_N_VALUES = 10

# Relative error of approxQuantile. 0.001 is accurate enough for quartiles while staying
# single-pass; the exact quantiles of 7.7M rows would need a full sort.
QUANTILE_ERROR = 0.001
QUANTILE_PROBS = [0.01, 0.25, 0.5, 0.75, 0.99]
DECILES = [i / 10 for i in range(1, 10)]


def _source_columns(df: DataFrame) -> list[str]:
    return [c for c in df.columns if c not in PARTITION_COLUMNS]


def _expected_types(df: DataFrame) -> dict[str, str]:
    """Expected logical type of each column, from the data contract."""
    contract = {c.name: c.type for c in load_contract()}
    return {c: contract.get(c, "string") for c in _source_columns(df)}


def _is_present(col: str):
    """A value is present when it is not null and not blank."""
    return F.col(col).isNotNull() & (F.trim(F.col(col)) != "")


def profile_columns(df: DataFrame, total: int) -> list[dict]:
    """Presence, readability and cardinality of every column, in two Spark jobs."""
    types = _expected_types(df)
    cols = list(types)

    presence_exprs = []
    for c in cols:
        presence_exprs += [
            F.count(F.when(F.col(c).isNull(), 1)).alias(f"{c}|null"),
            F.count(F.when(F.col(c).isNotNull() & (F.trim(F.col(c)) == ""), 1)).alias(f"{c}|empty"),
            F.approx_count_distinct(F.col(c)).alias(f"{c}|distinct"),
        ]
    presence = df.agg(*presence_exprs).first().asDict()

    # Readability: among present values, how many survive a cast to the expected type?
    # `string` columns are readable by definition and are skipped.
    typed = {c: t for c, t in types.items() if t != "string"}
    unreadable: dict[str, int] = {}
    if typed:
        exprs = [
            F.count(F.when(_is_present(c) & F.col(c).cast(t).isNull(), 1)).alias(f"{c}|bad")
            for c, t in typed.items()
        ]
        row = df.agg(*exprs).first().asDict()
        unreadable = {c: row[f"{c}|bad"] for c in typed}

    rows = []
    for c in cols:
        nulls = presence[f"{c}|null"]
        empty = presence[f"{c}|empty"]
        missing = nulls + empty
        present = total - missing
        bad = unreadable.get(c, 0)
        rows.append(
            {
                "column": c,
                "expected_type": types[c],
                "null_count": nulls,
                "empty_count": empty,
                "missing_count": missing,
                "missing_rate": round(missing / total, 6) if total else None,
                "present_count": present,
                "distinct_approx": presence[f"{c}|distinct"],
                "unreadable_count": bad,
                "unreadable_rate_of_present": round(bad / present, 6) if present else None,
            }
        )
    return sorted(rows, key=lambda r: r["missing_rate"] or 0, reverse=True)


# Placeholder substituted for NULL before hashing a row. Spark's hash functions skip nulls
# entirely, so xxhash64(NULL, 'x') and xxhash64('x', NULL) return the same value and two rows
# that differ only in *which* column is null would be counted as duplicates. The marker uses
# control characters so it cannot collide with a real value.
NULL_MARKER = "\u0000__NULL__\u0000"


def row_hash(columns: list[str]):
    """64-bit hash of a row, null-safe (see NULL_MARKER)."""
    return F.xxhash64(*[F.coalesce(F.col(c), F.lit(NULL_MARKER)) for c in columns])


def profile_duplicates(df: DataFrame, total: int, id_column: str = "id") -> dict:
    """Duplicate identifiers and duplicate full rows.

    Full rows are compared through a 64-bit hash: it shuffles 8 bytes per row instead of
    46 string columns. Collisions are possible in theory but negligible at this scale.
    """
    cols = _source_columns(df)
    agg = df.agg(
        F.countDistinct(F.col(id_column)).alias("distinct_ids"),
        F.countDistinct(row_hash(cols)).alias("distinct_rows"),
    ).first()
    return {
        "id_column": id_column,
        "distinct_ids": agg["distinct_ids"],
        "duplicate_ids": total - agg["distinct_ids"],
        "distinct_rows": agg["distinct_rows"],
        "duplicate_rows": total - agg["distinct_rows"],
    }


def profile_numeric(df: DataFrame, total: int, columns: list[str]) -> list[dict]:
    """Distribution and IQR outliers of the numeric columns, in three Spark jobs."""
    if not columns:
        return []
    numeric = df.select([F.col(c).cast("double").alias(c) for c in columns])

    stats = numeric.agg(
        *[f(F.col(c)).alias(f"{c}|{name}")
          for c in columns
          for name, f in (("min", F.min), ("max", F.max), ("mean", F.mean), ("std", F.stddev),
                          ("count", F.count))]
    ).first().asDict()

    # One pass for every column and every probability.
    quantiles = numeric.stat.approxQuantile(columns, QUANTILE_PROBS, QUANTILE_ERROR)
    fences: dict[str, tuple[float, float]] = {}
    for col, qs in zip(columns, quantiles):
        if len(qs) < 4:  # column entirely null
            continue
        q1, q3 = qs[1], qs[3]
        iqr = q3 - q1
        fences[col] = (q1 - 1.5 * iqr, q3 + 1.5 * iqr)

    outliers = {}
    if fences:
        row = numeric.agg(
            *[F.count(F.when((F.col(c) < lo) | (F.col(c) > hi), 1)).alias(f"{c}|out")
              for c, (lo, hi) in fences.items()]
        ).first().asDict()
        outliers = {c: row[f"{c}|out"] for c in fences}

    rows = []
    for col, qs in zip(columns, quantiles):
        n = stats[f"{col}|count"]
        lo, hi = fences.get(col, (None, None))
        out = outliers.get(col, 0)
        rows.append(
            {
                "column": col,
                "readable_count": n,
                "min": stats[f"{col}|min"],
                "p01": qs[0] if qs else None,
                "q1": qs[1] if len(qs) > 1 else None,
                "median": qs[2] if len(qs) > 2 else None,
                "q3": qs[3] if len(qs) > 3 else None,
                "p99": qs[4] if len(qs) > 4 else None,
                "max": stats[f"{col}|max"],
                "mean": stats[f"{col}|mean"],
                "stddev": stats[f"{col}|std"],
                "lower_fence": lo,
                "upper_fence": hi,
                "outlier_count": out,
                "outlier_rate": round(out / n, 6) if n else None,
            }
        )
    return rows


def profile_categorical(df: DataFrame, columns: list[str], top_n: int = TOP_N_VALUES) -> list[dict]:
    """Most frequent values of every categorical column, in a single Spark job.

    The columns are folded into (column, value) pairs so that one groupBy covers all of them,
    instead of one scan per column.
    """
    if not columns:
        return []
    pairs = df.select(
        F.explode(
            F.array(*[F.struct(F.lit(c).alias("column"), F.col(c).cast("string").alias("value"))
                      for c in columns])
        ).alias("p")
    ).select("p.column", "p.value")

    counts = pairs.groupBy("column", "value").count()
    ranked = counts.withColumn(
        "rank", F.row_number().over(Window.partitionBy("column").orderBy(F.col("count").desc()))
    ).filter(F.col("rank") <= top_n)
    totals = counts.groupBy("column").agg(F.sum("count").alias("column_total"))

    rows = (
        ranked.join(totals, "column")
        .withColumn("share", F.round(F.col("count") / F.col("column_total"), 6))
        .orderBy("column", "rank")
        .collect()
    )
    return [r.asDict() for r in rows]


def profile_volume(df: DataFrame) -> list[dict]:
    """Records per month: the baseline for the volume anomaly detector."""
    rows = (
        df.groupBy(*PARTITION_COLUMNS)
        .count()
        .orderBy(*PARTITION_COLUMNS)
        .collect()
    )
    return [r.asDict() for r in rows]


def build_baseline(
    df: DataFrame, numeric_columns: list[str], categorical_columns: list[str]
) -> dict:
    """Reference distributions used by the drift detectors (part 3).

    Numeric columns are summarised by their deciles: comparing a batch's distribution to these
    bins is what PSI and the KS statistic need. Categorical columns are summarised by the
    relative frequency of each value.
    """
    baseline: dict = {"numeric_deciles": {}, "categorical_frequencies": {}}

    if numeric_columns:
        numeric = df.select([F.col(c).cast("double").alias(c) for c in numeric_columns])
        edges = numeric.stat.approxQuantile(numeric_columns, DECILES, QUANTILE_ERROR)
        baseline["numeric_deciles"] = {c: e for c, e in zip(numeric_columns, edges)}

    if categorical_columns:
        pairs = df.select(
            F.explode(
                F.array(*[F.struct(F.lit(c).alias("column"), F.col(c).cast("string").alias("value"))
                          for c in categorical_columns])
            ).alias("p")
        ).select("p.column", "p.value")
        counts = pairs.groupBy("column", "value").count()
        totals = counts.groupBy("column").agg(F.sum("count").alias("total"))
        freqs = (
            counts.join(totals, "column")
            .withColumn("frequency", F.col("count") / F.col("total"))
            .select("column", "value", "frequency")
            .collect()
        )
        table: dict[str, dict[str, float]] = {}
        for r in freqs:
            table.setdefault(r["column"], {})[r["value"] if r["value"] is not None else "__NULL__"] = r["frequency"]
        baseline["categorical_frequencies"] = table

    return baseline


def _write_csv(rows: list[dict], path: Path) -> None:
    import csv

    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def run_profiling(df: DataFrame, out_dir: Path, spark: SparkSession | None = None) -> dict:
    """Run every profiling step and write the results. Returns the overview."""
    out_dir.mkdir(parents=True, exist_ok=True)
    types = _expected_types(df)

    log.info("Counting records...")
    total = df.count()
    log.info("%s records, %d columns", f"{total:,}", len(df.columns))

    log.info("Profiling columns (presence, readability, cardinality)...")
    columns = profile_columns(df, total)
    _write_csv(columns, out_dir / "columns.csv")

    cardinality = {r["column"]: r["distinct_approx"] for r in columns}
    numeric_columns = [c for c, t in types.items() if t in ("int", "double")]
    categorical_columns = [
        c for c, t in types.items()
        if t in ("string", "boolean") and 0 < cardinality.get(c, 0) <= CATEGORICAL_MAX_CARDINALITY
    ]
    log.info("%d numeric columns, %d categorical columns (cardinality <= %d)",
             len(numeric_columns), len(categorical_columns), CATEGORICAL_MAX_CARDINALITY)

    log.info("Detecting duplicates...")
    duplicates = profile_duplicates(df, total)

    log.info("Profiling numeric distributions and outliers...")
    numeric_stats = profile_numeric(df, total, numeric_columns)
    _write_csv(numeric_stats, out_dir / "numeric_stats.csv")

    log.info("Profiling categorical distributions...")
    categorical_top = profile_categorical(df, categorical_columns)
    _write_csv(categorical_top, out_dir / "categorical_top.csv")

    log.info("Computing monthly volume...")
    volume = profile_volume(df)
    _write_csv(volume, out_dir / "volume_by_month.csv")

    log.info("Building the drift baseline...")
    baseline = build_baseline(df, numeric_columns, categorical_columns)
    baseline_dir = out_dir / "baseline"
    baseline_dir.mkdir(parents=True, exist_ok=True)
    (baseline_dir / "baseline.json").write_text(
        json.dumps(baseline, indent=2), encoding="utf-8"
    )

    months = [v for v in volume if v["start_year"] is not None]
    overview = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "rows": total,
        "columns_total": len(df.columns),
        "columns_source": len(types),
        "numeric_columns": len(numeric_columns),
        "categorical_columns": len(categorical_columns),
        "period_min": f"{months[0]['start_year']}-{months[0]['start_month']:02d}" if months else None,
        "period_max": f"{months[-1]['start_year']}-{months[-1]['start_month']:02d}" if months else None,
        "months_covered": len(months),
        "records_without_period": sum(v["count"] for v in volume if v["start_year"] is None),
        "duplicates": duplicates,
        "columns_fully_missing": [r["column"] for r in columns if r["missing_count"] == total],
        "columns_missing_over_50pct": [
            r["column"] for r in columns if (r["missing_rate"] or 0) > 0.5
        ],
    }
    (out_dir / "overview.json").write_text(json.dumps(overview, indent=2), encoding="utf-8")
    return overview
