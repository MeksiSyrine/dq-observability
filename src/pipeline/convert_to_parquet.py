"""Convert the raw CSV into the bronze layer: partitioned Parquet.

Design choices (justified in docs/00_architecture_and_choices.md):
  * Every source column is stored as STRING. Format and type conformity can only be measured
    on the raw text: letting Spark infer types would silently null or reshape bad values.
  * Column names are normalised to snake_case (Parquet rejects names such as "Distance(mi)").
  * Data is partitioned by the year and month of `start_time`. Records whose `start_time` cannot
    be read land in the `__HIVE_DEFAULT_PARTITION__` partition instead of being dropped.

Usage:
    python -m pipeline.convert_to_parquet --overwrite
"""
from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.config import load_settings, path_from_settings
from common.schema import rename_map
from common.spark import get_spark
from common.timing import measure

log = logging.getLogger("convert_to_parquet")


def _dir_size_bytes(path: Path) -> int:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def _find_csv_files(input_path: Path) -> list[Path]:
    if input_path.is_file():
        return [input_path]
    files = sorted(input_path.glob("*.csv"))
    if not files:
        raise FileNotFoundError(
            f"No CSV file found in {input_path}. Run `make download` or copy the dataset there."
        )
    return files


def convert(
    input_path: Path,
    output_path: Path,
    stats_path: Path,
    overwrite: bool = False,
    spark: SparkSession | None = None,
) -> dict:
    """Run the conversion and return (and save) the statistics."""
    spark = spark or get_spark("convert_to_parquet")
    csv_files = _find_csv_files(input_path)
    time_col = load_settings()["dataset"]["time_column"]

    df = spark.read.csv(
        [str(f) for f in csv_files],
        header=True,
        inferSchema=False,  # keep raw text, see module docstring
        quote='"',
        escape='"',
    )

    mapping, missing, extra = rename_map(df.columns)
    if missing:
        log.warning("Columns of the contract missing from the CSV: %s", missing)
    if extra:
        log.warning("Columns in the CSV but not in the contract: %s", extra)
    df = df.select([F.col(f"`{raw}`").alias(clean) for raw, clean in mapping.items()])

    if time_col not in df.columns:
        raise ValueError(f"Time column '{time_col}' not found after renaming: {df.columns}")
    df = (
        df.withColumn("start_year", F.substring(F.col(time_col), 1, 4).cast("int"))
        .withColumn("start_month", F.substring(F.col(time_col), 6, 2).cast("int"))
        .repartition("start_year", "start_month")  # one writer per partition: avoids tiny files
    )

    writer = df.write.mode("overwrite" if overwrite else "errorifexists")
    with measure() as m:
        writer.partitionBy("start_year", "start_month").parquet(str(output_path))
        rows = spark.read.parquet(str(output_path)).count()

    stats = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "input_files": [f.name for f in csv_files],
        "input_size_mb": round(sum(f.stat().st_size for f in csv_files) / 1e6, 1),
        "output_size_mb": round(_dir_size_bytes(output_path) / 1e6, 1),
        "rows": rows,
        "columns": len(mapping),
        "partitions": len({p.parent for p in output_path.rglob("*.parquet")}),
        "seconds": m["seconds"],
        "peak_rss_mb": m["peak_rss_mb"],
        "contract_columns_missing": missing,
        "columns_not_in_contract": extra,
    }
    stats["size_ratio_csv_over_parquet"] = (
        round(stats["input_size_mb"] / stats["output_size_mb"], 2) if stats["output_size_mb"] else None
    )

    stats_path.parent.mkdir(parents=True, exist_ok=True)
    stats_path.write_text(json.dumps(stats, indent=2), encoding="utf-8")
    log.info("Conversion finished: %s", json.dumps(stats))
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--input", type=Path, default=path_from_settings("raw_dir"))
    parser.add_argument("--output", type=Path, default=path_from_settings("parquet_dir"))
    parser.add_argument(
        "--stats-out",
        type=Path,
        default=path_from_settings("results_dir") / "conversion_stats.json",
    )
    parser.add_argument("--overwrite", action="store_true", help="Replace existing Parquet data")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    convert(args.input, args.output, args.stats_out, overwrite=args.overwrite)


if __name__ == "__main__":
    main()
