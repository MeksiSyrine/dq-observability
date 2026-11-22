"""Profiling entry point (part 1).

Usage:
    python -m profiling.run                  # full profiling, writes results/profiling/
    python -m profiling.run --shape-only     # smoke test: shape and partitions only
    python -m profiling.run --sample 0.1     # profile a 10% sample (quick check)
"""
from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from common.config import path_from_settings
from common.spark import get_spark
from common.timing import measure
from profiling.profile import run_profiling

log = logging.getLogger("profiling.run")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--input", type=Path, default=path_from_settings("parquet_dir"))
    parser.add_argument(
        "--out", type=Path, default=path_from_settings("results_dir") / "profiling"
    )
    parser.add_argument("--sample", type=float, default=None, help="Fraction of rows, e.g. 0.1")
    parser.add_argument("--shape-only", action="store_true", help="Print the shape and stop")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    spark = get_spark("profiling")
    log.info("Reading %s", args.input)
    df = spark.read.parquet(str(args.input))

    if args.shape_only:
        print(f"Rows:    {df.count():,}")
        print(f"Columns: {len(df.columns)}")
        df.groupBy("start_year").count().orderBy("start_year").show(20, truncate=False)
        df.printSchema()
        return

    if args.sample:
        log.info("Sampling %.1f%% of the rows", args.sample * 100)
        df = df.sample(fraction=args.sample, seed=42)

    with measure() as m:
        overview = run_profiling(df, args.out)

    overview["profiling_seconds"] = m["seconds"]
    overview["profiling_peak_rss_mb"] = m["peak_rss_mb"]
    (args.out / "overview.json").write_text(json.dumps(overview, indent=2), encoding="utf-8")

    print("\n=== Overview ===")
    print(json.dumps(overview, indent=2))
    print(f"\nFiles written to {args.out}")


if __name__ == "__main__":
    main()
