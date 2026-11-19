"""Profiling entry point.

Day 1: smoke test only (read the Parquet layer, print its shape and partitions).
Day 2 extends this module with the full profiling (missing rates, duplicates, distributions, outliers).

Usage:
    python -m profiling.run
"""
from __future__ import annotations

import argparse
from pathlib import Path

from common.config import path_from_settings
from common.spark import get_spark


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--input", type=Path, default=path_from_settings("parquet_dir"))
    args = parser.parse_args()

    spark = get_spark("profiling")
    df = spark.read.parquet(str(args.input))

    print(f"Rows:       {df.count():,}")
    print(f"Columns:    {len(df.columns)}")
    print("Partitions (rows per start_year):")
    df.groupBy("start_year").count().orderBy("start_year").show(20, truncate=False)
    df.printSchema()


if __name__ == "__main__":
    main()
