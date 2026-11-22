"""One measured configuration, run in its own process by experiments.common.run_isolated.

    python -m experiments.worker '{"backend": "spark", "input": "...", "cores": 4, "repeats": 3}'
    python -m experiments.worker '{"backend": "duckdb", "input": "...", "threads": 4, "repeats": 3}'

Prints one line `EXPERIMENT_RESULT {json}` on stdout. The whole process runs inside
common.timing.measure, so peak_rss_mb is the high-water mark of this configuration alone.
"""
from __future__ import annotations

import json
import sys
import time

from common.timing import measure
from experiments.common import RESULT_PREFIX, median
from rules.engine import load_catalogue
from common.config import CONFIG_DIR


def _spark(job: dict, catalogue) -> dict:
    from common.spark import get_spark
    from rules.engine import evaluate_batch

    t0 = time.perf_counter()
    spark = get_spark("experiment", cores=int(job["cores"]))
    session_seconds = time.perf_counter() - t0

    def once():
        df = spark.read.parquet(job["input"])
        start = time.perf_counter()
        evaluation = evaluate_batch(df, catalogue, "experiment")
        counts = {r["rule_id"]: (r["evaluated_count"], r["failed_count"])
                  for r in evaluation.results.collect()}
        return time.perf_counter() - start, evaluation.batch_row_count, counts

    return _repeat(job, once, session_seconds)


def _duckdb(job: dict, catalogue) -> dict:
    import duckdb

    from rules.duckdb_engine import evaluate_duckdb, parquet_source

    t0 = time.perf_counter()
    con = duckdb.connect()
    con.execute(f"SET threads = {int(job['threads'])}")
    session_seconds = time.perf_counter() - t0

    def once():
        start = time.perf_counter()
        n, counts = evaluate_duckdb(con, catalogue, parquet_source(job["input"]))
        return time.perf_counter() - start, n, counts

    return _repeat(job, once, session_seconds)


def _repeat(job, once, session_seconds) -> dict:
    warmup_seconds, rows, counts = once()  # discarded: JVM / code generation / page cache
    runs = []
    for _ in range(int(job.get("repeats", 3))):
        seconds, rows_again, counts_again = once()
        assert rows_again == rows and counts_again == counts, "non-deterministic result"
        runs.append(seconds)
    return {
        "rows": rows,
        "session_seconds": round(session_seconds, 3),
        "warmup_seconds": round(warmup_seconds, 3),
        "run_seconds": [round(s, 3) for s in runs],
        "seconds_median": round(median(runs), 3),
        "counts": {k: list(v) for k, v in counts.items()},
    }


def main() -> None:
    job = json.loads(sys.argv[1])
    catalogue = load_catalogue(job.get("rules", CONFIG_DIR / "rules.yml"))
    with measure() as m:
        result = (_spark if job["backend"] == "spark" else _duckdb)(job, catalogue)
    result.update(job=job, peak_rss_mb=m["peak_rss_mb"], process_seconds=m["seconds"])
    print(RESULT_PREFIX + json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
