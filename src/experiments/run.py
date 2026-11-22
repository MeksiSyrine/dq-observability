"""Experiments (docs/06): performance A, B, C and detection quality D.

Usage:
    python -m experiments.run              # A, C, D, then B
    python -m experiments.run A C          # a subset
    python -m experiments.run A --repeats 1

Outputs, all under results/experiments/ and stamped with machine_id (machine_spec.csv):
    experiment_a_volume.csv      rule engine on 10/25/50/100 % of the dataset
    experiment_c_cores.csv       the same job at local[1], [2], [4], [8]
    experiment_d_rules.csv       precision / recall / F1 per rule, row-level join
    experiment_d_detectors.csv   volume and drift detectors on the detector-only faults
    experiment_b_backends.csv    Spark vs DuckDB, one batch and the full dataset
"""
from __future__ import annotations

import argparse
import logging
from pathlib import Path

from common.config import path_from_settings
from experiments.common import data_dir, run_isolated, write_machine_spec, write_results

log = logging.getLogger("experiments")

FRACTIONS = (0.10, 0.25, 0.50, 1.00)
SAMPLE_SEED = 42
CORES = (1, 2, 4, 8)
B_BATCH = "2022-06"


# --------------------------------------------------------------------------- A: volume


def _sample_dir(fraction: float) -> Path:
    return data_dir() / "samples" / f"p{int(round(fraction * 100)):03d}"


def sample_path(fraction: float) -> str:
    """100 % is bronze itself; smaller fractions are materialised samples."""
    return str(path_from_settings("parquet_dir") if fraction >= 1.0 else _sample_dir(fraction))


def prepare_samples(fractions=FRACTIONS) -> None:
    """Write each sample to disk once, partitioned like bronze (not timed).

    Sampling at read time (df.sample) would still scan 100 % of the files at every run, which
    hides exactly the volume effect experiment A measures. A materialised sample reads only its
    own rows. Bernoulli sampling with a fixed seed: same rows on every machine and rerun.
    """
    from common.spark import get_spark

    todo = [f for f in fractions if f < 1.0 and not (_sample_dir(f) / "_SUCCESS").exists()]
    if not todo:
        return
    spark = get_spark("experiment-samples")
    bronze = spark.read.parquet(str(path_from_settings("parquet_dir")))
    for f in todo:
        log.info("Writing the %d%% sample (seed %d)...", int(f * 100), SAMPLE_SEED)
        (bronze.sample(withReplacement=False, fraction=f, seed=SAMPLE_SEED)
         .repartition("start_year", "start_month")  # one file per partition, as ingestion
         .write.mode("overwrite").partitionBy("start_year", "start_month")
         .parquet(sample_path(f)))
    spark.stop()


def experiment_a(mid: str, repeats: int) -> list[dict]:
    prepare_samples()
    rows = []
    for f in FRACTIONS:
        r = run_isolated({"backend": "spark", "input": sample_path(f), "cores": 4, "repeats": repeats})
        rows.append({
            "machine_id": mid, "fraction": f, "rows": r["rows"], "cores": 4,
            "session_seconds": r["session_seconds"], "warmup_seconds": r["warmup_seconds"],
            "seconds_median": r["seconds_median"], "seconds_min": min(r["run_seconds"]),
            "seconds_max": max(r["run_seconds"]), "repeats": repeats,
            "peak_rss_mb": r["peak_rss_mb"],
            "throughput_rows_per_s": round(r["rows"] / r["seconds_median"]),
        })
        log.info("A %3d%%: %s rows in %.1f s", f * 100, f"{r['rows']:,}", r["seconds_median"])
    # No a + b*rows fit stored here: two sessions on the same laptop disagreed on the shape
    # (one super-linear from 50 % to 100 %, the next sub-linear throughout), so the fit is an
    # interpretation of one session, made in docs/06, not a property of the engine.
    write_results("experiment_a_volume", rows)
    return rows


# --------------------------------------------------------------------------- C: cores


def experiment_c(mid: str, repeats: int) -> list[dict]:
    rows = []
    for cores in CORES:
        r = run_isolated({"backend": "spark", "input": sample_path(1.0), "cores": cores, "repeats": repeats})
        rows.append({
            "machine_id": mid, "cores": cores, "rows": r["rows"],
            "session_seconds": r["session_seconds"], "warmup_seconds": r["warmup_seconds"],
            "seconds_median": r["seconds_median"], "seconds_min": min(r["run_seconds"]),
            "seconds_max": max(r["run_seconds"]), "repeats": repeats,
            "peak_rss_mb": r["peak_rss_mb"],
        })
        log.info("C local[%d]: %.1f s", cores, r["seconds_median"])
    base = rows[0]["seconds_median"]
    for r in rows:
        r["speedup"] = round(base / r["seconds_median"], 3)
        r["efficiency"] = round(r["speedup"] / r["cores"], 3)
    write_results("experiment_c_cores", rows)
    return rows


# --------------------------------------------------------------------------- B: backends


def experiment_b(mid: str, repeats: int) -> list[dict]:
    from experiments.common import code_lines
    from pipeline.run_batches import list_batches

    batch = next(b for b in list_batches(path_from_settings("parquet_dir")) if b.batch_id == B_BATCH)
    src = Path(__file__).resolve().parents[1]
    spark_functions = ["_is_present", "_count", "_row_level_conditions", "_evaluate_row_level",
                       "_row_hash_columns", "_evaluate_uniqueness", "evaluate_batch"]
    loc = {
        # evaluation code only: catalogue loading and scoring are shared by both backends
        "spark": code_lines(src / "rules" / "engine.py", spark_functions)
        + code_lines(src / "profiling" / "profile.py", ["row_hash"]),
        "duckdb": code_lines(src / "rules" / "duckdb_engine.py"),
    }

    rows, counts = [], {}
    for scope, path in (("batch", str(batch.path)), ("full", sample_path(1.0))):
        for backend in ("spark", "duckdb"):
            job = {"backend": backend, "input": path, "repeats": repeats,
                   **({"cores": 4} if backend == "spark" else {"threads": 4})}
            r = run_isolated(job)
            counts[(scope, backend)] = r["counts"]
            rows.append({
                "machine_id": mid, "backend": backend, "scope": scope,
                "input": B_BATCH if scope == "batch" else "all", "rows": r["rows"],
                "parallelism": 4, "session_seconds": r["session_seconds"],
                "warmup_seconds": r["warmup_seconds"], "seconds_median": r["seconds_median"],
                "seconds_min": min(r["run_seconds"]), "seconds_max": max(r["run_seconds"]),
                "repeats": repeats, "peak_rss_mb": r["peak_rss_mb"],
                "throughput_rows_per_s": round(r["rows"] / r["seconds_median"]),
                "lines_of_code": loc[backend],
            })
            log.info("B %-6s %-5s %.2f s, %.0f MB", backend, scope, r["seconds_median"], r["peak_rss_mb"])
    # Same rules, same data: the per-rule counts must agree, or the timing comparison is void.
    for r in rows:
        spark_c, duck_c = counts[(r["scope"], "spark")], counts[(r["scope"], "duckdb")]
        diff = sorted(k for k in spark_c if spark_c[k] != duck_c.get(k))
        r["counts_match_spark"] = not diff
        r["rules_differing"] = ";".join(diff)
    write_results("experiment_b_backends", rows)
    differing = [(r["scope"], r["rules_differing"]) for r in rows if r["backend"] == "duckdb" and r["rules_differing"]]
    if differing:
        log.warning("DuckDB and Spark disagree on: %s", differing)
        _write_count_diffs(counts)
    return rows


def _write_count_diffs(counts) -> None:
    rows = []
    for scope in ("batch", "full"):
        s, d = counts[(scope, "spark")], counts[(scope, "duckdb")]
        for rule in sorted(s):
            if s[rule] != d.get(rule):
                rows.append({"scope": scope, "rule_id": rule,
                             "spark_evaluated": s[rule][0], "spark_failed": s[rule][1],
                             "duckdb_evaluated": d[rule][0], "duckdb_failed": d[rule][1]})
    write_results("experiment_b_count_differences", rows)


# --------------------------------------------------------------------------- main


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("experiments", nargs="*", default=["A", "C", "D", "B"])
    parser.add_argument("--repeats", type=int, default=3, help="measured runs per configuration")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    mid = write_machine_spec()
    for name in [e.upper() for e in args.experiments]:
        log.info("=== Experiment %s ===", name)
        if name == "A":
            experiment_a(mid, args.repeats)
        elif name == "C":
            experiment_c(mid, args.repeats)
        elif name == "D":
            from experiments.detection import experiment_d
            experiment_d(mid)
        elif name == "B":
            experiment_b(mid, args.repeats)
        else:
            raise SystemExit(f"Unknown experiment {name!r}")


if __name__ == "__main__":
    main()
