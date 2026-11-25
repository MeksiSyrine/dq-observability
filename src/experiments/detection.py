"""Experiment D — detection quality, measured by a row-level join with the ground truth.

For each injected batch:
  flagged_source[rule]   = ids the rule flags on the clean bronze batch
  flagged_injected[rule] = ids the rule flags on the corrupted copy
  truth[rule]            = ids of results/injection/row_faults.csv targeting the rule

Real batches are not clean, so a rule's flags on the corrupted copy mix injected faults with
defects that were already there. Those pre-existing defects are true defects, not false
positives of the injection; they are separated out:
  new = flagged_injected - flagged_source
  TP = |new ∩ truth|    FP = |new - truth|    FN = |truth - flagged_injected|
precision_raw (all flags of the corrupted batch against the truth) is reported as well, to show
what a naive count comparison would conclude.

Detector-only faults (drop_fraction, shift_distribution) cannot be caught by a rule: they are
scored by the detector they were designed for, on the clean and on the corrupted batch.

Schema faults (drop_column, add_column, retype_column) are column-level: the unit of the
schema detector is a (batch, check, column) triple, e.g. (2022-09, missing_column,
visibility_mi). Its flags are joined with the truth at that level, on the corrupted copy AND
the clean original of EVERY injected batch, not only the schema ones: the 1 % corrupt_format of
2022-06 must not read as a retyped column, and a clean batch must raise nothing.
"""
from __future__ import annotations

import csv
import json
import logging
from pathlib import Path

from common.config import CONFIG_DIR, path_from_settings
from experiments.common import write_results

log = logging.getLogger("experiments.d")


def prf(flag_source: set, flag_injected: set, truth: set) -> dict:
    """Precision / recall / F1 of one rule on one batch (see module doc)."""
    new = flag_injected - flag_source
    tp, fp, fn = len(new & truth), len(new - truth), len(truth - flag_injected)
    precision = tp / (tp + fp) if tp + fp else None
    recall = tp / (tp + fn) if tp + fn else None
    f1 = (2 * precision * recall / (precision + recall)
          if precision is not None and recall is not None and precision + recall else None)
    raw = len(flag_injected & truth) / len(flag_injected) if flag_injected else None
    return {
        "truth_rows": len(truth), "flagged_source": len(flag_source),
        "flagged_injected": len(flag_injected), "new_flags": len(new),
        "tp": tp, "fp": fp, "fn": fn,
        "precision": None if precision is None else round(precision, 6),
        "recall": None if recall is None else round(recall, 6),
        "f1": None if f1 is None else round(f1, 6),
        "precision_raw": None if raw is None else round(raw, 6),
    }


def read_truth(path: Path) -> dict[str, dict[str, set[str]]]:
    """batch_id -> rule_id -> ids, from the long-format ground truth."""
    truth: dict[str, dict[str, set[str]]] = {}
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["target_rule_id"]:
                truth.setdefault(r["batch_id"], {}).setdefault(r["target_rule_id"], set()).add(r["row_id"])
    return truth


def read_faults(log_dir: Path) -> list[dict]:
    faults = []
    for path in sorted(log_dir.glob("[0-9][0-9][0-9][0-9]-[0-9][0-9].csv")):
        with open(path, newline="", encoding="utf-8") as f:
            faults += list(csv.DictReader(f))
    return faults


def rule_rows(mid, batch_id, catalogue, flagged_source, flagged_injected, truth, faults) -> list[dict]:
    targeting: dict[str, list[str]] = {}
    for fault in faults:
        for rule_id in filter(None, fault["target_rule_ids"].split(";")):
            targeting.setdefault(rule_id, []).append(fault["fault_id"])
    rows = []
    for rule in catalogue.rules:
        rows.append({
            "machine_id": mid, "batch_id": batch_id, "rule_id": rule.id,
            "dimension": rule.dimension, "targeted": rule.id in targeting,
            "fault_ids": ";".join(targeting.get(rule.id, [])),
            **prf(flagged_source[rule.id], flagged_injected[rule.id], truth.get(rule.id, set())),
        })
    return rows


def detector_rows(mid, spark, faults, injected_root: Path, settings) -> list[dict]:
    """Volume and seasonal-drift detectors on the detector-only faults, clean vs corrupted."""
    from anomaly.detect import (SEASONAL, compute_profiles, detect_distribution, detect_volume,
                                read_batches, unique_edges)

    batches = read_batches(path_from_settings("exports_dir") / "batch_metrics.csv")
    baseline = json.loads((path_from_settings("results_dir") / "profiling" / "baseline" /
                           "baseline.json").read_text(encoding="utf-8"))
    rows = []
    for fault in faults:
        bid, ftype = fault["batch_id"], fault["fault_type"]
        corrupted = spark.read.parquet(str(injected_root / bid))
        if ftype == "drop_fraction":
            injected_rows = corrupted.count()
            variants = {
                "clean": batches,
                "injected": [b if b.batch_id != bid else type(b)(b.batch_id, injected_rows, b.global_score)
                             for b in batches],
            }
            result = {}
            for name, series in variants.items():
                r = next(r for r in detect_volume(series, settings) if r["batch_id"] == bid)
                result[name] = r
            rows.append(_detector_row(mid, fault, "volume", "row_count", "rolling", "", result))
        elif ftype == "shift_distribution":
            column = json.loads(fault["params"])["column"]
            edges = {column: unique_edges(baseline["numeric_deciles"][column])}
            clean_counts, _ = compute_profiles(spark, path_from_settings("parquet_dir"), edges, [])
            injected_counts, _ = compute_profiles(spark, injected_root / bid, edges, [])
            counts = {"clean": clean_counts[column],
                      "injected": {**clean_counts[column], bid: injected_counts[column][bid]}}
            for metric in ("psi", "ks"):
                result = {}
                for name, per_batch in counts.items():
                    evaluated = detect_distribution(batches, {column: per_batch}, settings)
                    result[name] = next(r for r in evaluated if r["batch_id"] == bid
                                        and r["reference"] == SEASONAL and r["metric"] == metric)
                rows.append(_detector_row(mid, fault, "distribution_drift", metric, SEASONAL, column, result))
    return rows


# fault type -> the schema check it is designed to trip
SCHEMA_CHECK = {"drop_column": "missing_column", "add_column": "unexpected_column",
                "retype_column": "type_changed"}


def schema_truth(faults: list[dict]) -> set[tuple[str, str, str]]:
    """(batch_id, check, column) of every injected schema fault."""
    return {(f["batch_id"], SCHEMA_CHECK[f["fault_type"]], f["column"])
            for f in faults if f["fault_type"] in SCHEMA_CHECK}


def schema_flags(rows: list[dict]) -> set[tuple[str, str, str]]:
    """(batch_id, check, column) of every schema evaluation that would open an alert."""
    return {(r["batch_id"], r["metric"], r["column"]) for r in rows if r["severity"] != "none"}


def schema_prf(truth: set, flagged: set) -> list[dict]:
    """Precision / recall / F1 per check and overall. A check with no truth and no flag has
    neither precision nor recall (None), which is not the same as 1.0."""
    rows = []
    for check in (*SCHEMA_CHECK.values(), "all"):
        t = {x for x in truth if check in ("all", x[1])}
        f = {x for x in flagged if check in ("all", x[1])}
        tp, fp, fn = len(t & f), len(f - t), len(t - f)
        p = tp / (tp + fp) if tp + fp else None
        r = tp / (tp + fn) if tp + fn else None
        rows.append({"check": check, "truth": len(t), "flagged": len(f), "tp": tp, "fp": fp, "fn": fn,
                     "precision": p, "recall": r,
                     "f1": 2 * p * r / (p + r) if p is not None and r is not None and p + r else None})
    return rows


def schema_rows(mid, spark, faults, injected_root: Path, settings) -> tuple[list[dict], list[dict]]:
    """Schema detector on the corrupted copy and the clean original of every injected batch."""
    from anomaly.schema_drift import count_unreadable, detect_schema, observe_columns
    from common.schema import load_contract

    contract = list(load_contract())
    bronze = path_from_settings("parquet_dir")
    batch_ids = sorted({f["batch_id"] for f in faults})
    truth = schema_truth(faults)

    clean_columns = observe_columns(bronze)
    clean_unreadable = count_unreadable(spark, bronze, contract, batch_ids)
    evaluated = {"clean": detect_schema(batch_ids, clean_columns, clean_unreadable, contract, settings),
                 "injected": []}
    for bid in batch_ids:
        root = injected_root / bid
        evaluated["injected"] += detect_schema(
            [bid], observe_columns(root), count_unreadable(spark, root, contract), contract, settings)

    summary, detail = [], []
    for scope, rows in evaluated.items():
        flagged = schema_flags(rows)
        scope_truth = truth if scope == "injected" else set()  # a clean batch has no schema fault
        for r in schema_prf(scope_truth, flagged):
            summary.append({"machine_id": mid, "scope": scope, "batches": len(batch_ids), **r})
        for bid, check, column in sorted(scope_truth | flagged):
            key = (bid, check, column)
            row = next(r for r in rows if (r["batch_id"], r["metric"], r["column"]) == key) \
                if key in flagged else None
            detail.append({"machine_id": mid, "scope": scope, "batch_id": bid, "check": check,
                           "column": column,
                           "outcome": "tp" if key in flagged and key in scope_truth
                           else "fp" if key in flagged else "fn",
                           "severity": row["severity"] if row else "none",
                           "score": row["score"] if row else None,
                           "details": row["details"] if row else ""})
    return summary, detail


def with_contract_columns(df):
    """Add every contract column the frame lacks, as NULL strings.

    How the rules must see a dropped column: missing on every row. Without it, the rule engine
    fails on the first rule that names the column, instead of measuring it.
    """
    from pyspark.sql import functions as F

    from common.schema import load_contract

    missing = [c.name for c in load_contract() if c.name not in df.columns]
    for c in missing:
        df = df.withColumn(c, F.lit(None).cast("string"))
    return df


def _detector_row(mid, fault, detector, metric, reference, column, result) -> dict:
    clean, injected = result["clean"], result["injected"]
    return {
        "machine_id": mid, "batch_id": fault["batch_id"], "fault_id": fault["fault_id"],
        "fault_type": fault["fault_type"], "detector": detector, "metric": metric,
        "reference": reference, "column": column,
        "score_clean": clean["score"], "severity_clean": clean["severity"],
        "score_injected": injected["score"], "severity_injected": injected["severity"],
        "confidence": injected.get("confidence", ""),
        # detected = the fault makes the detector fire where the clean batch did not
        "detected": injected["severity"] != "none" and clean["severity"] == "none",
    }


def experiment_d(mid: str) -> None:
    from anomaly.detect import Settings
    from common.spark import get_spark
    from pipeline.run_batches import list_batches, read_batch
    from rules.engine import failing_rows_by_rule, load_catalogue

    log_dir = path_from_settings("results_dir") / "injection"
    injected_root = path_from_settings("injected_dir")
    bronze = path_from_settings("parquet_dir")
    catalogue = load_catalogue(CONFIG_DIR / "rules.yml")
    truth = read_truth(log_dir / "row_faults.csv")
    faults = read_faults(log_dir)
    spark = get_spark("experiment-d")
    available = {b.batch_id: b for b in list_batches(bronze)}

    rule_results = []
    for bid in sorted({f["batch_id"] for f in faults}):
        log.info("D %s: flags on the clean and the corrupted batch...", bid)
        flagged_source = failing_rows_by_rule(read_batch(spark, bronze, available[bid]), catalogue)
        flagged_injected = failing_rows_by_rule(
            with_contract_columns(spark.read.parquet(str(injected_root / bid))), catalogue)
        batch_faults = [f for f in faults if f["batch_id"] == bid]
        rule_results += rule_rows(mid, bid, catalogue, flagged_source, flagged_injected,
                                  truth.get(bid, {}), batch_faults)
    write_results("experiment_d_rules", rule_results)

    detector_faults = [f for f in faults if f["fault_type"] in ("drop_fraction", "shift_distribution")]
    write_results("experiment_d_detectors",
                  detector_rows(mid, spark, detector_faults, injected_root, Settings.load()))

    log.info("D schema: schema_drift on the clean and corrupted copies of %d batches...",
             len({f["batch_id"] for f in faults}))
    summary, detail = schema_rows(mid, spark, faults, injected_root, Settings.load())
    write_results("experiment_d_schema", summary)
    write_results("experiment_d_schema_flags", detail)
