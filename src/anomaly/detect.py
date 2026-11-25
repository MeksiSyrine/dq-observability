"""Part 3 — anomaly and drift detection over the batch history.

Usage:
    python -m anomaly.detect                     # every detector, rewrites anomalies + alerts
    python -m anomaly.detect --skip-distribution # without the two Spark passes (quick)

Inputs:  exports/batch_metrics.csv, exports/attribute_completeness.csv (pipeline, part 4),
         results/profiling/baseline/baseline.json and columns.csv (profiling, part 1),
         the bronze layer for the per-batch value distributions and the schema type check
         (three grouped Spark jobs), and its Parquet footers for the schema columns (no Spark).
Outputs: exports/anomalies.csv (one row per evaluation), exports/alerts.csv (one per episode).

Two references, because each is blind where the other sees:
  * rolling — the previous `rolling_window` scored batches. Catches sudden changes, but adapts
    to a permanent step: after a few batches the new level IS the median (2019-04 on this data).
  * baseline — the fixed profiling baseline (whole dataset). Keeps seeing a lasting shift, but
    is blind to a short dip that stays close to the long-run level.
  * seasonal — distribution_drift only, and its primary reference: the same calendar month in
    all prior years, pooled. Monthly weather distributions differ from any reference mixing
    seasons, so baseline and rolling are reported for numeric distributions but do not alert
    (settings: alerts.report_only).
volume and score_drop are rolling only: no fixed reference exists for them (volume grows
structurally over 2016-2023; profiling computes no quality score).

schema_drift (src/anomaly/schema_drift.py) compares each batch with config/schema.yml: missing,
unexpected and retyped columns, against the fixed reference "contract".

Every threshold comes from config/settings.yml (`anomaly:`).
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import math
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
from scipy.spatial.distance import jensenshannon

from common.config import load_settings, path_from_settings
from export import tables

log = logging.getLogger("anomaly")

SEVERITIES = ("none", "info", "warning", "critical")
SCORED = "scored"
INSUFFICIENT = "insufficient_history"
SKIPPED = "skipped_small_batch"
NO_VALUES = "skipped_no_values"  # the column has no present value in this batch
ROLLING, BASELINE, SEASONAL = "rolling", "baseline", "seasonal"
CONTRACT = "contract"  # schema_drift: the batch against config/schema.yml
SCHEMA_METRICS = ("missing_column", "unexpected_column", "type_changed")
NULL_KEY = "__NULL__"  # how profiling.build_baseline stores NULL
OTHER = "__OTHER__"    # categories absent from the baseline


# --------------------------------------------------------------------------- settings


@dataclass(frozen=True)
class Settings:
    min_batch_rows: int
    window: int
    mad_constant: float
    mad_floor: dict
    zscore: dict
    completeness_baseline: dict
    psi: dict
    psi_epsilon: float
    ks: dict
    js_distance: dict
    min_alert_severity: str
    # (detector, reference) pairs written to anomalies.csv but never opening an alert
    report_only: frozenset = frozenset()
    # An open alert closes after this many consecutive normal scored batches (1 = at once).
    close_after: int = 1
    # Detectors whose metrics form ONE alert condition (e.g. psi and ks of the same column).
    merge_metrics: frozenset = frozenset()
    # schema_drift: share of a typed column's present values failing to cast above which the
    # column counts as retyped, and the fixed severity of each schema metric.
    schema_type_changed_rate: float = 0.5
    schema_severity: dict = field(default_factory=lambda: {
        "missing_column": "critical", "type_changed": "critical", "unexpected_column": "warning"})

    @classmethod
    def from_dict(cls, raw: dict) -> "Settings":
        schema = raw.get("schema_drift", {})
        s = cls(
            min_batch_rows=int(raw["min_batch_rows"]),
            window=int(raw["rolling_window"]),
            mad_constant=float(raw["mad_constant"]),
            mad_floor={k: float(v) for k, v in raw["mad_floor"].items()},
            zscore=raw["zscore"],
            completeness_baseline=raw["completeness_baseline"],
            psi=raw["psi"],
            psi_epsilon=float(raw["psi_epsilon"]),
            ks=raw["ks"],
            js_distance=raw["js_distance"],
            min_alert_severity=raw["alerts"]["min_severity"],
            report_only=frozenset(tuple(x.split("/")) for x in raw["alerts"].get("report_only", [])),
            close_after=int(raw["alerts"].get("close_after", 1)),
            merge_metrics=frozenset(raw["alerts"].get("merge_metrics", [])),
            **({"schema_type_changed_rate": float(schema["type_changed_rate"])}
               if "type_changed_rate" in schema else {}),
            **({"schema_severity": dict(schema["severity"])} if "severity" in schema else {}),
        )
        if not 0 < s.schema_type_changed_rate <= 1:
            raise ValueError("schema_drift.type_changed_rate must be in (0, 1]")
        if set(s.schema_severity) != set(SCHEMA_METRICS) \
                or not set(s.schema_severity.values()) <= set(SEVERITIES[1:]):
            raise ValueError(f"schema_drift.severity needs exactly {SCHEMA_METRICS}, "
                             f"each one of {SEVERITIES[1:]}")
        if s.close_after < 1:
            raise ValueError("alerts.close_after must be >= 1")
        for levels in (s.zscore, s.completeness_baseline, s.psi, s.ks, s.js_distance):
            unknown = set(levels) - set(SEVERITIES[1:])
            if unknown:
                raise ValueError(f"Unknown severity level(s) {unknown} in settings")
        if s.min_alert_severity not in SEVERITIES[1:]:
            raise ValueError(f"alerts.min_severity must be one of {SEVERITIES[1:]}")
        for pair in s.report_only:
            if len(pair) != 2 or pair[1] not in (ROLLING, BASELINE, SEASONAL, CONTRACT):
                raise ValueError(f"alerts.report_only entries are 'detector/reference', got {pair}")
        return s

    @classmethod
    def load(cls) -> "Settings":
        return cls.from_dict(load_settings()["anomaly"])


# --------------------------------------------------------------------------- statistics


def severity(magnitude: float | None, levels: dict) -> str:
    """Highest level whose threshold `magnitude` reaches; 'none' otherwise."""
    if magnitude is None or not math.isfinite(magnitude):
        return "none"
    for level in ("critical", "warning", "info"):
        if level in levels and magnitude >= float(levels[level]):
            return level
    return "none"


def robust_z(x: float, history: list[float], constant: float, floor: float) -> tuple[float, float, float]:
    """(z, median, MAD) with z = constant * (x - median) / max(MAD, floor)."""
    med = float(np.median(history))
    mad = float(np.median(np.abs(np.asarray(history) - med)))
    return constant * (x - med) / max(mad, floor), med, mad


def psi(p: np.ndarray, q: np.ndarray, epsilon: float) -> float:
    """Population Stability Index of distribution p against reference q (proportions)."""
    p, q = np.maximum(p, epsilon), np.maximum(q, epsilon)
    return float(np.sum((p - q) * np.log(p / q)))


def ks_binned(p: np.ndarray, q: np.ndarray) -> float:
    """Largest gap between the two CDFs at the bin edges.

    The exact two-sample KS statistic needs the raw values; on decile bins it is evaluated at
    9 points only, so this is a lower bound of the exact D (equal when the gap peaks at an edge).
    """
    return float(np.max(np.abs(np.cumsum(p) - np.cumsum(q))))


def js_distance(p: dict[str, float], q: dict[str, float]) -> float:
    """Jensen-Shannon distance, base 2, in [0, 1]."""
    keys = sorted(set(p) | set(q))
    return float(jensenshannon([p.get(k, 0.0) for k in keys], [q.get(k, 0.0) for k in keys], base=2))


def _proportions(counts) -> np.ndarray | None:
    arr = np.asarray(counts, dtype=float)
    total = arr.sum()
    return arr / total if total > 0 else None


def _frequencies(counts: dict[str, float]) -> dict[str, float] | None:
    total = sum(counts.values())
    return {k: v / total for k, v in counts.items()} if total > 0 else None


# --------------------------------------------------------------------------- rows


def _row(batch_id, detector, metric, reference, column, observed=None, expected=None,
         score=None, sev="none", status=SCORED, details="", confidence="") -> dict:
    def num(v):
        return None if v is None or not math.isfinite(v) else round(float(v), 6)
    return {
        "batch_id": batch_id, "detector": detector, "metric": metric, "reference": reference,
        "column": column or "", "observed": num(observed), "expected": num(expected),
        "score": num(score), "severity": sev, "status": status, "confidence": confidence,
        "details": details,
    }


@dataclass(frozen=True)
class Batch:
    batch_id: str
    row_count: int
    global_score: float


def _eligible(batches: list[Batch], s: Settings) -> set[str]:
    return {b.batch_id for b in batches if b.row_count >= s.min_batch_rows}


def _rolling_z(batches, values: dict[str, float], eligible, s: Settings, floor: float,
               detector: str, metric: str, column: str | None, levels: dict) -> list[dict]:
    """Robust z of each batch against the previous `window` scored batches."""
    rows, history = [], []
    for b in batches:
        bid = b.batch_id
        if bid not in eligible:
            rows.append(_row(bid, detector, metric, ROLLING, column, values.get(bid),
                             status=SKIPPED, details=f"{b.row_count} rows < min_batch_rows {s.min_batch_rows}"))
            continue
        x = values[bid]
        if len(history) < s.window:
            rows.append(_row(bid, detector, metric, ROLLING, column, x, status=INSUFFICIENT,
                             details=f"{len(history)} of {s.window} reference batches"))
        else:
            z, med, mad = robust_z(x, history[-s.window:], s.mad_constant, floor)
            rows.append(_row(bid, detector, metric, ROLLING, column, x, med, z, severity(abs(z), levels),
                             details=f"median/MAD of previous {s.window} batches, MAD={mad:.6g}"))
        history.append(x)
    return rows


# --------------------------------------------------------------------------- detectors


def detect_volume(batches: list[Batch], s: Settings) -> list[dict]:
    values = {b.batch_id: float(b.row_count) for b in batches}
    return _rolling_z(batches, values, _eligible(batches, s), s, s.mad_floor["row_count"],
                      "volume", "row_count", None, s.zscore)


def detect_score_drop(batches: list[Batch], s: Settings) -> list[dict]:
    values = {b.batch_id: b.global_score for b in batches}
    return _rolling_z(batches, values, _eligible(batches, s), s, s.mad_floor["global_score"],
                      "score_drop", "global_score", None, s.zscore)


def detect_completeness(
    batches: list[Batch], missing: dict[str, dict[str, float]], baseline: dict[str, float], s: Settings
) -> list[dict]:
    """missing: column -> batch_id -> missing rate. baseline: column -> profiling missing rate."""
    eligible = _eligible(batches, s)
    rows = []
    for column in sorted(missing):
        series = missing[column]
        present = [b for b in batches if b.batch_id in series]
        rows += _rolling_z(present, series, eligible, s, s.mad_floor["missing_rate"],
                           "completeness_drift", "missing_rate", column, s.zscore)
        if column not in baseline:
            continue
        ref = baseline[column]
        for b in present:
            x = series[b.batch_id]
            if b.batch_id not in eligible:
                rows.append(_row(b.batch_id, "completeness_drift", "missing_rate", BASELINE, column, x,
                                 ref, status=SKIPPED, details=f"{b.row_count} rows < min_batch_rows"))
                continue
            dev = x - ref
            rows.append(_row(b.batch_id, "completeness_drift", "missing_rate", BASELINE, column, x, ref,
                             dev, severity(abs(dev), s.completeness_baseline),
                             details="score = batch missing rate - profiling baseline missing rate"))
    return rows


@dataclass(frozen=True)
class Reference:
    """What a batch is compared with: (q, status, confidence, details) = provider(batch_id, prior).

    `prior` holds (batch_id, counts) of the earlier scored batches that had values. q is None
    with status INSUFFICIENT when there is not enough history, with status None when this
    reference does not exist for the column (then no row is written).
    """
    name: str
    provider: object


def _fixed(name: str, q, details: str = "") -> Reference:
    return Reference(name, lambda _bid, _prior: (q, None, "", details))


def _rolling(s: Settings, pool) -> Reference:
    def provider(_bid, prior):
        if len(prior) < s.window:
            return None, INSUFFICIENT, "", f"{len(prior)} of {s.window} reference batches"
        return pool([c for _, c in prior[-s.window:]]), SCORED, "", f"pooled previous {s.window} batches"
    return Reference(ROLLING, provider)


def _seasonal(pool) -> Reference:
    """Same calendar month in every prior year, pooled.

    A monthly batch of temperatures cannot match a whole-year distribution: against the fixed
    baseline or a 12-month window, July drifts every year. Measured before this reference:
    temperature_f PSI median 1.0 (baseline), flagged in 99% of batches (seasonal: 21%).
    """
    def provider(bid, prior):
        month = bid[5:7]
        same = [(pb, c) for pb, c in prior if pb[5:7] == month]
        if not same:
            return None, INSUFFICIENT, "", f"no prior {month} batch"
        years = ",".join(pb[:4] for pb, _ in same)
        if len(same) == 1:
            return pool([c for _, c in same]), SCORED, "low", f"same month, 1 prior year ({years}): low confidence"
        return pool([c for _, c in same]), SCORED, "high", f"same month, {len(same)} prior years ({years})"
    return Reference(SEASONAL, provider)


def _divergence_rows(batches, per_batch, references: list[Reference], s: Settings,
                     detector: str, column: str, measures) -> list[dict]:
    """Shared loop of the drift detectors.

    per_batch: batch_id -> counts (array or dict); measures: [(metric, fn(p, q, reference), levels)].
    """
    eligible = _eligible(batches, s)
    rows, prior = [], []
    for b in batches:
        bid = b.batch_id
        counts = per_batch.get(bid)
        if bid not in eligible:
            for metric, _, _ in measures:
                for ref in references:
                    rows.append(_row(bid, detector, metric, ref.name, column, status=SKIPPED,
                                     details=f"{b.row_count} rows < min_batch_rows"))
            continue
        p = None if counts is None else (_frequencies(counts) if isinstance(counts, dict) else _proportions(counts))
        resolved = [(ref.name, *ref.provider(bid, prior)) for ref in references]
        for metric, fn, levels in measures:
            for name, q, status, confidence, details in resolved:
                if p is None:
                    rows.append(_row(bid, detector, metric, name, column, status=NO_VALUES,
                                     details="no present value in this batch"))
                elif q is None and status == INSUFFICIENT:
                    rows.append(_row(bid, detector, metric, name, column, status=INSUFFICIENT,
                                     details=details))
                elif q is None:
                    continue  # this reference does not exist for the column
                else:
                    value = fn(p, q, name)
                    rows.append(_row(bid, detector, metric, name, column, score=value,
                                     sev=severity(value, levels), confidence=confidence,
                                     details=details))
        if p is not None:
            prior.append((bid, counts))
    return rows


def detect_distribution(batches, numeric_counts, s: Settings) -> list[dict]:
    """PSI and binned KS of each numeric column against three references.

    seasonal (primary, raises alerts): the same calendar month in all prior years, pooled.
    baseline and rolling: reported for context; settings `alerts.report_only` keeps them from
    opening alerts, because both mix seasons and would flag every summer and winter.

    numeric_counts: column -> batch_id -> counts per decile bin. The baseline proportions are
    the counts pooled over every batch (the profiling population, binned on its own deciles).
    """
    measures = [("psi", lambda p, q, _ref: psi(p, q, s.psi_epsilon), s.psi),
                ("ks", lambda p, q, _ref: ks_binned(p, q), s.ks)]

    def pool(list_of_counts):
        return _proportions(np.sum(list_of_counts, axis=0))

    rows = []
    for column in sorted(numeric_counts):
        per_batch = numeric_counts[column]
        references = [_seasonal(pool), _fixed(BASELINE, pool(list(per_batch.values()))),
                      _rolling(s, pool)]
        rows += _divergence_rows(batches, per_batch, references, s, "distribution_drift",
                                 column, measures)
    return rows


def detect_categorical(batches, categorical_counts, baseline_freq, s: Settings) -> list[dict]:
    """Jensen-Shannon distance of each categorical column's frequencies.

    NULL and blank values are left out (completeness_drift measures them). Values absent from
    the baseline are grouped as __OTHER__ when comparing with it.
    """
    def pool(list_of_counts):
        merged: dict[str, float] = {}
        for counts in list_of_counts:
            for k, v in counts.items():
                merged[k] = merged.get(k, 0.0) + v
        return _frequencies(merged)

    rows = []
    for column in sorted(categorical_counts):
        base = baseline_freq.get(column)
        base = None if base is None else _frequencies(
            {k: v for k, v in base.items() if k != NULL_KEY and k.strip() != ""})
        per_batch = {}
        for bid, counts in categorical_counts[column].items():
            clean = {k: v for k, v in counts.items() if k is not None and k.strip() != ""}
            per_batch[bid] = clean if clean else None
        # Against the baseline, categories it never saw are grouped as __OTHER__; against the
        # rolling window, raw categories are compared.
        def measure(p, q, ref, base=base):
            if ref == BASELINE:
                grouped: dict[str, float] = {}
                for k, v in p.items():
                    key = k if k in base else OTHER
                    grouped[key] = grouped.get(key, 0.0) + v
                p = grouped
            return js_distance(p, q)

        # seasonal is primary (sunrise_sunset, weather_condition follow the seasons); baseline
        # and rolling are report_only in settings, as for numeric distributions
        references = [_seasonal(pool), _fixed(BASELINE, base), _rolling(s, pool)]
        rows += _divergence_rows(batches, per_batch, references, s, "categorical_drift", column,
                                 [("js_distance", measure, s.js_distance)])
    return rows


# --------------------------------------------------------------------------- alerts


def build_alerts(anomalies: list[dict], s: Settings) -> list[dict]:
    """Collapse consecutive alerting evaluations of one condition into one alert episode.

    A condition = (detector, metric, reference, column). It opens on the first scored batch at
    or above `min_severity`, stays open while the following scored batches stay at or above it,
    and closes after `close_after` consecutive scored batches below it (hysteresis: a condition
    hovering around its threshold stays one alert instead of reopening every other month).
    For a detector in `merge_metrics`, its metrics form one condition (metric "ks+psi"): a batch
    alerts when any of them does, at the worst of their severities.
    Skipped and insufficient_history batches carry no information: they neither extend nor
    close an episode. Alerts opening on the same batch share an incident_id: one event seen by
    several detectors. Evaluations of a report_only (detector, reference) never open an alert.
    """
    threshold = SEVERITIES.index(s.min_alert_severity)
    by_key: dict[tuple, list[dict]] = {}
    for r in anomalies:
        if (r["detector"], r["reference"]) in s.report_only or r["status"] != SCORED:
            continue
        metric = None if r["detector"] in s.merge_metrics else r["metric"]
        by_key.setdefault((r["detector"], metric, r["reference"], r["column"]), []).append(r)

    alerts = []
    for (detector, metric, reference, column), rows in by_key.items():
        if metric is None:
            metric = "+".join(sorted({r["metric"] for r in rows}))
        key = (detector, metric, reference, column)
        # one representative evaluation per batch: the worst (merged metrics share a batch)
        worst_of_batch: dict[str, dict] = {}
        for r in rows:
            current = worst_of_batch.get(r["batch_id"])
            if current is None or SEVERITIES.index(r["severity"]) > SEVERITIES.index(current["severity"]):
                worst_of_batch[r["batch_id"]] = r

        episode, normal_run = None, 0
        for batch_id in sorted(worst_of_batch):
            r = worst_of_batch[batch_id]
            level = SEVERITIES.index(r["severity"])
            if level >= threshold:
                if episode is None:
                    episode = {"first": r, "last": r, "worst": r, "batches": 0}
                episode["last"] = r
                episode["batches"] += 1
                normal_run = 0
                if level > SEVERITIES.index(episode["worst"]["severity"]):
                    episode["worst"] = r
            elif episode is not None:
                normal_run += 1
                if normal_run >= s.close_after:
                    alerts.append(_alert(key, episode, still_open=False))
                    episode, normal_run = None, 0
        if episode is not None:
            # also open when the last batches are normal but fewer than close_after
            alerts.append(_alert(key, episode, still_open=True))
    alerts.sort(key=lambda a: (a["first_seen"], a["source_detector"], a["metric"], a["reference"], a["column"]))
    return alerts


def _fmt(v) -> str:
    if v is None:
        return "-"
    return f"{v:,.0f}" if abs(v) >= 1000 else f"{v:.4g}"


def _alert(key, episode, still_open: bool) -> dict:
    detector, metric, reference, column = key
    first, worst = episode["first"], episode["worst"]
    target = f"{metric} of {column}" if column else metric
    expected = f" vs expected {_fmt(first['expected'])}" if first["expected"] is not None else ""
    observed = f"observed {_fmt(first['observed'])}{expected}, " if first["observed"] is not None else ""
    message = (
        f"{detector}: {target} ({reference}) — {observed}score {_fmt(first['score'])} "
        f"at {first['batch_id']}; worst {worst['severity']} (score {_fmt(worst['score'])}) "
        f"at {worst['batch_id']}; {episode['batches']} batch(es)"
        + (", still open" if still_open else f", closed after {episode['last']['batch_id']}")
        + ("; opened on low-confidence evidence (1 prior year)" if first.get("confidence") == "low" else "")
    )
    return {
        "batch_id": first["batch_id"],
        "alert_id": f"{first['batch_id']}|{detector}|{metric}|{reference}|{column}",
        "incident_id": f"INC-{first['batch_id']}",
        "source_detector": detector,
        "metric": metric,
        "reference": reference,
        "column": column,
        "severity": worst["severity"],
        "message": message,
        "first_seen": first["batch_id"],
        "last_seen": episode["last"]["batch_id"],
        "batches": episode["batches"],
        "still_open": still_open,
    }


# --------------------------------------------------------------------------- inputs


def read_batches(path: Path) -> list[Batch]:
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    batches = []
    for r in rows:
        if not r["year"]:
            # Undated rows have no position in a time series: rolling detectors cannot use them.
            log.warning("Batch %s has no date: excluded from detection", r["batch_id"])
            continue
        batches.append(Batch(r["batch_id"], int(r["row_count"]), float(r["global_score"])))
    return sorted(batches, key=lambda b: b.batch_id)


def read_missing_rates(path: Path) -> dict[str, dict[str, float]]:
    out: dict[str, dict[str, float]] = {}
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            rows = int(r["row_count"])
            if rows:
                out.setdefault(r["column"], {})[r["batch_id"]] = int(r["missing_count"]) / rows
    return out


def read_baseline_missing(path: Path) -> dict[str, float]:
    if not path.exists():
        log.warning("%s not found: completeness_drift runs without its baseline reference", path)
        return {}
    with open(path, newline="", encoding="utf-8") as f:
        return {r["column"]: float(r["missing_rate"]) for r in csv.DictReader(f) if r["missing_rate"]}


def compute_profiles(spark, root: Path, numeric_edges: dict[str, list[float]],
                     categorical: list[str]) -> tuple[dict, dict]:
    """Per-batch value distributions, in two Spark jobs grouped by partition.

    Returns (numeric: column -> batch -> counts per bin, categorical: column -> batch -> {value: count}).
    One groupBy over the whole bronze layer gives every batch at once; one scan per batch
    would read the same data 87 times.
    """
    from pyspark.sql import functions as F

    df = spark.read.parquet(str(root))
    batch_id = F.format_string("%04d-%02d", F.col("start_year"), F.col("start_month")).alias("batch_id")
    df = df.filter(F.col("start_year").isNotNull())

    numeric: dict = {}
    if numeric_edges:
        exprs, layout = [], []
        for c, edges in numeric_edges.items():
            v = F.col(c).cast("double")
            # bin k = number of edges strictly below v: (-inf, e1], (e1, e2], ..., (e_n, inf)
            b = sum(((v > F.lit(e)).cast("int") for e in edges), F.lit(0))
            for k in range(len(edges) + 1):
                exprs.append(F.count(F.when(b == k, 1)).alias(f"n{len(layout)}"))
                layout.append((c, k))
        log.info("Profiling %d numeric columns per batch (one Spark job)...", len(numeric_edges))
        for r in df.groupBy(batch_id).agg(*exprs).collect():
            for i, (c, k) in enumerate(layout):
                numeric.setdefault(c, {}).setdefault(r["batch_id"], [0] * (len(numeric_edges[c]) + 1))
                numeric[c][r["batch_id"]][k] = r[f"n{i}"]

    cats: dict = {}
    if categorical:
        log.info("Profiling %d categorical columns per batch (one Spark job)...", len(categorical))
        pairs = df.select(batch_id, F.explode(F.array(*[
            F.struct(F.lit(c).alias("column"), F.col(c).cast("string").alias("value")) for c in categorical
        ])).alias("p")).select("batch_id", "p.column", "p.value")
        for r in pairs.groupBy("batch_id", "column", "value").count().collect():
            cats.setdefault(r["column"], {}).setdefault(r["batch_id"], {})[r["value"]] = r["count"]
    return numeric, cats


def unique_edges(edges: list[float]) -> list[float]:
    """Deciles repeat when values tie (severity: 2,2,...,2,3): keep each edge once."""
    return sorted(set(float(e) for e in edges if e is not None and math.isfinite(e)))


# --------------------------------------------------------------------------- main


def run_detection(
    batches: list[Batch],
    missing: dict,
    baseline_missing: dict,
    s: Settings,
    numeric_counts: dict | None = None,
    categorical_counts: dict | None = None,
    baseline_frequencies: dict | None = None,
    schema_columns: dict | None = None,
    schema_unreadable: dict | None = None,
    contract: list | None = None,
) -> tuple[list[dict], list[dict]]:
    anomalies = detect_volume(batches, s) + detect_score_drop(batches, s)
    anomalies += detect_completeness(batches, missing, baseline_missing, s)
    if numeric_counts:
        anomalies += detect_distribution(batches, numeric_counts, s)
    if categorical_counts:
        anomalies += detect_categorical(batches, categorical_counts, baseline_frequencies or {}, s)
    if schema_columns is not None:
        from anomaly.schema_drift import detect_schema  # imports this module: no top-level import

        anomalies += detect_schema([b.batch_id for b in batches], schema_columns, schema_unreadable,
                                   contract, s)
    anomalies.sort(key=lambda r: (r["batch_id"], r["detector"], r["metric"], r["reference"], r["column"]))
    return anomalies, build_alerts(anomalies, s)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    exports = path_from_settings("exports_dir")
    profiling = path_from_settings("results_dir") / "profiling"
    parser.add_argument("--exports", type=Path, default=exports)
    parser.add_argument("--input", type=Path, default=path_from_settings("parquet_dir"))
    parser.add_argument("--baseline", type=Path, default=profiling / "baseline" / "baseline.json")
    parser.add_argument("--profiling-columns", type=Path, default=profiling / "columns.csv")
    parser.add_argument("--skip-distribution", action="store_true",
                        help="skip distribution and categorical drift (no Spark)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    s = Settings.load()

    batches = read_batches(args.exports / "batch_metrics.csv")
    missing = read_missing_rates(args.exports / "attribute_completeness.csv")
    baseline_missing = read_baseline_missing(args.profiling_columns)
    log.info("%d batches, %d skipped (< %d rows)", len(batches),
             len(batches) - len(_eligible(batches, s)), s.min_batch_rows)

    from anomaly.schema_drift import count_unreadable, observe_columns, summary_line
    from common.schema import load_contract

    contract = list(load_contract())
    # Footers only: no data read, no Spark. Runs even with --skip-distribution.
    schema_columns = observe_columns(args.input)
    log.info("Schema: footers of %d batches read", len(schema_columns))

    numeric_counts = categorical_counts = baseline_freq = schema_unreadable = None
    if not args.skip_distribution:
        from common.spark import get_spark

        spark = get_spark("anomaly")
        baseline = json.loads(args.baseline.read_text(encoding="utf-8"))
        edges = {c: unique_edges(e) for c, e in baseline["numeric_deciles"].items() if unique_edges(e)}
        baseline_freq = baseline["categorical_frequencies"]
        numeric_counts, categorical_counts = compute_profiles(
            spark, args.input, edges, sorted(baseline_freq))
        schema_unreadable = count_unreadable(spark, args.input, contract)
    else:
        log.warning("--skip-distribution: schema type_changed is not evaluated (needs the Spark pass)")

    anomalies, alerts = run_detection(batches, missing, baseline_missing, s,
                                      numeric_counts, categorical_counts, baseline_freq,
                                      schema_columns, schema_unreadable, contract)
    tables.write_table(args.exports / "anomalies.csv", tables.ANOMALIES, anomalies)
    tables.write_table(args.exports / "alerts.csv", tables.ALERTS, alerts)

    print(summary(anomalies, alerts))
    print(summary_line([r for r in anomalies if r["detector"] == "schema_drift"], contract))


def summary(anomalies: list[dict], alerts: list[dict]) -> str:
    lines = ["", "=== Anomaly detection ===", f"{len(anomalies):,} evaluations", ""]
    by: dict[tuple, int] = {}
    for r in anomalies:
        key = (r["detector"], r["status"] if r["status"] != SCORED else r["severity"])
        by[key] = by.get(key, 0) + 1
    states = ["none", "info", "warning", "critical", INSUFFICIENT, SKIPPED, NO_VALUES]
    lines.append(f"  {'detector':<20}" + "".join(f"{st[:12]:>13}" for st in states))
    for det in sorted({d for d, _ in by}):
        lines.append(f"  {det:<20}" + "".join(f"{by.get((det, st), 0):>13,}" for st in states))
    open_alerts = [a for a in alerts if a["still_open"]]
    lines += ["", f"{len(alerts)} alerts ({len(open_alerts)} still open), "
              f"{len({a['incident_id'] for a in alerts})} incidents"]
    for sev in ("critical", "warning"):
        chosen = [a for a in alerts if a["severity"] == sev and not a["column"]]
        for a in chosen:
            lines.append(f"  [{sev}] {a['incident_id']}  {a['message']}")
    return "\n".join(lines)


if __name__ == "__main__":
    main()
