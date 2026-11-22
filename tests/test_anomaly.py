"""Tests for anomaly and drift detection (part 3).

Synthetic 32-batch series with three known events:
  * index 2   — a batch of 500 rows, below min_batch_rows: skipped, never scored;
  * index 14  — a PERMANENT step: global_score 0.95 -> 0.99, precip missing rate 0.05 -> 0.35;
  * index 26  — a TRANSIENT dip: row_count 10,000 -> 3,000 and global_score 0.99 -> 0.97.
The rolling reference must flag the step then adapt to it; the baseline reference must keep
flagging it; the dip must give one closed alert per detector, linked by one incident.
"""
from __future__ import annotations

import numpy as np
import pytest

from anomaly.detect import (
    BASELINE,
    INSUFFICIENT,
    ROLLING,
    SCORED,
    SKIPPED,
    Batch,
    Settings,
    build_alerts,
    compute_profiles,
    detect_categorical,
    detect_distribution,
    js_distance,
    ks_binned,
    psi,
    robust_z,
    run_detection,
    severity,
    unique_edges,
)

SETTINGS = Settings.from_dict({
    "min_batch_rows": 1000,
    "rolling_window": 12,
    "mad_constant": 0.6745,
    "mad_floor": {"row_count": 1.0, "global_score": 0.0005, "missing_rate": 0.002},
    "zscore": {"info": 3.0, "warning": 3.5, "critical": 5.0},
    "completeness_baseline": {"info": 0.05, "warning": 0.10, "critical": 0.25},
    "psi": {"warning": 0.10, "critical": 0.25},
    "psi_epsilon": 0.0001,
    "ks": {"warning": 0.10, "critical": 0.20},
    "js_distance": {"warning": 0.10, "critical": 0.20},
    "alerts": {"min_severity": "info"},
})

N = 32
SMALL, STEP, DIP = 2, 14, 26
IDS = [f"{2018 + i // 12}-{i % 12 + 1:02d}" for i in range(N)]


def _noise(i: int, mult: int) -> int:
    return (i * mult) % 5 - 2  # -2..2, deterministic


def _series():
    batches, precip, city = [], {}, {}
    for i, bid in enumerate(IDS):
        rows = 10_000 + 100 * _noise(i, 7)
        score = (0.95 if i < STEP else 0.99) + 0.001 * _noise(i, 3)
        if i == SMALL:
            rows = 500
        if i == DIP:
            rows, score = 3_000, 0.97
        batches.append(Batch(bid, rows, score))
        precip[bid] = (0.05 if i < STEP else 0.35) + 0.002 * _noise(i, 3)
        city[bid] = 0.0
    missing = {"precipitation_in": precip, "city": city}
    baseline = {"precipitation_in": 0.05, "city": 0.0}
    return batches, missing, baseline


@pytest.fixture(scope="module")
def detected():
    batches, missing, baseline = _series()
    return run_detection(batches, missing, baseline, SETTINGS)


def _rows(anomalies, detector, reference=ROLLING, column=""):
    return {r["batch_id"]: r for r in anomalies
            if r["detector"] == detector and r["reference"] == reference and r["column"] == column}


def _alerts(alerts, detector, reference=ROLLING, column=""):
    return [a for a in alerts
            if a["source_detector"] == detector and a["reference"] == reference and a["column"] == column]


# --------------------------------------------------------------------------- statistics


def test_robust_z():
    z, med, mad = robust_z(20.0, [10, 11, 9, 10, 12, 8], 0.6745, 0.0)
    assert (med, mad) == (10.0, 1.0)
    assert z == pytest.approx(0.6745 * 10)
    # a MAD of 0 is replaced by the floor instead of giving an infinite z
    z, _, mad = robust_z(0.01, [0.0] * 12, 0.6745, 0.002)
    assert mad == 0.0 and z == pytest.approx(0.6745 * 0.01 / 0.002)


def test_severity_levels():
    levels = {"info": 3.0, "warning": 3.5, "critical": 5.0}
    assert [severity(v, levels) for v in (2.0, 3.0, 4.9, 5.0, float("nan"))] == \
        ["none", "info", "warning", "critical", "none"]
    assert severity(0.2, {"warning": 0.1, "critical": 0.25}) == "warning"  # no info level


def test_divergences():
    uniform = np.full(10, 0.1)
    assert psi(uniform, uniform, 1e-4) == pytest.approx(0.0)
    assert ks_binned(uniform, uniform) == pytest.approx(0.0)
    shifted = np.array([0, 0, 0, 0, 0, 0.2, 0.2, 0.2, 0.2, 0.2])
    assert psi(shifted, uniform, 1e-4) > 0.25
    assert ks_binned(shifted, uniform) == pytest.approx(0.5)
    assert js_distance({"a": 1.0}, {"a": 1.0}) == pytest.approx(0.0)
    assert js_distance({"a": 1.0}, {"b": 1.0}) == pytest.approx(1.0)


def test_unique_edges():
    assert unique_edges([2.0] * 8 + [3.0]) == [2.0, 3.0]


# --------------------------------------------------------------------------- statuses


def test_small_batch_is_skipped_everywhere(detected):
    anomalies, _ = detected
    small = [r for r in anomalies if r["batch_id"] == IDS[SMALL]]
    assert small and all(r["status"] == SKIPPED for r in small)
    assert all(r["severity"] == "none" for r in small)


def test_first_twelve_scored_batches_have_insufficient_history(detected):
    anomalies, _ = detected
    volume = _rows(anomalies, "volume")
    eligible = [b for i, b in enumerate(IDS) if i != SMALL]
    for bid in eligible[:12]:
        assert volume[bid]["status"] == INSUFFICIENT
        assert volume[bid]["score"] is None
    # the skipped batch does not count as history: the 13th ELIGIBLE batch is the first scored
    assert volume[eligible[12]]["status"] == SCORED
    assert eligible[12] == IDS[13]
    # the baseline reference needs no history
    base = _rows(anomalies, "completeness_drift", BASELINE, "precipitation_in")
    assert base[IDS[0]]["status"] == SCORED


# --------------------------------------------------------------------------- step change


def test_rolling_flags_the_step_then_adapts(detected):
    anomalies, alerts = detected
    score = _rows(anomalies, "score_drop")
    assert score[IDS[STEP]]["severity"] == "critical"
    assert score[IDS[STEP]]["score"] > 0
    # once most of the window holds the new level, the step is the new normal
    assert all(score[IDS[i]]["severity"] == "none" for i in range(STEP + 7, DIP))

    step_alerts = [a for a in _alerts(alerts, "score_drop") if a["first_seen"] == IDS[STEP]]
    assert len(step_alerts) == 1  # one alert for the ongoing condition, not one per batch
    a = step_alerts[0]
    assert a["still_open"] is False
    assert a["last_seen"] < IDS[STEP + 7]
    assert a["batches"] == sum(1 for i in range(STEP, STEP + 7) if score[IDS[i]]["severity"] != "none")


def test_baseline_keeps_seeing_the_step(detected):
    anomalies, alerts = detected
    rolling = _alerts(alerts, "completeness_drift", ROLLING, "precipitation_in")
    baseline = _alerts(alerts, "completeness_drift", BASELINE, "precipitation_in")

    # rolling: flagged at the step, then adapted and closed
    assert [a["first_seen"] for a in rolling] == [IDS[STEP]]
    assert rolling[0]["still_open"] is False

    # baseline: one alert, open from the step to the end of the series
    assert len(baseline) == 1
    b = baseline[0]
    assert (b["first_seen"], b["last_seen"], b["still_open"]) == (IDS[STEP], IDS[-1], True)
    assert b["severity"] == "critical"
    assert b["batches"] == N - STEP

    rows = _rows(anomalies, "completeness_drift", BASELINE, "precipitation_in")
    assert rows[IDS[-1]]["score"] == pytest.approx(0.30 + 0.002 * _noise(N - 1, 3))


def test_constant_column_raises_nothing(detected):
    _, alerts = detected
    assert not [a for a in alerts if a["column"] == "city"]


# --------------------------------------------------------------------------- transient dip


def test_dip_is_one_closed_alert_per_detector(detected):
    anomalies, alerts = detected
    volume = _rows(anomalies, "volume")
    assert volume[IDS[DIP]]["severity"] == "critical"
    assert volume[IDS[DIP]]["score"] < 0
    assert volume[IDS[DIP]]["expected"] == pytest.approx(10_000)
    # nothing else in the volume series fires
    assert [b for b, r in volume.items() if r["severity"] != "none"] == [IDS[DIP]]

    for detector in ("volume", "score_drop"):
        dip = [a for a in _alerts(alerts, detector) if a["first_seen"] == IDS[DIP]]
        assert len(dip) == 1, detector
        assert dip[0]["last_seen"] == IDS[DIP]
        assert dip[0]["still_open"] is False


def test_detectors_firing_together_share_an_incident(detected):
    _, alerts = detected
    at_dip = [a for a in alerts if a["first_seen"] == IDS[DIP]]
    assert {a["source_detector"] for a in at_dip} == {"volume", "score_drop"}
    assert len({a["incident_id"] for a in at_dip}) == 1
    # the step is a different incident
    at_step = {a["incident_id"] for a in alerts if a["first_seen"] == IDS[STEP]}
    assert at_step and at_step.isdisjoint({a["incident_id"] for a in at_dip})


# --------------------------------------------------------------------------- alert episodes


def _eval(bid, sev, status=SCORED):
    return {"batch_id": bid, "detector": "volume", "metric": "row_count", "reference": ROLLING,
            "column": "", "observed": 1.0, "expected": 2.0, "score": -4.0, "severity": sev,
            "status": status, "details": ""}


def test_episode_dedup_and_worst_severity():
    evals = [_eval("2020-01", "none"), _eval("2020-02", "info"), _eval("2020-03", "critical"),
             _eval("2020-04", "warning"), _eval("2020-05", "none"), _eval("2020-06", "warning")]
    alerts = build_alerts(evals, SETTINGS)
    assert [(a["first_seen"], a["last_seen"], a["severity"], a["still_open"]) for a in alerts] == [
        ("2020-02", "2020-04", "critical", False),
        ("2020-06", "2020-06", "warning", True),
    ]


def test_unscored_batches_neither_extend_nor_close_an_episode():
    evals = [_eval("2020-01", "warning"), _eval("2020-02", "none", SKIPPED),
             _eval("2020-03", "warning")]
    alerts = build_alerts(evals, SETTINGS)
    assert len(alerts) == 1
    assert (alerts[0]["first_seen"], alerts[0]["last_seen"], alerts[0]["batches"]) == ("2020-01", "2020-03", 2)


def test_min_severity_filters_alerts():
    strict = Settings.from_dict({**_raw_settings(), "alerts": {"min_severity": "warning"}})
    alerts = build_alerts([_eval("2020-01", "info"), _eval("2020-02", "info")], strict)
    assert alerts == []


def _raw_settings():
    return {
        "min_batch_rows": 1000, "rolling_window": 12, "mad_constant": 0.6745,
        "mad_floor": {"row_count": 1.0, "global_score": 0.0005, "missing_rate": 0.002},
        "zscore": {"info": 3.0}, "completeness_baseline": {"info": 0.05}, "psi": {"warning": 0.1},
        "psi_epsilon": 0.0001, "ks": {"warning": 0.1}, "js_distance": {"warning": 0.1},
        "alerts": {"min_severity": "info"},
    }


def test_project_settings_load():
    s = Settings.load()
    assert s.min_batch_rows == 1000 and s.window == 12 and s.mad_constant == 0.6745


# --------------------------------------------------------------------------- distribution drift


def test_distribution_drift_both_references():
    batches = [Batch(bid, 10_000, 0.99) for bid in IDS]
    uniform = [1000] * 10
    shifted = [0] * 5 + [2000] * 5  # every value above the baseline median
    counts = {bid: (shifted if i >= STEP else uniform) for i, bid in enumerate(IDS)}
    rows = detect_distribution(batches, {"temperature_f": counts}, SETTINGS)
    by = {(r["batch_id"], r["metric"], r["reference"]): r for r in rows}

    # the baseline pools every batch, so it differs from both regimes; the rolling window
    # flags the step and then adapts
    assert by[(IDS[STEP], "psi", ROLLING)]["severity"] == "critical"
    assert by[(IDS[STEP], "ks", ROLLING)]["score"] == pytest.approx(0.5)
    assert by[(IDS[-1], "psi", ROLLING)]["severity"] == "none"
    assert by[(IDS[0], "psi", ROLLING)]["status"] == INSUFFICIENT
    assert by[(IDS[-1], "psi", BASELINE)]["status"] == SCORED


def test_categorical_drift_groups_unknown_values():
    batches = [Batch(bid, 10_000, 0.99) for bid in IDS[:3]]
    counts = {"state": {IDS[0]: {"CA": 50, "NY": 50},
                        IDS[1]: {"CA": 50, "NY": 50, None: 30, " ": 5},  # nulls/blanks ignored
                        IDS[2]: {"ZZ": 100}}}                              # unseen category
    baseline = {"state": {"CA": 0.4, "NY": 0.4, "__NULL__": 0.2}}
    rows = {(r["batch_id"], r["reference"]): r for r in
            detect_categorical(batches, counts, baseline, SETTINGS)}
    assert rows[(IDS[0], BASELINE)]["score"] == pytest.approx(0.0)
    assert rows[(IDS[1], BASELINE)]["score"] == pytest.approx(0.0)
    assert rows[(IDS[2], BASELINE)]["score"] == pytest.approx(1.0)  # all __OTHER__
    assert rows[(IDS[2], BASELINE)]["severity"] == "critical"


# --------------------------------------------------------------------------- Spark profiles


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("test-anomaly")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_compute_profiles_counts_per_batch(spark, tmp_path):
    from pyspark.sql import functions as F

    rows = [("2021", "1", "5"), ("2021", "1", "15"), ("2021", "1", "abc"), ("2021", "1", None),
            ("2021", "2", "25"), ("2021", "2", "10")]
    df = spark.createDataFrame(rows, "y string, m string, temperature_f string")
    (df.withColumn("start_year", F.col("y").cast("int")).withColumn("start_month", F.col("m").cast("int"))
       .drop("y", "m").withColumn("state", F.lit("CA"))
       .write.partitionBy("start_year", "start_month").parquet(str(tmp_path / "bronze")))

    numeric, cats = compute_profiles(spark, tmp_path / "bronze", {"temperature_f": [10.0, 20.0]}, ["state"])
    # bins (-inf,10], (10,20], (20,inf); unreadable and null values are not counted
    assert numeric["temperature_f"] == {"2021-01": [1, 1, 0], "2021-02": [1, 0, 1]}
    assert cats["state"] == {"2021-01": {"CA": 4}, "2021-02": {"CA": 2}}
