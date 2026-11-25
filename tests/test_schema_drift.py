"""Tests for schema drift detection (src/anomaly/schema_drift.py).

Known-defect fixture: a 5-column contract and 8 monthly batches of 10 rows, written as Parquet
partitions laid out like bronze, every value a string.

    2020-01  clean, with NULL and blank values (absence is not unreadability)   no alert
    2020-02  column `temp` dropped from the file                                1 critical missing_column
    2020-03  extra column `extra`                                               1 warning  unexpected_column
    2020-04  `temp` retyped: every present value is "N/A"                       1 critical type_changed
    2020-05  `temp`: 3 of 10 values unreadable (30 % < 50 %): a conformity
             defect for the CONF_* rules, not a schema change                   no alert
    2020-06..08 clean, so every alert closes (close_after = 3)

Exactly three alerts, each in its own incident.
"""
from __future__ import annotations

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from anomaly.detect import CONTRACT, NO_VALUES, Batch, Settings, build_alerts, run_detection
from anomaly.schema_drift import count_unreadable, detect_schema, observe_columns, summary_line
from common.config import load_settings
from common.schema import ColumnSpec

MINI = [
    ColumnSpec("ID", "id", "string"),
    ColumnSpec("Temp", "temp", "double"),
    ColumnSpec("Sev", "sev", "int"),
    ColumnSpec("Ts", "ts", "timestamp"),
    ColumnSpec("Flag", "flag", "boolean"),
]
TYPED = 4
IDS = [f"2020-{m:02d}" for m in range(1, 9)]
S = Settings.load()  # the project's thresholds: 0.5, critical/critical/warning, close_after 3


def _clean(month: int) -> dict[str, list]:
    temp = [str(10.0 + i) for i in range(10)]
    temp[0], temp[1] = None, "  "  # missing, not unreadable
    return {
        "id": [f"{month}-{i}" for i in range(10)],
        "temp": temp,
        "sev": [str(1 + i % 4) for i in range(10)],
        "ts": [f"2020-{month:02d}-01 0{i % 10}:00:00" for i in range(10)],
        "flag": ["True" if i % 2 else "False" for i in range(10)],
    }


def _batches() -> dict[str, dict[str, list]]:
    data = {bid: _clean(int(bid[5:])) for bid in IDS}
    del data["2020-02"]["temp"]
    data["2020-03"]["extra"] = ["v2"] * 10
    data["2020-04"]["temp"] = ["N/A"] * 10
    data["2020-05"]["temp"] = ["x", "y", "z"] + [str(float(i)) for i in range(7)]
    return data


@pytest.fixture(scope="module")
def bronze(tmp_path_factory):
    root = tmp_path_factory.mktemp("schema") / "bronze"
    for bid, cols in _batches().items():
        leaf = root / f"start_year={bid[:4]}" / f"start_month={int(bid[5:])}"
        leaf.mkdir(parents=True)
        table = pa.table({c: pa.array(v, type=pa.string()) for c, v in cols.items()})
        pq.write_table(table, leaf / "part-00000.parquet")
    return root


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]").appName("test-schema")
               .config("spark.sql.shuffle.partitions", 2)
               .config("spark.sql.ansi.enabled", "false")
               .config("spark.ui.enabled", "false").getOrCreate())
    yield session
    session.stop()


@pytest.fixture(scope="module")
def evaluated(bronze, spark):
    columns = observe_columns(bronze)
    unreadable = count_unreadable(spark, bronze, MINI)
    rows = detect_schema(IDS, columns, unreadable, MINI, S)
    return columns, unreadable, rows, build_alerts(rows, S)


def _row(rows, bid, metric, column):
    found = [r for r in rows if (r["batch_id"], r["metric"], r["column"]) == (bid, metric, column)]
    assert len(found) == 1, (bid, metric, column, found)
    return found[0]


def test_columns_come_from_each_batch_footer(evaluated):
    columns, *_ = evaluated
    assert columns["2020-01"] == {"id", "temp", "sev", "ts", "flag"}
    assert columns["2020-02"] == {"id", "sev", "ts", "flag"}            # not merged with the others
    assert columns["2020-03"] == {"id", "temp", "sev", "ts", "flag", "extra"}


def test_unreadable_counts(evaluated):
    _, unreadable, *_ = evaluated
    assert unreadable["2020-01"]["temp"] == (8, 0)   # NULL and blank are absent, not unreadable
    assert unreadable["2020-04"]["temp"] == (10, 10)
    assert unreadable["2020-05"]["temp"] == (10, 3)
    assert unreadable["2020-02"]["temp"] == (0, 0)   # dropped: NULL through mergeSchema
    assert unreadable["2020-01"]["flag"] == (10, 0)  # "True"/"False" cast to boolean


def test_every_check_is_written_even_when_healthy(evaluated):
    *_, rows, _ = evaluated
    per_batch = len(MINI) + TYPED + 1  # missing_column, type_changed, unexpected_column
    # after 2020-03, `extra` is evaluated again in every batch (healthy), so its alert can close
    expected = {bid: per_batch + (bid > "2020-03") for bid in IDS}
    assert {bid: sum(r["batch_id"] == bid for r in rows) for bid in IDS} == expected
    assert all(r["reference"] == CONTRACT and r["detector"] == "schema_drift" for r in rows)


def test_a_vanished_unexpected_column_is_evaluated_healthy(evaluated):
    *_, rows, _ = evaluated
    r = _row(rows, "2020-04", "unexpected_column", "extra")
    assert (r["severity"], r["score"]) == ("none", 0.0)
    assert _row(rows, "2020-04", "unexpected_column", "")["severity"] == "none"
    assert not [r for r in rows if r["batch_id"] < "2020-03" and r["column"] == "extra"]


def test_clean_batch_produces_no_alert(evaluated):
    *_, rows, alerts = evaluated
    clean = [r for r in rows if r["batch_id"] == "2020-01"]
    assert all(r["severity"] == "none" and r["status"] == "scored" for r in clean)
    assert _row(rows, "2020-01", "unexpected_column", "")["details"] == "no column outside the contract"
    assert not [a for a in alerts if a["first_seen"] == "2020-01"]


def test_missing_column(evaluated):
    *_, rows, _ = evaluated
    r = _row(rows, "2020-02", "missing_column", "temp")
    assert (r["severity"], r["score"]) == ("critical", 1.0)
    # its type cannot be checked: said explicitly, not scored as healthy
    assert _row(rows, "2020-02", "type_changed", "temp")["status"] == NO_VALUES
    assert sum(r["severity"] != "none" for r in rows if r["batch_id"] == "2020-02") == 1


def test_unexpected_column(evaluated):
    *_, rows, _ = evaluated
    r = _row(rows, "2020-03", "unexpected_column", "extra")
    assert r["severity"] == "warning"
    assert not [r for r in rows if r["batch_id"] == "2020-03" and r["metric"] == "unexpected_column"
                and r["column"] == ""]
    assert sum(r["severity"] != "none" for r in rows if r["batch_id"] == "2020-03") == 1


def test_retyped_column(evaluated):
    *_, rows, _ = evaluated
    r = _row(rows, "2020-04", "type_changed", "temp")
    assert (r["severity"], r["score"]) == ("critical", 1.0)
    assert sum(r["severity"] != "none" for r in rows if r["batch_id"] == "2020-04") == 1


def test_scattered_bad_values_are_not_a_type_change(evaluated):
    *_, rows, _ = evaluated
    r = _row(rows, "2020-05", "type_changed", "temp")
    assert r["score"] == pytest.approx(0.3)
    assert r["severity"] == "none"


def test_exactly_three_alerts_in_three_incidents(evaluated):
    *_, alerts = evaluated
    got = sorted((a["first_seen"], a["metric"], a["column"], a["severity"], a["still_open"])
                 for a in alerts)
    assert got == [
        ("2020-02", "missing_column", "temp", "critical", False),
        ("2020-03", "unexpected_column", "extra", "warning", False),
        ("2020-04", "type_changed", "temp", "critical", False),
    ]
    assert len({a["incident_id"] for a in alerts}) == 3


def test_summary_states_health_explicitly(evaluated):
    *_, rows, _ = evaluated
    line = summary_line(rows, MINI)
    assert line.startswith("schema_drift: 5/8 batches match the contract (5 columns; "
                           "1 missing, 1 unexpected, 1 retyped)")
    healthy = [r for r in rows if r["batch_id"] == "2020-01"]
    assert summary_line(healthy, MINI) == ("schema_drift: 1/1 batches match the contract "
                                           "(5 columns; 0 missing, 0 unexpected, 0 retyped)")


def test_without_the_spark_pass_the_type_check_is_declared_skipped(evaluated):
    columns, *_ = evaluated
    rows = detect_schema(IDS, columns, None, MINI, S)
    assert not [r for r in rows if r["metric"] == "type_changed"]
    assert "type check NOT run" in summary_line(rows, MINI)


def test_wired_into_run_detection(evaluated):
    columns, unreadable, rows, _ = evaluated
    batches = [Batch(bid, 10, 0.99) for bid in IDS]
    anomalies, alerts = run_detection(batches, {}, {}, S, schema_columns=columns,
                                      schema_unreadable=unreadable, contract=MINI)
    assert [r for r in anomalies if r["detector"] == "schema_drift"] == sorted(
        rows, key=lambda r: (r["batch_id"], r["detector"], r["metric"], r["reference"], r["column"]))
    assert sum(a["source_detector"] == "schema_drift" for a in alerts) == 3


def test_schema_settings_are_validated():
    raw = load_settings()["anomaly"]
    with pytest.raises(ValueError):
        Settings.from_dict({**raw, "schema_drift": {**raw["schema_drift"], "type_changed_rate": 0}})
    with pytest.raises(ValueError):
        Settings.from_dict({**raw, "schema_drift": {**raw["schema_drift"],
                                                    "severity": {"missing_column": "critical"}}})
