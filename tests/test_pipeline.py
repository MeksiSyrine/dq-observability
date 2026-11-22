"""Tests for the micro-batch pipeline (part 4).

The fixture is written to disk as partitioned Parquet exactly as ingestion does it, with three
months and two undated rows, and with known missing values per month, so the export tables can
be checked to the exact count.
"""
from __future__ import annotations

import textwrap

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from export import tables
from pipeline.run_batches import (
    UNDATED,
    ExportPaths,
    list_batches,
    read_batch,
    run_pipeline,
    select_batches,
)
from rules.engine import load_catalogue

COLUMNS = ["id", "start_time", "city", "state"]

# month -> rows. City defects: 2021-01 has 1 null + 1 blank, 2021-03 has 2 nulls.
ROWS = [
    ("A-1", "2021-01-05 08:00:00", "Austin", "CA"),
    ("A-2", "2021-01-06 08:00:00", None, "CA"),
    ("A-3", "2021-01-07 08:00:00", "  ", "NY"),
    ("A-4", "2021-01-08 08:00:00", "Dallas", "CA"),
    ("A-5", "2021-01-09 08:00:00", "Miami", "XX"),  # state outside the set
    ("B-1", "2021-02-01 08:00:00", "Austin", "CA"),
    ("B-2", "2021-02-02 08:00:00", "Austin", "CA"),
    ("B-3", "2021-02-03 08:00:00", "Austin", "NY"),
    ("C-1", "2021-03-01 08:00:00", None, "CA"),
    ("C-2", "2021-03-02 08:00:00", None, "CA"),
    ("C-3", "2021-03-03 08:00:00", "Reno", "NY"),
    ("C-3", "2021-03-04 08:00:00", "Reno", "NY"),  # duplicate id
    # unreadable start_time -> Hive default partition, a batch of its own
    ("U-1", "garbage", "Austin", "CA"),
    ("U-2", "garbage", "Austin", "CA"),
]
ROW_COUNTS = {"2021-01": 5, "2021-02": 3, "2021-03": 4, UNDATED: 2}
ALL_BATCHES = ["2021-01", "2021-02", "2021-03", UNDATED]

CATALOGUE_YAML = textwrap.dedent(
    """
    dimensions:
      completeness: {weight: 0.4}
      validity:     {weight: 0.2}
      uniqueness:   {weight: 0.2}
      consistency:  {weight: 0.1}
      conformity:   {weight: 0.1}
    severity_weights: {critical: 3, major: 2, minor: 1}
    rules:
      - {id: COMP_CITY,  dimension: completeness, severity: minor,    type: not_null, column: city}
      - {id: VAL_STATE,  dimension: validity,     severity: major,    type: in_set,   column: state, values: [CA, NY]}
      - {id: UNIQ_ID,    dimension: uniqueness,   severity: critical, type: unique,   column: id}
      - {id: CONS_ID,    dimension: consistency,  severity: minor,    type: expression, expression: "length(id) = 3"}
      - {id: CONF_START, dimension: conformity,   severity: critical, type: castable, column: start_time, cast_to: timestamp}
    """
)
N_RULES = 5


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("test-pipeline")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def bronze(spark, tmp_path_factory):
    """Partitioned Parquet laid out like the ingestion output."""
    root = tmp_path_factory.mktemp("bronze") / "accidents"
    schema = StructType([StructField(c, StringType(), True) for c in COLUMNS])
    df = spark.createDataFrame(ROWS, schema)
    (
        df.withColumn("start_year", F.substring("start_time", 1, 4).cast("int"))
        .withColumn("start_month", F.substring("start_time", 6, 2).cast("int"))
        .write.partitionBy("start_year", "start_month")
        .parquet(str(root))
    )
    return root


@pytest.fixture(scope="module")
def catalogue(tmp_path_factory):
    path = tmp_path_factory.mktemp("cat") / "rules.yml"
    path.write_text(CATALOGUE_YAML, encoding="utf-8")
    return load_catalogue(path, known_columns=set(COLUMNS))


def _metrics_schema(catalogue):
    return tables.batch_metrics_schema(list(catalogue.dimensions))


# --------------------------------------------------------------------------- batches


def test_batches_are_chronological_with_undated_last(bronze):
    assert [b.batch_id for b in list_batches(bronze)] == ALL_BATCHES
    undated = list_batches(bronze)[-1]
    assert undated.year is None and undated.month is None


def test_select_range(bronze):
    batches = list_batches(bronze)
    assert [b.batch_id for b in select_batches(batches, None, None)] == ALL_BATCHES
    assert [b.batch_id for b in select_batches(batches, "2021-02", None)] == ["2021-02", "2021-03"]
    assert [b.batch_id for b in select_batches(batches, None, "2021-01")] == ["2021-01"]
    # a range is a period of time: the undated batch is never part of it
    assert UNDATED not in [b.batch_id for b in select_batches(batches, "2000-01", "2099-12")]


def test_read_batch_touches_one_partition(spark, bronze):
    batch = list_batches(bronze)[1]
    df = read_batch(spark, bronze, batch)
    assert df.count() == 3
    assert {"start_year", "start_month"} <= set(df.columns)
    assert {(r["start_year"], r["start_month"]) for r in df.collect()} == {(2021, 2)}
    # Only the batch directory is listed, not the whole dataset.
    assert all("start_month=2" in f for f in df.inputFiles())


# --------------------------------------------------------------------------- full run


@pytest.fixture(scope="module")
def exported(spark, bronze, catalogue, tmp_path_factory):
    exports = tmp_path_factory.mktemp("exports")
    processed = run_pipeline(spark, bronze, exports, catalogue)
    return exports, processed


def test_full_run_processes_every_batch_in_order(exported):
    _, processed = exported
    assert processed == ALL_BATCHES


def test_batch_metrics(exported, catalogue):
    exports, _ = exported
    rows = {r["batch_id"]: r for r in tables.read_table(
        ExportPaths.under(exports).batch_metrics, _metrics_schema(catalogue))}
    assert list(rows) == ALL_BATCHES
    for batch_id, n in ROW_COUNTS.items():
        assert int(rows[batch_id]["row_count"]) == n

    jan = rows["2021-01"]
    assert (jan["year"], jan["month"]) == ("2021", "1")
    assert int(jan["records_affected_completeness"]) == 2   # A-2 null, A-3 blank
    assert int(jan["records_affected_validity"]) == 1       # A-5 state XX
    assert int(rows["2021-03"]["records_affected_uniqueness"]) == 1  # second C-3
    assert int(rows[UNDATED]["records_affected_conformity"]) == 2    # "garbage" x2
    assert rows[UNDATED]["year"] == "" and rows[UNDATED]["month"] == ""

    feb = rows["2021-02"]  # clean month
    assert float(feb["global_score"]) == pytest.approx(1.0)
    assert int(feb["rules_failing"]) == 0
    # completeness score of 2021-01: COMP_CITY alone, 3 present out of 5
    assert float(jan["score_completeness"]) == pytest.approx(3 / 5)
    assert float(jan["seconds"]) > 0 and float(jan["peak_rss_mb"]) > 0


def test_rule_results(exported):
    exports, _ = exported
    rows = tables.read_table(ExportPaths.under(exports).rule_results, tables.RULE_RESULTS)
    assert len(rows) == N_RULES * len(ALL_BATCHES)
    by_key = {(r["batch_id"], r["rule_id"]): r for r in rows}
    comp = by_key[("2021-03", "COMP_CITY")]
    assert (comp["evaluated_count"], comp["failed_count"]) == ("4", "2")


def test_attribute_completeness_covers_every_source_column(exported):
    exports, _ = exported
    rows = tables.read_table(
        ExportPaths.under(exports).attribute_completeness, tables.ATTRIBUTE_COMPLETENESS)
    # every source column of every batch, partition columns excluded
    assert len(rows) == len(COLUMNS) * len(ALL_BATCHES)
    assert {r["column"] for r in rows} == set(COLUMNS)

    by_key = {(r["batch_id"], r["column"]): r for r in rows}
    jan_city = by_key[("2021-01", "city")]
    assert (jan_city["null_count"], jan_city["blank_count"], jan_city["missing_count"]) == ("1", "1", "2")
    assert float(jan_city["completeness_rate"]) == pytest.approx(3 / 5)
    assert float(by_key[("2021-02", "city")]["completeness_rate"]) == 1.0
    assert by_key[("2021-03", "city")]["missing_count"] == "2"
    # state has no completeness rule in the catalogue but is still measured
    assert by_key[("2021-01", "state")]["completeness_rate"] == "1.0"
    assert by_key[("2021-01", "start_time")]["expected_type"] == "timestamp"


def test_anomalies_and_alerts_created_empty_with_schema(exported):
    exports, _ = exported
    paths = ExportPaths.under(exports)
    for path, schema in ((paths.anomalies, tables.ANOMALIES), (paths.alerts, tables.ALERTS)):
        header = path.read_text(encoding="utf-8").splitlines()
        assert header == [",".join(schema)]


# --------------------------------------------------------------------------- resume


def test_resume_skips_done_batches(spark, bronze, catalogue, tmp_path):
    first = run_pipeline(spark, bronze, tmp_path, catalogue, end="2021-02")
    assert first == ["2021-01", "2021-02"]
    second = run_pipeline(spark, bronze, tmp_path, catalogue)
    assert second == ["2021-03", UNDATED]
    assert run_pipeline(spark, bronze, tmp_path, catalogue) == []

    rules = tables.read_table(ExportPaths.under(tmp_path).rule_results, tables.RULE_RESULTS)
    assert len(rules) == N_RULES * len(ALL_BATCHES)


def test_overwrite_replaces_rows_without_duplicates(spark, bronze, catalogue, tmp_path):
    run_pipeline(spark, bronze, tmp_path, catalogue)
    redone = run_pipeline(spark, bronze, tmp_path, catalogue,
                          start="2021-02", end="2021-02", overwrite=True)
    assert redone == ["2021-02"]

    paths = ExportPaths.under(tmp_path)
    metrics = tables.read_table(paths.batch_metrics, _metrics_schema(catalogue))
    assert sorted(r["batch_id"] for r in metrics) == sorted(ALL_BATCHES)
    rules = tables.read_table(paths.rule_results, tables.RULE_RESULTS)
    assert len(rules) == N_RULES * len(ALL_BATCHES)
    completeness = tables.read_table(paths.attribute_completeness, tables.ATTRIBUTE_COMPLETENESS)
    assert len(completeness) == len(COLUMNS) * len(ALL_BATCHES)


def test_interrupted_batch_is_redone_cleanly(spark, bronze, catalogue, tmp_path):
    """A crash after rule_results but before batch_metrics leaves orphan rows: they are replaced."""
    run_pipeline(spark, bronze, tmp_path, catalogue)
    paths = ExportPaths.under(tmp_path)
    schema = _metrics_schema(catalogue)
    metrics = [r for r in tables.read_table(paths.batch_metrics, schema)
               if r["batch_id"] != "2021-03"]
    tables._write_atomic(paths.batch_metrics, list(schema), metrics)

    assert run_pipeline(spark, bronze, tmp_path, catalogue) == ["2021-03"]
    rules = tables.read_table(paths.rule_results, tables.RULE_RESULTS)
    assert len(rules) == N_RULES * len(ALL_BATCHES)


def test_schema_change_is_refused(tmp_path):
    path = tmp_path / "t.csv"
    tables.ensure_table(path, {"batch_id": "text", "a": "int"})
    with pytest.raises(tables.SchemaMismatch):
        tables.ensure_table(path, {"batch_id": "text", "b": "int"})


def test_tables_stay_chronological_after_resume(spark, bronze, catalogue, tmp_path):
    run_pipeline(spark, bronze, tmp_path, catalogue, start="2021-03")
    run_pipeline(spark, bronze, tmp_path, catalogue)
    metrics = tables.read_table(ExportPaths.under(tmp_path).batch_metrics, _metrics_schema(catalogue))
    assert [r["batch_id"] for r in metrics] == ALL_BATCHES
