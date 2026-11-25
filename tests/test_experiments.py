"""Tests for the experiment machinery: DuckDB backend parity, row-level flags, P/R/F1, LOC,
process isolation.

The DuckDB backend is checked against the rule-engine fixture of tests/test_rules.py: the same
known-defect rows must give exactly the same per-rule counts as Spark, or experiment B would
compare two engines that do not compute the same thing.
"""
from __future__ import annotations

import textwrap

import duckdb
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from experiments.common import code_lines, run_isolated
from experiments.detection import prf
from rules.duckdb_engine import evaluate_duckdb, parquet_source, translate_expression
from rules.engine import evaluate_batch, failing_rows_by_rule, load_catalogue
from test_rules import CATALOGUE_YAML, COLUMNS, EXPECTED, TOTAL, _rows


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("test-experiments")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def catalogue(tmp_path_factory):
    path = tmp_path_factory.mktemp("cat") / "rules.yml"
    path.write_text(CATALOGUE_YAML, encoding="utf-8")
    return load_catalogue(path, known_columns=set(COLUMNS))


@pytest.fixture(scope="module")
def parquet(spark, tmp_path_factory):
    """The test_rules fixture written as one bronze-like partition."""
    from pyspark.sql import functions as F

    root = tmp_path_factory.mktemp("bronze") / "accidents"
    schema = StructType([StructField(c, StringType(), True) for c in COLUMNS])
    (spark.createDataFrame(_rows(), schema)
     .withColumn("start_year", F.lit(2021)).withColumn("start_month", F.lit(1))
     .write.partitionBy("start_year", "start_month").parquet(str(root)))
    return root


# --------------------------------------------------------------------------- DuckDB backend


def test_translate_expression():
    assert translate_expression("CAST(a AS timestamp) >= CAST(b AS timestamp)") == \
        "TRY_CAST(a AS timestamp) >= TRY_CAST(b AS timestamp)"
    assert translate_expression("UNIX_TIMESTAMP(CAST(e AS timestamp)) - UNIX_TIMESTAMP(CAST(s AS timestamp)) <= 5") == \
        "floor(epoch(TRY_CAST(e AS timestamp))) - floor(epoch(TRY_CAST(s AS timestamp))) <= 5"
    assert translate_expression("TRY_CAST(x AS double) > 0") == "TRY_CAST(x AS double) > 0"
    assert translate_expression("(end_lat IS NULL) = (end_lng IS NULL)") == "(end_lat IS NULL) = (end_lng IS NULL)"


def test_duckdb_gives_the_spark_counts(catalogue, parquet):
    con = duckdb.connect()
    n, counts = evaluate_duckdb(con, catalogue, parquet_source(str(parquet)))
    assert n == TOTAL
    assert counts == EXPECTED


def test_duckdb_matches_spark_on_one_partition(spark, catalogue, parquet):
    leaf = parquet / "start_year=2021" / "start_month=1"
    spark_counts = {r["rule_id"]: (r["evaluated_count"], r["failed_count"]) for r in
                    evaluate_batch(spark.read.parquet(str(leaf)), catalogue, "b").results.collect()}
    _, duck_counts = evaluate_duckdb(duckdb.connect(), catalogue, parquet_source(str(leaf)))
    assert duck_counts == spark_counts


def test_project_catalogue_compiles_to_duckdb(tmp_path):
    """Every rule of config/rules.yml is translatable (no Spark-only syntax left)."""
    from common.config import CONFIG_DIR
    from rules.duckdb_engine import build_sql

    cat = load_catalogue(CONFIG_DIR / "rules.yml")
    from common.schema import load_contract
    columns = [c.name for c in load_contract()]
    sql, layout = build_sql(cat, "src_table", columns)
    con = duckdb.connect()
    con.execute(f"CREATE TABLE src_table AS SELECT {', '.join(repr('x') + ' AS ' + c for c in columns)} LIMIT 0")
    con.execute(sql.replace("SELECT * FROM src_table", "SELECT * FROM src_table"))
    assert len(layout) == len(cat.rules)


# --------------------------------------------------------------------------- row-level flags


def test_failing_rows_by_rule(spark, catalogue, parquet):
    flags = failing_rows_by_rule(spark.read.parquet(str(parquet)), catalogue)
    assert flags["COMP_ID"] == {None, "  "}           # rows 0 (null id) and 1 (blank id)
    assert flags["VAL_LAT"] == {"A-8"}
    assert flags["CONF_STATE_CODE"] == {"A-13", "A-14"}
    assert flags["CONF_BOOLEANS"] == {"A-18"}         # two bad cells, one row
    assert flags["CONS_END_AFTER_START"] == {"A-6"}
    # uniqueness: every row of a duplicated group (failed_count counts the surplus only)
    assert flags["UNIQ_ID"] == {"A-3", "A-19"}
    assert flags["UNIQ_ROW"] == {"A-19"}
    assert flags["VAL_COUNTRY"] == set()


# --------------------------------------------------------------------------- P/R/F1


def test_prf_counts_only_new_flags():
    pre_existing = {"x1", "x2"}
    truth = {"t1", "t2", "t3", "t4"}
    injected = pre_existing | {"t1", "t2", "t3", "fp1"}  # misses t4, one false positive
    r = prf(pre_existing, injected, truth)
    assert (r["tp"], r["fp"], r["fn"]) == (3, 1, 1)
    assert r["precision"] == pytest.approx(0.75) and r["recall"] == pytest.approx(0.75)
    assert r["f1"] == pytest.approx(0.75)
    # the naive view counts the pre-existing defects as false positives
    assert r["precision_raw"] == pytest.approx(3 / 6)


def test_prf_without_truth_or_flags():
    r = prf(set(), set(), set())
    assert r["precision"] is None and r["recall"] is None and r["f1"] is None
    r = prf(set(), {"a"}, set())  # an untargeted rule firing: a false positive
    assert (r["fp"], r["precision"]) == (1, 0.0)


# --------------------------------------------------------------------------- LOC, isolation


def test_code_lines(tmp_path):
    path = tmp_path / "m.py"
    path.write_text(textwrap.dedent('''
        """Module docstring."""

        # a comment
        def f(x):
            """Docstring
            on two lines."""
            y = x + 1  # trailing comment

            return (y,
                    x)


        def g():
            return 1
    '''), encoding="utf-8")
    assert code_lines(path) == 6           # def f, y =, return (2 lines), def g, return
    assert code_lines(path, ["f"]) == 4
    assert code_lines(path, ["g"]) == 2
    with pytest.raises(ValueError):
        code_lines(path, ["h"])


def test_run_isolated_duckdb(parquet, tmp_path):
    rules = tmp_path / "rules.yml"
    rules.write_text(CATALOGUE_YAML, encoding="utf-8")
    # known_columns default to the contract: the fixture columns all belong to it
    r = run_isolated({"backend": "duckdb", "input": str(parquet), "threads": 1,
                      "repeats": 2, "rules": str(rules)})
    assert r["rows"] == TOTAL
    assert len(r["run_seconds"]) == 2
    assert r["peak_rss_mb"] > 0
    assert {k: tuple(v) for k, v in r["counts"].items()} == EXPECTED
    assert r["attempts"] == 1


class _Proc:
    def __init__(self, stdout: str, returncode: int):
        self.stdout, self.stderr, self.returncode = stdout, "", returncode


def test_run_isolated_retries_a_crashed_worker_once(monkeypatch):
    # a JVM SIGSEGV kills the worker without a result line; the next fresh process succeeds
    outputs = iter([_Proc("", 1), _Proc('EXPERIMENT_RESULT {"rows": 7}\n', 0)])
    monkeypatch.setattr("experiments.common.subprocess.run", lambda *a, **k: next(outputs))
    r = run_isolated({"backend": "duckdb"})
    assert r == {"rows": 7, "attempts": 2}


def test_run_isolated_gives_up_after_the_retry(monkeypatch):
    calls = []
    monkeypatch.setattr("experiments.common.subprocess.run",
                        lambda *a, **k: calls.append(1) or _Proc("", 1))
    with pytest.raises(RuntimeError):
        run_isolated({"backend": "duckdb"})
    assert len(calls) == 2


# --------------------------------------------------------------------------- D: schema detector

def test_schema_truth_maps_each_fault_to_its_check():
    from experiments.detection import schema_truth

    faults = [
        {"batch_id": "2022-09", "fault_type": "drop_column", "column": "visibility_mi"},
        {"batch_id": "2022-10", "fault_type": "add_column", "column": "ingest_version"},
        {"batch_id": "2022-11", "fault_type": "retype_column", "column": "distance_mi"},
        {"batch_id": "2022-06", "fault_type": "corrupt_format", "column": "zipcode"},  # not schema
    ]
    assert schema_truth(faults) == {("2022-09", "missing_column", "visibility_mi"),
                                    ("2022-10", "unexpected_column", "ingest_version"),
                                    ("2022-11", "type_changed", "distance_mi")}


def test_schema_prf_known_counts():
    from experiments.detection import schema_flags, schema_prf

    truth = {("b1", "missing_column", "a"), ("b2", "type_changed", "x"), ("b3", "type_changed", "y")}
    rows = [  # one hit per check family, one false alarm, one miss (b3/y)
        {"batch_id": "b1", "metric": "missing_column", "column": "a", "severity": "critical"},
        {"batch_id": "b2", "metric": "type_changed", "column": "x", "severity": "critical"},
        {"batch_id": "b2", "metric": "unexpected_column", "column": "z", "severity": "warning"},
        {"batch_id": "b3", "metric": "type_changed", "column": "y", "severity": "none"},
    ]
    got = {r["check"]: r for r in schema_prf(truth, schema_flags(rows))}
    assert (got["missing_column"]["tp"], got["missing_column"]["precision"],
            got["missing_column"]["recall"]) == (1, 1.0, 1.0)
    assert (got["type_changed"]["tp"], got["type_changed"]["fn"], got["type_changed"]["recall"]) == (1, 1, 0.5)
    assert (got["unexpected_column"]["fp"], got["unexpected_column"]["precision"],
            got["unexpected_column"]["recall"]) == (1, 0.0, None)
    assert (got["all"]["tp"], got["all"]["fp"], got["all"]["fn"]) == (2, 1, 1)
    assert got["all"]["precision"] == pytest.approx(2 / 3) and got["all"]["recall"] == pytest.approx(2 / 3)


def test_schema_prf_nothing_to_find_nothing_found():
    from experiments.detection import schema_prf

    assert all(r["precision"] is None and r["recall"] is None for r in schema_prf(set(), set()))


def test_with_contract_columns_adds_dropped_columns_as_null(spark):
    from experiments.detection import with_contract_columns

    df = with_contract_columns(spark.createDataFrame([("A-1",)], "id string"))
    row = df.first().asDict()
    assert row["id"] == "A-1" and row["visibility_mi"] is None
    assert dict(df.dtypes)["visibility_mi"] == "string"
