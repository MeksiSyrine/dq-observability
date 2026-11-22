"""Tests for the profiling module.

The fixture builds a small dataset whose defects are known exactly, so the profiling output
can be checked against expected counts rather than merely checked for not crashing.
"""
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from profiling.profile import (
    profile_categorical,
    profile_columns,
    profile_duplicates,
    profile_numeric,
    run_profiling,
)

COLUMNS = ["id", "severity", "temperature_f", "city", "state", "start_time", "country"]

# Known defects, asserted below:
#   city            20 nulls + 10 blanks       -> 30 missing out of 103
#   severity        5 unreadable ("abc")       -> cast to int fails
#   temperature_f   5 extreme values (9999)    -> IQR outliers
#   country         every value blank          -> fully missing column
#   3 exact duplicate rows                     -> 3 duplicate ids and 3 duplicate rows
N_BASE = 100


def _base_rows():
    rows = []
    for i in range(N_BASE):
        city = None if i < 20 else ("   " if i < 30 else f"City{i % 7}")
        severity = "abc" if i < 5 else str((i % 4) + 1)
        temperature = "9999" if i < 5 else f"{40 + i * 0.2:.1f}"
        rows.append(
            (
                f"A-{i}",
                severity,
                temperature,
                city,
                f"ST{i % 5}",
                f"2021-{(i % 12) + 1:02d}-10 08:00:00",
                "",
            )
        )
    return rows


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("test-profiling")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def df(spark):
    rows = _base_rows()
    rows += [rows[0]] * 3  # 3 exact duplicates
    schema = StructType([StructField(c, StringType(), True) for c in COLUMNS])
    frame = spark.createDataFrame(rows, schema)
    return (
        frame.withColumn("start_year", frame.start_time.substr(1, 4).cast("int"))
        .withColumn("start_month", frame.start_time.substr(6, 2).cast("int"))
    )


def test_total_rows(df):
    assert df.count() == N_BASE + 3


def test_presence_and_readability(df):
    total = df.count()
    by_column = {r["column"]: r for r in profile_columns(df, total)}

    # Partition columns are not profiled as source columns.
    assert "start_year" not in by_column
    assert set(by_column) == set(COLUMNS)

    # city: 20 nulls + 10 blank (one of the blanks is duplicated 0 times, row 0 has city=None)
    city = by_column["city"]
    assert city["null_count"] == 20 + 3  # row 0 is duplicated 3 times and has a null city
    assert city["empty_count"] == 10
    assert city["missing_count"] == city["null_count"] + city["empty_count"]
    assert city["missing_rate"] == pytest.approx(city["missing_count"] / total, abs=1e-6)

    # country is blank everywhere -> fully missing
    assert by_column["country"]["missing_count"] == total

    # severity: 5 rows "abc", row 0 duplicated 3 times -> 8 unreadable as int
    severity = by_column["severity"]
    assert severity["expected_type"] == "int"
    assert severity["unreadable_count"] == 5 + 3
    assert severity["unreadable_rate_of_present"] == pytest.approx(8 / total, abs=1e-6)

    # a string column is readable by definition
    assert by_column["state"]["unreadable_count"] == 0


def test_duplicates(df):
    total = df.count()
    dupes = profile_duplicates(df, total)
    assert dupes["distinct_ids"] == N_BASE
    assert dupes["duplicate_ids"] == 3
    assert dupes["distinct_rows"] == N_BASE
    assert dupes["duplicate_rows"] == 3


def test_numeric_outliers(df):
    total = df.count()
    stats = {r["column"]: r for r in profile_numeric(df, total, ["temperature_f", "severity"])}

    temp = stats["temperature_f"]
    # 95 values spread over 41..59.8 plus 5 extreme ones (row 0 duplicated: 8 extreme in total)
    assert temp["readable_count"] == total
    assert temp["max"] == 9999.0
    assert temp["upper_fence"] < 100
    assert temp["outlier_count"] == 8
    assert temp["outlier_rate"] == pytest.approx(8 / total, abs=1e-6)

    # severity: the 8 unreadable values are null after the cast and are not counted
    assert stats["severity"]["readable_count"] == total - 8


def test_categorical_top_values(df):
    rows = profile_categorical(df, ["state"], top_n=10)
    assert {r["column"] for r in rows} == {"state"}
    assert len(rows) == 5  # ST0..ST4

    top = rows[0]
    assert top["rank"] == 1
    assert top["value"] == "ST0"  # 20 base rows + 3 duplicates of row 0
    assert top["count"] == 23
    assert top["share"] == pytest.approx(23 / 103, abs=1e-6)
    assert sum(r["count"] for r in rows) == 103


def test_run_profiling_writes_every_file(df, tmp_path):
    overview = run_profiling(df, tmp_path)

    for name in ("overview.json", "columns.csv", "numeric_stats.csv",
                 "categorical_top.csv", "volume_by_month.csv"):
        assert (tmp_path / name).exists(), name
    assert (tmp_path / "baseline" / "baseline.json").exists()

    assert overview["rows"] == 103
    assert overview["columns_source"] == len(COLUMNS)
    assert overview["duplicates"]["duplicate_rows"] == 3
    assert overview["columns_fully_missing"] == ["country"]
    assert overview["period_min"] == "2021-01"
    assert overview["months_covered"] == 12


def test_row_hash_is_null_safe(spark):
    """Two rows that differ only in which column is null are not duplicates.

    Spark's xxhash64 skips nulls, so hashing the raw columns would collapse them.
    """
    from pyspark.sql.types import StringType, StructField, StructType

    from profiling.profile import profile_duplicates

    schema = StructType([StructField(c, StringType(), True) for c in ("id", "a", "b")])
    rows = [("A-1", None, "x"), ("A-2", "x", None), ("A-3", None, None), ("A-4", "x", "x")]
    frame = spark.createDataFrame(rows, schema)

    dupes = profile_duplicates(frame, len(rows))
    assert dupes["distinct_rows"] == 4
    assert dupes["duplicate_rows"] == 0
