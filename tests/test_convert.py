"""Tests for the CSV -> Parquet conversion and the schema contract helpers."""
import json

import pytest
from pyspark.sql import SparkSession

from common.schema import normalize_name, rename_map
from pipeline.convert_to_parquet import convert

HEADER = (
    "ID,Source,Severity,Start_Time,End_Time,Distance(mi),Humidity(%),Temperature(F),Foo Bar"
)
ROWS = [
    'A-1,Source1,2,2019-03-05 10:00:00,2019-03-05 11:00:00,0.5,80,50.1,x',
    'A-2,Source2,3,2019-03-20 08:30:00,2019-03-20 09:00:00,1.2,45,60.0,y',
    'A-3,Source1,1,2020-07-01 23:59:59,2020-07-02 00:30:00,0.0,99,85.5,z',
    # Free text with a comma and an escaped quote must not break the row structure.
    'A-4,Source3,4,2021-01-15 12:00:00,2021-01-15 13:00:00,2.0,10,not_a_number,"a, ""quoted"" value"',
    # Unreadable start_time must be kept, not dropped.
    "A-5,Source1,2,garbage,2021-01-15 13:00:00,0.1,50,40.0,w",
]


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("test")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_normalize_name():
    assert normalize_name("Distance(mi)") == "distance_mi"
    assert normalize_name("Humidity(%)") == "humidity_pct"
    assert normalize_name("Foo Bar") == "foo_bar"


def test_rename_map_reports_missing_and_extra():
    mapping, missing, extra = rename_map(["ID", "Humidity(%)", "Unknown Col"])
    assert mapping == {"ID": "id", "Humidity(%)": "humidity_pct", "Unknown Col": "unknown_col"}
    assert extra == ["Unknown Col"]
    assert "Severity" in missing and "ID" not in missing


def test_convert_keeps_every_row_as_string_and_partitions(spark, tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "sample.csv").write_text(HEADER + "\n" + "\n".join(ROWS) + "\n", encoding="utf-8")
    out = tmp_path / "parquet"
    stats_file = tmp_path / "stats.json"

    stats = convert(raw, out, stats_file, overwrite=True, spark=spark)

    df = spark.read.parquet(str(out))
    assert stats["rows"] == len(ROWS) == df.count()
    assert json.loads(stats_file.read_text())["rows"] == len(ROWS)

    # Clean names, extra column kept, partition columns added.
    assert {"id", "distance_mi", "humidity_pct", "temperature_f", "foo_bar"} <= set(df.columns)
    assert {"start_year", "start_month"} <= set(df.columns)
    assert stats["columns_not_in_contract"] == ["Foo Bar"]

    # Raw text is preserved: the bad temperature is still there, as a string.
    assert dict(df.dtypes)["temperature_f"] == "string"
    bad = df.filter(df.id == "A-4").first()
    assert bad.temperature_f == "not_a_number"
    assert bad.foo_bar == 'a, "quoted" value'

    # Unreadable start_time is kept in the null partition rather than dropped.
    garbage = df.filter(df.id == "A-5").first()
    assert garbage.start_year is None

    years = {r.start_year for r in df.select("start_year").distinct().collect()}
    assert years == {2019, 2020, 2021, None}
