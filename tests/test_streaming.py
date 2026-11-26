"""Tests for the streaming proof of concept (src/streaming/). No Kafka, no network.

Kafka records are simulated by a static DataFrame with Kafka's columns (partition, offset,
value): inside foreachBatch, that is exactly what a micro-batch is. The scorer, the
aggregation and the comparison are therefore the production code, end to end.

Known-defect fixture: one month (2021-03), 10 rows, ordered by id = Kafka offset 0..9:
  * COMP_CITY  2 failures — A-02 NULL, A-03 blank. A-05's city is the STRING "null": present.
  * VAL_STATE  1 failure  — A-04 state XX
  * CONF_START 1 failure  — A-06 start_time "2021-03-03 25:99:00"
  * UNIQ_ID    1 failure  — A-07 twice (offsets 6 and 7)
  * UNIQ_ROW   1 failure  — the same two rows, identical on every column
  * CONS_ID    0 failures
Values chosen to break a naive codec: quotes, backslash, newline, tab, accents, an emoji,
empty string vs NULL, a literal "null".
"""
from __future__ import annotations

import json
import logging
import textwrap

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BinaryType, IntegerType, LongType, StringType, StructField, StructType

import rules.engine
from pipeline.run_batches import list_batches, read_batch, run_pipeline
from rules.engine import load_catalogue
from streaming import consume, verify
from streaming.codec import bronze_columns, bronze_schema, decode, encode, find_batch
from streaming.consume import MicroBatchScorer
from streaming.produce import iter_rows, produce

COLUMNS = ["id", "start_time", "city", "state", "note"]
ROWS = [
    ("A-01", "2021-03-01 08:00:00", "Austin", "CA", "plain"),
    ("A-02", "2021-03-01 09:00:00", None, "CA", None),
    ("A-03", "2021-03-02 08:00:00", "  ", "NY", ""),
    ("A-04", "2021-03-02 09:00:00", "Saint-Étienne", "XX", 'He said "hi" \\ back'),
    ("A-05", "2021-03-03 08:00:00", "null", "NY", "line\nbreak\ttab 🚗"),
    ("A-06", "2021-03-03 25:99:00", "Reno", "CA", "bad time"),
    ("A-07", "2021-03-04 08:00:00", "Dallas", "CA", "dup"),
    ("A-07", "2021-03-04 08:00:00", "Dallas", "CA", "dup"),
    ("A-09", "2021-03-05 08:00:00", "Dallas", "CA", "x"),
    ("A-10", "2021-03-05 09:00:00", "Miami", "NY", "y"),
]
BATCH = "2021-03"
EXPECTED_FAILED = {"COMP_CITY": 2, "VAL_STATE": 1, "CONF_START": 1, "UNIQ_ID": 1, "UNIQ_ROW": 1, "CONS_ID": 0}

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
      - {id: UNIQ_ROW,   dimension: uniqueness,   severity: major,    type: unique_row}
      - {id: CONS_ID,    dimension: consistency,  severity: minor,    type: expression, expression: "length(id) = 4"}
      - {id: CONF_START, dimension: conformity,   severity: critical, type: castable, column: start_time, cast_to: timestamp}
    """
)
KAFKA_SCHEMA = StructType([StructField("partition", IntegerType()), StructField("offset", LongType()),
                           StructField("value", BinaryType())])


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("test-streaming")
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
    root = tmp_path_factory.mktemp("bronze") / "accidents"
    df = spark.createDataFrame(ROWS, StructType([StructField(c, StringType(), True) for c in COLUMNS]))
    (df.withColumn("start_year", F.substring("start_time", 1, 4).cast("int"))
       .withColumn("start_month", F.substring("start_time", 6, 2).cast("int"))
       .write.partitionBy("start_year", "start_month").parquet(str(root)))
    return root


@pytest.fixture(scope="module")
def catalogue(tmp_path_factory):
    path = tmp_path_factory.mktemp("cat") / "rules.yml"
    path.write_text(CATALOGUE_YAML, encoding="utf-8")
    return load_catalogue(path, known_columns=set(COLUMNS))


@pytest.fixture(scope="module")
def records(bronze):
    """What the producer would publish, in offset order (sorted by id: the duplicates are adjacent)."""
    rows = sorted(iter_rows(bronze, BATCH), key=lambda r: r["id"])
    return [(0, offset, encode(row)) for offset, row in enumerate(rows)]


@pytest.fixture(scope="module")
def batch_ref(spark, bronze, catalogue, tmp_path_factory):
    out = tmp_path_factory.mktemp("batch_reference")
    run_pipeline(spark, bronze, out, catalogue, BATCH, BATCH, overwrite=True)
    return verify.batch_side(out, BATCH, catalogue)


def _stream(spark, bronze, catalogue, records, tmp_path, chunk: int):
    """Feed the records to the real foreachBatch function, `chunk` records per micro-batch."""
    schema = bronze_schema(spark, bronze, find_batch(bronze, BATCH))
    scorer = MicroBatchScorer(catalogue, schema, tmp_path / "microbatches")
    for epoch, i in enumerate(range(0, len(records), chunk)):
        scorer(spark.createDataFrame(records[i:i + chunk], KAFKA_SCHEMA), epoch)
    return verify.read_microbatches(tmp_path / "microbatches")


# --------------------------------------------------------------------------- codec


def test_codec_round_trip_is_exact(spark, bronze, records):
    """pyarrow -> JSON -> Kafka bytes -> from_json gives the batch pipeline's rows, byte for byte."""
    batch = find_batch(bronze, BATCH)
    expected = read_batch(spark, bronze, batch)
    decoded = bronze_columns(decode(spark.createDataFrame(records, KAFKA_SCHEMA), bronze_schema(spark, bronze, batch)))
    assert decoded.columns == expected.columns
    assert decoded.schema == expected.schema
    as_rows = lambda df: sorted((tuple(r) for r in df.collect()), key=repr)  # noqa: E731 (None vs str)
    assert as_rows(decoded) == as_rows(expected)
    got = {r["id"]: r for r in decoded.collect()}
    assert got["A-02"]["city"] is None and got["A-03"]["city"] == "  " and got["A-03"]["note"] == ""
    assert got["A-05"]["city"] == "null" and got["A-05"]["note"] == "line\nbreak\ttab 🚗"


def test_malformed_message_fails_instead_of_becoming_nulls(spark, bronze):
    schema = bronze_schema(spark, bronze, find_batch(bronze, BATCH))
    bad = spark.createDataFrame([(0, 0, b'{"id": "A-01", "city": ')], KAFKA_SCHEMA)
    with pytest.raises(Exception):
        decode(bad, schema).collect()


# --------------------------------------------------------------------------- the engine is not forked


def test_consumer_calls_the_engine_itself():
    assert consume.evaluate_batch is rules.engine.evaluate_batch
    assert verify.score_rates is rules.engine.score_rates and verify.conformity_rate is rules.engine.conformity_rate


# --------------------------------------------------------------------------- batch == stream


def test_fixture_counts_are_the_known_defects(batch_ref):
    assert batch_ref.rows == 10
    assert {k: f for k, (_, f) in batch_ref.counts.items()} == EXPECTED_FAILED


def test_stream_equals_batch_when_split_in_three_microbatches(spark, bronze, catalogue, records, batch_ref, tmp_path):
    mbs = _stream(spark, bronze, catalogue, records, tmp_path, chunk=4)  # [0-3] [4-7] [8-9]
    assert [m["rows"] for m in mbs] == [4, 4, 2]
    stream = verify.stream_side(mbs, catalogue)
    cmp = verify.compare(batch_ref, stream, catalogue, verify.offset_problems(mbs, 0, 10))
    assert cmp.ok, verify.render(cmp, "")
    assert stream.rows == 10 and stream.global_score == batch_ref.global_score  # identical, not just close
    assert {k: f for k, (_, f) in stream.counts.items()} == EXPECTED_FAILED
    # The micro-batch scores differ from the month's: averaging them would be wrong.
    assert {m["microbatch_global_score"] for m in mbs} != {batch_ref.global_score}


def test_duplicate_split_across_microbatches_is_reported_not_hidden(spark, bronze, catalogue, records, batch_ref, tmp_path):
    mbs = _stream(spark, bronze, catalogue, records, tmp_path, chunk=7)  # A-07 at offsets 6 | 7
    cmp = verify.compare(batch_ref, verify.stream_side(mbs, catalogue), catalogue, verify.offset_problems(mbs, 0, 10))
    assert not cmp.ok
    assert {c.name for c in cmp.failures} == {"UNIQ_ID †", "UNIQ_ROW †", "global_score", "global_score (stored, 6 dp)"}
    assert next(c for c in cmp.checks if c.name == "rows").ok  # every row was scored, only uniqueness differs


def test_json_report_is_complete_and_reproducible(spark, bronze, catalogue, records, batch_ref, tmp_path):
    mbs = _stream(spark, bronze, catalogue, records, tmp_path, chunk=4)
    stream = verify.stream_side(mbs, catalogue)
    cmp = verify.compare(batch_ref, stream, catalogue, verify.offset_problems(mbs, 0, 10))
    a, b = tmp_path / "a.json", tmp_path / "b.json"
    verify.write_json_report(cmp, a, BATCH, batch_ref, stream)
    verify.write_json_report(cmp, b, BATCH, batch_ref, stream)
    assert a.read_bytes() == b.read_bytes()
    doc = json.loads(a.read_text(encoding="utf-8"))
    assert doc["verdict"] is True and doc["rows"] == {"batch": 10, "stream": 10} and doc["microbatches"] == 3
    assert [r["name"].rstrip(" †") for r in doc["rules"]] == [r.id for r in catalogue.rules]
    assert doc["global_score"]["abs_diff"] == 0.0


def test_replayed_epoch_overwrites_its_file(spark, bronze, catalogue, records, tmp_path):
    schema = bronze_schema(spark, bronze, find_batch(bronze, BATCH))
    scorer = MicroBatchScorer(catalogue, schema, tmp_path / "mb")
    df = spark.createDataFrame(records[:4], KAFKA_SCHEMA)
    scorer(df, 0)
    scorer(df, 0)  # Spark re-running epoch 0 after a failure
    assert [p.name for p in (tmp_path / "mb").iterdir()] == ["epoch-000000.json"]


def test_empty_microbatch_writes_nothing(spark, bronze, catalogue, tmp_path):
    scorer = MicroBatchScorer(catalogue, bronze_schema(spark, bronze, find_batch(bronze, BATCH)), tmp_path / "mb")
    scorer(spark.createDataFrame([], KAFKA_SCHEMA), 0)
    assert list((tmp_path / "mb").iterdir()) == [] and scorer.batches == 0


# --------------------------------------------------------------------------- checks


def _mb(epoch, first, last, rows=None, distinct=None, partitions=(0,)):
    n = last - first + 1
    return {"epoch": epoch, "first_offset": first, "last_offset": last, "kafka_rows": rows or n,
            "distinct_offsets": distinct or n, "partitions": list(partitions)}


def test_offsets_consumed_exactly_once():
    assert verify.offset_problems([_mb(0, 100, 104), _mb(1, 105, 109)], 100, 110) == []


@pytest.mark.parametrize("records, needle", [
    ([_mb(0, 100, 104), _mb(1, 106, 109)], "gap before epoch 1"),
    ([_mb(0, 100, 105), _mb(1, 105, 109)], "overlap before epoch 1"),
    ([_mb(0, 100, 104), _mb(1, 105, 108)], "consumed up to offset 108"),
    ([_mb(0, 100, 104, rows=6, distinct=5), _mb(1, 105, 109)], "6 records, 5 distinct"),
    ([_mb(0, 100, 109, partitions=(0, 1))], "partitions [0, 1]"),
    ([_mb(0, 101, 109)], "gap before epoch 0"),
])
def test_offset_problems_are_named(records, needle):
    problems = verify.offset_problems(records, 100, 110)
    assert any(needle in p for p in problems), problems


def test_a_single_microbatch_proves_nothing(batch_ref, catalogue):
    one = verify.Side(batch_ref.rows, dict(batch_ref.counts), batch_ref.global_score, microbatches=1)
    cmp = verify.compare(batch_ref, one, catalogue, [])
    assert [c.name for c in cmp.failures] == ["micro-batches"]


def test_row_and_rule_mismatches_fail(batch_ref, catalogue):
    counts = dict(batch_ref.counts)
    e, f = counts["VAL_STATE"]
    counts["VAL_STATE"] = (e, f + 1)
    off = verify.Side(batch_ref.rows - 1, counts, verify.rescore(counts, catalogue), microbatches=3)
    names = {c.name for c in verify.compare(batch_ref, off, catalogue, []).failures}
    assert names == {"rows", "VAL_STATE", "global_score", "global_score (stored, 6 dp)"}


def test_render_lists_every_rule_and_the_verdict(batch_ref, catalogue):
    ok = verify.Side(batch_ref.rows, dict(batch_ref.counts), batch_ref.global_score, microbatches=3)
    text = verify.render(verify.compare(batch_ref, ok, catalogue, []), "title")
    for rule in EXPECTED_FAILED:
        assert rule in text
    assert text.rstrip().endswith("IDENTICAL — the engine is transport-agnostic on this month")


# --------------------------------------------------------------------------- producer


class FakeFuture:
    def __init__(self, offset):
        self.offset = offset

    def add_callback(self, fn):
        fn(type("Meta", (), {"offset": self.offset})())
        return self

    def add_errback(self, fn):
        return self


class FakeProducer:
    def __init__(self):
        self.sent = []
        self.flushed = False

    def send(self, topic, value, key):
        self.sent.append((topic, key, value))
        return FakeFuture(len(self.sent) - 1)

    def flush(self):
        self.flushed = True


def test_producer_sends_every_row_as_json_keyed_by_id(bronze):
    fake = FakeProducer()
    report = produce(iter_rows(bronze, BATCH), fake, "accidents.raw", BATCH)
    assert (report.sent, report.acked, report.failed, report.first_offset, report.last_offset) == (10, 10, 0, 0, 9)
    assert fake.flushed and {t for t, _, _ in fake.sent} == {"accidents.raw"}
    decoded = [json.loads(v) for _, _, v in fake.sent]
    assert sorted(k.decode() for _, k, _ in fake.sent) == sorted(r["id"] for r in decoded)
    assert {(r["start_year"], r["start_month"]) for r in decoded} == {(2021, 3)}
    assert sorted(r["id"] for r in decoded) == sorted(r[0] for r in ROWS)


def test_producer_limit_and_rate(bronze, caplog):
    now = [0.0]
    sleeps = []
    clock = lambda: now[0]  # noqa: E731

    def sleep(s):
        sleeps.append(s)
        now[0] += s

    report = produce(iter_rows(bronze, BATCH), FakeProducer(), "t", BATCH, rate=2.0, limit=5, clock=clock, sleep=sleep)
    assert report.sent == 5
    assert sleeps == [0.5, 0.5, 0.5, 0.5]  # 2 rows/s: row n leaves at n/2 s
    assert report.seconds == 2.0


def test_producer_logs_every_1000_rows(caplog):
    rows = ({"id": str(i)} for i in range(2500))
    with caplog.at_level(logging.INFO, logger="produce"):
        produce(rows, FakeProducer(), "t", "x")
    assert [r.message.split(":")[1].split()[0] for r in caplog.records] == ["1000", "2000"]
