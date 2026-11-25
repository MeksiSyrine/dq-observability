"""Tests for the fault and drift injector (part 3 ground truth).

The fixture is a fully clean batch: every rule of the real catalogue passes on every row (the
Spark test checks it). So after injection, every rule failure is caused by an injected fault,
and the ground-truth log can be checked to the exact row.
"""
from __future__ import annotations

import hashlib
import textwrap

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from common.config import CONFIG_DIR
from common.schema import load_contract
from injection.inject import (
    InjectionError,
    inject,
    load_injection_config,
    row_fault_lines,
    run_injection,
    write_injected,
)
from pipeline.run_batches import list_batches
from rules.engine import load_catalogue

N = 200
BATCH = "2022-06"
SEED = 7
CONTRACT = [c.name for c in load_contract()]


def _clean_row(i: int) -> dict:
    hour = i % 23
    start = f"2022-06-{1 + i % 28:02d} {hour:02d}:00:00"
    end = f"2022-06-{1 + i % 28:02d} {hour + 1:02d}:00:00"
    temperature = 40 + i % 50
    row = {}
    for c in load_contract():
        if c.type == "boolean":
            row[c.name] = "False"
        elif c.type == "timestamp":
            row[c.name] = start
        else:
            row[c.name] = f"text{i % 3}"
    row.update({
        "id": f"A-{i:04d}",
        "severity": str(1 + i % 4),
        "end_time": end,
        "start_lat": f"{30 + (i % 100) * 0.1:.1f}",
        "start_lng": f"{-100 - i % 10:.1f}",
        "end_lat": "35.0",
        "end_lng": "-100.0",
        "distance_mi": "1.5",
        "city": f"City{i % 7}",
        "state": "CA",
        "zipcode": "12345" if i % 2 else "12345-6789",
        "country": "US",
        "temperature_f": str(temperature),
        "wind_chill_f": str(temperature - 5),
        "humidity_pct": "50",
        "pressure_in": "30",
        "visibility_mi": "10",
        "wind_speed_mph": "5",
        "precipitation_in": "0.1",
        "sunrise_sunset": "Day" if i % 2 else "Night",
    })
    return row


@pytest.fixture(scope="module")
def source() -> pd.DataFrame:
    # Deliberately NOT sorted by id: selection must not depend on storage order.
    return pd.DataFrame([_clean_row(i) for i in reversed(range(N))], columns=CONTRACT)


@pytest.fixture(scope="module")
def catalogue():
    return load_catalogue(CONFIG_DIR / "rules.yml")


def _config(tmp_path, faults: list[dict], seed: int = SEED):
    path = tmp_path / "injection.yml"
    path.write_text(yaml.safe_dump({"seed": seed, "faults": faults}), encoding="utf-8")
    return path


def _load(tmp_path, catalogue, faults, seed=SEED):
    return load_injection_config(_config(tmp_path, faults, seed), catalogue)


def _norm(v):
    return None if v is None or (isinstance(v, float) and pd.isna(v)) else v


def _rows_by_id(df: pd.DataFrame) -> dict[str, list[tuple]]:
    out: dict[str, list[tuple]] = {}
    for rec in df[CONTRACT].itertuples(index=False):
        out.setdefault(rec[0], []).append(tuple(_norm(v) for v in rec))
    return out


def _changed_ids(source: pd.DataFrame, corrupted: pd.DataFrame) -> set[str]:
    """Ids whose rows differ in any way: modified, dropped or duplicated."""
    before, after = _rows_by_id(source), _rows_by_id(corrupted)
    assert set(after) <= set(before), "the injector must not invent ids"
    return {i for i in before if after.get(i) != before[i]}


def _ids(entry: dict) -> set[str]:
    return set(entry["row_ids"])


# --------------------------------------------------------------------------- per fault type

FAULTS = [
    pytest.param({"type": "null_out", "column": "city"}, id="null_out"),
    pytest.param({"type": "null_out", "column": "temperature_f", "blank": True}, id="null_out-blank"),
    pytest.param({"type": "duplicate_rows"}, id="duplicate_rows"),
    pytest.param({"type": "duplicate_rows", "copies": 2}, id="duplicate_rows-x2"),
    pytest.param({"type": "swap_coordinates"}, id="swap_coordinates"),
    pytest.param({"type": "break_order", "target_rule_ids": ["CONS_END_AFTER_START"]}, id="break_order"),
    pytest.param({"type": "out_of_range", "column": "humidity_pct", "offset": 20}, id="out_of_range"),
    pytest.param({"type": "out_of_range", "column": "start_lat", "side": "low"}, id="out_of_range-low"),
    pytest.param({"type": "corrupt_format", "column": "zipcode", "value": "ABCDE"}, id="corrupt_zip"),
    pytest.param({"type": "corrupt_format", "column": "temperature_f", "value": "N/A"}, id="corrupt_num"),
    pytest.param({"type": "drop_fraction"}, id="drop_fraction"),
    pytest.param({"type": "shift_distribution", "column": "temperature_f", "offset": 15}, id="shift"),
]
RATE = 0.1
EXPECTED_ROWS = int(N * RATE)


@pytest.mark.parametrize("spec", FAULTS)
def test_corrupted_differs_in_exactly_the_logged_rows(spec, source, catalogue, tmp_path):
    config = _load(tmp_path, catalogue, [{**spec, "batch": BATCH, "rate": RATE}])
    corrupted, log = inject(source, list(config.faults), catalogue, config.seed, BATCH, set())

    assert len(log) == 1
    entry = log[0]
    logged = _ids(entry)
    assert entry["rows_affected"] == len(logged) == EXPECTED_ROWS
    assert entry["batch_id"] == BATCH and entry["fault_type"] == spec["type"]
    assert _changed_ids(source, corrupted) == logged

    if spec["type"] == "drop_fraction":
        assert len(corrupted) == N - EXPECTED_ROWS
        assert logged.isdisjoint(corrupted["id"])
    elif spec["type"] == "duplicate_rows":
        copies = spec.get("copies", 1)
        assert len(corrupted) == N + copies * EXPECTED_ROWS
        counts = corrupted["id"].value_counts()
        assert set(counts[counts > 1].index) == logged
        assert (counts[list(logged)] == 1 + copies).all()
        # the copies are exact copies of the source row
        before, after = _rows_by_id(source), _rows_by_id(corrupted)
        assert all(set(after[i]) == set(before[i]) for i in logged)
    else:
        assert len(corrupted) == N


@pytest.mark.parametrize("spec", FAULTS)
def test_same_seed_same_output(spec, source, catalogue, tmp_path):
    config = _load(tmp_path, catalogue, [{**spec, "batch": BATCH, "rate": RATE}])
    a, log_a = inject(source, list(config.faults), catalogue, config.seed, BATCH, set())
    # same content stored in a different order: the selection must not change
    shuffled = source.sample(frac=1.0, random_state=123)
    b, log_b = inject(shuffled, list(config.faults), catalogue, config.seed, BATCH, set())
    assert log_a == log_b
    pd.testing.assert_frame_equal(a, b)


def test_other_seed_other_rows(source, catalogue, tmp_path):
    spec = [{"type": "null_out", "column": "city", "batch": BATCH, "rate": RATE}]
    a = inject(source, list(_load(tmp_path, catalogue, spec, 1).faults), catalogue, 1, BATCH, set())[1]
    b = inject(source, list(_load(tmp_path, catalogue, spec, 2).faults), catalogue, 2, BATCH, set())[1]
    assert _ids(a[0]) != _ids(b[0])


def test_source_frame_is_not_modified(source, catalogue, tmp_path):
    before = source.copy(deep=True)
    config = _load(tmp_path, catalogue, [{"type": "null_out", "column": "city", "batch": BATCH, "rate": 0.5}])
    inject(source, list(config.faults), catalogue, config.seed, BATCH, set())
    pd.testing.assert_frame_equal(source, before)


def test_targets_derived_from_catalogue(catalogue, tmp_path):
    faults = [
        {"type": "null_out", "column": "city"},
        {"type": "duplicate_rows"},
        {"type": "swap_coordinates"},
        {"type": "out_of_range", "column": "humidity_pct"},
        {"type": "corrupt_format", "column": "temperature_f", "value": "N/A"},
        {"type": "drop_fraction"},
        {"type": "shift_distribution", "column": "temperature_f", "offset": 1},
    ]
    config = _load(tmp_path, catalogue, [{**f, "batch": BATCH, "rate": 0.01} for f in faults])
    targets = [f.target_rule_ids for f in config.faults]
    assert targets == [
        ("COMP_CITY",),
        ("UNIQ_ID", "UNIQ_ROW"),
        ("VAL_LAT", "VAL_LNG"),
        ("VAL_HUMIDITY",),
        ("CONF_TEMPERATURE",),
        (),
        (),
    ]


# --------------------------------------------------------------------------- several faults

ALL_FAULTS = [
    {"type": "null_out", "column": "city"},
    {"type": "duplicate_rows"},
    {"type": "swap_coordinates"},
    {"type": "break_order", "target_rule_ids": ["CONS_END_AFTER_START"]},
    {"type": "out_of_range", "column": "humidity_pct", "offset": 20},
    {"type": "corrupt_format", "column": "zipcode", "value": "ABCDE"},
    {"type": "corrupt_format", "column": "temperature_f", "value": "N/A"},
    {"type": "drop_fraction"},
    {"type": "shift_distribution", "column": "temperature_f", "offset": 15},
]


@pytest.fixture(scope="module")
def combined(source, catalogue, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("combined")
    config = _load(tmp, catalogue, [{**f, "batch": BATCH, "rate": 0.05} for f in ALL_FAULTS])
    corrupted, log = inject(source, list(config.faults), catalogue, config.seed, BATCH, set())
    return corrupted, log


def test_faults_touch_disjoint_rows(source, combined):
    corrupted, log = combined
    sets = [_ids(e) for e in log]
    assert all(len(s) == 10 for s in sets)
    for i, a in enumerate(sets):
        for b in sets[i + 1:]:
            assert a.isdisjoint(b)
    assert _changed_ids(source, corrupted) == set().union(*sets)


def test_too_many_rows_requested_raises(source, catalogue, tmp_path):
    faults = [{"type": "drop_fraction", "batch": BATCH, "rate": 0.7},
              {"type": "null_out", "column": "city", "batch": BATCH, "rate": 0.5}]
    config = _load(tmp_path, catalogue, faults)
    with pytest.raises(InjectionError, match="eligible rows left"):
        inject(source, list(config.faults), catalogue, config.seed, BATCH, set())


def test_each_fault_trips_exactly_its_target_rules(spark, source, combined, catalogue):
    """Rule failures added by injection = rows_affected of the faults targeting the rule."""
    from pyspark.sql.types import StringType, StructField, StructType

    from rules.engine import evaluate

    schema = StructType([StructField(c, StringType(), True) for c in CONTRACT])

    def failures(frame):
        rows = [[_norm(v) for v in r] for r in frame[CONTRACT].itertuples(index=False)]
        results = evaluate(spark.createDataFrame(rows, schema), catalogue, BATCH).collect()
        return {r["rule_id"]: r["failed_count"] for r in results}

    before = failures(source)
    assert set(before.values()) == {0}, "the fixture must be clean"

    corrupted, log = combined
    expected = {r.id: 0 for r in catalogue.rules}
    for entry in log:
        for rule_id in filter(None, entry["target_rule_ids"].split(";")):
            expected[rule_id] += entry["rows_affected"]
    assert failures(corrupted) == expected


# --------------------------------------------------------------------------- files


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("test-injection")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _write_bronze(root, df):
    leaf = root / "start_year=2022" / "start_month=6"
    leaf.mkdir(parents=True)
    schema = pa.schema([(c, pa.string()) for c in df.columns])
    pq.write_table(pa.Table.from_pandas(df, schema=schema, preserve_index=False),
                   leaf / "part-00000.parquet")


def _digest(root):
    return {p.relative_to(root): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*")) if p.is_file()}


def test_run_injection_end_to_end(spark, source, catalogue, tmp_path):
    bronze = tmp_path / "bronze"
    _write_bronze(bronze, source)
    before = _digest(bronze)
    faults = [{**f, "batch": BATCH, "rate": 0.05} for f in ALL_FAULTS]
    config = load_injection_config(_config(tmp_path, faults), catalogue)

    entries = run_injection(config, catalogue, bronze, tmp_path / "injected", tmp_path / "logs",
                            spark=spark)[BATCH]
    first = _digest(tmp_path / "injected")
    logs_first = _digest(tmp_path / "logs")

    assert _digest(bronze) == before, "the source must be untouched"
    # laid out like bronze: the pipeline finds the batch as is
    assert [b.batch_id for b in list_batches(tmp_path / "injected" / BATCH)] == [BATCH]

    logged = pd.read_csv(tmp_path / "logs" / f"{BATCH}.csv", dtype=str, keep_default_na=False)
    assert list(logged.columns) == ["batch_id", "fault_id", "fault_type", "column",
                                    "target_rule_ids", "rows_affected", "params", "seed"]
    assert list(logged["fault_type"]) == [f["type"] for f in ALL_FAULTS]
    assert list(logged["fault_id"]) == [f"{BATCH}-F{k:02d}" for k in range(1, len(ALL_FAULTS) + 1)]

    # long file: one line per (row, target rule); rows of a fault without target appear once
    long = pd.read_csv(tmp_path / "logs" / "row_faults.csv", dtype=str, keep_default_na=False)
    assert list(long.columns) == ["batch_id", "fault_id", "fault_type", "target_rule_id", "row_id"]
    for e in entries:
        lines = long[long["fault_id"] == e["fault_id"]]
        targets = e["target_rule_ids"].split(";") if e["target_rule_ids"] else [""]
        assert len(lines) == e["rows_affected"] * len(targets), e["fault_type"]
        for t in targets:
            assert set(lines.loc[lines["target_rule_id"] == t, "row_id"]) == _ids(e)
    swap = long[long["fault_type"] == "swap_coordinates"]
    assert set(swap["target_rule_id"]) == {"VAL_LAT", "VAL_LNG"}

    # rerun: byte-identical data, summary and long file
    run_injection(config, catalogue, bronze, tmp_path / "injected", tmp_path / "logs", spark=spark)
    assert _digest(tmp_path / "injected") == first
    assert _digest(tmp_path / "logs") == logs_first


def test_reinjecting_one_batch_keeps_the_others_in_the_long_file(spark, source, catalogue, tmp_path):
    bronze = tmp_path / "bronze"
    _write_bronze(bronze, source)
    july = tmp_path / "bronze" / "start_year=2022" / "start_month=7"
    july.mkdir(parents=True)
    july_df = source.assign(id=source["id"].str.replace("A-", "J-"))
    pq.write_table(pa.Table.from_pandas(july_df, schema=pa.schema([(c, pa.string()) for c in CONTRACT]),
                                        preserve_index=False), july / "part-00000.parquet")
    faults = [{"type": "null_out", "column": "city", "batch": BATCH, "rate": 0.1},
              {"type": "drop_fraction", "batch": "2022-07", "rate": 0.2}]
    config = load_injection_config(_config(tmp_path, faults), catalogue)
    run_injection(config, catalogue, bronze, tmp_path / "inj", tmp_path / "logs", spark=spark)
    run_injection(config, catalogue, bronze, tmp_path / "inj", tmp_path / "logs",
                  only_batch="2022-07", spark=spark)

    long = pd.read_csv(tmp_path / "logs" / "row_faults.csv", dtype=str, keep_default_na=False)
    assert long.groupby("batch_id").size().to_dict() == {BATCH: 20, "2022-07": 40}


def test_never_writes_into_bronze(source, tmp_path):
    from pipeline.run_batches import Batch

    bronze = tmp_path / "bronze"
    batch = Batch(BATCH, 2022, 6, bronze / "start_year=2022" / "start_month=6")
    with pytest.raises(InjectionError, match="overlaps the bronze"):
        write_injected(source, batch, bronze, bronze)
    with pytest.raises(InjectionError, match="overlaps the bronze"):
        write_injected(source, batch, bronze / "sub", bronze)


# --------------------------------------------------------------------------- config validation


@pytest.mark.parametrize("fault, message", [
    ({"type": "explode"}, "Unknown fault type"),
    ({"type": "null_out", "column": "id"}, "identifies rows"),
    ({"type": "null_out", "column": "nope"}, "unknown column"),
    ({"type": "null_out", "column": "city", "rate": 1.5}, "rate"),
    ({"type": "corrupt_format", "column": "zipcode", "value": "12345"}, "passes"),
    ({"type": "out_of_range", "column": "city"}, "no range rule"),
    ({"type": "break_order", "target_rule_ids": ["NOPE"]}, "unknown target_rule_ids"),
])
def test_invalid_config_raises(fault, message, catalogue, tmp_path):
    spec = {"batch": BATCH, "rate": 0.1, **fault}
    with pytest.raises(InjectionError, match=message):
        _load(tmp_path, catalogue, [spec])


def test_seed_is_required(catalogue, tmp_path):
    path = tmp_path / "c.yml"
    path.write_text(textwrap.dedent("""
        faults:
          - {type: drop_fraction, batch: 2022-06, rate: 0.1}
    """), encoding="utf-8")
    with pytest.raises(InjectionError, match="seed"):
        load_injection_config(path, catalogue)


def test_project_config_is_valid(catalogue):
    config = load_injection_config(CONFIG_DIR / "injection.yml", catalogue)
    assert {f.type for f in config.faults} == {
        "null_out", "duplicate_rows", "swap_coordinates", "break_order", "out_of_range",
        "corrupt_format", "drop_fraction", "shift_distribution",
        "drop_column", "add_column", "retype_column",
    }
    schema_batches = {f.batch for f in config.faults
                      if f.type in ("drop_column", "add_column", "retype_column")}
    assert all(sum(f.batch == b for f in config.faults) == 1 for b in schema_batches)


# --------------------------------------------------------------------------- not-clean source
# Real batches are not clean. Found on 2022-06 when faults could pick any row: duplicating
# copied pre-existing defects (+243 COMP_END_LAT, +45 COMP_PRECIPITATION...), and break_order on
# a row lasting > 30 days removed a CONS_DURATION failure.

RULE_FAULT_SPECS = [p for p in FAULTS if p.values[0]["type"] not in ("drop_fraction", "shift_distribution")]


@pytest.mark.parametrize("spec", RULE_FAULT_SPECS)
def test_rule_faults_require_dirty_ids(spec, source, catalogue, tmp_path):
    config = _load(tmp_path, catalogue, [{**spec, "batch": BATCH, "rate": RATE}])
    with pytest.raises(InjectionError, match="dirty_ids"):
        inject(source, list(config.faults), catalogue, config.seed, BATCH)


@pytest.mark.parametrize("spec", RULE_FAULT_SPECS)
def test_rule_faults_never_touch_dirty_rows(spec, source, catalogue, tmp_path):
    dirty = {f"A-{i:04d}" for i in range(0, N, 2)}  # half the rows
    config = _load(tmp_path, catalogue, [{**spec, "batch": BATCH, "rate": 0.4}])
    _, log = inject(source, list(config.faults), catalogue, config.seed, BATCH, dirty)
    assert len(_ids(log[0])) == 80
    assert _ids(log[0]).isdisjoint(dirty)


def test_detector_faults_act_on_any_row(source, catalogue, tmp_path):
    every_row = set(source["id"])
    for spec in ({"type": "drop_fraction"},
                 {"type": "shift_distribution", "column": "temperature_f", "offset": 1}):
        config = _load(tmp_path, catalogue, [{**spec, "batch": BATCH, "rate": 1.0}])
        _, log = inject(source, list(config.faults), catalogue, config.seed, BATCH, every_row)
        assert _ids(log[0]) == every_row


def test_failing_row_ids(spark, source, catalogue):
    from pyspark.sql.types import StringType, StructField, StructType

    from rules.engine import failing_row_ids

    dirty = source.copy()
    dirty.loc[dirty["id"] == "A-0003", "end_lat"] = None    # COMP_END_LAT + CONS_END_COORDINATES
    dirty.loc[dirty["id"] == "A-0004", "end_time"] = dirty.loc[dirty["id"] == "A-0004", "start_time"].str.replace(
        "2022-06", "2022-09")                                  # CONS_DURATION: expression rule
    schema = StructType([StructField(c, StringType(), True) for c in CONTRACT])
    frame = spark.createDataFrame([[_norm(v) for v in r] for r in dirty[CONTRACT].itertuples(index=False)], schema)
    assert failing_row_ids(frame, catalogue) == {"A-0003", "A-0004"}


def test_on_a_dirty_batch_only_target_rules_move(spark, source, catalogue, tmp_path):
    """End to end on a source with pre-existing defects, through the Spark rule engine."""
    from rules.engine import evaluate

    dirty = source.copy()
    missing = dirty["id"].isin([f"A-{i:04d}" for i in range(0, N, 5)])  # 20% of rows
    dirty.loc[missing, ["end_lat", "end_lng"]] = None
    # 20% more rows lasting ~3 months: CONS_DURATION fails, and break_order would mask it
    too_long = dirty["id"].isin([f"A-{i:04d}" for i in range(1, N, 5)])
    dirty.loc[too_long, "end_time"] = dirty.loc[too_long, "end_time"].str.replace("2022-06", "2022-09")
    bronze = tmp_path / "bronze"
    _write_bronze(bronze, dirty)

    faults = [f for f in ALL_FAULTS if f["type"] != "drop_fraction"]
    config = load_injection_config(
        _config(tmp_path, [{**f, "batch": BATCH, "rate": 0.05} for f in faults]), catalogue)
    log = run_injection(config, catalogue, bronze, tmp_path / "injected", tmp_path / "logs",
                        spark=spark)[BATCH]

    def failures(root):
        df = spark.read.parquet(str(root))
        return {r["rule_id"]: r["failed_count"] for r in evaluate(df, catalogue, BATCH).collect()}

    before = failures(bronze)
    assert before["COMP_END_LAT"] == N // 5  # the source really is dirty
    assert before["CONS_DURATION"] == N // 5
    after = failures(tmp_path / "injected" / BATCH)

    expected = dict(before)
    for entry in log:
        for rule_id in filter(None, entry["target_rule_ids"].split(";")):
            expected[rule_id] += entry["rows_affected"]
    assert after == expected


# --------------------------------------------------------------------------- schema faults
# Known counts: the clean fixture has N = 200 rows; BLANKS of them get an empty visibility_mi
# and distance_mi first, so the faults acting on values touch exactly N - BLANKS rows.

BLANKS = 5


@pytest.fixture(scope="module")
def with_blanks(source) -> pd.DataFrame:
    df = source.copy()
    blank_ids = sorted(df["id"])[:BLANKS]
    df.loc[df["id"].isin(blank_ids), ["visibility_mi", "distance_mi"]] = ""
    return df


def _inject_one(tmp_path, catalogue, source, spec):
    config = _load(tmp_path, catalogue, [{"batch": BATCH, **spec}])
    corrupted, log = inject(source, list(config.faults), catalogue, config.seed, BATCH, None)
    assert len(log) == 1
    return corrupted, log[0]


def test_drop_column(with_blanks, catalogue, tmp_path):
    corrupted, entry = _inject_one(tmp_path, catalogue, with_blanks,
                                   {"type": "drop_column", "rate": 1.0, "column": "visibility_mi"})
    assert "visibility_mi" not in corrupted.columns
    assert len(corrupted) == N
    others = [c for c in CONTRACT if c != "visibility_mi"]
    pd.testing.assert_frame_equal(
        corrupted[others].sort_values("id").reset_index(drop=True),
        with_blanks[others].sort_values("id").reset_index(drop=True))
    # logged: the rows that LOST a value; the 5 blank ones lost nothing
    assert entry["rows_affected"] == len(_ids(entry)) == N - BLANKS
    assert entry["target_rule_ids"] == "COMP_VISIBILITY"


def test_add_column(source, catalogue, tmp_path):
    corrupted, entry = _inject_one(tmp_path, catalogue, source, {
        "type": "add_column", "rate": 1.0, "column": "ingest_version", "value": "v2"})
    assert list(corrupted.columns) == CONTRACT + ["ingest_version"]
    assert (corrupted["ingest_version"] == "v2").all()
    assert _changed_ids(source, corrupted) == set()  # contract columns untouched
    assert entry["rows_affected"] == N and entry["target_rule_ids"] == ""
    lines = row_fault_lines([entry])
    assert len(lines) == N and {ln["target_rule_id"] for ln in lines} == {""}


def test_retype_column(with_blanks, catalogue, tmp_path):
    corrupted, entry = _inject_one(tmp_path, catalogue, with_blanks, {
        "type": "retype_column", "rate": 1.0, "column": "distance_mi", "value": "unknown"})
    present = corrupted["distance_mi"] != ""
    assert (corrupted.loc[present, "distance_mi"] == "unknown").all()
    assert (~present).sum() == BLANKS  # absent values stay absent: completeness unchanged
    assert entry["rows_affected"] == len(_ids(entry)) == N - BLANKS
    assert _changed_ids(with_blanks, corrupted) == _ids(entry)
    assert entry["target_rule_ids"] == "CONF_DISTANCE"


def test_partial_retype_is_a_share_of_present_values(with_blanks, catalogue, tmp_path):
    _, entry = _inject_one(tmp_path, catalogue, with_blanks, {
        "type": "retype_column", "rate": 0.5, "column": "distance_mi"})
    assert entry["rows_affected"] == round(0.5 * (N - BLANKS))


@pytest.mark.parametrize("fault, message", [
    ({"type": "drop_column", "column": "visibility_mi", "rate": 0.5}, "rate must be 1.0"),
    ({"type": "drop_column", "column": "id", "rate": 1.0}, "identifies rows"),
    ({"type": "drop_column", "column": "nope", "rate": 1.0}, "unknown column"),
    ({"type": "add_column", "column": "city", "rate": 1.0}, "already exists"),
    ({"type": "add_column", "column": "start_year", "rate": 1.0}, "already exists"),
    ({"type": "add_column", "column": "x", "rate": 0.5}, "rate must be 1.0"),
    ({"type": "retype_column", "column": "city", "rate": 1.0}, "typed contract column"),
    ({"type": "retype_column", "column": "distance_mi", "rate": 1.0, "value": "12.5"}, "casts to double"),
    ({"type": "retype_column", "column": "severity", "rate": 1.0, "value": " 3 "}, "casts to int"),
    ({"type": "retype_column", "column": "amenity", "rate": 1.0, "value": "YES"}, "casts to boolean"),
])
def test_invalid_schema_fault_raises(fault, message, catalogue, tmp_path):
    with pytest.raises(InjectionError, match=message):
        _load(tmp_path, catalogue, [{"batch": BATCH, **fault}])


def test_schema_fault_must_be_alone_in_its_batch(catalogue, tmp_path):
    with pytest.raises(InjectionError, match="only fault of its batch"):
        _load(tmp_path, catalogue, [
            {"type": "add_column", "batch": BATCH, "rate": 1.0, "column": "x"},
            {"type": "drop_fraction", "batch": BATCH, "rate": 0.1},
        ])


def test_schema_faults_as_the_rules_see_them(spark, with_blanks, catalogue, tmp_path):
    """drop_column: the not_null rule fails on exactly the rows that lost a value.
    retype_column: the castable rule fails on every retyped value, and the range rule on the
    same column evaluates none of them (unreadable values are not range-checked)."""
    from pyspark.sql.types import StringType, StructField, StructType

    from rules.engine import evaluate

    schema = StructType([StructField(c, StringType(), True) for c in CONTRACT])

    def results(frame):
        # a dropped column is read through the contract: NULL on every row
        frame = frame.reindex(columns=CONTRACT)
        rows = [[_norm(v) for v in r] for r in frame.itertuples(index=False)]
        out = evaluate(spark.createDataFrame(rows, schema), catalogue, BATCH).collect()
        return {r["rule_id"]: (r["evaluated_count"], r["failed_count"]) for r in out}

    before = results(with_blanks)
    dropped, _ = _inject_one(tmp_path, catalogue, with_blanks,
                             {"type": "drop_column", "rate": 1.0, "column": "visibility_mi"})
    after = results(dropped)
    assert after["COMP_VISIBILITY"][1] - before["COMP_VISIBILITY"][1] == N - BLANKS
    assert {k for k in after if after[k] != before[k]} == {"COMP_VISIBILITY", "VAL_VISIBILITY"}
    assert after["VAL_VISIBILITY"] == (0, 0)  # nothing left to range-check, nothing failed

    retyped, _ = _inject_one(tmp_path, catalogue, with_blanks,
                             {"type": "retype_column", "rate": 1.0, "column": "distance_mi"})
    after = results(retyped)
    assert after["CONF_DISTANCE"] == (N - BLANKS, N - BLANKS)
    assert after["VAL_DISTANCE"] == (0, 0)
    assert {k for k in after if after[k][1] != before[k][1]} == {"CONF_DISTANCE"}
