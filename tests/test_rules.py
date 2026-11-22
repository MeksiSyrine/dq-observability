"""Tests for the rule engine (part 2).

The fixture places each defect on a known row, so every rule's evaluated and failed counts are
known in advance and asserted exactly. The comment next to each expected count explains it.
"""
from __future__ import annotations

import textwrap

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from common.config import CONFIG_DIR
from rules.engine import (
    RESULT_SCHEMA,
    coverage,
    evaluate_batch,
    CatalogueError,
    compute_scores,
    evaluate,
    load_catalogue,
)
from rules.run import batch_id_for, format_summary, run_rules

COLUMNS = [
    "id", "start_time", "end_time", "start_lat", "severity", "state", "zipcode",
    "temperature_f", "wind_chill_f", "end_lat", "end_lng", "amenity", "bump", "country",
]
N_BASE = 20
N_DUPLICATES = 2  # extra copies of row 19, a clean row
TOTAL = N_BASE + N_DUPLICATES

CLEAN = {
    "start_time": "2021-01-10 08:00:00",
    "end_time": "2021-01-10 09:00:00",
    "start_lat": "35.0",
    "severity": "2",
    "state": "CA",
    "zipcode": "12345",
    "temperature_f": "50",
    "wind_chill_f": "45",
    "end_lat": "35.1",
    "end_lng": "-118.1",
    "amenity": "False",
    "bump": "False",
    "country": "",  # blank everywhere: rules on it have nothing to evaluate
}

# row index -> overridden values. One defect family per row, so counts don't interfere.
DEFECTS = {
    0: {"id": None, "zipcode": None},            # id and zip missing: 2 completeness rules, 1 record
    1: {"id": "  "},                              # id missing (blank)
    2: {"id": "A-3"},                             # duplicate id with row 3
    3: {"end_lng": None},                         # end_lat without end_lng
    4: {"start_time": "not a date"},              # unreadable start_time
    5: {"start_time": None},                      # missing start_time
    6: {"end_time": "2021-01-10 07:00:00"},       # ends before it starts
    7: {"end_time": "2021-03-15 09:00:00"},       # lasts more than 30 days
    8: {"start_lat": "99.0"},                     # out of range
    9: {"start_lat": "abc"},                      # unreadable latitude
    10: {"start_lat": ""},                        # missing latitude (blank)
    11: {"severity": "5"},                        # readable but not in the set
    12: {"severity": "x"},                        # unreadable and not in the set
    13: {"state": "ca"},                          # lower case
    14: {"state": "CAL"},                         # only a *partial* match of [A-Z]{2}
    15: {"zipcode": "12345-6789", "wind_chill_f": "60"},  # valid ZIP+4; wind chill > temperature
    16: {"zipcode": "1234", "wind_chill_f": None},        # bad zip; wind chill out of scope
    17: {"zipcode": None, "bump": ""},                    # missing zip; blank flag skipped
    18: {"amenity": "yes", "bump": "1"},                  # two bad boolean cells
}

# rule_id -> (evaluated_count, failed_count)
EXPECTED = {
    # not_null evaluates every row
    "COMP_ID": (TOTAL, 2),                  # rows 0, 1
    "COMP_START_TIME": (TOTAL, 1),          # row 5
    "COMP_ZIPCODE": (TOTAL, 2),             # rows 0, 17
    # unique: 20 present ids, 17 distinct (A-2 replaced by A-3, A-19 three times)
    "UNIQ_ID": (TOTAL - 2, 3),
    # unique_row: 20 distinct rows + 2 copies; partition columns are ignored
    "UNIQ_ROW": (TOTAL, 2),
    "VAL_SEVERITY": (TOTAL, 2),             # rows 11, 12
    "VAL_LAT": (TOTAL - 2, 1),              # skips blank row 10 and unreadable row 9; fails row 8
    "VAL_COUNTRY": (0, 0),                  # nothing present -> conformity 1.0
    "CONF_START_TIME": (TOTAL - 1, 1),      # skips row 5; fails row 4
    "CONF_LAT": (TOTAL - 1, 1),             # skips row 10; fails row 9
    "CONF_SEVERITY": (TOTAL, 1),            # row 12 ("5" is castable)
    "CONF_STATE_CODE": (TOTAL, 2),          # rows 13, 14
    "CONF_ZIPCODE": (TOTAL - 2, 1),         # skips rows 0, 17; fails row 16
    "CONF_BOOLEANS": (2 * TOTAL - 1, 2),    # cell level; skips blank bump of row 17
    # scope excludes row 5; expression is NULL on row 4 (unreadable) -> skipped
    "CONS_END_AFTER_START": (TOTAL - 2, 1),  # row 6
    "CONS_DURATION": (TOTAL - 2, 1),         # row 7
    "CONS_END_COORDINATES": (TOTAL, 1),      # row 3
    "CONS_WIND_CHILL": (TOTAL - 1, 1),       # scope excludes row 16; fails row 15
}

# dimension -> records violating at least one rule of the dimension
EXPECTED_AFFECTED = {
    # rows 0, 1 (COMP_ID), 5 (COMP_START_TIME), 0, 17 (COMP_ZIPCODE): row 0 counted once.
    # Summing failed_count would give 5.
    "completeness": 4,
    "validity": 3,       # rows 8, 11, 12
    "consistency": 4,    # rows 3, 6, 7, 15
    # rows 4, 9, 12, 13, 14, 16, 18 -- row 18 has two bad boolean cells, counted once (sum: 8)
    "conformity": 7,
    # surplus copies: one extra A-3 and two extra A-19; the two A-19 row copies are among them
    "uniqueness": 3,
}

CATALOGUE_YAML = textwrap.dedent(
    """
    dimensions:
      completeness: {weight: 0.30}
      validity:     {weight: 0.25}
      uniqueness:   {weight: 0.15}
      consistency:  {weight: 0.15}
      conformity:   {weight: 0.15}
    severity_weights: {critical: 3, major: 2, minor: 1}
    rules:
      - {id: COMP_ID,         dimension: completeness, severity: critical, type: not_null, column: id}
      - {id: COMP_START_TIME, dimension: completeness, severity: critical, type: not_null, column: start_time}
      - {id: COMP_ZIPCODE,    dimension: completeness, severity: minor,    type: not_null, column: zipcode}
      - {id: UNIQ_ID,  dimension: uniqueness, severity: critical, type: unique, column: id}
      - {id: UNIQ_ROW, dimension: uniqueness, severity: major,    type: unique_row}
      - {id: VAL_SEVERITY, dimension: validity, severity: major,    type: in_set, column: severity, values: ["1", "2", "3", "4"]}
      - {id: VAL_LAT,      dimension: validity, severity: critical, type: range,  column: start_lat, min: 24.0, max: 50.0}
      - {id: VAL_COUNTRY,  dimension: validity, severity: minor,    type: in_set, column: country, values: ["US"]}
      - {id: CONF_START_TIME, dimension: conformity, severity: critical, type: castable, column: start_time, cast_to: timestamp}
      - {id: CONF_LAT,        dimension: conformity, severity: critical, type: castable, column: start_lat,  cast_to: double}
      - {id: CONF_SEVERITY,   dimension: conformity, severity: major,    type: castable, column: severity,   cast_to: int}
      - {id: CONF_STATE_CODE, dimension: conformity, severity: major,    type: regex, column: state,   pattern: "[A-Z]{2}"}
      - {id: CONF_ZIPCODE,    dimension: conformity, severity: minor,    type: regex, column: zipcode, pattern: "[0-9]{5}(-[0-9]{4})?"}
      - {id: CONF_BOOLEANS,   dimension: conformity, severity: minor,    type: in_set, columns: [amenity, bump], values: ["True", "False"]}
      - id: CONS_END_AFTER_START
        dimension: consistency
        severity: critical
        type: expression
        expression: "CAST(end_time AS timestamp) >= CAST(start_time AS timestamp)"
        scope: "end_time IS NOT NULL AND start_time IS NOT NULL"
      - id: CONS_DURATION
        dimension: consistency
        severity: minor
        type: expression
        expression: "UNIX_TIMESTAMP(CAST(end_time AS timestamp)) - UNIX_TIMESTAMP(CAST(start_time AS timestamp)) <= 2592000"
        scope: "end_time IS NOT NULL AND start_time IS NOT NULL"
      - id: CONS_END_COORDINATES
        dimension: consistency
        severity: minor
        type: expression
        expression: "(end_lat IS NULL) = (end_lng IS NULL)"
      - id: CONS_WIND_CHILL
        dimension: consistency
        severity: minor
        type: expression
        expression: "CAST(wind_chill_f AS double) <= CAST(temperature_f AS double) + 0.5"
        scope: "wind_chill_f IS NOT NULL AND temperature_f IS NOT NULL"
    """
)


def _rows():
    rows = []
    for i in range(N_BASE):
        values = {"id": f"A-{i}", **CLEAN, **DEFECTS.get(i, {})}
        rows.append(tuple(values[c] for c in COLUMNS))
    rows += [rows[N_BASE - 1]] * N_DUPLICATES
    return rows


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("test-rules")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def df(spark):
    schema = StructType([StructField(c, StringType(), True) for c in COLUMNS])
    frame = spark.createDataFrame(_rows(), schema)
    # Partition columns as produced by ingestion; they must not affect unique_row.
    return (
        frame.withColumn("start_year", frame.start_time.substr(1, 4).cast("int"))
        .withColumn("start_month", frame.start_time.substr(6, 2).cast("int"))
    )


def _write(tmp_path, text, name="rules.yml"):
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


@pytest.fixture(scope="module")
def catalogue(tmp_path_factory):
    path = _write(tmp_path_factory.mktemp("rules"), CATALOGUE_YAML)
    return load_catalogue(path, known_columns=set(COLUMNS))


@pytest.fixture(scope="module")
def results(df, catalogue):
    return evaluate(df, catalogue, batch_id="2021-01")


# --------------------------------------------------------------------------- catalogue


def test_project_catalogue_is_valid():
    cat = load_catalogue(CONFIG_DIR / "rules.yml")
    assert len(cat.rules) == 49
    assert set(cat.dimensions) == {"completeness", "validity", "uniqueness", "consistency", "conformity"}
    booleans = next(r for r in cat.rules if r.id == "CONF_BOOLEANS")
    assert len(booleans.columns) == 13


def test_unknown_rule_type_raises(tmp_path):
    text = CATALOGUE_YAML.replace("type: not_null, column: id}", "type: not_empty, column: id}")
    with pytest.raises(CatalogueError, match="unknown rule type 'not_empty'"):
        load_catalogue(_write(tmp_path, text), known_columns=set(COLUMNS))


def test_unknown_column_raises(tmp_path):
    text = CATALOGUE_YAML.replace("column: zipcode}", "column: zip_code}")
    with pytest.raises(CatalogueError, match="unknown column"):
        load_catalogue(_write(tmp_path, text), known_columns=set(COLUMNS))


def test_unknown_column_in_multi_column_rule_raises(tmp_path):
    text = CATALOGUE_YAML.replace("columns: [amenity, bump]", "columns: [amenity, bumps]")
    with pytest.raises(CatalogueError, match="bumps"):
        load_catalogue(_write(tmp_path, text), known_columns=set(COLUMNS))


def test_weights_not_summing_to_one_raise(tmp_path):
    text = CATALOGUE_YAML.replace("completeness: {weight: 0.30}", "completeness: {weight: 0.35}")
    with pytest.raises(CatalogueError, match="sum to"):
        load_catalogue(_write(tmp_path, text), known_columns=set(COLUMNS))


# --------------------------------------------------------------------------- evaluation


def test_total_rows(df):
    assert df.count() == TOTAL


def test_result_schema(results):
    assert results.schema == RESULT_SCHEMA
    assert {r["batch_id"] for r in results.collect()} == {"2021-01"}


def test_exact_counts_per_rule(results):
    got = {r["rule_id"]: (r["evaluated_count"], r["failed_count"]) for r in results.collect()}
    assert got == EXPECTED


def test_conformity_rate(results):
    for r in results.collect():
        evaluated, failed = EXPECTED[r["rule_id"]]
        expected = 1.0 if evaluated == 0 else 1 - failed / evaluated
        assert r["conformity_rate"] == pytest.approx(expected), r["rule_id"]
    country = next(r for r in results.collect() if r["rule_id"] == "VAL_COUNTRY")
    assert country["conformity_rate"] == 1.0


def test_two_aggregations_per_batch(df, catalogue, monkeypatch):
    """Row-level rules share one wide aggregation; uniqueness rules share a second one."""
    cls = type(df)
    calls = []
    original = cls.agg

    def counting_agg(self, *exprs):
        calls.append(len(exprs))
        return original(self, *exprs)

    monkeypatch.setattr(cls, "agg", counting_agg)
    evaluate(df, catalogue, batch_id="b")
    assert len(calls) == 2


# --------------------------------------------------------------------------- scores


def test_scores(results, catalogue):
    scores = compute_scores(results, catalogue)
    sev = {"critical": 3, "major": 2, "minor": 1}

    # Uniqueness by hand: UNIQ_ID critical 1-3/20, UNIQ_ROW major 1-2/22.
    assert scores["dimensions"]["uniqueness"] == pytest.approx(
        (3 * (1 - 3 / 20) + 2 * (1 - 2 / 22)) / 5
    )

    expected_dims = {}
    for rule in catalogue.rules:
        evaluated, failed = EXPECTED[rule.id]
        rate = 1.0 if evaluated == 0 else 1 - failed / evaluated
        num, den = expected_dims.get(rule.dimension, (0.0, 0.0))
        expected_dims[rule.dimension] = (num + sev[rule.severity] * rate, den + sev[rule.severity])
    for dim, (num, den) in expected_dims.items():
        assert scores["dimensions"][dim] == pytest.approx(num / den), dim

    expected_global = sum(
        catalogue.dimensions[d] * scores["dimensions"][d] for d in catalogue.dimensions
    )
    assert scores["global_score"] == pytest.approx(expected_global)
    assert 0.0 < scores["global_score"] < 1.0
    assert scores["batch_id"] == "2021-01"


def test_scores_reject_several_batches(df, catalogue, results):
    other = evaluate(df, catalogue, batch_id="2021-02")
    with pytest.raises(ValueError, match="one batch"):
        compute_scores(results.unionByName(other), catalogue)


# --------------------------------------------------------------------------- CLI (rules.run)


def test_batch_id():
    assert batch_id_for(2022, 6) == "2022-06"
    assert batch_id_for(None, None) == "all"


def test_run_rules_writes_outputs(df, catalogue, tmp_path):
    import csv
    import json

    document = run_rules(df, catalogue, "2021-01", tmp_path)

    with open(tmp_path / "rule_results.csv", encoding="utf-8") as f:
        written = {r["rule_id"]: (int(r["evaluated_count"]), int(r["failed_count"]))
                   for r in csv.DictReader(f)}
    assert written == EXPECTED

    scores = json.loads((tmp_path / "scores.json").read_text(encoding="utf-8"))
    assert scores["batch_id"] == "2021-01"
    assert set(scores["dimensions"]) == set(catalogue.dimensions)
    assert scores["global_score"] == pytest.approx(document["global_score"])
    assert scores["rules_failing"] == sum(1 for _, f in EXPECTED.values() if f > 0)
    assert "evaluation_seconds" in scores and "rule_results" not in scores

    summary = format_summary(document, catalogue)
    assert "Global score" in summary
    failures_section = summary[summary.index("Rules with failures"):summary.index("Low coverage")]
    assert "VAL_COUNTRY" not in failures_section  # no failures -> not listed there
    # Sorted by failures: UNIQ_ID (3) comes before every rule with 1 failure.
    assert summary.index("UNIQ_ID") < summary.index("CONF_LAT")


# --------------------------------------------------------------------------- coverage, records


def test_project_catalogue_measures_sparse_columns():
    cat = load_catalogue(CONFIG_DIR / "rules.yml")
    not_null = {r.columns[0]: r for r in cat.rules if r.type == "not_null"}
    for column in ("end_lat", "end_lng", "precipitation_in", "wind_chill_f"):
        assert not_null[column].dimension == "completeness"
        assert not_null[column].severity == "minor"


def test_coverage(results):
    rows = {r["rule_id"]: r for r in results.collect()}
    for rule_id, (evaluated, _) in EXPECTED.items():
        assert rows[rule_id]["batch_row_count"] == TOTAL
        cells = 2 * TOTAL if rule_id == "CONF_BOOLEANS" else TOTAL  # cell level over 2 columns
        assert rows[rule_id]["coverage"] == pytest.approx(evaluated / cells), rule_id
    assert rows["COMP_ID"]["coverage"] == 1.0
    assert rows["VAL_LAT"]["coverage"] == pytest.approx(20 / 22)
    # conformity 1.0 judged on nothing: exactly the case coverage exists to expose
    assert rows["VAL_COUNTRY"]["conformity_rate"] == 1.0
    assert rows["VAL_COUNTRY"]["coverage"] == 0.0
    assert all(0.0 <= r["coverage"] <= 1.0 for r in rows.values())


def test_coverage_of_empty_batch():
    assert coverage(0, 0) == 0.0
    assert coverage(5, 10, cells_per_row=2) == 0.25


def test_records_affected(df, catalogue):
    evaluation = evaluate_batch(df, catalogue, batch_id="2021-01")
    assert evaluation.batch_row_count == TOTAL
    assert evaluation.records_affected == EXPECTED_AFFECTED
    assert evaluation.records_affected_lower_bound == ("uniqueness",)

    # Not a sum of rule failures: the record breaking two completeness rules counts once.
    completeness_failures = sum(
        f for rid, (_, f) in EXPECTED.items() if rid.startswith("COMP_")
    )
    assert completeness_failures == 5
    assert evaluation.records_affected["completeness"] == 4


def test_records_affected_do_not_change_scores(results, catalogue):
    """Scores stay severity-weighted means of conformity rates, not record-level rates."""
    scores = compute_scores(results, catalogue)
    # COMP_ID critical 2/22, COMP_START_TIME critical 1/22, COMP_ZIPCODE minor 2/22
    completeness = (3 * (1 - 2 / 22) + 3 * (1 - 1 / 22) + 1 * (1 - 2 / 22)) / 7
    assert scores["dimensions"]["completeness"] == pytest.approx(completeness)
    assert scores["dimensions"]["completeness"] != pytest.approx(1 - 4 / 22)


def test_run_rules_reports_coverage_and_records(df, catalogue, tmp_path):
    import json

    document = run_rules(df, catalogue, "2021-01", tmp_path)
    scores = json.loads((tmp_path / "scores.json").read_text(encoding="utf-8"))
    assert scores["batch_row_count"] == TOTAL
    assert scores["records_affected"] == EXPECTED_AFFECTED
    assert scores["records_affected_lower_bound"] == ["uniqueness"]
    assert scores["rules_low_coverage"] == ["VAL_COUNTRY"]

    summary = format_summary(document, catalogue)
    low_section = summary[summary.index("Low coverage"):]
    assert "VAL_COUNTRY" in low_section  # flagged although it has no failure
    assert "<- low coverage" in low_section
    assert ">=3" in summary  # uniqueness records_affected shown as a lower bound
