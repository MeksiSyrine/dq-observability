"""Part 3 — fault and drift injection: the ground truth of the experiments.

Takes a clean bronze batch and returns a corrupted copy plus an exact log of what changed:
one row per fault with the `id` of every row it touched. Experiment D compares those ids with
what each rule flags to compute precision and recall per rule.

Usage:
    python -m injection.inject                    # every batch named in config/injection.yml
    python -m injection.inject --batch 2022-06    # one of them

Outputs:
    data/injected/<batch_id>/start_year=Y/start_month=M/part-00000.parquet
        laid out like bronze, so the unchanged pipeline can run on it:
        python -m pipeline.run_batches --input data/injected/<batch_id> --exports <dir>
    results/injection/<batch_id>.csv
        one row per fault: batch_id, fault_id, fault_type, column, target_rule_ids,
        rows_affected, params, seed
    results/injection/row_faults.csv
        one line per (affected row, target rule), all batches: batch_id, fault_id,
        fault_type, target_rule_id, row_id. This is what experiment D joins with the rows
        each rule flags to compute precision and recall per rule.

Why pandas and not Spark: injection works on one month (at most ~130k rows) and must be exact
and reproducible row by row. A seeded NumPy generator over rows sorted by `id` gives the same
selection whatever the Parquet file or Spark partition layout; Spark's sample() and rand() do
not guarantee that across partitionings. The measured pipeline itself stays in Spark.

Guarantees, each checked by tests/test_injection.py:
  * the source is never modified, and nothing is written under the bronze directory;
  * the corrupted batch differs from the source in exactly the logged rows;
  * faults of one batch touch disjoint rows, so every new rule failure has one cause;
  * rule faults (RULE_FAULTS) only touch rows that pass every row-level rule, and only where
    they create a new defect (out_of_range picks values in range, null_out present values...).
    So even on a real, not-clean batch, each target rule's failed_count rises by exactly
    rows_affected and no other rule moves;
  * detector faults act on any row: drop_fraction lowers every failed_count with the volume
    (defect rates are kept in expectation), and shift_distribution may move range or
    expression rules on its column (e.g. CONS_WIND_CHILL) as a side effect of the drift;
  * the same config and seed give byte-identical output.
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import re
import shutil
import zlib
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from pyspark.sql import SparkSession

from common.config import CONFIG_DIR, path_from_settings
from common.schema import load_contract
from common.spark import get_spark
from export import tables
from pipeline.run_batches import HIVE_NULL, PARTITION_COLUMNS, Batch, list_batches, read_batch
from rules.engine import Catalogue, Rule, failing_row_ids, load_catalogue

log = logging.getLogger("injection")

ID_COLUMN = "id"
# Summary: one row per fault. The affected ids are in ROW_FAULTS_FILE, joined on fault_id: a
# single semicolon-joined cell reached 1.3 MB for a 148k-row drift, beyond Python csv's default
# field limit (131072) and Excel's cell limit (32767).
LOG_COLUMNS = ["batch_id", "fault_id", "fault_type", "column", "target_rule_ids", "rows_affected",
               "params", "seed"]
# Long format: one line per (affected row, target rule). Faults with no target rule
# (drop_fraction, shift_distribution) have one line per row with an empty target_rule_id.
ROW_FAULTS_FILE = "row_faults.csv"
ROW_FAULTS = {"batch_id": "text", "fault_id": "text", "fault_type": "text",
              "target_rule_id": "text", "row_id": "text"}
LIST_SEPARATOR = ";"

FAULT_TYPES = frozenset({
    "null_out", "duplicate_rows", "swap_coordinates", "break_order",
    "out_of_range", "corrupt_format", "drop_fraction", "shift_distribution",
    "drop_column", "add_column", "retype_column",
})
# Faults that change the batch's schema, aimed at the schema_drift detector. They act on a
# whole column, hence on every row: each must be the ONLY fault of its batch, or the "one
# fault per row" guarantee of the ground truth would break.
SCHEMA_FAULTS = frozenset({"drop_column", "add_column", "retype_column"})
# Spark's string -> boolean cast accepts these (case-insensitive); anything else is unreadable.
_SPARK_BOOLEANS = frozenset({"t", "true", "y", "yes", "1", "f", "false", "n", "no", "0"})
_INTEGER = re.compile(r"^\s*[+-]?\d+\s*$")
# Faults that rewrite a value of `column`: never allowed on the id, which identifies the rows.
COLUMN_FAULTS = frozenset({"null_out", "out_of_range", "corrupt_format", "shift_distribution"})
# Faults meant to be caught by a quality rule. They only touch rows that pass every row-level
# rule, so they neither copy nor mask pre-existing defects. drop_fraction and
# shift_distribution are caught by detectors and act on any row.
RULE_FAULTS = frozenset({
    "null_out", "duplicate_rows", "swap_coordinates", "break_order", "out_of_range", "corrupt_format",
})

_NUMBER = re.compile(r"^\s*[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?\s*$")


class InjectionError(ValueError):
    """Invalid injection config, or a fault that cannot be applied as requested."""


@dataclass(frozen=True)
class Fault:
    type: str
    batch: str
    rate: float
    columns: tuple[str, ...]
    target_rule_ids: tuple[str, ...]
    params: dict = field(default_factory=dict, compare=False, hash=False)


@dataclass(frozen=True)
class InjectionConfig:
    seed: int
    faults: tuple[Fault, ...]

    def batches(self) -> list[str]:
        return sorted({f.batch for f in self.faults})


# --------------------------------------------------------------------------- config


def _rules(catalogue: Catalogue, types: set[str], columns: tuple[str, ...] | None = None) -> list[Rule]:
    return [
        r for r in catalogue.rules
        if r.type in types and (columns is None or set(r.columns) & set(columns))
    ]


def _references(expression: str, column: str) -> bool:
    return re.search(rf"\b{re.escape(column)}\b", expression) is not None


def _default_targets(ftype: str, columns: tuple[str, ...], catalogue: Catalogue) -> list[Rule]:
    """Rules a fault is designed to trip, derived from the catalogue."""
    if ftype == "null_out":
        return _rules(catalogue, {"not_null"}, columns)
    if ftype == "duplicate_rows":
        return _rules(catalogue, {"unique", "unique_row"})
    if ftype in ("swap_coordinates", "out_of_range"):
        return _rules(catalogue, {"range"}, columns)
    if ftype == "break_order":
        start, end = columns
        return [r for r in _rules(catalogue, {"expression"})
                if _references(r.params["expression"], start)
                and _references(r.params["expression"], end)]
    if ftype == "corrupt_format":
        return _rules(catalogue, {"castable", "regex"}, columns)
    if ftype == "drop_column":
        # a dropped column is, for the rules, a column missing on every row
        return _rules(catalogue, {"not_null"}, columns)
    if ftype == "retype_column":
        return _rules(catalogue, {"castable"}, columns)
    # drop_fraction, shift_distribution, add_column: caught by detectors, not by rules
    return []


def _casts(value: str, ctype: str) -> bool:
    """Would Spark (ANSI off) cast this string to `ctype` without returning NULL?"""
    if ctype == "double":
        return bool(_NUMBER.match(value))
    if ctype == "int":
        return bool(_INTEGER.match(value))
    if ctype == "timestamp":
        return not pd.isna(_as_timestamp(pd.Series([value])).iloc[0])
    if ctype == "boolean":
        return value.strip().lower() in _SPARK_BOOLEANS
    return True  # string


def _parse_fault(raw: dict, catalogue: Catalogue, known: set[str]) -> Fault:
    ftype = raw.get("type")
    if ftype not in FAULT_TYPES:
        raise InjectionError(f"Unknown fault type {ftype!r}")
    batch = str(raw.get("batch", ""))
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", batch):
        raise InjectionError(f"{ftype}: 'batch' must be YYYY-MM, got {batch!r}")
    rate = raw.get("rate")
    if not isinstance(rate, (int, float)) or not 0 < rate <= 1:
        raise InjectionError(f"{ftype} on {batch}: 'rate' must be in (0, 1], got {rate!r}")

    params = {k: v for k, v in raw.items() if k not in ("type", "batch", "rate", "target_rule_ids")}
    if ftype in COLUMN_FAULTS or ftype in SCHEMA_FAULTS:
        if "column" not in params:
            raise InjectionError(f"{ftype} on {batch}: 'column' is required")
        columns = (params["column"],)
    elif ftype == "swap_coordinates":
        columns = (params.setdefault("lat_column", "start_lat"),
                   params.setdefault("lng_column", "start_lng"))
    elif ftype == "break_order":
        columns = (params.setdefault("start_column", "start_time"),
                   params.setdefault("end_column", "end_time"))
        params.setdefault("offset_minutes", 60)
        if not params["offset_minutes"] > 0:
            raise InjectionError("break_order: offset_minutes must be > 0")
    else:
        columns = ()

    if ftype == "add_column":
        # the point is a column the contract does NOT declare
        if columns[0] in known or columns[0] in PARTITION_COLUMNS:
            raise InjectionError(f"add_column on {batch}: {columns[0]!r} already exists; "
                                 "an added column must be outside the contract")
    else:
        unknown = [c for c in columns if c not in known]
        if unknown:
            raise InjectionError(f"{ftype} on {batch}: unknown column(s) {unknown}")
    if ID_COLUMN in columns:
        raise InjectionError(f"{ftype}: the '{ID_COLUMN}' column identifies rows in the "
                             "ground truth and cannot be corrupted")

    by_id = {r.id: r for r in catalogue.rules}
    if "target_rule_ids" in raw:
        missing = [r for r in raw["target_rule_ids"] if r not in by_id]
        if missing:
            raise InjectionError(f"{ftype} on {batch}: unknown target_rule_ids {missing}")
        targets = [by_id[r] for r in raw["target_rule_ids"]]
    else:
        targets = _default_targets(ftype, columns, catalogue)

    if ftype == "null_out":
        params.setdefault("blank", False)
    elif ftype == "duplicate_rows":
        params.setdefault("copies", 1)
        if not isinstance(params["copies"], int) or params["copies"] < 1:
            raise InjectionError("duplicate_rows: copies must be an integer >= 1")
    elif ftype == "out_of_range":
        params.setdefault("side", "high")
        params.setdefault("offset", 1.0)
        if params["side"] not in ("high", "low") or not params["offset"] > 0:
            raise InjectionError("out_of_range: side must be high|low and offset > 0")
        bound = "max" if params["side"] == "high" else "min"
        if not [r for r in targets if r.type == "range" and r.params.get(bound) is not None]:
            raise InjectionError(f"out_of_range on {columns[0]}: no range rule with a {bound} "
                                 "bound to push past")
    elif ftype == "corrupt_format":
        if "value" not in params:
            raise InjectionError("corrupt_format: 'value' is required")
        params["value"] = str(params["value"])
        if not targets:
            raise InjectionError(f"corrupt_format on {columns[0]}: no castable/regex rule")
        probe = pd.Series([params["value"]], dtype=object)
        still_ok = [r.id for r in targets if _passes(r, probe).iloc[0]]
        if still_ok:
            raise InjectionError(f"corrupt_format value {params['value']!r} passes {still_ok}")
    elif ftype == "shift_distribution":
        if not params.get("offset"):
            raise InjectionError("shift_distribution: a non-zero 'offset' is required")
    elif ftype in ("drop_column", "add_column"):
        # a column exists in a file or it does not: there is no partial drop or add
        if rate != 1:
            raise InjectionError(f"{ftype} on {batch}: rate must be 1.0, got {rate}")
        if ftype == "add_column":
            params["value"] = str(params.get("value", "added"))
    elif ftype == "retype_column":
        ctype = {c.name: c.type for c in load_contract()}.get(columns[0])
        if ctype in (None, "string"):
            raise InjectionError(f"retype_column on {columns[0]}: needs a typed contract column "
                                 f"(int, double, timestamp, boolean), got {ctype!r}")
        params["value"] = str(params.get("value", "unknown"))
        params["contract_type"] = ctype
        if _casts(params["value"], ctype):
            raise InjectionError(f"retype_column value {params['value']!r} casts to {ctype}: "
                                 "it would not change the column's type")

    return Fault(ftype, batch, float(rate), columns, tuple(r.id for r in targets), params)


def load_injection_config(
    path: str | Path, catalogue: Catalogue, known_columns: set[str] | None = None
) -> InjectionConfig:
    with open(path, encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}
    seed = raw.get("seed")
    if not isinstance(seed, int):
        raise InjectionError("'seed' must be an integer: a run has to be reproducible")
    known = set(known_columns) if known_columns is not None else {c.name for c in load_contract()}
    faults = tuple(_parse_fault(f, catalogue, known) for f in raw.get("faults") or [])
    if not faults:
        raise InjectionError("No fault declared")
    for batch in {f.batch for f in faults if f.type in SCHEMA_FAULTS}:
        in_batch = [f.type for f in faults if f.batch == batch]
        if len(in_batch) > 1:
            raise InjectionError(f"{batch}: a schema fault touches every row, so it must be the "
                                 f"only fault of its batch; found {in_batch}")
    return InjectionConfig(seed=seed, faults=faults)


# --------------------------------------------------------------------------- value checks
# pandas mirrors of the engine's checks, used to pick rows where a fault creates a NEW defect.


def _present(s: pd.Series) -> np.ndarray:
    return np.array([v is not None and str(v).strip() != "" for v in s], dtype=bool)


def _as_double(s: pd.Series) -> pd.Series:
    return pd.Series(
        [float(v) if isinstance(v, str) and _NUMBER.match(v) else np.nan for v in s],
        index=s.index, dtype=float,
    )


def _as_timestamp(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, errors="coerce", format="ISO8601")


def _passes(rule: Rule, s: pd.Series) -> pd.Series:
    """True where the value is present and satisfies `rule` (range, castable or regex)."""
    present = pd.Series(_present(s), index=s.index)
    if rule.type == "range":
        d = _as_double(s)
        ok = d.notna()
        if rule.params.get("min") is not None:
            ok &= d >= rule.params["min"]
        if rule.params.get("max") is not None:
            ok &= d <= rule.params["max"]
        return present & ok
    if rule.type == "castable":
        cast_to = rule.params["cast_to"]
        if cast_to in ("int", "bigint", "double"):
            return present & _as_double(s).notna()
        if cast_to in ("timestamp", "date"):
            return present & _as_timestamp(s).notna()
        raise InjectionError(f"No pandas check for castable to {cast_to} ({rule.id})")
    if rule.type == "regex":
        pattern = re.compile(rule.params["pattern"])
        return present & s.map(lambda v: isinstance(v, str) and pattern.fullmatch(v) is not None)
    raise InjectionError(f"No pandas check for rule type {rule.type} ({rule.id})")


def _passes_all(rules: list[Rule], s: pd.Series) -> np.ndarray:
    ok = np.ones(len(s), dtype=bool)
    for r in rules:
        ok &= _passes(r, s).to_numpy()
    return ok


def _fmt(x: float) -> str:
    return repr(round(float(x), 6))


# --------------------------------------------------------------------------- faults


def _eligible(
    fault: Fault, df: pd.DataFrame, catalogue: Catalogue, dirty_ids: set[str] | None
) -> np.ndarray:
    """Rows where this fault would create a new, detectable defect."""
    by_id = {r.id: r for r in catalogue.rules}
    targets = [by_id[r] for r in fault.target_rule_ids]
    n = len(df)
    t = fault.type

    if t in RULE_FAULTS:
        # Rule faults only touch rows that pass every row-level rule. On a dirty row they
        # disturb rules nobody targeted. Measured on 2022-06 without this: duplicating copied
        # existing defects (+243 COMP_END_LAT, +45 COMP_PRECIPITATION...), and break_order on a
        # row lasting > 30 days *removed* a CONS_DURATION failure (negative duration).
        clean = ~df[ID_COLUMN].isin(dirty_ids).to_numpy()
    else:
        clean = np.ones(n, dtype=bool)

    if t == "duplicate_rows":
        return clean
    if t == "drop_fraction":
        # Any row: a pure volume anomaly. Defect RATES stay unchanged in expectation, while
        # failed_count of every rule drops with the volume.
        return np.ones(n, dtype=bool)
    if t == "null_out":
        return clean & _present(df[fault.columns[0]])
    if t == "shift_distribution":
        return _as_double(df[fault.columns[0]]).notna().to_numpy()
    if t in ("out_of_range", "corrupt_format"):
        col = df[fault.columns[0]]
        return clean & _present(col) & _passes_all(targets, col)
    if t == "swap_coordinates":
        lat_col, lng_col = fault.columns
        lat, lng = df[lat_col], df[lng_col]
        lat_rules = [r for r in targets if lat_col in r.columns]
        lng_rules = [r for r in targets if lng_col in r.columns]
        readable = _as_double(lat).notna().to_numpy() & _as_double(lng).notna().to_numpy()
        differ = (_as_double(lat) != _as_double(lng)).to_numpy()
        # valid now, and each value invalid in the other column once swapped
        now_ok = _passes_all(lat_rules, lat) & _passes_all(lng_rules, lng)
        swapped_bad = np.ones(n, dtype=bool)
        if lat_rules:
            swapped_bad &= ~_passes_all(lat_rules, lng)
        if lng_rules:
            swapped_bad &= ~_passes_all(lng_rules, lat)
        return clean & readable & differ & now_ok & swapped_bad
    if t == "break_order":
        start, end = (_as_timestamp(df[c]) for c in fault.columns)
        return clean & (start.notna() & end.notna() & (end >= start)).to_numpy()
    if t in ("drop_column", "retype_column"):
        # the rows that have a value to lose or to retype: a row already missing the value is
        # not changed by either fault, so it is not part of the ground truth
        return _present(df[fault.columns[0]])
    if t == "add_column":
        return np.ones(n, dtype=bool)
    raise InjectionError(f"Unhandled fault type {t}")  # pragma: no cover


def _apply(fault: Fault, df: pd.DataFrame, rows: np.ndarray, catalogue: Catalogue) -> None:
    """Rewrite the selected rows in place (row-preserving faults only)."""
    if len(rows) == 0:
        return
    t, p = fault.type, fault.params
    if t == "null_out":
        df.loc[rows, fault.columns[0]] = "" if p["blank"] else None
    elif t == "swap_coordinates":
        lat, lng = fault.columns
        lat_values = df.loc[rows, lat].to_numpy(copy=True)
        df.loc[rows, lat] = df.loc[rows, lng].to_numpy()
        df.loc[rows, lng] = lat_values
    elif t == "break_order":
        start_col, end_col = fault.columns
        start = _as_timestamp(df.loc[rows, start_col])
        # np.timedelta64 with an explicit unit: pd.Timedelta(minutes=...) triggers a NumPy
        # deprecation warning with the pinned pandas/numpy pair.
        new_end = start - np.timedelta64(int(p["offset_minutes"]), "m")
        df.loc[rows, end_col] = new_end.dt.strftime("%Y-%m-%d %H:%M:%S").to_numpy()
    elif t == "out_of_range":
        by_id = {r.id: r for r in catalogue.rules}
        ranges = [by_id[r] for r in fault.target_rule_ids if by_id[r].type == "range"]
        if p["side"] == "high":
            value = max(r.params["max"] for r in ranges if r.params.get("max") is not None) + p["offset"]
        else:
            value = min(r.params["min"] for r in ranges if r.params.get("min") is not None) - p["offset"]
        df.loc[rows, fault.columns[0]] = _fmt(value)
    elif t == "corrupt_format":
        df.loc[rows, fault.columns[0]] = p["value"]
    elif t == "shift_distribution":
        col = fault.columns[0]
        shifted = _as_double(df.loc[rows, col]) + float(p["offset"])
        df.loc[rows, col] = [_fmt(v) for v in shifted]
    elif t == "retype_column":
        df.loc[rows, fault.columns[0]] = p["value"]
    # drop_column, add_column change the columns, not the rows: applied by inject() at the end


def _check_ids(df: pd.DataFrame) -> None:
    if ID_COLUMN not in df.columns:
        raise InjectionError(f"The batch has no '{ID_COLUMN}' column to identify rows")
    ids = df[ID_COLUMN]
    if not _present(ids).all():
        raise InjectionError("Some rows have no id: the ground truth could not identify them")
    if ids.duplicated().any():
        raise InjectionError("Duplicate ids in the source batch: the ground truth would be "
                             "ambiguous. Inject into a batch with unique ids.")


def inject(
    source: pd.DataFrame,
    faults: list[Fault],
    catalogue: Catalogue,
    seed: int,
    batch_id: str,
    dirty_ids: set[str] | None = None,
) -> tuple[pd.DataFrame, list[dict]]:
    """Apply `faults` (in order) to a copy of `source`. Returns (corrupted, ground-truth log).

    `dirty_ids`: ids of the source rows failing at least one row-level rule
    (rules.engine.failing_row_ids). Required by every rule fault, which only touches clean rows.
    """
    _check_ids(source)
    if dirty_ids is None and any(f.type in RULE_FAULTS for f in faults):
        raise InjectionError("rule faults need dirty_ids (rules.engine.failing_row_ids)")
    # Canonical order: selection must not depend on how the batch happened to be stored.
    df = source.sort_values(ID_COLUMN, kind="mergesort").reset_index(drop=True).copy()
    n_rows = len(df)

    # Seeded per batch: a batch's corruption does not depend on the other batches in the config.
    rng = np.random.default_rng([seed, zlib.crc32(batch_id.encode("utf-8"))])
    touched = np.zeros(n_rows, dtype=bool)
    dropped = np.zeros(n_rows, dtype=bool)
    duplicated: list[tuple[np.ndarray, int]] = []
    entries = []

    for k, fault in enumerate(faults, start=1):
        eligible = _eligible(fault, df, catalogue, dirty_ids)
        candidates = np.flatnonzero(eligible & ~touched)
        # rate is a share of the eligible values for faults acting on a column's values
        per_value = ("shift_distribution", "drop_column", "retype_column")
        base = int(eligible.sum()) if fault.type in per_value else n_rows
        wanted = int(round(fault.rate * base))
        if wanted > len(candidates):
            raise InjectionError(
                f"{fault.type} on {batch_id}: {wanted} rows requested, only {len(candidates)} "
                "eligible rows left (each row carries at most one fault)"
            )
        if wanted == 0:
            log.warning("%s on %s: rate %.4f selects no row", fault.type, batch_id, fault.rate)
        rows = np.sort(rng.choice(candidates, size=wanted, replace=False))
        touched[rows] = True

        if fault.type == "drop_fraction":
            dropped[rows] = True
        elif fault.type == "duplicate_rows":
            duplicated.append((rows, fault.params["copies"]))
        else:
            _apply(fault, df, rows, catalogue)

        entries.append({
            "batch_id": batch_id,
            "fault_id": f"{batch_id}-F{k:02d}",
            "fault_type": fault.type,
            "column": LIST_SEPARATOR.join(fault.columns),
            "target_rule_ids": LIST_SEPARATOR.join(fault.target_rule_ids),
            "rows_affected": int(wanted),
            "row_ids": tuple(sorted(df.loc[rows, ID_COLUMN])),  # in memory; on disk in ROW_FAULTS_FILE
            "params": json.dumps({"rate": fault.rate, **fault.params}, sort_keys=True),
            "seed": seed,
        })

    parts = [df[~dropped]]
    for rows, copies in duplicated:
        parts += [df.loc[rows]] * copies
    corrupted = pd.concat(parts, ignore_index=True)
    for fault in faults:
        if fault.type == "drop_column":
            corrupted = corrupted.drop(columns=[fault.columns[0]])
        elif fault.type == "add_column":
            corrupted[fault.columns[0]] = fault.params["value"]
    return corrupted, entries


# --------------------------------------------------------------------------- I/O


def read_source(batch: Batch) -> pd.DataFrame:
    """One bronze partition as an all-string pandas frame (partition columns excluded)."""
    table = pq.read_table(batch.path)
    non_string = [f.name for f in table.schema if not pa.types.is_string(f.type)]
    if non_string:
        raise InjectionError(f"Bronze columns must all be strings (docs/00): {non_string}")
    return table.to_pandas()


def _partition_dir(batch: Batch) -> str:
    y = HIVE_NULL if batch.year is None else batch.year
    m = HIVE_NULL if batch.month is None else batch.month
    return f"start_year={y}/start_month={m}"


def _inside(path: Path, root: Path) -> bool:
    path, root = path.resolve(), root.resolve()
    return path == root or root in path.parents


def write_injected(df: pd.DataFrame, batch: Batch, out_root: Path, bronze_root: Path) -> Path:
    """Write the corrupted batch under out_root/<batch_id>/, laid out like bronze."""
    target = out_root / batch.batch_id
    if _inside(target, bronze_root) or _inside(bronze_root, target):
        raise InjectionError(f"Refusing to write {target}: it overlaps the bronze layer {bronze_root}")
    if target.exists():
        shutil.rmtree(target)
    leaf = target / _partition_dir(batch)
    leaf.mkdir(parents=True)
    schema = pa.schema([(c, pa.string()) for c in df.columns])
    pq.write_table(pa.Table.from_pandas(df, schema=schema, preserve_index=False),
                   leaf / "part-00000.parquet")
    return target


def write_log(entries: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=LOG_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(entries)


def row_fault_lines(entries: list[dict]) -> list[dict]:
    """Long format of a batch's ground truth: one line per (row, target rule)."""
    lines = []
    for e in entries:
        targets = e["target_rule_ids"].split(LIST_SEPARATOR) if e["target_rule_ids"] else [""]
        for row_id in e["row_ids"]:
            for rule_id in targets:
                lines.append({"batch_id": e["batch_id"], "fault_id": e["fault_id"],
                              "fault_type": e["fault_type"], "target_rule_id": rule_id,
                              "row_id": row_id})
    return lines


def write_row_faults(entries: list[dict], batch_id: str, path: Path) -> None:
    """Replace this batch's lines in the shared long file, keeping the other batches'."""
    tables.replace_batch(path, ROW_FAULTS, batch_id, row_fault_lines(entries))


def run_injection(
    config: InjectionConfig,
    catalogue: Catalogue,
    bronze_root: Path,
    out_root: Path,
    log_dir: Path,
    only_batch: str | None = None,
    spark: SparkSession | None = None,
) -> dict[str, list[dict]]:
    """Inject every batch of the config. `spark` finds the clean rows for rule faults."""
    available = {b.batch_id: b for b in list_batches(bronze_root)}
    batch_ids = [only_batch] if only_batch else config.batches()
    results = {}
    for batch_id in batch_ids:
        faults = [f for f in config.faults if f.batch == batch_id]
        if not faults:
            raise InjectionError(f"No fault declared for batch {batch_id}")
        if batch_id not in available:
            raise InjectionError(f"Batch {batch_id} not found under {bronze_root}")
        batch = available[batch_id]
        source = read_source(batch)
        dirty_ids = None
        if any(f.type in RULE_FAULTS for f in faults):
            if spark is None:
                raise InjectionError("rule faults need a Spark session to find clean rows")
            # Same engine, same semantics as the pipeline: no pandas re-implementation of the
            # Spark SQL expression rules.
            dirty_ids = failing_row_ids(read_batch(spark, bronze_root, batch), catalogue, ID_COLUMN)
            log.info("%s: %s rows fail at least one rule, excluded from rule faults",
                     batch_id, f"{len(dirty_ids):,}")
        corrupted, entries = inject(source, faults, catalogue, config.seed, batch_id, dirty_ids)
        target = write_injected(corrupted, batch, out_root, bronze_root)
        write_log(entries, log_dir / f"{batch_id}.csv")
        write_row_faults(entries, batch_id, log_dir / ROW_FAULTS_FILE)
        log.info("%s: %s source rows -> %s corrupted rows, written to %s",
                 batch_id, f"{len(source):,}", f"{len(corrupted):,}", target)
        for e in entries:
            log.info("  %-18s %-28s %7s rows  -> %s", e["fault_type"], e["column"] or "-",
                     f"{e['rows_affected']:,}", e["target_rule_ids"] or "(detector only)")
        results[batch_id] = entries
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--config", type=Path, default=CONFIG_DIR / "injection.yml")
    parser.add_argument("--rules", type=Path, default=CONFIG_DIR / "rules.yml")
    parser.add_argument("--input", type=Path, default=path_from_settings("parquet_dir"))
    parser.add_argument("--output", type=Path, default=path_from_settings("injected_dir"))
    parser.add_argument("--log-dir", type=Path,
                        default=path_from_settings("results_dir") / "injection")
    parser.add_argument("--batch", help="only this batch (YYYY-MM)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    catalogue = load_catalogue(args.rules)
    config = load_injection_config(args.config, catalogue)
    selected = [args.batch] if args.batch else config.batches()
    needs_spark = any(f.type in RULE_FAULTS for f in config.faults if f.batch in selected)
    spark = get_spark("injection") if needs_spark else None
    run_injection(config, catalogue, args.input, args.output, args.log_dir, args.batch, spark)
    log.info("Ground truth in %s", args.log_dir)


if __name__ == "__main__":
    main()
