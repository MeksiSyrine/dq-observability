"""Part 2 — generic data quality rule engine.

The rules live in `config/rules.yml`; this module only knows how to evaluate rule *types*.

Evaluation scope (justified in docs/02):
  * `not_null` is the only rule that looks at absence: it evaluates every row.
  * Every other column rule evaluates only the rows where the value is present (not null,
    not blank). Otherwise a single missing value would be counted as a failure by several
    dimensions at once and the global score would punish it several times.
  * `range` additionally skips values that are present but unreadable as a number: those are
    already counted by the `castable` conformity rules.
  * `expression` rules evaluate the rows matching their optional `scope`, and skip rows where
    the expression itself is NULL (typically an unreadable timestamp or number inside it), for
    the same reason as `range`.

Spark jobs per batch: one wide aggregation for every row-level rule, plus one aggregation for
the uniqueness rules (which need distinct counts). Never one scan per rule.
"""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from common.schema import load_contract
from profiling.profile import PARTITION_COLUMNS

log = logging.getLogger("rules")

RULE_TYPES = frozenset(
    {"not_null", "unique", "unique_row", "in_set", "range", "regex", "castable", "expression"}
)
# Rule types that act on one or more columns given by `column` / `columns`.
COLUMN_RULE_TYPES = frozenset({"not_null", "unique", "in_set", "range", "regex", "castable"})
CAST_TYPES = frozenset({"int", "bigint", "double", "timestamp", "date", "boolean"})

# Tolerance on the sum of the dimension weights (they are written as decimals in YAML).
WEIGHT_TOLERANCE = 1e-9

RESULT_SCHEMA = StructType(
    [
        StructField("batch_id", StringType(), False),
        StructField("rule_id", StringType(), False),
        StructField("dimension", StringType(), False),
        StructField("severity", StringType(), False),
        StructField("evaluated_count", LongType(), False),
        StructField("failed_count", LongType(), False),
        StructField("conformity_rate", DoubleType(), False),
    ]
)


class CatalogueError(ValueError):
    """The rule catalogue is invalid."""


@dataclass(frozen=True)
class Rule:
    id: str
    dimension: str
    severity: str
    type: str
    columns: tuple[str, ...] = ()
    params: dict = field(default_factory=dict, compare=False, hash=False)
    description: str | None = None


@dataclass(frozen=True)
class Catalogue:
    dimensions: dict[str, float]  # dimension -> weight in the global score
    severity_weights: dict[str, float]  # severity -> weight inside a dimension
    rules: tuple[Rule, ...]


# --------------------------------------------------------------------------- loading


def _require(raw: dict, key: str, rule_id: str):
    if key not in raw or raw[key] is None:
        raise CatalogueError(f"Rule {rule_id}: missing required key '{key}'")
    return raw[key]


def _parse_rule(raw: dict, dimensions: dict, severities: dict, known: set[str]) -> Rule:
    rule_id = raw.get("id")
    if not rule_id:
        raise CatalogueError(f"Rule without an id: {raw}")

    rtype = _require(raw, "type", rule_id)
    if rtype not in RULE_TYPES:
        raise CatalogueError(f"Rule {rule_id}: unknown rule type '{rtype}'")
    dimension = _require(raw, "dimension", rule_id)
    if dimension not in dimensions:
        raise CatalogueError(f"Rule {rule_id}: unknown dimension '{dimension}'")
    severity = _require(raw, "severity", rule_id)
    if severity not in severities:
        raise CatalogueError(f"Rule {rule_id}: unknown severity '{severity}'")

    columns: tuple[str, ...] = ()
    if "column" in raw and "columns" in raw:
        raise CatalogueError(f"Rule {rule_id}: give either 'column' or 'columns', not both")
    if "column" in raw:
        columns = (raw["column"],)
    elif "columns" in raw:
        columns = tuple(raw["columns"] or ())

    if rtype in COLUMN_RULE_TYPES and not columns:
        raise CatalogueError(f"Rule {rule_id}: type '{rtype}' needs 'column' or 'columns'")
    if rtype == "unique" and len(columns) != 1:
        raise CatalogueError(f"Rule {rule_id}: 'unique' takes one column; use 'unique_row'")
    if rtype == "expression" and columns:
        raise CatalogueError(f"Rule {rule_id}: 'expression' rules do not take columns")

    unknown = [c for c in columns if c not in known]
    if unknown:
        raise CatalogueError(f"Rule {rule_id}: unknown column(s) {unknown}")

    params: dict = {}
    if rtype == "in_set":
        values = _require(raw, "values", rule_id)
        if not isinstance(values, list) or not values:
            raise CatalogueError(f"Rule {rule_id}: 'values' must be a non-empty list")
        # The bronze layer is all strings: compare against the textual form.
        params["values"] = [str(v) for v in values]
    elif rtype == "range":
        lo, hi = raw.get("min"), raw.get("max")
        if lo is None and hi is None:
            raise CatalogueError(f"Rule {rule_id}: 'range' needs 'min' and/or 'max'")
        if lo is not None and hi is not None and float(lo) > float(hi):
            raise CatalogueError(f"Rule {rule_id}: min > max")
        params["min"] = None if lo is None else float(lo)
        params["max"] = None if hi is None else float(hi)
    elif rtype == "regex":
        params["pattern"] = str(_require(raw, "pattern", rule_id))
    elif rtype == "castable":
        cast_to = _require(raw, "cast_to", rule_id)
        if cast_to not in CAST_TYPES:
            raise CatalogueError(f"Rule {rule_id}: unsupported cast_to '{cast_to}'")
        params["cast_to"] = cast_to
    elif rtype == "expression":
        params["expression"] = str(_require(raw, "expression", rule_id))
        params["scope"] = raw.get("scope")

    return Rule(
        id=rule_id,
        dimension=dimension,
        severity=severity,
        type=rtype,
        columns=columns,
        params=params,
        description=raw.get("description"),
    )


def load_catalogue(path: str | Path, known_columns: set[str] | None = None) -> Catalogue:
    """Read and validate a rule catalogue.

    `known_columns` defaults to the column names of the data contract (config/schema.yml).
    Columns referenced inside `expression` rules are not parsed here; Spark rejects unknown
    ones when the rule is evaluated.

    Raises CatalogueError on an unknown rule type, an unknown column, dimension weights not
    summing to 1, or any other malformed entry.
    """
    with open(path, encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}

    dims_raw = raw.get("dimensions") or {}
    if not dims_raw:
        raise CatalogueError("The catalogue declares no dimensions")
    dimensions = {
        name: float(spec["weight"] if isinstance(spec, dict) else spec)
        for name, spec in dims_raw.items()
    }
    total_weight = sum(dimensions.values())
    if not math.isclose(total_weight, 1.0, abs_tol=WEIGHT_TOLERANCE):
        raise CatalogueError(f"Dimension weights sum to {total_weight}, expected 1")
    if any(w < 0 for w in dimensions.values()):
        raise CatalogueError("Dimension weights must be non-negative")

    severities = {k: float(v) for k, v in (raw.get("severity_weights") or {}).items()}
    if not severities or any(w <= 0 for w in severities.values()):
        raise CatalogueError("severity_weights must be declared and strictly positive")

    known = set(known_columns) if known_columns is not None else {c.name for c in load_contract()}
    rules = tuple(_parse_rule(r, dimensions, severities, known) for r in raw.get("rules") or [])

    ids = [r.id for r in rules]
    duplicated = sorted({i for i in ids if ids.count(i) > 1})
    if duplicated:
        raise CatalogueError(f"Duplicate rule ids: {duplicated}")

    # A weighted dimension with no rule would have no score, and the global score would be
    # silently computed on less than 100% of the weight.
    empty = [d for d in dimensions if not any(r.dimension == d for r in rules)]
    if empty:
        raise CatalogueError(f"Dimension(s) without any rule: {empty}")

    return Catalogue(dimensions=dimensions, severity_weights=severities, rules=rules)


# --------------------------------------------------------------------------- evaluation


def _is_present(col: str) -> Column:
    """A value is present when it is not null and not blank (same definition as profiling)."""
    return F.col(col).isNotNull() & (F.trim(F.col(col)) != "")


def _count(cond: Column) -> Column:
    # count() ignores NULL, so a NULL condition (unknown) is neither counted nor failed.
    return F.count(F.when(cond, 1))


def _row_level_conditions(rule: Rule) -> list[tuple[Column, Column]]:
    """(evaluated, failed) conditions of a row-level rule, one pair per column.

    Multi-column rules (e.g. the 13 boolean flags) are evaluated cell by cell: each column
    contributes its own evaluated/failed counts, summed afterwards.
    """
    p = rule.params
    if rule.type == "expression":
        expr = F.expr(p["expression"])
        scope = F.expr(p["scope"]) if p.get("scope") else F.lit(True)
        return [(scope & expr.isNotNull(), scope & ~expr)]

    pairs = []
    for c in rule.columns:
        present = _is_present(c)
        if rule.type == "not_null":
            pairs.append((F.lit(True), ~present))
        elif rule.type == "in_set":
            pairs.append((present, present & ~F.col(c).isin(p["values"])))
        elif rule.type == "regex":
            # rlike is a partial match; anchor it so the catalogue pattern is a full match.
            full = f"^(?:{p['pattern']})$"
            pairs.append((present, present & ~F.col(c).rlike(full)))
        elif rule.type == "castable":
            pairs.append((present, present & F.col(c).cast(p["cast_to"]).isNull()))
        elif rule.type == "range":
            value = F.col(c).cast("double")
            readable = present & value.isNotNull()
            out = F.lit(False)
            if p["min"] is not None:
                out = out | (value < F.lit(p["min"]))
            if p["max"] is not None:
                out = out | (value > F.lit(p["max"]))
            pairs.append((readable, readable & out))
        else:  # pragma: no cover - guarded by load_catalogue
            raise CatalogueError(f"Rule {rule.id}: '{rule.type}' is not a row-level rule")
    return pairs


def _evaluate_row_level(df: DataFrame, rules: list[Rule]) -> dict[str, tuple[int, int]]:
    """Every row-level rule in a single wide aggregation (one Spark job)."""
    if not rules:
        return {}
    exprs = []
    for i, rule in enumerate(rules):
        for j, (evaluated, failed) in enumerate(_row_level_conditions(rule)):
            exprs += [_count(evaluated).alias(f"{i}|{j}|e"), _count(failed).alias(f"{i}|{j}|f")]
    row = df.agg(*exprs).first().asDict()

    counts = {}
    for i, rule in enumerate(rules):
        n = len(rule.columns) if rule.type != "expression" else 1
        counts[rule.id] = (
            sum(row[f"{i}|{j}|e"] for j in range(n)),
            sum(row[f"{i}|{j}|f"] for j in range(n)),
        )
    return counts


def _row_hash_columns(df: DataFrame, rule: Rule) -> list[str]:
    if rule.columns:
        return list(rule.columns)
    return [c for c in df.columns if c not in PARTITION_COLUMNS]


def _evaluate_uniqueness(df: DataFrame, rules: list[Rule]) -> dict[str, tuple[int, int]]:
    """Every `unique` / `unique_row` rule in one aggregation (distinct counts need a shuffle).

    failed_count is the number of surplus copies (evaluated - distinct), the same definition
    as `duplicate_ids` / `duplicate_rows` in the profiling, so the two parts agree.
    Full rows are compared through a 64-bit hash, as in profiling.profile_duplicates.
    """
    if not rules:
        return {}
    exprs = []
    for i, rule in enumerate(rules):
        if rule.type == "unique":
            c = rule.columns[0]
            present = _is_present(c)
            exprs += [
                _count(present).alias(f"{i}|e"),
                # countDistinct ignores NULL, so absent values are excluded from the distinct count.
                F.countDistinct(F.when(present, F.col(c))).alias(f"{i}|d"),
            ]
        else:
            row_hash = F.xxhash64(*[F.col(c) for c in _row_hash_columns(df, rule)])
            exprs += [F.count(F.lit(1)).alias(f"{i}|e"), F.countDistinct(row_hash).alias(f"{i}|d")]
    row = df.agg(*exprs).first().asDict()
    return {
        rule.id: (row[f"{i}|e"], row[f"{i}|e"] - row[f"{i}|d"]) for i, rule in enumerate(rules)
    }


def conformity_rate(evaluated: int, failed: int) -> float:
    """1 - failed/evaluated; a rule with nothing to evaluate has nothing wrong: 1.0."""
    return 1.0 if evaluated == 0 else 1.0 - failed / evaluated


def evaluate(df: DataFrame, catalogue: Catalogue, batch_id: str) -> DataFrame:
    """Evaluate every rule of the catalogue on one batch.

    Returns a small Spark DataFrame, one row per rule, with RESULT_SCHEMA columns.
    """
    row_rules = [r for r in catalogue.rules if r.type not in ("unique", "unique_row")]
    uniq_rules = [r for r in catalogue.rules if r.type in ("unique", "unique_row")]

    log.info("Batch %s: %d row-level rules in one aggregation", batch_id, len(row_rules))
    counts = _evaluate_row_level(df, row_rules)
    log.info("Batch %s: %d uniqueness rules", batch_id, len(uniq_rules))
    counts.update(_evaluate_uniqueness(df, uniq_rules))

    rows = []
    for rule in catalogue.rules:  # keep catalogue order
        evaluated, failed = counts[rule.id]
        rows.append(
            (
                str(batch_id),
                rule.id,
                rule.dimension,
                rule.severity,
                int(evaluated),
                int(failed),
                float(conformity_rate(evaluated, failed)),
            )
        )
    return df.sparkSession.createDataFrame(rows, RESULT_SCHEMA)


# --------------------------------------------------------------------------- scoring


def compute_scores(results: DataFrame, catalogue: Catalogue) -> dict:
    """Per-dimension scores and the global score of one batch.

        score_dimension = Σ severity_weight(r) × conformity_rate(r) / Σ severity_weight(r)
                          over the rules r of the dimension
        score_global    = Σ weight(d) × score_dimension(d)   over the dimensions d

    Scores are in [0, 1]. Returns {"batch_id", "dimensions": {dim: score}, "global_score"}.
    """
    rows = results.select("batch_id", "rule_id", "severity", "conformity_rate").collect()
    batches = {r["batch_id"] for r in rows}
    if len(batches) > 1:
        raise ValueError(f"compute_scores expects one batch, got {sorted(batches)}")

    by_id = {r.id: r for r in catalogue.rules}
    weighted: dict[str, float] = {d: 0.0 for d in catalogue.dimensions}
    weights: dict[str, float] = {d: 0.0 for d in catalogue.dimensions}
    for r in rows:
        rule = by_id.get(r["rule_id"])
        if rule is None:
            raise ValueError(f"Result for rule {r['rule_id']} which is not in the catalogue")
        w = catalogue.severity_weights[rule.severity]
        weighted[rule.dimension] += w * r["conformity_rate"]
        weights[rule.dimension] += w

    missing = [d for d, w in weights.items() if w == 0]
    if missing:
        raise ValueError(f"No result for dimension(s) {missing}")

    dimensions = {d: weighted[d] / weights[d] for d in catalogue.dimensions}
    global_score = sum(catalogue.dimensions[d] * s for d, s in dimensions.items())
    return {
        "batch_id": next(iter(batches)) if batches else None,
        "dimensions": dimensions,
        "global_score": global_score,
    }
