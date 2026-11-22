"""DuckDB backend of the rule engine (experiment B: Spark vs DuckDB).

Generates SQL for the same config/rules.yml catalogue and returns the same per-rule
(evaluated_count, failed_count) as rules.engine, so the two backends can be compared on equal
terms. The evaluation scope is identical (see rules.engine): only not_null looks at absence;
range skips unreadable values; expression rules skip rows where the expression is NULL.

Spark SQL in `expression` rules is translated, not rewritten by hand:
  * CAST(x AS t)      -> TRY_CAST(x AS t)   Spark with ANSI off returns NULL on a bad cast;
                                            DuckDB's CAST raises, TRY_CAST returns NULL.
  * UNIX_TIMESTAMP(x) -> floor(epoch(x))    whole seconds, as Spark's unix_timestamp.
"""
from __future__ import annotations

import re

from rules.engine import UNIQUENESS_TYPES, Catalogue, Rule

PARTITION_COLUMNS = ("start_year", "start_month")
SQL_TYPES = {"int": "INTEGER", "bigint": "BIGINT", "double": "DOUBLE",
             "timestamp": "TIMESTAMP", "date": "DATE", "boolean": "BOOLEAN"}


def _q(column: str) -> str:
    return '"' + column.replace('"', '""') + '"'


def _lit(value) -> str:
    if isinstance(value, (int, float)):
        return repr(float(value))
    return "'" + str(value).replace("'", "''") + "'"


def _present(c: str) -> str:
    return f"({_q(c)} IS NOT NULL AND trim({_q(c)}) <> '')"


def _call_end(sql: str, open_paren: int) -> int:
    """Index of the parenthesis closing the one at `open_paren` (string literals respected)."""
    depth, i, in_str = 0, open_paren, False
    while i < len(sql):
        ch = sql[i]
        if ch == "'":
            in_str = not in_str
        elif not in_str and ch == "(":
            depth += 1
        elif not in_str and ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise ValueError(f"Unbalanced parentheses in {sql!r}")


def translate_expression(spark_sql: str) -> str:
    """Spark SQL boolean expression -> DuckDB SQL with the same NULL semantics."""
    sql = re.sub(r"(?<![A-Za-z_])CAST\s*\(", "TRY_CAST(", spark_sql, flags=re.IGNORECASE)
    pattern = re.compile(r"(?<![A-Za-z_])UNIX_TIMESTAMP\s*\(", re.IGNORECASE)
    while (m := pattern.search(sql)) is not None:
        open_paren = m.end() - 1
        close = _call_end(sql, open_paren)
        inner = sql[open_paren + 1:close]
        sql = f"{sql[:m.start()]}floor(epoch({inner})){sql[close + 1:]}"
    return sql


def _row_level(rule: Rule) -> list[tuple[str, str]]:
    """(evaluated, failed) SQL conditions, one pair per column (cell level, as in Spark)."""
    p = rule.params
    if rule.type == "expression":
        expr = f"({translate_expression(p['expression'])})"
        scope = f"({translate_expression(p['scope'])})" if p.get("scope") else "TRUE"
        return [(f"{scope} AND {expr} IS NOT NULL", f"{scope} AND NOT {expr}")]
    pairs = []
    for c in rule.columns:
        present, col = _present(c), _q(c)
        if rule.type == "not_null":
            pairs.append(("TRUE", f"NOT {present}"))
        elif rule.type == "in_set":
            values = ", ".join(_lit(v) for v in p["values"])
            pairs.append((present, f"{present} AND {col} NOT IN ({values})"))
        elif rule.type == "regex":
            pairs.append((present, f"{present} AND NOT regexp_full_match({col}, {_lit(p['pattern'])})"))
        elif rule.type == "castable":
            pairs.append((present, f"{present} AND TRY_CAST({col} AS {SQL_TYPES[p['cast_to']]}) IS NULL"))
        elif rule.type == "range":
            v = f"TRY_CAST({col} AS DOUBLE)"
            readable = f"{present} AND {v} IS NOT NULL"
            out = []
            if p["min"] is not None:
                out.append(f"{v} < {_lit(p['min'])}")
            if p["max"] is not None:
                out.append(f"{v} > {_lit(p['max'])}")
            pairs.append((readable, f"{readable} AND ({' OR '.join(out)})"))
        else:  # pragma: no cover - guarded by load_catalogue
            raise ValueError(f"{rule.id}: {rule.type} is not row-level")
    return pairs


def build_sql(catalogue: Catalogue, source: str, source_columns: list[str]) -> tuple[str, list]:
    """One SELECT evaluating every rule over `source`. Returns (sql, layout).

    Row-level rules and `unique` share one wide aggregation; `unique_row` needs an exact
    DISTINCT over all source columns (a CTE: DuckDB scans the source a second time).
    DISTINCT treats NULLs as equal, so this is the exact, null-safe version of the 64-bit row
    hash Spark uses.
    """
    exprs, layout = ["count(*) AS n_rows"], []
    distinct_rows = []
    for i, rule in enumerate(catalogue.rules):
        if rule.type == "unique":
            c = rule.columns[0]
            exprs += [f"count_if({_present(c)}) AS r{i}_e",
                      f"count(DISTINCT CASE WHEN {_present(c)} THEN {_q(c)} END) AS r{i}_d"]
            layout.append((rule.id, "unique", i))
        elif rule.type == "unique_row":
            cols = list(rule.columns) or [c for c in source_columns if c not in PARTITION_COLUMNS]
            distinct_rows.append((i, cols))
            layout.append((rule.id, "unique_row", i))
        else:
            pairs = _row_level(rule)
            for j, (evaluated, failed) in enumerate(pairs):
                exprs += [f"count_if(COALESCE({evaluated}, FALSE)) AS r{i}_{j}_e",
                          f"count_if(COALESCE({failed}, FALSE)) AS r{i}_{j}_f"]
            layout.append((rule.id, "row", i, len(pairs)))

    ctes = [f"src AS (SELECT * FROM {source})"]
    joins = []
    for i, cols in distinct_rows:
        ctes.append(f"d{i} AS (SELECT count(*) AS r{i}_d FROM (SELECT DISTINCT "
                    f"{', '.join(_q(c) for c in cols)} FROM src))")
        joins.append(f"d{i}")
    sql = (f"WITH {', '.join(ctes)}, agg AS (SELECT {', '.join(exprs)} FROM src) "
           f"SELECT * FROM agg{''.join(f' CROSS JOIN {j}' for j in joins)}")
    return sql, layout


def evaluate_duckdb(con, catalogue: Catalogue, source: str) -> tuple[int, dict[str, tuple[int, int]]]:
    """Evaluate the catalogue on a DuckDB relation expression, e.g. read_parquet('x/*.parquet').

    Returns (row_count, {rule_id: (evaluated_count, failed_count)}), the same counts as
    rules.engine.evaluate_batch.
    """
    columns = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()]
    sql, layout = build_sql(catalogue, source, columns)
    cur = con.execute(sql)
    names = [d[0] for d in cur.description]
    row = dict(zip(names, cur.fetchone()))

    n = row["n_rows"]
    counts = {}
    for entry in layout:
        rule_id, kind, i = entry[:3]
        if kind == "unique":
            counts[rule_id] = (row[f"r{i}_e"], row[f"r{i}_e"] - row[f"r{i}_d"])
        elif kind == "unique_row":
            counts[rule_id] = (n, n - row[f"r{i}_d"])
        else:
            k = entry[3]
            counts[rule_id] = (sum(row[f"r{i}_{j}_e"] for j in range(k)),
                               sum(row[f"r{i}_{j}_f"] for j in range(k)))
    assert set(counts) == {r.id for r in catalogue.rules}
    assert not [r for r in catalogue.rules if r.type in UNIQUENESS_TYPES and r.id not in counts]
    return n, counts


def parquet_source(path: str, hive: bool = True) -> str:
    """DuckDB relation over a Parquet directory tree (bronze root or one partition)."""
    return f"read_parquet({_lit(path.rstrip('/') + '/**/*.parquet')}, hive_partitioning = {str(hive).lower()})"
