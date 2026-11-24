"""Attribute each batch's global_score change to individual rules.

    python -m export.explain        # exports/rule_results.csv -> exports/score_contributions.csv

The global score is linear in the conformity rates (rules.engine.score_rates):

    global = Σ_d W_d × Σ_{r in d} w_r × rate_r / S_d        S_d = Σ_{r in d} w_r

so it splits exactly into one term per rule,

    contribution_r = W_d × w_r × rate_r / S_d

and the change between two batches is the sum of the per-rule changes. Nothing is
approximated: no interaction term, no ordering effect (unlike a Shapley split of a non-linear
score). S_d runs over EVERY catalogue rule of the dimension, including rules with nothing to
evaluate (conformity 1.0 by convention), because the engine divides by that same sum.

Consecutive = the previous batch in chronological order. Batches are calendar months without
gaps on this dataset; a batch id that is not YYYY-MM (e.g. an undated partition) has no
meaningful predecessor and is left out of the attribution.

Pure Python on the exported CSV: the attribution needs 49 rates per batch, not Spark.
"""
from __future__ import annotations

import argparse
import csv
import logging
import re
from collections import defaultdict
from pathlib import Path

from common.config import CONFIG_DIR, path_from_settings
from export.tables import SCORE_CONTRIBUTIONS, write_table
from rules.engine import Catalogue, load_catalogue

log = logging.getLogger("export.explain")

MONTH = re.compile(r"^\d{4}-\d{2}$")
# Below this, the batch-to-batch change is float noise: a share of it would be meaningless.
NO_CHANGE = 1e-12


def rule_weights(catalogue: Catalogue) -> dict[str, float]:
    """W_d × w_r / S_d per rule: the factor turning a conformity rate into a score contribution."""
    sums: dict[str, float] = defaultdict(float)
    for r in catalogue.rules:
        sums[r.dimension] += catalogue.severity_weights[r.severity]
    return {
        r.id: catalogue.dimensions[r.dimension] * catalogue.severity_weights[r.severity] / sums[r.dimension]
        for r in catalogue.rules
    }


def read_rates(path: Path) -> dict[str, dict[str, float]]:
    """batch_id -> rule_id -> conformity_rate, from rule_results.csv."""
    rates: dict[str, dict[str, float]] = defaultdict(dict)
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            rates[r["batch_id"]][r["rule_id"]] = float(r["conformity_rate"])
    return dict(rates)


def attribute(rates: dict[str, dict[str, float]], catalogue: Catalogue) -> list[dict]:
    """One row per (batch, rule) for every batch with a predecessor, ranked by |contribution_delta|."""
    factor = rule_weights(catalogue)
    expected = {r.id for r in catalogue.rules}
    months = sorted(b for b in rates if MONTH.match(b))
    skipped = sorted(set(rates) - set(months))
    if skipped:
        log.warning("No predecessor for non-monthly batch id(s) %s: left out", skipped)
    for b in months:
        # A missing rule would change S_d for that batch only: the score would no longer be the
        # one the formula decomposes. Refuse rather than attribute the wrong quantity.
        if set(rates[b]) != expected:
            raise ValueError(f"Batch {b}: rules {sorted(expected ^ set(rates[b]))} missing or unknown")

    rows = []
    for prev, cur in zip(months, months[1:]):
        batch = []
        for rule in catalogue.rules:
            p, c = rates[prev][rule.id], rates[cur][rule.id]
            batch.append({
                "batch_id": cur, "rule_id": rule.id, "dimension": rule.dimension,
                "column": ";".join(rule.columns), "severity": rule.severity,
                "conformity_rate_prev": p, "conformity_rate": c, "delta_conformity": c - p,
                # difference of the two contributions, not factor × delta: the sum then matches
                # the difference of the two scores term by term
                "contribution_delta": factor[rule.id] * c - factor[rule.id] * p,
            })
        total = sum(r["contribution_delta"] for r in batch)
        for r in batch:
            r["share_of_change"] = r["contribution_delta"] / total if abs(total) > NO_CHANGE else None
        batch.sort(key=lambda r: -abs(r["contribution_delta"]))  # stable: catalogue order on ties
        rows += batch
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--rules", default=str(CONFIG_DIR / "rules.yml"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    exports = path_from_settings("exports_dir")
    catalogue = load_catalogue(args.rules)
    rates = read_rates(exports / "rule_results.csv")
    log.info("Attributing score changes over %d batches, %d rules", len(rates), len(catalogue.rules))
    rows = attribute(rates, catalogue)
    write_table(exports / "score_contributions.csv", SCORE_CONTRIBUTIONS, rows)
    log.info("Wrote %s (%d rows)", exports / "score_contributions.csv", len(rows))


if __name__ == "__main__":
    main()
