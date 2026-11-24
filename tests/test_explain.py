"""Tests for export.explain: per-rule attribution of global_score changes.

Fixture: two dimensions, three rules, numbers chosen so every contribution is known in advance.

    completeness  W = 0.6   A critical (w 3), B minor (w 1)   S = 4  -> factors 0.45, 0.15
    validity      W = 0.4   C critical (w 3)                  S = 3  -> factor  0.40

    batch      A     B     C     global
    2020-01   1.0   0.5   0.9   0.45 + 0.075 + 0.36 = 0.885
    2020-02   0.8   0.5   1.0   0.36 + 0.075 + 0.40 = 0.835   change -0.05 = A -0.09, C +0.04
    2020-03   0.8   0.5   1.0   unchanged: no share can be computed

The second half runs on the real exports (all 87 batches) and is skipped only on a clean clone,
where `make pipeline` has not produced them yet.
"""
from __future__ import annotations

import csv
import math

import pytest

from common.config import CONFIG_DIR, path_from_settings
from export.explain import attribute, read_rates, rule_weights
from rules.engine import Catalogue, Rule, load_catalogue, score_rates

CATALOGUE = Catalogue(
    dimensions={"completeness": 0.6, "validity": 0.4},
    severity_weights={"critical": 3.0, "major": 2.0, "minor": 1.0},
    rules=(
        Rule("A", "completeness", "critical", "not_null", ("a",)),
        Rule("B", "completeness", "minor", "not_null", ("b", "c")),
        Rule("C", "validity", "critical", "expression"),
    ),
)
RATES = {
    "2020-01": {"A": 1.0, "B": 0.5, "C": 0.9},
    "2020-02": {"A": 0.8, "B": 0.5, "C": 1.0},
    "2020-03": {"A": 0.8, "B": 0.5, "C": 1.0},
}


def _by_batch(rows):
    out = {}
    for r in rows:
        out.setdefault(r["batch_id"], []).append(r)
    return out


def test_rule_weights():
    assert rule_weights(CATALOGUE) == pytest.approx({"A": 0.45, "B": 0.15, "C": 0.40}, abs=1e-15)


def test_known_contributions():
    rows = _by_batch(attribute(RATES, CATALOGUE))
    assert set(rows) == {"2020-02", "2020-03"}  # the first batch has no predecessor
    feb = rows["2020-02"]
    assert [r["rule_id"] for r in feb] == ["A", "C", "B"]  # ranked by |contribution_delta|
    got = {r["rule_id"]: r for r in feb}
    assert got["A"]["contribution_delta"] == pytest.approx(-0.09, abs=1e-15)
    assert got["C"]["contribution_delta"] == pytest.approx(0.04, abs=1e-15)
    assert got["B"]["contribution_delta"] == 0.0
    assert got["A"]["delta_conformity"] == pytest.approx(-0.2, abs=1e-15)
    # shares of a -0.05 change: A explains 180 %, C offsets 80 %
    assert got["A"]["share_of_change"] == pytest.approx(1.8, abs=1e-12)
    assert got["C"]["share_of_change"] == pytest.approx(-0.8, abs=1e-12)
    assert got["B"]["column"] == "b;c" and got["C"]["column"] == ""
    assert (got["A"]["conformity_rate_prev"], got["A"]["conformity_rate"]) == (1.0, 0.8)


def test_sum_equals_score_change_on_fixture():
    rows = _by_batch(attribute(RATES, CATALOGUE))
    score = {b: score_rates(list(r.items()), CATALOGUE)[1] for b, r in RATES.items()}
    assert score["2020-01"] == pytest.approx(0.885, abs=1e-15)
    assert score["2020-02"] == pytest.approx(0.835, abs=1e-15)
    total = sum(r["contribution_delta"] for r in rows["2020-02"])
    assert math.isclose(total, score["2020-02"] - score["2020-01"], abs_tol=1e-15)


def test_unchanged_batch_has_no_share():
    march = _by_batch(attribute(RATES, CATALOGUE))["2020-03"]
    assert all(r["contribution_delta"] == 0.0 and r["share_of_change"] is None for r in march)


def test_non_monthly_batch_is_left_out():
    rows = attribute({**RATES, "undated": {"A": 0.0, "B": 0.0, "C": 0.0}}, CATALOGUE)
    assert {r["batch_id"] for r in rows} == {"2020-02", "2020-03"}


def test_missing_rule_is_refused():
    # without C, S_validity would change for that batch: the decomposition would be wrong
    with pytest.raises(ValueError, match="2020-02"):
        attribute({**RATES, "2020-02": {"A": 0.8, "B": 0.5}}, CATALOGUE)


# --------------------------------------------------------------------------- real exports

EXPORTS = path_from_settings("exports_dir")
needs_exports = pytest.mark.skipif(
    not (EXPORTS / "rule_results.csv").exists() or not (EXPORTS / "batch_metrics.csv").exists(),
    reason="exports/ not produced yet: run `make pipeline`",
)


@pytest.fixture(scope="module")
def real():
    catalogue = load_catalogue(CONFIG_DIR / "rules.yml")
    rates = read_rates(EXPORTS / "rule_results.csv")
    with open(EXPORTS / "batch_metrics.csv", newline="", encoding="utf-8") as f:
        stored = {r["batch_id"]: float(r["global_score"]) for r in csv.DictReader(f)}
    full = {b: score_rates(list(r.items()), catalogue)[1] for b, r in rates.items()}
    return catalogue, rates, stored, full, _by_batch(attribute(rates, catalogue))


@needs_exports
def test_real_every_batch_is_covered(real):
    catalogue, rates, stored, _, rows = real
    assert len(rates) == len(stored) == 87
    assert len(rows) == 86  # every batch but the first
    assert all(len(r) == len(catalogue.rules) for r in rows.values())


@needs_exports
def test_real_full_precision_score_is_the_stored_score(real):
    # batch_metrics stores global_score rounded to 6 decimals (pipeline.run_batches). The score
    # recomputed from rule_results at full precision must round to EXACTLY that value, in every
    # batch: this ties the attribution below to the score the pipeline actually reported.
    _, _, stored, full, _ = real
    mismatches = {b: (full[b], stored[b]) for b in stored if round(full[b], 6) != stored[b]}
    assert not mismatches


@needs_exports
def test_real_contributions_sum_to_the_score_change(real):
    # The acceptance test. Exact up to float rounding (49 terms, ~1e-16 each), not approximate:
    # a missing rule or a wrong weight would show up as an error of 1e-5 or more.
    _, _, stored, full, rows = real
    months = sorted(full)
    errors = {}
    for prev, cur in zip(months, months[1:]):
        total = sum(r["contribution_delta"] for r in rows[cur])
        errors[cur] = abs(total - (full[cur] - full[prev]))
        # against the stored, rounded scores: off by at most their two roundings (2 × 5e-7)
        assert abs(total - (stored[cur] - stored[prev])) <= 1e-6 + 1e-12, cur
    assert max(errors.values()) < 1e-12, max(errors.items(), key=lambda kv: kv[1])
