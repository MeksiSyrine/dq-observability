"""Tests for the pipeline explorer: scripts/build_frontend.py and scripts/serve_frontend.py.

Known-content fixture: a project root built in tmp with 3 batches, 3 rules, 2 incidents, a
dry-run e-mail addressed to a real-looking address (which must NOT reach the page), and every
recorded result. The real config/*.yml are parsed as-is to test the YAML subset reader.
No network: the server binds 127.0.0.1 on an ephemeral port and runs fake commands.
"""
from __future__ import annotations

import csv
import http.client
import json
import shutil
import sys
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import build_frontend as bf  # noqa: E402
import serve_frontend as sf  # noqa: E402

# Captured from `make rules-month YEAR=2020 MONTH=7` (shortened to its structure).
RULES_MONTH_STDOUT = """
=== Quality rules — batch 2020-07 (35,229 records) ===
Global score: 0.9787

  dimension        score  weight   records affected   share
  completeness    0.9289    0.30             35,064   99.5%
  validity        1.0000    0.25                  6    0.0%
  uniqueness      1.0000    0.15                >=0    0.0%
  consistency     1.0000    0.15                  7    0.0%
  conformity      1.0000    0.15                  0    0.0%

Rules with failures: 3 / 49
  rule_id                  dimension     severity        failed    evaluated  coverage conformity
  COMP_END_LAT             completeness  minor           35,040       35,229    100.0%     0.0054
  CONS_DURATION            consistency   minor                7       35,229    100.0%     0.9998
  VAL_TEMPERATURE          validity      major                3       33,670     95.6%     0.9999

Low coverage (< 50% of the batch evaluated): 1
  rule_id                  dimension     severity        failed    evaluated  coverage conformity
  CONS_WIND_CHILL          consistency   minor                0          257      0.7%     1.0000  <- low coverage

Evaluation: 15.624 s, peak RSS 1258.4 MB
"""

VERIFY_STDOUT = """
[  ok  ] deliverables present        15 files/patterns
[ skip ] working tree clean          3 uncommitted change(s)
[ FAIL ] frontend page up to date    differs from a fresh generation

1 passed, 1 failed, 1 skipped
"""


# =========================================================================== fixture root

def _write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


RULES_YML = """
dimensions:
  completeness: {weight: 0.6, label: Complétude}
  validity:     {weight: 0.4, label: Validité}
severity_weights: {critical: 3, major: 2, minor: 1}
rules:
  - {id: COMP_A, dimension: completeness, severity: critical, type: not_null, column: a}
  - id: VAL_B
    dimension: validity
    severity: minor
    type: range
    column: b
  - {id: VAL_C, dimension: validity, severity: major, type: in_set,
     columns: [c1, c2], values: ["x", "y"]}
"""
BATCHES = ["2020-06", "2020-07", "2020-08"]


@pytest.fixture
def project(tmp_path: Path) -> Path:
    root = tmp_path / "proj"
    (root / "config").mkdir(parents=True)
    (root / "config" / "rules.yml").write_text(RULES_YML, encoding="utf-8")
    (root / "config" / "schema.yml").write_text(
        "columns:\n  - {source: A, name: a, type: string}\n  - {source: B(x), name: b, type: double}\n", encoding="utf-8")
    ex, res = root / "exports", root / "results"
    _write_csv(ex / "batch_metrics.csv", [
        {"batch_id": b, "row_count": n, "global_score": s, "score_completeness": s, "score_validity": 1.0}
        for b, n, s in zip(BATCHES, (100, 40, 120), (0.99, 0.95, 0.98))])
    _write_csv(ex / "rule_results.csv", [
        {"batch_id": b, "rule_id": r, "dimension": d, "severity": "minor", "evaluated_count": 10,
         "failed_count": 1, "conformity_rate": 0.9, "batch_row_count": 10, "coverage": cov}
        for b in BATCHES for r, d, cov in (("COMP_A", "completeness", 1.0), ("VAL_B", "validity", 0.008),
                                           ("VAL_C", "validity", 0.6))])
    _write_csv(ex / "anomalies.csv", [
        {"batch_id": "2020-07", "detector": "volume", "metric": "row_count", "reference": "rolling", "column": "",
         "observed": 40, "expected": 110, "score": -6.5, "severity": "critical", "status": "scored",
         "confidence": "", "details": ""},
        {"batch_id": "2020-07", "detector": "completeness_drift", "metric": "missing_rate", "reference": "baseline",
         "column": "end_lat", "observed": 0.99, "expected": 0.44, "score": 0.55, "severity": "none",
         "status": "scored", "confidence": "", "details": ""},
        {"batch_id": "2020-06", "detector": "volume", "metric": "row_count", "reference": "rolling", "column": "",
         "observed": "", "expected": "", "score": "", "severity": "none", "status": "insufficient_history",
         "confidence": "", "details": ""}])
    _write_csv(ex / "alerts.csv", [
        {"batch_id": "2020-07", "alert_id": "x", "incident_id": "INC-2020-07", "source_detector": "volume",
         "metric": "row_count", "reference": "rolling", "column": "", "severity": "critical", "message": "m",
         "first_seen": "2020-07", "last_seen": "2020-07", "batches": 1, "still_open": "True"},
        {"batch_id": "2020-08", "alert_id": "y", "incident_id": "INC-2020-08", "source_detector": "completeness_drift",
         "metric": "missing_rate", "reference": "baseline", "column": "end_lat", "severity": "warning", "message": "m",
         "first_seen": "2020-08", "last_seen": "2020-08", "batches": 1, "still_open": "False"}])
    (res / "profiling").mkdir(parents=True)
    _write_csv(res / "profiling" / "columns.csv", [
        {"column": "a", "expected_type": "string", "missing_count": 1, "missing_rate": 0.01, "unreadable_count": 0},
        {"column": "b", "expected_type": "double", "missing_count": 50, "missing_rate": 0.5, "unreadable_count": 2}])
    (res / "profiling" / "overview.json").write_text(json.dumps(
        {"duplicates": {"duplicate_ids": 0, "duplicate_rows": 0}, "records_without_period": 0}), encoding="utf-8")
    (res / "conversion_stats.json").write_text(json.dumps(
        {"contract_columns_missing": [], "columns_not_in_contract": []}), encoding="utf-8")
    (res / "notifications").mkdir(parents=True)
    (res / "notifications" / "dryrun.jsonl").write_text("\n".join(json.dumps(r) for r in [
        {"transport": "webhook", "text": "t", "incident": {"incident_id": "INC-2020-07", "alerts": []}},
        {"transport": "email", "from": "secret.sender@example.org", "to": ["private.person@example.org"],
         "subject": "[DQ] 1 incident(s) critique(s) ouvert(s) - 2020-07", "body_text": "b",
         "body_html": "<!DOCTYPE html><p>corps</p>", "attachment": None, "incidents": ["INC-2020-07"]},
    ]) + "\n", encoding="utf-8")
    _write_csv(res / "notifications" / "sent.csv", [
        {"incident_id": "INC-2020-07", "batch_id": "2020-07", "transport": "email", "alert_count": 1,
         "alert_ids": "x", "status": "sent", "attempted_at_utc": "2026-11-26T05:58:35Z"}])
    (res / "streaming").mkdir(parents=True)
    (res / "streaming" / "verify_report.json").write_text(json.dumps({
        "batch_id": "2020-07", "verdict": True, "microbatches": 8, "rows": {"batch": 40, "stream": 40},
        "checks": [{"name": "rows", "batch": "40", "stream": "40", "ok": True, "note": "exact"}],
        "rules": [{"name": "COMP_A", "batch": "1", "stream": "1", "ok": True, "note": ""}]}), encoding="utf-8")
    (res / "tests").mkdir(parents=True)
    (res / "tests" / "junit.xml").write_text(
        '<testsuites><testsuite tests="261" failures="0" errors="0" skipped="0"/></testsuites>', encoding="utf-8")
    (res / "verify").mkdir(parents=True)
    (res / "verify" / "summary.json").write_text(json.dumps(
        {"total": 22, "checks": [{"status": "PASS", "name": "rows", "detail": "87 batches"}]}), encoding="utf-8")
    (root / "dashboard").mkdir()
    (root / "dashboard" / "page1_overview.png").write_bytes(b"\x89PNG fake")
    return root


# =========================================================================== YAML subset

def test_project_catalogue_parses_completely():
    cat = bf.Sources._catalogue(ROOT / "config" / "rules.yml")
    assert cat is not None and len(cat["rules"]) == 49
    by_id = {r["id"]: r for r in cat["rules"]}
    assert by_id["UNIQ_ROW"]["type"] == "unique_row"            # block mapping item
    assert len(by_id["CONF_BOOLEANS"]["columns"]) == 13          # flow mapping over three lines
    assert abs(sum(w for _, _, w in cat["dimensions"]) - 1.0) < 1e-9
    assert [label for _, label, _ in cat["dimensions"]][0] == "Complétude"
    assert cat["severity_weights"] == {"critical": 3.0, "major": 2.0, "minor": 1.0}


def test_project_schema_has_46_columns():
    cols = bf.Sources._yaml(ROOT / "config" / "schema.yml", "columns")
    assert len(cols) == 46 and cols[9] == {"source": "Distance(mi)", "name": "distance_mi", "type": "double"}


def test_flow_values_keep_quoted_braces_commas_and_hashes():
    doc = bf.load_yaml_subset('a: {p: "[0-9]{5}(-[0-9]{4})?", q: "x, y # not a comment", r: [1, "2"]}  # comment\n')
    assert doc == {"a": {"p": "[0-9]{5}(-[0-9]{4})?", "q": "x, y # not a comment", "r": ["1", "2"]}}


# =========================================================================== the page

def test_page_is_deterministic_and_self_contained(project):
    a, b = bf.render(project), bf.render(project)
    assert a == b
    assert "http://" not in a and "https://" not in a
    assert str(project) not in a and str(project.parent) not in a
    for forbidden in ("<link", "@import", "url(", "@font-face", "<script src"):   # nothing loaded from elsewhere
        assert forbidden not in a.lower(), forbidden
    assert a.count("fetch(") == 2   # the /api/health probe on load, and /api/run behind a click


def test_page_reads_every_number_from_the_files(project):
    page = bf.render(project)
    for fragment in ("260", ">3<", ">2<", "261", ">22<", "v1.1",          # rows, lots, columns, tests, checks
                     "identique", "B(x)", "2020-07 · 40", "INC-2020-07", "page1_overview.png"):
        assert fragment in page, fragment
    data = json.loads(page.split('id="data">')[1].split("</script>")[0].replace("<\\/", "</"))
    assert data["batches"] == BATCHES and [r[0] for r in data["rules"]] == ["COMP_A", "VAL_B", "VAL_C"]
    assert data["rr"][1][0] == [10, 1, 0.9, 0.008]
    assert sum(len(b) for b in data["anom"]["by"]) == 2            # scored rows only
    assert data["email"] == "<!DOCTYPE html><p>corps</p>"


def test_email_addresses_never_reach_the_page(project):
    page = bf.render(project)
    assert "secret.sender@example.org" not in page and "private.person@example.org" not in page


def test_missing_sources_say_non_calcule_and_do_not_crash(tmp_path):
    page, missing = bf._render(bf.Sources(tmp_path))
    assert set(missing) == {s["id"] for s in bf.STEPS}
    assert page.count(bf.NA) >= len(bf.STEPS)


def test_corrupt_source_degrades_to_non_calcule(project):
    (project / "config" / "rules.yml").write_text("rules:\n  - {id: X, dimension:", encoding="utf-8")
    (project / "results" / "tests" / "junit.xml").write_text("<not xml", encoding="utf-8")
    page, missing = bf._render(bf.Sources(project))
    assert "rules" in missing and "score" in missing


def test_write_copies_screenshots_and_check_detects_staleness(project):
    out, missing = bf.write(project)
    assert (out.parent / "assets" / "page1_overview.png").read_bytes() == b"\x89PNG fake"
    assert out.read_text(encoding="utf-8") == bf.render(project)
    (project / "exports" / "alerts.csv").write_text("batch_id\n", encoding="utf-8")   # exports change
    assert out.read_text(encoding="utf-8") != bf.render(project)                     # -> page stale


def test_ten_steps_six_fields_in_order(project):
    page = bf.render(project)
    assert [s["id"] for s in bf.STEPS] == ["raw", "bronze", "profile", "rules", "score", "detect", "alerts",
                                          "notify", "dashboard", "streaming"]
    for s in bf.STEPS:
        section = page.split(f'id="d-{s["id"]}"')[1].split("</section>")[0]
        labels = [part.split("</div>")[0] for part in section.split('<div class="fk">')[1:]]
        assert labels == ["Rôle", "Commande", "Entrées → sorties", "Résultat", "Décision prise ici", "Documentation"]
    assert page.count('class="stage stage--poc"') == 1


@pytest.mark.parametrize("text, expected", [
    ("OK", "ok"), ("sent", "ok"), ("envoyé", "ok"),
    ("ÉCHEC", "bad"), ("ÉCART", "bad"), ("failed", "bad"), ("2 en échec, retenté au prochain lancement", "bad"),
    ("ignoré", "skip"), ("simulé — rien n'est sorti", "skip"), ("rien de nouveau : déjà envoyé", "skip"),
])
def test_status_classes(text, expected):
    assert bf.state_class(text) == expected


def test_status_columns_get_a_dot_and_keep_their_label(project):
    page = bf.render(project)
    sent = page.split("Registre <code>results/notifications/sent.csv</code>")[1].split("</table>")[0]
    assert '<span class="st st-ok" aria-hidden="true"></span>sent</td>' in sent
    streaming = page.split('id="d-streaming"')[1].split("</section>")[0]
    assert '<span class="st st-ok" aria-hidden="true"></span>OK</td>' in streaming
    # Run results are rendered in the browser: their status columns carry the flag.
    assert bf.parse_verify(VERIFY_STDOUT)["tables"][0]["columns"][0] == ["État", False, True]
    assert bf.NOTIFY_COLUMNS[3] == ["Résultat", False, True]


def test_branch_connectors_and_dashboard_link(project):
    page = bf.render(project)
    branch = page.split('<div class="row branch">')[1].split("</nav>")[0]
    assert '<div class="conn conn-in"' in branch
    assert '<div class="conn conn-out" aria-hidden="true"><span>comparaison</span></div>' in branch
    assert '<div class="conn conn-exports" aria-hidden="true"><span>consomme exports/</span></div>' in branch


def test_only_whitelisted_ids_have_buttons(project):
    page = bf.render(project)
    ids = {chunk.split('"')[0] for chunk in page.split('data-run="')[1:]}
    assert ids == set(sf.COMMANDS)


# =========================================================================== parsers

def test_parse_verify():
    res = bf.parse_verify(VERIFY_STDOUT)
    assert res["tables"][0]["rows"] == [["OK", "deliverables present", "15 files/patterns"],
                                        ["ignoré", "working tree clean", "3 uncommitted change(s)"],
                                        ["ÉCHEC", "frontend page up to date", "differs from a fresh generation"]]
    assert res["notes"] == ["1 réussis, 1 en échec, 1 ignorés"]


@pytest.mark.parametrize("stdout, expected", [
    ("Dry run: webhook would send 12 message(s) for 12 incident(s); email would send 1 message(s) for 12 incident(s); "
     "records in x", [["webhook", "12", "12"], ["email", "1", "12"]]),
    ("email: 1 of 1 message(s) sent for 12 incident(s)", [["email", "1 / 1", "12"]]),
    ("webhook: 10 of 12 message(s) sent for 12 incident(s), 2 failed (will be retried)", [["webhook", "10 / 12", "12"]]),
    ("email: nothing new to send", [["email", "0", "0"]]),
])
def test_parse_notify(stdout, expected):
    rows = bf.parse_notify(stdout)["tables"][0]["rows"]
    assert [r[:3] for r in rows] == expected


def test_parse_notify_reports_fallback():
    res = bf.parse_notify("Dry run (FALLBACK: email configuration incomplete, missing SMTP_HOST): "
                          "email would send 1 message(s) for 3 incident(s); records in x")
    assert res["notes"] == ["Repli en mode à blanc : email configuration incomplete, missing SMTP_HOST"]


def test_parse_rules_month_on_real_output():
    res = bf.parse_rules_month(RULES_MONTH_STDOUT)
    assert res["notes"] == ["Lot 2020-07 : 35 229 enregistrements", "Score global : 0,9787"]
    titles = [t["title"] for t in res["tables"]]
    assert titles == ["Dimensions", "Règles en échec", "Couverture faible (< 50 % du lot évalué)"]
    dims, fail, low = (t["rows"] for t in res["tables"])
    assert len(dims) == 5 and dims[2][3] == ">=0"
    assert fail[0] == ["COMP_END_LAT", "completeness", "mineure", "35 040", "35 229", "100,0 %", "0,0054"]
    assert [r[0] for r in fail] == ["COMP_END_LAT", "CONS_DURATION", "VAL_TEMPERATURE"]
    assert low == [["CONS_WIND_CHILL", "consistency", "mineure", "0", "257", "0,7 %", "1,0000"]]


def test_recorded_results_cover_every_button(project):
    rec = bf.recorded_results(bf.Sources(project))
    assert set(rec) == {"verify", "notify_dryrun", "notify_email"}   # no results/rules/2020-07 in the fixture
    assert rec["notify_dryrun"]["tables"][0]["rows"] == [["email", "1", "1", "simulé — rien n'est sorti"],
                                                         ["webhook", "1", "1", "simulé — rien n'est sorti"]]
    assert rec["notify_email"]["tables"][0]["rows"] == [["2026-11-26 05:58:35 UTC", "1", "envoyé"]]
    assert rec["verify"]["notes"][0].startswith("Dernier make verify enregistré : 22 contrôles, dont 21")


# =========================================================================== server

@pytest.fixture
def server(tmp_path, monkeypatch):
    front = tmp_path / "frontend"
    front.mkdir()
    (front / "index.html").write_text("<p>page</p>", encoding="utf-8")
    monkeypatch.setattr(sf, "FRONTEND", front)
    monkeypatch.setattr(sf, "COMMANDS", {
        "verify": [sys.executable, "-c", "print('[  ok  ] rows  87 batches'); print('1 passed, 0 failed, 0 skipped')"],
        "notify_dryrun": [sys.executable, "-c", "import time; time.sleep(1.5); print('email: nothing new to send')"],
        "rules_month": [sys.executable, "-c", "import time; time.sleep(30)"],
    })
    srv = sf.make_server(0)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    yield srv.server_address[1]
    srv.shutdown()
    srv.server_close()


def _request(port, method, path, body=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    h = {"Host": f"127.0.0.1:{port}"}
    if body is not None:
        h["Content-Type"] = "application/json"
    h.update(headers or {})
    conn.request(method, path, body=None if body is None else json.dumps(body), headers=h)
    r = conn.getresponse()
    data = r.read()
    conn.close()
    return r.status, (json.loads(data) if r.getheader("Content-Type", "").startswith("application/json") else data)


def test_server_binds_loopback_only():
    srv = sf.make_server(0)
    try:
        assert srv.server_address[0] == "127.0.0.1"
    finally:
        srv.server_close()


def test_health_and_static(server):
    assert _request(server, "GET", "/api/health") == (200, {"ok": True})
    assert _request(server, "GET", "/index.html") == (200, b"<p>page</p>")


def test_run_returns_output_and_parsed_table(server):
    status, body = _request(server, "POST", "/api/run", {"id": "verify"})
    assert status == 200 and body["exit_code"] == 0 and not body["timed_out"]
    assert set(body) >= {"exit_code", "stdout", "stderr", "duration_s", "parsed"}
    assert body["parsed"]["tables"][0]["rows"] == [["OK", "rows", "87 batches"]]


@pytest.mark.parametrize("body", [{"id": "convert"}, {"id": "verify; rm -rf /"}, {"id": ["verify"]}, {"cmd": "ls"}])
def test_unknown_or_malformed_ids_are_400(server, body):
    assert _request(server, "POST", "/api/run", body)[0] == 400


def test_non_json_and_cross_origin_are_refused(server):
    assert _request(server, "POST", "/api/run", {"id": "verify"}, {"Content-Type": "text/plain"})[0] == 400
    assert _request(server, "POST", "/api/run", {"id": "verify"}, {"Origin": "http://evil.example"})[0] == 403
    assert _request(server, "POST", "/api/run", {"id": "verify"}, {"Host": "evil.example:80"})[0] == 403


def test_second_job_while_one_runs_is_409(server):
    results = {}
    t = threading.Thread(target=lambda: results.setdefault("a", _request(server, "POST", "/api/run", {"id": "notify_dryrun"})))
    t.start()
    time.sleep(0.4)
    status, body = _request(server, "POST", "/api/run", {"id": "verify"})
    t.join()
    assert status == 409 and body["running"] == "notify_dryrun"
    assert results["a"][0] == 200 and results["a"][1]["parsed"]["tables"][0]["rows"][0][0] == "email"


def test_timeout_kills_the_job(server, monkeypatch):
    monkeypatch.setattr(sf, "TIMEOUT_S", 1)
    start = time.monotonic()
    status, body = _request(server, "POST", "/api/run", {"id": "rules_month"})
    assert status == 200 and body["timed_out"] is True and body["exit_code"] != 0
    assert time.monotonic() - start < 10


def test_real_whitelist_is_exactly_the_four_commands():
    assert sf.COMMANDS == {
        "verify": ["make", "verify"],
        "notify_dryrun": ["make", "notify"],
        "notify_email": ["make", "notify", "TRANSPORT=email", "ARGS=--force"],
        "rules_month": ["make", "rules-month", "YEAR=2020", "MONTH=7"],
    }
