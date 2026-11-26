"""Tests for webhook notifications (src/anomaly/notify.py). No network: every sender is fake.

Fixture: 6 alerts, of which exactly 3 must be notified (critical AND still open):
  * C1 critical, open,   opened 2016-03  completeness_drift on precipitation_in  -> notify
  * C2 critical, open,   opened 2022-05  distribution_drift ks+psi (merged)      -> notify
  * C3 critical, open,   opened 2023-01  volume, batch level (no column)          -> notify
  * X1 critical, CLOSED, opened 2017-01                                           -> skip
  * X2 WARNING,  open,   opened 2018-01                                           -> skip
  * X3 INFO,     open,   opened 2023-02                                           -> skip
With --since 2022-01: C2 and C3 only (2).
"""
from __future__ import annotations

import io
import json
import logging
import urllib.error

import pytest

from anomaly import notify as nt
from export import tables

URL = "https://hooks.example.invalid/services/T000/SECRET-TOKEN"


def _alert(first, detector, metric, reference, column, severity, open_, last=None, batches=1):
    return {
        "batch_id": first,
        "alert_id": f"{first}|{detector}|{metric}|{reference}|{column}",
        "incident_id": f"INC-{first}",
        "source_detector": detector, "metric": metric, "reference": reference, "column": column,
        "severity": severity,
        "message": f"{detector}: {metric} of {column} — fallback text {first}",
        "first_seen": first, "last_seen": last or first, "batches": str(batches),
        "still_open": "True" if open_ else "False",
    }


C1 = _alert("2016-03", "completeness_drift", "missing_rate", "baseline", "precipitation_in",
            "critical", True, last="2023-03", batches=85)
C2 = _alert("2022-05", "distribution_drift", "ks+psi", "seasonal", "temperature_f",
            "critical", True, last="2022-07", batches=3)
C3 = _alert("2023-01", "volume", "row_count", "rolling", "", "critical", True)
X1 = _alert("2017-01", "score_drop", "global_score", "rolling", "", "critical", False, last="2017-02")
X2 = _alert("2018-01", "completeness_drift", "missing_rate", "baseline", "wind_chill_f", "warning", True)
X3 = _alert("2023-02", "volume", "row_count", "rolling", "", "info", True)
ALERTS = [C1, X1, X2, C2, C3, X3]
EXPECTED = [C1["alert_id"], C2["alert_id"], C3["alert_id"]]


def _anomaly(batch, detector, metric, reference, column, observed, expected, score, sev="critical"):
    return {"batch_id": batch, "detector": detector, "metric": metric, "reference": reference,
            "column": column, "observed": observed, "expected": expected, "score": score,
            "severity": sev, "status": "scored", "confidence": "", "details": ""}


ANOMALIES = [
    _anomaly("2016-03", "completeness_drift", "missing_rate", "baseline", "precipitation_in", "0.928", "0.2851", "0.6428"),
    _anomaly("2023-03", "completeness_drift", "missing_rate", "baseline", "precipitation_in", "0.4", "0.2851", "0.1149", "warning"),
    _anomaly("2022-05", "distribution_drift", "psi", "seasonal", "temperature_f", "", "", "0.31"),
    _anomaly("2022-05", "distribution_drift", "ks", "seasonal", "temperature_f", "", "", "0.22"),
]


class FakeSender:
    """Records calls; per-alert behaviour: an int status to return, or an exception to raise."""

    def __init__(self, behaviour=None):
        self.behaviour = behaviour or {}
        self.calls = []

    def __call__(self, url, payload):
        self.calls.append((url, payload))
        outcome = self.behaviour.get(payload["alert"]["alert_id"], 200)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def _log(out):
    return tables.read_table(out / "sent.csv", nt.NOTIFICATIONS)


# --------------------------------------------------------------------------- selection


def test_selects_only_critical_still_open():
    assert [a["alert_id"] for a in nt.select_alerts(ALERTS, set())] == EXPECTED


def test_since_limits_on_opening_batch():
    assert [a["alert_id"] for a in nt.select_alerts(ALERTS, set(), since="2022-01")] == EXPECTED[1:]
    assert nt.select_alerts(ALERTS, set(), since="2023-02") == []


def test_already_sent_is_skipped_unless_forced():
    sent = {C1["alert_id"]}
    assert [a["alert_id"] for a in nt.select_alerts(ALERTS, sent)] == EXPECTED[1:]
    assert [a["alert_id"] for a in nt.select_alerts(ALERTS, sent, force=True)] == EXPECTED


def test_only_successful_attempts_count_as_sent():
    rows = [{"alert_id": "a", "status": nt.SENT}, {"alert_id": "b", "status": nt.FAILED}]
    assert nt.already_sent(rows) == {"a"}


# --------------------------------------------------------------------------- formatting


def test_payload_carries_severity_batch_detector_column_metric_and_values():
    text = nt.build_payload(C1, nt.index_anomalies(ANOMALIES))["text"]
    assert text.startswith("[CRITICAL]")
    for fragment in ("completeness_drift", "baseline", "precipitation_in", "missing_rate",
                     "2016-03", "2023-03", "85 batch(es)",
                     "Opened 2016-03: missing_rate: observed 0.928, expected 0.2851, score 0.6428 (critical)",
                     "Latest 2023-03: missing_rate: observed 0.4, expected 0.2851, score 0.1149 (warning)"):
        assert fragment in text, fragment


def test_merged_condition_shows_each_metric():
    text = nt.build_payload(C2, nt.index_anomalies(ANOMALIES))["text"]
    assert "Opened 2022-05: ks: score 0.22 (critical)" in text
    assert "Opened 2022-05: psi: score 0.31 (critical)" in text


def test_batch_level_alert_and_fallback_without_anomalies():
    payload = nt.build_payload(C3)
    assert "Column:    (batch level)" in payload["text"]
    assert "Details:   " + C3["message"] in payload["text"]
    assert payload["alert"] == C3


# --------------------------------------------------------------------------- dry run


def test_dry_run_writes_payloads_and_records_nothing(tmp_path):
    report = nt.notify(ALERTS, tmp_path, url=None, anomalies=ANOMALIES)
    assert report.dry_run and report.candidates == 3 and report.sent == 0
    lines = (tmp_path / "dryrun.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(line)["alert"]["alert_id"] for line in lines] == EXPECTED
    assert not (tmp_path / "sent.csv").exists()
    assert "3 notification(s) would have been sent" in report.summary()
    # A second dry run is rewritten, not appended, and still sees all three.
    assert nt.notify(ALERTS, tmp_path, url=None).candidates == 3
    assert len((tmp_path / "dryrun.jsonl").read_text(encoding="utf-8").splitlines()) == 3


# --------------------------------------------------------------------------- delivery


def test_send_then_rerun_sends_nothing(tmp_path):
    fake = FakeSender()
    report = nt.notify(ALERTS, tmp_path, URL, fake, ANOMALIES)
    assert (report.sent, report.failed) == (3, 0)
    assert [p["alert"]["alert_id"] for _, p in fake.calls] == EXPECTED
    assert all(u == URL for u, _ in fake.calls)
    assert [r["status"] for r in _log(tmp_path)] == [nt.SENT] * 3

    again = FakeSender()
    assert nt.notify(ALERTS, tmp_path, URL, again).candidates == 0
    assert again.calls == []


def test_force_resends_and_appends_to_the_log(tmp_path):
    nt.notify(ALERTS, tmp_path, URL, FakeSender())
    fake = FakeSender()
    assert nt.notify(ALERTS, tmp_path, URL, fake, force=True).sent == 3
    assert len(fake.calls) == 3
    assert len(_log(tmp_path)) == 6


def test_failures_are_logged_recorded_and_retried(tmp_path, caplog):
    fake = FakeSender({
        C2["alert_id"]: nt.DeliveryError("URLError: timed out"),   # no response at all
        C3["alert_id"]: 503,                                        # a response, but not 2xx
    })
    with caplog.at_level(logging.WARNING, logger="notify"):
        report = nt.notify(ALERTS, tmp_path, URL, fake)
    assert (report.candidates, report.sent, report.failed) == (3, 1, 2)
    assert len(fake.calls) == 3  # carried on after the first failure
    rows = {r["alert_id"]: r for r in _log(tmp_path)}
    assert rows[C1["alert_id"]]["status"] == nt.SENT
    assert (rows[C2["alert_id"]]["status"], rows[C2["alert_id"]]["http_status"]) == (nt.FAILED, "")
    assert (rows[C3["alert_id"]]["status"], rows[C3["alert_id"]]["http_status"]) == (nt.FAILED, "503")
    assert "timed out" in rows[C2["alert_id"]]["error"]
    assert sum("failed" in r.message for r in caplog.records) == 2
    assert "will be retried" in report.summary()

    # Next run: exactly the two failures are retried.
    retry = FakeSender()
    assert nt.notify(ALERTS, tmp_path, URL, retry).sent == 2
    assert [p["alert"]["alert_id"] for _, p in retry.calls] == EXPECTED[1:]
    assert nt.already_sent(_log(tmp_path)) == set(EXPECTED)


def test_unexpected_exception_from_sender_does_not_stop_the_run(tmp_path):
    fake = FakeSender({C1["alert_id"]: ValueError("boom")})
    report = nt.notify(ALERTS, tmp_path, URL, fake)
    assert (report.sent, report.failed) == (2, 1)


# --------------------------------------------------------------------------- http_sender


def test_http_sender_maps_errors_without_leaking_the_url(monkeypatch):
    def refuse(req, timeout):
        raise urllib.error.URLError(ConnectionRefusedError(111, "Connection refused"))

    monkeypatch.setattr(nt.urllib.request, "urlopen", refuse)
    with pytest.raises(nt.DeliveryError) as err:
        nt.http_sender(1)(URL, {"text": "x"})
    assert "SECRET-TOKEN" not in str(err.value) and err.value.http_status is None

    def reject(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, io.BytesIO(b""))

    monkeypatch.setattr(nt.urllib.request, "urlopen", reject)
    with pytest.raises(nt.DeliveryError) as err:
        nt.http_sender(1)(URL, {"text": "x"})
    assert err.value.http_status == 404 and "SECRET-TOKEN" not in str(err.value)


def test_http_sender_posts_json(monkeypatch):
    seen = {}

    class Resp:
        status = 204
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def capture(req, timeout):
        seen.update(method=req.get_method(), body=json.loads(req.data), ctype=req.get_header("Content-type"),
                    timeout=timeout)
        return Resp()

    monkeypatch.setattr(nt.urllib.request, "urlopen", capture)
    assert nt.http_sender(7)(URL, {"text": "hello"}) == 204
    assert seen == {"method": "POST", "body": {"text": "hello"}, "ctype": "application/json", "timeout": 7}


# --------------------------------------------------------------------------- CLI


def _cli_files(tmp_path):
    tables.write_table(tmp_path / "alerts.csv", tables.ALERTS, ALERTS)
    tables.write_table(tmp_path / "anomalies.csv", tables.ANOMALIES, ANOMALIES)
    return ["--alerts", str(tmp_path / "alerts.csv"), "--anomalies", str(tmp_path / "anomalies.csv"),
            "--out", str(tmp_path / "out")]


def test_cli_without_url_is_a_dry_run(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv(nt.ENV_URL, raising=False)
    monkeypatch.setattr(nt, "http_sender", lambda timeout: pytest.fail("must not build a sender"))
    assert nt.main(_cli_files(tmp_path) + ["--since", "2022-01"]) == 0
    assert "2 notification(s) would have been sent" in capsys.readouterr().out


def test_cli_blank_url_is_a_dry_run(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv(nt.ENV_URL, "   ")  # ALERT_WEBHOOK_URL= left empty in .env
    assert nt.main(_cli_files(tmp_path)) == 0
    assert "would have been sent" in capsys.readouterr().out


def test_cli_sends_and_never_logs_the_url(tmp_path, monkeypatch, capsys, caplog):
    fake = FakeSender({C3["alert_id"]: 500})
    monkeypatch.setenv(nt.ENV_URL, URL)
    monkeypatch.setattr(nt, "http_sender", lambda timeout: fake)
    with caplog.at_level(logging.INFO):
        code = nt.main(_cli_files(tmp_path))
    out = capsys.readouterr().out
    assert code == 1  # a failure is reported to the caller, after every alert was attempted
    assert "2 of 3 notification(s) sent, 1 failed" in out
    assert "SECRET-TOKEN" not in out + caplog.text


def test_cli_dry_run_flag_overrides_url(tmp_path, monkeypatch):
    monkeypatch.setenv(nt.ENV_URL, URL)
    monkeypatch.setattr(nt, "http_sender", lambda timeout: pytest.fail("must not build a sender"))
    assert nt.main(_cli_files(tmp_path) + ["--dry-run"]) == 0


def test_cli_rejects_malformed_since(tmp_path):
    with pytest.raises(SystemExit):
        nt.main(_cli_files(tmp_path) + ["--since", "2022-1"])
