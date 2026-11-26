"""Tests for notifications (src/anomaly/notify.py). No network: transports and SMTP are fakes.

Fixture: 8 alerts, of which exactly 4 are notifiable (critical AND still open), in 3 incidents:
  * C1  INC-2016-03 critical open  completeness_drift precipitation_in (baseline)  -> notify
  * C1b INC-2016-03 critical open  completeness_drift humidity_pct (rolling)       -> notify
  * C2  INC-2022-05 critical open  distribution_drift ks+psi temperature_f         -> notify
  * C3  INC-2023-01 critical open  volume, batch level (rolling z)                 -> notify
  * W2  INC-2022-05 WARNING  open  (same incident as C2: must not appear in it)    -> skip
  * X1  INC-2017-01 critical CLOSED                                               -> skip
  * X2  INC-2018-01 WARNING  open                                                 -> skip
  * X3  INC-2023-02 INFO     open                                                 -> skip
Webhook: 3 POSTs. Email: 1 digest covering 3 incidents, "... - 2023-01", newest incident first.
With --since 2022-01: INC-2022-05 and INC-2023-01 only.
"""
from __future__ import annotations

import io
import json
import logging
import smtplib
import urllib.error

import pytest

from anomaly import notify as nt
from export import tables

URL = "https://hooks.example.invalid/services/T000/SECRET-TOKEN"
EMAIL_ENV = {
    "SMTP_HOST": "smtp.example.invalid", "SMTP_USER": "bot", "SMTP_PASSWORD": "S3CRET-PW",
    "ALERT_EMAIL_FROM": "dq@example.invalid", "ALERT_EMAIL_TO": "a@example.invalid, b@example.invalid",
}
ALL_ENV = {nt.ENV_URL: URL, **EMAIL_ENV}
CONFIG_VARS = [nt.ENV_URL, "SMTP_PORT", *EMAIL_ENV]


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
C1b = _alert("2016-03", "completeness_drift", "missing_rate", "rolling", "humidity_pct", "critical", True)
C2 = _alert("2022-05", "distribution_drift", "ks+psi", "seasonal", "temperature_f",
            "critical", True, last="2022-07", batches=3)
C3 = _alert("2023-01", "volume", "row_count", "rolling", "", "critical", True)
W2 = _alert("2022-05", "completeness_drift", "missing_rate", "rolling", "wind_speed_mph", "warning", True)
X1 = _alert("2017-01", "score_drop", "global_score", "rolling", "", "critical", False, last="2017-02")
X2 = _alert("2018-01", "completeness_drift", "missing_rate", "baseline", "wind_chill_f", "warning", True)
X3 = _alert("2023-02", "volume", "row_count", "rolling", "", "info", True)
ALERTS = [C1, C1b, X1, X2, W2, C2, C3, X3]
INCIDENTS = ["INC-2016-03", "INC-2022-05", "INC-2023-01"]
NEWEST_FIRST = INCIDENTS[::-1]


def _anomaly(batch, detector, metric, reference, column, observed, expected, score, sev="critical"):
    return {"batch_id": batch, "detector": detector, "metric": metric, "reference": reference,
            "column": column, "observed": observed, "expected": expected, "score": score,
            "severity": sev, "status": "scored", "confidence": "", "details": ""}


ANOMALIES = [
    _anomaly("2016-03", "completeness_drift", "missing_rate", "baseline", "precipitation_in", "0.928", "0.2851", "0.6428"),
    _anomaly("2023-03", "completeness_drift", "missing_rate", "baseline", "precipitation_in", "0.05923", "0.2851", "-0.2259", "warning"),
    # C2 opens and ends on warnings; its critical batch is in the middle (2022-06), and only on
    # psi: the "pire" line is the only evidence of the incident's severity.
    _anomaly("2022-05", "distribution_drift", "psi", "seasonal", "temperature_f", "", "", "0.15", "warning"),
    _anomaly("2022-05", "distribution_drift", "ks", "seasonal", "temperature_f", "", "", "0.12", "warning"),
    _anomaly("2022-06", "distribution_drift", "psi", "seasonal", "temperature_f", "", "", "0.42"),
    _anomaly("2022-06", "distribution_drift", "ks", "seasonal", "temperature_f", "", "", "0.15", "warning"),
    _anomaly("2022-07", "distribution_drift", "psi", "seasonal", "temperature_f", "", "", "0.12", "warning"),
    _anomaly("2022-07", "distribution_drift", "ks", "seasonal", "temperature_f", "", "", "0.11", "warning"),
    # A report-only reference of the same column: must not be mistaken for C2's evaluations.
    _anomaly("2022-06", "distribution_drift", "psi", "baseline", "temperature_f", "", "", "0.9"),
    _anomaly("2023-01", "volume", "row_count", "rolling", "", "40000", "150000", "-7.2"),
]


class FakeTransport:
    """Records calls. `results` is consumed in order (default True); an Exception is raised."""

    def __init__(self, *results):
        self.results = list(results)
        self.calls: list[tuple[str, str, dict]] = []

    def __call__(self, subject, body, payload):
        self.calls.append((subject, body, payload))
        r = self.results.pop(0) if self.results else True
        if isinstance(r, Exception):
            raise r
        return r


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    """Ledger and dry-run file in tmp; no real configuration leaks in from the container env."""
    monkeypatch.setattr(nt, "NOTIFY_DIR", tmp_path)
    for var in CONFIG_VARS:
        monkeypatch.delenv(var, raising=False)
    return tmp_path


def _ledger(tmp_path):
    return tables.read_table(tmp_path / "sent.csv", nt.NOTIFICATIONS)


def _dryrun(tmp_path):
    return [json.loads(x) for x in (tmp_path / "dryrun.jsonl").read_text(encoding="utf-8").splitlines()]


def _run(transport, fake=None, env=ALL_ENV, **kw):
    transports = {**nt.TRANSPORTS, **({transport: fake} if fake else {})}
    return nt.notify(ALERTS, transport, ANOMALIES, env=env, transports=transports, **kw)


# --------------------------------------------------------------------------- selection


def test_groups_four_critical_open_alerts_into_three_incidents():
    incidents = nt.group_incidents(nt.select_alerts(ALERTS))
    assert [i.incident_id for i in incidents] == INCIDENTS
    assert [len(i.alerts) for i in incidents] == [2, 1, 1]  # W2 is a warning: not in INC-2022-05


def test_since_limits_on_opening_batch():
    assert [i.incident_id for i in nt.group_incidents(nt.select_alerts(ALERTS, since="2022-01"))] == INCIDENTS[1:]


# --------------------------------------------------------------------------- email digest


def _digest(alerts_path=None):
    (msg,) = nt.email_messages(nt.group_incidents(nt.select_alerts(ALERTS)),
                               nt.index_anomalies(ANOMALIES), alerts_path)
    return msg


def test_digest_groups_alerts_into_one_message(tmp_path):
    fake = FakeTransport()
    report = _run(nt.EMAIL, fake)
    assert len(fake.calls) == 1
    subject, body, payload = fake.calls[0]
    assert subject == "[DQ] 3 incident(s) critique(s) ouvert(s) - 2023-01"
    assert payload["incidents"] == NEWEST_FIRST
    assert body.strip() and payload["html"].strip()
    assert "wind_speed_mph" not in body  # W2 is a warning
    assert report.summary() == "email: 1 of 1 message(s) sent for 3 incident(s)"
    rows = _ledger(tmp_path)
    assert [(r["incident_id"], r["transport"], r["status"], r["alert_count"]) for r in rows] == [
        ("INC-2016-03", "email", "sent", "2"), ("INC-2022-05", "email", "sent", "1"),
        ("INC-2023-01", "email", "sent", "1")]


def test_digest_text_shape():
    text = _digest().body
    lines = text.splitlines()
    assert lines[0] == "3 incidents critiques ouverts · 4 alertes · données jusqu'au lot 2023-03"
    assert lines[2].split() == ["Incident", "Ouvert", "depuis", "Colonnes", "Détecteurs", "Alertes"]
    assert [ln.split()[0] for ln in lines[3:6]] == NEWEST_FIRST  # summary table, newest first
    # Detail blocks: same order; the span once per incident; column first; alerts by column name.
    assert ("INC-2016-03 · 2 alertes · 2016-03 → 2023-03\n"
            "  humidity_pct · completeness_drift vs rolling · 1 lot\n"
            "      valeurs indisponibles (aucune ligne dans exports/anomalies.csv)\n"
            "  precipitation_in · completeness_drift vs baseline · 85 lots\n"
            "      2016-03   0,928  / réf 0,2851   écart +0,6428   CRITIQUE\n"
            "      2023-03   0,0592 / réf 0,2851   écart -0,2259   avertissement\n") in text
    assert ("INC-2023-01 · 1 alerte · 2023-01\n"
            "  row_count · volume vs rolling · 1 lot\n"
            "      2023-01   40 000 / réf 150 000   z -7,2   CRITIQUE\n") in text
    # Worst batch neither first nor latest: a third line, chronological, labelled "pire".
    assert ("  temperature_f · distribution_drift vs seasonal · 3 lots\n"
            "      2022-05        KS 0,12   PSI 0,15   avertissement\n"
            "      2022-06 pire   KS 0,15   PSI 0,42   CRITIQUE\n"
            "      2022-07        KS 0,11   PSI 0,12   avertissement\n") in text
    assert text.count("pire") == 1  # C1's worst is its first batch: no extra line there
    blocks = [text.index(f"\n{i} · ") for i in NEWEST_FIRST]
    assert blocks == sorted(blocks)
    # No repetition: the detector once per alert line, never on value lines; "open" only in the header.
    assert text.count("completeness_drift vs") == 2
    assert not any("completeness_drift" in ln for ln in lines if ln.startswith("      "))
    assert "ouvert" not in "\n".join(lines[1:]).replace("Ouvert depuis", "")
    assert "still open" not in text and "opened at" not in text
    assert lines[-1] == "dq-observability — make notify."  # no attachment: the footer does not claim one


def test_digest_html_shape(tmp_path):
    att = tmp_path / "alerts.csv"
    tables.write_table(att, tables.ALERTS, ALERTS)
    html = _digest(att).payload["html"]
    assert "<style" not in html.lower() and "http://" not in html and "https://" not in html
    assert "<link" not in html.lower() and "<img" not in html.lower() and "flex" not in html and "grid" not in html
    assert "max-width:680px" in html and "ui-monospace" in html
    assert "3 incidents critiques ouverts · 4 alertes · données jusqu&#x27;au lot 2023-03" in html
    for h in ("Incident", "Ouvert depuis", "Colonnes", "Détecteurs", "Alertes"):
        assert f">{h}</th>" in html
    positions = [html.index(f">{i}</td>") for i in NEWEST_FIRST]  # summary table rows
    assert positions == sorted(positions)
    details = [html.index(f">{i}</div>") for i in NEWEST_FIRST]  # detail blocks
    assert details == sorted(details)
    assert 'background:#FDE7E7;color:#8B1A1A;' in html and ">critique</span>" in html
    assert html.count(">pire</span>") == 1
    assert 'background:#FDF3E0;color:#8A5A00;' in html and ">avertissement</span>" in html
    assert "Table complète des alertes en pièce jointe." in html


def _series_of(*severities, start=1):
    """A one-metric series: batch 2020-0<start+i> at severities[i]."""
    return {f"2020-0{start + i}": {"missing_rate": {"severity": s, "status": "scored"}}
            for i, s in enumerate(severities)}


@pytest.mark.parametrize("severities, expected", [
    (("warning", "critical", "critical", "warning"), "2020-02"),  # earliest of the tied worst
    (("critical", "warning", "critical"), "2020-01"),              # = first: no extra line
    (("warning", "warning", "critical"), "2020-03"),               # = latest: no extra line
])
def test_worst_batch_matches_the_detector_rule(severities, expected):
    alert = {**C1, "first_seen": "2020-01", "last_seen": f"2020-0{len(severities)}"}
    assert nt.worst_batch(alert, _series_of(*severities)) == expected


def test_worst_batch_ignores_batches_outside_the_episode_and_unscored_rows():
    series = _series_of("critical", "warning", "warning", "critical")
    series["2020-03"]["missing_rate"]["status"] = "insufficient_history"
    alert = {**C1, "first_seen": "2020-02", "last_seen": "2020-03"}
    assert nt.worst_batch(alert, series) == "2020-02"


def test_every_incident_severity_is_evidenced_by_a_line(caplog):
    views = nt.digest_views(nt.group_incidents(nt.select_alerts(ALERTS)), nt.index_anomalies(ANOMALIES))
    assert nt.unevidenced(views) == []
    # Without the evaluation rows (stale or missing anomalies.csv) the rule cannot hold: warn.
    with caplog.at_level(logging.WARNING, logger="notify"):
        views = nt.digest_views(nt.group_incidents(nt.select_alerts(ALERTS)), {})
    assert nt.unevidenced(views) == NEWEST_FIRST
    assert caplog.text.count("no value line shows its severity") == 3


def test_chip_colours_always_set_background_and_text():
    for sev, (bg, fg) in {"critical": ("#FDE7E7", "#8B1A1A"), "warning": ("#FDF3E0", "#8A5A00"),
                          "none": ("#EEF1F4", "#44515E")}.items():
        assert f"background:{bg};color:{fg};" in nt._chip(sev)
    assert ">aucun</span>" in nt._chip("none")


@pytest.mark.parametrize("value, signed, expected", [
    ("0.928", False, "0,928"), ("0.05923", False, "0,0592"), ("0.6428", True, "+0,6428"),
    ("-0.2259", True, "-0,2259"), ("40000", False, "40 000"), ("-7.2", True, "-7,2"), ("0", False, "0"),
])
def test_french_numbers(value, signed, expected):
    assert nt._fr(value, signed) == expected


def test_clip_keeps_the_plain_text_table_narrow():
    names = [f"column_{i}" for i in range(9)]
    clipped = nt._clip(names)
    assert len(clipped) <= 36 and clipped.endswith("+6")
    assert nt._clip(["a", "b"]) == "a, b"


def test_digest_attaches_alerts_csv_only_when_present_and_small(tmp_path):
    small = tmp_path / "alerts.csv"
    tables.write_table(small, tables.ALERTS, ALERTS)
    big = tmp_path / "big.csv"
    big.write_bytes(b"x" * nt.MAX_ATTACHMENT_BYTES)
    incidents = nt.group_incidents(nt.select_alerts(ALERTS))
    attach = lambda p: nt.email_messages(incidents, {}, p)[0].payload["attachment"]  # noqa: E731
    assert attach(small) == str(small)
    assert attach(big) is None
    assert attach(tmp_path / "absent.csv") is None
    assert nt.email_messages([], {}, small) == []


# --------------------------------------------------------------------------- webhook


def test_webhook_posts_one_message_per_incident():
    fake = FakeTransport()
    _run(nt.WEBHOOK, fake)
    assert [p["incident"]["incident_id"] for _, _, p in fake.calls] == INCIDENTS
    first = fake.calls[0][2]
    assert [a["alert_id"] for a in first["incident"]["alerts"]] == [C1["alert_id"], C1b["alert_id"]]
    assert first["text"].startswith("[DQ] Critical incident INC-2016-03 open since batch 2016-03\n")


# --------------------------------------------------------------------------- dry run & fallback


def test_default_dryrun_writes_the_shape_of_every_transport(tmp_path):
    report = _run(nt.DRYRUN)
    records = _dryrun(tmp_path)
    assert [r["transport"] for r in records] == ["webhook"] * 3 + ["email"]
    assert records[0]["incident"]["incident_id"] == "INC-2016-03" and "text" in records[0]
    email = records[3]
    assert email["subject"] == "[DQ] 3 incident(s) critique(s) ouvert(s) - 2023-01"
    assert email["to"] == ["a@example.invalid", "b@example.invalid"] and email["incidents"] == NEWEST_FIRST
    assert email["body_text"].startswith("3 incidents critiques ouverts") and "<table" in email["body_html"]
    assert "SECRET" not in (tmp_path / "dryrun.jsonl").read_text(encoding="utf-8")
    assert not (tmp_path / "sent.csv").exists()
    assert report.summary().startswith(
        "Dry run: webhook would send 3 message(s) for 3 incident(s); email would send 1 message(s) for 3 incident(s)")
    _run(nt.DRYRUN)  # rewritten, not appended
    assert len(_dryrun(tmp_path)) == 4


@pytest.mark.parametrize("transport, env, missing", [
    (nt.EMAIL, {k: v for k, v in EMAIL_ENV.items() if k != "SMTP_HOST"}, "SMTP_HOST"),
    (nt.EMAIL, {**EMAIL_ENV, "SMTP_PORT": "five-eight-seven"}, "SMTP_PORT (not an integer)"),
    (nt.EMAIL, {**EMAIL_ENV, "ALERT_EMAIL_TO": "  "}, "ALERT_EMAIL_TO"),
    (nt.WEBHOOK, EMAIL_ENV, nt.ENV_URL),
])
def test_incomplete_config_falls_back_to_dryrun(tmp_path, caplog, transport, env, missing):
    fake = FakeTransport()
    with caplog.at_level(logging.WARNING, logger="notify"):
        report = _run(transport, fake, env=env)
    assert fake.calls == []
    assert report.effective == nt.DRYRUN
    assert f"FALLBACK: {transport} configuration incomplete, missing {missing}" in report.summary()
    assert "falling back to a dry run" in caplog.text
    records = _dryrun(tmp_path)
    assert {r["transport"] for r in records} == {transport}  # the real shape of what was asked for
    assert len(records) == (1 if transport == nt.EMAIL else 3)
    assert not (tmp_path / "sent.csv").exists()


# --------------------------------------------------------------------------- ledger


def test_ledger_blocks_a_second_send_on_the_same_transport():
    _run(nt.WEBHOOK, FakeTransport())
    again = FakeTransport()
    report = _run(nt.WEBHOOK, again)
    assert again.calls == []
    assert report.summary() == "webhook: nothing new to send"


def test_switching_transport_sends_once_more_then_stops():
    _run(nt.WEBHOOK, FakeTransport())
    email = FakeTransport()
    _run(nt.EMAIL, email)
    assert len(email.calls) == 1 and email.calls[0][2]["incidents"] == NEWEST_FIRST
    email2 = FakeTransport()
    _run(nt.EMAIL, email2)
    assert email2.calls == []


def test_force_overrides_the_ledger(tmp_path):
    _run(nt.WEBHOOK, FakeTransport())
    fake = FakeTransport()
    _run(nt.WEBHOOK, fake, force=True)
    assert len(fake.calls) == 3
    assert len(_ledger(tmp_path)) == 6


def test_failure_is_recorded_and_retried_and_the_run_carries_on(tmp_path):
    fake = FakeTransport(True, False, RuntimeError("boom"))  # 2nd fails, 3rd raises
    report = _run(nt.WEBHOOK, fake)
    assert len(fake.calls) == 3
    assert (report.outcomes[0].sent, report.outcomes[0].failed) == (1, 2)
    assert "1 of 3 message(s) sent for 3 incident(s), 2 failed (will be retried on the next run)" in report.summary()
    assert [r["status"] for r in _ledger(tmp_path)] == ["sent", "failed", "failed"]
    retry = FakeTransport()
    _run(nt.WEBHOOK, retry)
    assert [p["incident"]["incident_id"] for _, _, p in retry.calls] == INCIDENTS[1:]


def test_since_respects_the_ledger_window():
    fake = FakeTransport()
    _run(nt.EMAIL, fake, since="2022-01")
    assert fake.calls[0][0] == "[DQ] 2 incident(s) critique(s) ouvert(s) - 2023-01"


# --------------------------------------------------------------------------- SMTP


class FakeSMTP:
    """Stands in for smtplib.SMTP / SMTP_SSL. `fail_on` names the method that raises."""
    instances: list["FakeSMTP"] = []
    fail_on: str | None = None

    def __init__(self, host, port, timeout=None, context=None):
        self.host, self.port, self.timeout, self.context = host, port, timeout, context
        self.actions: list[str] = []
        self.sent = None
        FakeSMTP.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.actions.append("quit")
        return False

    def _maybe_fail(self, name):
        self.actions.append(name)
        if FakeSMTP.fail_on == name:
            raise smtplib.SMTPAuthenticationError(535, b"5.7.8 bad credentials")

    def starttls(self, context=None):
        self._maybe_fail("starttls")

    def login(self, user, password):
        self._maybe_fail("login")

    def send_message(self, msg):
        self._maybe_fail("send_message")
        self.sent = msg


class FakeSMTPSSL(FakeSMTP):
    pass


@pytest.fixture
def smtp(monkeypatch):
    FakeSMTP.instances, FakeSMTP.fail_on = [], None
    monkeypatch.setattr(nt.smtplib, "SMTP", FakeSMTP)
    monkeypatch.setattr(nt.smtplib, "SMTP_SSL", FakeSMTPSSL)
    for k, v in EMAIL_ENV.items():
        monkeypatch.setenv(k, v)
    return FakeSMTP


def test_email_587_uses_starttls_and_attaches(smtp, tmp_path):
    att = tmp_path / "alerts.csv"
    att.write_text("batch_id\n2023-01\n", encoding="utf-8")
    assert nt.send_email("subj", "corps texte", {"attachment": str(att), "html": "<p>corps html</p>"}) is True
    (s,) = smtp.instances
    assert type(s) is FakeSMTP and (s.host, s.port, s.timeout) == ("smtp.example.invalid", 587, 15.0)
    assert s.actions == ["starttls", "login", "send_message", "quit"]
    assert s.sent["To"] == "a@example.invalid, b@example.invalid" and s.sent["Subject"] == "subj"
    assert [p.get_filename() for p in s.sent.iter_attachments()] == ["alerts.csv"]


def test_email_has_both_mime_parts(smtp, tmp_path):
    msg = _digest()
    assert nt.send_email(msg.subject, msg.body, msg.payload) is True
    sent = smtp.instances[0].sent
    plain, html = sent.get_body(("plain",)), sent.get_body(("html",))
    assert sent.get_content_type() == "multipart/alternative"
    assert plain.get_content().strip() and plain.get_content().startswith("3 incidents critiques ouverts")
    assert html.get_content().startswith("<!DOCTYPE html>") and "<style" not in html.get_content()


def test_email_465_uses_smtp_ssl_without_starttls(smtp, monkeypatch):
    monkeypatch.setenv("SMTP_PORT", "465")
    assert nt.send_email("s", "b", {"attachment": None}) is True
    (s,) = smtp.instances
    assert type(s) is FakeSMTPSSL and s.port == 465 and s.actions == ["login", "send_message", "quit"]


def test_smtp_exception_returns_false_and_never_leaks_the_password(smtp, caplog):
    smtp.fail_on = "login"
    with caplog.at_level(logging.WARNING, logger="notify"):
        assert nt.send_email("s", "b", {}) is False
    assert "SMTPAuthenticationError" in caplog.text and "S3CRET-PW" not in caplog.text
    assert smtp.instances[0].actions[-1] == "quit"  # connection closed despite the failure


def test_smtp_connection_refused_returns_false(monkeypatch):
    for k, v in EMAIL_ENV.items():
        monkeypatch.setenv(k, v)

    def refuse(*a, **kw):
        raise ConnectionRefusedError(111, "Connection refused")

    monkeypatch.setattr(nt.smtplib, "SMTP", refuse)
    assert nt.send_email("s", "b", {}) is False


# --------------------------------------------------------------------------- webhook HTTP


def test_webhook_errors_return_false_without_leaking_the_url(monkeypatch, caplog):
    monkeypatch.setenv(nt.ENV_URL, URL)

    def reject(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, io.BytesIO(b""))

    monkeypatch.setattr(nt.urllib.request, "urlopen", reject)
    with caplog.at_level(logging.WARNING, logger="notify"):
        assert nt.send_webhook("s", "b", {"text": "x"}) is False
    assert "HTTP 404" in caplog.text and "SECRET-TOKEN" not in caplog.text

    def refuse(req, timeout):
        raise urllib.error.URLError(ConnectionRefusedError(111, "Connection refused"))

    monkeypatch.setattr(nt.urllib.request, "urlopen", refuse)
    assert nt.send_webhook("s", "b", {"text": "x"}) is False
    assert "SECRET-TOKEN" not in caplog.text


def test_webhook_posts_the_payload_as_json(monkeypatch):
    monkeypatch.setenv(nt.ENV_URL, URL)
    seen = {}

    class Resp:
        status = 204
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def capture(req, timeout):
        seen.update(method=req.get_method(), body=json.loads(req.data), timeout=timeout,
                    ctype=req.get_header("Content-type"))
        return Resp()

    monkeypatch.setattr(nt.urllib.request, "urlopen", capture)
    assert nt.send_webhook("s", "b", {"text": "hello"}) is True
    assert seen == {"method": "POST", "body": {"text": "hello"}, "timeout": 10.0, "ctype": "application/json"}


# --------------------------------------------------------------------------- CLI


def _cli(tmp_path, *extra):
    tables.write_table(tmp_path / "alerts.csv", tables.ALERTS, ALERTS)
    tables.write_table(tmp_path / "anomalies.csv", tables.ANOMALIES, ANOMALIES)
    return ["--alerts", str(tmp_path / "alerts.csv"), "--anomalies", str(tmp_path / "anomalies.csv"),
            "--out", str(tmp_path), *extra]


def test_cli_default_is_dryrun(tmp_path, capsys):
    assert nt.main(_cli(tmp_path)) == 0
    assert capsys.readouterr().out.startswith("Dry run: webhook would send 3 message(s)")


def test_cli_smtp_failure_still_exits_zero(tmp_path, smtp, capsys):
    smtp.fail_on = "send_message"
    assert nt.main(_cli(tmp_path, "--transport", "email")) == 0
    assert "email: 0 of 1 message(s) sent for 3 incident(s), 1 failed" in capsys.readouterr().out
    assert {r["status"] for r in _ledger(tmp_path)} == {"failed"}


def test_cli_email_attaches_the_alerts_table(tmp_path, smtp):
    assert nt.main(_cli(tmp_path, "--transport", "email")) == 0
    sent = smtp.instances[0].sent
    assert sent.get_content_type() == "multipart/mixed"  # alternative (text + html) + attachment
    assert [p.get_filename() for p in sent.iter_attachments()] == ["alerts.csv"]
    assert sent.get_body(("plain",)).get_content().strip() and sent.get_body(("html",)) is not None
    assert "Table complète des alertes en pièce jointe." in sent.get_body(("plain",)).get_content()


def test_cli_incomplete_config_falls_back_and_exits_zero(tmp_path, capsys, monkeypatch):
    monkeypatch.setitem(nt.TRANSPORTS, nt.WEBHOOK, lambda *a: pytest.fail("must not be called"))
    assert nt.main(_cli(tmp_path, "--transport", "webhook")) == 0
    assert "FALLBACK: webhook configuration incomplete, missing ALERT_WEBHOOK_URL" in capsys.readouterr().out


def test_cli_uses_the_transports_registry(tmp_path, monkeypatch):
    fake = FakeTransport()
    monkeypatch.setitem(nt.TRANSPORTS, nt.WEBHOOK, fake)
    monkeypatch.setenv(nt.ENV_URL, URL)
    assert nt.main(_cli(tmp_path, "--transport", "webhook", "--since", "2023-01")) == 0
    assert [p["incident"]["incident_id"] for _, _, p in fake.calls] == ["INC-2023-01"]


@pytest.mark.parametrize("bad", [["--since", "2022-1"], ["--transport", "sms"]])
def test_cli_rejects_bad_arguments(tmp_path, bad):
    with pytest.raises(SystemExit):
        nt.main(_cli(tmp_path, *bad))
