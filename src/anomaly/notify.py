"""Notify critical, still-open incidents through a pluggable transport, once per transport.

Usage:
    python -m anomaly.notify                          # dry run: the shape of every transport
    python -m anomaly.notify --transport webhook      # one POST per incident (ALERT_WEBHOOK_URL)
    python -m anomaly.notify --transport email        # one digest e-mail per run (SMTP_*)
    python -m anomaly.notify --since 2022-01          # only incidents opened at or after 2022-01
    python -m anomaly.notify --force                  # resend what was already sent

Inputs:  exports/alerts.csv (part 3); exports/anomalies.csv, optional, for observed/expected values.
Outputs: results/notifications/sent.csv     one row per (incident, transport) attempt; never
                                            rewritten away: it is what stops a rerun resending;
         results/notifications/dryrun.jsonl what each transport would have sent (rewritten).

Transports are callables `send(subject, body, payload) -> bool`, registered in TRANSPORTS. They
never raise: a failure is logged and returned as False, recorded as `failed` in the ledger and
retried on the next run. The run itself exits 0 — a dead mail server must not fail the pipeline.

Configuration comes from the environment only (.env, passed in by docker compose):
    webhook  ALERT_WEBHOOK_URL
    email    SMTP_HOST, SMTP_PORT (default 587), SMTP_USER, SMTP_PASSWORD,
             ALERT_EMAIL_FROM, ALERT_EMAIL_TO (comma-separated)
If the selected transport's configuration is incomplete, the run falls back to a dry run of that
transport and says so. Secrets (webhook URL, SMTP password) are never logged.

Why only critical and still open: a closed alert is history, the dashboard shows it; a warning
is "look at it", not "act now" (docs/03, section 7.1). A notification interrupts someone.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import smtplib
import ssl
import sys
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.message import EmailMessage
from html import escape as esc
from pathlib import Path

from common.config import load_settings, path_from_settings
from export import tables

log = logging.getLogger("notify")

DRYRUN, WEBHOOK, EMAIL = "dryrun", "webhook", "email"
REAL_TRANSPORTS = (WEBHOOK, EMAIL)
SENT, FAILED = "sent", "failed"

ENV_URL = "ALERT_WEBHOOK_URL"
REQUIRED_ENV = {
    WEBHOOK: (ENV_URL,),
    EMAIL: ("SMTP_HOST", "SMTP_USER", "SMTP_PASSWORD", "ALERT_EMAIL_FROM", "ALERT_EMAIL_TO"),
}
DEFAULT_SMTP_PORT = 587
SMTPS_PORT = 465               # implicit TLS; every other port uses SMTP + STARTTLS
MAX_ATTACHMENT_BYTES = 1024 * 1024

# One row per (incident, transport) delivery attempt. A log, not a state table: a failure
# followed by a success stays visible. Dedup key: (incident_id, batch_id, transport).
NOTIFICATIONS = {
    "incident_id": "text",
    "batch_id": "text",         # batch where the incident opened
    "transport": "text",        # webhook | email
    "alert_count": "int",
    "alert_ids": "text",        # ";"-joined, for the audit trail
    "status": "text",           # sent | failed
    "attempted_at_utc": "datetime",
}

BATCH_ID = re.compile(r"^\d{4}-\d{2}$")

# Each score column of anomalies.csv means something different; never call them all "z".
SCORE_LABEL = {"psi": "PSI", "ks": "KS D", "js_distance": "JS distance"}

Transport = Callable[[str, str, dict], bool]

# Where the ledger and the dry-run file live. None = results/notifications/ from settings.yml.
NOTIFY_DIR: Path | None = None


def notify_dir() -> Path:
    return NOTIFY_DIR or path_from_settings("results_dir") / "notifications"


def _settings() -> dict:
    return load_settings()["notify"]


# --------------------------------------------------------------------------- configuration


def missing_config(transport: str, env: Mapping[str, str]) -> list[str]:
    """Names of the environment variables the transport needs but does not have."""
    missing = [k for k in REQUIRED_ENV.get(transport, ()) if not env.get(k, "").strip()]
    if transport == EMAIL:
        port = env.get("SMTP_PORT", "").strip()
        if port and not port.isdigit():
            missing.append("SMTP_PORT (not an integer)")
    return missing


def _recipients(env: Mapping[str, str]) -> list[str]:
    return [a.strip() for a in env.get("ALERT_EMAIL_TO", "").split(",") if a.strip()]


# --------------------------------------------------------------------------- selection


def _is_true(v) -> bool:
    return str(v).strip().lower() in ("true", "1")


def select_alerts(alerts: list[dict], severity: str = "critical", since: str | None = None) -> list[dict]:
    """Alerts of `severity` still open, opened at or after `since` ("YYYY-MM" sorts as text)."""
    return [a for a in alerts
            if a["severity"] == severity and _is_true(a["still_open"])
            and (since is None or a["batch_id"] >= since)]


@dataclass
class Incident:
    incident_id: str
    batch_id: str
    alerts: list[dict]

    @property
    def key(self) -> tuple[str, str]:
        return self.incident_id, self.batch_id


def group_incidents(alerts: list[dict]) -> list[Incident]:
    """Alerts sharing an incident_id opened on the same batch: one root cause, one message."""
    groups: dict[str, Incident] = {}
    for a in alerts:
        inc = groups.setdefault(a["incident_id"], Incident(a["incident_id"], a["batch_id"], []))
        inc.alerts.append(a)
    return sorted(groups.values(), key=lambda i: (i.batch_id, i.incident_id))


def already_sent(ledger: list[dict]) -> set[tuple[str, str, str]]:
    return {(r["incident_id"], r["batch_id"], r["transport"]) for r in ledger if r["status"] == SENT}


def pending(incidents: list[Incident], ledger: list[dict], transport: str, force: bool) -> list[Incident]:
    done = set() if force else already_sent(ledger)
    return [i for i in incidents if (*i.key, transport) not in done]


# --------------------------------------------------------------------------- formatting


def index_anomalies(rows: list[dict]) -> dict[tuple, dict]:
    return {(r["batch_id"], r["detector"], r["metric"], r["reference"], r["column"]): r for r in rows}


def _fmt(v) -> str:
    if v in (None, ""):
        return "-"
    x = float(v)
    return f"{x:,.0f}" if abs(x) >= 1000 else f"{x:.4g}"


def _score_label(metric: str, reference: str) -> str:
    if metric in SCORE_LABEL:
        return SCORE_LABEL[metric]
    if reference == "rolling":
        return "z-score (robust)"
    if reference == "baseline":
        return "deviation"
    return "score"


def _measure(alert: dict, batch_id: str, anomalies: dict[tuple, dict]) -> list[str]:
    """One line per metric of the alert at `batch_id`; merged conditions ("ks+psi") have several."""
    lines = []
    for metric in alert["metric"].split("+"):
        r = anomalies.get((batch_id, alert["source_detector"], metric, alert["reference"], alert["column"]))
        if r is None:
            continue
        has_obs = r["observed"] not in (None, "")
        values = f"observed {_fmt(r['observed'])}" if has_obs else ""
        values += f" vs expected {_fmt(r['expected'])}" if r["expected"] not in (None, "") else ""
        score = f"{_score_label(metric, alert['reference'])} {_fmt(r['score'])}"
        lines.append(f"{metric}: " + (f"{values}, {score}" if values else score) + f" ({r['severity']})")
    return lines


def incident_block(inc: Incident, anomalies: dict[tuple, dict]) -> str:
    detectors = sorted({a["source_detector"] for a in inc.alerts})
    last = max(a["last_seen"] for a in inc.alerts)
    lines = [
        f"{inc.incident_id} — opened at batch {inc.batch_id}, {len(inc.alerts)} critical alert(s), still open",
        f"  Batches:   {inc.batch_id} → {last}",
        f"  Detectors: {', '.join(detectors)}",
    ]
    for a in inc.alerts:
        target = f"{a['metric']} of {a['column']}" if a["column"] else f"{a['metric']} (batch level)"
        lines.append(f"  - {a['source_detector']} / {target}, reference {a['reference']}, "
                     f"{a['first_seen']} → {a['last_seen']} ({a['batches']} batch(es))")
        opened = _measure(a, a["first_seen"], anomalies)
        latest = _measure(a, a["last_seen"], anomalies) if a["last_seen"] != a["first_seen"] else []
        lines += [f"      opened {a['first_seen']}: {m}" for m in opened]
        lines += [f"      latest {a['last_seen']}: {m}" for m in latest]
        if not opened and not latest:
            # Without anomalies.csv the alert's own message still carries values and scores.
            lines.append(f"      {a['message']}")
    return "\n".join(lines)


@dataclass
class Message:
    subject: str
    body: str
    payload: dict
    incidents: list[Incident]


def webhook_messages(incidents: list[Incident], anomalies: dict[tuple, dict]) -> list[Message]:
    """One POST per incident: `text` for Slack/Mattermost-style hooks, the alerts for machines."""
    out = []
    for inc in incidents:
        subject = f"[DQ] Critical incident {inc.incident_id} open since batch {inc.batch_id}"
        body = incident_block(inc, anomalies)
        payload = {
            "text": f"{subject}\n{body}",
            "incident": {"incident_id": inc.incident_id, "batch_id": inc.batch_id,
                         "alerts": [{k: a[k] for k in tables.ALERTS} for a in inc.alerts]},
        }
        out.append(Message(subject, body, payload, [inc]))
    return out


# ---- e-mail digest (French) ------------------------------------------------------------------
# One view model, rendered twice (text/plain and text/html), so the two parts cannot disagree.
# The plain-text part is the source of truth: tests and the dry-run record read it.
# Identifiers (columns, detectors, metrics, references) are never translated.

SEVERITY_ORDER = ("none", "info", "warning", "critical")
SEVERITY_FR = {"critical": "critique", "warning": "avertissement", "info": "info", "none": "aucun"}
# Explicit background AND text colour: a client that inverts colours in dark mode keeps contrast.
# info has no colour of its own: it is not an alerting level, the neutral chip is enough.
CHIP_COLOURS = {"critical": ("#FDE7E7", "#8B1A1A"), "warning": ("#FDF3E0", "#8A5A00"),
                "info": ("#EEF1F4", "#44515E"), "none": ("#EEF1F4", "#44515E")}
SCORE_FR = {"psi": "PSI", "ks": "KS", "js_distance": "JS"}
# The metric each detector measures when it measures only one: naming it again is repetition.
IMPLIED_METRIC = {"completeness_drift": "missing_rate", "distribution_drift": "ks+psi",
                  "categorical_drift": "js_distance", "volume": "row_count", "score_drop": "global_score"}

FONT = "-apple-system,'Segoe UI',Roboto,Helvetica,Arial,sans-serif"
MONO = "ui-monospace,SFMono-Regular,Consolas,'Liberation Mono',monospace"
INK, MUTED, RULE = "#1a1a1a", "#5a6472", "#e3e6ea"
NBSP = " "


def _fr(v, signed: bool = False) -> str:
    """French number: decimal comma, no-break-space thousands, at most 4 decimals."""
    x = float(v)
    if abs(x) >= 1000:
        return (f"{x:+,.0f}" if signed else f"{x:,.0f}").replace(",", NBSP)
    s = f"{x:+.4f}" if signed else f"{x:.4f}"
    s = s.rstrip("0").rstrip(".")
    return s.replace(".", ",")


def _plural(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


@dataclass
class ValueLine:
    batch: str
    observed: str       # empty for divergences (PSI, KS, JS): they have no observed value
    expected: str
    score: str          # "écart +0,6428", "PSI 0,31   KS 0,22"
    severity: str
    label: str = ""     # "pire" on the worst batch's line


@dataclass
class AlertView:
    leader: str         # column name; the metric for batch-level alerts
    detector: str
    reference: str
    batches: int
    lines: list[ValueLine]


@dataclass
class IncidentView:
    incident_id: str
    opened: str
    last: str
    columns: list[str]
    detectors: list[str]
    alerts: list[AlertView]
    severity: str       # worst alert severity: what the incident is notified as

    @property
    def span(self) -> str:
        return self.opened if self.opened == self.last else f"{self.opened} → {self.last}"


def _score_fr(metric: str, reference: str, value) -> str:
    if metric in SCORE_FR:
        return f"{SCORE_FR[metric]} {_fr(value)}"
    if reference == "rolling":
        return f"z {_fr(value, signed=True)}"
    if reference == "baseline":
        return f"écart {_fr(value, signed=True)}"
    return f"score {_fr(value)}"


def _level(severity: str) -> int:
    return SEVERITY_ORDER.index(severity) if severity in SEVERITY_ORDER else 0


def _rows_at(alert: dict, batch_id: str, anomalies: dict[tuple, dict]) -> list[dict]:
    """The alert's evaluations at one batch: one row, or one per metric of a merged condition."""
    return [r for m in alert["metric"].split("+")
            if (r := anomalies.get((batch_id, alert["source_detector"], m, alert["reference"], alert["column"])))]


def _value_line(alert: dict, batch_id: str, anomalies: dict[tuple, dict], label: str = "") -> ValueLine | None:
    rows = _rows_at(alert, batch_id, anomalies)
    if not rows:
        return None
    with_obs = next((r for r in rows if r["observed"] not in (None, "")), None)
    observed = _fr(with_obs["observed"]) if with_obs else ""
    expected = _fr(with_obs["expected"]) if with_obs and with_obs["expected"] not in (None, "") else ""
    scores = "   ".join(_score_fr(r["metric"], alert["reference"], r["score"])
                        for r in rows if r["score"] not in (None, ""))
    worst = max((r["severity"] for r in rows), key=_level)
    return ValueLine(batch_id, observed, expected, scores, worst, label)


def worst_batch(alert: dict, batches: dict[str, dict[str, dict]]) -> str | None:
    """The episode's worst batch, chosen as anomaly.detect.build_alerts chooses it.

    Per batch, the worst of the merged metrics; then the EARLIEST scored batch of
    [first_seen, last_seen] at the highest level, so "pire" names the batch the alert's
    severity came from.
    """
    metrics = alert["metric"].split("+")
    best, best_level = None, -1
    for b in sorted(batches):
        if not alert["first_seen"] <= b <= alert["last_seen"]:
            continue
        rows = [batches[b][m] for m in metrics if m in batches[b] and batches[b][m]["status"] == "scored"]
        if rows and (level := max(_level(r["severity"]) for r in rows)) > best_level:
            best, best_level = b, level
    return best


def _series(anomalies: dict[tuple, dict]) -> dict[tuple, dict[str, dict[str, dict]]]:
    """(detector, reference, column) -> batch -> metric -> row: one pass, then one lookup per alert."""
    out: dict[tuple, dict[str, dict[str, dict]]] = {}
    for (b, d, m, ref, col), row in anomalies.items():
        out.setdefault((d, ref, col), {}).setdefault(b, {})[m] = row
    return out


def _alert_view(alert: dict, anomalies: dict[tuple, dict], series: dict[tuple, dict]) -> AlertView:
    leader = alert["column"] or alert["metric"]
    detector = alert["source_detector"]
    if IMPLIED_METRIC.get(detector) != alert["metric"] and alert["column"]:
        detector = f"{detector} ({alert['metric']})"  # e.g. schema_drift (type_changed)
    first, last = alert["first_seen"], alert["last_seen"]
    worst = worst_batch(alert, series.get((alert["source_detector"], alert["reference"], alert["column"]), {}))
    # Chronological: first, worst (only when it is neither of the others), latest.
    wanted = [(first, "")]
    if worst not in (None, first, last):
        wanted.append((worst, "pire"))
    if last != first:
        wanted.append((last, ""))
    lines = [v for b, label in wanted if (v := _value_line(alert, b, anomalies, label))]
    return AlertView(leader, detector, alert["reference"], int(alert["batches"]), lines)


def unevidenced(views: list[IncidentView]) -> list[str]:
    """Incidents whose notified severity no value line in their block shows."""
    return [v.incident_id for v in views
            if not any(x.severity == v.severity for a in v.alerts for x in a.lines)]


def digest_views(incidents: list[Incident], anomalies: dict[tuple, dict]) -> list[IncidentView]:
    """Newest incident first: the reader acts on what just broke. Alerts by column name."""
    series = _series(anomalies)
    views = []
    for inc in sorted(incidents, key=lambda i: (i.batch_id, i.incident_id), reverse=True):
        alerts = sorted((_alert_view(a, anomalies, series) for a in inc.alerts), key=lambda v: v.leader)
        views.append(IncidentView(
            inc.incident_id, inc.batch_id, max(a["last_seen"] for a in inc.alerts),
            [a.leader for a in alerts], sorted({a["source_detector"] for a in inc.alerts}), alerts,
            max((a["severity"] for a in inc.alerts), key=_level)))
    # Rule: an incident's severity is always shown by at least one line of its block. It can only
    # fail when anomalies.csv is missing or older than alerts.csv; warn, never block the digest.
    for incident_id in unevidenced(views):
        log.warning("%s: no value line shows its severity; is exports/anomalies.csv up to date "
                    "with alerts.csv (rerun `make detect`)?", incident_id)
    return views


def _header(views: list[IncidentView]) -> str:
    n_alerts = sum(len(v.alerts) for v in views)
    return (f"{_plural(len(views), 'incident critique ouvert', 'incidents critiques ouverts')} · "
            f"{_plural(n_alerts, 'alerte', 'alertes')} · données jusqu'au lot {max(v.last for v in views)}")


def _footer(attached: bool) -> str:
    # Only claim an attachment that is actually there (absent or >= 1 MB: not attached).
    return "dq-observability — make notify." + (" Table complète des alertes en pièce jointe." if attached else "")


def _clip(names: list[str], width: int = 36) -> str:
    """Plain-text table cell: as many names as fit, then "+N". The detail blocks list them all."""
    out = ""
    for i, name in enumerate(names):
        candidate = f"{out}, {name}" if out else name
        rest = len(names) - i - 1
        if len(candidate) + (len(f" +{rest}") if rest else 0) > width and out:
            return f"{out} +{len(names) - i}"
        out = candidate
    return out


def _sev_text(sev: str) -> str:
    return SEVERITY_FR.get(sev, sev).upper() if sev == "critical" else SEVERITY_FR.get(sev, sev)


def _value_cells(line: ValueLine, wo: int, we: int) -> str:
    return f"{line.observed:<{wo}} / réf {line.expected:<{we}}" if line.observed else ""


def render_digest_text(views: list[IncidentView], attached: bool) -> str:
    head = ["Incident", "Ouvert depuis", "Colonnes", "Détecteurs", "Alertes"]
    rows = [[v.incident_id, v.opened, _clip(v.columns), _clip(v.detectors), str(len(v.alerts))] for v in views]
    widths = [max(len(r[c]) for r in [head, *rows]) for c in range(len(head))]
    table = ["   ".join(cell.ljust(w) for cell, w in zip(r, widths)).rstrip() for r in [head, *rows]]

    blocks = []
    for v in views:
        out = [f"{v.incident_id} · {_plural(len(v.alerts), 'alerte', 'alertes')} · {v.span}"]
        for a in v.alerts:
            out.append(f"  {a.leader} · {a.detector} vs {a.reference} · {_plural(a.batches, 'lot', 'lots')}")
            if not a.lines:
                out.append("      valeurs indisponibles (aucune ligne dans exports/anomalies.csv)")
                continue
            wo = max(len(x.observed) for x in a.lines)
            we = max(len(x.expected) for x in a.lines)
            cols = [[f"{x.batch} {x.label}".strip(), _value_cells(x, wo, we), x.score, _sev_text(x.severity)]
                    for x in a.lines]
            cw = [max(len(c[i]) for c in cols) for i in range(4)]
            for c in cols:
                out.append("      " + "   ".join(cell.ljust(w) for cell, w in zip(c, cw) if w).rstrip())
        blocks.append("\n".join(out))
    return "\n\n".join([_header(views), "\n".join(table), *blocks, _footer(attached)]) + "\n"


def _chip(sev: str) -> str:
    bg, fg = CHIP_COLOURS.get(sev, CHIP_COLOURS["none"])
    return (f'<span style="background:{bg};color:{fg};padding:1px 6px;border-radius:3px;'
            f'font-family:{FONT};font-size:11px;white-space:nowrap;">{esc(SEVERITY_FR.get(sev, sev))}</span>')


def render_digest_html(views: list[IncidentView], attached: bool, title: str) -> str:
    """Inline styles and tables only: clients strip <style>, and many ignore flexbox and grid."""
    td = f"padding:4px 10px 4px 0;border-bottom:1px solid {RULE};vertical-align:top;"
    th = f"padding:4px 10px 4px 0;border-bottom:1px solid {RULE};text-align:left;font-weight:600;font-size:12px;color:{MUTED};"
    mono = f"font-family:{MONO};font-size:12px;"
    summary = "".join(
        f'<tr><td style="{td}font-weight:600;white-space:nowrap;">{esc(v.incident_id)}</td>'
        f'<td style="{td}{mono}white-space:nowrap;">{esc(v.opened)}</td>'
        f'<td style="{td}">{esc(", ".join(v.columns))}</td>'
        f'<td style="{td}">{esc(", ".join(v.detectors))}</td>'
        f'<td style="{td}{mono}text-align:right;">{len(v.alerts)}</td></tr>'
        for v in views)
    head = "".join(f'<th style="{th}{"text-align:right;" if h == "Alertes" else ""}">{h}</th>'
                   for h in ("Incident", "Ouvert depuis", "Colonnes", "Détecteurs", "Alertes"))

    blocks = []
    for v in views:
        rows = [f'<tr><td style="padding:14px 0 6px;border-top:1px solid {RULE};">'
                f'<div style="font-size:15px;font-weight:600;">{esc(v.incident_id)}</div>'
                f'<div style="font-size:13px;color:{MUTED};padding-top:2px;">'
                f'{esc(_plural(len(v.alerts), "alerte", "alertes"))} · {esc(v.span)}</div></td></tr>']
        for a in v.alerts:
            if a.lines:
                cell = f"padding:1px 14px 1px 0;{mono}color:{INK};white-space:nowrap;"
                values = "".join(
                    f'<tr><td style="{cell}">{esc(x.batch)}'
                    + (f' <span style="color:{MUTED};">{esc(x.label)}</span>' if x.label else "")
                    + '</td>'
                    + (f'<td style="{cell}">{esc(x.observed)} / réf {esc(x.expected)}</td>'
                       if any(y.observed for y in a.lines) else "")
                    + f'<td style="{cell}">{esc(x.score)}</td><td style="padding:1px 0;">{_chip(x.severity)}</td></tr>'
                    for x in a.lines)
                detail = (f'<table role="presentation" cellpadding="0" cellspacing="0" '
                          f'style="margin:3px 0 0 14px;">{values}</table>')
            else:
                detail = (f'<div style="font-size:12px;color:{MUTED};padding:3px 0 0 14px;">'
                          f'valeurs indisponibles (aucune ligne dans exports/anomalies.csv)</div>')
            rows.append(
                f'<tr><td style="padding:4px 0 8px;">'
                f'<div style="font-size:13px;font-weight:600;">{esc(a.leader)} '
                f'<span style="font-weight:400;color:{MUTED};">· {esc(a.detector)} vs {esc(a.reference)} · '
                f'{esc(_plural(a.batches, "lot", "lots"))}</span></div>{detail}</td></tr>')
        blocks.append("".join(rows))

    return (
        '<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8">'
        f'<meta name="viewport" content="width=device-width"><title>{esc(title)}</title></head>'
        '<body style="margin:0;padding:0;background:#ffffff;">'
        '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#ffffff;">'
        '<tr><td align="center" style="padding:16px;">'
        '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
        f'style="max-width:680px;margin:0 auto;font-family:{FONT};color:{INK};text-align:left;">'
        f'<tr><td style="padding:0 0 12px;font-size:16px;font-weight:600;">{esc(_header(views))}</td></tr>'
        '<tr><td style="padding:0 0 18px;">'
        f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="font-size:13px;color:{INK};">'
        f'<tr>{head}</tr>{summary}</table></td></tr>'
        + "".join(blocks)
        + f'<tr><td style="padding:14px 0 0;border-top:1px solid {RULE};font-size:12px;color:{MUTED};">'
        f'{esc(_footer(attached))}</td></tr>'
        '</table></td></tr></table></body></html>'
    )


def email_messages(incidents: list[Incident], anomalies: dict[tuple, dict],
                   alerts_path: Path | None) -> list[Message]:
    """ONE digest per run: an inbox is not a chat channel, ten mails for one run is noise."""
    if not incidents:
        return []
    latest = max(i.batch_id for i in incidents)
    subject = f"[DQ] {len(incidents)} incident(s) critique(s) ouvert(s) - {latest}"
    attachment = None
    if alerts_path is not None and alerts_path.is_file() and alerts_path.stat().st_size < MAX_ATTACHMENT_BYTES:
        attachment = str(alerts_path)
    views = digest_views(incidents, anomalies)
    text = render_digest_text(views, attachment is not None)
    payload = {"incidents": [v.incident_id for v in views], "attachment": attachment,
               "html": render_digest_html(views, attachment is not None, subject)}
    return [Message(subject, text, payload, incidents)]


def build_messages(transport: str, incidents: list[Incident], anomalies: dict[tuple, dict],
                   alerts_path: Path | None) -> list[Message]:
    if transport == WEBHOOK:
        return webhook_messages(incidents, anomalies)
    return email_messages(incidents, anomalies, alerts_path)


def dryrun_record(transport: str, msg: Message, env: Mapping[str, str]) -> dict:
    """Exactly what `transport` would have sent, minus the secrets (URL, password)."""
    if transport == WEBHOOK:
        return {"transport": WEBHOOK, **msg.payload}
    att = msg.payload.get("attachment")
    return {
        "transport": EMAIL,
        "from": env.get("ALERT_EMAIL_FROM", "").strip() or None,
        "to": _recipients(env),
        "subject": msg.subject,
        "body_text": msg.body,
        "body_html": msg.payload.get("html"),
        "attachment": {"filename": Path(att).name, "bytes": Path(att).stat().st_size} if att else None,
        "incidents": msg.payload["incidents"],
    }


# --------------------------------------------------------------------------- transports


class DeliveryError(RuntimeError):
    pass


def _post_json(url: str, payload: dict, timeout: float) -> int:
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"), method="POST",
        headers={"Content-Type": "application/json", "User-Agent": "dq-observability-notify"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        raise DeliveryError(f"HTTP {e.code} {e.reason}") from None
    except (urllib.error.URLError, OSError) as e:
        # str() of a URLError can echo the URL, which carries the webhook's token: reason only.
        raise DeliveryError(f"{type(e).__name__}: {getattr(e, 'reason', e)}") from None


def send_webhook(subject: str, body: str, payload: dict) -> bool:
    url = os.environ.get(ENV_URL, "").strip()
    if not url:
        log.warning("webhook: %s is not set", ENV_URL)
        return False
    try:
        status = _post_json(url, payload, float(_settings()["timeout_seconds"]))
        if not 200 <= status < 300:
            raise DeliveryError(f"unexpected HTTP {status}")
        return True
    except Exception as e:  # noqa: BLE001 — a transport never raises
        log.warning("webhook: delivery failed: %s", e)
        return False


def send_email(subject: str, body: str, payload: dict) -> bool:
    env = os.environ
    try:
        if missing := missing_config(EMAIL, env):
            raise DeliveryError(f"incomplete configuration, missing {', '.join(missing)}")
        host, port = env["SMTP_HOST"].strip(), int(env.get("SMTP_PORT", "").strip() or DEFAULT_SMTP_PORT)
        msg = EmailMessage()
        msg["Subject"], msg["From"], msg["To"] = subject, env["ALERT_EMAIL_FROM"].strip(), ", ".join(_recipients(env))
        # multipart/alternative: clients that cannot or will not render HTML show the text part.
        msg.set_content(body)
        if html_body := payload.get("html"):
            msg.add_alternative(html_body, subtype="html")
        if att := payload.get("attachment"):
            p = Path(att)
            msg.add_attachment(p.read_bytes(), maintype="text", subtype="csv", filename=p.name)

        timeout = float(_settings()["smtp_timeout_seconds"])
        context = ssl.create_default_context()
        if port == SMTPS_PORT:
            server = smtplib.SMTP_SSL(host, port, timeout=timeout, context=context)
        else:
            server = smtplib.SMTP(host, port, timeout=timeout)
        with server:
            if port != SMTPS_PORT:
                # Never send the password in clear: STARTTLS on every non-SMTPS port.
                server.starttls(context=context)
            server.login(env["SMTP_USER"].strip(), env["SMTP_PASSWORD"])
            server.send_message(msg)
        return True
    except Exception as e:  # noqa: BLE001 — a transport never raises
        log.warning("email: delivery failed: %s: %s", type(e).__name__, e)
        return False


def send_dryrun(subject: str, body: str, payload: dict) -> bool:
    """Append the record to dryrun.jsonl. The caller truncates the file at the start of a run."""
    try:
        path = notify_dir() / "dryrun.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(payload, ensure_ascii=False) + "\n")
        return True
    except Exception as e:  # noqa: BLE001
        log.warning("dryrun: could not write %s", e)
        return False


TRANSPORTS: dict[str, Transport] = {DRYRUN: send_dryrun, WEBHOOK: send_webhook, EMAIL: send_email}


def _call(transports: Mapping[str, Transport], name: str, msg_subject: str, msg_body: str, payload: dict) -> bool:
    # Belt and braces: the built-in transports never raise, a substituted one might.
    try:
        return bool(transports[name](msg_subject, msg_body, payload))
    except Exception as e:  # noqa: BLE001
        log.warning("%s: transport raised %s: %s", name, type(e).__name__, e)
        return False


# --------------------------------------------------------------------------- run


@dataclass
class Outcome:
    transport: str
    incidents: int = 0
    messages: int = 0
    sent: int = 0      # messages delivered
    failed: int = 0


@dataclass
class Report:
    requested: str
    effective: str
    fallback: str = ""   # why a real transport fell back to a dry run
    outcomes: list[Outcome] = field(default_factory=list)

    def summary(self) -> str:
        parts = []
        for o in self.outcomes:
            if self.effective == DRYRUN:
                parts.append(f"{o.transport} would send {o.messages} message(s) for {o.incidents} incident(s)")
            elif not o.messages:
                parts.append(f"{o.transport}: nothing new to send")
            else:
                tail = f", {o.failed} failed (will be retried on the next run)" if o.failed else ""
                parts.append(f"{o.transport}: {o.sent} of {o.messages} message(s) sent "
                             f"for {o.incidents} incident(s){tail}")
        text = "; ".join(parts)
        if self.effective != DRYRUN:
            return text
        head = f"Dry run (FALLBACK: {self.fallback})" if self.fallback else "Dry run"
        return f"{head}: {text}; records in {notify_dir() / 'dryrun.jsonl'}"


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def notify(alerts: list[dict], transport: str = DRYRUN, anomalies: list[dict] | None = None,
           alerts_path: Path | None = None, severity: str = "critical", since: str | None = None,
           force: bool = False, env: Mapping[str, str] | None = None,
           transports: Mapping[str, Transport] | None = None) -> Report:
    """Select, group, format and deliver. Never raises on a delivery failure."""
    env = os.environ if env is None else env
    transports = TRANSPORTS if transports is None else transports
    report = Report(requested=transport, effective=transport)

    if transport != DRYRUN:
        if missing := missing_config(transport, env):
            report.effective = DRYRUN
            report.fallback = f"{transport} configuration incomplete, missing {', '.join(missing)}"
            log.warning("%s; falling back to a dry run", report.fallback)

    ledger_path = notify_dir() / "sent.csv"
    ledger = tables.read_table(ledger_path, NOTIFICATIONS)
    incidents = group_incidents(select_alerts(alerts, severity, since))
    index = index_anomalies(anomalies or [])
    # A dry run of "dryrun" shows every real transport; a fallback shows the one that was asked for.
    shapes = list(REAL_TRANSPORTS) if transport == DRYRUN else [transport]

    if report.effective == DRYRUN:
        dry = notify_dir() / "dryrun.jsonl"
        dry.parent.mkdir(parents=True, exist_ok=True)
        dry.write_text("", encoding="utf-8")
        for shape in shapes:
            todo = pending(incidents, ledger, shape, force)
            msgs = build_messages(shape, todo, index, alerts_path)
            for m in msgs:
                _call(transports, DRYRUN, m.subject, m.body, dryrun_record(shape, m, env))
            report.outcomes.append(Outcome(shape, len(todo), len(msgs)))
        # Nothing goes to the ledger: a later real run must still send these.
        return report

    todo = pending(incidents, ledger, transport, force)
    msgs = build_messages(transport, todo, index, alerts_path)
    outcome = Outcome(transport, len(todo), len(msgs))
    new_rows: list[dict] = []
    for n, m in enumerate(msgs, 1):
        ok = _call(transports, transport, m.subject, m.body, m.payload)
        outcome.sent += ok
        outcome.failed += not ok
        ids = ", ".join(i.incident_id for i in m.incidents)
        log.info("[%d/%d] %s %s: %s", n, len(msgs), transport, "sent" if ok else "FAILED", ids)
        new_rows += [{
            "incident_id": i.incident_id, "batch_id": i.batch_id, "transport": transport,
            "alert_count": len(i.alerts), "alert_ids": ";".join(a["alert_id"] for a in i.alerts),
            "status": SENT if ok else FAILED, "attempted_at_utc": _now(),
        } for i in m.incidents]
        # Written after every message: an interrupted run must not resend what already went out.
        tables.write_table(ledger_path, NOTIFICATIONS, ledger + new_rows)
    report.outcomes.append(outcome)
    return report


# --------------------------------------------------------------------------- CLI


def _batch_id(value: str) -> str:
    if not BATCH_ID.match(value):
        raise argparse.ArgumentTypeError(f"expected a batch id YYYY-MM, got {value!r}")
    return value


def main(argv: list[str] | None = None) -> int:
    global NOTIFY_DIR
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    exports = path_from_settings("exports_dir")
    parser.add_argument("--transport", choices=sorted(TRANSPORTS), default=DRYRUN)
    parser.add_argument("--alerts", type=Path, default=exports / "alerts.csv")
    parser.add_argument("--anomalies", type=Path, default=exports / "anomalies.csv")
    parser.add_argument("--out", type=Path, default=None, help="ledger and dry-run directory")
    parser.add_argument("--since", type=_batch_id, help="only incidents opened at or after this batch (YYYY-MM)")
    parser.add_argument("--force", action="store_true", help="resend what this transport already sent")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if args.out is not None:
        NOTIFY_DIR = args.out

    if not args.alerts.exists():
        log.error("%s not found: run `make detect` first", args.alerts)
        return 1
    try:
        alerts = tables.read_table(args.alerts, tables.ALERTS)
        anomalies = tables.read_table(args.anomalies, tables.ANOMALIES) if args.anomalies.exists() else []
        if not anomalies:
            log.warning("%s not found: messages fall back to the alert text", args.anomalies)
        log.info("%d alerts read; transport %s", len(alerts), args.transport)
        report = notify(alerts, args.transport, anomalies, args.alerts, _settings()["severity"],
                        args.since, args.force)
    except tables.SchemaMismatch as e:  # e.g. a ledger written by an older version
        log.error("%s", e)
        return 1
    print(report.summary())
    # Delivery failures are in the ledger and retried next run; they do not fail the run.
    return 0


if __name__ == "__main__":
    sys.exit(main())
