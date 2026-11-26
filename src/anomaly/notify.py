"""Send critical, still-open alerts to a webhook, once each.

Usage:
    python -m anomaly.notify                    # send (or dry-run if no webhook is configured)
    python -m anomaly.notify --since 2022-01    # only alerts that opened at or after 2022-01
    python -m anomaly.notify --force            # resend alerts already sent
    python -m anomaly.notify --dry-run          # never send, even with a webhook configured

Inputs:  exports/alerts.csv (part 3); exports/anomalies.csv, optional, for the latest values.
Outputs: results/notifications/sent.csv     one row per attempt (sent | failed), never rewritten
                                            away: it is what makes a rerun send nothing twice;
         results/notifications/dryrun.jsonl the payloads a dry run would have sent (rewritten).

The webhook URL comes from the ALERT_WEBHOOK_URL environment variable (.env, passed in by
docker compose). It is never logged: a webhook URL usually carries its own credential.
Without it the run is a dry run, so a demo works offline.

Why only critical and still open: a closed alert is history, the dashboard shows it; a warning
is "look at it", not "act now" (docs/03, section 7). A notification interrupts someone.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from common.config import load_settings, path_from_settings
from export import tables

log = logging.getLogger("notify")

ENV_URL = "ALERT_WEBHOOK_URL"
SENT, FAILED = "sent", "failed"

# One row per delivery attempt. Kept as a log rather than one row per alert, so a failure
# followed by a success stays visible.
NOTIFICATIONS = {
    "alert_id": "text",
    "batch_id": "text",
    "severity": "text",
    "status": "text",           # sent | failed
    "attempted_at_utc": "datetime",
    "http_status": "int",       # empty when no response came back (DNS, timeout, refused)
    "error": "text",
}

BATCH_ID = re.compile(r"^\d{4}-\d{2}$")

# (url, payload) -> HTTP status. Raises on transport failure. Tests pass a fake.
Sender = Callable[[str, dict], int]


class DeliveryError(RuntimeError):
    def __init__(self, message: str, http_status: int | None = None):
        super().__init__(message)
        self.http_status = http_status


# --------------------------------------------------------------------------- selection


def _is_true(v) -> bool:
    return str(v).strip().lower() in ("true", "1")


def already_sent(log_rows: list[dict]) -> set[str]:
    return {r["alert_id"] for r in log_rows if r["status"] == SENT}


def select_alerts(alerts: list[dict], sent: set[str], severity: str = "critical",
                  since: str | None = None, force: bool = False) -> list[dict]:
    """Alerts of `severity` that are still open, opened at or after `since`, not yet sent.

    `since` compares against batch_id, the batch where the alert opened: "YYYY-MM" sorts as text.
    """
    return [
        a for a in alerts
        if a["severity"] == severity
        and _is_true(a["still_open"])
        and (since is None or a["batch_id"] >= since)
        and (force or a["alert_id"] not in sent)
    ]


# --------------------------------------------------------------------------- formatting


def index_anomalies(rows: list[dict]) -> dict[tuple, dict]:
    return {(r["batch_id"], r["detector"], r["metric"], r["reference"], r["column"]): r for r in rows}


def _fmt(v) -> str:
    if v in (None, ""):
        return "-"
    x = float(v)
    return f"{x:,.0f}" if abs(x) >= 1000 else f"{x:.4g}"


def _values(alert: dict, batch_id: str, anomalies: dict[tuple, dict]) -> list[str]:
    """One line per metric of the alert at `batch_id`. Merged conditions ("ks+psi") have several."""
    lines = []
    for metric in alert["metric"].split("+"):
        r = anomalies.get((batch_id, alert["source_detector"], metric, alert["reference"], alert["column"]))
        if r is None:
            continue
        # Divergences (psi, ks, js_distance) have no observed/expected, only the score.
        parts = [f"observed {_fmt(r['observed'])}"] if r["observed"] not in (None, "") else []
        parts += [f"expected {_fmt(r['expected'])}"] if r["expected"] not in (None, "") else []
        parts.append(f"score {_fmt(r['score'])}")
        lines.append(f"{metric}: {', '.join(parts)} ({r['severity']})")
    return lines


def build_payload(alert: dict, anomalies: dict[tuple, dict] | None = None) -> dict:
    """A readable `text` (what Slack/Mattermost-style webhooks display) plus the structured alert."""
    anomalies = anomalies or {}
    column = alert["column"] or "(batch level)"
    header = (f"[{alert['severity'].upper()}] Data quality alert — {alert['source_detector']} "
              f"on {column}, open since batch {alert['first_seen']}")
    lines = [
        header,
        f"Severity:  {alert['severity']} (worst reached during the episode)",
        f"Detector:  {alert['source_detector']} (reference: {alert['reference']})",
        f"Column:    {column}",
        f"Metric:    {alert['metric']}",
        f"Batches:   {alert['first_seen']} → {alert['last_seen']} ({alert['batches']} batch(es), still open)",
    ]
    opened = _values(alert, alert["first_seen"], anomalies)
    latest = _values(alert, alert["last_seen"], anomalies) if alert["last_seen"] != alert["first_seen"] else []
    if opened or latest:
        lines += [f"Opened {alert['first_seen']}: {v}" for v in opened]
        lines += [f"Latest {alert['last_seen']}: {v}" for v in latest]
    else:
        # Without anomalies.csv the alert's own message still carries observed, expected and scores.
        lines.append(f"Details:   {alert['message']}")
    lines += [f"Incident:  {alert['incident_id']}", f"Alert id:  {alert['alert_id']}"]
    return {
        "text": "\n".join(lines),
        "alert": {k: alert[k] for k in tables.ALERTS},
    }


# --------------------------------------------------------------------------- delivery


def http_sender(timeout: float) -> Sender:
    def send(url: str, payload: dict) -> int:
        req = urllib.request.Request(
            url, data=json.dumps(payload).encode("utf-8"), method="POST",
            headers={"Content-Type": "application/json", "User-Agent": "dq-observability-notify"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status
        except urllib.error.HTTPError as e:  # 4xx/5xx: a response came back
            raise DeliveryError(f"HTTP {e.code} {e.reason}", e.code) from None
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            # str(e) of a URLError may echo the URL; keep only the reason.
            reason = getattr(e, "reason", e)
            raise DeliveryError(f"{type(e).__name__}: {reason}") from None
    return send


@dataclass
class Report:
    candidates: int = 0
    sent: int = 0
    failed: int = 0
    dry_run: bool = False
    log_rows: list[dict] = field(default_factory=list)

    def summary(self) -> str:
        if self.dry_run:
            return (f"Dry run (no {ENV_URL} configured or --dry-run): {self.candidates} notification(s) "
                    f"would have been sent; payloads in dryrun.jsonl")
        tail = f", {self.failed} failed (will be retried on the next run)" if self.failed else ""
        return f"{self.sent} of {self.candidates} notification(s) sent{tail}"


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def notify(alerts: list[dict], out_dir: Path, url: str | None, sender: Sender | None = None,
           anomalies: list[dict] | None = None, severity: str = "critical",
           since: str | None = None, force: bool = False) -> Report:
    """Select, format and deliver. Never raises on a delivery failure: logs it, records it, carries on."""
    sent_path, dryrun_path = out_dir / "sent.csv", out_dir / "dryrun.jsonl"
    history = tables.read_table(sent_path, NOTIFICATIONS)
    chosen = select_alerts(alerts, already_sent(history), severity, since, force)
    index = index_anomalies(anomalies or [])
    payloads = [(a, build_payload(a, index)) for a in chosen]
    report = Report(candidates=len(chosen), dry_run=not url)

    if report.dry_run:
        out_dir.mkdir(parents=True, exist_ok=True)
        with open(dryrun_path, "w", encoding="utf-8") as f:
            for _, p in payloads:
                f.write(json.dumps(p, ensure_ascii=False) + "\n")
        # Nothing is recorded in sent.csv: a later real run must still send these.
        return report

    assert sender is not None, "a sender is required when a URL is configured"
    for i, (alert, payload) in enumerate(payloads, 1):
        row = {"alert_id": alert["alert_id"], "batch_id": alert["batch_id"], "severity": alert["severity"],
               "attempted_at_utc": _now(), "http_status": "", "error": ""}
        try:
            row["http_status"] = sender(url, payload)
            if not 200 <= int(row["http_status"]) < 300:
                raise DeliveryError(f"unexpected HTTP {row['http_status']}", int(row["http_status"]))
            row["status"] = SENT
            report.sent += 1
            log.info("[%d/%d] sent %s", i, len(payloads), alert["alert_id"])
        except Exception as e:  # noqa: BLE001 — one bad alert must not stop the others
            row["status"] = FAILED
            row["http_status"] = getattr(e, "http_status", None) or row["http_status"] or ""
            row["error"] = str(e)
            report.failed += 1
            log.warning("[%d/%d] failed %s: %s", i, len(payloads), alert["alert_id"], e)
        report.log_rows.append(row)
        # Written after every attempt: an interrupted run must not resend what already went out.
        tables.write_table(sent_path, NOTIFICATIONS, history + report.log_rows)
    return report


# --------------------------------------------------------------------------- CLI


def _batch_id(value: str) -> str:
    if not BATCH_ID.match(value):
        raise argparse.ArgumentTypeError(f"expected a batch id YYYY-MM, got {value!r}")
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    exports = path_from_settings("exports_dir")
    parser.add_argument("--alerts", type=Path, default=exports / "alerts.csv")
    parser.add_argument("--anomalies", type=Path, default=exports / "anomalies.csv")
    parser.add_argument("--out", type=Path, default=path_from_settings("results_dir") / "notifications")
    parser.add_argument("--since", type=_batch_id, help="only alerts opened at or after this batch (YYYY-MM)")
    parser.add_argument("--force", action="store_true", help="resend alerts already sent")
    parser.add_argument("--dry-run", action="store_true", help="never send, even with a webhook configured")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_settings()["notify"]

    if not args.alerts.exists():
        log.error("%s not found: run `make detect` first", args.alerts)
        return 1
    alerts = tables.read_table(args.alerts, tables.ALERTS)
    anomalies = tables.read_table(args.anomalies, tables.ANOMALIES) if args.anomalies.exists() else []
    if not anomalies:
        log.warning("%s not found: messages fall back to the alert text", args.anomalies)

    url = None if args.dry_run else (os.environ.get(ENV_URL) or "").strip() or None
    log.info("%d alerts read; %s", len(alerts), "webhook configured" if url else "dry run")
    report = notify(alerts, args.out, url, http_sender(float(cfg["timeout_seconds"])) if url else None,
                    anomalies, cfg["severity"], args.since, args.force)
    print(report.summary())
    # Non-zero so a scheduler sees the failure; every alert was still attempted.
    return 1 if report.failed else 0


if __name__ == "__main__":
    sys.exit(main())
