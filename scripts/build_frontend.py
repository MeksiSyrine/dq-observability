#!/usr/bin/env python3
"""Generate the pipeline explorer, frontend/index.html, from the project's real artefacts.

    python3 scripts/build_frontend.py            # = make frontend
    python3 scripts/build_frontend.py --check    # exit 1 if frontend/index.html is stale

Standard library only, run on the host like scripts/verify.py: no container, no network.

The page answers "what does the system do, and what does it produce" with the artefacts
themselves — tables, one curve, one bar chart, the rendered e-mail, the dashboard captures.
Every number is read from a file (exports/, results/, config/). A missing or unreadable source
makes its card say "non calculé": the generator neither invents nor crashes.

Deterministic by construction: no timestamp, no absolute path, no random id, sorted JSON.
Two runs on the same files give identical bytes, which is what lets scripts/verify.py detect
a page that is stale with respect to the exports.

The parse_* functions turn the output of the four whitelisted commands into tables. They are
shared with scripts/serve_frontend.py, so a live run and a recorded result render the same way.
"""
from __future__ import annotations

import argparse
import csv
import html
import json
import re
import shutil
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VERSION = "v1.1"
NA = "non calculé"
HIGHLIGHT_BATCH = "2020-07"     # the Source1 outage: the month the demo is built around
LOW_COVERAGE = 0.5              # same threshold as src/rules/run.py
SCREENSHOTS = ("page1_overview.png", "page2_rules.png", "page3_alerts.png", "page4_explainability.png")

SEV_RULE = {"critical": "critique", "major": "majeure", "minor": "mineure"}
SEV_ANOM = {"critical": "critique", "warning": "avertissement", "info": "info", "none": "aucun"}


# =========================================================================== formatting

def esc(value) -> str:
    return html.escape(str(value), quote=True)


def fr_int(n) -> str:
    return f"{int(n):,}".replace(",", " ")


def fr_dec(x, digits: int) -> str:
    return f"{float(x):.{digits}f}".replace(".", ",")


def fr_pct(x, digits: int = 1) -> str:
    return f"{100 * float(x):.{digits}f}".replace(".", ",") + " %"


def plural(n: int, one: str, many: str) -> str:
    return f"{fr_int(n)} {one if n == 1 else many}"


def compact(x):
    """4 significant digits for embedded anomaly values: enough to read, a third of the bytes."""
    if x in (None, ""):
        return None
    v = float(x)
    return 0 if v == 0 else float(f"{v:.4g}")


# =========================================================================== YAML subset
# config/*.yml are read with the standard library only. This parser covers exactly what the
# project's YAML uses: top-level keys, nested block mappings, lists of flow mappings (possibly
# spanning lines) or of block mappings, quoted and plain scalars. Scalars stay strings.

def _strip_comment(line: str) -> str:
    quote = None
    for i, ch in enumerate(line):
        if quote:
            if ch == quote:
                quote = None
        elif ch in "\"'":
            quote = ch
        elif ch == "#" and (i == 0 or line[i - 1] in " \t"):
            return line[:i].rstrip()
    return line.rstrip()


class _Flow:
    def __init__(self, text: str):
        self.s, self.i = text, 0

    def _ws(self):
        while self.i < len(self.s) and self.s[self.i] in " \t\r\n":
            self.i += 1

    def _peek(self) -> str:
        self._ws()
        if self.i >= len(self.s):
            raise ValueError(f"unexpected end of flow value: {self.s!r}")
        return self.s[self.i]

    def value(self):
        c = self._peek()
        if c == "{":
            return self._mapping()
        if c == "[":
            return self._sequence()
        if c in "\"'":
            return self._quoted()
        start = self.i
        while self.i < len(self.s) and self.s[self.i] not in ",]}":
            self.i += 1
        return self.s[start:self.i].strip()

    def _quoted(self) -> str:
        quote, out = self.s[self.i], []
        self.i += 1
        while self.s[self.i] != quote:
            if quote == '"' and self.s[self.i] == "\\":
                self.i += 1
            out.append(self.s[self.i])
            self.i += 1
        self.i += 1
        return "".join(out)

    def _mapping(self) -> dict:
        self.i += 1
        out = {}
        while self._peek() != "}":
            start = self.i
            while self.s[self.i] != ":":
                self.i += 1
            key = self.s[start:self.i].strip()
            self.i += 1
            out[key] = self.value()
            if self._peek() == ",":
                self.i += 1
        self.i += 1
        return out

    def _sequence(self) -> list:
        self.i += 1
        out = []
        while self._peek() != "]":
            out.append(self.value())
            if self._peek() == ",":
                self.i += 1
        self.i += 1
        return out


def _inline(text: str):
    text = text.strip()
    return _Flow(text).value() if text[:1] in "{[\"'" else text


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _block(lines: list[str]):
    base = _indent(lines[0])
    if not lines[0].lstrip().startswith("- "):
        out = {}
        for line in lines:
            if _indent(line) != base:
                raise ValueError(f"unsupported nesting: {line!r}")
            key, _, rest = line.strip().partition(":")
            out[key.strip()] = _inline(rest)
        return out
    items: list[list[str]] = []
    for line in lines:
        if _indent(line) == base and line.lstrip().startswith("- "):
            items.append([line.lstrip()[2:]])
        else:
            items[-1].append(line)
    out = []
    for item in items:
        if item[0].lstrip().startswith("{"):
            out.append(_Flow(" ".join(part.strip() for part in item)).value())
        else:
            mapping = {}
            for part in item:
                key, _, rest = part.strip().partition(":")
                mapping[key.strip()] = _inline(rest)
            out.append(mapping)
    return out


def load_yaml_subset(text: str) -> dict:
    lines = [ln for ln in (_strip_comment(raw) for raw in text.splitlines()) if ln.strip()]
    root, i = {}, 0
    while i < len(lines):
        if _indent(lines[i]) != 0:
            raise ValueError(f"unexpected indentation: {lines[i]!r}")
        key, _, rest = lines[i].partition(":")
        i += 1
        if rest.strip():
            root[key.strip()] = _inline(rest)
            continue
        block = []
        while i < len(lines) and _indent(lines[i]) > 0:
            block.append(lines[i])
            i += 1
        root[key.strip()] = _block(block) if block else None
    return root


# =========================================================================== loading

def _warn(message: str) -> None:
    print(f"build_frontend: {message}", file=sys.stderr)


def read_csv(path: Path) -> list[dict] | None:
    try:
        with open(path, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))
    except OSError:
        return None


def read_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def read_jsonl(path: Path) -> list | None:
    try:
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    except (OSError, ValueError):
        return None


def read_junit(path: Path) -> dict | None:
    try:
        root = ET.parse(path).getroot()
    except (OSError, ET.ParseError):
        return None
    suites = [root] if root.tag == "testsuite" else root.findall("testsuite")
    if not suites:
        return None
    total = {k: sum(int(s.get(k, 0)) for s in suites) for k in ("tests", "failures", "errors", "skipped")}
    return total


class Sources:
    """Every input of the page. An attribute is None when its file is absent or unreadable."""

    def __init__(self, root: Path):
        self.root = root
        ex, res = root / "exports", root / "results"
        self.schema = self._yaml(root / "config" / "schema.yml", "columns")
        self.catalogue = self._catalogue(root / "config" / "rules.yml")
        self.conversion = read_json(res / "conversion_stats.json")
        self.batches = read_csv(ex / "batch_metrics.csv")
        self.rule_results = read_csv(ex / "rule_results.csv")
        self.anomalies = read_csv(ex / "anomalies.csv")
        self.alerts = read_csv(ex / "alerts.csv")
        self.profiling = read_csv(res / "profiling" / "columns.csv")
        self.overview = read_json(res / "profiling" / "overview.json")
        self.dryrun = read_jsonl(res / "notifications" / "dryrun.jsonl")
        self.sent = read_csv(res / "notifications" / "sent.csv")
        self.stream = read_json(res / "streaming" / "verify_report.json")
        self.tests = read_junit(res / "tests" / "junit.xml")
        self.verify = read_json(res / "verify" / "summary.json")
        month = HIGHLIGHT_BATCH
        scores = read_json(res / "rules" / month / "scores.json")
        rows = read_csv(res / "rules" / month / "rule_results.csv")
        self.rules_month = {"scores": scores, "rows": rows} if scores and rows else None
        shots = [root / "dashboard" / name for name in SCREENSHOTS]
        self.screenshots = [p for p in shots if p.is_file()] or None

    @staticmethod
    def _yaml(path: Path, key: str):
        try:
            return load_yaml_subset(path.read_text(encoding="utf-8")).get(key)
        except (OSError, ValueError, IndexError) as e:
            _warn(f"{path.name}: {e}")
            return None

    @staticmethod
    def _catalogue(path: Path) -> dict | None:
        try:
            doc = load_yaml_subset(path.read_text(encoding="utf-8"))
            dims = [(name, d.get("label", name), float(d["weight"])) for name, d in doc["dimensions"].items()]
            sev = {k: float(v) for k, v in doc["severity_weights"].items()}
            rules = []
            for r in doc["rules"]:
                cols = r.get("columns") or ([r["column"]] if "column" in r else [])
                rules.append({"id": r["id"], "type": r["type"], "dimension": r["dimension"],
                              "severity": r["severity"], "columns": cols})
            if len({r["id"] for r in rules}) != len(rules):
                raise ValueError("duplicate rule id")
            return {"dimensions": dims, "severity_weights": sev, "rules": rules}
        except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError) as e:
            _warn(f"{path.name}: {e}")
            return None


# =========================================================================== command outputs
# Shape shared by the parsers, the recorded results and the page's renderer:
#   {"tables": [{"title", "columns": [[label, is_number]], "rows": [[cell, ...]]}], "notes": [str]}

def _result(tables=None, notes=None) -> dict:
    return {"tables": tables or [], "notes": notes or []}


VERIFY_LINE = re.compile(r"^\[\s*(ok|FAIL|skip)\s*\]\s(.*)$")
VERIFY_TOTAL = re.compile(r"^(\d+) passed, (\d+) failed, (\d+) skipped")
VERIFY_STATE = {"ok": "OK", "FAIL": "ÉCHEC", "skip": "ignoré", "PASS": "OK", "SKIP": "ignoré"}


def _verify_table(rows) -> dict:
    # Third flag: a status column (coloured dot before the label).
    return {"title": "Contrôles", "columns": [["État", False, True], ["Contrôle", False], ["Détail", False]],
            "rows": [[VERIFY_STATE.get(s, s), n, d] for s, n, d in rows]}


def parse_verify(stdout: str) -> dict:
    rows, notes = [], []
    for line in stdout.splitlines():
        m = VERIFY_LINE.match(line)
        if m:
            parts = re.split(r"\s{2,}", m.group(2).strip(), maxsplit=1)
            rows.append((m.group(1), parts[0], parts[1] if len(parts) > 1 else ""))
        t = VERIFY_TOTAL.match(line.strip())
        if t:
            notes.append(f"{t.group(1)} réussis, {t.group(2)} en échec, {t.group(3)} ignorés")
    return _result([_verify_table(rows)] if rows else [], notes)


NOTIFY_DRY = re.compile(r"(webhook|email) would send (\d+) message\(s\) for (\d+) incident\(s\)")
NOTIFY_SENT = re.compile(r"(webhook|email): (\d+) of (\d+) message\(s\) sent for (\d+) incident\(s\)(?:, (\d+) failed)?")
NOTIFY_NONE = re.compile(r"(webhook|email): nothing new to send")
NOTIFY_FALLBACK = re.compile(r"FALLBACK: ([^)]*)\)")
NOTIFY_COLUMNS = [["Transport", False], ["Messages", True], ["Incidents", True], ["Résultat", False, True]]


def parse_notify(stdout: str) -> dict:
    rows, notes = [], []
    for m in NOTIFY_DRY.finditer(stdout):
        rows.append([m.group(1), m.group(2), m.group(3), "simulé — rien n'est sorti"])
    for m in NOTIFY_SENT.finditer(stdout):
        failed = int(m.group(5) or 0)
        rows.append([m.group(1), f"{m.group(2)} / {m.group(3)}", m.group(4),
                     f"{failed} en échec, retenté au prochain lancement" if failed else "envoyé"])
    for m in NOTIFY_NONE.finditer(stdout):
        rows.append([m.group(1), "0", "0", "rien de nouveau : déjà envoyé (registre sent.csv)"])
    fb = NOTIFY_FALLBACK.search(stdout)
    if fb:
        notes.append(f"Repli en mode à blanc : {fb.group(1)}")
    return _result([{"title": "Notification", "columns": NOTIFY_COLUMNS, "rows": rows}] if rows else [], notes)


RM_HEADER = re.compile(r"=== Quality rules — batch (\S+) \(([\d,]+) records\) ===")
RM_GLOBAL = re.compile(r"Global score: ([\d.]+)")
RULE_COLUMNS = [["Règle", False], ["Dimension", False], ["Sévérité", False], ["Échecs", True],
                ["Évalués", True], ["Couverture", True], ["Conformité", True]]


def _rule_row(rule_id, dim, sev, failed, evaluated, coverage, conformity) -> list:
    return [rule_id, dim, SEV_RULE.get(sev, sev), fr_int(failed), fr_int(evaluated),
            fr_pct(coverage), fr_dec(conformity, 4)]


def parse_rules_month(stdout: str) -> dict:
    """Parse rules.run.format_summary: a header, a dimension table, then two rule sections,
    each introduced by its title line and ended by a blank line."""
    notes, dims, sections = [], [], {"fail": [], "low": []}
    mode = None
    for line in stdout.splitlines():
        s = line.strip()
        h = RM_HEADER.search(s)
        if h:
            notes.append(f"Lot {h.group(1)} : {h.group(2).replace(',', chr(0x202f))} enregistrements")
            continue
        g = RM_GLOBAL.search(s)
        if g:
            notes.append(f"Score global : {fr_dec(g.group(1), 4)}")
            continue
        if not s:
            mode = None
            continue
        if s.startswith("dimension "):
            mode = "dims"
            continue
        if s.startswith("Rules with failures"):
            mode = "fail"
            continue
        if s.startswith("Low coverage"):
            mode = "low"
            continue
        if s.startswith("rule_id"):
            continue
        parts = s.split()
        if mode == "dims" and len(parts) >= 5:
            dims.append([parts[0], parts[1].replace(".", ","), parts[2].replace(".", ","),
                         parts[3].replace(",", " "), parts[4].replace(".", ",").replace("%", " %")])
        elif mode in ("fail", "low") and len(parts) >= 7:
            failed, evaluated = parts[3].replace(",", ""), parts[4].replace(",", "")
            coverage = float(parts[5].rstrip("%")) / 100
            sections[mode].append(_rule_row(parts[0], parts[1], parts[2], failed, evaluated, coverage, parts[6]))
    tables = []
    if dims:
        tables.append({"title": "Dimensions", "columns": [["Dimension", False], ["Score", True], ["Poids", True],
                                                          ["Enregistrements touchés", True], ["Part", True]],
                       "rows": dims})
    if sections["fail"]:
        tables.append({"title": "Règles en échec", "columns": RULE_COLUMNS, "rows": sections["fail"]})
    if sections["low"]:
        tables.append({"title": f"Couverture faible (< {fr_pct(LOW_COVERAGE, 0)} du lot évalué)",
                       "columns": RULE_COLUMNS, "rows": sections["low"]})
    return _result(tables, notes)


PARSERS = {"verify": parse_verify, "notify_dryrun": parse_notify,
           "notify_email": parse_notify, "rules_month": parse_rules_month}


def recorded_results(src: Sources) -> dict:
    """What each button shows when nothing can be executed: the last result saved on disk."""
    out = {}
    if src.verify:
        rows = [(c["status"], c["name"], c["detail"]) for c in src.verify.get("checks", [])]
        hidden = src.verify.get("total", len(rows)) - len(rows)
        out["verify"] = _result([_verify_table(rows)], [
            f"Dernier make verify enregistré : {src.verify.get('total', len(rows))} contrôles"
            + (f", dont {hidden} propres au dépôt git ou à cette page, non reproduits ici" if hidden else "")])
    if src.dryrun is not None:
        counts = {}
        for rec in src.dryrun:
            t = rec.get("transport", "?")
            n_inc = len(rec.get("incidents", [])) if t == "email" else 1
            m, i = counts.get(t, (0, 0))
            counts[t] = (m + 1, i + n_inc)
        rows = [[t, str(m), str(i), "simulé — rien n'est sorti"] for t, (m, i) in sorted(counts.items())]
        out["notify_dryrun"] = _result([{"title": "Notification", "columns": NOTIFY_COLUMNS, "rows": rows}],
                                       ["Dernier mode à blanc enregistré (results/notifications/dryrun.jsonl)"])
    if src.sent is not None:
        attempts = {}
        for r in src.sent:
            if r.get("transport") == "email":
                key = r.get("attempted_at_utc", "")
                ok, failed = attempts.get(key, (0, 0))
                attempts[key] = (ok + (r.get("status") == "sent"), failed + (r.get("status") != "sent"))
        rows = [[ts.replace("T", " ").replace("Z", " UTC"), str(ok + failed), "envoyé" if not failed else f"{failed} en échec"]
                for ts, (ok, failed) in sorted(attempts.items())]
        out["notify_email"] = _result(
            [{"title": "Envois email enregistrés (results/notifications/sent.csv)",
              "columns": [["Envoi", False], ["Incidents", True], ["Résultat", False, True]], "rows": rows}] if rows else [],
            [] if rows else ["Aucun envoi email enregistré."])
    if src.rules_month:
        out["rules_month"] = _recorded_rules_month(src)
    return out


def _recorded_rules_month(src: Sources) -> dict:
    scores, rows = src.rules_month["scores"], src.rules_month["rows"]
    total = int(scores["batch_row_count"])
    lower = set(scores.get("records_affected_lower_bound", []))
    weights = {name: w for name, _, w in src.catalogue["dimensions"]} if src.catalogue else {}
    dims = []
    for dim, score in scores["dimensions"].items():
        affected = int(scores["records_affected"][dim])
        dims.append([dim, fr_dec(score, 4), fr_dec(weights[dim], 2) if dim in weights else "—",
                     (">=" if dim in lower else "") + fr_int(affected), fr_pct(affected / total) if total else "—"])

    def row(r):
        return _rule_row(r["rule_id"], r["dimension"], r["severity"], r["failed_count"], r["evaluated_count"],
                         float(r["coverage"]), r["conformity_rate"])

    failing = sorted((r for r in rows if int(r["failed_count"]) > 0), key=lambda r: (-int(r["failed_count"]), r["rule_id"]))
    low = sorted((r for r in rows if float(r["coverage"]) < LOW_COVERAGE), key=lambda r: (float(r["coverage"]), r["rule_id"]))
    tables = [{"title": "Dimensions", "columns": [["Dimension", False], ["Score", True], ["Poids", True],
                                                 ["Enregistrements touchés", True], ["Part", True]], "rows": dims}]
    if failing:
        tables.append({"title": "Règles en échec", "columns": RULE_COLUMNS, "rows": [row(r) for r in failing]})
    if low:
        tables.append({"title": f"Couverture faible (< {fr_pct(LOW_COVERAGE, 0)} du lot évalué)",
                       "columns": RULE_COLUMNS, "rows": [row(r) for r in low]})
    return _result(tables, [f"Lot {scores['batch_id']} : {fr_int(total)} enregistrements",
                            f"Score global : {fr_dec(scores['global_score'], 4)}",
                            f"Résultat enregistré (results/rules/{scores['batch_id']}/)"])


# =========================================================================== SVG charts

def _nice_max(v: float) -> float:
    if v <= 0:
        return 1.0
    exp = 10 ** (len(str(int(v))) - 1)
    for m in (1, 2, 2.5, 5, 10):
        if m * exp >= v:
            return m * exp
    return 10 * exp


def svg_volume(labels: list[str], values: list[int]) -> str:
    W, H, L, R, T, B = 1040, 250, 64, 10, 22, 30
    vmax = _nice_max(max(values))
    pw, ph = W - L - R, H - T - B
    bw = pw / len(values)
    out = [f'<svg class="chart" viewBox="0 0 {W} {H}" role="img" '
           f'aria-label="Volume par lot, {len(values)} lots">']
    for k in range(5):
        v = vmax * k / 4
        y = T + ph - ph * k / 4
        out.append(f'<line class="grid" x1="{L}" x2="{W - R}" y1="{y:.1f}" y2="{y:.1f}"/>'
                   f'<text class="tick" x="{L - 6}" y="{y + 4:.1f}" text-anchor="end">{fr_int(v)}</text>')
    for i, (lab, v) in enumerate(zip(labels, values)):
        h = ph * v / vmax
        x = L + i * bw
        cls = "bar hl" if lab == HIGHLIGHT_BATCH else "bar"
        out.append(f'<rect class="{cls}" x="{x + 0.6:.1f}" y="{T + ph - h:.1f}" width="{max(bw - 1.2, 0.5):.1f}" '
                   f'height="{h:.1f}"><title>{esc(lab)} : {fr_int(v)} lignes</title></rect>')
        if lab.endswith("-01"):
            out.append(f'<text class="tick" x="{x + bw / 2:.1f}" y="{H - 10}" text-anchor="start">{esc(lab[:4])}</text>')
        if lab == HIGHLIGHT_BATCH:
            # Above the tallest bar nearby: the highlighted month is a trough, its neighbours are taller.
            near = max(values[max(0, i - 4):i + 5])
            out.append(f'<text class="note" x="{x + bw / 2:.1f}" y="{T + ph - ph * near / vmax - 8:.1f}" '
                       f'text-anchor="middle">{esc(lab)} · {fr_int(v)}</text>')
    out.append("</svg>")
    return "".join(out)


def svg_score(labels: list[str], values: list[float]) -> str:
    W, H, L, R, T, B = 1040, 260, 64, 14, 24, 30
    lo, hi = min(values), max(values)
    pad = (hi - lo) * 0.12 or 0.01
    lo, hi = lo - pad, hi + pad
    pw, ph = W - L - R, H - T - B
    step = pw / max(len(values) - 1, 1)

    def xy(i, v):
        return L + i * step, T + ph * (hi - v) / (hi - lo)

    out = [f'<svg class="chart" id="score-chart" viewBox="0 0 {W} {H}" role="img" '
           f'aria-label="Score global par lot, {len(values)} lots">']
    for k in range(5):
        v = lo + (hi - lo) * k / 4
        y = T + ph - ph * k / 4
        out.append(f'<line class="grid" x1="{L}" x2="{W - R}" y1="{y:.1f}" y2="{y:.1f}"/>'
                   f'<text class="tick" x="{L - 6}" y="{y + 4:.1f}" text-anchor="end">{fr_dec(v, 3)}</text>')
    for i, lab in enumerate(labels):
        if lab.endswith("-01"):
            out.append(f'<text class="tick" x="{xy(i, lo)[0]:.1f}" y="{H - 10}" text-anchor="start">{esc(lab[:4])}</text>')
    pts = " ".join(f"{x:.1f},{y:.1f}" for x, y in (xy(i, v) for i, v in enumerate(values)))
    out.append(f'<polyline class="line" points="{pts}"/>')
    for i, (lab, v) in enumerate(zip(labels, values)):
        x, y = xy(i, v)
        cls = "pt hl" if lab == HIGHLIGHT_BATCH else "pt"
        out.append(f'<circle class="{cls}" data-i="{i}" cx="{x:.1f}" cy="{y:.1f}" r="3.2"/>'
                   f'<circle class="hit" data-i="{i}" cx="{x:.1f}" cy="{y:.1f}" r="8">'
                   f'<title>{esc(lab)} : {fr_dec(v, 4)}</title></circle>')
        if lab == HIGHLIGHT_BATCH:
            out.append(f'<text class="note" x="{x:.1f}" y="{y + 18:.1f}" text-anchor="middle">'
                       f'{esc(lab)} · {fr_dec(v, 4)}</text>')
    out.append("</svg>")
    return "".join(out)


# =========================================================================== HTML pieces

def state_class(text) -> str:
    """ok (green) / bad (red) / skip (grey) for a status cell. Same rule as stateClass() in the JS."""
    t = str(text).lower()
    if any(k in t for k in ("échec", "écart", "fail", "mismatch")):
        return "bad"
    if t in ("ok", "sent", "envoyé", "pass"):
        return "ok"
    return "skip"


def status_dot(text) -> str:
    # A dot AND the label: the state never depends on colour alone.
    return f'<span class="st st-{state_class(text)}" aria-hidden="true"></span>'


def table(columns: list[tuple[str, bool]], rows: list[list], cls: str = "", status: int | None = None) -> str:
    """`status`: index of a status column, whose cells get a coloured dot before the label."""
    head = "".join(f'<th class="{"num" if num else ""}">{esc(c)}</th>' for c, num in columns)
    body = "".join("<tr>" + "".join(
        f'<td class="{"num" if columns[k][1] else ""}">{status_dot(v) if k == status else ""}{esc(v)}</td>'
        for k, v in enumerate(r)) + "</tr>" for r in rows)
    return f'<div class="tw"><table class="{cls}"><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'


def na(what: str = "") -> str:
    return f'<p class="na">{NA}{(" — " + esc(what)) if what else ""}</p>'


def code(text: str) -> str:
    return f"<code>{esc(text)}</code>"


def run_button(run_id: str, label: str) -> str:
    return (f'<button type="button" class="run-btn" data-run="{run_id}">'
            f'<span class="when-live">Exécuter</span><span class="when-static">Résultat enregistré</span> · '
            f'{esc(label)}</button>')


def run_out(run_id: str) -> str:
    return f'<div class="run-out" data-run-out="{run_id}" hidden></div>'


# =========================================================================== the ten steps

def step_raw(src: Sources) -> tuple[str, str]:
    if not src.schema:
        return NA, na("config/schema.yml")
    rows = [[c.get("source", ""), c.get("name", ""), c.get("type", "")] for c in src.schema]
    conv = src.conversion
    if conv and "contract_columns_missing" in conv and "columns_not_in_contract" in conv:
        missing, extra = conv["contract_columns_missing"], conv["columns_not_in_contract"]
        verdict = ("En-tête réel confronté au contrat : <strong>identique</strong> — aucune colonne du contrat "
                   "absente du CSV, aucune colonne du CSV hors contrat (results/conversion_stats.json)."
                   if not missing and not extra else
                   f"En-tête réel confronté au contrat : <strong>différent</strong> — absentes : "
                   f"{esc(', '.join(missing)) or 'aucune'} ; hors contrat : {esc(', '.join(extra)) or 'aucune'}.")
    else:
        verdict = f"Confrontation de l'en-tête au contrat : {NA} (results/conversion_stats.json)."
    body = (f'<p>{verdict}</p>'
            + table([("Nom source", False), ("Nom normalisé", False), ("Type attendu", False)], rows, "compact"))
    return f"{len(rows)} colonnes · contrat", body


def step_bronze(src: Sources) -> tuple[str, str]:
    if not src.batches:
        return NA, na("exports/batch_metrics.csv")
    labels = [b["batch_id"] for b in src.batches]
    values = [int(b["row_count"]) for b in src.batches]
    total = sum(values)
    body = (svg_volume(labels, values)
            + f'<p class="caption">{plural(len(labels), "lot", "lots")} · {fr_int(total)} lignes · '
              f'source : <code>exports/batch_metrics.csv</code> (row_count)</p>'
            + f'<details><summary>Les {len(labels)} lots et leur nombre de lignes</summary>'
            + table([("Lot", False), ("Lignes", True)], [[lab, fr_int(v)] for lab, v in zip(labels, values)], "compact")
            + "</details>")
    return f"{len(labels)} lots · {fr_int(total)} lignes", body


def step_profile(src: Sources) -> tuple[str, str]:
    if not src.profiling:
        return NA, na("results/profiling/columns.csv")
    cols = sorted(src.profiling, key=lambda r: (-float(r["missing_rate"]), r["column"]))
    rows = [[r["column"], r["expected_type"], fr_int(r["missing_count"]), fr_pct(r["missing_rate"]),
             fr_int(r.get("unreadable_count") or 0)] for r in cols]
    ov = src.overview
    if ov and "duplicates" in ov:
        d = ov["duplicates"]
        facts = (f'{plural(int(d["duplicate_ids"]), "identifiant dupliqué", "identifiants dupliqués")} · '
                 f'{plural(int(d["duplicate_rows"]), "ligne dupliquée", "lignes dupliquées")} · '
                 f'{plural(int(ov.get("records_without_period", 0)), "start_time illisible", "start_time illisibles")} '
                 f'(results/profiling/overview.json)')
        card = f'{int(d["duplicate_rows"])} doublon · {len(cols)} colonnes'
    else:
        facts, card = f"Doublons : {NA}", f"{len(cols)} colonnes"
    body = (f"<p>{facts}</p>"
            + table([("Colonne", False), ("Type", False), ("Manquants", True), ("Taux", True), ("Illisibles", True)],
                    rows, "compact")
            + '<p class="caption">Triées par taux de manquants décroissant, sur l\'ensemble du jeu de données.</p>')
    return card, body


def step_rules(src: Sources) -> tuple[str, str]:
    if not (src.catalogue and src.rule_results):
        return NA, na("config/rules.yml ou exports/rule_results.csv")
    n = len(src.catalogue["rules"])
    low = min(src.rule_results, key=lambda r: (float(r["coverage"]), r["batch_id"], r["rule_id"]))
    body = ('<div class="controls"><label>Lot <select id="rules-batch"></select></label>'
            '<span class="hint">Tri par couverture croissante ; cliquer un en-tête pour trier.</span></div>'
            f'<p class="caption">Lot ouvert par défaut : celui de la plus faible couverture du jeu — '
            f'<code>{esc(low["rule_id"])}</code>, {fr_pct(low["coverage"], 2)} en {esc(low["batch_id"])}.</p>'
            '<div id="rules-table"></div>'
            '<h4>Exécuter sur un mois</h4>' + run_out("rules_month"))
    return f"{n} règles · {fr_int(len(src.rule_results))} résultats", body


def step_score(src: Sources) -> tuple[str, str]:
    if not (src.batches and src.catalogue):
        return NA, na("exports/batch_metrics.csv")
    labels = [b["batch_id"] for b in src.batches]
    values = [float(b["global_score"]) for b in src.batches]
    dims = src.catalogue["dimensions"]
    sevw = src.catalogue["severity_weights"]
    weights = " / ".join(fr_dec(w, 2) for _, _, w in dims)
    body = (svg_score(labels, values)
            + f'<p class="caption">Poids des dimensions : {esc(weights)} '
              f'({esc(", ".join(label for _, label, _ in dims))}) · sévérités '
              f'{esc(" / ".join(fr_int(v) for v in sevw.values()))} '
              f'({esc(", ".join(SEV_RULE.get(k, k) for k in sevw))}). Cliquer un point pour le détail du lot.</p>'
            + '<div id="score-detail"></div>')
    return f"{len(dims)} dimensions · {len(labels)} scores", body


def step_detect(src: Sources) -> tuple[str, str]:
    if not src.anomalies:
        return NA, na("exports/anomalies.csv")
    body = ('<div class="controls"><label>Lot <select id="detect-batch"></select></label>'
            '<label>Référence <select id="detect-ref"><option value="">toutes</option></select></label>'
            '<label><input type="checkbox" id="detect-all"> inclure les évaluations normales</label></div>'
            '<div id="detect-table"></div>')
    return f"{fr_int(len(src.anomalies))} évaluations", body


def step_alerts(src: Sources) -> tuple[str, str]:
    if src.alerts is None:
        return NA, na("exports/alerts.csv")
    incidents = {a["incident_id"] for a in src.alerts}
    end_lat = sorted({a["incident_id"] for a in src.alerts if a["column"] == "end_lat"})
    body = ('<div class="controls"><label>Sévérité <select id="alerts-sev"><option value="">toutes</option>'
            '<option value="critical">critique</option><option value="warning">avertissement</option></select></label>'
            '<label>État <select id="alerts-open"><option value="">toutes</option><option value="1">ouvertes</option>'
            '<option value="0">fermées</option></select></label>'
            '<label><input type="checkbox" id="alerts-group" checked> grouper par incident</label></div>'
            f'<p class="caption"><span class="hl-chip">end_lat</span> apparaît dans '
            f'{plural(len(end_lat), "incident distinct", "incidents distincts")} (lignes surlignées).</p>'
            '<div id="alerts-table"></div>')
    return f"{len(src.alerts)} alertes · {len(incidents)} incidents", body


def step_notify(src: Sources) -> tuple[str, str]:
    parts, card = [], NA
    email = next((r for r in (src.dryrun or []) if r.get("transport") == "email"), None)
    hooks = [r for r in (src.dryrun or []) if r.get("transport") == "webhook"]
    if email and email.get("body_html"):
        parts.append(f'<p><button type="button" class="open-email">Ouvrir l\'email</button> '
                     f'<span class="mono">{esc(email.get("subject", ""))}</span></p>'
                     '<p class="caption">Rendu depuis <code>body_html</code> de results/notifications/dryrun.jsonl : '
                     'aucun réseau, aucune boîte mail. Les adresses ne sont pas reprises ici.</p>')
    else:
        parts.append(na("email : aucun enregistrement email dans results/notifications/dryrun.jsonl"))
    if hooks:
        items = "".join(
            f'<details class="inner"><summary>{esc(h.get("incident", {}).get("incident_id", "?"))}</summary>'
            f'<pre>{esc(json.dumps({k: v for k, v in h.items() if k != "transport"}, indent=2, ensure_ascii=False))}</pre></details>'
            for h in hooks)
        parts.append(f'<details><summary>{plural(len(hooks), "charge utile", "charges utiles")} webhook (JSON)</summary>{items}</details>')
        card = f"{plural(len(hooks), 'incident critique', 'incidents critiques')} ouverts"
    if src.sent is not None:
        rows = [[r.get("incident_id", ""), r.get("batch_id", ""), r.get("transport", ""), r.get("alert_count", ""),
                 r.get("status", ""), r.get("attempted_at_utc", "")] for r in src.sent]
        parts.append("<h4>Registre <code>results/notifications/sent.csv</code></h4>"
                     + table([("Incident", False), ("Lot", False), ("Transport", False), ("Alertes", True),
                              ("Statut", False), ("Tentative (UTC)", False)], rows, "compact", status=4))
    else:
        parts.append(na("results/notifications/sent.csv"))
    parts.append("<h4>Exécuter</h4>" + run_out("notify_dryrun") + run_out("notify_email"))
    return card, "".join(parts)


def step_dashboard(src: Sources) -> tuple[str, str]:
    if not src.screenshots:
        return NA, na("dashboard/*.png")
    figs = "".join(
        f'<figure><button type="button" class="shot" data-src="assets/{esc(p.name)}" data-alt="{esc(p.stem)}">'
        f'<img src="assets/{esc(p.name)}" alt="{esc(p.stem)}" loading="lazy"></button>'
        f'<figcaption>{esc(p.stem.replace("_", " "))}</figcaption></figure>' for p in src.screenshots)
    return f"{len(src.screenshots)} pages", f'<div class="shots">{figs}</div>'


def step_streaming(src: Sources) -> tuple[str, str]:
    rep = src.stream
    if not rep:
        return NA, na("results/streaming/verify_report.json — lancer make stream-verify")
    verdict = ("<strong>Identique</strong> : le moteur est indifférent au transport sur ce mois."
               if rep.get("verdict") else "<strong>Écart détecté</strong> : voir les lignes en échec.")
    checks = [[c["name"], c["batch"], c["stream"], "OK" if c["ok"] else "ÉCART", c["note"]] for c in rep.get("checks", [])]
    rules = [[c["name"], c["batch"], c["stream"], "OK" if c["ok"] else "ÉCART", c["note"]] for c in rep.get("rules", [])]
    cols = [("Contrôle", False), ("Lot", True), ("Flux", True), ("Résultat", False), ("", False)]
    body = (f'<p>{verdict} Lot {esc(rep.get("batch_id", "?"))}, '
            f'{plural(int(rep.get("microbatches") or 0), "micro-lot", "micro-lots")}. '
            f'Lu depuis <code>results/streaming/verify_report.json</code> ; jamais relancé depuis cette page.</p>'
            + table(cols, checks, "compact", status=3)
            + f'<details><summary>failed_count des {len(rules)} règles, lot et flux côte à côte</summary>'
            + table([("Règle", False), ("Lot", True), ("Flux", True), ("Résultat", False), ("", False)], rules,
                    "compact", status=3)
            + "</details>")
    card = "lot = flux" if rep.get("verdict") else "écart lot / flux"
    if rep.get("microbatches"):
        card += f" · {rep['microbatches']} micro-lots"
    return card, body


# The fixed texts. "decision" is supplied by the project's author and reproduced verbatim.
STEPS = [
    {"id": "raw", "num": 1, "step": step_raw, "cmd": "dépôt manuel dans data/raw/",
     "role": "Le CSV d'origine, tel que publié.",
     "io": "data/raw/US_Accidents_*.csv → —",
     "decision": "Le contrat <code>config/schema.yml</code> est confronté à l'en-tête réel du fichier avant toute "
                 "lecture. Un contrat non vérifié n'est pas un contrat.",
     "doc": "docs/00 §4 · docs/01 §3"},
    {"id": "bronze", "num": 2, "step": step_bronze, "cmd": "make convert",
     "role": "Conversion en Parquet partitionné, sans perte ni interprétation.",
     "io": "data/raw/ → data/bronze/ (partitionné start_year / start_month)",
     "decision": "<strong>Toutes les colonnes sont stockées en texte.</strong> Typer à l'ingestion transforme une "
                 "valeur mal formée en <code>NULL</code> et rend la conformité de format indistinguable de la "
                 "complétude. Le re-typage masque ses propres défauts.",
     "doc": "docs/00 §3.3"},
    {"id": "profile", "num": 3, "step": step_profile, "cmd": "make profile",
     "role": "Statistiques par colonne, doublons, sentinelles, profil de référence.",
     "io": "data/bronze/ → results/profiling/, exports/attribute_completeness.csv",
     "decision": "Hachage de ligne protégé contre les <code>NULL</code> — <code>xxhash64</code> donne la même "
                 "empreinte à <code>(NULL,'x')</code> et <code>('x',NULL)</code>. Et l'écart interquartile est "
                 "écarté comme détecteur d'aberrations : sur <code>severity</code>, Q1 = Q3 = 2, les bornes valent "
                 "[2, 2] et 20,33 % des enregistrements seraient signalés.",
     "doc": "docs/01 §5, §7"},
    {"id": "rules", "num": 4, "step": step_rules, "cmd": "make pipeline",
     "run": ("rules_month", "make rules-month YEAR=2020 MONTH=7"),
     "role": "Évaluation du catalogue déclaratif.",
     "io": "data/bronze/ + config/rules.yml → exports/rule_results.csv",
     "decision": "Une passe Spark <strong>par règle</strong> (580,4 s) plutôt qu'une passe groupée unique (82,5 s). "
                 "Sept fois plus lent, et assumé : l'attribution par règle, la lisibilité du catalogue et le "
                 "débogage d'une règle isolée valent ce coût.",
     "doc": "docs/02 §2 · docs/04 §5"},
    {"id": "score", "num": 5, "step": step_score, "cmd": "inclus dans make pipeline",
     "role": "Agrégation en cinq dimensions et score global par lot.",
     "io": "exports/rule_results.csv → exports/batch_metrics.csv",
     "decision": "Score <strong>par lot</strong>, pas par enregistrement — par enregistrement, la complétude de "
                 "2017-06 tombait à 0,008. Et la <strong>couverture</strong> est publiée à côté de chaque taux : une "
                 "règle peut afficher une conformité parfaite sur 0,8 % des données.",
     "doc": "docs/02 §4.2, §5.3"},
    {"id": "detect", "num": 6, "step": step_detect, "cmd": "make detect",
     "role": "Détection d'anomalies et de dérive.",
     "io": "exports/batch_metrics.csv + profil → exports/anomalies.csv",
     "decision": "<strong>Trois références comparées plutôt qu'une choisie</strong> — glissante sur 12 mois, "
                 "saisonnière, profil fixe. Aucune n'est neutre : une référence fixe n'oublie jamais et produit une "
                 "alerte qui ne peut plus se refermer ; une référence glissante absorbe l'anomalie et l'alerte "
                 "s'efface alors que le défaut persiste. Jensen-Shannon est préférée au khi-deux parce que la "
                 "puissance du khi-deux croît avec <em>n</em>.",
     "doc": "docs/03 §3, §5"},
    {"id": "alerts", "num": 7, "step": step_alerts, "cmd": "inclus dans make detect",
     "role": "Seuils, déduplication, hystérésis, regroupement en incidents.",
     "io": "exports/anomalies.csv → exports/alerts.csv",
     "decision": "Une alerte se referme après <strong>trois lots normaux consécutifs</strong>. Le regroupement en "
                 "incidents est <strong>temporel, pas causal</strong> : il réunit les symptômes apparus dans la même "
                 "fenêtre. Sur juillet 2020 c'était correct ; ailleurs il fragmente un changement unique — "
                 "<code>end_lat</code> apparaît dans trois incidents distincts.",
     "doc": "docs/03 §6, §7"},
    {"id": "notify", "num": 8, "step": step_notify, "cmd": "make notify",
     "run": ("notify_dryrun", "make notify"), "run2": ("notify_email", "make notify TRANSPORT=email ARGS=--force"),
     "role": "Livraison des incidents critiques ouverts.",
     "io": "exports/alerts.csv → results/notifications/",
     "decision": "Le transport est enfichable et le <strong>mode à blanc est le défaut</strong> — la logique de "
                 "notification ne doit pas savoir comment le message voyage. La clé de déduplication est "
                 "<code>(incident, lot, transport)</code>, ce qui explique qu'un même incident soit « déjà envoyé » "
                 "par email et « à envoyer » par webhook.",
     "doc": "docs/03 §7.1"},
    {"id": "dashboard", "num": 9, "step": step_dashboard, "cmd": "dashboard/GUIDE.md",
     "role": "Restitution, quatre pages Power BI.",
     "io": "exports/*.csv → dashboard/*.pbix",
     "decision": "Toutes les agrégations sont <strong>pondérées par le volume</strong> — "
                 "<code>SUMX(score × row_count) / SUM(row_count)</code>. Un score ne se moyenne pas. La même "
                 "propriété a bloqué le score par enregistrement, et de nouveau la vérification streaming.",
     "doc": "docs/05 §3"},
    {"id": "streaming", "num": 10, "step": step_streaming, "poc": True,
     "cmd": "make stream-up / stream-produce / stream-consume / stream-verify / stream-down",
     "role": "Prouver que le moteur de règles est indifférent au transport.",
     "io": "data/bronze/ → Kafka accidents.raw → results/streaming/",
     "decision": "Le moteur <strong>n'est pas dupliqué</strong>. Dans <code>foreachBatch</code>, un micro-lot "
                 "Structured Streaming <em>est</em> un DataFrame statique ordinaire, donc "
                 "<code>evaluate_batch</code> est appelée telle quelle. La vérification prouve que 47 règles sur 49 "
                 "sont indifférentes au transport — et prouve que les deux autres ne peuvent pas l'être : la portée "
                 "d'<code>UNIQ_ID</code> et <code>UNIQ_ROW</code> est l'ensemble, pas la ligne.",
     "doc": "docs/09"},
]
SHORT_CMD = {"raw": "data/raw/", "streaming": "make stream-*", "dashboard": "Power BI",
             "score": "make pipeline", "alerts": "make detect"}


def _stage(step: dict, num_line: str) -> str:
    cls = "stage stage--poc" if step.get("poc") else "stage"
    return (f'<div class="{cls}" data-id="{step["id"]}" tabindex="0" role="button" '
            f'aria-controls="d-{step["id"]}">'
            f'<div class="stage-cmd">{esc(SHORT_CMD.get(step["id"], step["cmd"]))}</div>'
            f'<div class="stage-name">{esc(step["id"])}</div>'
            f'<div class="stage-num">{esc(num_line)}</div></div>')


def _detail(step: dict, result: str) -> str:
    cmd = code(step["cmd"])
    for key in ("run", "run2"):
        if key in step:
            run_id, label = step[key]
            cmd += " " + run_button(run_id, label)
    fields = [("Rôle", esc(step["role"])), ("Commande", cmd), ("Entrées → sorties", code(step["io"])),
              ("Résultat", result), ("Décision prise ici", step["decision"]), ("Documentation", code(step["doc"]))]
    rows = "".join(f'<div class="f"><div class="fk">{k}</div><div class="fv{" decision" if k.startswith("Déc") else ""}">'
                   f'{v}</div></div>' for k, v in fields)
    poc = ' <span class="poc">PoC</span>' if step.get("poc") else ""
    return (f'<section class="detail" id="d-{step["id"]}" hidden aria-labelledby="h-{step["id"]}">'
            f'<h2 id="h-{step["id"]}"><span class="n">{step["num"]}</span> {esc(step["id"])}{poc}</h2>'
            f'{rows}</section>')


# =========================================================================== page data

def page_data(src: Sources) -> dict:
    data: dict = {"order": [s["id"] for s in STEPS], "highlight": HIGHLIGHT_BATCH,
                  "sevRule": SEV_RULE, "sevAnom": SEV_ANOM, "rec": recorded_results(src)}
    if src.batches:
        data["batches"] = [b["batch_id"] for b in src.batches]
    if src.catalogue:
        cat = src.catalogue
        data["rules"] = [[r["id"], r["type"], r["dimension"], r["severity"]] for r in cat["rules"]]
        data["dims"] = [[name, label, w] for name, label, w in cat["dimensions"]]
    if src.batches and src.catalogue:
        dims = [d[0] for d in data["dims"]]
        data["scores"] = [[float(b["global_score"])] + [float(b.get(f"score_{d}") or 0) for d in dims]
                          for b in src.batches]
    if src.rule_results and src.catalogue and src.batches:
        data["rulesBatch"] = min(src.rule_results, key=lambda r: (float(r["coverage"]), r["batch_id"], r["rule_id"]))["batch_id"]
        bi = {b: i for i, b in enumerate(data["batches"])}
        ri = {r[0]: i for i, r in enumerate(data["rules"])}
        grid = [[None] * len(bi) for _ in ri]
        for r in src.rule_results:
            if r["rule_id"] in ri and r["batch_id"] in bi:
                grid[ri[r["rule_id"]]][bi[r["batch_id"]]] = [
                    int(r["evaluated_count"]), int(r["failed_count"]),
                    round(float(r["conformity_rate"]), 6), round(float(r["coverage"]), 6)]
        data["rr"] = grid
    if src.anomalies and src.batches:
        enums = {k: sorted({r[k] for r in src.anomalies}) for k in ("detector", "metric", "reference", "column", "severity")}
        idx = {k: {v: i for i, v in enumerate(vals)} for k, vals in enums.items()}
        bi = {b: i for i, b in enumerate(data["batches"])}
        by = [[] for _ in bi]
        for r in src.anomalies:
            if r["status"] == "scored" and r["batch_id"] in bi:
                by[bi[r["batch_id"]]].append([idx[k][r[k]] for k in ("detector", "column", "metric", "reference")]
                                             + [compact(r["observed"]), compact(r["expected"]), compact(r["score"]),
                                                idx["severity"][r["severity"]]])
        data["anom"] = {"enum": enums, "by": by}
    if src.alerts is not None:
        data["alerts"] = [[a["incident_id"], a["source_detector"], a["metric"], a["reference"], a["column"],
                           a["severity"], a["first_seen"], a["last_seen"], int(a["batches"]),
                           a["still_open"] == "True"] for a in src.alerts]
    email = next((r for r in (src.dryrun or []) if r.get("transport") == "email"), None)
    if email and email.get("body_html"):
        data["email"] = email["body_html"]
    return data


def _json_for_script(obj) -> str:
    text = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return text.replace("</", "<\\/").replace("<!--", "<\\!--")


# =========================================================================== page

def stats_band(src: Sources) -> str:
    def stat(label, value):
        return f'<div class="stat"><div class="sv">{esc(value)}</div><div class="sl">{esc(label)}</div></div>'

    rows = fr_int(sum(int(b["row_count"]) for b in src.batches)) if src.batches else NA
    items = [
        ("lignes", rows),
        ("lots", str(len(src.batches)) if src.batches else NA),
        ("colonnes", str(len(src.schema)) if src.schema else NA),
        ("règles", str(len(src.catalogue["rules"])) if src.catalogue else NA),
        ("alertes", str(len(src.alerts)) if src.alerts is not None else NA),
        ("incidents", str(len({a["incident_id"] for a in src.alerts})) if src.alerts is not None else NA),
        ("tests", str(src.tests["tests"]) if src.tests else NA),
        ("contrôles verify", str(src.verify["total"]) if src.verify and "total" in src.verify else NA),
    ]
    return '<div class="band">' + "".join(stat(k, v) for k, v in items) + "</div>"


def render(root: Path = ROOT) -> str:
    return _render(Sources(root))[0]


def _render(src: Sources) -> tuple[str, list[str]]:
    """(page, ids of the steps whose card says 'non calculé')."""
    by_id = {s["id"]: s for s in STEPS}
    built = {s["id"]: s["step"](src) for s in STEPS}
    missing = [i for i, (card, _) in built.items() if NA in card]
    main = "".join(_stage(by_id[i], built[i][0]) for i in ("raw", "bronze", "profile", "rules", "score",
                                                           "detect", "alerts", "notify"))
    branch = ('<div class="conn conn-in" aria-hidden="true"></div>'
              '<div class="conn conn-out" aria-hidden="true"><span>comparaison</span></div>'
              '<div class="conn conn-exports" aria-hidden="true"><span>consomme exports/</span></div>'
              + _stage(by_id["streaming"], built["streaming"][0])
              + _stage(by_id["dashboard"], built["dashboard"][0]))
    details = "".join(_detail(s, built[s["id"]][1]) for s in STEPS)
    n_tests = f"{src.tests['tests']} tests" if src.tests else f"tests : {NA}"
    n_verify = f"{src.verify['total']} contrôles" if src.verify and "total" in src.verify else f"contrôles : {NA}"
    rail = (f'<div class="rail"><span><code>make test</code> — {esc(n_tests)}</span><span class="sep">·</span>'
            f'<span><code>make verify</code> — {esc(n_verify)} {run_button("verify", "make verify")}</span>'
            f'<span class="sep">·</span><span class="badge">{VERSION}</span></div>'
            + run_out("verify"))
    return (
        "<!DOCTYPE html>\n<html lang=\"fr\"><head><meta charset=\"utf-8\">"
        "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">"
        "<title>dq-observability — explorateur du pipeline</title>"
        f"<style>{CSS}</style></head><body>"
        "<header><div><h1>dq-observability <span class=\"sub\">explorateur du pipeline</span> "
        f"<span class=\"badge\">{VERSION}</span></h1>"
        "<p class=\"lede\">Ce que fait le système, et ce qu'il produit : chaque étape avec ses artefacts réels.</p>"
        "</div><div class=\"mode\" id=\"mode\">hors ligne</div></header>"
        + stats_band(src)
        + f'<nav class="flow" aria-label="Étapes du pipeline"><div class="row main">{main}</div>'
          f'<div class="row branch">{branch}</div></nav>'
        + rail
        + f'<main id="panel" hidden>{details}<p class="keys">← / → étape précédente / suivante · Échap ferme</p></main>'
        + '<div class="modal" id="modal" hidden><div class="modal-box" role="dialog" aria-modal="true">'
          '<button type="button" class="modal-close" aria-label="Fermer">×</button><div id="modal-body"></div></div></div>'
        + f'<script type="application/json" id="data">{_json_for_script(page_data(src))}</script>'
        + f"<script>{JS}</script></body></html>\n"
    ), missing


# =========================================================================== CSS & JS

CSS = r"""
:root{--accent:#2f6f4f;--ink:#1a1a1a;--muted:#5a6472;--rule:#d8dde3;--bg:#f6f7f8;--line:#8a949e;
--ok:#2e7d4f;--bad:#b3261e;--skip:#8a949e;
/* The eight cards of the main row must fit the viewport at 125 % and 150 % zoom on a 1366 px
   screen (1093 and 911 CSS px): width, gap and margins follow the viewport, capped at 100 %. */
--pad:clamp(14px,2vw,28px);--g:clamp(14px,1.75vw,24px);
--w:clamp(88px,calc((100vw - 2 * var(--pad) - 7 * var(--g) - 24px) / 8),136px);
--h:98px;--vg:46px;
--mono:ui-monospace,SFMono-Regular,Consolas,"Liberation Mono",monospace}
*{box-sizing:border-box}
body{margin:0;padding:20px var(--pad) 48px;background:var(--bg);color:var(--ink);
font:16px/1.5 -apple-system,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
header{display:flex;justify-content:space-between;align-items:flex-start;gap:16px}
h1{font-size:22px;margin:0}h1 .sub{font-weight:400;color:var(--muted)}
.lede{margin:2px 0 0;color:var(--muted);font-size:15px}
.badge{font:12px var(--mono);border:1px solid var(--accent);color:var(--accent);border-radius:3px;padding:0 5px;
vertical-align:middle}
.mode{font-size:13px;color:var(--muted);border:1px solid var(--rule);border-radius:12px;padding:2px 10px;background:#fff;
white-space:nowrap}
.mode.live{color:var(--accent);border-color:var(--accent)}
.band{display:flex;flex-wrap:wrap;gap:8px 28px;margin:16px 0 18px;padding:10px 14px;background:#fff;
border:1px solid var(--rule);border-radius:6px}
.stat .sv{font:600 20px var(--mono)}.stat .sl{font-size:13px;color:var(--muted)}
.flow{overflow-x:auto;padding:4px 2px 10px}
.row{display:flex;gap:var(--g)}
.row.branch{position:relative;margin-top:var(--vg);height:var(--h)}
.stage{position:relative;flex:0 0 var(--w);width:var(--w);height:var(--h);border:1px solid var(--rule);border-radius:6px;
padding:9px clamp(7px,0.9vw,12px);background:#fff;cursor:pointer;overflow:hidden}
.stage:focus,.stage.active{outline:none;border-color:var(--accent);box-shadow:0 0 0 2px #2f6f4f22}
.stage--poc{border-style:dashed}
.stage-cmd{font:clamp(9.5px,0.82vw,11px)/1.3 var(--mono);color:var(--muted);white-space:nowrap;overflow:hidden;
text-overflow:ellipsis}
.stage-name{font-weight:600;font-size:clamp(13px,1.1vw,15px);margin-top:2px}
.stage-num{font:clamp(9.5px,0.82vw,11px)/1.35 var(--mono);color:var(--muted);margin-top:4px}
.main .stage{overflow:visible}
.main .stage:not(:last-child)::after{content:"→";position:absolute;top:calc(50% - 12px);right:calc(-1 * var(--g));
width:var(--g);text-align:center;color:#8a949e;font-size:16px}
/* Branch row. Card i of the main row starts at i × (w + g); the branch row starts var(--vg) below it.
   streaming sits under profile (2), dashboard under notify (7). */
.branch .stage[data-id="streaming"]{margin-left:calc(2 * (var(--w) + var(--g)))}
.branch .stage[data-id="dashboard"]{margin-left:calc(4 * (var(--w) + var(--g)))}  /* + the row gap = column 7 */
/* Connectors: empty boxes whose borders are the line; ::after is the arrowhead. */
.conn{position:absolute;top:calc(-1 * var(--vg));height:calc(var(--vg) + var(--h) / 2);pointer-events:none}
.conn::after{content:"";position:absolute;width:0;height:0}
.conn span{position:absolute;font:11px/1.2 var(--mono);color:var(--muted);white-space:nowrap}
/* bronze (1) → down → into streaming */
.conn-in{left:calc(var(--w) + var(--g) + var(--w) / 2);width:calc(var(--g) + var(--w) / 2);
border-left:1.5px solid var(--line);border-bottom:1.5px solid var(--line)}
.conn-in::after,.conn-exports::after{right:0;bottom:-5.75px;border-top:5px solid transparent;
border-bottom:5px solid transparent;border-left:8px solid var(--line)}
/* streaming → right → up into score (4) */
.conn-out{left:calc(2 * (var(--w) + var(--g)) + var(--w));width:calc(2 * (var(--w) + var(--g)) - var(--w) / 2);
border-bottom:1.5px solid var(--line);border-right:1.5px solid var(--line)}
.conn-out::after{top:0;right:-5.75px;border-left:5px solid transparent;border-right:5px solid transparent;
border-bottom:8px solid var(--line)}
.conn-out span{left:0;right:0;bottom:5px;text-align:center}
/* alerts (6), the last writer of exports/ → down → into dashboard: consumption, hence dashed */
.conn-exports{left:calc(6 * (var(--w) + var(--g)) + var(--w) / 2);width:calc(var(--g) + var(--w) / 2);
border-left:1.5px dashed var(--line);border-bottom:1.5px dashed var(--line)}
.conn-exports span{right:100%;top:10px;margin-right:7px}
.rail{margin:6px 0 8px;font-size:14px;color:var(--muted);display:flex;flex-wrap:wrap;gap:8px;align-items:center}
.rail .sep{color:#aab2bb}
button{font:inherit;font-size:13px;border:1px solid var(--accent);color:var(--accent);background:#fff;border-radius:4px;
padding:2px 9px;cursor:pointer}
button:hover{background:#2f6f4f11}button[disabled]{opacity:.55;cursor:progress}
.when-live{display:none}body.live .when-live{display:inline}body.live .when-static{display:none}
#panel{background:#fff;border:1px solid var(--rule);border-radius:6px;padding:16px clamp(12px,1.5vw,20px);margin-top:10px;
scroll-margin-top:12px}
.detail h2{font-size:19px;margin:0 0 10px}.detail h2 .n{font:600 13px var(--mono);color:#fff;background:var(--accent);
border-radius:3px;padding:1px 6px;vertical-align:middle}
.detail h2 .poc{font:12px var(--mono);border:1px dashed var(--muted);border-radius:3px;padding:0 5px;color:var(--muted)}
.f{display:grid;grid-template-columns:clamp(112px,13vw,170px) minmax(0,1fr);gap:12px;padding:9px 0;
border-top:1px solid #eef0f2}
.fk{font-size:13px;color:var(--muted);text-transform:uppercase;letter-spacing:.04em;padding-top:2px}
.fv{min-width:0}.fv.decision{border-left:3px solid var(--accent);padding-left:12px}
code,.mono{font-family:var(--mono);font-size:.9em}
.tw{overflow-x:auto;max-height:520px;overflow-y:auto;margin:6px 0;border:1px solid #eef0f2}
table{border-collapse:collapse;font-size:13.5px;width:100%}
th,td{padding:4px 10px;border-bottom:1px solid #eef0f2;text-align:left;vertical-align:top}
th{position:sticky;top:0;background:#f3f5f6;font-weight:600;cursor:default;white-space:nowrap}
th.sortable{cursor:pointer}th.sortable:hover{color:var(--accent)}
td.num,th.num{text-align:right;font-family:var(--mono);white-space:nowrap}
tr.hl td{background:#2f6f4f10}tr.hl td:first-child{box-shadow:inset 3px 0 0 var(--accent)}
tr.grp td{background:#f3f5f6;font-weight:600}
.hl-chip{font-family:var(--mono);background:#2f6f4f1a;padding:0 4px;border-radius:3px}
.st{display:inline-block;width:9px;height:9px;border-radius:50%;margin:0 7px 1px 0;vertical-align:middle;
background:var(--skip);-webkit-print-color-adjust:exact;print-color-adjust:exact}
.st-ok{background:var(--ok)}.st-bad{background:var(--bad)}
.controls{display:flex;flex-wrap:wrap;gap:16px;align-items:center;margin:4px 0 6px;font-size:14px}
select{font:inherit;font-size:14px}.hint{color:var(--muted);font-size:13px}
.caption{color:var(--muted);font-size:14px;margin:4px 0}
.na{color:var(--muted);font-style:italic}
details{margin:8px 0}summary{cursor:pointer;color:var(--accent);font-size:14px}
details.inner{margin:4px 0 4px 14px}
pre{font:12.5px/1.45 var(--mono);background:#f6f7f8;border:1px solid #eef0f2;padding:8px 10px;overflow:auto;max-height:360px}
h4{margin:16px 0 4px;font-size:15px}
.chart{width:100%;max-width:1040px;height:auto;display:block}
.chart .grid{stroke:#eef0f2}.chart .tick{font:11px var(--mono);fill:var(--muted)}
.chart .note{font:600 12px var(--mono);fill:var(--accent);paint-order:stroke;stroke:#fff;stroke-width:3px}
.chart .bar{fill:var(--accent);opacity:.42}.chart .bar.hl{opacity:1}
.chart .line{fill:none;stroke:var(--accent);stroke-width:1.6}
.chart .pt{fill:#fff;stroke:var(--accent);stroke-width:1.4}.chart .pt.hl,.chart .pt.sel{fill:var(--accent)}
.chart .hit{fill:transparent;cursor:pointer}
.shots{display:flex;flex-wrap:wrap;gap:14px}.shots figure{margin:0;width:240px}
.shot{padding:0;border:1px solid var(--rule);background:#fff;display:block;width:100%}
.shot img{width:100%;display:block}figcaption{font-size:13px;color:var(--muted);margin-top:2px}
.run-out{margin:8px 0;border:1px solid var(--rule);border-radius:6px;padding:8px 12px;background:#fbfcfc}
.run-head{font-size:13px;color:var(--muted);margin-bottom:4px}.run-head .bad{color:#8B1A1A;font-weight:600}
.keys{color:var(--muted);font-size:13px;margin:12px 0 0}
.modal{position:fixed;inset:0;background:#1a1a1a8c;display:flex;align-items:center;justify-content:center;z-index:10}
.modal[hidden]{display:none}
.modal-box{background:#fff;border-radius:6px;max-width:min(1200px,94vw);max-height:92vh;overflow:auto;padding:14px 16px;position:relative}
.modal-close{position:absolute;top:6px;right:8px;border:none;font-size:22px;line-height:1;padding:0 6px}
.modal iframe{width:min(760px,88vw);height:78vh;border:1px solid var(--rule);display:block}
.modal img{max-width:90vw;max-height:84vh;display:block}
@media print{body{background:#fff}.mode,.run-btn,.open-email,.keys,.modal{display:none!important}
#panel[hidden]{display:block!important}.detail[hidden]{display:block!important;break-before:page}.tw{max-height:none}}
"""

JS = r"""
(function () {
"use strict";
var D = JSON.parse(document.getElementById("data").textContent);
var live = false, current = null;
function $(s, r) { return (r || document).querySelector(s); }
function $$(s, r) { return Array.prototype.slice.call((r || document).querySelectorAll(s)); }
function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
  return {"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[c]; }); }
function nf(x, d) { return x == null ? "—" : Number(x).toLocaleString("fr-FR", {minimumFractionDigits: d, maximumFractionDigits: d}); }
function int(x) { return x == null ? "—" : Number(x).toLocaleString("fr-FR"); }
function pct(x, d) { return x == null ? "—" : nf(x * 100, d) + " %"; }
function sig(x) { return x == null ? "—" : Number(x).toLocaleString("fr-FR", {maximumSignificantDigits: 4}); }

/* ---------------------------------------------------------------- tables */
/* Same rule as state_class() in build_frontend.py. */
function stateClass(v) {
  var t = String(v).toLowerCase();
  if (/échec|écart|fail|mismatch/.test(t)) return "bad";
  if (/^(ok|sent|envoyé|pass)$/.test(t)) return "ok";
  return "skip";
}
function tableHTML(cols, rows, opts) {
  opts = opts || {};
  var h = '<div class="tw"><table><thead><tr>' + cols.map(function (c, i) {
    return '<th class="' + (c[1] ? "num " : "") + (opts.sortable ? "sortable" : "") + '" data-k="' + i + '">' +
      esc(c[0]) + (opts.sortKey === i ? (opts.sortDir > 0 ? " ▲" : " ▼") : "") + "</th>"; }).join("") +
    "</tr></thead><tbody>";
  rows.forEach(function (r) {
    if (r.group) { h += '<tr class="grp"><td colspan="' + cols.length + '">' + esc(r.group) + "</td></tr>"; return; }
    h += '<tr class="' + (r.cls || "") + '">' + r.cells.map(function (v, i) {
      var dot = cols[i][2] ? '<span class="st st-' + stateClass(v) + '" aria-hidden="true"></span>' : "";
      return '<td class="' + (cols[i][1] ? "num" : "") + '">' + dot + esc(v) + "</td>"; }).join("") + "</tr>";
  });
  return h + "</tbody></table></div>";
}
function resultHTML(res) {
  if (!res) return '<p class="na">aucun résultat enregistré</p>';
  var h = (res.notes || []).map(function (n) { return '<p class="caption">' + esc(n) + "</p>"; }).join("");
  (res.tables || []).forEach(function (t) {
    h += "<h4>" + esc(t.title) + "</h4>" + tableHTML(t.columns, t.rows.map(function (r) { return {cells: r}; }));
  });
  return h || '<p class="na">sortie non reconnue</p>';
}

/* ---------------------------------------------------------------- steps */
function open(id) {
  if (D.order.indexOf(id) < 0) return;
  current = id;
  $("#panel").hidden = false;
  $$(".detail").forEach(function (s) { s.hidden = s.id !== "d-" + id; });
  $$(".stage").forEach(function (s) { s.classList.toggle("active", s.dataset.id === id); });
  if (location.hash !== "#" + id) history.replaceState(null, "", "#" + id);
  var reduce = window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  $("#panel").scrollIntoView({behavior: reduce ? "auto" : "smooth", block: "start"});
}
function close() {
  current = null;
  $("#panel").hidden = true;
  $$(".stage").forEach(function (s) { s.classList.remove("active"); });
  history.replaceState(null, "", location.pathname + location.search);
}
function move(delta) {
  var i = current ? D.order.indexOf(current) : -1;
  var j = Math.min(D.order.length - 1, Math.max(0, i + delta));
  open(D.order[j]);
  var card = $('.stage[data-id="' + D.order[j] + '"]'); if (card) card.focus({preventScroll: true});
}
$$(".stage").forEach(function (s) {
  s.addEventListener("click", function () { open(s.dataset.id); });
  s.addEventListener("keydown", function (e) { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); open(s.dataset.id); } });
});

/* ---------------------------------------------------------------- modal */
var modal = $("#modal");
function showModal(node) { var b = $("#modal-body"); b.innerHTML = ""; b.appendChild(node); modal.hidden = false; }
function hideModal() { modal.hidden = true; $("#modal-body").innerHTML = ""; }
modal.addEventListener("click", function (e) { if (e.target === modal) hideModal(); });
$(".modal-close").addEventListener("click", hideModal);
$$(".shot").forEach(function (b) {
  b.addEventListener("click", function () {
    var img = document.createElement("img"); img.src = b.dataset.src; img.alt = b.dataset.alt; showModal(img);
  });
});
$$(".open-email").forEach(function (b) {
  b.addEventListener("click", function () {
    var f = document.createElement("iframe");
    f.setAttribute("sandbox", ""); f.setAttribute("title", "email"); f.srcdoc = D.email || ""; showModal(f);
  });
});

document.addEventListener("keydown", function (e) {
  var tag = (e.target.tagName || "").toLowerCase();
  if (e.key === "Escape") { if (!modal.hidden) hideModal(); else if (current) close(); return; }
  if (!modal.hidden || tag === "input" || tag === "select" || tag === "textarea") return;
  if (e.key === "ArrowRight") { e.preventDefault(); move(1); }
  if (e.key === "ArrowLeft") { e.preventDefault(); move(-1); }
});
window.addEventListener("hashchange", function () { var id = location.hash.slice(1); if (id) open(id); });

/* ---------------------------------------------------------------- batch selects */
function fillBatches(sel, preferred) {
  if (!sel || !D.batches) return;
  sel.innerHTML = D.batches.map(function (b) { return "<option>" + esc(b) + "</option>"; }).join("");
  var want = preferred || D.highlight;
  sel.value = D.batches.indexOf(want) >= 0 ? want : D.batches[D.batches.length - 1];
}

/* ---------------------------------------------------------------- rules */
var rulesSort = {k: 7, dir: 1};
function renderRules() {
  var sel = $("#rules-batch"); if (!sel || !D.rr) return;
  var b = D.batches.indexOf(sel.value);
  var rows = D.rules.map(function (r, i) {
    var v = D.rr[i][b] || [null, null, null, null];
    return {raw: [r[0], r[1], r[2], r[3], v[0], v[1], v[2], v[3]],
            cells: [r[0], r[1], r[2], D.sevRule[r[3]] || r[3], int(v[0]), int(v[1]), nf(v[2], 4), pct(v[3], 1)],
            cls: v[3] != null && v[3] < 0.5 ? "hl" : ""};
  });
  rows.sort(function (a, c) {
    var x = a.raw[rulesSort.k], y = c.raw[rulesSort.k];
    if (x == null) return 1; if (y == null) return -1;
    return (x < y ? -1 : x > y ? 1 : 0) * rulesSort.dir;
  });
  var cols = [["Règle", false], ["Type", false], ["Dimension", false], ["Sévérité", false],
              ["Évalués", true], ["Échecs", true], ["Conformité", true], ["Couverture", true]];
  $("#rules-table").innerHTML = tableHTML(cols, rows, {sortable: true, sortKey: rulesSort.k, sortDir: rulesSort.dir}) +
    '<p class="caption">Surlignées : couverture inférieure à 50 % du lot.</p>';
  $$("#rules-table th").forEach(function (th) {
    th.addEventListener("click", function () {
      var k = +th.dataset.k; rulesSort = {k: k, dir: rulesSort.k === k ? -rulesSort.dir : 1}; renderRules();
    });
  });
}
fillBatches($("#rules-batch"), D.rulesBatch);
if ($("#rules-batch")) $("#rules-batch").addEventListener("change", renderRules);
renderRules();

/* ---------------------------------------------------------------- score */
function renderScore(i) {
  var box = $("#score-detail"); if (!box || !D.scores) return;
  var s = D.scores[i];
  var rows = D.dims.map(function (d, k) { return {cells: [d[1] + " (" + d[0] + ")", nf(d[2], 2), nf(s[k + 1], 4)]}; });
  rows.push({cells: ["score global", "1,00", nf(s[0], 4)], cls: "hl"});
  box.innerHTML = "<h4>Lot " + esc(D.batches[i]) + "</h4>" +
    tableHTML([["Dimension", false], ["Poids", true], ["Score", true]], rows);
  $$("#score-chart .pt").forEach(function (p) { p.classList.toggle("sel", +p.dataset.i === i); });
}
$$("#score-chart .hit").forEach(function (c) { c.addEventListener("click", function () { renderScore(+c.dataset.i); }); });
if (D.batches && D.scores) renderScore(Math.max(0, D.batches.indexOf(D.highlight)));

/* ---------------------------------------------------------------- detect */
function renderDetect() {
  var sel = $("#detect-batch"); if (!sel || !D.anom) return;
  var E = D.anom.enum, b = D.batches.indexOf(sel.value);
  var ref = $("#detect-ref").value, all = $("#detect-all").checked;
  var sevOrder = {none: 0, info: 1, warning: 2, critical: 3};
  var rows = (D.anom.by[b] || []).filter(function (r) {
    return (!ref || E.reference[r[3]] === ref) && (all || E.severity[r[7]] !== "none");
  }).map(function (r) {
    var sev = E.severity[r[7]];
    return {sev: sevOrder[sev], cells: [E.detector[r[0]], E.column[r[1]] || "(lot)", E.metric[r[2]], E.reference[r[3]],
      sig(r[4]), sig(r[5]), sig(r[6]), D.sevAnom[sev] || sev], cls: sev === "critical" ? "hl" : ""};
  });
  rows.sort(function (a, c) { return c.sev - a.sev || (a.cells[0] + a.cells[1] < c.cells[0] + c.cells[1] ? -1 : 1); });
  var total = (D.anom.by[b] || []).length;
  $("#detect-table").innerHTML = '<p class="caption">' + int(rows.length) + " évaluation(s) affichée(s) sur " +
    int(total) + " notées pour ce lot.</p>" +
    tableHTML([["Détecteur", false], ["Colonne", false], ["Métrique", false], ["Référence", false],
               ["Observé", true], ["Attendu", true], ["Score", true], ["Sévérité", false]], rows);
}
if (D.anom) {
  fillBatches($("#detect-batch"));
  $("#detect-ref").innerHTML += D.anom.enum.reference.map(function (r) { return "<option>" + esc(r) + "</option>"; }).join("");
  ["#detect-batch", "#detect-ref", "#detect-all"].forEach(function (s) { $(s).addEventListener("change", renderDetect); });
  renderDetect();
}

/* ---------------------------------------------------------------- alerts */
function renderAlerts() {
  if (!D.alerts || !$("#alerts-table")) return;
  var sev = $("#alerts-sev").value, op = $("#alerts-open").value, group = $("#alerts-group").checked;
  var list = D.alerts.filter(function (a) {
    return (!sev || a[5] === sev) && (op === "" || String(+a[9]) === op);
  });
  var rows = [], last = null;
  if (group) list = list.slice().sort(function (a, c) { return a[0] < c[0] ? -1 : a[0] > c[0] ? 1 : 0; });
  list.forEach(function (a) {
    if (group && a[0] !== last) {
      var n = list.filter(function (x) { return x[0] === a[0]; }).length;
      rows.push({group: a[0] + " · " + n + " alerte" + (n > 1 ? "s" : "")}); last = a[0];
    }
    rows.push({cells: [a[0], a[1], a[4] || "(lot)", a[2], a[3], D.sevAnom[a[5]] || a[5], a[6], a[7], int(a[8]),
                       a[9] ? "ouverte" : "fermée"], cls: a[4] === "end_lat" ? "hl" : ""});
  });
  $("#alerts-table").innerHTML = '<p class="caption">' + int(list.length) + " alerte(s).</p>" +
    tableHTML([["Incident", false], ["Détecteur", false], ["Colonne", false], ["Métrique", false], ["Référence", false],
               ["Sévérité", false], ["Ouverte", false], ["Dernier lot", false], ["Lots", true], ["État", false]], rows);
}
["#alerts-sev", "#alerts-open", "#alerts-group"].forEach(function (s) { var el = $(s); if (el) el.addEventListener("change", renderAlerts); });
renderAlerts();

/* ---------------------------------------------------------------- runs */
function showRun(id, res, meta) {
  var box = $('[data-run-out="' + id + '"]'); if (!box) return;
  var head;
  if (meta.recorded) head = "Résultat enregistré — mode hors ligne, rien n'a été exécuté";
  else if (meta.error) head = '<span class="bad">' + esc(meta.error) + "</span>";
  else head = esc(meta.command) + " · code de sortie " +
    (meta.exit_code === 0 ? "0" : '<span class="bad">' + esc(meta.exit_code) + "</span>") +
    " · " + nf(meta.duration_s, 1) + " s" + (meta.timed_out ? ' · <span class="bad">interrompu après 180 s</span>' : "");
  var h = '<div class="run-head">' + head + "</div>" + (res ? resultHTML(res) : "");
  if (meta.stdout != null || meta.stderr) {
    h += "<details><summary>sortie brute</summary><pre>" + esc((meta.stdout || "") +
         (meta.stderr ? "\n--- stderr ---\n" + meta.stderr : "")) + "</pre></details>";
  }
  box.innerHTML = h; box.hidden = false;
}
function run(id, btn) {
  if (!live) { showRun(id, D.rec[id], {recorded: true}); return; }
  if (id === "notify_email" && !window.confirm("Envoyer un vrai email aux destinataires configurés dans .env ?")) return;
  $$(".run-btn").forEach(function (b) { b.disabled = true; });
  showRun(id, null, {error: "en cours…"});
  fetch("/api/run", {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({id: id})})
    .then(function (r) { return r.json().then(function (j) { return {status: r.status, body: j}; }); })
    .then(function (x) {
      if (x.status === 409) showRun(id, null, {error: "un travail est déjà en cours : " + x.body.running});
      else if (x.status !== 200) showRun(id, null, {error: x.body.error || ("erreur " + x.status)});
      else showRun(id, x.body.parsed, x.body);
    })
    .catch(function () { showRun(id, D.rec[id], {recorded: true}); })
    .then(function () { $$(".run-btn").forEach(function (b) { b.disabled = false; }); });
}
$$(".run-btn").forEach(function (b) { b.addEventListener("click", function () { run(b.dataset.run, b); }); });

/* ---------------------------------------------------------------- mode probe (the only fetch on load) */
function setLive() { live = true; document.body.classList.add("live"); var m = $("#mode"); m.textContent = "exécution disponible"; m.classList.add("live"); }
if (location.protocol === "http:" || location.protocol === "https:") {
  var ctl = window.AbortController ? new AbortController() : null;
  var timer = setTimeout(function () { if (ctl) ctl.abort(); }, 1500);
  fetch("/api/health", {cache: "no-store", signal: ctl ? ctl.signal : undefined})
    .then(function (r) { return r.ok ? r.json() : null; })
    .then(function (j) { if (j && j.ok === true) setLive(); })
    .catch(function () {})
    .then(function () { clearTimeout(timer); });
}

var start = location.hash.slice(1);
if (start) open(start);
})();
"""


# =========================================================================== main

def write(root: Path = ROOT, out: Path | None = None) -> tuple[Path, list[str]]:
    out = out or root / "frontend" / "index.html"
    out.parent.mkdir(parents=True, exist_ok=True)
    page, missing = _render(Sources(root))
    out.write_bytes(page.encode("utf-8"))
    assets = out.parent / "assets"
    assets.mkdir(exist_ok=True)
    for name in SCREENSHOTS:
        source = root / "dashboard" / name
        if source.is_file():
            shutil.copyfile(source, assets / name)
    return out, missing


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--check", action="store_true", help="exit 1 if frontend/index.html is stale")
    args = parser.parse_args(argv)
    target = ROOT / "frontend" / "index.html"
    if args.check:
        fresh = render(ROOT).encode("utf-8")
        ok = target.is_file() and target.read_bytes() == fresh
        print("frontend/index.html is up to date" if ok else "frontend/index.html is stale: run make frontend")
        return 0 if ok else 1
    path, missing = write(ROOT)
    print(f"{path.relative_to(ROOT)}: {path.stat().st_size:,} bytes"
          + (f"; non calculé: {', '.join(missing)}" if missing else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
