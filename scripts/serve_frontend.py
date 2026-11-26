#!/usr/bin/env python3
"""Serve the pipeline explorer and run four whitelisted commands for it. OPTIONAL.

    python3 scripts/serve_frontend.py [--port 8080]     # = make frontend-serve

The page works without this server (file://, offline): it then shows recorded results. With
it, four quick commands become runnable. Nothing the demo depends on goes through here.

Security model — a local demo tool, kept deliberately narrow:
  * listens on 127.0.0.1 only;
  * POST /api/run takes {"id": "<key>"}; the key selects an argv list hard-coded in COMMANDS.
    No string from the client ever reaches a command; an unknown key is a 400;
  * cross-site requests are refused: the Host header must be this server (DNS rebinding), an
    Origin header, when present, must be this server too, and the body must be JSON — a
    page on another site cannot make the presenter's browser trigger a run;
  * one job at a time (409 while one runs), killed after TIMEOUT_S with its process group.

Standard library only: http.server + subprocess.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
from http import HTTPStatus
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_frontend import PARSERS  # noqa: E402  (same parsers as the recorded results)

ROOT = Path(__file__).resolve().parents[1]
FRONTEND = ROOT / "frontend"
HOST = "127.0.0.1"
TIMEOUT_S = 180
MAX_BODY = 1024

# The whitelist. Exactly these four; argv lists, never a shell string.
COMMANDS: dict[str, list[str]] = {
    "verify": ["make", "verify"],
    "notify_dryrun": ["make", "notify"],
    "notify_email": ["make", "notify", "TRANSPORT=email", "ARGS=--force"],
    "rules_month": ["make", "rules-month", "YEAR=2020", "MONTH=7"],
}

_lock = threading.Lock()
_running: str | None = None


def run_job(job_id: str) -> dict:
    """Run one whitelisted command to completion (or TIMEOUT_S). Caller holds _lock."""
    argv = COMMANDS[job_id]
    start = time.monotonic()
    # Own process group: on timeout, make AND what it started (docker compose ...) are killed.
    proc = subprocess.Popen(argv, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            text=True, start_new_session=True)
    timed_out = False
    try:
        stdout, stderr = proc.communicate(timeout=TIMEOUT_S)
    except subprocess.TimeoutExpired:
        timed_out = True
        for sig in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(proc.pid, sig)
            except ProcessLookupError:
                break
            try:
                proc.wait(timeout=5)
                break
            except subprocess.TimeoutExpired:
                continue
        stdout, stderr = proc.communicate()
    result = {
        "id": job_id,
        "command": " ".join(argv),
        "exit_code": proc.returncode,
        "stdout": stdout,
        "stderr": stderr,
        "duration_s": round(time.monotonic() - start, 2),
        "timed_out": timed_out,
    }
    try:
        result["parsed"] = PARSERS[job_id](stdout)
    except Exception as e:  # noqa: BLE001 — a parse failure must not lose the run's output
        result["parsed"] = {"tables": [], "notes": [f"sortie non analysée : {e}"]}
    return result


class Handler(SimpleHTTPRequestHandler):
    server_version = "dq-explorer"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(FRONTEND), **kwargs)

    # ------------------------------------------------------------------ helpers
    def _json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _same_origin(self) -> bool:
        port = self.server.server_address[1]
        allowed = {f"127.0.0.1:{port}", f"localhost:{port}"}
        if self.headers.get("Host", "") not in allowed:
            return False
        origin = self.headers.get("Origin")
        return origin is None or origin in {f"http://{h}" for h in allowed}

    def log_message(self, fmt, *args):  # one short line per request, on stderr
        sys.stderr.write(f"{self.address_string()} {fmt % args}\n")

    # ------------------------------------------------------------------ routes
    def do_GET(self):
        if self.path.split("?")[0] == "/api/health":
            if not self._same_origin():
                return self._json(HTTPStatus.FORBIDDEN, {"error": "cross-origin request refused"})
            return self._json(HTTPStatus.OK, {"ok": True})
        if self.path.startswith("/api/"):
            return self._json(HTTPStatus.NOT_FOUND, {"error": "unknown endpoint"})
        return super().do_GET()

    def do_POST(self):
        global _running
        if self.path != "/api/run":
            return self._json(HTTPStatus.NOT_FOUND, {"error": "unknown endpoint"})
        if not self._same_origin():
            return self._json(HTTPStatus.FORBIDDEN, {"error": "cross-origin request refused"})
        if not self.headers.get("Content-Type", "").startswith("application/json"):
            return self._json(HTTPStatus.BAD_REQUEST, {"error": "expected application/json"})
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= MAX_BODY:
                raise ValueError("bad length")
            body = json.loads(self.rfile.read(length))
            job_id = body["id"]
        except (ValueError, KeyError, TypeError):
            return self._json(HTTPStatus.BAD_REQUEST, {"error": 'expected {"id": "<key>"}'})
        if not isinstance(job_id, str) or job_id not in COMMANDS:
            return self._json(HTTPStatus.BAD_REQUEST, {"error": "unknown command", "allowed": sorted(COMMANDS)})
        if not _lock.acquire(blocking=False):
            return self._json(HTTPStatus.CONFLICT, {"error": "a job is already running", "running": _running})
        try:
            _running = job_id
            result = run_job(job_id)
        finally:
            _running = None
            _lock.release()
        return self._json(HTTPStatus.OK, result)

    def do_PUT(self):
        self._json(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "method not allowed"})

    do_DELETE = do_PATCH = do_PUT


def make_server(port: int) -> ThreadingHTTPServer:
    return ThreadingHTTPServer((HOST, port), Handler)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args(argv)
    if not (FRONTEND / "index.html").is_file():
        print("frontend/index.html is missing: run make frontend", file=sys.stderr)
        return 1
    server = make_server(args.port)
    print(f"\n  Explorateur du pipeline : http://127.0.0.1:{args.port}/\n"
          f"  (127.0.0.1 uniquement · {len(COMMANDS)} commandes autorisées · Ctrl-C pour arrêter)\n", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
