"""Shared machinery of the experiments: machine spec, process isolation, CSV output, LOC.

Method (docs/04 §5.3): each configuration runs in its OWN process, because peak RSS is a
cumulative maximum within a process (the JVM never returns memory). Inside that process, one
warm-up run is discarded (JVM start, code generation: 11.4 s vs 5.6 s on the first pipeline
batch), then `repeats` measured runs follow. Times are those of the measured runs; peak RSS is
the process's high-water mark, warm-up included, identical in method for every configuration.
"""
from __future__ import annotations

import ast
import csv
import hashlib
import io
import json
import logging
import os
import platform
import subprocess
import sys
import tokenize
from pathlib import Path

import psutil

from common.config import load_settings, path_from_settings

log = logging.getLogger("experiments")

RESULT_PREFIX = "EXPERIMENT_RESULT "


def results_dir() -> Path:
    path = path_from_settings("results_dir") / "experiments"
    path.mkdir(parents=True, exist_ok=True)
    return path


def data_dir() -> Path:
    return path_from_settings("experiments_data_dir")


def _cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def _container_memory_limit() -> str:
    for path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        try:
            raw = Path(path).read_text().strip()
            return raw if raw == "max" else f"{int(raw) / 2**30:.1f} GiB"
        except (OSError, ValueError):
            continue
    return "unknown"


def _java_version() -> str:
    try:
        out = subprocess.run(["java", "-version"], capture_output=True, text=True, timeout=30)
        return (out.stderr or out.stdout).splitlines()[0].strip()
    except (OSError, subprocess.SubprocessError, IndexError):
        return "unknown"


def machine_spec() -> dict[str, str]:
    import duckdb
    import pyspark

    spark = load_settings()["spark"]
    return {
        "cpu_model": _cpu_model(),
        "logical_cores": str(os.cpu_count()),
        "physical_cores": str(psutil.cpu_count(logical=False)),
        "ram_total_gib": f"{psutil.virtual_memory().total / 2**30:.1f}",
        "container_memory_limit": _container_memory_limit(),
        "os": platform.platform(),
        "python": platform.python_version(),
        "java": _java_version(),
        "pyspark": pyspark.__version__,
        "duckdb": duckdb.__version__,
        "spark_driver_memory": str(os.getenv("SPARK_DRIVER_MEMORY", spark["driver_memory"])),
        "spark_shuffle_partitions": str(spark["shuffle_partitions"]),
        "spark_default_cores": str(os.getenv("SPARK_LOCAL_CORES", spark["local_cores"])),
    }


def machine_id(spec: dict[str, str]) -> str:
    return hashlib.sha1(json.dumps(spec, sort_keys=True).encode()).hexdigest()[:10]


def write_machine_spec() -> str:
    """Write machine_spec.csv and return the id stamped on every result row."""
    spec = machine_spec()
    mid = machine_id(spec)
    with open(results_dir() / "machine_spec.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["machine_id", "key", "value"])
        for k, v in spec.items():
            w.writerow([mid, k, v])
    return mid


def write_results(name: str, rows: list[dict]) -> Path:
    path = results_dir() / f"{name}.csv"
    if rows:
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    log.info("Wrote %s (%d rows)", path, len(rows))
    return path


def run_isolated(job: dict, timeout: int = 7200, attempts: int = 2) -> dict:
    """Run one configuration in a fresh Python process (experiments.worker), return its result.

    One retry: a JVM once died with SIGSEGV in LinkResolver (JIT, not our code) seven minutes
    into a worker, which would otherwise discard an hour of finished configurations. The retry
    is a fresh process, so the measurement method is unchanged; result["attempts"] records it.
    """
    cmd = [sys.executable, "-m", "experiments.worker", json.dumps(job)]
    for attempt in range(1, attempts + 1):
        log.info("Isolated run (attempt %d): %s", attempt, json.dumps(job))
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        for line in reversed(proc.stdout.splitlines()):
            if line.startswith(RESULT_PREFIX):
                result = json.loads(line[len(RESULT_PREFIX):])
                result["attempts"] = attempt
                return result
        sys.stderr.write(proc.stderr[-5000:])
        log.warning("Worker failed (exit %d) on attempt %d for %s", proc.returncode, attempt, job)
    raise RuntimeError(f"Worker failed {attempts} times for {job}")


def median(values: list[float]) -> float:
    s = sorted(values)
    mid = len(s) // 2
    return s[mid] if len(s) % 2 else (s[mid - 1] + s[mid]) / 2


# --------------------------------------------------------------------------- lines of code


def code_lines(path: Path, functions: list[str] | None = None) -> int:
    """Non-blank lines of code, comments and docstrings excluded.

    With `functions`, only the bodies of those top-level functions are counted (to compare the
    evaluation code of two backends without the shared catalogue loading and scoring).
    """
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source)

    docstring_lines: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = getattr(node, "body", [])
            if body and isinstance(body[0], ast.Expr) and isinstance(getattr(body[0], "value", None), ast.Constant) \
                    and isinstance(body[0].value.value, str):
                docstring_lines.update(range(body[0].lineno, body[0].end_lineno + 1))

    code: set[int] = set()
    for tok in tokenize.generate_tokens(io.StringIO(source).readline):
        if tok.type in (tokenize.COMMENT, tokenize.NL, tokenize.NEWLINE, tokenize.INDENT,
                        tokenize.DEDENT, tokenize.ENDMARKER):
            continue
        code.update(range(tok.start[0], tok.end[0] + 1))
    code -= docstring_lines

    if functions is None:
        return len(code)
    wanted: set[int] = set()
    found = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in functions:
            wanted.update(range(node.lineno, node.end_lineno + 1))
            found.add(node.name)
    missing = set(functions) - found
    if missing:
        raise ValueError(f"Functions not found in {path}: {sorted(missing)}")
    return len(code & wanted)
