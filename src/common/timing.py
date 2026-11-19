"""Wall-clock time and peak memory measurement, used by the pipeline and the experiments."""
from __future__ import annotations

import threading
import time
from contextlib import contextmanager

import psutil


def _tree_rss_mb() -> float:
    """Resident memory (MB) of this process and all its children (the Spark JVM is a child)."""
    proc = psutil.Process()
    total = proc.memory_info().rss
    for child in proc.children(recursive=True):
        try:
            total += child.memory_info().rss
        except psutil.Error:
            pass
    return total / (1024 * 1024)


@contextmanager
def measure(interval: float = 0.5):
    """Context manager yielding a dict filled on exit with `seconds` and `peak_rss_mb`.

    Usage:
        with measure() as m:
            run_something()
        print(m["seconds"], m["peak_rss_mb"])
    """
    result: dict = {}
    peak = [_tree_rss_mb()]
    stop = threading.Event()

    def sample() -> None:
        while not stop.wait(interval):
            peak[0] = max(peak[0], _tree_rss_mb())

    thread = threading.Thread(target=sample, daemon=True)
    start = time.perf_counter()
    thread.start()
    try:
        yield result
    finally:
        stop.set()
        thread.join()
        peak[0] = max(peak[0], _tree_rss_mb())
        result["seconds"] = round(time.perf_counter() - start, 3)
        result["peak_rss_mb"] = round(peak[0], 1)
