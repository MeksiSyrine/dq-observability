"""Publish one bronze partition to Kafka, one JSON message per row.

Usage:
    python -m streaming.produce                          # 2020-07, as fast as possible
    python -m streaming.produce --batch 2020-07 --rate 500 --limit 5000

Reads the partition with pyarrow (no Spark, no JVM: the producer stands for an external
source), encodes each row with streaming.codec and publishes it to the topic with acks=all.
Logs every 1000 rows and terminates when the partition is exhausted (or --limit is reached).
The record key is the accident id, so a re-keyed multi-partition topic would keep an id's
records in order; the PoC topic has one partition (docs/09, limits).
"""
from __future__ import annotations

import argparse
import logging
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import pyarrow.dataset as ds

from common.config import load_settings, path_from_settings
from streaming.codec import encode, find_batch

log = logging.getLogger("produce")

LOG_EVERY = 1000


@dataclass
class ProduceReport:
    batch_id: str
    sent: int = 0
    acked: int = 0
    failed: int = 0
    first_offset: int | None = None
    last_offset: int | None = None
    seconds: float = 0.0

    def summary(self) -> str:
        rate = self.sent / self.seconds if self.seconds else 0.0
        return (f"{self.batch_id}: {self.sent:,} rows sent, {self.acked:,} acknowledged, {self.failed} failed, "
                f"offsets {self.first_offset}..{self.last_offset}, {self.seconds:.1f} s ({rate:,.0f} rows/s)")


def iter_rows(root: Path, batch_id: str, batch_size: int = 2000):
    """Rows of one bronze partition as dicts, partition columns included (as Spark sees them)."""
    batch = find_batch(root, batch_id)
    partition = {"start_year": batch.year, "start_month": batch.month}
    for record_batch in ds.dataset(batch.path, format="parquet").to_batches(batch_size=batch_size):
        for row in record_batch.to_pylist():
            yield {**row, **partition}


def quiet_client_logs() -> None:
    """kafka-python and py4j log every connection at INFO: keep the progress lines readable."""
    for name in ("kafka", "py4j"):
        logging.getLogger(name).setLevel(logging.WARNING)


def make_producer(bootstrap: str):
    from kafka import KafkaProducer  # imported here: tests pass a fake and need no client

    return KafkaProducer(bootstrap_servers=bootstrap, acks="all", linger_ms=20,
                         retries=5, max_in_flight_requests_per_connection=1)


def produce(rows, producer, topic: str, batch_id: str, rate: float | None = None,
            limit: int | None = None, clock=time.monotonic, sleep=time.sleep) -> ProduceReport:
    """Send rows, paced at `rate` rows/s if given. One in-flight request per connection: a
    retried send cannot overtake the next one, so offsets follow the row order."""
    report = ProduceReport(batch_id)

    def on_ok(meta):
        report.acked += 1
        report.first_offset = meta.offset if report.first_offset is None else min(report.first_offset, meta.offset)
        report.last_offset = meta.offset if report.last_offset is None else max(report.last_offset, meta.offset)

    def on_error(exc):
        report.failed += 1
        log.error("send failed: %s", exc)

    start = clock()
    for row in rows:
        if limit is not None and report.sent >= limit:
            break
        if rate:
            # Pace against the start time, not the previous send: no drift over 35,000 rows.
            wait = start + report.sent / rate - clock()
            if wait > 0:
                sleep(wait)
        key = row.get("id")
        future = producer.send(topic, value=encode(row), key=None if key is None else str(key).encode("utf-8"))
        future.add_callback(on_ok)
        future.add_errback(on_error)
        report.sent += 1
        if report.sent % LOG_EVERY == 0:
            elapsed = clock() - start
            log.info("%s: %d rows sent (%.0f rows/s)", batch_id, report.sent, report.sent / elapsed if elapsed else 0)
    producer.flush()
    report.seconds = clock() - start
    return report


def main(argv: list[str] | None = None) -> int:
    cfg = load_settings()["streaming"]
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--batch", default=cfg["default_batch"], help="bronze partition, YYYY-MM")
    parser.add_argument("--rate", type=float, default=None,
                        help="rows per second, a ceiling (default: unthrottled). With one request in flight "
                             "the producer peaks around 1,800 rows/s on the development machine")
    parser.add_argument("--limit", type=int, default=None, help="stop after N rows")
    parser.add_argument("--input", type=Path, default=path_from_settings("parquet_dir"))
    parser.add_argument("--bootstrap", default=cfg["bootstrap_servers"])
    parser.add_argument("--topic", default=cfg["topic"])
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    quiet_client_logs()

    producer = make_producer(args.bootstrap)
    try:
        report = produce(iter_rows(args.input, args.batch), producer, args.topic, args.batch,
                         args.rate, args.limit)
    finally:
        producer.close()
    print(report.summary())
    return 0 if report.failed == 0 and report.acked == report.sent else 1


if __name__ == "__main__":
    sys.exit(main())
