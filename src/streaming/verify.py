"""Prove the rule engine is transport-agnostic: batch and stream give the same quality score.

Usage:
    python -m streaming.verify                 # 2020-07 (make stream-verify)
    python -m streaming.verify --batch 2021-01

Steps (one process, one Spark session):
  1. batch    — pipeline.run_batches.run_pipeline on the month, into
                results/streaming/verify/batch_reference/ (exports/ is never touched);
  2. produce  — the same bronze partition to the topic, after recording its end offset;
  3. stream   — Structured Streaming from that offset, availableNow, foreachBatch ->
                rules.engine.evaluate_batch on each micro-batch (streaming.consume);
  4. compare  — sum the micro-batch counts, rescore with the engine's own functions, compare.

Checks (all must pass, exit 1 otherwise):
  * rows: exactly equal;
  * per-rule failed_count (and evaluated_count): exactly equal, all rules of the catalogue;
  * global score within 1e-9. Recomputed from summed counts with rules.engine.conformity_rate
    and score_rates — the very functions compute_scores uses — because scores do not add up
    across micro-batches. Equal counts therefore give an identical float, not merely a close one;
  * Kafka: every offset of [start, end) consumed exactly once (no gap, no overlap), and more
    than one micro-batch — a single micro-batch would make the comparison true by construction.

Uniqueness rules (marked †) are the one non-additive count: a duplicate whose copies land in
different micro-batches is seen by neither. They are compared like the others; on a month with
cross-micro-batch duplicates the check fails, by design (docs/09).
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import shutil
import sys
from dataclasses import dataclass, field
from pathlib import Path

from common.config import CONFIG_DIR, load_settings, path_from_settings
from export import tables
from rules.engine import UNIQUENESS_TYPES, Catalogue, conformity_rate, load_catalogue, score_rates

log = logging.getLogger("stream-verify")

SCORE_TOLERANCE = 1e-9


# --------------------------------------------------------------------------- aggregation


@dataclass
class Side:
    """One side of the comparison: what a transport says about the month."""
    rows: int
    counts: dict[str, tuple[int, int]]      # rule_id -> (evaluated_count, failed_count)
    global_score: float
    stored_global_score: float | None = None  # batch side: batch_metrics.csv (rounded to 6 dp)
    microbatches: int | None = None


def read_microbatches(directory: Path) -> list[dict]:
    return [json.loads(p.read_text(encoding="utf-8")) for p in sorted(directory.glob("epoch-*.json"))]


def rescore(counts: dict[str, tuple[int, int]], catalogue: Catalogue) -> float:
    """The global score from counts, in catalogue order: compute_scores' arithmetic exactly."""
    return score_rates([(r.id, conformity_rate(*counts[r.id])) for r in catalogue.rules], catalogue)[1]


def stream_side(records: list[dict], catalogue: Catalogue) -> Side:
    counts = {r.id: (0, 0) for r in catalogue.rules}
    for rec in records:
        for r in rec["rules"]:
            e, f = counts[r["rule_id"]]
            counts[r["rule_id"]] = (e + r["evaluated_count"], f + r["failed_count"])
    return Side(sum(r["rows"] for r in records), counts, rescore(counts, catalogue),
                microbatches=len(records))


def batch_side(reference: Path, batch_id: str, catalogue: Catalogue) -> Side:
    rules = [r for r in tables.read_table(reference / "rule_results.csv", tables.RULE_RESULTS)
             if r["batch_id"] == batch_id]
    metrics_schema = tables.batch_metrics_schema(list(catalogue.dimensions))
    (metrics,) = [m for m in tables.read_table(reference / "batch_metrics.csv", metrics_schema)
                  if m["batch_id"] == batch_id]
    counts = {r["rule_id"]: (int(r["evaluated_count"]), int(r["failed_count"])) for r in rules}
    # The rates exactly as the pipeline stored them (str(float) round-trips), in catalogue order.
    rates = {r["rule_id"]: float(r["conformity_rate"]) for r in rules}
    score = score_rates([(r.id, rates[r.id]) for r in catalogue.rules], catalogue)[1]
    return Side(int(metrics["row_count"]), counts, score, stored_global_score=float(metrics["global_score"]))


def offset_problems(records: list[dict], start: int, end: int) -> list[str]:
    """Every offset of [start, end) consumed exactly once, on partition 0 only."""
    problems = []
    for rec in records:
        if rec["partitions"] != [0]:
            problems.append(f"epoch {rec['epoch']}: partitions {rec['partitions']}, expected [0]")
        span = rec["last_offset"] - rec["first_offset"] + 1
        if not rec["distinct_offsets"] == rec["kafka_rows"] == span:
            problems.append(f"epoch {rec['epoch']}: {rec['kafka_rows']} records, {rec['distinct_offsets']} "
                            f"distinct offsets over a span of {span}")
    expected = start
    for rec in sorted(records, key=lambda r: r["first_offset"]):
        if rec["first_offset"] != expected:
            kind = "gap" if rec["first_offset"] > expected else "overlap"
            problems.append(f"{kind} before epoch {rec['epoch']}: expected offset {expected}, "
                            f"got {rec['first_offset']}")
        expected = max(expected, rec["last_offset"] + 1)
    if expected != end:
        problems.append(f"consumed up to offset {expected - 1}, produced up to {end - 1}")
    return problems


# --------------------------------------------------------------------------- comparison


@dataclass
class Check:
    name: str
    batch: str
    stream: str
    ok: bool
    note: str = ""


@dataclass
class Comparison:
    checks: list[Check] = field(default_factory=list)
    rules: list[Check] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(c.ok for c in self.checks + self.rules)

    @property
    def failures(self) -> list[Check]:
        return [c for c in self.checks + self.rules if not c.ok]


def compare(batch: Side, stream: Side, catalogue: Catalogue, kafka_problems: list[str] | None = None,
            min_microbatches: int = 2) -> Comparison:
    cmp = Comparison()
    cmp.checks.append(Check("rows", f"{batch.rows:,}", f"{stream.rows:,}", batch.rows == stream.rows, "exact"))
    diff = abs(batch.global_score - stream.global_score)
    cmp.checks.append(Check("global_score", f"{batch.global_score:.15f}", f"{stream.global_score:.15f}",
                            diff <= SCORE_TOLERANCE and math.isfinite(diff),
                            f"|diff| = {diff:.1e} (tolerance {SCORE_TOLERANCE:.0e})"))
    if batch.stored_global_score is not None:
        # The pipeline stores the score rounded to 6 dp: the full-precision one must round to it.
        cmp.checks.append(Check("global_score (stored, 6 dp)", f"{batch.stored_global_score:.6f}",
                                f"{round(stream.global_score, 6):.6f}",
                                batch.stored_global_score == round(stream.global_score, 6),
                                "batch_metrics.csv vs stream rounded"))
    if stream.microbatches is not None:
        cmp.checks.append(Check("micro-batches", "1 partition", str(stream.microbatches),
                                stream.microbatches >= min_microbatches,
                                f">= {min_microbatches}, or the comparison is trivially true"))
    if kafka_problems is not None:
        cmp.checks.append(Check("kafka offsets", "", "exactly once" if not kafka_problems else "PROBLEM",
                                not kafka_problems, "; ".join(kafka_problems) or "every offset once, no gap"))

    uniqueness = {r.id for r in catalogue.rules if r.type in UNIQUENESS_TYPES}
    for rule in catalogue.rules:
        be, bf = batch.counts.get(rule.id, (None, None))
        se, sf = stream.counts.get(rule.id, (None, None))
        notes = []
        if be != se:
            notes.append(f"evaluated {be} vs {se}")
        if rule.id in uniqueness:
            notes.append("† not additive across micro-batches")
        cmp.rules.append(Check(rule.id + (" †" if rule.id in uniqueness else ""),
                               "-" if bf is None else f"{bf:,}", "-" if sf is None else f"{sf:,}",
                               bf is not None and bf == sf and be == se, "; ".join(notes)))
    return cmp


def render(cmp: Comparison, title: str) -> str:
    def table(header: list[str], rows: list[Check]) -> list[str]:
        cells = [header] + [[c.name, c.batch, c.stream, "OK" if c.ok else "MISMATCH", c.note] for c in rows]
        widths = [max(len(r[i]) for r in cells) for i in range(4)]
        right = {1, 2}
        out = []
        for r in cells:
            line = "  ".join(r[i].rjust(widths[i]) if i in right else r[i].ljust(widths[i]) for i in range(4))
            out.append(f"{line}  {r[4]}".rstrip())
        out.insert(1, "  ".join("-" * w for w in widths))
        return out

    lines = [title, ""]
    lines += table(["check", "batch", "stream", "result", ""], cmp.checks)
    lines += ["", f"failed_count per rule ({len(cmp.rules)} rules)", ""]
    lines += table(["rule", "batch", "stream", "result", ""], cmp.rules)
    lines += ["", "VERDICT: " + ("IDENTICAL — the engine is transport-agnostic on this month"
                                  if cmp.ok else f"{len(cmp.failures)} MISMATCH(ES): "
                                  + ", ".join(c.name for c in cmp.failures))]
    return "\n".join(lines)


def write_json_report(cmp: Comparison, path: Path, batch_id: str, batch: Side, stream: Side) -> None:
    """The comparison as JSON, for the pipeline explorer (scripts/build_frontend.py).

    No timestamp and no machine-specific value: the same comparison gives the same bytes, so a
    page generated from it stays byte-for-byte reproducible.
    """
    def rows(checks):
        return [{"name": c.name, "batch": c.batch, "stream": c.stream, "ok": c.ok, "note": c.note} for c in checks]

    document = {
        "batch_id": batch_id,
        "verdict": cmp.ok,
        "rows": {"batch": batch.rows, "stream": stream.rows},
        "global_score": {"batch": batch.global_score, "stream": stream.global_score,
                         "abs_diff": abs(batch.global_score - stream.global_score), "tolerance": SCORE_TOLERANCE},
        "microbatches": stream.microbatches,
        "checks": rows(cmp.checks),
        "rules": rows(cmp.rules),
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")


def write_report(cmp: Comparison, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["kind", "name", "batch", "stream", "ok", "note"])
        for kind, rows in (("check", cmp.checks), ("rule_failed_count", cmp.rules)):
            for c in rows:
                w.writerow([kind, c.name, c.batch, c.stream, c.ok, c.note])


# --------------------------------------------------------------------------- Kafka


def topic_state(bootstrap: str, topic: str) -> tuple[set[int], dict[int, int]]:
    """(partitions, end offset per partition). Read-only: no consumer group is joined."""
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            raise SystemExit(f"Topic {topic} not found on {bootstrap}: run `make stream-up` first")
        ends = consumer.end_offsets([TopicPartition(topic, p) for p in partitions])
        return set(partitions), {tp.partition: off for tp, off in ends.items()}
    finally:
        consumer.close()


# --------------------------------------------------------------------------- main


def main(argv: list[str] | None = None) -> int:
    cfg = load_settings()["streaming"]
    out_root = path_from_settings("results_dir") / "streaming"
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--batch", default=cfg["default_batch"], help="bronze partition, YYYY-MM")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=int(cfg["max_offsets_per_trigger"]))
    parser.add_argument("--bootstrap", default=cfg["bootstrap_servers"])
    parser.add_argument("--topic", default=cfg["topic"])
    parser.add_argument("--input", type=Path, default=path_from_settings("parquet_dir"))
    parser.add_argument("--out", type=Path, default=out_root / "verify")
    parser.add_argument("--checkpoint", type=Path, default=out_root / "_checkpoint" / "verify")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    from common.spark import get_spark
    from pipeline.run_batches import run_pipeline
    from streaming.codec import bronze_schema, find_batch
    from streaming.consume import MicroBatchScorer, kafka_stream, run_stream
    from streaming.produce import iter_rows, make_producer, produce, quiet_client_logs

    quiet_client_logs()
    catalogue = load_catalogue(CONFIG_DIR / "rules.yml")
    batch = find_batch(args.input, args.batch)
    microbatch_dir = args.out / "microbatches"
    # A fresh run: stale micro-batch files or a checkpoint would make the comparison lie.
    shutil.rmtree(microbatch_dir, ignore_errors=True)
    shutil.rmtree(args.checkpoint, ignore_errors=True)
    spark = get_spark("stream-verify")

    log.info("1/4 batch: pipeline on %s", batch.batch_id)
    reference = args.out / "batch_reference"
    run_pipeline(spark, args.input, reference, catalogue, batch.batch_id, batch.batch_id, overwrite=True)

    partitions, ends = topic_state(args.bootstrap, args.topic)
    if partitions != {0}:
        raise SystemExit(f"{args.topic} has partitions {sorted(partitions)}: the PoC expects exactly one (docs/09)")
    start = ends[0]
    log.info("2/4 produce: %s from offset %d", batch.batch_id, start)
    producer = make_producer(args.bootstrap)
    try:
        sent = produce(iter_rows(args.input, batch.batch_id), producer, args.topic, batch.batch_id)
    finally:
        producer.close()
    end = topic_state(args.bootstrap, args.topic)[1][0]
    log.info("   %s; topic end offset now %d", sent.summary(), end)
    if sent.failed or sent.acked != sent.sent or end - start != sent.sent:
        raise SystemExit(f"producer: {sent.sent} sent, {sent.acked} acked, {sent.failed} failed, "
                         f"but the topic grew by {end - start}: another producer is writing to {args.topic}?")

    log.info("3/4 stream: offsets %d..%d, %d records per micro-batch", start, end - 1, args.max_offsets_per_trigger)
    scorer = MicroBatchScorer(catalogue, bronze_schema(spark, args.input, batch), microbatch_dir)
    starting = json.dumps({args.topic: {"0": start}})
    run_stream(kafka_stream(spark, args.bootstrap, args.topic, starting, args.max_offsets_per_trigger),
               scorer, args.checkpoint, available_now=True)

    log.info("4/4 compare")
    records = read_microbatches(microbatch_dir)
    batch_result, stream_result = batch_side(reference, batch.batch_id, catalogue), stream_side(records, catalogue)
    cmp = compare(batch_result, stream_result, catalogue, offset_problems(records, start, end))
    write_report(cmp, args.out / "comparison.csv")
    write_json_report(cmp, args.out.parent / "verify_report.json", batch.batch_id, batch_result, stream_result)
    print(render(cmp, f"Batch vs stream — {batch.batch_id}: same rows, Parquet partition vs Kafka topic "
                      f"{args.topic} (<= {args.max_offsets_per_trigger:,} records per micro-batch)"))
    return 0 if cmp.ok else 1


if __name__ == "__main__":
    sys.exit(main())
