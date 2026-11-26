"""Score a Kafka topic micro-batch by micro-batch with the EXISTING rule engine.

Usage:
    python -m streaming.consume                       # from the earliest offset, until idle
    python -m streaming.consume --max-batches 5       # stop after 5 micro-batches

spark.readStream.format("kafka") -> foreachBatch(MicroBatchScorer). Inside foreachBatch each
micro-batch is an ordinary, static DataFrame, so it is handed to rules.engine.evaluate_batch —
the same function, unchanged, that the batch pipeline calls on a Parquet partition. There is no
streaming code path in the engine: this is the point of foreachBatch (docs/09).

Per micro-batch, results/streaming/<run>/microbatches/epoch-NNNNNN.json holds the row count,
the Kafka offset range and every rule's (evaluated_count, failed_count). Those counts are
additive across micro-batches; scores are not (a ratio of sums is not a sum of ratios), which is
why streaming.verify sums counts and rescores, and never averages micro-batch scores.

The file is named by epoch id and written atomically: if Spark replays an epoch after a failure,
it overwrites the same file instead of adding a second copy.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from common.config import CONFIG_DIR, load_settings, path_from_settings
from common.spark import get_spark
from common.timing import measure
from rules.engine import Catalogue, compute_scores, evaluate_batch, load_catalogue
from streaming.codec import bronze_columns, bronze_schema, decode, find_batch

log = logging.getLogger("consume")


class MicroBatchScorer:
    """The foreachBatch function: (DataFrame of Kafka records, epoch id) -> one metrics file."""

    def __init__(self, catalogue: Catalogue, schema: StructType, out_dir: Path):
        self.catalogue = catalogue
        self.schema = schema
        self.out_dir = out_dir
        self.batches = 0
        self.rows = 0
        self.last_batch_at = time.monotonic()
        out_dir.mkdir(parents=True, exist_ok=True)

    def __call__(self, kafka_df: DataFrame, epoch_id: int) -> None:
        with measure() as m:
            # Persisted: the engine runs two Spark jobs and the offsets one more; without it each
            # would read the micro-batch from Kafka again.
            decoded = decode(kafka_df, self.schema).persist()
            try:
                stats = decoded.agg(
                    F.count(F.lit(1)).alias("rows"),
                    F.min("_kafka_offset").alias("first"), F.max("_kafka_offset").alias("last"),
                    F.countDistinct("_kafka_offset").alias("distinct"),
                    F.collect_set("_kafka_partition").alias("partitions"),
                ).first()
                if stats["rows"] == 0:
                    return
                # THE call. Same function, same arguments as pipeline.run_batches.process_batch.
                evaluation = evaluate_batch(bronze_columns(decoded), self.catalogue, f"stream-epoch-{epoch_id}")
                rules = [r.asDict() for r in evaluation.results.collect()]
                score = compute_scores(evaluation.results, self.catalogue)["global_score"]
            finally:
                decoded.unpersist()

        record = {
            "epoch": epoch_id,
            "rows": evaluation.batch_row_count,
            "kafka_rows": stats["rows"],
            "partitions": sorted(stats["partitions"]),
            "first_offset": stats["first"],
            "last_offset": stats["last"],
            "distinct_offsets": stats["distinct"],
            # Informational only: a micro-batch score, never averaged (module doc).
            "microbatch_global_score": score,
            "seconds": m["seconds"],
            "rules": [{"rule_id": r["rule_id"], "evaluated_count": r["evaluated_count"],
                       "failed_count": r["failed_count"]} for r in rules],
        }
        path = self.out_dir / f"epoch-{epoch_id:06d}.json"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(record, indent=1), encoding="utf-8")
        os.replace(tmp, path)

        self.batches += 1
        self.rows += record["rows"]
        self.last_batch_at = time.monotonic()
        log.info("micro-batch %d: %s rows, offsets %d..%d, micro-batch score %.4f, %.1f s (total %s rows)",
                 epoch_id, f"{record['rows']:,}", record["first_offset"], record["last_offset"],
                 score, m["seconds"], f"{self.rows:,}")


def kafka_stream(spark: SparkSession, bootstrap: str, topic: str, starting_offsets: str,
                 max_offsets_per_trigger: int) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)
            .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
            .option("failOnDataLoss", "true")
            .load())


def run_stream(stream: DataFrame, scorer: MicroBatchScorer, checkpoint: Path, *,
               available_now: bool = False, max_batches: int | None = None,
               idle_timeout: float | None = None, poll: float = 1.0) -> None:
    """Run the query until it ends (available_now), or max_batches, or idle_timeout.

    available_now: process what the topic holds at start, in maxOffsetsPerTrigger slices, then
    stop by itself — the verification's mode. Otherwise a 2 s processing-time trigger for the
    demo, which then needs max_batches or idle_timeout to terminate.
    """
    writer = stream.writeStream.foreachBatch(scorer).option("checkpointLocation", str(checkpoint))
    writer = writer.trigger(availableNow=True) if available_now else writer.trigger(processingTime="2 seconds")
    query = writer.start()
    try:
        while query.isActive:
            query.awaitTermination(poll)
            if max_batches is not None and scorer.batches >= max_batches:
                log.info("--max-batches %d reached, stopping", max_batches)
                break
            if idle_timeout is not None and time.monotonic() - scorer.last_batch_at > idle_timeout:
                log.info("no new micro-batch for %.0f s, stopping", idle_timeout)
                break
    finally:
        if query.isActive:
            query.stop()
    if query.exception() is not None:
        raise RuntimeError(f"streaming query failed: {query.exception()}")


def main(argv: list[str] | None = None) -> int:
    cfg = load_settings()["streaming"]
    out_root = path_from_settings("results_dir") / "streaming"
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--max-batches", type=int, default=None, help="stop after N micro-batches")
    parser.add_argument("--idle-timeout", type=float, default=float(cfg["idle_timeout_seconds"]),
                        help="stop after this many seconds without a micro-batch")
    parser.add_argument("--batch", default=cfg["default_batch"],
                        help="bronze partition whose schema the messages follow")
    parser.add_argument("--starting-offsets", default="earliest",
                        help="earliest | latest | Spark JSON; ignored when the checkpoint exists")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=int(cfg["max_offsets_per_trigger"]))
    parser.add_argument("--bootstrap", default=cfg["bootstrap_servers"])
    parser.add_argument("--topic", default=cfg["topic"])
    parser.add_argument("--input", type=Path, default=path_from_settings("parquet_dir"))
    parser.add_argument("--out", type=Path, default=out_root / "consume")
    parser.add_argument("--checkpoint", type=Path, default=out_root / "_checkpoint" / "consume")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)  # one INFO line per foreachBatch callback

    spark = get_spark("stream-consume")
    catalogue = load_catalogue(CONFIG_DIR / "rules.yml")
    schema = bronze_schema(spark, args.input, find_batch(args.input, args.batch))
    scorer = MicroBatchScorer(catalogue, schema, args.out / "microbatches")
    log.info("Consuming %s from %s, %d records per micro-batch, metrics in %s",
             args.topic, args.bootstrap, args.max_offsets_per_trigger, scorer.out_dir)
    run_stream(kafka_stream(spark, args.bootstrap, args.topic, args.starting_offsets,
                            args.max_offsets_per_trigger),
               scorer, args.checkpoint, max_batches=args.max_batches, idle_timeout=args.idle_timeout)
    print(f"{scorer.batches} micro-batch(es), {scorer.rows:,} rows scored; metrics in {scorer.out_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
