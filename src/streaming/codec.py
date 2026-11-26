"""Wire format between the producer and the consumer: one bronze row = one JSON object.

The only place where a value could be altered in transit, so it is deliberately minimal:
  * every bronze column is a string (CLAUDE.md, decision 1) and travels as a JSON string,
    byte for byte — no trimming, no type inference, no normalisation;
  * NULL travels as JSON null and a blank as "" — presence and blankness are measured
    separately (decision 5), so they must stay distinct on the wire;
  * the consumer parses with the bronze schema read from the partition itself and in FAILFAST
    mode: a malformed message stops the stream instead of becoming a row of NULLs that every
    completeness rule would silently count.
"""
from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from pipeline.run_batches import Batch, list_batches, read_batch


def find_batch(root: Path, batch_id: str) -> Batch:
    for b in list_batches(root):
        if b.batch_id == batch_id:
            return b
    raise SystemExit(f"No bronze partition for batch {batch_id} under {root}")


def bronze_schema(spark: SparkSession, root: Path, batch: Batch) -> StructType:
    """The schema the batch pipeline sees for this partition: same columns, same order."""
    return read_batch(spark, root, batch).schema


def encode(row: dict) -> bytes:
    return json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def decode(kafka_df: DataFrame, schema: StructType) -> DataFrame:
    """Kafka records -> bronze rows, plus the Kafka coordinates under _kafka_*."""
    parsed = F.from_json(F.col("value").cast("string"), schema, {"mode": "FAILFAST"})
    return kafka_df.select(
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        parsed.alias("_row"),
    ).select("_kafka_partition", "_kafka_offset", "_row.*")


def bronze_columns(df: DataFrame) -> DataFrame:
    """Drop the Kafka coordinates: what is left has exactly the batch pipeline's columns."""
    return df.drop("_kafka_partition", "_kafka_offset")
