#!/usr/bin/env python3
"""Install the Spark Kafka connector into pyspark's own jars/ directory. BUILD TIME ONLY.

Run by the Dockerfile. At run time the connector is then on Spark's default classpath: no
--packages, no spark.jars.packages, no Ivy resolution, no network. (A runtime Ivy resolution
already failed once in this project with "basedir must be absolute: ?/.ivy2", because the
container user has no home directory.)

How: Spark's own resolver (the one --packages uses) resolves
org.apache.spark:spark-sql-kafka-0-10_<scala>:<spark version> and its transitive dependencies
into a throw-away Ivy directory. Versions are therefore exactly the ones this Spark release
declares, not guessed. Only artifacts Spark does not already ship are copied: copying a second
version of a jar Spark has (lz4, snappy, zstd, slf4j) would put two versions on the classpath.
"""
from __future__ import annotations

import os
import re
import shutil
import sys
import tempfile
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession

JARS = Path(pyspark.__file__).parent / "jars"
# The trailing version only: 'spark-sql-kafka-0-10_2.13-4.3.0.jar' keeps its '-0-10_2.13'.
VERSION_SUFFIX = re.compile(r"-\d+(\.\d+)*([.-][A-Za-z0-9]+)*\.jar$")


def artifact(jar_name: str) -> str:
    """'lz4-java-1.8.0.jar' -> 'lz4-java', 'zstd-jni-1.5.7-7.jar' -> 'zstd-jni'."""
    return VERSION_SUFFIX.sub("", jar_name)


def main() -> int:
    scala = re.search(r"scala-library-(\d+\.\d+)", " ".join(p.name for p in JARS.iterdir()))
    if not scala:
        print(f"no scala-library jar in {JARS}", file=sys.stderr)
        return 1
    coordinate = f"org.apache.spark:spark-sql-kafka-0-10_{scala.group(1)}:{pyspark.__version__}"
    print(f"Resolving {coordinate}")

    shipped = {artifact(p.name) for p in JARS.glob("*.jar")}
    ivy = Path(tempfile.mkdtemp(prefix="ivy-build-"))
    # This runs as root at build time. Spark's default local dir (SPARK_LOCAL_DIRS=/tmp/spark in
    # the image) would be created root-owned inside the image, and every later Spark start, as
    # the host user, would fail with AccessDeniedException. Use a throw-away dir instead.
    os.environ["SPARK_LOCAL_DIRS"] = str(ivy / "local")
    try:
        spark = (SparkSession.builder.master("local[1]").appName("install-kafka-connector")
                 .config("spark.jars.packages", coordinate)
                 .config("spark.jars.ivy", str(ivy))
                 .config("spark.ui.enabled", "false")
                 .getOrCreate())
        spark.stop()
        resolved = sorted((ivy / "jars").glob("*.jar"))
        if not resolved:
            print("Ivy resolved nothing", file=sys.stderr)
            return 1
        copied, skipped = [], []
        for jar in resolved:
            name = jar.name.split("_", 1)[1]  # Ivy prefixes the group: 'org.lz4_lz4-java-1.8.0.jar'
            if artifact(name) in shipped:
                skipped.append(name)
                continue
            shutil.copy2(jar, JARS / name)
            copied.append(name)
        print("Copied into", JARS, *copied, sep="\n  ")
        print("Already shipped by Spark (kept Spark's version):", *skipped, sep="\n  ")
        if not any(n.startswith("spark-sql-kafka-0-10") for n in copied):
            print("the connector itself was not copied", file=sys.stderr)
            return 1
    finally:
        shutil.rmtree(ivy, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
