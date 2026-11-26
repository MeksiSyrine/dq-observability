"""The Spark Kafka connector is baked into the image (Dockerfile): nothing is resolved at run time.

The project once failed at run time with `basedir must be absolute: ?/.ivy2` when Spark tried
to resolve --packages as a user without a home directory. The connector is therefore copied
into pyspark's jars/ at build time, and these tests guard that:
  * the connector, its token provider, kafka-clients and commons-pool2 are in Spark's jars/,
    at the version of this Spark release;
  * a FRESH JVM (a subprocess, as `python -m streaming.consume` starts one) resolves the
    `kafka` source with spark.jars.packages unset, and Ivy never runs: the Ivy directory it is
    given is never created. Ivy is the only way Spark downloads a dependency, so no Ivy means
    no download. The bootstrap address is unreachable on purpose: loading the source must not
    contact a broker either.
Run offline to see it hold without a network at all (docs/09):
    docker run --rm --network none --hostname localhost -v "$PWD":/app -w /app dq-observability:latest \
        pytest -q -p no:cacheprovider tests/test_kafka_connector.py
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pyspark

JARS = Path(pyspark.__file__).parent / "jars"

FRESH_JVM = r"""
import sys
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[1]").appName("connector-check")
         .config("spark.ui.enabled", "false")
         .config("spark.jars.ivy", sys.argv[1])
         .getOrCreate())
assert spark.conf.get("spark.jars.packages", "") == "", "spark.jars.packages must stay unset"
df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "127.0.0.1:9")   # discard port: never contacted
      .option("subscribe", "never-contacted")
      .load())
assert df.isStreaming
print("KAFKA_SOURCE_COLUMNS=" + ",".join(df.columns))
spark.stop()
"""


def test_connector_jars_are_in_spark_jars_dir():
    names = sorted(p.name for p in JARS.glob("*.jar"))
    connector = [n for n in names if n.startswith("spark-sql-kafka-0-10_")]
    assert connector, "spark-sql-kafka-0-10 missing: rebuild the image (make build)"
    assert connector[0].endswith(f"-{pyspark.__version__}.jar"), connector
    for prefix in ("spark-token-provider-kafka-0-10_", "kafka-clients-", "commons-pool2-"):
        assert any(n.startswith(prefix) for n in names), f"{prefix}* missing from {JARS}"


def test_no_second_copy_of_a_jar_spark_ships():
    """install_spark_kafka.py skips artifacts Spark already has: one version of each on the classpath.

    Checked on what the install could have duplicated: the four added artifacts and the
    dependencies of kafka-clients that Spark itself ships. (Spark's own distribution carries two
    jline and two hive-shims jars; those predate this project and are not its concern.)
    """
    import re

    version = re.compile(r"-\d+(\.\d+)*([.-][A-Za-z0-9]+)*\.jar$")
    artifacts = [version.sub("", p.name) for p in JARS.glob("*.jar")]
    for name in ("spark-sql-kafka-0-10_2.13", "spark-token-provider-kafka-0-10_2.13", "kafka-clients",
                 "commons-pool2", "lz4-java", "snappy-java", "zstd-jni", "slf4j-api", "jsr305"):
        assert artifacts.count(name) == 1, f"{name}: {artifacts.count(name)} copies in {JARS}"


def test_kafka_source_loads_in_a_fresh_jvm_without_any_resolution(tmp_path):
    ivy = tmp_path / "ivy"
    env = {k: v for k, v in os.environ.items() if k != "PYSPARK_SUBMIT_ARGS"}  # no --packages sneaking in
    proc = subprocess.run([sys.executable, "-c", FRESH_JVM, str(ivy)],
                          capture_output=True, text=True, timeout=300, env=env)
    assert proc.returncode == 0, proc.stderr[-4000:]
    assert "KAFKA_SOURCE_COLUMNS=key,value,topic,partition,offset,timestamp,timestampType" in proc.stdout
    assert not ivy.exists(), "Ivy ran: something was resolved at run time"
    assert ":: resolving dependencies" not in proc.stderr
