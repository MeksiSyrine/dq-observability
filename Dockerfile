# Image used for every step of the project (profiling, rules, pipeline, experiments).
# PySpark runs in local mode inside the container; DuckDB is the comparison engine.
FROM python:3.13-slim-bookworm

# Java is required by Spark. default-jre-headless gives a stable JAVA_HOME on amd64 and arm64.
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps curl unzip \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app/src \
    # The container runs as the host user (see docker-compose.yml), which has no home directory.
    HOME=/tmp \
    SPARK_LOCAL_DIRS=/tmp/spark

WORKDIR /app

COPY requirements.txt .
RUN --mount=type=cache,target=/tmp/pip-cache pip install --cache-dir /tmp/pip-cache --default-timeout=120 --retries=10 -r requirements.txt

# Spark Kafka connector for the streaming proof of concept (docs/09), resolved HERE, at build
# time, into pyspark's own jars/ directory. At run time it is on the default classpath: no
# --packages, no Ivy, no network (a runtime Ivy resolution failed once with
# "basedir must be absolute: ?/.ivy2"). tests/test_kafka_connector.py checks it stays that way.
COPY scripts/install_spark_kafka.py /tmp/install_spark_kafka.py
# The build runs as root: leave nothing root-owned in /tmp, which the host user writes at run time.
RUN python /tmp/install_spark_kafka.py \
    && rm -rf /tmp/install_spark_kafka.py /tmp/spark /tmp/hsperfdata_root

# Source code and data are bind-mounted at runtime (see docker-compose.yml),
# so the image only holds the environment and rebuilds are rare.
CMD ["bash"]
