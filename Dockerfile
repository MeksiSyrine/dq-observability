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

# Source code and data are bind-mounted at runtime (see docker-compose.yml),
# so the image only holds the environment and rebuilds are rare.
CMD ["bash"]
