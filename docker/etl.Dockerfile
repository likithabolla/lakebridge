FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    SPARK_LOCAL_IP=127.0.0.1 \
    LB_JDBC_JAR=/opt/spark-extra/postgresql.jar \
    LB_IVY_DIR=/opt/ivy

# Java 17 is required by Spark 4.x; procps is used by Spark's launch scripts
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
 && rm -rf /var/lib/apt/lists/*

# PostgreSQL JDBC driver, so Spark can read the source warehouse
RUN mkdir -p /opt/spark-extra /opt/ivy \
 && curl -fsSL -o /opt/spark-extra/postgresql.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar

COPY docker/requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt

# Download the Delta Lake jars now, so jobs start fast. A failure here is not fatal:
# the jars would then be downloaded the first time a job runs.
COPY docker/warm_spark.py /tmp/warm_spark.py
RUN python /tmp/warm_spark.py || echo "Spark warm-up skipped; Delta jars will download on first use"

WORKDIR /app
