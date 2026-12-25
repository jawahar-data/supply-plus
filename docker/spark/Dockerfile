# SupplyPulse — Lightweight PySpark 3.5.5 Job Container (local[2], 16 GB laptop target)
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark \
    PYTHONPATH=/opt/supplypulse \
    HOME=/root

RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps \
        curl \
    && rm -rf /var/lib/apt/lists/*

COPY docker/spark/requirements-spark.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir -r /tmp/requirements-spark.txt && rm /tmp/requirements-spark.txt

# Pre-cache Spark Kafka connector JARs once at build time so runtime jobs need zero internet
RUN python -c "from pyspark.sql import SparkSession; s = SparkSession.builder.master('local[1]').config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5').config('spark.ui.enabled', 'false').getOrCreate(); s.stop()" \
    && cp /root/.ivy2/jars/*.jar /usr/local/lib/python3.12/site-packages/pyspark/jars/ \
    && rm -rf /root/.ivy2

WORKDIR /opt/supplypulse
