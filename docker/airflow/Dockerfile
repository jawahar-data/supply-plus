# SupplyPulse — Apache Airflow 2.10.5 (Python 3.12, LocalExecutor)
# Installs only the lightweight Docker CLI so DAG tasks execute Spark, GX, dbt,
# and ingestion in isolated sibling containers (no Java/SQLAlchemy conflicts).
FROM apache/airflow:2.10.5-python3.12

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
        docker.io \
    && rm -rf /var/lib/apt/lists/*

USER airflow
