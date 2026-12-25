# SupplyPulse — Lightweight Tools Container (0 MB idle; invoked by Airflow DAGs)
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/supplypulse

COPY docker/tools/requirements-tools.txt /tmp/requirements-tools.txt
RUN pip install --no-cache-dir -r /tmp/requirements-tools.txt && rm /tmp/requirements-tools.txt

WORKDIR /opt/supplypulse
