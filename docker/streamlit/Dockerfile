# SupplyPulse — Lightweight Streamlit Dashboard Container (Phase 7, 16 GB laptop target)
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    STREAMLIT_SERVER_HEADLESS=true \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false

RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY dashboard/requirements-phase7.txt /tmp/requirements-phase7.txt
RUN pip install --no-cache-dir -r /tmp/requirements-phase7.txt && rm /tmp/requirements-phase7.txt

WORKDIR /app
COPY dashboard/streamlit_app /app

EXPOSE 8501
CMD ["streamlit", "run", "Home.py", "--server.port=8501", "--server.address=0.0.0.0"]
