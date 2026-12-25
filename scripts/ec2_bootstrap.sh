#!/usr/bin/env bash
# SupplyPulse — Idempotent Ubuntu 24.04 EC2 Bootstrap Script
# Provisions Docker Engine, 4 GB swap safety net, repo clone, strong .env
# (configured for AWS S3 via EC2 IAM Instance Role — zero stored AWS keys),
# builds container images, and starts core + Airflow + Streamlit.
set -euo pipefail

REPO_URL="${REPO_URL:-https://github.com/jawahar-data/supply-plus.git}"
REPO_DIR="${REPO_DIR:-$HOME/supplypulse}"
S3_BUCKET="${S3_BUCKET:-supplypulse-archive}"
AWS_REGION="${AWS_REGION:-ap-southeast-2}"
S3_PREFIX="${S3_PREFIX:-supplypulse}"

echo "=== 1. Base packages & 4 GB swap safety net ==="
sudo apt-get update -y
sudo apt-get install -y ca-certificates curl git openssl python3

if ! sudo swapon --show | grep -q '/swapfile'; then
  sudo fallocate -l 4G /swapfile || sudo dd if=/dev/zero of=/swapfile bs=1M count=4096 status=none
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile
  sudo swapon /swapfile
  if ! grep -q '^/swapfile ' /etc/fstab; then
    echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
  fi
fi

echo "=== 2. Docker Engine & Compose v2 ==="
if ! command -v docker >/dev/null 2>&1; then
  sudo install -m 0755 -d /etc/apt/keyrings
  sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  sudo chmod a+r /etc/apt/keyrings/docker.asc
  # shellcheck disable=SC1091
  . /etc/os-release
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu ${VERSION_CODENAME} stable" | \
    sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
  sudo apt-get update -y
  sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER" || true

DOCKER_GID="$(getent group docker | cut -d: -f3)"

echo "=== 3. Clone or update SupplyPulse repository ==="
if [ ! -d "$REPO_DIR/.git" ]; then
  git clone "$REPO_URL" "$REPO_DIR"
else
  git -C "$REPO_DIR" pull --ff-only
fi
cd "$REPO_DIR"

echo "=== 4. Generate .env with fresh secrets (EC2 IAM Role for S3) ==="
if [ ! -f .env ]; then
  PG_PASS="$(openssl rand -hex 20)"
  RO_PASS="$(openssl rand -hex 20)"
  AF_PASS="$(openssl rand -hex 16)"
  AF_FERNET="$(python3 -c 'import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())')"
  cat > .env <<EOF
POSTGRES_DB=supplypulse
POSTGRES_USER=supplypulse
POSTGRES_PASSWORD=${PG_PASS}
POSTGRES_PORT=5432

KAFKA_HOST_PORT=29092
KAFKA_HEAP_OPTS="-Xmx512m -Xms256m"

HUB_REGION=INDIA_APAC
WEATHER_PROVIDER=open_meteo

STORAGE_BACKEND=local
SPARK_DRIVER_MEMORY=1g

AIRFLOW_PORT=8080
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=${AF_PASS}
AIRFLOW_FERNET_KEY=${AF_FERNET}
HOST_REPO_PATH=${REPO_DIR}
DOCKER_GID=${DOCKER_GID}

STREAMLIT_BIND_ADDR=0.0.0.0
STREAMLIT_PORT=8501
DASHBOARD_DB_USER=supplypulse_reader
DASHBOARD_DB_PASSWORD=${RO_PASS}

ARCHIVE_STORAGE_BACKEND=s3
S3_BUCKET=${S3_BUCKET}
S3_PREFIX=${S3_PREFIX}
S3_ENDPOINT_URL=
AWS_REGION=${AWS_REGION}
EOF
  chmod 600 .env
  echo "Generated .env with random passwords and IAM-role S3 config (bucket=${S3_BUCKET}, region=${AWS_REGION})."
  echo "View Airflow login later with: grep AIRFLOW_ADMIN_ $REPO_DIR/.env"
fi

mkdir -p data/bronze data/silver data/gold data/checkpoints data/reference
# Allow Airflow & tools containers to write generated data/quality files cleanly
chmod -R a+rX config ingestion processing quality dbt_supplypulse dags dashboard scripts

echo "=== 5. Build Spark, Tools, Airflow & Streamlit images ==="
sudo docker compose --profile core --profile spark --profile tools --profile airflow --profile app build

echo "=== 6. Start Core Infrastructure & Sync Read-Only DB Role Password ==="
sudo docker compose --profile core up -d
for _ in $(seq 1 30); do
  if sudo docker exec supplypulse-postgres pg_isready -U supplypulse -d supplypulse >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

PG_USER="$(grep '^POSTGRES_USER=' .env | cut -d= -f2-)"
PG_DB="$(grep '^POSTGRES_DB=' .env | cut -d= -f2-)"
RO_USER="$(grep '^DASHBOARD_DB_USER=' .env | cut -d= -f2-)"
RO_PASS="$(grep '^DASHBOARD_DB_PASSWORD=' .env | cut -d= -f2-)"
sudo docker exec -i supplypulse-postgres psql -v ON_ERROR_STOP=1 -U "${PG_USER}" -d "${PG_DB}" \
  -c "ALTER ROLE ${RO_USER} WITH LOGIN PASSWORD '${RO_PASS}';"

echo "=== 7. Start Airflow & Streamlit ==="
sudo docker compose --profile core --profile airflow --profile app up -d

echo "=== Bootstrap Complete ==="
IMDS_TOKEN="$(curl -sf --max-time 2 -X PUT 'http://169.254.169.254/latest/api/token' -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' || true)"
PUBLIC_IP="$(curl -sf --max-time 2 -H "X-aws-ec2-metadata-token: ${IMDS_TOKEN}" 'http://169.254.169.254/latest/meta-data/public-ipv4' || echo '<EC2_PUBLIC_IP>')"
echo "Dashboard: http://${PUBLIC_IP}:8501"
echo "Airflow UI (SSH tunnel only): ssh -L 8080:127.0.0.1:8080 ubuntu@${PUBLIC_IP}"
echo "Next: check docker status with 'sudo docker compose ps', then trigger DAGs 'supplypulse_end_to_end' and 's3_archive_parquet'."
echo "Reminder: EC2 Metadata response hop limit must be 2 so Docker containers can use the IAM Instance Role."
