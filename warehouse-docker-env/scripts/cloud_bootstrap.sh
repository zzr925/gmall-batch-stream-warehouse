#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

if [[ "${EUID}" -ne 0 ]]; then
  SUDO="sudo"
else
  SUDO=""
fi

echo "[1/5] Checking Docker Engine & Compose plugin..."
if ! command -v docker >/dev/null 2>&1; then
  if command -v apt-get >/dev/null 2>&1; then
    ${SUDO} apt-get update
    ${SUDO} apt-get install -y --no-install-recommends ca-certificates curl gnupg tar gzip python3 python3-pip
    curl -fsSL https://get.docker.com | ${SUDO} sh -s -- --mirror Aliyun
  elif command -v dnf >/dev/null 2>&1 || command -v yum >/dev/null 2>&1; then
    PKG_MGR="$(command -v dnf || command -v yum)"
    ${SUDO} "${PKG_MGR}" install -y curl ca-certificates tar gzip python3 python3-pip
    curl -fsSL https://get.docker.com | ${SUDO} sh -s -- --mirror Aliyun
  else
    echo "Unsupported OS package manager; install Docker manually." >&2
    exit 1
  fi
fi

if ! docker compose version >/dev/null 2>&1; then
  echo "Docker Compose v2 plugin is required (docker compose)." >&2
  exit 1
fi

${SUDO} systemctl enable --now docker >/dev/null 2>&1 || true

echo "[2/5] Applying sysctl and ulimit tuning for Doris / Kafka / HBase..."
${SUDO} tee /etc/sysctl.d/99-warehouse.conf >/dev/null <<'EOF'
vm.max_map_count = 2000000
vm.swappiness = 10
EOF
${SUDO} sysctl -w vm.max_map_count=2000000 >/dev/null
${SUDO} sysctl -w vm.swappiness=10 >/dev/null || true

${SUDO} tee /etc/security/limits.d/99-warehouse.conf >/dev/null <<'EOF'
* soft nofile 65536
* hard nofile 65536
* soft nproc 65536
* hard nproc 65536
EOF

echo "[3/5] Preparing runtime directories and .env..."
cd "${ENV_DIR}"
mkdir -p runtime/applog runtime/flink-extra-lib data logs
chmod 777 runtime/applog runtime/flink-extra-lib

if [[ ! -f .env ]]; then
  cp .env.example .env
fi

set -a
# shellcheck source=/dev/null
source .env
set +a

REALTIME_DIR="$(cd "${ENV_DIR}/${REALTIME_REPO_PATH:-../realtime-warehouse}" && pwd)"
OFFLINE_DIR="$(cd "${ENV_DIR}/${OFFLINE_REPO_PATH:-../gmall-offline-data-warehouse}" && pwd)"

echo "[4/5] Restoring executable permissions and rendering offline project.env..."
chmod 644 "${ENV_DIR}"/config/mysql/*.cnf 2>/dev/null || true
find "${ENV_DIR}" "${REALTIME_DIR}" "${OFFLINE_DIR}" -type f -name '*.sh' -exec chmod +x {} +
chmod +x \
  "${ENV_DIR}/scripts/shims/hadoop" \
  "${ENV_DIR}/scripts/shims/hive" \
  "${ENV_DIR}/scripts/shims/spark-sql" \
  "${ENV_DIR}/scripts/shims/seatunnel/bin/seatunnel.sh" \
  "${ENV_DIR}/tools/load_generator.py" \
  "${ENV_DIR}/tools/reconcile_batch_stream.py"

sed "s|__WAREHOUSE_ENV_DIR__|${ENV_DIR}|g" \
  "${ENV_DIR}/config/offline/project.env.template" > "${OFFLINE_DIR}/conf/project.env"

echo "[5/5] Installing Python CLI dependencies (pymysql / kafka-python-ng)..."
if command -v python3 >/dev/null 2>&1; then
  python3 -m pip install --upgrade pip >/dev/null 2>&1 || true
  python3 -m pip install -r "${ENV_DIR}/tools/requirements.txt"
fi

echo "Bootstrap finished."
echo "REALTIME_DIR=${REALTIME_DIR}"
echo "OFFLINE_DIR=${OFFLINE_DIR}"
echo "OFFLINE_CONF=${OFFLINE_DIR}/conf/project.env"
