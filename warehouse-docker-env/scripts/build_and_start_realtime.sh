#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${ENV_DIR}"

if [[ -f .env ]]; then
  set -a
  # shellcheck source=/dev/null
  source .env
  set +a
fi

REALTIME_DIR="$(cd "${ENV_DIR}/${REALTIME_REPO_PATH:-../realtime-warehouse}" && pwd)"
SELECTOR="all"
SKIP_BUILD=0
FORCE_RECREATE=0
PARALLELISM="${JOB_PARALLELISM:-1}"
STARTUP_MODE="${REALTIME_KAFKA_STARTUP_MODE:-latest}"
STARTUP_TIMESTAMP="${REALTIME_KAFKA_STARTUP_TIMESTAMP:-}"
FROM_SAVEPOINT=""
ALLOW_NON_RESTORED=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --selector)
      SELECTOR="${2:-all}"
      shift 2
      ;;
    --skip-build)
      SKIP_BUILD=1
      shift
      ;;
    --force-recreate)
      FORCE_RECREATE=1
      shift
      ;;
    --parallelism)
      PARALLELISM="${2:-1}"
      shift 2
      ;;
    --startup-mode)
      STARTUP_MODE="${2:-latest}"
      shift 2
      ;;
    --startup-timestamp)
      STARTUP_TIMESTAMP="${2:-}"
      shift 2
      ;;
    --from-savepoint)
      FROM_SAVEPOINT="${2:-}"
      shift 2
      ;;
    --allow-non-restored)
      ALLOW_NON_RESTORED=1
      shift
      ;;
    all|ods|dim|dwd|dws)
      SELECTOR="$1"
      shift
      ;;
    *)
      echo "Usage: $0 [--selector all|ods|dim|dwd|dws] [--skip-build] [--force-recreate] [--parallelism <N>] [--startup-mode latest|earliest|timestamp|group-offsets] [--startup-timestamp <ms>] [--from-savepoint <path>] [--allow-non-restored]" >&2
      exit 64
      ;;
  esac
done

mkdir -p "${ENV_DIR}/runtime/flink-extra-lib"
COMMON_SRC_JAR="${REALTIME_DIR}/realtime-common/target/realtime-common-1.0-SNAPSHOT.jar"
COMMON_DST_JAR="${ENV_DIR}/runtime/flink-extra-lib/realtime-common-1.0-SNAPSHOT.jar"

old_hash=""
if [[ -f "${COMMON_DST_JAR}" ]]; then
  old_hash="$(sha256sum "${COMMON_DST_JAR}" | awk '{print $1}')"
fi

if [[ "${SKIP_BUILD}" -eq 0 ]]; then
  echo "[1/4] Building realtime-warehouse and running JUnit unit tests via maven-builder..."
  docker compose --profile build run --rm maven-builder mvn clean package -DskipTests=false
else
  echo "[1/4] Skipping Maven build (--skip-build)."
fi

echo "[2/4] Staging realtime-common jar into ./runtime/flink-extra-lib/..."
if [[ ! -f "${COMMON_SRC_JAR}" ]]; then
  echo "[ERROR] Missing ${COMMON_SRC_JAR}. Run without --skip-build first." >&2
  exit 1
fi
cp -f "${COMMON_SRC_JAR}" "${COMMON_DST_JAR}"
new_hash="$(sha256sum "${COMMON_DST_JAR}" | awk '{print $1}')"

recreate_flag=""
if [[ "${FORCE_RECREATE}" -eq 1 ]] || [[ "${old_hash}" != "${new_hash}" ]]; then
  recreate_flag="--force-recreate"
  echo "[3/4] Ensuring Flink cluster and realtime-publisher are running (force-recreate triggered)..."
else
  echo "[3/4] Ensuring Flink cluster and realtime-publisher are running (non-destructive up -d)..."
fi

docker compose --profile realtime up -d ${recreate_flag} \
  flink-jobmanager flink-taskmanager1 flink-taskmanager2 realtime-publisher

i=0
until curl -fsS http://127.0.0.1:8081/overview >/dev/null 2>&1; do
  i=$((i + 1))
  if [[ "${i}" -ge 40 ]]; then
    echo "Timed out waiting for Flink JobManager REST API (:8081)" >&2
    exit 1
  fi
  sleep 3
done

echo "[4/4] Submitting Flink jobs (selector=${SELECTOR}, parallelism=${PARALLELISM}, startup=${STARTUP_MODE})..."
submit_args=("${SELECTOR}")
if [[ -n "${FROM_SAVEPOINT}" ]]; then
  submit_args=("--from-savepoint" "${FROM_SAVEPOINT}" "${submit_args[@]}")
  if [[ "${ALLOW_NON_RESTORED}" -eq 1 ]]; then
    submit_args=("--allow-non-restored" "${submit_args[@]}")
  fi
fi

docker exec \
  -e "JOB_PARALLELISM=${PARALLELISM}" \
  -e "DWS_OUT_OF_ORDER_SECONDS=${DWS_OUT_OF_ORDER_SECONDS:-5}" \
  -e "REALTIME_KAFKA_STARTUP_MODE=${STARTUP_MODE}" \
  -e "REALTIME_KAFKA_STARTUP_TIMESTAMP=${STARTUP_TIMESTAMP}" \
  flink-jobmanager bash /opt/realtime-warehouse/scripts/submit_all_jobs.sh "${submit_args[@]}"
