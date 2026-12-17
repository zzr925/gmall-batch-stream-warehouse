#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${ENV_DIR}"

OFFLINE_COMPUTE_SERVICES=(
  hive-metastore
  hive-server2
  spark-master
  spark-worker
  seatunnel
)

RETAINED_SHARED_SERVICES=(
  mysql
  kafka1
  kafka2
  kafka3
  vector
  namenode
  datanode1
  datanode2
  flink-jobmanager
  flink-taskmanager1
)

echo "[StopOfflineCompute] Stopping offline compute services only: ${OFFLINE_COMPUTE_SERVICES[*]}"
docker compose --profile offline stop "${OFFLINE_COMPUTE_SERVICES[@]}"

echo "[StopOfflineCompute] Verifying shared infrastructure and CDC services remain running:"
for svc in "${RETAINED_SHARED_SERVICES[@]}"; do
  running="$(docker inspect -f '{{.State.Running}}' "${svc}" 2>/dev/null || echo "not_created")"
  echo "  - ${svc}: running=${running}"
done

for required in mysql kafka1 namenode; do
  state="$(docker inspect -f '{{.State.Running}}' "${required}" 2>/dev/null || echo "false")"
  if [[ "${state}" != "true" ]]; then
    echo "[ERROR] Critical shared service ${required} is not running (state=${state})." >&2
    exit 1
  fi
done

echo "[StopOfflineCompute] Done. Shared MySQL/Kafka/HDFS/Vector/Flink-CDC services were preserved."
