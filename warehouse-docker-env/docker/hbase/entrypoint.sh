#!/usr/bin/env bash
set -euo pipefail

wait_for_port() {
  local host="$1"
  local port="$2"
  local retries="${3:-60}"
  local i=0
  until nc -z "${host}" "${port}" >/dev/null 2>&1; do
    i=$((i + 1))
    if [[ "${i}" -ge "${retries}" ]]; then
      echo "Timed out waiting for ${host}:${port}" >&2
      exit 1
    fi
    sleep 2
  done
}

echo "[HBase] Waiting for zookeeper:2181 and namenode:8020..."
wait_for_port zookeeper 2181 60
wait_for_port namenode 8020 60

echo "[HBase] Starting HBase Master..."
hbase-daemon.sh start master

wait_for_port hbase 16000 60
echo "[HBase] Master ready on :16000; starting RegionServer in foreground..."
exec hbase regionserver start
