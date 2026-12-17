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

MODE="all"
RESET_DORIS=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)
      MODE="${2:-}"
      shift 2
      ;;
    --reset-doris)
      RESET_DORIS=1
      shift
      ;;
    *)
      echo "Usage: $0 [--mode all|core|offline|realtime|viz] [--reset-doris]" >&2
      exit 64
      ;;
  esac
done

REALTIME_DIR="$(cd "${ENV_DIR}/${REALTIME_REPO_PATH:-../realtime-warehouse}" && pwd)"
MYSQL_PASS="${MYSQL_ROOT_PASSWORD:-root123456}"
DORIS_PASS="${DORIS_ROOT_PASSWORD:-}"

doris_mysql() {
  local extra_args=()
  if [[ -n "${DORIS_PASS}" ]]; then
    extra_args+=("-p${DORIS_PASS}")
  fi
  docker exec -i mysql mysql -h doris-fe -P 9030 -u root "${extra_args[@]}" "$@"
}

wait_for_cmd() {
  local desc="$1"
  local retries="$2"
  shift 2
  local i=0
  until "$@" >/dev/null 2>&1; do
    i=$((i + 1))
    if [[ "${i}" -ge "${retries}" ]]; then
      echo "Timed out waiting for ${desc}" >&2
      exit 1
    fi
    sleep 3
  done
}

init_core() {
  echo "[Init/Core] Waiting for Kafka cluster..."
  wait_for_cmd "Kafka1" 40 docker exec kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:29092 --list

  local topics=(
    topic_log topic_db dirty_data
    dwd_traffic_start dwd_traffic_err dwd_traffic_page dwd_traffic_action dwd_traffic_display
    dwd_interaction_comment_info dwd_interaction_favor_add
    dwd_tool_coupon_get dwd_tool_coupon_use
    dwd_trade_cart_add dwd_trade_order_detail dwd_trade_order_cancel
    dwd_trade_order_payment_success dwd_trade_order_refund dwd_trade_refund_payment_success
    dwd_user_register
  )
  for t in "${topics[@]}"; do
    docker exec kafka1 /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka1:29092 \
      --create --if-not-exists \
      --topic "${t}" \
      --partitions 4 \
      --replication-factor 3 >/dev/null
  done
  echo "[Init/Core] Kafka topics ready (${#topics[@]} topics)."

  echo "[Init/Core] Waiting for HDFS NameNode..."
  wait_for_cmd "HDFS NameNode" 40 docker exec namenode hdfs dfs -test -e /
  docker exec namenode hdfs dfsadmin -safemode wait >/dev/null 2>&1 || true
  docker exec namenode hdfs dfs -mkdir -p \
    /origin_data/gmall/db \
    /origin_data/gmall/log/topic_log \
    /warehouse/gmall \
    /flink/checkpoints \
    /flink/savepoints \
    /hbase
  docker exec namenode hdfs dfs -chmod -R 777 /origin_data /warehouse /flink /hbase
  echo "[Init/Core] HDFS directories initialized."
}

init_realtime() {
  echo "[Init/Realtime] Checking HBase namespace 'realtime_warehouse'..."
  wait_for_cmd "HBase master" 60 docker exec hbase bash -c "echo 'list_namespace' | hbase shell -n | grep -q 'default'"
  if ! (docker exec hbase bash -c "echo 'list_namespace' | hbase shell -n" 2>/dev/null || true) | grep -qw 'realtime_warehouse'; then
    echo "create_namespace 'realtime_warehouse'" | docker exec -i hbase hbase shell -n >/dev/null
  fi
  echo "[Init/Realtime] HBase namespace ready."

  echo "[Init/Realtime] Waiting for Doris FE (9030) and registering BE nodes..."
  wait_for_cmd "Doris FE" 60 doris_mysql -e "SELECT 1;"

  local be_ips=(
    "${DORIS_BE1_IP:-172.28.0.11}"
    "${DORIS_BE2_IP:-172.28.0.12}"
    "${DORIS_BE3_IP:-172.28.0.13}"
  )
  local current_bes
  current_bes="$(doris_mysql -N -e "SHOW BACKENDS;" || true)"
  for ip in "${be_ips[@]}"; do
    if ! grep -q "${ip}" <<< "${current_bes}"; then
      doris_mysql -e "ALTER SYSTEM ADD BACKEND '${ip}:9050';" || true
    fi
  done

  local i=0
  while true; do
    local alive_cnt
    alive_cnt="$(doris_mysql -e "SHOW BACKENDS\G" | grep -Eci 'Alive:[[:space:]]*true' || true)"
    alive_cnt="${alive_cnt:-0}"
    if [[ "${alive_cnt}" -ge 3 ]]; then
      break
    fi
    i=$((i + 1))
    if [[ "${i}" -ge 60 ]]; then
      echo "Timed out waiting for 3 alive Doris BE nodes (alive=${alive_cnt})" >&2
      doris_mysql -e "SHOW BACKENDS;" || true
      exit 1
    fi
    sleep 3
  done

  if [[ "${RESET_DORIS}" -eq 1 ]]; then
    echo "[Init/Realtime] WARNING: --reset-doris enabled; executing destructive schema.sql (DROP TABLE IF EXISTS)..."
    doris_mysql < "${REALTIME_DIR}/sql/doris/schema.sql"
  else
    echo "[Init/Realtime] Applying non-destructive Doris schema_init.sql..."
    doris_mysql < "${REALTIME_DIR}/sql/doris/schema_init.sql"
  fi
  echo "[Init/Realtime] Doris schema ready."
}

init_viz() {
  echo "[Init/Viz] Initializing Apache Superset..."
  docker exec superset superset db upgrade
  docker exec superset superset fab create-admin \
    --username "${SUPERSET_ADMIN_USER:-admin}" \
    --firstname Admin \
    --lastname Warehouse \
    --email admin@example.com \
    --password "${SUPERSET_ADMIN_PASSWORD:-admin123}" || true
  docker exec superset superset init
  echo "[Init/Viz] Superset initialized on :8089."
}

case "${MODE}" in
  core)
    init_core
    ;;
  offline)
    init_core
    ;;
  realtime)
    init_core
    init_realtime
    ;;
  viz)
    init_viz
    ;;
  all)
    init_core
    init_realtime
    init_viz
    ;;
  *)
    echo "Unsupported mode: ${MODE}" >&2
    exit 64
    ;;
esac
