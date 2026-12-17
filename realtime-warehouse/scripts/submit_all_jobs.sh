#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

FLINK_BIN="${FLINK_BIN:-flink}"
FLINK_REST="${FLINK_REST:-flink-jobmanager:8081}"
JOB_PARALLELISM="${JOB_PARALLELISM:-1}"
ODS_PARALLELISM="${ODS_PARALLELISM:-1}"
FROM_SAVEPOINT="${FROM_SAVEPOINT:-}"
ALLOW_NON_RESTORED="${ALLOW_NON_RESTORED:-0}"
STAGE="all"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --from-savepoint|-s)
      FROM_SAVEPOINT="${2:-}"
      shift 2
      ;;
    --allow-non-restored|-n)
      ALLOW_NON_RESTORED=1
      shift
      ;;
    all|ods|dim|dwd|dws|list-dws)
      STAGE="$1"
      shift
      ;;
    *)
      echo "Usage: $0 [--from-savepoint <path>] [--allow-non-restored] [all|ods|dim|dwd|dws|list-dws]" >&2
      exit 64
      ;;
  esac
done

export REALTIME_KAFKA_BROKERS="${REALTIME_KAFKA_BROKERS:-kafka1:29092,kafka2:29092,kafka3:29092}"
export REALTIME_MYSQL_HOST="${REALTIME_MYSQL_HOST:-mysql}"
export REALTIME_MYSQL_PORT="${REALTIME_MYSQL_PORT:-3306}"
export REALTIME_MYSQL_USERNAME="${REALTIME_MYSQL_USERNAME:-root}"
export REALTIME_MYSQL_PASSWORD="${REALTIME_MYSQL_PASSWORD:-root123456}"
export REALTIME_MYSQL_DATABASE="${REALTIME_MYSQL_DATABASE:-gmall}"
export REALTIME_MYSQL_CONFIG_DATABASE="${REALTIME_MYSQL_CONFIG_DATABASE:-gmall_config}"
export REALTIME_HBASE_NAMESPACE="${REALTIME_HBASE_NAMESPACE:-realtime_warehouse}"
export REALTIME_HBASE_ZOOKEEPER_QUORUM="${REALTIME_HBASE_ZOOKEEPER_QUORUM:-zookeeper}"
export REALTIME_HBASE_ZOOKEEPER_PORT="${REALTIME_HBASE_ZOOKEEPER_PORT:-2181}"
export REALTIME_REDIS_HOST="${REALTIME_REDIS_HOST:-redis}"
export REALTIME_REDIS_PORT="${REALTIME_REDIS_PORT:-6379}"
export REALTIME_REDIS_DATABASE="${REALTIME_REDIS_DATABASE:-2}"
export REALTIME_REDIS_CACHE_ENABLED="${REALTIME_REDIS_CACHE_ENABLED:-true}"
export REALTIME_DORIS_FE_NODES="${REALTIME_DORIS_FE_NODES:-doris-fe:8030}"
export REALTIME_DORIS_DATABASE="${REALTIME_DORIS_DATABASE:-realtime_warehouse}"
export REALTIME_DORIS_USERNAME="${REALTIME_DORIS_USERNAME:-root}"
export REALTIME_DORIS_PASSWORD="${REALTIME_DORIS_PASSWORD:-}"
export REALTIME_DORIS_ENABLE_2PC="${REALTIME_DORIS_ENABLE_2PC:-true}"
export REALTIME_DORIS_LABEL_PREFIX="${REALTIME_DORIS_LABEL_PREFIX:-realtime}"
export REALTIME_CHECKPOINT_STORAGE="${REALTIME_CHECKPOINT_STORAGE:-hdfs://namenode:8020/flink/checkpoints}"
export REALTIME_CHECKPOINT_INTERVAL_MS="${REALTIME_CHECKPOINT_INTERVAL_MS:-15000}"
export REALTIME_KAFKA_ENABLE_EOS="${REALTIME_KAFKA_ENABLE_EOS:-true}"
export REALTIME_KAFKA_TX_PREFIX="${REALTIME_KAFKA_TX_PREFIX:-${REALTIME_DORIS_LABEL_PREFIX}}"
export REALTIME_KAFKA_TX_TIMEOUT_MS="${REALTIME_KAFKA_TX_TIMEOUT_MS:-600000}"
export REALTIME_KAFKA_STARTUP_MODE="${REALTIME_KAFKA_STARTUP_MODE:-latest}"
export REALTIME_KAFKA_STARTUP_TIMESTAMP="${REALTIME_KAFKA_STARTUP_TIMESTAMP:-}"
export REALTIME_CDC_STARTUP_MODE="${REALTIME_CDC_STARTUP_MODE:-initial}"

submit_job() {
  local jar_rel="$1"
  local main_class="$2"
  local parallelism="$3"
  local jar_path="${REPO_ROOT}/${jar_rel}"

  if [[ ! -f "${jar_path}" ]]; then
    echo "[ERROR] Missing jar: ${jar_path}. Build first with: mvn clean package -DskipTests" >&2
    exit 1
  fi

  if [[ "$STAGE" == list-dws ]]; then
    printf '%s\t%s\n' "$main_class" "$jar_path"
    return
  fi
  local -a run_args=(-d -m "${FLINK_REST}" -p "${parallelism}")
  if [[ -n "${FROM_SAVEPOINT}" ]]; then
    run_args+=(-s "${FROM_SAVEPOINT}")
    if [[ "${ALLOW_NON_RESTORED}" == "1" ]]; then
      run_args+=(-n)
    fi
  fi
  run_args+=(-c "${main_class}" "${jar_path}")

  echo "[Submit] ${main_class} (parallelism=${parallelism}, target=${FLINK_REST}, startup=${REALTIME_KAFKA_STARTUP_MODE}, eos=${REALTIME_KAFKA_ENABLE_EOS})"
  "${FLINK_BIN}" run "${run_args[@]}"
}

wait_for_jobs_running() {
  local expected_running="$1"
  local timeout_sec="${2:-120}"
  local start_ts
  start_ts="$(date +%s)"

  while true; do
    local overview
    overview="$(curl -fsS "http://${FLINK_REST}/jobs/overview" 2>/dev/null || true)"
    if [[ -n "${overview}" ]]; then
      local running_cnt failed_cnt
      running_cnt="$(tr '{},' '\n' <<<"${overview}" | grep -c '"state":"RUNNING"' || true)"
      failed_cnt="$(tr '{},' '\n' <<<"${overview}" | grep -cE '"state":"(FAILED|FAILING|CANCELED)"' || true)"
      if [[ "${failed_cnt:-0}" -gt 0 ]]; then
        echo "[ERROR] Detected ${failed_cnt} FAILED/CANCELED Flink job(s) on ${FLINK_REST}" >&2
        "${FLINK_BIN}" list -a -m "${FLINK_REST}" || true
        exit 1
      fi
      if [[ "${running_cnt:-0}" -ge "${expected_running}" ]]; then
        echo "[Ready] ${running_cnt} Flink job(s) RUNNING (expected >= ${expected_running})."
        return 0
      fi
    fi

    if (( $(date +%s) - start_ts >= timeout_sec )); then
      echo "[ERROR] Timed out after ${timeout_sec}s waiting for ${expected_running} RUNNING Flink jobs" >&2
      "${FLINK_BIN}" list -a -m "${FLINK_REST}" || true
      exit 1
    fi
    sleep 3
  done
}

submit_ods() {
  submit_job \
    "realtime-ods/target/realtime-ods-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.ods.app.OdsCdcToKafka" \
    "${ODS_PARALLELISM}"
}

submit_dim() {
  submit_job \
    "realtime-dim/target/realtime-dim-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dim.app.DimApp" \
    "${JOB_PARALLELISM}"
}

submit_dwd() {
  submit_job \
    "realtime-dwd/realtime-dwd-base-log/target/realtime-dwd-base-log-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dwd.log.split.app.DwdBaseLog" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dwd/realtime-dwd-base-db/target/realtime-dwd-base-db-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dwd.db.split.app.DwdBaseDb" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dwd/realtime-dwd-interaction-comment-info/target/realtime-dwd-interaction-comment-info-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dwd.db.app.DwdInteractionCommentInfo" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dwd/realtime-dwd-trade-cart-add/target/realtime-dwd-trade-cart-add-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeCartAdd" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dwd/realtime-dwd-trade-order-detail/target/realtime-dwd-trade-order-detail-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeOrderDetail" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dwd/realtime-dwd-trade-order-cancel-detail/target/realtime-dwd-trade-order-cancel-detail-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeOrderCancelDetail" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dwd/realtime-dwd-trade-order-pay-suc-detail/target/realtime-dwd-trade-order-pay-suc-detail-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeOrderPaySucDetail" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dwd/realtime-dwd-trade-order-refund/target/realtime-dwd-trade-order-refund-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeOrderRefund" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dwd/realtime-dwd-trade-refund-pay-suc-detail/target/realtime-dwd-trade-refund-pay-suc-detail-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dwd.db.app.DwdTradeRefundPaySucDetail" \
    "${JOB_PARALLELISM}"
}

submit_dws() {
  submit_job \
    "realtime-dws/realtime-dws-traffic-source-keyword-page-view-window/target/realtime-dws-traffic-source-keyword-page-view-window-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dws.app.DwsTrafficSourceKeywordPageViewWindow" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dws/realtime-dws-traffic-vc-ch-ar-is_new-page-view-window/target/realtime-dws-traffic-vc-ch-ar-is_new-page-view-window-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dws.app.DwsTrafficVcChArIsNewPageViewWindow" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dws/realtime-dws-traffic-home-detail-page-view-window/target/realtime-dws-traffic-home-detail-page-view-window-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dws.app.DwsTrafficHomeDetailPageViewWindow" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dws/realtime-dws-user-user-login-window/target/realtime-dws-user-user-login-window-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dws.app.DwsUserUserLoginWindow" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dws/realtime-dws-trade-cart-add-uu-window/target/realtime-dws-trade-cart-add-uu-window-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dws.app.DwsTradeCartAddUuWindow" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dws/realtime-dws-trade-province-order-window/target/realtime-dws-trade-province-order-window-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dws.app.DwsTradeProvinceOrderWindow" \
    "${JOB_PARALLELISM}"
  submit_job \
    "realtime-dws/realtime-dws-trade-sku-order-window/target/realtime-dws-trade-sku-order-window-1.0-SNAPSHOT.jar" \
    "io.github.zzr20.realtimewarehouse.dws.app.DwsTradeSkuOrderWindow" \
    "${JOB_PARALLELISM}"
}

case "${STAGE}" in
  list-dws)
    submit_dws
    exit 0
    ;;
  ods)
    submit_ods
    wait_for_jobs_running 1 60
    ;;
  dim)
    submit_dim
    wait_for_jobs_running 1 60
    ;;
  dwd)
    submit_dwd
    wait_for_jobs_running 9 90
    ;;
  dws)
    submit_dws
    wait_for_jobs_running 7 90
    ;;
  all)
    # Downstream consumers (DIM/DWD/DWS) must be RUNNING before ODS CDC snapshots into Kafka
    submit_dim
    submit_dwd
    submit_dws
    wait_for_jobs_running 17 120
    submit_ods
    wait_for_jobs_running 18 90
    ;;
esac

echo "[Status] Listing running Flink jobs on ${FLINK_REST}:"
"${FLINK_BIN}" list -m "${FLINK_REST}" || true
