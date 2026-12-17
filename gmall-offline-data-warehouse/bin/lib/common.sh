#!/usr/bin/env bash

# Shared helpers for Hive and orchestration scripts.
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

APP_DB="${APP_DB:-gmall}"
HIVE_BIN="${HIVE_BIN:-hive}"
SPARK_SQL_BIN="${SPARK_SQL_BIN:-spark-sql}"
HADOOP_BIN="${HADOOP_BIN:-hadoop}"
PYTHON_BIN="${PYTHON_BIN:-python}"
DATAX_HOME="${DATAX_HOME:-/opt/module/datax}"
MAXWELL_HOME="${MAXWELL_HOME:-/opt/module/maxwell}"
GMALL_SOURCE_DB="${GMALL_SOURCE_DB:-gmall}"
HDFS_ORIGIN_ROOT="${HDFS_ORIGIN_ROOT:-/origin_data/gmall}"
HDFS_WAREHOUSE_ROOT="${HDFS_WAREHOUSE_ROOT:-/warehouse/gmall}"
DATAX_IMPORT_DIR="${DATAX_IMPORT_DIR:-${DATAX_HOME}/job/import}"
DATAX_EXPORT_DIR="${DATAX_EXPORT_DIR:-${DATAX_HOME}/job/export}"
REPORT_DATABASE="${REPORT_DATABASE:-gmall_report}"

_ENV_SQL_ENGINE="${SQL_ENGINE-}"
_ENV_SYNC_ENGINE="${SYNC_ENGINE-}"
_ENV_BENCHMARK_LOG_FILE="${BENCHMARK_LOG_FILE-}"
_ENV_SPARK_SQL_OPTS="${SPARK_SQL_OPTS-}"

if [[ -f "${PROJECT_ROOT}/conf/project.env" ]]; then
  # shellcheck source=/dev/null
  source "${PROJECT_ROOT}/conf/project.env"
fi

if [[ -n "${_ENV_SQL_ENGINE}" ]]; then
  SQL_ENGINE="${_ENV_SQL_ENGINE}"
fi
if [[ -n "${_ENV_SYNC_ENGINE}" ]]; then
  SYNC_ENGINE="${_ENV_SYNC_ENGINE}"
fi
if [[ -n "${_ENV_BENCHMARK_LOG_FILE}" ]]; then
  BENCHMARK_LOG_FILE="${_ENV_BENCHMARK_LOG_FILE}"
fi
if [[ -n "${_ENV_SPARK_SQL_OPTS}" ]]; then
  SPARK_SQL_OPTS="${_ENV_SPARK_SQL_OPTS}"
fi
unset _ENV_SQL_ENGINE _ENV_SYNC_ENGINE _ENV_BENCHMARK_LOG_FILE _ENV_SPARK_SQL_OPTS

SQL_ENGINE="${SQL_ENGINE:-hive}"
SPARK_SQL_OPTS="${SPARK_SQL_OPTS:---conf spark.sql.session.timeZone=Asia/Shanghai --conf spark.sql.sources.partitionOverwriteMode=dynamic --conf spark.hadoop.hive.exec.dynamic.partition=true --conf spark.hadoop.hive.exec.dynamic.partition.mode=nonstrict}"
SYNC_ENGINE="${SYNC_ENGINE:-seatunnel}"
SEATUNNEL_HOME="${SEATUNNEL_HOME:-/opt/seatunnel}"
SEATUNNEL_IMPORT_DIR="${SEATUNNEL_IMPORT_DIR:-${SEATUNNEL_HOME}/jobs/import}"
SEATUNNEL_EXPORT_DIR="${SEATUNNEL_EXPORT_DIR:-${SEATUNNEL_HOME}/jobs/export}"
BENCHMARK_LOG_FILE="${BENCHMARK_LOG_FILE:-}"

export SQL_ENGINE SYNC_ENGINE BENCHMARK_LOG_FILE SPARK_SQL_OPTS

resolve_date() {
  local requested_date="${1:-}"
  if [[ -n "${requested_date}" ]]; then
    date -d "${requested_date}" +%F
  else
    date -d '-1 day' +%F
  fi
}

require_selector() {
  local selector="${1:-}"
  if [[ -z "${selector}" ]]; then
    echo "Usage: $0 <task|all> [YYYY-MM-DD]" >&2
    exit 64
  fi
}

run_hive_file() {
  local sql_file="$1"
  local do_date="$2"
  local start_ts elapsed

  start_ts="$(date +%s)"
  case "${SQL_ENGINE}" in
    hive)
      echo "[Hive] ${sql_file} (app=${APP_DB}, dt=${do_date})"
      "${HIVE_BIN}" --hivevar app="${APP_DB}" --hivevar dt="${do_date}" -f "${sql_file}"
      ;;
    spark)
      echo "[SparkSQL] ${sql_file} (app=${APP_DB}, dt=${do_date})"
      local -a spark_opts=()
      if [[ -n "${SPARK_SQL_OPTS}" ]]; then
        read -r -a spark_opts <<< "${SPARK_SQL_OPTS}"
      fi
      "${SPARK_SQL_BIN}" "${spark_opts[@]}" --hivevar app="${APP_DB}" --hivevar dt="${do_date}" -f "${sql_file}"
      ;;
    *)
      echo "Unsupported SQL_ENGINE: ${SQL_ENGINE} (expected hive or spark)" >&2
      exit 64
      ;;
  esac
  elapsed=$(( $(date +%s) - start_ts ))

  if [[ -n "${BENCHMARK_LOG_FILE}" ]]; then
    mkdir -p "$(dirname "${BENCHMARK_LOG_FILE}")"
    if [[ ! -s "${BENCHMARK_LOG_FILE}" ]]; then
      printf 'timestamp,engine,dt,sql_file,elapsed_seconds\n' > "${BENCHMARK_LOG_FILE}"
    fi
    printf '%s,%s,%s,%s,%s\n' \
      "$(date -Iseconds)" "${SQL_ENGINE}" "${do_date}" "${sql_file#"${PROJECT_ROOT}/"}" "${elapsed}" >> "${BENCHMARK_LOG_FILE}"
  fi
}

run_sql_group() {
  local sql_dir="$1"
  local selector="$2"
  local do_date="$3"

  if [[ "${selector}" == "all" ]]; then
    local sql_file
    local -a files=("${sql_dir}"/*.sql)
    [[ -f "${files[0]}" ]] || { echo "No SQL files: ${sql_dir}" >&2; return 66; }
    # Interactive docker exec clients must never consume the task list.
    for sql_file in "${files[@]}"; do
      run_hive_file "${sql_file}" "${do_date}" </dev/null
    done
    echo "[SQL group] ${sql_dir}: ${#files[@]} files completed (${SQL_ENGINE})"
    return
  fi

  local sql_file="${sql_dir}/${selector}.sql"
  if [[ ! -f "${sql_file}" ]]; then
    echo "Unknown SQL task: ${selector} (expected ${sql_file} or all)" >&2
    exit 64
  fi
  run_hive_file "${sql_file}" "${do_date}"
}

run_stage() {
  echo "[Stage] $*"
  if [[ -f "$1" ]]; then
    local script="$1"
    shift
    bash "${script}" "$@"
  else
    "$@"
  fi
}
