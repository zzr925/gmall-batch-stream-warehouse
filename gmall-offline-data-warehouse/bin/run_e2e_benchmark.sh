#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/common.sh
source "${SCRIPT_DIR}/lib/common.sh"

usage() {
  cat >&2 <<'EOF'
Usage:
  run_e2e_benchmark.sh benchmark-engines <YYYY-MM-DD> [output_dir]
  run_e2e_benchmark.sh idempotency-check <YYYY-MM-DD>
  run_e2e_benchmark.sh full-flow <init_YYYY-MM-DD> [daily_YYYY-MM-DD ...]
EOF
  exit 64
}

run_compute_pipeline() {
  local engine="$1"
  local do_date="$2"
  local csv_file="$3"

  echo "[Benchmark] Running compute pipeline (engine=${engine}, dt=${do_date})"
  SQL_ENGINE="${engine}" BENCHMARK_LOG_FILE="${csv_file}" run_stage "${SCRIPT_DIR}/ods_to_dim.sh" all "${do_date}"
  SQL_ENGINE="${engine}" BENCHMARK_LOG_FILE="${csv_file}" run_stage "${SCRIPT_DIR}/ods_to_dwd.sh" all "${do_date}"
  SQL_ENGINE="${engine}" BENCHMARK_LOG_FILE="${csv_file}" run_stage "${SCRIPT_DIR}/dwd_to_dws_1d.sh" all "${do_date}"
  SQL_ENGINE="${engine}" BENCHMARK_LOG_FILE="${csv_file}" run_stage "${SCRIPT_DIR}/dws_1d_to_dws_td.sh" all "${do_date}"
  SQL_ENGINE="${engine}" BENCHMARK_LOG_FILE="${csv_file}" run_stage "${SCRIPT_DIR}/dws_1d_to_dws_nd.sh" all "${do_date}"
  SQL_ENGINE="${engine}" BENCHMARK_LOG_FILE="${csv_file}" run_stage "${SCRIPT_DIR}/dws_to_ads.sh" all "${do_date}"
  SQL_ENGINE="${engine}" BENCHMARK_LOG_FILE="${csv_file}" run_stage "${SCRIPT_DIR}/verify.sh" "${do_date}"
}

sum_elapsed_seconds() {
  local csv_file="$1"
  awk -F',' 'NR > 1 && $5 ~ /^[0-9]+$/ { sum += $5 } END { printf "%.0f", sum + 0 }' "${csv_file}"
}

cmd_benchmark_engines() {
  local requested_date="${1:-}"
  [[ -n "${requested_date}" ]] || usage
  local do_date
  do_date="$(resolve_date "${requested_date}")"
  local output_dir="${2:-${PROJECT_ROOT}/benchmark_results}"
  mkdir -p "${output_dir}"

  local hive_csv="${output_dir}/hive_${do_date}.csv"
  local spark_csv="${output_dir}/spark_${do_date}.csv"
  local summary_md="${output_dir}/summary_${do_date}.md"
  rm -f "${hive_csv}" "${spark_csv}"

  run_compute_pipeline "hive" "${do_date}" "${hive_csv}"
  run_compute_pipeline "spark" "${do_date}" "${spark_csv}"

  local hive_total spark_total speedup
  hive_total="$(sum_elapsed_seconds "${hive_csv}")"
  spark_total="$(sum_elapsed_seconds "${spark_csv}")"
  speedup="$(awk -v h="${hive_total}" -v s="${spark_total}" 'BEGIN { if (s > 0) printf "%.2fx", h / s; else print "N/A" }')"

  cat <<EOF | tee "${summary_md}"
# Offline SQL Engine Benchmark (${do_date})

| Metric | Value |
| :--- | :--- |
| Target Date | ${do_date} |
| Hive Total Elapsed (s) | ${hive_total} |
| Spark SQL Total Elapsed (s) | ${spark_total} |
| Speedup Ratio (Hive / Spark) | ${speedup} |
| Hive Detail CSV | ${hive_csv} |
| Spark Detail CSV | ${spark_csv} |
EOF
}

query_ads_snapshot() {
  local do_date="$1"
  local sql="SELECT COUNT(1), CAST(COALESCE(SUM(order_total_amount), 0) AS DECIMAL(20, 2)) FROM ${APP_DB}.ads_order_by_province WHERE dt='${do_date}' AND recent_days=1;"
  local raw
  case "${SQL_ENGINE}" in
    hive)
      raw="$("${HIVE_BIN}" -S -e "${sql}" 2>/dev/null)"
      ;;
    spark)
      local -a spark_opts=()
      if [[ -n "${SPARK_SQL_OPTS}" ]]; then
        read -r -a spark_opts <<< "${SPARK_SQL_OPTS}"
      fi
      raw="$("${SPARK_SQL_BIN}" "${spark_opts[@]}" -S -e "${sql}" 2>/dev/null)"
      ;;
    *)
      echo "Unsupported SQL_ENGINE: ${SQL_ENGINE} (expected hive or spark)" >&2
      exit 64
      ;;
  esac
  printf '%s\n' "${raw}" | awk 'NF { gsub(/^[ \t]+|[ \t]+$/, ""); gsub(/[ \t]+/, "\t"); last = $0 } END { print last }'
}

cmd_idempotency_check() {
  local requested_date="${1:-}"
  [[ -n "${requested_date}" ]] || usage
  local do_date
  do_date="$(resolve_date "${requested_date}")"

  echo "[Idempotency] First ADS run for ${do_date} (engine=${SQL_ENGINE})"
  run_stage "${SCRIPT_DIR}/dws_to_ads.sh" all "${do_date}"
  local snap1
  snap1="$(query_ads_snapshot "${do_date}")"

  echo "[Idempotency] Second ADS run for ${do_date} (engine=${SQL_ENGINE})"
  run_stage "${SCRIPT_DIR}/dws_to_ads.sh" all "${do_date}"
  local snap2
  snap2="$(query_ads_snapshot "${do_date}")"

  echo "[Idempotency] Run 1 snapshot: ${snap1}"
  echo "[Idempotency] Run 2 snapshot: ${snap2}"

  if [[ -z "${snap1}" || "${snap1}" != "${snap2}" ]]; then
    echo "[Idempotency] FAILED: snapshots differ for ${do_date} (${snap1} vs ${snap2})" >&2
    exit 1
  fi
  echo "[Idempotency] PASSED for ${do_date}"
}

cmd_full_flow() {
  local init_arg="${1:-}"
  [[ -n "${init_arg}" ]] || usage
  local init_date
  init_date="$(resolve_date "${init_arg}")"
  shift

  run_stage "${SCRIPT_DIR}/run_initial_load.sh" "${init_date}"
  local daily_arg daily_date
  for daily_arg in "$@"; do
    daily_date="$(resolve_date "${daily_arg}")"
    run_stage "${SCRIPT_DIR}/run_daily.sh" "${daily_date}"
  done
}

subcommand="${1:-}"
[[ -n "${subcommand}" ]] || usage
shift

case "${subcommand}" in
  benchmark-engines)
    cmd_benchmark_engines "$@"
    ;;
  idempotency-check)
    cmd_idempotency_check "$@"
    ;;
  full-flow)
    cmd_full_flow "$@"
    ;;
  *)
    usage
    ;;
esac
