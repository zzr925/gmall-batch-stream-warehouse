#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/common.sh
source "${SCRIPT_DIR}/lib/common.sh"

readonly ADS_TABLES=(
  ads_coupon_stats ads_new_order_user_stats ads_order_by_province ads_order_continuously_user_count
  ads_order_stats_by_cate ads_order_stats_by_tm ads_order_to_pay_interval_avg ads_page_path
  ads_repeat_purchase_by_tm ads_sku_cart_num_top3_by_cate ads_sku_favor_count_top3_by_tm
  ads_traffic_stats_by_channel ads_user_action ads_user_change ads_user_retention ads_user_stats
)

remove_empty_files() {
  local export_dir="$1"
  if ! "${HADOOP_BIN}" fs -test -e "${export_dir}"; then
    echo "Missing ADS export directory: ${export_dir}" >&2
    exit 66
  fi
  local empty_files
  empty_files="$("${HADOOP_BIN}" fs -ls -R "${export_dir}" 2>/dev/null | awk '/^-/ && $5 == 0 {print $NF}' || true)"
  while IFS= read -r file; do
    [[ -z "${file}" ]] || "${HADOOP_BIN}" fs -rm -f "${file}"
  done <<< "${empty_files}"
}

has_non_empty_files() {
  local export_dir="$1"
  local non_empty
  non_empty="$("${HADOOP_BIN}" fs -ls -R "${export_dir}" 2>/dev/null | awk '/^-/ && $5 > 0 {print $NF; exit}' || true)"
  [[ -n "${non_empty}" ]]
}

export_table() {
  local table="$1"
  local export_dir="${HDFS_WAREHOUSE_ROOT}/ads/${table}"
  remove_empty_files "${export_dir}"
  if ! has_non_empty_files "${export_dir}"; then
    echo "[Skip] no non-empty files in ${export_dir}"
    return 0
  fi

  case "${SYNC_ENGINE}" in
    seatunnel)
      local job_file="${SEATUNNEL_EXPORT_DIR}/${REPORT_DATABASE}.${table}.conf"
      [[ -f "${job_file}" ]] || { echo "Missing SeaTunnel export job: ${job_file}" >&2; exit 66; }
      echo "[SeaTunnel export] ${export_dir} -> ${REPORT_DATABASE}.${table}"
      "${SEATUNNEL_HOME}/bin/seatunnel.sh" --config "${job_file}" -i "export_dir=${export_dir}"
      ;;
    datax)
      local job_file="${DATAX_EXPORT_DIR}/${REPORT_DATABASE}.${table}.json"
      [[ -f "${job_file}" ]] || { echo "Missing DataX export job: ${job_file}" >&2; exit 66; }
      echo "[DataX export] ${export_dir} -> ${REPORT_DATABASE}.${table}"
      "${PYTHON_BIN}" "${DATAX_HOME}/bin/datax.py" -p "-Dexportdir=${export_dir}" "${job_file}"
      ;;
    *)
      echo "Unsupported SYNC_ENGINE: ${SYNC_ENGINE} (expected seatunnel or datax)" >&2
      exit 64
      ;;
  esac
}

selector="${1:-}"
require_selector "${selector}"

if [[ "${selector}" == "all" ]]; then
  for table in "${ADS_TABLES[@]}"; do
    export_table "${table}"
  done
else
  valid=false
  for table in "${ADS_TABLES[@]}"; do
    [[ "${table}" == "${selector}" ]] && valid=true
  done
  "${valid}" || { echo "Unknown ADS table: ${selector}" >&2; exit 64; }
  export_table "${selector}"
fi
