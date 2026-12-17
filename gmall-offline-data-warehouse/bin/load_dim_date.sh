#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/common.sh
source "${SCRIPT_DIR}/lib/common.sh"

DATE_INFO_FILE="${DATE_INFO_FILE:-${PROJECT_ROOT}/conf/date_info_2022_2027.txt}"
do_date="$(resolve_date "${1:-}")"

if [[ ! -f "${DATE_INFO_FILE}" ]]; then
  echo "Missing date_info file: ${DATE_INFO_FILE}" >&2
  exit 66
fi

target_dir="${HDFS_WAREHOUSE_ROOT}/tmp/tmp_dim_date_info"
"${HADOOP_BIN}" fs -mkdir -p "${target_dir}"
"${HADOOP_BIN}" fs -put -f "${DATE_INFO_FILE}" "${target_dir}/date_info.txt"

run_hive_file "${PROJECT_ROOT}/sql/dim/load_dim_date.sql" "${do_date}"
