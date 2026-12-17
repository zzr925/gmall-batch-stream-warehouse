#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${ENV_DIR}"

FROM_STEP="preflight"
RUN_ID="run_$(date +%Y%m%d_%H%M%S)"
TARGET_DATE="$(date +%F)"
BUDGET_MINUTES=360
BENCHMARK_ORDERS=20000
BENCHMARK_LOGS=80000
SKIP_BENCHMARK=0
REUSE_LOAD=0
REUSE_ODS=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --from-step)
      FROM_STEP="${2:-preflight}"
      shift 2
      ;;
    --run-id)
      RUN_ID="${2:-}"
      shift 2
      ;;
    --date)
      TARGET_DATE="${2:-}"
      shift 2
      ;;
    --budget-minutes)
      BUDGET_MINUTES="${2:-360}"
      shift 2
      ;;
    --benchmark-orders)
      BENCHMARK_ORDERS="${2:-20000}"
      shift 2
      ;;
    --benchmark-logs)
      BENCHMARK_LOGS="${2:-80000}"
      shift 2
      ;;
    --skip-benchmark)
      SKIP_BENCHMARK=1
      shift
      ;;
    --reuse-load)
      REUSE_LOAD=1
      shift
      ;;
    --reuse-ods)
      REUSE_ODS=1
      shift
      ;;
    *)
      echo "Usage: $0 [--from-step preflight|build|init|smoke|benchmark|chaos|export] [--reuse-load [--reuse-ods]] [--run-id <id>] [--date YYYY-MM-DD] [--budget-minutes 360] [--benchmark-orders 20000] [--benchmark-logs 80000] [--skip-benchmark]" >&2
      exit 64
      ;;
  esac
done
if (( REUSE_ODS && ! REUSE_LOAD )); then
  echo "--reuse-ods requires --reuse-load" >&2
  exit 64
fi
if (( REUSE_LOAD )) && [[ "$FROM_STEP" != smoke && "$FROM_STEP" != benchmark ]]; then
  echo "--reuse-load requires --from-step smoke or benchmark" >&2
  exit 64
fi

STEPS=(preflight build init smoke benchmark chaos export)
step_index() {
  local target="$1"
  local idx=0
  for s in "${STEPS[@]}"; do
    if [[ "${s}" == "${target}" ]]; then
      echo "${idx}"
      return 0
    fi
    idx=$((idx + 1))
  done
  return 1
}

FROM_IDX="$(step_index "${FROM_STEP}" || true)"
if [[ -z "${FROM_IDX}" ]]; then
  echo "Invalid --from-step: ${FROM_STEP}. Expected one of: ${STEPS[*]}" >&2
  exit 64
fi

mkdir -p "${ENV_DIR}/logs"
EVIDENCE_DIR="${ENV_DIR}/logs/evidence_${RUN_ID}"
ARCHIVE_PATH="${ENV_DIR}/logs/acceptance_${RUN_ID}.tar.gz"
SUMMARY_MD="${ENV_DIR}/logs/acceptance_summary_${RUN_ID}.md"
RUN_START_EPOCH="$(date +%s)"

declare -A STEP_STATUS
for s in "${STEPS[@]}"; do
  STEP_STATUS["${s}"]="PENDING"
done

export_evidence() {
  local exit_code="${1:-0}"
  mkdir -p "${EVIDENCE_DIR}"
  echo "[Evidence] Collecting diagnostics into ${EVIDENCE_DIR} (exit_code=${exit_code})..."
  docker ps -a > "${EVIDENCE_DIR}/docker_ps.txt" 2>&1 || true
  docker images --digests > "${EVIDENCE_DIR}/docker_images_digests.txt" 2>&1 || true
  docker stats --no-stream > "${EVIDENCE_DIR}/docker_stats.txt" 2>&1 || true
  curl -fsS http://127.0.0.1:8081/jobs/overview > "${EVIDENCE_DIR}/flink_jobs_overview.json" 2>&1 || true
  curl -fsS http://127.0.0.1:9090/api/v1/targets > "${EVIDENCE_DIR}/prometheus_targets.json" 2>&1 || true
  docker exec -i mysql mysql -h doris-fe -P 9030 -u root -e "SHOW BACKENDS;" > "${EVIDENCE_DIR}/doris_backends.txt" 2>&1 || true

  for c in mysql kafka1 namenode hive-metastore hive-server2 spark-master seatunnel hbase redis doris-fe doris-be1 flink-jobmanager flink-taskmanager1 flink-taskmanager2 realtime-publisher vector; do
    if docker inspect "${c}" >/dev/null 2>&1; then
      docker logs --tail 300 "${c}" > "${EVIDENCE_DIR}/${c}.log" 2>&1 || true
    fi
  done

  free -h > "${EVIDENCE_DIR}/free.txt"
  for log in logs/gate2*.log logs/cloud-*.log logs/*_start_ms.log logs/chaos_loadgen.log; do
    if [[ -f "$log" ]]; then cp "$log" "$EVIDENCE_DIR/"; fi
  done
  cp -f "${ENV_DIR}"/logs/*.md "${ENV_DIR}"/logs/*.json "${EVIDENCE_DIR}/" 2>/dev/null || true
  if [[ -d "${ENV_DIR}/logs/benchmark_results" ]]; then
    cp -rf "${ENV_DIR}/logs/benchmark_results" "${EVIDENCE_DIR}/" 2>/dev/null || true
  fi

  {
    echo "# Cloud Acceptance Summary (${RUN_ID})"
    echo ""
    echo "- Target Date: \`${TARGET_DATE}\`"
    echo "- Total Elapsed: \`$(( ($(date +%s) - RUN_START_EPOCH) / 60 ))m\` / Budget \`${BUDGET_MINUTES}m\`"
    echo "- Exit Code: \`${exit_code}\`"
    echo ""
    echo "| Step | Status |"
    echo "| :--- | :--- |"
    for s in "${STEPS[@]}"; do
      if [[ "$s" == export && "$exit_code" == 0 ]]; then
        echo "| export | PASS |"
      else
        echo "| ${s} | ${STEP_STATUS[${s}]} |"
      fi
    done
  } > "${SUMMARY_MD}"
  cp -f "${SUMMARY_MD}" "${EVIDENCE_DIR}/"

  tar -czf "${ARCHIVE_PATH}" -C "${ENV_DIR}/logs" "evidence_${RUN_ID}"
  echo "[Evidence] Archive ready: ${ARCHIVE_PATH}"
}

CURRENT_STEP=""
on_exit() {
  local rc="$?"
  if [[ "${rc}" -ne 0 ]]; then
    if [[ -n "${CURRENT_STEP}" ]] && [[ "${STEP_STATUS[${CURRENT_STEP}]}" == "IN_PROGRESS" ]]; then
      STEP_STATUS["${CURRENT_STEP}"]="FAIL"
    fi
    export_evidence "${rc}" || true
  fi
}
trap on_exit EXIT

check_budget() {
  local elapsed_min=$(( ($(date +%s) - RUN_START_EPOCH) / 60 ))
  echo "[Budget] Elapsed ${elapsed_min}m / ${BUDGET_MINUTES}m"
  if [[ "${BUDGET_MINUTES}" -gt 0 ]] && [[ "${elapsed_min}" -ge $(( BUDGET_MINUTES * 85 / 100 )) ]]; then
    echo "[Budget] WARNING: >= 85% of time budget consumed (${elapsed_min}m / ${BUDGET_MINUTES}m)." >&2
  fi
}

run_step() {
  local name="$1"
  local idx
  idx="$(step_index "${name}")"
  if [[ "${idx}" -lt "${FROM_IDX}" ]]; then
    STEP_STATUS["${name}"]="SKIPPED"
    echo "[STEP] ${name} SKIPPED (--from-step ${FROM_STEP})"
    return 0
  fi
  if [[ "${name}" == "benchmark" ]] && [[ "${SKIP_BENCHMARK}" -eq 1 ]]; then
    STEP_STATUS["${name}"]="SKIPPED"
    echo "[STEP] ${name} SKIPPED (--skip-benchmark)"
    return 0
  fi

  CURRENT_STEP="${name}"
  STEP_STATUS["${name}"]="IN_PROGRESS"
  local t0
  t0="$(date +%s)"
  echo "================================================================"
  echo "[STEP] ${name} STARTED (run_id=${RUN_ID})"
  "step_${name}"
  local dt=$(( $(date +%s) - t0 ))
  STEP_STATUS["${name}"]="PASS"
  echo "[STEP] ${name} PASS (${dt}s)"
  check_budget
}

if [[ ! -f "${ENV_DIR}/.env" ]] && [[ -f "${ENV_DIR}/.env.example" ]]; then
  cp "${ENV_DIR}/.env.example" "${ENV_DIR}/.env"
fi
if [[ -f "${ENV_DIR}/.env" ]]; then
  set -a
  # shellcheck source=/dev/null
  source "${ENV_DIR}/.env"
  set +a
fi

REALTIME_DIR="$(cd "${ENV_DIR}/${REALTIME_REPO_PATH:-../realtime-warehouse}" && pwd)"
OFFLINE_DIR="$(cd "${ENV_DIR}/${OFFLINE_REPO_PATH:-../gmall-offline-data-warehouse}" && pwd)"

wait_for_topic_idle() {
  local topic="$1"
  local prev=""
  local stable=0
  local i=0
  while [[ "${i}" -lt 30 ]]; do
    local cur
    cur="$(docker exec kafka1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka1:29092 --topic "${topic}" --time -1 2>/dev/null | sort | tr '\n' ';' || true)"
    if [[ -n "${cur}" ]] && [[ "${cur}" == "${prev}" ]]; then
      stable=$((stable + 1))
      if [[ "${stable}" -ge 2 ]]; then
        return 0
      fi
    else
      stable=0
    fi
    prev="${cur}"
    i=$((i + 1))
    sleep 3
  done
  echo "[Acceptance] Timed out waiting for stable offsets: ${topic}" >&2
  return 1
}

wait_for_new_checkpoints() {
  local before_json="$1"
  local timeout_sec="${2:-90}"
  local deadline=$(( $(date +%s) + timeout_sec ))
  while [[ "$(date +%s)" -lt "${deadline}" ]]; do
    local ok
    ok="$(python3 - "${before_json}" <<'PY'
import json, sys, urllib.request
before = json.loads(sys.argv[1])
overview = json.loads(urllib.request.urlopen("http://127.0.0.1:8081/jobs/overview", timeout=5).read())
expected_jobs = {
    "dws_trade_province_order_window",
    "dws_trade_cart_add_uu_window",
    "dws_traffic_vc_ch_ar_is_new_page_view_window",
}
seen = set()
all_ok = True
for j in overview.get("jobs", []):
    if j.get("state") != "RUNNING":
        continue
    name = j.get("name", "")
    if name in expected_jobs:
        seen.add(name)
        ck = json.loads(urllib.request.urlopen(f"http://127.0.0.1:8081/jobs/{j['jid']}/checkpoints", timeout=5).read())
        comp = (ck.get("latest") or {}).get("completed")
        cur_id = int(comp["id"]) if comp and comp.get("id") is not None else 0
        if cur_id <= int(before.get(name, 0)):
            all_ok = False
            break
print("1" if (all_ok and seen == expected_jobs) else "0")
PY
)"
    if [[ "${ok}" == "1" ]]; then
      return 0
    fi
    sleep 3
  done
  echo "[Acceptance] Timed out waiting for post-load Flink 2PC checkpoints to advance" >&2
  return 1
}

snapshot_checkpoints() {
  python3 - <<'PY'
import json, urllib.request
overview = json.loads(urllib.request.urlopen("http://127.0.0.1:8081/jobs/overview", timeout=5).read())
out = {}
for j in overview.get("jobs", []):
    if j.get("state") != "RUNNING":
        continue
    name = j.get("name", "")
    ck = json.loads(urllib.request.urlopen(f"http://127.0.0.1:8081/jobs/{j['jid']}/checkpoints", timeout=5).read())
    comp = (ck.get("latest") or {}).get("completed")
    out[name] = int(comp["id"]) if comp and comp.get("id") is not None else 0
print(json.dumps(out))
PY
}

step_preflight() {
  for cmd in docker curl python3 tar; do
    command -v "${cmd}" >/dev/null 2>&1 || { echo "Missing required command: ${cmd}" >&2; exit 1; }
  done
  docker compose version >/dev/null 2>&1 || { echo "Docker Compose v2 plugin required" >&2; exit 1; }
  grep -qi avx2 /proc/cpuinfo || { echo "CPU lacks AVX2 required by Doris BE 2.1.7" >&2; exit 1; }
  free -m
  df -h "${ENV_DIR}"
  if [[ ! -f "${OFFLINE_DIR}/conf/project.env" ]]; then
    sed "s|__WAREHOUSE_ENV_DIR__|${ENV_DIR}|g" \
      "${ENV_DIR}/config/offline/project.env.template" > "${OFFLINE_DIR}/conf/project.env"
  fi
}

step_build() {
  docker compose --profile offline --profile realtime --profile viz --profile monitor build
  docker compose --profile build run --rm maven-builder mvn clean package -DskipTests=false
  docker compose --profile offline --profile realtime --profile viz --profile monitor up -d
}

step_init() {
  bash "${ENV_DIR}/scripts/init_cluster.sh" --mode all
  bash "${ENV_DIR}/scripts/build_and_start_realtime.sh" \
    --selector all \
    --skip-build \
    --parallelism "${JOB_PARALLELISM:-1}" \
    --startup-mode "${REALTIME_KAFKA_STARTUP_MODE:-latest}"

  echo "[Init] Waiting for HBase dim_base_province seed (proves CDC snapshot + DimApp ready)..."
  local i=0
  while [[ "${i}" -lt 30 ]]; do
    if docker exec hbase bash -c "echo \"scan 'realtime_warehouse:dim_base_province', {LIMIT => 1}\" | hbase shell -n" 2>/dev/null | grep -q "1 row(s)"; then
      echo "[Init] HBase dim_base_province populated."
      return 0
    fi
    i=$((i + 1))
    sleep 3
  done
  echo "[Init] Timed out waiting for HBase dim_base_province to populate" >&2
  exit 1
}

load_day() {
  local day="$1" orders="$2" events="$3" seed="$4" manifest="$5"
  if (( REUSE_LOAD )) && [[ "$FROM_STEP" == "$CURRENT_STEP" ]]; then
    python3 - "$manifest" "$day" "$orders" "$events" "$seed" <<'PY'
import datetime, json, sys
path, day, orders, events, seed = sys.argv[1:]
with open(path, encoding="utf-8") as f:
    data = json.load(f)
truth = data["by_date"][day]
next_day = str(datetime.date.fromisoformat(day) + datetime.timedelta(days=1))
if (data["dates"] != [day] or data["watermark_flush_date"] != next_day
        or data["seed"] != int(seed) or data["time_mode"] != "ordered"
        or data["target"] != "both" or truth["order_count"] != int(orders)
        or sum(v["pv_count"] for v in truth["channel"].values()) != int(events)):
    sys.exit("Existing load manifest does not match requested batch")
print("[Acceptance] Reusing completed load:", path)
PY
    return
  fi
  if [[ -e "$manifest" || -e "$manifest.loading" ]]; then
    echo "Load already attempted for $day. Verify the batch before using --reuse-load." >&2
    return 1
  fi
  (set -C; : > "$manifest.loading")
  date +%s%3N > "${manifest%.json}_start_ms.log"
  python3 "${ENV_DIR}/tools/load_generator.py" --mode custom --start-date "$day" \
    --days 1 --orders-per-day "$orders" --logs-per-day "$events" --time-mode ordered \
    --emit-watermark-flush --seed "$seed" --expected-output "$manifest"
  rm -f "$manifest.loading"
}

verify_ods() {
  local day="$1" manifest="$2" observed
  observed="$("${ENV_DIR}/scripts/shims/hive" -S -e "
    SELECT 'orders', count(distinct data.id), sum(data.total_amount)
      FROM gmall.ods_order_info_inc WHERE dt='$day' AND type='insert';
    SELECT 'details', count(data.id), sum(data.split_total_amount)
      FROM gmall.ods_order_detail_inc WHERE dt='$day' AND type='insert';
    SELECT 'pages', count(page.page_id) FROM gmall.ods_log_inc WHERE dt='$day';" </dev/null)"
  python3 - "$day" "$manifest" "$observed" "${ENV_DIR}/logs/archive_manifest_${day}.json" <<'PY'
from decimal import Decimal
import json, sys
day, path, observed, archive = sys.argv[1:]
with open(archive, encoding="utf-8") as f:
    meta = json.load(f)
if meta["do_date"] != day or not all(meta["topics"][k] for k in ("topic_log", "topic_db")):
    sys.exit("Incomplete Kafka archive manifest")
with open(path, encoding="utf-8") as f:
    truth = json.load(f)["by_date"][day]
rows = {key: values for key, *values in (line.split("\t") for line in observed.splitlines())}
for name, field in (("orders", "order_count"), ("details", "order_detail_count")):
    count, amount = rows[name]
    if int(count) != truth[field] or Decimal(amount) != Decimal(truth["total_gmv"]):
        sys.exit(f"ODS {name} mismatch: {count}, {amount}")
if int(rows["pages"][0]) != sum(c["pv_count"] for c in truth["channel"].values()):
    sys.exit("ODS page count mismatch")
print("[Acceptance] Verified existing ODS:", day, observed, sep="\n")
PY
}

step_smoke() {
  local smoke_date
  local smoke_flush_date
  smoke_date="$(date -d "${TARGET_DATE} - 4 days" +%F)"
  smoke_flush_date="$(date -d "${smoke_date} + 1 day" +%F)"
  local smoke_expected="${ENV_DIR}/logs/smoke_expected_${smoke_date}.json"
  local smoke_reconcile="${ENV_DIR}/logs/smoke_reconcile_${smoke_date}.md"

  load_day "$smoke_date" 300 1500 42 "$smoke_expected"

  wait_for_topic_idle "topic_log"
  sleep 16
  # A next-day event closes the cart window, including on a partial resume.
  docker exec -i mysql mysql -uroot -p"${MYSQL_ROOT_PASSWORD:-root123456}" gmall -e \
    "INSERT INTO cart_info (user_id,sku_id,cart_price,sku_num,img_url,sku_name,is_checked,create_time,operate_time,is_ordered,order_time)
     SELECT '999999',1,2499.00,1,'http://img.example.com/sku/1.jpg','flush',1,'${smoke_flush_date} 00:01:00','${smoke_flush_date} 00:01:00',0,NULL
     WHERE NOT EXISTS (SELECT 1 FROM cart_info WHERE user_id='999999' AND sku_name='flush' AND create_time='${smoke_flush_date} 00:01:00');"

  sleep 2
  local ck_after_flush
  ck_after_flush="$(snapshot_checkpoints)"
  wait_for_new_checkpoints "${ck_after_flush}" 90
  if (( REUSE_ODS )); then
    verify_ods "$smoke_date" "$smoke_expected"
  else
    bash "${ENV_DIR}/scripts/run_kafka_archive.sh" "${smoke_date}"
  fi
  INITIAL_REUSE_ODS="$REUSE_ODS" INITIAL_CDC_MODE=live bash "${OFFLINE_DIR}/bin/run_initial_load.sh" "${smoke_date}"
  python3 "${ENV_DIR}/tools/reconcile_batch_stream.py" \
    --date "${smoke_date}" \
    --expected "${smoke_expected}" \
    --tolerance 0 \
    --check-all-dws \
    --output "${smoke_reconcile}"
}

step_benchmark() {
  local bench_date
  bench_date="$(date -d "${TARGET_DATE} - 2 days" +%F)"
  local bench_expected="${ENV_DIR}/logs/benchmark_expected_${bench_date}.json"
  local bench_reconcile="${ENV_DIR}/logs/benchmark_reconcile_${bench_date}.md"

  load_day "$bench_date" "$BENCHMARK_ORDERS" "$BENCHMARK_LOGS" 100 "$bench_expected"

  wait_for_topic_idle "topic_log"
  sleep 16
  local ck_after_flush
  ck_after_flush="$(snapshot_checkpoints)"
  wait_for_new_checkpoints "${ck_after_flush}" 120
  if (( REUSE_ODS )) && [[ "$FROM_STEP" == benchmark ]]; then
    verify_ods "$bench_date" "$bench_expected"
  else
    bash "${ENV_DIR}/scripts/run_kafka_archive.sh" "${bench_date}"
    bash "${OFFLINE_DIR}/bin/mysql_to_hdfs_full.sh" all "${bench_date}"
    bash "${OFFLINE_DIR}/bin/hdfs_to_ods_db.sh" all "${bench_date}"
    bash "${OFFLINE_DIR}/bin/hdfs_to_ods_log.sh" "${bench_date}"
  fi
  bash "${OFFLINE_DIR}/bin/run_e2e_benchmark.sh" benchmark-engines "${bench_date}" "${ENV_DIR}/logs/benchmark_results"
  bash "${OFFLINE_DIR}/bin/run_e2e_benchmark.sh" idempotency-check "${bench_date}"
  bash "${OFFLINE_DIR}/bin/hdfs_to_mysql.sh" all

  python3 "${ENV_DIR}/tools/reconcile_batch_stream.py" \
    --date "${bench_date}" \
    --expected "${bench_expected}" \
    --tolerance 0 \
    --output "${bench_reconcile}"
}

step_chaos() {
  bash "${ENV_DIR}/scripts/run_chaos_test.sh" "${TARGET_DATE}"
}

step_export() {
  export_evidence 0
}

for s in "${STEPS[@]}"; do
  run_step "${s}"
done

echo "[Acceptance] ALL REQUESTED STEPS COMPLETED."
cat "${SUMMARY_MD}"
