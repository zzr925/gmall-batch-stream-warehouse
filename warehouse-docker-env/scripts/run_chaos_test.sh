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

DORIS_PASS="${DORIS_ROOT_PASSWORD:-}"
TARGET_DATE="${1:-$(date +%F)}"
FLINK_REST="${FLINK_REST:-http://127.0.0.1:8081}"
mkdir -p "${ENV_DIR}/logs"

EXPECTED_JSON="${ENV_DIR}/logs/chaos_expected_${TARGET_DATE}.json"
REPORT_MD="${ENV_DIR}/logs/chaos_report_${TARGET_DATE}.md"
if [[ "$TARGET_DATE" != "$(TZ=Asia/Shanghai date +%F)" ]]; then
  echo "[Chaos] Realtime injection requires today's Shanghai date" >&2
  exit 64
fi
if [[ -e "$EXPECTED_JSON" || -e "$EXPECTED_JSON.loading" || -e "$REPORT_MD" ]]; then
  echo "[Chaos] This day was already attempted. Inspect the baseline and manifest before recovery." >&2
  exit 1
fi

doris_scalar() {
  local sql="$1"
  local extra_args=()
  if [[ -n "${DORIS_PASS}" ]]; then
    extra_args+=("-p${DORIS_PASS}")
  fi
  docker exec -i mysql mysql -h doris-fe -P 9030 -u root "${extra_args[@]}" -N -e "${sql}"
}

flink_snapshot() {
  python3 - "${FLINK_REST}" "${1:-}" "${2:-0}" <<'PY'
import json
import sys
import urllib.request

def get(path):
    with urllib.request.urlopen(sys.argv[1].rstrip("/") + "/" + path, timeout=5) as resp:
        return json.load(resp)

overview = get("jobs/overview")
jobs = overview.get("jobs", [])
running_names = sorted(j["name"] for j in jobs if j["state"] == "RUNNING"
                       and j["tasks"]["running"] == j["tasks"]["total"])
if len(set(running_names)) != 18 or len(running_names) != 18:
    sys.exit("Expected 18 distinct healthy jobs")
before = json.loads(sys.argv[2])["tasks"] if sys.argv[2] else {}
tasks = {}
for j in jobs:
    if j["state"] != "RUNNING":
        continue
    name = j["name"]
    path = "jobs/" + j["jid"]
    ck = get(path + "/checkpoints")["latest"]["completed"]
    if not ck or not ck["id"]:
        sys.exit(f"Missing completed checkpoint: {name}")
    # At parallelism one each job shares a single slot. Record the actual execution attempt.
    vertex = get(path)["vertices"][0]["id"]
    sub, = get(path + "/vertices/" + vertex)["subtasks"]
    tasks[name] = dict(jid=j["jid"], host=sub["host"], attempt=sub["attempt"], ck=ck["id"],
                       trigger=ck["trigger_timestamp"], started=sub["start-time"])
    if before:
        old = before[name]
        if j["jid"] != old["jid"] or ck["id"] <= old["ck"] or ck["trigger_timestamp"] < int(sys.argv[3]):
            sys.exit(f"Awaiting post-fault checkpoint: {name}")
        if old["host"] == "flink-taskmanager2" and (sub["attempt"] <= old["attempt"]
                or sub["start-time"] < int(sys.argv[3]) or ck["trigger_timestamp"] < sub["start-time"]):
            sys.exit(f"Awaiting recovered execution: {name}")
if not before and not any(t["host"] == "flink-taskmanager2" for t in tasks.values()):
    sys.exit("No active jobs on fault target")
print(json.dumps({"running_names": running_names, "tasks": tasks,
                  "prov_ck_id": tasks["dws_trade_province_order_window"]["ck"]}))
PY
}

echo "[Chaos] Capturing baseline Flink jobs, checkpoints, and Doris metrics for ${TARGET_DATE}..."
before_snap="$(flink_snapshot)"
echo "[Chaos] Before: ${before_snap}"
before_names="$(python3 -c 'import json,sys; print(",".join(json.loads(sys.argv[1])["running_names"]))' "${before_snap}")"
before_count="$(python3 -c 'import json,sys; print(len(json.loads(sys.argv[1])["running_names"]))' "${before_snap}")"
before_ck_id="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["prov_ck_id"])' "${before_snap}")"
before_stats="$(doris_scalar "SELECT COALESCE(SUM(order_count),0), CAST(COALESCE(SUM(order_amount),0) AS CHAR) FROM realtime_warehouse.dws_trade_province_order_window WHERE cur_date='${TARGET_DATE}';")"
read -r before_orders before_gmv <<<"${before_stats}"

echo "[Chaos] Baseline -> running_jobs=${before_count}, prov_ck_id=${before_ck_id}, doris_orders=${before_orders}, doris_gmv=${before_gmv}"
if [[ "${before_count}" -ne 18 || "${before_ck_id}" -le 0 ]]; then
  echo "[Chaos] ERROR: Expected 18 healthy jobs and a completed province checkpoint" >&2
  exit 1
fi
target_ip="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' flink-taskmanager2)"
used_slots="$(python3 - "$FLINK_REST" "$target_ip" <<'PY'
import json, sys, urllib.request
with urllib.request.urlopen(sys.argv[1].rstrip("/") + "/taskmanagers", timeout=5) as response:
    managers = json.load(response)["taskmanagers"]
target, = [tm for tm in managers if tm["id"].split(":")[0] == sys.argv[2]]
print(target["slotsNumber"] - target["freeSlots"])
PY
)"
if (( used_slots < 1 )); then
  echo "[Chaos] Refusing to kill an idle TaskManager" >&2
  exit 1
fi
echo "[Chaos] flink-taskmanager2: ${used_slots} occupied slots"

echo "[Chaos] Starting throttled 100-order injection (~5s, realtime mode + watermark flush)..."
(set -C; : > "$EXPECTED_JSON.loading")
python3 "${ENV_DIR}/tools/load_generator.py" \
  --mode custom \
  --start-date "${TARGET_DATE}" \
  --days 1 \
  --orders-per-day 100 \
  --logs-per-day 0 \
  --qps 20 \
  --target mysql \
  --time-mode realtime \
  --emit-watermark-flush \
  --wait-trade-windows \
  --seed 999 \
  --expected-output "${EXPECTED_JSON}" \
  > "${ENV_DIR}/logs/chaos_loadgen.log" 2>&1 &
GEN_PID=$!

sleep 3
kill -0 "${GEN_PID}" || { echo "[Chaos] Injection exited before the fault" >&2; exit 1; }
kill_ms="$(date +%s%3N)"
kill_epoch=$((kill_ms / 1000))
echo "[Chaos] Killing flink-taskmanager2 mid-stream (epoch=${kill_epoch})..."
trap 'docker start flink-taskmanager2 >/dev/null' EXIT
docker kill flink-taskmanager2 >/dev/null
sleep 10

echo "[Chaos] Restarting flink-taskmanager2..."
docker start flink-taskmanager2 >/dev/null
trap - EXIT

echo "[Chaos] Polling Flink REST for exact job-set recovery and new checkpoint (timeout 180s)..."
recovered=0
recovery_sec=0
after_ck_id="${before_ck_id}"
after_count=0
deadline=$(( kill_epoch + 180 ))

while [[ "$(date +%s)" -lt "${deadline}" ]]; do
  if ! after_snap="$(flink_snapshot "$before_snap" "$kill_ms")"; then
    sleep 3
    continue
  fi
  after_names="$(python3 -c 'import json,sys; print(",".join(json.loads(sys.argv[1])["running_names"]))' "${after_snap}")"
  after_count="$(python3 -c 'import json,sys; print(len(json.loads(sys.argv[1])["running_names"]))' "${after_snap}")"
  after_ck_id="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["prov_ck_id"])' "${after_snap}")"

  if [[ "${after_names}" == "${before_names}" ]] && [[ "${after_ck_id}" -gt "${before_ck_id}" ]]; then
    recovery_sec=$(( $(date +%s) - kill_epoch ))
    if (( recovery_sec <= 180 )); then recovered=1; fi
    break
  fi
  sleep 3
done

echo "[Chaos] Waiting for trade window catch-up and terminal order..."
if ! wait "${GEN_PID}"; then
  cat "${ENV_DIR}/logs/chaos_loadgen.log" >&2
  exit 1
fi
rm -f "$EXPECTED_JSON.loading"
cat "${ENV_DIR}/logs/chaos_loadgen.log"
if [[ "${recovered}" -ne 1 ]]; then
  echo "[Chaos] FAILED: Flink jobs/checkpoint did not recover within 180s (before_cnt=${before_count}, after_cnt=${after_count}, ck ${before_ck_id} -> ${after_ck_id})" >&2
  exit 1
fi
echo "[Chaos] After: ${after_snap}"
echo "[Chaos] Flink recovered in ${recovery_sec}s (jobs=${after_count}, prov_ck_id ${before_ck_id} -> ${after_ck_id})."

read -r exp_orders exp_gmv <<<"$(python3 - "${EXPECTED_JSON}" "${TARGET_DATE}" <<'PY'
import json, sys
data = json.loads(open(sys.argv[1], encoding="utf-8").read())["by_date"][sys.argv[2]]
print(data["order_count"], data["total_gmv"])
PY
)"

echo "[Chaos] Polling Doris for exact business delta (expected +${exp_orders} orders, +${exp_gmv} GMV, timeout 60s)..."
data_matched=0
delta_orders=0
delta_gmv="0.00"
after_orders="${before_orders}"
after_gmv="${before_gmv}"
data_deadline=$(( $(date +%s) + 60 ))

while [[ "$(date +%s)" -lt "${data_deadline}" ]]; do
  after_stats="$(doris_scalar "SELECT COALESCE(SUM(order_count),0), CAST(COALESCE(SUM(order_amount),0) AS CHAR) FROM realtime_warehouse.dws_trade_province_order_window WHERE cur_date='${TARGET_DATE}';")"
  read -r after_orders after_gmv <<<"${after_stats}"
  match_res="$(python3 - "${before_orders}" "${before_gmv}" "${after_orders}" "${after_gmv}" "${exp_orders}" "${exp_gmv}" <<'PY'
from decimal import Decimal
import sys
bo, bg, ao, ag, eo, eg = sys.argv[1:7]
d_orders = int(ao) - int(bo)
d_gmv = (Decimal(ag) - Decimal(bg)).quantize(Decimal("0.01"))
ok = (d_orders == int(eo)) and (d_gmv == Decimal(eg).quantize(Decimal("0.01")))
print(f"{1 if ok else 0} {d_orders} {d_gmv:.2f}")
PY
)"
  read -r data_matched delta_orders delta_gmv <<<"${match_res}"
  if [[ "${data_matched}" -eq 1 ]]; then
    break
  fi
  sleep 3
done

cat <<EOF > "${REPORT_MD}"
# Chaos Fault-Injection & Recovery Report (${TARGET_DATE})

- **Fault Target**: \`flink-taskmanager2\` (\`docker kill\` mid-stream + \`docker start\` after 10s)
- **Occupied Slots Before Fault**: \`${used_slots}\`
- **Recovery Time**: \`${recovery_sec}s\`
- **Flink Running Jobs**: \`${before_count}\` -> \`${after_count}\` (exact job-name set match)
- **Province Job Checkpoint ID**: \`${before_ck_id}\` -> \`${after_ck_id}\`
- **Expected Increment**: \`+${exp_orders}\` orders, \`+${exp_gmv}\` GMV
- **Observed Increment**: \`+${delta_orders}\` orders, \`+${delta_gmv}\` GMV
- **Doris Baseline -> After**: \`(${before_orders}, ${before_gmv})\` -> \`(${after_orders}, ${after_gmv})\`
- **Status**: \`$( [[ "${data_matched}" -eq 1 ]] && echo "PASS" || echo "FAIL" )\`
EOF

cat "${REPORT_MD}"
if [[ "${data_matched}" -ne 1 ]]; then
  echo "[Chaos] FAILED: Doris delta mismatch! Expected (+${exp_orders}, +${exp_gmv}), got (+${delta_orders}, +${delta_gmv})." >&2
  exit 1
fi

echo "[Chaos] PASSED: Zero data loss and zero duplication after TaskManager kill & recovery."
