#!/usr/bin/env bash
# Complete the million-order batch only after the online first-pass gate.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
day="${1:?Expected YYYY-MM-DD}"
[[ "$day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || exit 64
set -a
source .env
set +a
offline="$(cd "${OFFLINE_REPO_PATH:-../gmall-offline-data-warehouse}" && pwd)/bin"
out="$PWD/logs/scale/$day"
exec 8>"$out/offline.lock"
flock -n 8
python3 tools/scale_report.py "$out"
python3 - "$out" "$day" <<'PY'
import json, pathlib, sys
path, day = pathlib.Path(sys.argv[1]), sys.argv[2]
if json.loads((path / "expected.json").read_text())["by_date"][day]["order_count"] != 1000000:
    sys.exit("Only the million-order day can be published")
PY

step() {
  local name="$1" log
  shift
  log="$out/$name.log"
  if [[ -s "$out/$name.done" ]]; then
    echo "Already complete: $name"
    return
  fi
  if [[ -e "$log" ]]; then
    mv -- "$log" "$out/$name.failed.$(date +%s%N).log"
  fi
  if (( $(df --output=avail -k "$out" | tail -1) < 12582912 )); then
    echo "Disk guard: less than 12 GiB free" >&2
    exit 1
  fi
  echo "$(date -Is) start $name"
  "$@" >"$log" 2>&1 </dev/null
  date -Is >"$out/$name.done"
  echo "$(date -Is) complete $name"
}

check_ods() {
  scripts/shims/hive -S -e "
    SELECT 'orders',count(distinct data.id),sum(data.total_amount)
      FROM gmall.ods_order_info_inc WHERE dt='$day' AND type='insert';
    SELECT 'details',count(data.id),sum(data.split_total_amount)
      FROM gmall.ods_order_detail_inc WHERE dt='$day' AND type='insert';
    SELECT 'pages',count(page.page_id) FROM gmall.ods_log_inc WHERE dt='$day';" >"$out/ods.tsv"
  python3 - "$out" "$day" <<'PY'
from decimal import Decimal
from pathlib import Path
import json, sys
folder, day = Path(sys.argv[1]), sys.argv[2]
truth = json.loads((folder / "expected.json").read_text())["by_date"][day]
rows = {k: v for k, *v in (line.split("\t") for line in (folder / "ods.tsv").read_text().splitlines())}
for k, field in (("orders", "order_count"), ("details", "order_detail_count")):
    n, amount = rows[k]
    if int(n) != truth[field] or Decimal(amount) != Decimal(truth["total_gmv"]):
        sys.exit(f"Unexpected {k}: {n}, {amount}")
if rows["pages"] != ["4000000"]:
    sys.exit("Wrong PV in ODS")
print(rows)
PY
}

export SCALE_HIVE_HEAP_MB=4096
step archive bash scripts/run_kafka_archive.sh "$day"
if [[ -e "$out/archive.json" ]]; then
  cmp "logs/archive_manifest_${day}.json" "$out/archive.json"
else
  cp "logs/archive_manifest_${day}.json" "$out/archive.json"
fi
step full bash "$offline/mysql_to_hdfs_full.sh" all "$day"
step ods_db bash "$offline/hdfs_to_ods_db.sh" all "$day"
step ods_log bash "$offline/hdfs_to_ods_log.sh" "$day"
step ods_check check_ods
step engines bash "$offline/run_e2e_benchmark.sh" benchmark-engines "$day" "$out"
step idempotency bash "$offline/run_e2e_benchmark.sh" idempotency-check "$day"
step export bash "$offline/hdfs_to_mysql.sh" all
step reconcile python3 tools/reconcile_batch_stream.py --date "$day" --expected "$out/expected.json" \
  --tolerance 0 --check-all-dws --output "$out/reconcile.md"
python3 tools/scale_report.py "$out" --offline
