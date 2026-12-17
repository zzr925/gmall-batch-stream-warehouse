#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
DO_DATE="${1:-$(date -d '-1 day' +%F)}"

SEATUNNEL_SH="${ENV_DIR}/scripts/shims/seatunnel/bin/seatunnel.sh"
HADOOP_SH="${ENV_DIR}/scripts/shims/hadoop"

INC_TABLES=(
  cart_info comment_info coupon_use favor_info order_detail order_detail_activity
  order_detail_coupon order_info order_refund_info order_status_log payment_info
  refund_payment user_info
)

mkdir -p "${ENV_DIR}/logs"

# Zeta batch stops on a visible last record. Kafka transaction markers occupy
# offsets but are invisible to read_committed readers. Close each partition
# with a non-business event excluded by both the table and database filters.
python3 - <<'PY'
import json, time
from kafka import KafkaProducer
producer = KafkaProducer(bootstrap_servers="127.0.0.1:9092", acks="all")
payload = json.dumps(dict(database="_archive", table="_boundary", type="archive-boundary",
                          data={}, ts=int(time.time()))).encode()
for partition in sorted(producer.partitions_for("topic_db")):
    producer.send("topic_db", partition=partition, value=payload).get(timeout=15)
producer.close()
PY

echo "[Kafka Archive] Recording Kafka end-offset snapshot for ${DO_DATE}..."
log_offsets="$(docker exec kafka1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka1:29092 --topic topic_log --time -1 2>/dev/null || true)"
db_offsets="$(docker exec kafka1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka1:29092 --topic topic_db --time -1 2>/dev/null || true)"

python3 - "${DO_DATE}" "${ENV_DIR}/logs/archive_manifest_${DO_DATE}.json" "${log_offsets}" "${db_offsets}" <<'PY'
import json
import sys
from datetime import datetime, timezone, timedelta

do_date, out_path, log_raw, db_raw = sys.argv[1:5]
tz = timezone(timedelta(hours=8))

def parse_offsets(raw: str):
    out = {}
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(":")
        if len(parts) == 3:
            out[parts[1]] = int(parts[2])
    return out

manifest = {
    "do_date": do_date,
    "archived_at": datetime.now(tz).isoformat(),
    "topics": {
        "topic_log": parse_offsets(log_raw),
        "topic_db": parse_offsets(db_raw),
    },
}
with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(manifest, fh, indent=2, ensure_ascii=False)
    fh.write("\n")
print(f"[Kafka Archive] Wrote manifest: {out_path}")
PY

echo "[Kafka Archive] Resetting HDFS staging targets for idempotent archive (${DO_DATE})..."
"${HADOOP_SH}" fs -rm -r -f "/origin_data/gmall/log/topic_log/${DO_DATE}" >/dev/null 2>&1 || true
"${HADOOP_SH}" fs -mkdir -p "/origin_data/gmall/log/topic_log/${DO_DATE}"

for tbl in "${INC_TABLES[@]}"; do
  "${HADOOP_SH}" fs -rm -r -f "/origin_data/gmall/db/${tbl}_inc/${DO_DATE}" >/dev/null 2>&1 || true
done

echo "[Kafka Archive] Archiving topic_log (${DO_DATE}) -> /origin_data/gmall/log/topic_log/${DO_DATE}"
"${SEATUNNEL_SH}" \
  --config "${ENV_DIR}/config/seatunnel/jobs/archive/kafka_to_hdfs_log.conf" \
  -i "do_date=${DO_DATE}"

echo "[Kafka Archive] Archiving topic_db (${DO_DATE}) -> /origin_data/gmall/db/<table_inc>/${DO_DATE}"
"${SEATUNNEL_SH}" \
  --config "${ENV_DIR}/config/seatunnel/jobs/archive/kafka_to_hdfs_db.conf" \
  -i "do_date=${DO_DATE}"
