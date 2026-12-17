"""Read committed Kafka data up to the captured ends; never commit or produce."""

import argparse
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import re
import subprocess

from load_generator import TZ_SHANGHAI
from scale_benchmark import require, write

TABLES = set("cart_info comment_info coupon_use favor_info order_detail order_detail_activity "
             "order_detail_coupon order_info order_refund_info order_status_log payment_info "
             "refund_payment user_info".split())


def classify(topic, event, day):
    if topic == "topic_log":
        dt = datetime.fromtimestamp(event["ts"] / 1000, TZ_SHANGHAI).date().isoformat()
    else:
        if event["table"] not in TABLES:
            return "other_table"
        data = event.get("data") or {}
        ts = data.get("operate_time") or data.get("create_time")
        dt = ts[:10] if ts else datetime.fromtimestamp(event["ts"], TZ_SHANGHAI).date().isoformat()
    return "selected" if dt == day else "other_day"


def scan(lines, topic, end, day):
    # Transaction markers occupy offsets, but the archive ends at a visible record.
    result = Counter()
    last = -1
    for line in lines:
        prefix, raw = line.split(b"\t", 1)
        require(prefix.startswith(b"Offset:"), "Unexpected Kafka record format")
        offset = int(prefix[7:])
        require(last < offset < end, f"{topic}: unexpected offset {offset}")
        event = json.loads(raw)
        result[classify(topic, event, day)] += 1
        last = offset
        if last == end - 1:
            require(topic != "topic_db" or event.get("type") == "archive-boundary",
                    "Expected a database archive boundary")
            return result
    raise RuntimeError(f"{topic}: incomplete scan, last={last}, expected={end - 1}")


def count(topic, offsets, day):
    kafka = ["docker", "exec", "kafka1"]
    cluster = ["--bootstrap-server", "kafka1:29092", "--topic", topic]
    raw = subprocess.check_output([*kafka, "/opt/kafka/bin/kafka-get-offsets.sh", *cluster,
                                   "--time", "-2"], text=True)
    starts = {part: int(n) for name, part, n in (line.split(":") for line in raw.splitlines()) if name == topic}
    require(starts == dict.fromkeys("0123", 0) and starts.keys() == offsets.keys(),
            f"{topic}: retained history incomplete")
    result = Counter()
    for part, end in sorted(offsets.items()):
        cmd = [*kafka, "/opt/kafka/bin/kafka-console-consumer.sh", *cluster, "--partition", part,
               "--offset", "0", "--isolation-level", "read_committed",
               "--consumer-property", "enable.auto.commit=false",
               "--consumer-property", "max.poll.records=5000", "--property", "print.offset=true",
               "--timeout-ms", "15000", "--max-messages", str(end)]
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, bufsize=1024 * 1024) as proc:
            try:
                result.update(scan(proc.stdout, topic, end, day))
            finally:
                proc.stdout.close()
                proc.wait(timeout=45)
        print(topic, part, end, dict(result), flush=True)
    return result


def compare(log, counts):
    for name, field in (("Read", "total"), ("Write", "selected"), ("Failed", "excluded")):
        totals = [int(n) for n in re.findall(r"Total " + name + r" Count\s*:\s*(\d+)", log)]
        require(len(totals) == 2, "Expected two archive jobs")
        for topic, value in zip(("topic_log", "topic_db"), totals):
            row = counts[topic]
            expected = dict(total=sum(row.values()), selected=row["selected"],
                            excluded=sum(row.values())-row["selected"])
            require(value == expected[field], f"{topic}: {field}, Zeta={value}, audit={expected[field]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    folder = parser.parse_args().folder
    manifest = json.loads((folder / "archive.json").read_text())
    require(manifest["do_date"] == folder.name, "Wrong manifest date")
    counts = {t: count(t, manifest["topics"][t], folder.name) for t in ("topic_log", "topic_db")}
    print(counts, flush=True)
    compare((folder / "archive.log").read_text(errors="replace"), counts)
    write(folder / "archive_audit.json", counts)
