"""Collect date-scoped 2PC transactions and verify first-pass scale measurements."""

import argparse
import csv
from datetime import date, datetime, timedelta
from decimal import Decimal
import json
import math
import os
from pathlib import Path

from load_generator import TZ_SHANGHAI
from scale_benchmark import ALL_DWS_TABLES, DB, ROOT, SKU, committed, ready, require, write
from scale_sku_audit import validate as check_sku_split
from verify_acceptance import check_2pc, check_quality


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def transactions(folder):
    import pymysql
    start = read(folder / "closed.json")["time"]
    end = read(folder / "online.json")["end"]
    stamp = lambda t: datetime.fromtimestamp(t, TZ_SHANGHAI).strftime("%Y-%m-%d %H:%M:%S")
    with pymysql.connect(host="127.0.0.1", user="root", port=9030, database=DB,
                         password=os.environ.get("DORIS_ROOT_PASSWORD", "")) as conn:
        cur = conn.cursor()
        cur.execute('SHOW PROC "/dbs"')
        db, = [int(row[0]) for row in cur.fetchall() if row[1] == DB]
        cur.execute(f'SHOW PROC "/transactions/{db}/finished"')
        fields = [col[0] for col in cur.description]
        rows = [dict(zip(fields, row)) for row in cur.fetchall()]
    keys = ["TransactionId", "Label", "TransactionStatus", "LoadJobSourceType", "PrepareTime",
            "PreCommitTime", "CommitTime", "PublishTime"]
    with (folder / "2pc.tsv").open("x", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, keys, delimiter="\t", extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            if stamp(start) <= str(row["PublishTime"]) <= stamp(end):
                writer.writerow(row)


def online(folder):
    day = folder.name
    start = read(folder / "start.json")
    truth = read(folder / "expected.json")["by_date"][day]
    barrier = read(folder / "closing.json")
    closed = read(folder / "closed.json")
    final = read(folder / "online.json")
    samples = [json.loads(line) for line in (folder / "samples.jsonl").read_text().splitlines()]
    n = truth["order_count"]
    require(n == start["orders"] and len(truth["province"]) == 34 and len(truth["channel"]) == 7
            and sum(c["pv_count"] for c in truth["channel"].values()) == n * 4, "Incorrect load")
    require(final["date"] == day and closed["marker"] == str(date.fromisoformat(day) + timedelta(days=2))
            and start["start"] < read(folder / "generated.json")["end"] < barrier["reached_ms"] / 1000
            < closed["time"] < final["end"], "Unexpected timestamps")
    require(final["source"]["order_info"] == [n, truth["total_gmv"]]
            and final["source"]["order_detail"] == [truth["order_detail_count"], truth["total_gmv"]]
            and all(final["rows"][t] > 0 for t in ALL_DWS_TABLES), "Source or DWS counts")
    require(ready(start["before"], barrier["windows"], truth)
            and committed(barrier["windows"], barrier["reached_ms"])
            and ready(start["before"], final["windows"], truth, closed=True), "Incomplete window barrier")
    for s in samples:
        ready(start["before"], s["windows"], truth, closed=s["phase"] in ("publish", "verified"))
    require(len(start["jobs"]) == 18 and all(final["checkpoints"][k]["id"] > start["checkpoints"][k]["id"]
            for k in start["jobs"]), "No new checkpoint")
    check_2pc(folder / "2pc.tsv")
    windows = [b for s in samples for b in s["windows"].values()]
    return dict(date=day, orders=n, details=truth["order_detail_count"], gmv=truth["total_gmv"], pages=n*4,
                generated_s=round(final["generated_s"], 2), visible_s=round(final["visible_s"], 2),
                samples=len(samples), peak_cpu_pct=max(s["cpu_pct"] or 0 for s in samples),
                min_available_mib=min(s["available_mib"] for s in samples),
                min_disk_mib=min(s["disk_free_mib"] for s in samples),
                max_heap_pct=round(max(100 * u / m for s in samples for u, m in s["heaps"].values()), 2),
                max_dws_backpressure_ms_s=max(max(b["backpressure"]) for b in windows),
                max_dws_checkpoint_ms=max(b["cp"]["duration_ms"] for b in windows),
                failed_checkpoints=sum(final["checkpoints"][k]["failed"] - start["checkpoints"][k]["failed"]
                                       for k in start["jobs"]),
                max_dws_kafka_lag=max(float(v) for b in windows for v in b["lag"] if math.isfinite(float(v))))


def check_ods(text, truth):
    lines = list(csv.reader(text.splitlines(), delimiter="\t"))
    require(len(lines) == 3 and {r[0] for r in lines} == {"orders", "details", "pages"}, "ODS rows")
    rows = {k: values for k, *values in lines}
    for key, field in (("orders", "order_count"), ("details", "order_detail_count")):
        count, amount = rows[key]
        require(int(count) == truth[field] and Decimal(amount) == Decimal(truth["total_gmv"]), f"ODS {key}")
    require(rows["pages"] == [str(sum(c["pv_count"] for c in truth["channel"].values()))], "ODS pages")


def check_breakdown(report, truth):
    for metric, key in (("Order Count", "order_count"), ("Total GMV", "total_gmv"),
                        ("Home UV", "home_uv"), ("Good Detail UV", "good_detail_uv")):
        value = truth[key]
        require(f"| {metric} | {value} | {value} | 0.0000% |" in report, metric)
    for title, group in (("## 2. Province Breakdown", "province"), ("## 3. Channel Traffic Breakdown", "channel")):
        section = report.split(title, 1)[1].split("\n## ", 1)[0]
        lines = [line.strip("|").strip().split(" | ") for line in section.splitlines() if line.startswith("| ")][2:]
        require(len(lines) == len(truth[group]) and {r[0] for r in lines} == truth[group].keys(), group)
        for key, *values in lines:
            row = truth[group][key]
            if group == "province":
                n, amount = str(row["order_count"]), row["order_amount"]
                require(values[1:] == [n, n, amount, amount, "0.00%"], "Province " + key)
            else:
                uv, sv = str(row["uv_count"]), str(row["sv_count"])
                require(values == [uv, uv, sv, sv], "Channel " + key)


def offline(folder):
    day = folder.name
    truth = read(folder / "expected.json")["by_date"][day]
    require(truth["order_count"] == 1000000, "Not the million-order batch")
    manifest = read(folder / "archive.json")
    require(manifest["do_date"] == day and all(set(manifest["topics"][k]) == set("0123")
            for k in ("topic_db", "topic_log")), "Archive offsets")
    check_ods((folder / "ods.tsv").read_text(encoding="utf-8"), truth)
    report = (folder / "reconcile.md").read_text(encoding="utf-8")
    require(report.startswith(f"# Batch vs Stream Reconciliation ({day})")
            and report.rstrip().endswith("**Tolerance**: `0.0000%` | **Status**: `PASS`")
            and f"Generator: 1000000 orders, GMV {truth['total_gmv']}" in report, "Reconciliation")
    check_breakdown(report, truth)
    first = read(folder / "online.json")
    for t, rows in first["rows"].items():
        # The original million-order probe read SKU count and GMV on either side of a publish.
        # Only independent, per-window and transaction-level evidence can resolve that mismatch.
        if t == SKU and f"| {t} | {rows} |" not in report:
            rows = check_sku_split(folder, first, truth)
        require(f"| {t} | {rows} |" in report, "DWS row count changed: " + t)
    log = (folder / "engines.log").read_text(encoding="utf-8", errors="replace")
    hive, spark = log.split("[Benchmark] Running compute pipeline (engine=spark,")
    totals = {}
    summary = (folder / f"summary_{day}.md").read_text(encoding="utf-8")
    sql = ROOT.parent / "gmall-offline-data-warehouse/sql"
    expected = {path.relative_to(sql.parent).as_posix()
                for group in ("dim/daily", "dwd/daily", "dws/daily_1d", "dws/daily_td",
                              "dws/daily_nd", "ads/daily", "checks")
                for path in (sql / group).glob("*.sql")}
    for engine, text in (("hive", hive), ("spark", spark)):
        check_quality(text, truth, engine)
        with (folder / f"{engine}_{day}.csv").open(encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        require(len(rows) == len(expected) == 51 and {r["sql_file"] for r in rows} == expected and
                all(r["engine"] == engine and r["dt"] == day and int(r["elapsed_seconds"]) >= 0
                    for r in rows), engine + " CSV")
        totals[engine] = sum(int(r["elapsed_seconds"]) for r in rows)
        label = "Hive" if engine == "hive" else "Spark SQL"
        require(f"| {label} Total Elapsed (s) | {totals[engine]} |" in summary, engine + " elapsed")
    idem = (folder / "idempotency.log").read_text(encoding="utf-8", errors="replace")
    require(f"[Idempotency] PASSED for {day}" in idem and
            all(f"[Idempotency] Run {i} snapshot: 34\t{truth['total_gmv']}" in idem for i in (1, 2)),
            "ADS snapshots")
    return totals


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--collect", action="store_true")
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    if args.collect:
        transactions(args.folder)
    summary = online(args.folder)
    if args.offline:
        summary["engine_seconds"] = offline(args.folder)
    print(json.dumps(summary, indent=2))
    if args.collect:
        write(args.folder / "summary.json", summary)
