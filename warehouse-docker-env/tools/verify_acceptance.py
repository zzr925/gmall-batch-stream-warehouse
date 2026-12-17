"""Verify transferred Route 1 evidence before releasing the cloud host."""

import argparse
import csv
from datetime import date, timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path, PureWindowsPath
import re
import shutil
import tarfile

from reconcile_batch_stream import ALL_DWS_TABLES


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unpack(bundle, sha256, output):
    with bundle.open("rb") as stream:
        require(hashlib.file_digest(stream, "sha256").hexdigest() == sha256, f"SHA256: {bundle}")
    run = bundle.name[len("acceptance_"):-len(".tar.gz")]
    folder = output / f"evidence_{run}"
    with tarfile.open(bundle, "r:gz") as archive:
        seen = set()
        for member in archive:
            parts = member.name.split("/")
            require(parts[0] == folder.name and (member.isfile() or member.isdir())
                    and all(re.fullmatch(r"[\w.-]+", part) and part not in (".", "..")
                            and not part.endswith(".") and not PureWindowsPath(part).is_reserved()
                            for part in parts), f"Unsafe member: {member.name}")
            require(member.name.lower() not in seen, f"Duplicate member: {member.name}")
            seen.add(member.name.lower())
        folder.mkdir(parents=True, exist_ok=False)
        for member in archive.getmembers():
            if member.isfile():
                target = output / member.name
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.extractfile(member) as src, target.open("xb") as dest:
                    shutil.copyfileobj(src, dest)
                require(target.stat().st_size == member.size, f"Short file: {target}")
    summary = (folder / f"acceptance_summary_{run}.md").read_text(encoding="utf-8")
    code = int(re.search(r"Exit Code: `(\d+)`", summary)[1])
    print(bundle.name, sha256, len(seen), "members, exit", code)
    return folder, summary, code


def check_metrics(folder, kind, day):
    manifest = json.loads((folder / f"{kind}_expected_{day}.json").read_text(encoding="utf-8"))
    truth = manifest["by_date"][day]
    orders, pages, seed = (300, 1500, 42) if kind == "smoke" else (20000, 80000, 100)
    require(manifest["dates"] == [day] and manifest["seed"] == seed
            and manifest["target"] == "both" and manifest["time_mode"] == "ordered"
            and manifest["watermark_flush_date"] == str(date.fromisoformat(day) + timedelta(days=1))
            and truth["order_count"] == orders and sum(v["pv_count"] for v in truth["channel"].values()) == pages
            and len(truth["province"]) == 34 and len(truth["channel"]) == 7, f"{kind} default load")
    report = (folder / f"{kind}_reconcile_{day}.md").read_text(encoding="utf-8")
    require(report.startswith(f"# Batch vs Stream Reconciliation ({day})\n")
            and report.rstrip().endswith("**Tolerance**: `0.0000%` | **Status**: `PASS`")
            and "Generator:" in report, f"{kind} reconciliation")
    rows = {}
    for line in report.splitlines():
        if line.startswith("| "):
            key, *fields = (v.strip() for v in line.strip("|").split("|"))
            rows[key] = fields
    for label, key in (("Order Count", "order_count"), ("Total GMV", "total_gmv"),
                       ("Home UV", "home_uv"), ("Good Detail UV", "good_detail_uv")):
        require(rows[label][:2] == [str(truth[key])] * 2, f"{kind} {label}")
    for pid, province in truth["province"].items():
        require(rows[pid][1:5] == [str(province["order_count"])] * 2
                + [str(province["order_amount"])] * 2, f"{kind} province {pid}")
    for channel, measures in truth["channel"].items():
        require(rows[channel] == [str(measures["uv_count"])] * 2
                + [str(measures["sv_count"])] * 2, f"{kind} channel {channel}")
    if kind == "smoke":
        require(all(int(rows[name][0]) > 0 for name in ALL_DWS_TABLES), "Empty DWS table")
    archive = json.loads((folder / f"archive_manifest_{day}.json").read_text(encoding="utf-8"))
    require(archive["do_date"] == day and all(set(archive["topics"][t]) == {"0", "1", "2", "3"}
            and sum(archive["topics"][t].values()) > 0 for t in ("topic_db", "topic_log")),
            f"{kind} archive manifest")
    print(kind, day, orders, truth["total_gmv"], "pages", pages)
    return truth


def check_2pc(path):
    with path.open(encoding="utf-8", newline="") as stream:
        labels = [row["Label"] for row in csv.DictReader(stream, delimiter="\t")
                  if row["TransactionStatus"] == "VISIBLE" and row["LoadJobSourceType"] == "BACKEND_STREAMING"
                  and all(row[key] not in ("", "NULL") for key in ("PreCommitTime", "CommitTime", "PublishTime"))]
    for table in ALL_DWS_TABLES:
        require(any(f"_{table}_" in label for label in labels), f"Missing 2PC: {path.name} {table}")
    print(path.name, "7 tables with visible 2PC commits")


def check_quality(log, truth, label):
    lines = log.splitlines()
    for table in ("ods_order_info_inc", "dwd_trade_order_detail_inc", "dws_trade_province_order_1d",
                  "ads_order_by_province_recent_1d"):
        require(f"{table}\t{truth['order_count']}\t{truth['total_gmv']}" in lines, f"{label} {table}")
    for metric in ("order_detail_null_id", "order_detail_duplicate_id", "payment_detail_null_id",
                   "payment_detail_negative_amount", "trade_flow_duplicate_order_id", "dim_user_zip_null_id",
                   "dim_user_zip_duplicate_active_id", "dim_user_zip_invalid_date_range", "dim_user_zip_overlapping_intervals"):
        require(f"{metric}\t0" in lines, f"{label} {metric}")
    print(label, "4 layers match, 9 integrity checks zero")


def check_recovery(before, after, kill, slots):
    affected = {k for k, v in before.items() if v["host"] == "flink-taskmanager2"}
    require(before.keys() == after.keys() and len(before) == 18 and len(affected) == slots > 0,
            "Chaos job set or occupied slots")
    for name, old in before.items():
        new = after[name]
        require(old["jid"] == new["jid"] and new["ck"] > old["ck"] > 0 and new["trigger"] >= kill,
                f"No new checkpoint: {name}")
        if name in affected:
            require(new["attempt"] > old["attempt"] and new["trigger"] >= new["started"] >= kill,
                    f"No post-restart execution: {name}")
    return {name: item["jid"] for name, item in after.items()}


def check_chaos(folder, day, log):
    chaos = (folder / f"chaos_report_{day}.md").read_text(encoding="utf-8")
    data = json.loads((folder / f"chaos_expected_{day}.json").read_text(encoding="utf-8"))
    truth = data["by_date"][str(day)]
    delta = Decimal(truth["total_gmv"])
    require(data["seed"] == 999 and data["target"] == "mysql" and data["time_mode"] == "realtime"
            and "**Status**: `PASS`" in chaos and truth["order_count"] == 100 and delta > 0
            and f"**Observed Increment**: `+100` orders, `+{delta:.2f}` GMV" in chaos, "Chaos delta")
    bo, bg, ao, ag = re.search(r"Doris Baseline -> After\*\*: `\((\d+), ([\d.]+)\)` -> `\((\d+), ([\d.]+)\)`", chaos).groups()
    require(int(ao) - int(bo) == 100 and Decimal(ag) - Decimal(bg) == delta, "Chaos baseline")
    seconds = int(re.search(r"Recovery Time\*\*: `(\d+)s`", chaos)[1])
    require(10 <= seconds <= 180 and f"Flink recovered in {seconds}s" in log, "Chaos duration")
    kill = int(re.search(r"Killing flink-taskmanager2 mid-stream \(epoch=(\d+)\)", log)[1]) * 1000
    before, after = [json.loads(re.search(rf"^\[Chaos\] {stage}: (.*)$", log, re.M)[1])["tasks"]
                     for stage in ("Before", "After")]
    slots = int(re.search(r"Occupied Slots Before Fault\*\*: `(\d+)`", chaos)[1])
    recovered = check_recovery(before, after, kill, slots)
    print("Chaos:", seconds, "seconds,", slots, "restarted jobs, +100 orders,", delta, "GMV")
    return recovered


def check_final(folder, day, logs):
    bench = day - timedelta(days=2)
    smoke = check_metrics(folder, "smoke", str(day - timedelta(days=4)))
    truth = check_metrics(folder, "benchmark", str(bench))
    check_quality(logs["smoke"], smoke, "smoke")
    check_2pc(folder / "cloud-smoke-doris-2pc.log")
    if (folder / "cloud-benchmark-partition-repair.log").exists():
        check_2pc(folder / "cloud-replay-2pc.log")
        repair = (folder / "cloud-benchmark-partition-repair.log").read_text(encoding="utf-8")
        for table in ALL_DWS_TABLES:
            require(f"backed up {table} " in repair and f"replaced par{bench:%Y%m%d} {table} " in repair,
                    f"Incomplete repair: {table}")
        print("Benchmark used bounded recovery, NOT first-pass online results")
    hive, spark = logs["benchmark"].split("[Benchmark] Running compute pipeline (engine=spark,")
    check_quality(hive, truth, "Hive")
    check_quality(spark, truth, "Spark")
    results = folder / "benchmark_results"
    summary = (results / f"summary_{bench}.md").read_text(encoding="utf-8")
    sql = Path(__file__).resolve().parents[2] / "gmall-offline-data-warehouse/sql"
    expected = {path.relative_to(sql.parent).as_posix()
                for group in ("dim/daily", "dwd/daily", "dws/daily_1d", "dws/daily_td",
                              "dws/daily_nd", "ads/daily", "checks")
                for path in (sql / group).glob("*.sql")}
    for engine, label in (("hive", "Hive"), ("spark", "Spark SQL")):
        with (results / f"{engine}_{bench}.csv").open(encoding="utf-8", newline="") as stream:
            rows = list(csv.DictReader(stream))
        require(len(rows) == len(expected) == 51 and {r["sql_file"] for r in rows} == expected
                and all(r["dt"] == str(bench) and r["engine"] == engine and int(r["elapsed_seconds"]) >= 0
                        for r in rows), f"{label} CSV")
        total = sum(int(row["elapsed_seconds"]) for row in rows)
        require(f"| {label} Total Elapsed (s) | {total} |" in summary, f"{label} elapsed")
        print(label, len(rows), "SQL files,", total, "seconds")
    recovered = check_chaos(folder, day, logs["chaos"])
    jobs = json.loads((folder / "flink_jobs_overview.json").read_text(encoding="utf-8"))["jobs"]
    running = [j for j in jobs if j["state"] == "RUNNING" and j["tasks"]["running"] == j["tasks"]["total"]]
    require(len(running) == 18 and {j["name"]: j["jid"] for j in running} == recovered, "Flink health")
    with (folder / "doris_backends.txt").open(encoding="utf-8", newline="") as stream:
        backends = list(csv.DictReader(stream, delimiter="\t"))
    require(len(backends) == 3 and all(b["Alive"] == "true" for b in backends), "Doris health")
    for name in ("docker_ps.txt", "docker_stats.txt", "free.txt", "docker_images_digests.txt",
                 "prometheus_targets.json", "chaos_loadgen.log"):
        require((folder / name).stat().st_size, f"Empty {name}")
    gate2 = next(folder.glob("gate2-full-*.log")).read_text(encoding="utf-8")
    require(gate2.count(" RUNNING ") == 18 and all(s in gate2 for s in ("publisher=200", "34 row(s)", "Mem:", "Swap:", "CONTAINER ID")), "Gate 2")
    require(f"[Idempotency] PASSED for {bench}" in logs["benchmark"]
            and all(f"[Idempotency] Run {n} snapshot: 34\t{truth['total_gmv']}" in logs["benchmark"]
                    for n in (1, 2)), "ADS snapshots or idempotency result")
    print("PASS:", folder)


def check_chain(runs, day):
    logs = {}
    steps = ("smoke", "benchmark", "chaos")
    for source, summary, _ in runs:
        if f"Target Date: `{day}`" not in summary:
            continue
        for i, step in enumerate(steps):
            status = re.search(rf"\| {step} \| (\w+) \|", summary)[1]
            if status in ("PENDING", "SKIPPED"):
                continue
            for stale in steps[i:]:
                logs.pop(stale, None)
            if status == "PASS":
                require(len(logs) == i, f"{step} passed before prerequisites")
                run = source.name.removeprefix("evidence_")
                marker = f"[STEP] {step} STARTED (run_id={run})"
                raw, = [text for p in source.glob("cloud-*.log")
                        if marker in (text := p.read_text(encoding="utf-8", errors="replace"))]
                section, end, _ = raw.split(marker, 1)[1].partition(f"[STEP] {step} PASS (")
                require(end, f"{run} lacks {step} PASS in log")
                logs[step] = section
                print(step, "PASS in", run)
    require(tuple(logs) == steps, "Incomplete evidence chain")
    return logs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checksums", type=Path, help="sha256sum file beside downloaded archives")
    parser.add_argument("output", type=Path, help="fresh extraction directory")
    args = parser.parse_args()
    runs = []
    entries = [line.split() for line in args.checksums.read_text(encoding="utf-8-sig").splitlines()]
    require(entries and not args.output.exists(), "Need nonempty manifest and new extraction directory")
    for digest, name in sorted(entries, key=lambda item: item[1]):
        require(re.fullmatch(r"acceptance_run_\d{8}_\d{6}\.tar\.gz", name), f"Bad name: {name}")
        runs.append(unpack(args.checksums.parent / name, digest, args.output))
    folder, summary, code = runs[-1]
    require(code == 0 and "| export | PASS |" in summary, "Last run did not complete")
    day = date.fromisoformat(re.search(r"Target Date: `([\d-]+)`", summary)[1])
    check_final(folder, day, check_chain(runs, day))


if __name__ == "__main__":
    main()
