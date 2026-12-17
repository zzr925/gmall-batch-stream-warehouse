"""Recompute an isolated, completed acceptance day from retained DWD Kafka records."""

import argparse
from datetime import date, datetime, timezone, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import subprocess
import time
import urllib.parse
import urllib.request

import pymysql

from reconcile_batch_stream import ALL_DWS_TABLES, evaluate_reconciliation


def require(ok, message):
    if not ok:
        raise ValueError(message)


def rest(path):
    with urllib.request.urlopen("http://127.0.0.1:8081/" + path, timeout=10) as response:
        return json.load(response)


def run(*args):
    return subprocess.check_output(["docker", "exec", *args], text=True, timeout=120)


def replay(db, start_ms, pages):
    jobs = run("flink-jobmanager", "bash", "/opt/realtime-warehouse/scripts/submit_all_jobs.sh", "list-dws")
    require(len(jobs.splitlines()) == len(ALL_DWS_TABLES), "Incomplete job list")
    for line in jobs.splitlines():
        main, jar = line.split("\t")
        group = db + "_" + main.split(".")[-1]
        output = run("-e", "REALTIME_KAFKA_STARTUP_MODE=timestamp",
                     "-e", f"REALTIME_KAFKA_STARTUP_TIMESTAMP={start_ms}",
                     "-e", "REALTIME_KAFKA_ENABLE_EOS=true", "-e", "REALTIME_DORIS_ENABLE_2PC=true",
                     "-e", f"REALTIME_DORIS_DATABASE={db}", "-e", f"REALTIME_DORIS_LABEL_PREFIX={db}",
                     "-e", f"JAVA_TOOL_OPTIONS=-Dkafka.bounded=true -Dkafka.group.id={group}",
                     "flink-jobmanager", "flink", "run", "-d", "-p", "1",
                     "-Dpipeline.auto-watermark-interval=0ms", "-c", main, jar)
        jid = re.search(r"submitted with JobID ([a-f0-9]{32})", output)[1]
        print(main, jid, flush=True)
        deadline = time.monotonic() + 180
        drained = False
        while time.monotonic() < deadline:
            job = rest("jobs/" + jid)
            if job["state"] == "FINISHED":
                break
            require(job["state"] not in ("CANCELED", "FAILED"), f"Replay {jid}: {job['state']}")
            # On transactional topics the last offset may be a control record.
            # Drain only our replay job, after every page (including flush) arrived.
            if not drained and job["state"] == "RUNNING" and job["name"].startswith(("dws_traffic_", "dws_user_")):
                vertex = job["vertices"][0]["id"]
                metrics = f"jobs/{jid}/vertices/{vertex}/subtasks/0/metrics"
                ids = [m["id"] for m in rest(metrics) if m["id"].startswith("Source__")
                       and m["id"].endswith(".numRecordsOut")]
                if len(ids) == 1:
                    values = rest(metrics + "?get=" + urllib.parse.quote(ids[0]))
                    if values and int(values[0]["value"]) == pages:
                        print("Verified page source count:", pages, flush=True)
                        print(run("flink-jobmanager", "flink", "stop", "--drain", "-p",
                                  f"hdfs://namenode:8020/flink/savepoints/{db}", jid))
                        drained = True
            time.sleep(3)
        else:
            raise TimeoutError(f"Check isolated replay job {jid}; nothing published")
        print("FINISHED", jid, job["duration"], "ms", flush=True)


def verify(cursor, db, day, truth):
    province, sku, cart, traffic, home, keywords, login = ALL_DWS_TABLES

    def query(table, fields, suffix=""):
        cursor.execute(f"SELECT {fields} FROM {db}.{table} WHERE cur_date=%s {suffix}", (day,))
        return cursor.fetchall()

    counts = {t: query(t, "count(*)")[0][0] for t in ALL_DWS_TABLES}
    require(all(counts.values()), "DWS tables not visible: " + ", ".join(t for t, n in counts.items() if not n))
    prov = {str(pid): (str(pid), int(n), amount) for pid, n, amount in
            query(province, "province_id,sum(order_count),sum(order_amount)", "GROUP BY province_id")}
    channels = query(traffic, "ch,sum(uv_ct),sum(sv_ct),sum(pv_ct)", "GROUP BY ch")
    ch = {key: (int(uv), int(sv)) for key, uv, sv, _ in channels}
    funnel = query(home, "sum(home_uv_ct),sum(good_detail_uv_ct)")[0]
    # This check is replay vs generator only. The independent ADS gate still runs separately.
    expected_prov = {p: (p, r["order_count"], Decimal(r["order_amount"])) for p, r in truth["province"].items()}
    expected_ch = {k: (r["uv_count"], r["sv_count"]) for k, r in truth["channel"].items()}
    failures = evaluate_reconciliation(day, expected_prov, prov, expected_ch, ch,
                                       (truth["home_uv"], truth["good_detail_uv"]), funnel,
                                       Decimal(0), truth, counts)
    require(not failures, failures)
    require(all(pv == truth["channel"][key]["pv_count"] for key, _, _, pv in channels), "Channel PV")
    sku_rows, sku_amount = query(sku, "count(*),sum(order_amount)")[0]
    require(sku_amount == Decimal(truth["total_gmv"]), "SKU GMV")
    require(sku_rows == counts[sku], "SKU publish crossed verification; retry")
    require(query(cart, "sum(cart_add_uu_ct)")[0][0] == truth["cart_add_uu"], "Cart UV")
    require(query(login, "sum(uu_ct)")[0][0] == truth["login_uu"], "Login UV")
    # The queries above have separate snapshots; a 2PC publish may fall between them.
    require(counts == {t: query(t, "count(*)")[0][0] for t in ALL_DWS_TABLES},
            "DWS row counts changed during verification; retry")
    print(db, day, "verified against generator; keyword table nonempty only", counts)
    return counts


def publish(cursor, db, day, truth, counts):
    partition = "par" + day.replace("-", "")
    for table in ALL_DWS_TABLES:
        cursor.execute(f"CREATE TABLE {db}.before_{table} LIKE realtime_warehouse.{table}")
        cursor.execute(f"INSERT INTO {db}.before_{table} SELECT * FROM realtime_warehouse.{table} "
                       "WHERE cur_date=%s", (day,))
        cursor.execute(f"SELECT COUNT(*) FROM {db}.before_{table}")
        before = cursor.fetchone()[0]
        cursor.execute(f"SELECT COUNT(*) FROM realtime_warehouse.{table} WHERE cur_date=%s", (day,))
        require(before == cursor.fetchone()[0], f"Source changed: {table}")
        print("Backup", table, before, flush=True)
    for table in ALL_DWS_TABLES:
        cursor.execute(f"INSERT OVERWRITE TABLE realtime_warehouse.{table} PARTITION({partition}) "
                       f"SELECT * FROM {db}.{table} WHERE cur_date=%s", (day,))
        print("Replaced", partition, table, flush=True)
    require(verify(cursor, "realtime_warehouse", day, truth) == counts, "Published row counts differ")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--start-ms", type=int, help="Kafka ingestion start, NOT the historical business date")
    parser.add_argument("--publish", action="store_true", help="Replace only this day after validation and backup")
    args = parser.parse_args()
    data = json.loads(args.manifest.read_text(encoding="utf-8"))
    day, = data["dates"]
    target = date.fromisoformat(day)
    require(day == target.isoformat() and target < datetime.now(timezone(timedelta(hours=8))).date()
            and data["watermark_flush_date"] == str(target + timedelta(days=1))
            and data["target"] == "both" and data["time_mode"] == "ordered", "Expected a closed historical batch")
    truth = data["by_date"][day]
    start_ms = args.start_ms or int(args.manifest.with_name(args.manifest.stem + "_start_ms.log").read_text())
    require(10**12 <= start_ms < time.time() * 1000, "Invalid ingestion start")
    db = "replay_" + datetime.now().strftime("%Y%m%d%H%M%S")
    root = Path(__file__).resolve().parents[1]
    ddl = root / os.environ.get("REALTIME_REPO_PATH", "../realtime-warehouse") / "sql/doris/schema_init.sql"
    print(db, "day", day, "Kafka start", start_ms, "publish", args.publish, flush=True)
    with pymysql.connect(host="127.0.0.1", port=9030, user="root", autocommit=True,
                         password=os.environ.get("DORIS_ROOT_PASSWORD", "")) as conn:
        with conn.cursor() as cursor:
            cursor.execute(f"CREATE DATABASE {db}")
            for statement in ddl.read_text(encoding="utf-8").replace("realtime_warehouse", db).split(";"):
                if statement.strip():
                    cursor.execute(statement)
            # Four device profiles emit two terminal records each in load_generator.
            replay(db, start_ms, sum(v["pv_count"] for v in truth["channel"].values()) + 8)
            counts = verify(cursor, db, day, truth)
            if args.publish:
                publish(cursor, db, day, truth, counts)


if __name__ == "__main__":
    main()
