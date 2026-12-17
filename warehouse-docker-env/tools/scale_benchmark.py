"""Single-host accelerated day test. Never regenerates a partially written day."""

import argparse
from datetime import date, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from urllib.parse import quote
from urllib.request import urlopen

from load_generator import build_watermark_flush_events
from reconcile_batch_stream import ALL_DWS_TABLES

ROOT = Path(__file__).resolve().parents[1]
LOG = ROOT / "runtime/applog"
DB = "realtime_warehouse"
PROVINCE, SKU, CART, TRAFFIC, HOME, KEYWORD, LOGIN = ALL_DWS_TABLES


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def write(path, value):
    with path.open("x", encoding="utf-8") as f:
        json.dump(value, f, indent=2, ensure_ascii=False, default=str)


def rest(path):
    with urlopen("http://127.0.0.1:8081/" + path, timeout=10) as r:
        return json.load(r)


def running():
    jobs = rest("jobs/overview")["jobs"]
    active = {j["name"]: j["jid"] for j in jobs if j["state"] == "RUNNING"
              and j["tasks"]["running"] == j["tasks"]["total"]}
    require(len(active) == 18 and set(ALL_DWS_TABLES) <= active.keys()
            and sum(j["state"] == "RUNNING" for j in jobs) == 18, f"Cluster not ready: {active}")
    return active


def checkpoint(jid):
    value = rest("jobs/" + jid + "/checkpoints")
    cp = value["latest"]["completed"]
    require(cp, "Missing completed checkpoint: " + jid)
    return dict(id=cp["id"], trigger_ms=cp["trigger_timestamp"], state_bytes=cp["state_size"],
                duration_ms=cp["end_to_end_duration"], failed=value["counts"]["failed"])


def metric_paths(jobs):
    paths = {}
    for name in ALL_DWS_TABLES:
        path = "jobs/" + jobs[name]
        paths[name] = []
        for vertex in rest(path)["vertices"]:
            v = path + "/vertices/" + vertex["id"]
            ids = [m["id"] for m in rest(v + "/subtasks/0/metrics")]
            selected = [k for k in ids if k.endswith((".numLateRecordsDropped", ".committedOffset",
                                                      ".currentOffset", ".records-lag-max"))
                        or (k.startswith("Source__") and k.endswith(".numRecordsOut"))]
            paths[name].append((v, v + "/subtasks/0/metrics?get=" + quote(",".join(
                selected + ["backPressuredTimeMsPerSecond"]))))
        if not all(any(key in url for _, url in paths[name]) for key in ("numRecordsOut", "numLateRecordsDropped")):
            raise ValueError("Flink metrics not yet available: " + name)
    return paths


def sample(paths, jobs):
    require(running() == jobs, "Job IDs changed")
    result = {}
    for name, vertices in paths.items():
        attempts, backpressure, values = [], [], {}
        for path, url in vertices:
            sub, = rest(path)["subtasks"]
            require(sub["status"] == "RUNNING", name + " not running")
            attempts.append(sub["attempt"])
            metrics = {m["id"]: m["value"] for m in rest(url)}
            backpressure.append(int(float(metrics.pop("backPressuredTimeMsPerSecond"))))
            values.update(metrics)

        def one(suffix):
            n, = [val for k, val in values.items() if k.endswith("." + suffix)]
            return int(n)

        def offsets(suffix):
            return {k.split(".")[-2]: int(val) for k, val in values.items() if k.endswith("." + suffix)}

        result[name] = dict(attempts=attempts, seen=one("numRecordsOut"), late=one("numLateRecordsDropped"),
                            current=offsets("currentOffset"), committed=offsets("committedOffset"),
                            lag=[v for k, v in values.items() if k.endswith(".records-lag-max")],
                            backpressure=backpressure, cp=checkpoint(jobs[name]))
    return result


def ready(before, now, truth, closed=False):
    pv = sum(x["pv_count"] for x in truth["channel"].values())
    caught = True
    for name in ALL_DWS_TABLES:
        a, b = before[name], now[name]
        require(a["attempts"] == b["attempts"] and a["late"] == b["late"], f"Restart or late drop: {name}")
        target = (truth["order_detail_count"] if name in (PROVINCE, SKU)
                  else truth["cart_row_count"] if name == CART else pv)
        if closed:
            target += 1 if name in (PROVINCE, SKU, CART) else 8
        delta = b["seen"] - a["seen"]
        require(0 <= delta <= target, f"Unexpected input: {name} delta={delta}, expected={target}")
        caught &= delta == target
    return caught


def committed(now, after_ms):
    for b in now.values():
        if b["cp"]["trigger_ms"] <= after_ms or set(b["current"]) != set("0123"):
            return False
        if any(offset < 0 or b["committed"].get(k, -1) < offset + 1 for k, offset in b["current"].items()):
            return False
    return True


def resource(cpu):
    ticks = [int(x) for x in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]
    total, idle = sum(ticks), ticks[3] + ticks[4]
    usage = round(100 * (1 - (idle - cpu[1]) / max(1, total - cpu[0])), 2) if cpu else None
    cpu[:] = [total, idle]
    mem = {l.split(":")[0]: int(l.split()[1]) for l in Path("/proc/meminfo").read_text().splitlines()}
    heaps = {}
    for tm in rest("taskmanagers")["taskmanagers"]:
        m = rest("taskmanagers/" + tm["id"])["metrics"]
        heaps[tm["id"]] = [m["heapUsed"], m["heapMax"]]
    return dict(cpu_pct=usage, available_mib=mem["MemAvailable"] // 1024,
                disk_free_mib=shutil.disk_usage(ROOT).free // 2**20, heaps=heaps)


def preflight(day, marker, mysql, doris):
    for table in ("order_info", "order_detail", "cart_info", "user_info"):
        mysql.execute(f"SELECT max(create_time) FROM {table}")
        last = mysql.fetchone()[0]
        require(not last or last.date() < day, f"{table}: already at {last}")
    require(not any(p.stem[4:] >= str(day) for p in LOG.glob("app-????-??-??.log")), "Existing logs")
    for table in ALL_DWS_TABLES:
        doris.execute(f"SELECT count(*) FROM {table} WHERE cur_date >= %s", (str(day),))
        require(not doris.fetchone()[0], "Existing DWS data: " + table)
        # A marker's own window remains open until the next run. Require all
        # earlier partitions (including prior markers) before advancing time.
        doris.execute(f"SHOW PARTITIONS FROM {table}")
        existing = {row[1] for row in doris.fetchall()}
        require(day.strftime("par%Y%m%d") in existing, "Extend dynamic partition horizon: " + table)
        doris.execute("SHOW DYNAMIC PARTITION TABLES")
        horizon = {r[0]: int(r[4]) for r in doris.fetchall() if r[1] == "true" and r[2] == "DAY"}
        require(horizon.get(table, -1) >= (marker - date.today()).days, "Missing marker horizon: " + table)


def close_day(marker, mysql):
    ts = str(marker) + " 00:01:00"
    mysql.execute("START TRANSACTION")
    mysql.execute("INSERT INTO order_info(consignee,user_id,province_id,total_amount,original_total_amount,"
                  "order_status,create_time) VALUES ('scale_flush',999999,1,2499,2499,'1001',%s)", (ts,))
    mysql.execute("INSERT INTO order_detail(order_id,sku_id,sku_name,order_price,sku_num,create_time,"
                  "split_total_amount,split_activity_amount,split_coupon_amount) "
                  "VALUES (%s,1,'flush',2499,1,%s,2499,0,0)", (mysql.lastrowid, ts))
    mysql.execute("INSERT INTO cart_info(user_id,sku_id,cart_price,sku_num,sku_name,is_checked,create_time,"
                  "operate_time,is_ordered) VALUES ('999999',1,2499,1,'flush',1,%s,%s,0)", (ts, ts))
    mysql.execute("COMMIT")
    with (LOG / f"app-{marker}.log").open("x", encoding="utf-8") as f:
        for event in build_watermark_flush_events(str(marker)):
            print(json.dumps(event, ensure_ascii=False), file=f)


def check_source(day, mysql, truth):
    rows = {}
    for table, amount, key in (("order_info", "total_amount", "order_count"),
                               ("order_detail", "split_total_amount", "order_detail_count")):
        mysql.execute(f"SELECT count(*),sum({amount}) FROM {table} WHERE create_time >= %s AND create_time < %s",
                      (day, day + timedelta(days=1)))
        n, total = mysql.fetchone()
        require(n == truth[key] and total == Decimal(truth["total_gmv"]), f"{table}: {n}, {total}")
        rows[table] = [n, str(total)]
    return rows


def run(args, mysql, doris):
    from replay_dws import verify
    day, orders = args.date, args.orders
    marker = day + timedelta(days=2)
    out = ROOT / "logs/scale" / str(day)
    expected = out / "expected.json"
    jobs = running()
    paths = None
    cpu = []

    def observe(phase):
        nonlocal paths
        for attempt in range(5):
            try:
                paths = paths or metric_paths(jobs)
                snap = sample(paths, jobs)
                stats = resource(cpu)
                break
            except (OSError, KeyError, ValueError) as exc:
                if attempt == 4:
                    raise
                print("Retrying missing metrics:", exc, flush=True)
                paths = None
                time.sleep(3)
        with (out / "samples.jsonl").open("a") as f:
            print(json.dumps(dict(time=time.time(), phase=phase, windows=snap, **stats)), file=f)
        require(stats["disk_free_mib"] > 12288, "Less than 12 GiB disk free")
        return snap

    if not args.resume:
        require(not out.exists() or not any(out.iterdir()), "Existing attempt. Never regenerate; inspect before --resume")
        require(shutil.disk_usage(ROOT).free > (55 if orders == 1000000 else 20) * 2**30, "Disk space")
        preflight(day, marker, mysql, doris)
        out.mkdir(parents=True, exist_ok=True)
        before = observe("before")
        start = time.time()
        write(out / "start.json", dict(jobs=jobs, before=before, orders=orders, start=start, marker=marker,
                                       checkpoints={k: checkpoint(v) for k, v in jobs.items()}))
        with subprocess.Popen([sys.executable, "-u", str(ROOT / "tools/load_generator.py"), "--mode", "custom",
                               "--start-date", str(day), "--days", "1", "--seed", "100", "--orders-per-day",
                               str(orders), "--logs-per-day", str(orders * 4), "--expected-output", str(expected)]) as p:
            try:
                while p.poll() is None:
                    try:
                        p.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        observe("load")
            except BaseException:
                if p.poll() is None:
                    p.terminate()
                raise
            require(p.returncode == 0, "Incomplete load; do not repeat")
        write(out / "generated.json", dict(end=time.time()))
    else:
        data = json.loads((out / "start.json").read_text())
        require(data["jobs"] == jobs and data["orders"] == orders, "Wrong run")
        before, start = data["before"], data["start"]
    generated = json.loads((out / "generated.json").read_text())["end"]
    truth = json.loads(expected.read_text())["by_date"][str(day)]
    require(truth["order_count"] == orders and sum(c["pv_count"] for c in truth["channel"].values()) == orders * 4,
            "Wrong truth")
    source = check_source(day, mysql, truth)
    print("Source verified:", source, flush=True)
    if not (out / "closed.json").exists():
        reached_ms = None
        deadline = time.monotonic() + 1200
        while time.monotonic() < deadline:
            snap = observe("catchup")
            print("DWS input deltas:", [snap[n]["seen"] - before[n]["seen"] for n in ALL_DWS_TABLES], flush=True)
            if ready(before, snap, truth):
                reached_ms = reached_ms or int(time.time() * 1000)
                if committed(snap, reached_ms):
                    break
            time.sleep(5)
        else:
            raise TimeoutError("No marker sent: inputs or checkpoints incomplete")
        write(out / "closing.json", dict(reached_ms=reached_ms, windows=snap))
        close_day(marker, mysql)
        write(out / "closed.json", dict(time=time.time(), marker=marker))
        print("Marker committed:", marker, flush=True)
    deadline = time.monotonic() + 1200
    while time.monotonic() < deadline:
        snap = observe("publish")
        if ready(before, snap, truth, closed=True):
            try:
                counts = verify(doris, DB, str(day), truth)
            except ValueError as e:
                print("Waiting for Doris:", str(e)[:200], flush=True)
            else:
                end = time.time()
                last = observe("verified")
                require(ready(before, last, truth, closed=True), "DWS inputs changed")
                report = dict(date=day, source=source, rows=counts, windows=last, generated_s=generated-start,
                              visible_s=end-start, end=end, checkpoints={k: checkpoint(v) for k, v in jobs.items()})
                write(out / "online.json", report)
                print("ONLINE PASS", day, "generated_s", generated-start, "verified_s", end-start, flush=True)
                return
        time.sleep(5)
    raise TimeoutError("Doris did not reconcile")


if __name__ == "__main__":
    import pymysql
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--orders", type=int, choices=[20000, 100000, 1000000], required=True)
    parser.add_argument("--resume", action="store_true", help="Only resume verification of an intact generation")
    args = parser.parse_args()
    with pymysql.connect(host="127.0.0.1", user="root", database="gmall", autocommit=True,
                         password=os.environ.get("MYSQL_ROOT_PASSWORD", "root123456")) as src, \
            pymysql.connect(host="127.0.0.1", user="root", database=DB, port=9030, autocommit=True,
                            password=os.environ.get("DORIS_ROOT_PASSWORD", "")) as dst:
        run(args, src.cursor(), dst.cursor())
