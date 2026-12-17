"""Stop a quiet acceptance cluster to savepoints, or restore after an explicit Flink-only resize."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import re
import subprocess
import time
from urllib.request import Request, urlopen

from scale_benchmark import ROOT, checkpoint, require, rest, running, write

JOBS = {
    "OdsCdcToKafka": "OdsCdcToKafka",
    "DimApp": "dim_app",
    "DwdBaseLog": "dwd_base_log",
    "DwdBaseDb": "dwd_base_db",
    "DwdInteractionCommentInfo": "dwd_interaction_comment_info",
    "DwdTradeCartAdd": "dwd_trade_cart_add",
    "DwdTradeOrderDetail": "dwd_trade_order_detail",
    "DwdTradeOrderCancelDetail": "dwd_trade_order_cancel",
    "DwdTradeOrderPaySucDetail": "dwd_trade_order_payment_success",
    "DwdTradeOrderRefund": "dwd_trade_order_refund",
    "DwdTradeRefundPaySucDetail": "dwd_trade_refund_payment_success",
    "DwsTrafficSourceKeywordPageViewWindow": "dws_traffic_source_keyword_page_view_window",
    "DwsTrafficVcChArIsNewPageViewWindow": "dws_traffic_vc_ch_ar_is_new_page_view_window",
    "DwsTrafficHomeDetailPageViewWindow": "dws_traffic_home_detail_page_view_window",
    "DwsUserUserLoginWindow": "dws_user_user_login_window",
    "DwsTradeCartAddUuWindow": "dws_trade_cart_add_uu_window",
    "DwsTradeProvinceOrderWindow": "dws_trade_province_order_window",
    "DwsTradeSkuOrderWindow": "dws_trade_sku_order_window",
}
CDC = "OdsCdcToKafka"
IDLE_JOBS = {"dwd_trade_order_payment_success", "dwd_trade_order_cancel"}


def jars():
    text = (ROOT.parent / "realtime-warehouse/scripts/submit_all_jobs.sh").read_text()
    entries = re.findall(r'"(realtime-[^"\n]+\.jar)" \\\s+"(io\.github\.[^"\n]+)"', text)
    result = {JOBS[main.split(".")[-1]]: (jar, main) for jar, main in entries}
    require(len(entries) == len(result) == 18, "Unexpected job list")
    return result


def stop(out, idle=False):
    jobs = running()
    require(jobs.keys() == jars().keys(), "Unexpected active job set")
    out.mkdir(parents=True)
    write(out / "jobs.json", jobs)

    def save(name):
        path = "jobs/" + jobs[name]
        params = dict(drain=False, targetDirectory="hdfs://namenode:8020/flink/savepoints/" + out.name)
        request = Request("http://127.0.0.1:8081/" + path + "/stop", json.dumps(params).encode(),
                          {"Content-Type": "application/json"})
        with urlopen(request, timeout=15) as response:
            token = json.load(response)["request-id"]
        for _ in range(180):
            result = rest(path + "/savepoints/" + token)
            if result["status"]["id"] == "COMPLETED":
                require("location" in result["operation"], str(result))
                write(out / (name + ".json"), result["operation"]["location"])
                print("Saved", name, result["operation"]["location"], flush=True)
                return
            time.sleep(1)
        raise TimeoutError(name)

    if idle:
        for name in sorted(IDLE_JOBS):
            save(name)
            require(rest("jobs/" + jobs[name])["state"] == "FINISHED", "Check stopped job: " + name)
        return
    save(CDC)
    with ThreadPoolExecutor(3) as pool:
        for prefix in ("dwd_", "dim_", "dws_"):
            list(pool.map(save, [n for n in jobs if n.startswith(prefix)]))
    require(all(rest("jobs/" + jid)["state"] == "FINISHED" for jid in jobs.values()), "Check stopped jobs")


def restore(out, seconds, idle=False):
    entries = jars()
    if idle:
        entries = {n: entries[n] for n in IDLE_JOBS}
    saved = {n: json.loads((out / (n + ".json")).read_text()) for n in entries}
    active = [j for j in rest("jobs/overview")["jobs"] if j["state"] not in ("FINISHED", "CANCELED", "FAILED")]
    existing = {j["name"]: j["jid"] for j in active}
    require(len(existing) == len(active), "Duplicate active jobs")
    if idle:
        old = json.loads((out / "jobs.json").read_text())
        require({k: v for k, v in existing.items() if k not in IDLE_JOBS} ==
                {k: v for k, v in old.items() if k not in IDLE_JOBS}, "Unrelated job changed")
    else:
        require(existing.keys() <= entries.keys(), "Unexpected active jobs")
        require(CDC not in existing or len(existing) == 18, "CDC running while downstream incomplete")

    def submit(name):
        jar, main = entries[name]
        if name not in existing:
            extra = ["-e", "REALTIME_CHECKPOINT_INTERVAL_MS=120000"] if idle else []
            subprocess.run(["docker", "exec", *extra, "-e", f"DWS_OUT_OF_ORDER_SECONDS={seconds}", "flink-jobmanager",
                            "flink", "run", "-d", "-p", "1", "-s", saved[name], "-c", main,
                            "/opt/realtime-warehouse/" + jar], check=True, timeout=150)
        for _ in range(90):
            jobs = [j for j in rest("jobs/overview")["jobs"] if j["name"] == name and j["state"] == "RUNNING"]
            if len(jobs) == 1 and jobs[0]["tasks"]["running"] == jobs[0]["tasks"]["total"]:
                restored = rest("jobs/" + jobs[0]["jid"] + "/checkpoints")["latest"]["restored"]
                require(restored and restored["external_path"] == saved[name], "Unexpected restore: " + name)
                print("Restored", name, jobs[0]["jid"], flush=True)
                return
            time.sleep(1)
        raise TimeoutError(name)

    with ThreadPoolExecutor(3) as pool:
        list(pool.map(submit, [n for n in reversed(entries) if n != CDC]))
    if idle:
        for name, jid in running().items():
            if name in IDLE_JOBS:
                require(rest("jobs/" + jid + "/checkpoints/config")["interval"] == 120000, "Wrong interval")
        time.sleep(135)
    else:
        submit(CDC)
        time.sleep(22)
    jobs = running()
    write(out / "restored.json", dict(jobs=jobs, delay=seconds, tm=rest("taskmanagers"),
                                      checkpoints={n: checkpoint(j) for n, j in jobs.items()}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["stop", "restore", "verify-idle"])
    parser.add_argument("batch")
    parser.add_argument("--seconds", type=int, default=5)
    parser.add_argument("--idle-after", help="Only the two long-retention DWD jobs, after verified archive")
    args = parser.parse_args()
    require(re.fullmatch(r"scale_[a-z0-9_]+", args.batch) and 0 <= args.seconds <= 86400, "Invalid options")
    folder = ROOT / "logs/scale" / args.batch
    if args.idle_after:
        require(re.fullmatch(r"\d{4}-\d{2}-\d{2}", args.idle_after), "Invalid business date")
        day = folder.parent / args.idle_after
        require(all((day / f).is_file() for f in ("online.json", "summary.json", "archive.done")),
                "Online run and archive must be complete")
    if args.action == "verify-idle":
        require(args.idle_after, "Expected --idle-after")
        jobs = running()
        require(jobs == json.loads((folder / "restored.json").read_text())["jobs"], "Changed jobs")
        intervals = {n: rest("jobs/" + jobs[n] + "/checkpoints/config")["interval"] for n in IDLE_JOBS}
        require(intervals == dict.fromkeys(IDLE_JOBS, 120000), "Wrong interval")
        write(folder / "verified.json", dict(time=time.time(), jobs=jobs, intervals_ms=intervals,
                                             checkpoints={n: checkpoint(j) for n, j in jobs.items()}))
    elif args.action == "stop":
        stop(folder, bool(args.idle_after))
    else:
        restore(folder, args.seconds, bool(args.idle_after))
