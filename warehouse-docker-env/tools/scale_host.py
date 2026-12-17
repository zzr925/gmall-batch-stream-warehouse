"""Sample Linux host and Flink pressure while the named benchmark unit runs."""

import argparse
from pathlib import Path
import json
import shutil
import subprocess
import time

from scale_benchmark import ROOT, checkpoint, rest


def counters(device):
    ticks = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
    sectors = int((Path("/sys/block") / device / "stat").read_text().split()[6])
    return time.monotonic(), sum(ticks), ticks[3], ticks[4], sectors


def sample(before, after):
    seconds, ticks, idle, wait, sectors = [y-x for x, y in zip(before, after)]
    mem = {l.split(":")[0]: int(l.split()[1]) for l in Path("/proc/meminfo").read_text().splitlines()}
    snap = dict(time=time.time(), interval=seconds, cpu_pct=100*(ticks-idle-wait)/ticks,
                iowait_pct=100*wait/ticks, write_mib_s=sectors/2048/seconds,
                available_mib=mem["MemAvailable"]//1024, disk_free_mib=shutil.disk_usage(ROOT).free//2**20)
    try:
        jobs = rest("jobs/overview")["jobs"]
        snap["jobs"] = {j["name"]: j["jid"] for j in jobs if j["state"] == "RUNNING"
                        and j["tasks"]["running"] == j["tasks"]["total"]}
        snap["cp"] = {k: checkpoint(v) for k, v in snap["jobs"].items()}
        snap["heap"] = {tm["id"]: rest("taskmanagers/" + tm["id"])["metrics"]
                        for tm in rest("taskmanagers")["taskmanagers"]}
    except (OSError, KeyError, ValueError, RuntimeError) as e:
        snap["error"] = str(e)
    return snap


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("unit")
    parser.add_argument("device")
    parser.add_argument("dest", type=Path)
    args = parser.parse_args()
    prev = counters(args.device)
    with args.dest.open("a") as output:
        while subprocess.run(["systemctl", "is-active", "--quiet", args.unit]).returncode == 0:
            time.sleep(15)
            now = counters(args.device)
            print(json.dumps(sample(prev, now)), file=output, flush=True)
            prev = now
