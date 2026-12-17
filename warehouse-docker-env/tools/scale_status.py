"""Read-only progress and resource summary of an in-flight or archived day."""

import argparse
from pathlib import Path
import json
import math

from scale_benchmark import ALL_DWS_TABLES, TRAFFIC


def status(folder):
    start = json.loads((folder / "start.json").read_text())
    before = start["before"]
    rows = [json.loads(line) for line in (folder / "samples.jsonl").read_text().splitlines()]
    last = rows[-1]
    delta = [last["windows"][t]["seen"] - before[t]["seen"] for t in ALL_DWS_TABLES]
    print(folder.name, last["phase"], round(last["time"] - start["start"], 1), "s, input deltas", delta)
    print("phase samples CPU-peak CPU-weighted seconds-over-90% minMemMiB minDiskMiB heapPeak% DWS-cp-ms lag late")
    groups = {}
    for prev, row in zip(rows, rows[1:]):
        phase = row["phase"]
        if phase == "load":
            phase = "load-with-pv" if row["windows"][TRAFFIC]["seen"] > before[TRAFFIC]["seen"] else "load"
        groups.setdefault(phase, []).append((row["time"] - prev["time"], row))
    for phase, entries in groups.items():
        samples = [r for _, r in entries]
        windows = [b for s in samples for b in s["windows"].values()]
        # The first sample after a monitor restart has no CPU interval.
        cpu = [(dt, s["cpu_pct"]) for dt, s in entries if s["cpu_pct"] is not None]
        print(phase, len(entries), max((v for _, v in cpu), default=None),
              round(sum(dt * v for dt, v in cpu) / sum(dt for dt, _ in cpu), 2) if cpu else None,
              round(sum(dt for dt, v in cpu if v > 90), 1), min(s["available_mib"] for s in samples),
              min(s["disk_free_mib"] for s in samples),
              round(max(100*u/m for s in samples for u, m in s["heaps"].values()), 1),
              max(w["cp"]["duration_ms"] for w in windows),
              max((int(float(v)) for w in windows for v in w["lag"] if math.isfinite(float(v))), default=None),
              max(sum(s["windows"][n]["late"] - before[n]["late"] for n in before) for s in samples))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, nargs="+")
    for path in parser.parse_args().folder:
        status(path)
