"""Package a private scale run or verify it into a new local directory."""

import argparse
from datetime import date
import hashlib
import io
import json
from pathlib import Path, PureWindowsPath
import re
import tarfile

from scale_benchmark import ROOT, require
from scale_audit import check as check_doris, check_channels
from scale_archive_audit import compare
from scale_cluster import IDLE_JOBS
from scale_report import offline, online, read

ONLINE = ("start.json", "expected.json", "generated.json", "closing.json", "closed.json",
          "samples.jsonl", "online.json", "summary.json", "2pc.tsv", "doris.json")
STEPS = ("archive", "full", "ods_db", "ods_log", "ods_check", "engines", "idempotency", "export", "reconcile")


def files(days, full):
    for day in days:
        for name in ONLINE:
            yield f"{day}/{name}"
    if full:
        day = days[-1]
        for step in STEPS:
            yield f"{day}/{step}.done"
            yield f"{day}/{step}.log"
        for name in ("archive.json", "archive_audit.json", "ods.tsv", "offline_channels.json", "reconcile.md",
                     "sku_windows.tsv", "sku_loads.json", "verify_retry.log", "initial_service_status.txt",
                     f"hive_{day}.csv", f"spark_{day}.csv", f"summary_{day}.md"):
            yield f"{day}/{name}"
        for name in ("jobs.json", "restored.json", "verified.json"):
            yield f"scale_idle/{name}"
    yield "regression.log"
    yield "preload.log"
    yield "io-trial.log"
    yield f"million-{days[-1]}.log"
    yield "scale_heap/restored.json"
    yield f"{days[-1]}/host.jsonl"


def validate(root, days, full):
    require(len(days) == 3 and sorted(set(days)) == days, "Expected three increasing dates")
    for day, size in zip(days, (20000, 100000, 1000000)):
        folder = root / day
        summary = online(folder)
        check_doris(read(folder / "doris.json"), read(folder / "expected.json")["by_date"][day], day)
        require(summary == read(folder / "summary.json") and summary["orders"] == size, "Summary mismatch")
        print(summary)
    if full:
        folder = root / days[-1]
        require("ExecMainStatus=1" in (folder / "initial_service_status.txt").read_text()
                and (folder / "verify_retry.log").read_text().rstrip().endswith("verify exit 0"),
                "Missing original failure or successful verification")
        check_channels(read(folder / "offline_channels.json"), read(folder / "expected.json")["by_date"][days[-1]])
        compare((folder / "archive.log").read_text(encoding="utf-8", errors="replace"),
                read(folder / "archive_audit.json"))
        old = read(root / "scale_idle/jobs.json")
        restored = read(root / "scale_idle/restored.json")["jobs"]
        current = read(root / "scale_idle/verified.json")
        require(old == read(folder / "start.json")["jobs"] and restored.keys() == old.keys()
                and {k for k in old if old[k] != restored[k]} == IDLE_JOBS
                and current["jobs"] == restored and current["intervals_ms"] == dict.fromkeys(IDLE_JOBS, 120000),
                "Unexpected changes to Flink jobs after online verification")
        print(offline(folder))


def pack(output, days, full):
    root = ROOT / "logs/scale"
    validate(root, days, full)
    manifest = dict(days=days, offline=full, sha256={})
    with tarfile.open(output, "x:gz") as archive:
        for name in files(days, full):
            src = root / name
            require(src.is_file() and not src.is_symlink() and src.resolve().is_relative_to(root.resolve()), name)
            data = src.read_bytes()
            require(len(data) > 0, f"Empty file: {name}")
            manifest["sha256"][name] = hashlib.sha256(data).hexdigest()
            info = tarfile.TarInfo(name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
        data = json.dumps(manifest, indent=2).encode()
        info = tarfile.TarInfo("manifest.json")
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))
    print(hashlib.sha256(output.read_bytes()).hexdigest(), output)


def unpack(bundle, sha, destination):
    require(hashlib.sha256(bundle.read_bytes()).hexdigest() == sha.lower(), "Wrong archive SHA256")
    with tarfile.open(bundle, "r:gz") as archive:
        require(all(m.isfile() and all(re.fullmatch(r"[\w.-]+", part) and not part.endswith(".")
                    and not PureWindowsPath(part).is_reserved() for part in m.name.split("/"))
                    for m in archive), "Invalid archive member")
        manifest = json.load(archive.extractfile("manifest.json"))
        days = [date.fromisoformat(s).isoformat() for s in manifest["days"]]
        names = set(files(days, manifest["offline"]))
        require(names == set(manifest["sha256"]) and names | {"manifest.json"} == set(archive.getnames())
                and len(names) + 1 == len(archive.getmembers()), "Missing or duplicate file")
        destination.mkdir(parents=True, exist_ok=False)
        for member in archive:
            data = archive.extractfile(member).read()
            if member.name != "manifest.json":
                require(hashlib.sha256(data).hexdigest() == manifest["sha256"][member.name], member.name)
            target = destination / member.name
            target.parent.mkdir(exist_ok=True)
            with target.open("xb") as f:
                f.write(data)
    validate(destination, days, manifest["offline"])
    print("Verified", len(names), "evidence files and manifest", destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    create = sub.add_parser("pack")
    create.add_argument("bundle", type=Path)
    create.add_argument("days", type=date.fromisoformat, nargs=3)
    create.add_argument("--online-only", action="store_true")
    check = sub.add_parser("verify")
    check.add_argument("bundle", type=Path)
    check.add_argument("sha")
    check.add_argument("destination", type=Path)
    args = parser.parse_args()
    if args.action == "pack":
        pack(args.bundle, [str(d) for d in args.days], not args.online_only)
    else:
        unpack(args.bundle, args.sha, args.destination)
