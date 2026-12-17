#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
day="${1:?Expected million-order date}"
preload="${2:?Expected successful pre-load date}"
[[ "$day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ && "$preload" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || exit 64
set -a
source .env
set +a
out="logs/scale/$day"
exec 9>logs/scale/million.lock
flock -n 9
[[ ! -e "$out" ]] || { echo "Existing batch: inspect, do not regenerate"; exit 1; }
python3 tools/scale_report.py "logs/scale/$preload"
python3 - "$preload" <<'PY'
import json, sys
from pathlib import Path
folder = Path("logs/scale") / sys.argv[1]
if json.loads((folder / "start.json").read_text())["orders"] != 100000:
    sys.exit("Pre-load size must be 100000")
PY
exec >"logs/scale/million-$day.log" 2>&1
trap 'rc=$?; echo "$(date -Is) exit $rc"; exit "$rc"' EXIT
date -Is
free -h
docker stats --no-stream
python3 -u tools/scale_benchmark.py --date "$day" --orders 1000000
python3 tools/scale_report.py "$out" --collect
free -h
docker stats --no-stream
bash scripts/run_scale_offline.sh "$day"
