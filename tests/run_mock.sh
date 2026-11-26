#!/bin/bash
# End-to-end test against the mock cluster: back-fill, two incremental collects, all reports.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=${1:-$(mktemp -d)}
mkdir -p "$out/bin"
for c in sacct scontrol sacctmgr sstat; do ln -sf "$here/mock/slurm_mock.py" "$out/bin/$c"; done
chmod +x "$here/mock/slurm_mock.py"
now=$(( $(date +%s) / 60 * 60 ))
export PATH="$out/bin:$PATH" MOCK_CLUSTER="$out/cluster.json" GPUMON_DB="$out/gpumon.sqlite"
python3 "$here/mock/make_cluster.py" "$MOCK_CLUSTER" "$now"
rm -f "$GPUMON_DB"
G="python3 $here/../gpumon.py"
# first run 2 h ago (back-fill), then catch up in two 15-min-cron-like steps
MOCK_NOW=$((now - 7200)) $G collect --now $((now - 7200))
MOCK_NOW=$((now - 3600)) $G collect --now $((now - 3600))
MOCK_NOW=$now $G collect --now $now
$G report --out-dir "$out" --bucket 15
$G grid --out-dir "$out"
$G grid --out-dir "$out" --metric util
$G grid --out-dir "$out" --metric effective --shade --bucket 15 --group ALL
$G efficiency --out-dir "$out" --gpu-mem a100=80 --gpu-mem 1g.10gb=10 --top 8
$G minutes ALL --days 1 --out "$out/minutes_ALL.csv"
echo "outputs in $out"
