#!/bin/bash
# sync.sh - copy the gpumon SQLite database from the cluster to this machine.
#
#   cp sync.env.example sync.env   # once: fill in login + paths
#   ./sync.sh                      # take a consistent snapshot on the cluster and rsync it here
#   ./sync.sh --collect            # first run `gpumon.py collect` on the cluster (REMOTE_COLLECT in sync.env)
#   ./sync.sh --serve              # ... then start the dashboard (uv run web/serve.py --open)
#   ./sync.sh --collect --serve    # everything in one go
#   ./sync.sh -c other.env         # use another config file
#
# The snapshot is made by holding SQLite's write lock while copying, so a running
# `gpumon.py collect` can never leave you with a half-written file. rsync only
# transfers the changed parts of the file.
set -euo pipefail
cd "$(dirname "$0")"

CONF=sync.env
SERVE=0
COLLECT=0
while [ $# -gt 0 ]; do
  case "$1" in
    -c|--config) CONF=$2; shift 2 ;;
    --serve) SERVE=1; shift ;;
    --collect) COLLECT=1; shift ;;
    -h|--help) sed -n '2,14p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done
[ -f "$CONF" ] || { echo "No $CONF - run: cp sync.env.example sync.env and fill it in." >&2; exit 1; }
# shellcheck disable=SC1090
source "$CONF"
: "${REMOTE:?set REMOTE in $CONF}" "${REMOTE_DB:?set REMOTE_DB in $CONF}"
LOCAL_DIR=${LOCAL_DIR:-./data}
SSH_OPTS=${SSH_OPTS:-}
REMOTE_PYTHON=${REMOTE_PYTHON:-python3}
SNAP="${REMOTE_DB}.snapshot"
mkdir -p "$LOCAL_DIR"

# shellcheck disable=SC2086
SSH=(ssh $SSH_OPTS)

if [ "$COLLECT" = 1 ]; then
  : "${REMOTE_COLLECT:?set REMOTE_COLLECT in $CONF to use --collect}"
  echo "[0/2] collect on $REMOTE: $REMOTE_COLLECT"
  # -n: no terminal input, so a login profile that waits for input cannot hang the sync
  "${SSH[@]}" -n "$REMOTE" "$REMOTE_COLLECT"
fi

echo "[1/2] snapshot on $REMOTE:$REMOTE_DB"
"${SSH[@]}" "$REMOTE" "$REMOTE_PYTHON - $(printf '%q' "$REMOTE_DB") $(printf '%q' "$SNAP")" <<'PY'
import os, shutil, sqlite3, sys
src, dst = sys.argv[1], sys.argv[2]
if not os.path.exists(src):
    sys.exit("database not found on the cluster: %s" % src)
con = sqlite3.connect(src, timeout=600)
con.isolation_level = None
con.execute("BEGIN IMMEDIATE")          # blocks writers (collect) while we copy; readers unaffected
try:
    shutil.copyfile(src, dst + ".tmp")
finally:
    con.execute("ROLLBACK")
    con.close()
os.replace(dst + ".tmp", dst)
print("  snapshot %.1f MB" % (os.path.getsize(dst) / 1e6))
PY

echo "[2/2] rsync -> $LOCAL_DIR/gpumon.sqlite"
# rsync writes to a temp file and renames it at the end, so the dashboard never sees a partial file
rsync -az --partial -e "${SSH[*]}" "$REMOTE:$SNAP" "$LOCAL_DIR/gpumon.sqlite"
echo "done: $(date '+%F %T')  $LOCAL_DIR/gpumon.sqlite"

if [ "$SERVE" = 1 ]; then
  exec uv run web/serve.py --db "$LOCAL_DIR/gpumon.sqlite" --open
fi
echo "dashboard: uv run web/serve.py   (or press Reload in the open page)"
