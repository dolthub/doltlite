#!/usr/bin/env bash
set -euo pipefail
. "$(dirname "$0")/lib/remotesrv_test_common.sh"

remotesrv_require_python3
remotesrv_init "doltlite-remotesrv-cache" "${1:-}" "${2:-}"

mkdir "$TMP/repos"
for id in $(seq 1 35); do
  "$DOLTLITE" "$TMP/repos/repo-$id.db" "
    CREATE TABLE t(id INTEGER PRIMARY KEY);
    INSERT INTO t VALUES($id);
    SELECT dolt_commit('-Am','seed');
  " >/dev/null
done

remotesrv_start "$TMP/server.log" SRV_PID SRV_PORT -- "$TMP/repos"
for id in $(seq 1 35) 1; do
  clone="$TMP/clone-$id.db"
  rm -f "$clone"
  "$DOLTLITE" "$clone" "SELECT dolt_clone('http://127.0.0.1:$SRV_PORT/repo-$id.db');" >/dev/null
  result=$("$DOLTLITE" "$clone" 'SELECT id FROM t;')
  remotesrv_check "clone repo $id" "$id" "$result"
done

if [ -d "/proc/$SRV_PID/fd" ]; then
  count=$(python3 - "$SRV_PID" "$TMP/repos" <<'PY'
import os
from pathlib import Path
import sys

root = Path(sys.argv[2])
opened = set()
for fd in Path(f"/proc/{sys.argv[1]}/fd").iterdir():
    try:
        target = Path(os.readlink(fd))
    except FileNotFoundError:
        continue
    if target.parent == root and target.suffix == ".db":
        opened.add(target)
print(len(opened))
PY
)
  remotesrv_check "open database handles are bounded" "true" \
    "$(if [ "$count" -gt 0 ] && [ "$count" -le 32 ]; then echo true; else echo "$count"; fi)"
fi

remotesrv_finish
