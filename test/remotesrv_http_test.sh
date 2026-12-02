#!/usr/bin/env bash
# Full remote lifecycle over plain HTTP against doltlite-remotesrv, with a
# strict validating proxy in the middle. remotesrv is lenient where real HTTP
# infrastructure is strict — a missing Content-Length passed every
# remotesrv-only test but drew 411s from production proxies — so every
# request in this suite flows through a validator that records a violation
# for malformed framing, unknown endpoints, or 5xx responses, and the suite
# fails if a single one is recorded.
set -uo pipefail
. "$(dirname "$0")/lib/stop_process.sh"

DOLTLITE="${1:-$(dirname "$0")/../build/doltlite}"
REMOTESRV="${2:-$(dirname "$0")/../build/doltlite-remotesrv}"

if ! command -v python3 >/dev/null 2>&1; then
  echo "SKIP: python3 not available"
  exit 0
fi
if [ ! -x "$DOLTLITE" ] || [ ! -x "$REMOTESRV" ]; then
  echo "SKIP: doltlite/doltlite-remotesrv binaries not found ($DOLTLITE, $REMOTESRV)"
  exit 0
fi

TMP="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-remotesrv-http.XXXXXX")"
SRV_PID=""
PROXY_PID=""
cleanup() {
  [ -n "$PROXY_PID" ] && { stop_process "$PROXY_PID" 2>/dev/null || true; wait "$PROXY_PID" 2>/dev/null || true; }
  [ -n "$SRV_PID" ] && { stop_process "$SRV_PID" 2>/dev/null || true; wait "$SRV_PID" 2>/dev/null || true; }
  rm -rf "$TMP"
}
trap cleanup EXIT

pass=0
fail=0
check() {
  local desc="$1" expected="${2//$'\r'/}" actual="${3//$'\r'/}"
  if [ "$expected" = "$actual" ]; then
    echo "  PASS: $desc"; pass=$((pass+1))
  else
    echo "  FAIL: $desc"
    echo "    expected: |$(echo "$expected" | head -5)|"
    echo "    actual:   |$(echo "$actual" | head -5)|"
    fail=$((fail+1))
  fi
}
check_match() {
  local desc="$1" pattern="$2" actual="${3//$'\r'/}"
  if echo "$actual" | grep -qE "$pattern"; then
    echo "  PASS: $desc"; pass=$((pass+1))
  else
    echo "  FAIL: $desc"
    echo "    pattern: |$pattern|"
    echo "    actual:  |$(echo "$actual" | head -5)|"
    fail=$((fail+1))
  fi
}

start_server() {
  "$REMOTESRV" -p 0 --bind 127.0.0.1 "$TMP/srv" >"$TMP/srv.log" 2>&1 &
  SRV_PID=$!
  SRV_PORT=""
  for _ in $(seq 1 50); do
    SRV_PORT="$(sed -n 's#.*://127.0.0.1:\([0-9][0-9]*\).*#\1#p' "$TMP/srv.log" | head -1)"
    [ -n "$SRV_PORT" ] && break
    sleep 0.1
  done
  if [ -z "$SRV_PORT" ]; then
    echo "FAIL: server did not start"; cat "$TMP/srv.log"; exit 1
  fi
}

restart_server_same_port() {
  "$REMOTESRV" -p "$SRV_PORT" --bind 127.0.0.1 "$TMP/srv" >"$TMP/srv2.log" 2>&1 &
  SRV_PID=$!
  for _ in $(seq 1 50); do
    grep -q "$SRV_PORT" "$TMP/srv2.log" 2>/dev/null && break
    sleep 0.1
  done
}

mkdir -p "$TMP/srv"
start_server

echo "--- 0. request header parsing ---"
result=$(python3 - "$SRV_PORT" <<'PY'
import socket
import sys

port = int(sys.argv[1])

def exchange(request):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(request)
        sock.shutdown(socket.SHUT_WR)
        response = b""
        while True:
            try:
                chunk = sock.recv(4096)
            except ConnectionResetError:
                break
            if not chunk:
                break
            response += chunk
    head, _, body = response.partition(b"\r\n\r\n")
    lines = head.split(b"\r\n")
    status = lines[0].split(b" ", 2)[1].decode("ascii")
    headers = {}
    for line in lines[1:]:
        if b":" in line:
            name, value = line.split(b":", 1)
            headers[name.strip().lower()] = value.strip()
    return status, int(headers.get(b"content-length", b"0")), len(body)

mixed = exchange(
    b"POST /headers.db/has-chunks HTTP/1.1\r\n"
    b"Host: localhost\r\n"
    b"cOnTeNt-LeNgTh: 20\r\n\r\n" + b"x" * 20
)
prefixed = exchange(
    b"POST /headers.db/has-chunks HTTP/1.1\r\n"
    b"Host: localhost\r\n"
    b"X-Content-Length: 20\r\n\r\n"
)
duplicate = exchange(
    b"POST /headers.db/has-chunks HTTP/1.1\r\n"
    b"Host: localhost\r\n"
    b"Content-Length: 0\r\n"
    b"content-length: 0\r\n\r\n"
)
malformed = exchange(
    b"POST /headers.db/has-chunks HTTP/1.1\r\n"
    b"Host: localhost\r\n"
    b"Content-Length: 1x\r\n\r\n"
)
oversized = exchange(
    b"POST /headers.db/has-chunks HTTP/1.1\r\n"
    b"Host: localhost\r\n"
    b"Content-Length: 999999999999999999999999\r\n\r\n"
)
chunked = exchange(
    b"POST /headers.db/has-chunks HTTP/1.1\r\n"
    b"Host: localhost\r\n"
    b"Transfer-Encoding: chunked\r\n\r\n"
)
misnamed_body = b"\0" * 20 + (5).to_bytes(4, "little") + b"hello"
misnamed = exchange(
    b"POST /headers.db/chunks HTTP/1.1\r\n"
    b"Host: localhost\r\n"
    b"Content-Length: " + str(len(misnamed_body)).encode("ascii") + b"\r\n\r\n"
    + misnamed_body
)
long_method = exchange(
    b"POST" + b"X" * 12 + b" /headers.db/has-chunks HTTP/1.1\r\n"
    b"Host: localhost\r\n"
    b"Content-Length: 0\r\n\r\n"
)
long_path = exchange(
    b"POST /headers.db/" + b"x" * 500 + b" HTTP/1.1\r\n"
    b"Host: localhost\r\n"
    b"Content-Length: 0\r\n\r\n"
)
long_auth = exchange(
    b"POST /headers.db/has-chunks HTTP/1.1\r\n"
    b"Host: localhost\r\n"
    b"Authorization: Bearer " + b"a" * 1024 + b"\r\n"
    b"Content-Length: 0\r\n\r\n"
)

print(f"mixed={mixed[0]}|{mixed[1]}|{mixed[2]}")
print(f"prefixed={prefixed[0]}|{prefixed[1]}|{prefixed[2]}")
print(f"duplicate={duplicate[0]}")
print(f"malformed={malformed[0]}")
print(f"oversized={oversized[0]}")
print(f"chunked={chunked[0]}")
print(f"misnamed={misnamed[0]}")
print(f"long_method={long_method[0]}")
print(f"long_path={long_path[0]}")
print(f"long_auth={long_auth[0]}")
PY
)
check "header names are case-insensitive and exact" \
"mixed=200|1|1
prefixed=200|0|0
duplicate=400
malformed=400
oversized=413
chunked=400
misnamed=400
long_method=400
long_path=400
long_auth=400" "$result"

echo "--- 0a. overlong db path is rejected instead of truncated ---"
LONG_DIR="$TMP/srv"
for i in $(seq 1 14); do
  LONG_DIR="$LONG_DIR/$(printf 'd%02d_' "$i")aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
done
mkdir -p "$LONG_DIR"
"$REMOTESRV" -p 0 --bind 127.0.0.1 "$LONG_DIR" >"$TMP/longsrv.log" 2>&1 &
LONG_SRV_PID=$!
LONG_SRV_PORT=""
for _ in $(seq 1 50); do
  LONG_SRV_PORT="$(sed -n 's#.*://127.0.0.1:\([0-9][0-9]*\).*#\1#p' "$TMP/longsrv.log" | head -1)"
  [ -n "$LONG_SRV_PORT" ] && break
  sleep 0.1
done
if [ -z "$LONG_SRV_PORT" ]; then
  echo "FAIL: long-dir server did not start"; cat "$TMP/longsrv.log"; fail=$((fail+1))
else
  result=$(python3 - "$LONG_SRV_PORT" "$LONG_DIR" <<'PY'
import os
import socket
import sys

port = int(sys.argv[1])
long_dir = sys.argv[2]

def status_of(path):
    req = (
        f"POST /{path}/has-chunks HTTP/1.1\r\n"
        f"Host: localhost\r\n"
        f"Content-Length: 0\r\n\r\n"
    ).encode("ascii")
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(req)
        sock.shutdown(socket.SHUT_WR)
        resp = b""
        while True:
            try:
                chunk = sock.recv(4096)
            except ConnectionResetError:
                break
            if not chunk:
                break
            resp += chunk
    return resp.split(b"\r\n", 1)[0].split(b" ", 2)[1].decode("ascii")

prefix_len = 1023 - len(long_dir) - 1
assert 10 < prefix_len < 240, f"unexpected prefix_len={prefix_len}"
short_db = "a" * (prefix_len - 3) + ".db"
overlong_db = short_db + "extra"
exact_limit_db = short_db + "x"
print(f"short={status_of(short_db)}")
print(f"exact_1024={status_of(exact_limit_db)}")
print(f"overlong={status_of(overlong_db)}")
PY
  )
  check "overlong db path rejected with 400" \
"short=200
exact_1024=400
overlong=400" "$result"
fi
stop_process "$LONG_SRV_PID" 2>/dev/null || true
wait "$LONG_SRV_PID" 2>/dev/null || true

echo "--- 0b. unknown methods and endpoints do not create database files ---"
result=$(python3 - "$SRV_PORT" "$TMP/srv" <<'PY'
import os
import socket
import sys

port = int(sys.argv[1])
srv_dir = sys.argv[2]

def status_of(request):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(request)
        sock.shutdown(socket.SHUT_WR)
        response = b""
        while True:
            try:
                chunk = sock.recv(4096)
            except ConnectionResetError:
                break
            if not chunk:
                break
            response += chunk
    line = response.split(b"\r\n", 1)[0]
    return line.split(b" ", 2)[1].decode("ascii")

cases = [
    ("post_bogus", "POST", "unknown-post.db", "bogus"),
    ("put_bogus", "PUT", "unknown-put.db", "bogus"),
    ("put_chunks", "PUT", "unknown-put-chunks.db", "chunks"),
    ("delete_unknown", "DELETE", "unknown-delete.db", "unknown"),
    ("patch_refs", "PATCH", "unknown-patch.db", "refs"),
    ("get_bogus", "GET", "unknown-get.db", "bogus"),
]
for label, method, db, ep in cases:
    req = (
        f"{method} /{db}/{ep} HTTP/1.1\r\n"
        f"Host: localhost\r\n"
        f"Content-Length: 0\r\n\r\n"
    ).encode("ascii")
    st1 = status_of(req)
    st2 = status_of(req)
    exists = int(
        os.path.exists(os.path.join(srv_dir, db))
        or os.path.exists(os.path.join(srv_dir, f".{db}-lock"))
    )
    print(f"{label}={st1}|{st2}|{exists}")
PY
)
check "unknown methods and endpoints return 4xx without creating db files" \
"post_bogus=404|404|0
put_bogus=404|404|0
put_chunks=404|404|0
delete_unknown=400|400|0
patch_refs=400|400|0
get_bogus=404|404|0" "$result"

echo "--- 0b2. trailing-dot and Windows reserved device DB names are rejected (#6154) ---"
result=$(python3 - "$SRV_PORT" "$TMP/srv" <<'PY'
import os
import socket
import sys

port = int(sys.argv[1])
srv_dir = sys.argv[2]

def status_of(request):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(request)
        sock.shutdown(socket.SHUT_WR)
        response = b""
        while True:
            try:
                chunk = sock.recv(4096)
            except ConnectionResetError:
                break
            if not chunk:
                break
            response += chunk
    line = response.split(b"\r\n", 1)[0]
    return line.split(b" ", 2)[1].decode("ascii")

names = [
    "prod.db.",
    "a.",
    "CON",
    "con.db",
    "PRN.db",
    "AUX",
    "NUL",
    "nul.db",
    "COM1",
    "com9.db",
    "LPT1.db",
    "LPT9",
]
bad = []
for db in names:
    req = (
        f"POST /{db}/chunks HTTP/1.1\r\n"
        f"Host: localhost\r\n"
        f"Content-Length: 0\r\n\r\n"
    ).encode("ascii")
    st = status_of(req)
    if st != "404":
        bad.append(f"{db}:{st}")
print("ok" if not bad else ",".join(bad))
PY
)
check "trailing-dot and Windows device DB names return 404" "ok" "$result"

echo "--- 0c. request line and chunk hash validation ---"
reqline_hash=$("$DOLTLITE" "$TMP/srv/reqline.db" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); SELECT dolt_commit('-Am','init');")
result=$(python3 - "$SRV_PORT" "$reqline_hash" <<'PY'
import socket
import sys

port = int(sys.argv[1])
chunk_hash = sys.argv[2].strip()
assert len(chunk_hash) == 40, f"unexpected hash len: {chunk_hash!r}"

def exchange(request):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(request)
        sock.shutdown(socket.SHUT_WR)
        response = b""
        while True:
            try:
                chunk = sock.recv(4096)
            except ConnectionResetError:
                break
            if not chunk:
                break
            response += chunk
    head, _, body = response.partition(b"\r\n\r\n")
    status = head.split(b"\r\n", 1)[0].split(b" ", 2)[1].decode("ascii")
    return status, len(body)

cases = [
    ("missing_version",
     f"GET /reqline.db/chunk/{chunk_hash}\r\nHost: localhost\r\n\r\n"),
    ("invalid_version",
     "GET /reqline.db/refs HTTP/9.9\r\nHost: localhost\r\n\r\n"),
    ("extra_spaces",
     "GET /reqline.db/refs extra HTTP/1.1\r\nHost: localhost\r\n\r\n"),
    ("trailing_hash",
     f"GET /reqline.db/chunk/{chunk_hash}extra HTTP/1.1\r\nHost: localhost\r\n\r\n"),
    ("valid_chunk",
     f"GET /reqline.db/chunk/{chunk_hash} HTTP/1.1\r\nHost: localhost\r\n\r\n"),
    ("valid_http10",
     f"GET /reqline.db/chunk/{chunk_hash} HTTP/1.0\r\nHost: localhost\r\n\r\n"),
]
for label, req in cases:
    st, nbody = exchange(req.encode("ascii"))
    if label.startswith("valid_"):
        print(f"{label}={st}|{int(nbody > 0)}")
    else:
        print(f"{label}={st}")
PY
)
check "malformed request lines and trailing chunk hash bytes rejected with 400" \
"missing_version=400
invalid_version=400
extra_spaces=400
trailing_hash=400
valid_chunk=200|1
valid_http10=200|1" "$result"

echo "--- 0d. POST /<db>/commit checks existence, no-ops when clean, and preserves local writes (#6167) ---"
result=$(python3 - "$SRV_PORT" "$TMP/srv" "$DOLTLITE" "$reqline_hash" <<'PY'
import os
import socket
import subprocess
import sys

port = int(sys.argv[1])
srv_dir = sys.argv[2]
doltlite = sys.argv[3]
chunk_hex = sys.argv[4].strip()

def exchange(method, path, body=b""):
    req = (
        f"{method} {path} HTTP/1.1\r\n"
        f"Host: localhost\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii") + body
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(req)
        resp = b""
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            resp += chunk
    head, _, rbody = resp.partition(b"\r\n\r\n")
    status = head.split(b"\r\n", 1)[0].split(b" ", 2)[1].decode("ascii")
    return status, rbody

# 1. Missing DB: POST /commit must return 404 and create neither db nor lock.
st_missing, _ = exchange("POST", "/commit-missing.db/commit")
missing_created = int(
    os.path.exists(os.path.join(srv_dir, "commit-missing.db"))
    or os.path.exists(os.path.join(srv_dir, ".commit-missing.db-lock"))
)
st_missing_refs, _ = exchange("GET", "/commit-missing.db/refs")

# 2. Chunks-only DB (no refs yet): POST /commit is a 200 OK no-op and must not
#    write an empty refs blob chunk.
st_ch, chunk_bytes = exchange("GET", f"/reqline.db/chunk/{chunk_hex}")
assert st_ch == "200" and len(chunk_bytes) > 0
chunk_rec = bytes.fromhex(chunk_hex) + len(chunk_bytes).to_bytes(4, "little") + chunk_bytes
st_put_ch, _ = exchange("POST", "/chunks-only.db/chunks", chunk_rec)
st_refs_before, _ = exchange("GET", "/chunks-only.db/refs")
size_before = os.path.getsize(os.path.join(srv_dir, "chunks-only.db"))
st_commit_clean, _ = exchange("POST", "/chunks-only.db/commit")
st_refs_after, _ = exchange("GET", "/chunks-only.db/refs")
size_after = os.path.getsize(os.path.join(srv_dir, "chunks-only.db"))

# 3. Existing DB updated externally by a local writer: POST /commit must not
#    serialize stale cached refs over the local commit.
st_root_before, root_before = exchange("GET", "/reqline.db/root")
assert st_root_before == "200" and len(root_before) == 20
local_commit = subprocess.check_output(
    [doltlite, os.path.join(srv_dir, "reqline.db"),
     "INSERT INTO t VALUES(2); SELECT dolt_commit('-Am','external local');"],
    stderr=subprocess.STDOUT,
).decode("utf-8").strip().splitlines()[-1].strip()
st_commit_existing, _ = exchange("POST", "/reqline.db/commit")
st_root_after, root_after = exchange("GET", "/reqline.db/root")
assert st_root_after == "200" and len(root_after) == 20
integrity = subprocess.check_output(
    [doltlite, os.path.join(srv_dir, "reqline.db"), "PRAGMA integrity_check;"],
    stderr=subprocess.STDOUT,
).decode("utf-8").strip()

print(f"missing={st_missing}|{missing_created}|{st_missing_refs}")
print(f"chunks_only={st_put_ch}|{st_refs_before}|{st_commit_clean}|{st_refs_after}|{int(size_after == size_before)}")
print(f"local_preserved={st_commit_existing}|{int(root_after.hex() == local_commit)}|{int(root_after != root_before)}|{integrity}")
PY
)
check "POST /commit rejects missing DB, no-ops when clean, and preserves local writes" \
"missing=404|0|404
chunks_only=200|404|200|404|1
local_preserved=200|1|1|ok" "$result"

echo "--- 0e. get-chunks/get-chunk response memory budget and zero double-buffering (#6153) ---"
mkdir -p "$TMP/budget_srv"
budget_hash=$("$DOLTLITE" "$TMP/budget_srv/budget.db" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB); INSERT INTO t VALUES(1, randomblob(32768)); SELECT dolt_commit('-Am','budget');")
DOLTLITE_REMOTESRV_RESP_BUFFER_MAX=10485760 \
  "$REMOTESRV" --timeout-ms 15000 -p 0 --bind 127.0.0.1 "$TMP/budget_srv" >"$TMP/budget_srv.log" 2>&1 &
BUDGET_SRV_PID=$!
BUDGET_PORT=""
for _ in $(seq 1 50); do
  BUDGET_PORT="$(sed -n 's#.*://127.0.0.1:\([0-9][0-9]*\).*#\1#p' "$TMP/budget_srv.log" | head -1)"
  [ -n "$BUDGET_PORT" ] && break
  sleep 0.1
done
if [ -z "$BUDGET_PORT" ]; then
  echo "FAIL: budget server did not start"; cat "$TMP/budget_srv.log"; fail=$((fail+1))
else
  result=$(python3 - "$BUDGET_PORT" "$budget_hash" <<'PY'
import json
import socket
import sys
import threading
import time

port = int(sys.argv[1])
commit_hex = sys.argv[2].strip()

def exchange(method, path, body=b"", timeout=15):
    req = (
        f"{method} {path} HTTP/1.1\r\n"
        f"Host: localhost\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii") + body
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall(req)
        resp = b""
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            resp += chunk
    head, sep, rbody = resp.partition(b"\r\n\r\n")
    assert sep, resp[:80]
    status = head.split(b"\r\n", 1)[0].split(b" ", 2)[1].decode("ascii")
    return status, rbody

root_bytes = bytes.fromhex(commit_hex)
st_one, one_body = exchange("POST", "/budget.db/get-chunks", root_bytes)
assert st_one == "200" and len(one_body) >= 4
unit = len(one_body)
# Build a ~6 MiB response (> half of 10 MiB budget, proving no double copy)
# and an ~11 MiB response (> 10 MiB budget, triggering 503).
rep_6m = (6 * 1024 * 1024 + unit - 1) // unit
rep_11m = (11 * 1024 * 1024 + unit - 1) // unit
payload_6m = root_bytes * rep_6m
payload_11m = root_bytes * rep_11m
expected_6m = rep_6m * unit

# 1. Single 6 MiB response fits within 10 MiB budget (double-buffering needs 12 MiB).
st_6m, body_6m = exchange("POST", "/budget.db/get-chunks", payload_6m)
assert st_6m == "200" and len(body_6m) == expected_6m, (st_6m, len(body_6m), expected_6m)

# 2. Single 11 MiB response exceeds 10 MiB budget -> 503, no reservation leak.
st_11m, body_11m = exchange("POST", "/budget.db/get-chunks", payload_11m)
err_11m = json.loads(body_11m.decode("utf-8"))
st_after_err, body_after_err = exchange("POST", "/budget.db/get-chunks", payload_6m)
assert st_after_err == "200" and len(body_after_err) == expected_6m

# 3. Hold one 6 MiB response open in a slow reader; a concurrent 6 MiB response
#    must hit the shared 10 MiB budget (503), while GET /root still returns 200.
ready = threading.Event()
release = threading.Event()
holder_err = []

def holder():
    try:
        sock = socket.create_connection(("127.0.0.1", port), timeout=10)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        req = (
            f"POST /budget.db/get-chunks HTTP/1.1\r\n"
            f"Host: localhost\r\n"
            f"Content-Length: {len(payload_6m)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("ascii") + payload_6m
        sock.sendall(req)
        sock.settimeout(10)
        hdr = b""
        while b"\r\n\r\n" not in hdr:
            ch = sock.recv(1)
            if not ch:
                raise AssertionError("holder eof before headers")
            hdr += ch
        if not hdr.startswith(b"HTTP/1.1 200 "):
            holder_err.append(f"holder status {hdr!r}")
        ready.set()
        release.wait(timeout=15)
        sock.close()
    except Exception as exc:
        holder_err.append(repr(exc))
        ready.set()

t = threading.Thread(target=holder)
t.start()
assert ready.wait(timeout=10), "holder never got headers"
assert not holder_err, holder_err

st_conc, body_conc = exchange("POST", "/budget.db/get-chunks", payload_6m)
st_root, body_root = exchange("GET", "/budget.db/root")
release.set()
t.join(timeout=10)

# Wait briefly for worker to notice peer close and release reservation.
st_recover = "0"
for _ in range(30):
    st_recover, body_rec = exchange("POST", "/budget.db/get-chunks", payload_6m)
    if st_recover == "200" and len(body_rec) == expected_6m:
        break
    time.sleep(0.1)

print(f"single_6m={st_6m}")
print(f"over_11m={st_11m}|{err_11m.get('code')}")
print(f"after_over={st_after_err}")
print(f"concurrent_over={st_conc}|root_ok={st_root}|{len(body_root)}")
print(f"recovered={st_recover}")
PY
  )
  check "shared response memory budget prevents double-buffering and leaks" \
"single_6m=200
over_11m=503|busy
after_over=200
concurrent_over=503|root_ok=200|20
recovered=200" "$result"
fi
stop_process "$BUDGET_SRV_PID" 2>/dev/null || true
wait "$BUDGET_SRV_PID" 2>/dev/null || true

# Also verify GET /<db>/chunk/<hash> enforces the response memory budget cleanly.
DOLTLITE_REMOTESRV_RESP_BUFFER_MAX=64 \
  "$REMOTESRV" --timeout-ms 5000 -p 0 --bind 127.0.0.1 "$TMP/budget_srv" >"$TMP/budget_small.log" 2>&1 &
BUDGET_SMALL_PID=$!
BUDGET_SMALL_PORT=""
for _ in $(seq 1 50); do
  BUDGET_SMALL_PORT="$(sed -n 's#.*://127.0.0.1:\([0-9][0-9]*\).*#\1#p' "$TMP/budget_small.log" | head -1)"
  [ -n "$BUDGET_SMALL_PORT" ] && break
  sleep 0.1
done
if [ -z "$BUDGET_SMALL_PORT" ]; then
  echo "FAIL: small-budget server did not start"; cat "$TMP/budget_small.log"; fail=$((fail+1))
else
  result=$(python3 - "$BUDGET_SMALL_PORT" "$budget_hash" <<'PY'
import socket
import sys

port = int(sys.argv[1])
commit_hex = sys.argv[2].strip()

def status_of(path):
    req = f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode("ascii")
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.sendall(req)
        resp = b""
        while True:
            ch = sock.recv(4096)
            if not ch:
                break
            resp += ch
    return resp.split(b"\r\n", 1)[0].split(b" ", 2)[1].decode("ascii")

print(f"chunk_over={status_of(f'/budget.db/chunk/{commit_hex}')}")
print(f"root_small={status_of('/budget.db/root')}")
PY
  )
  check "GET /chunk/<hash> enforces global response memory budget" \
"chunk_over=503
root_small=200" "$result"
fi
stop_process "$BUDGET_SMALL_PID" 2>/dev/null || true
wait "$BUDGET_SMALL_PID" 2>/dev/null || true

cat >"$TMP/proxy.py" <<'PY'
import re
import socket
import socketserver
import sys

upstream_port = int(sys.argv[1])
violations_path = sys.argv[2]
counts_path = sys.argv[3]
response_mode_path = sys.argv[4]

GET_RE = re.compile(r"^/[A-Za-z0-9._-]+\.db/(root|refs|chunk/[0-9a-fA-F]+)$")
POST_RE = re.compile(r"^/[A-Za-z0-9._-]+\.db/(has-chunks|get-chunks|chunks|commit|refs)$")
PUT_RE = re.compile(r"^/[A-Za-z0-9._-]+\.db/(refs-if|refs)$")

def violate(msg):
    with open(violations_path, "a") as f:
        f.write(msg + "\n")

def count(method, path):
    ep = path.rsplit("/", 1)[-1] if "/chunk/" not in path else "chunk"
    with open(counts_path, "a") as f:
        f.write(f"{method} {ep}\n")

def response_mode():
    try:
        with open(response_mode_path, "r") as f:
            return f.read().strip()
    except OSError:
        return ""

class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = self.request.recv(4096)
            if not chunk:
                return
            data += chunk
            if len(data) > 1 << 20:
                violate("oversized request head")
                return
        head, rest = data.split(b"\r\n\r\n", 1)
        lines = head.decode("iso-8859-1").split("\r\n")
        parts = lines[0].split(" ")
        if len(parts) < 3 or not parts[2].startswith("HTTP/1."):
            violate(f"malformed request line: {lines[0]!r}")
            return
        method, path = parts[0], parts[1]
        headers = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        if method == "GET":
            if not GET_RE.match(path):
                violate(f"unknown GET path: {path}")
        elif method in ("POST", "PUT"):
            body_re = POST_RE if method == "POST" else PUT_RE
            if not body_re.match(path):
                violate(f"unknown {method} path: {path}")
            if "content-length" not in headers:
                violate(f"{method} without Content-Length: {path}")
                self.request.sendall(
                    b"HTTP/1.1 411 Length Required\r\n"
                    b"Content-Length: 0\r\nConnection: close\r\n\r\n")
                return
        else:
            violate(f"unexpected method: {method} {path}")
        if "host" not in headers:
            violate(f"missing Host header: {method} {path}")

        nbody = int(headers.get("content-length", "0"))
        body = rest
        while len(body) < nbody:
            chunk = self.request.recv(min(65536, nbody - len(body)))
            if not chunk:
                violate(f"body shorter than Content-Length: {method} {path}")
                return
            body += chunk
        if len(body) > nbody:
            violate(f"body longer than Content-Length: {method} {path}")

        count(method, path)
        mode = response_mode()
        if method == "POST" and path.endswith("/has-chunks") and mode:
            nhash = nbody // 20
            if mode == "short":
                response = b"\x00" * max(0, nhash - 1)
            elif mode == "long":
                response = b"\x00" * (nhash + 1)
            elif mode == "invalid":
                response = b"\x02" * nhash
            else:
                response = b"\x00" * nhash
            self.request.sendall(
                b"HTTP/1.1 200 OK\r\nContent-Length: "
                + str(len(response)).encode("ascii")
                + b"\r\nConnection: close\r\n\r\n"
                + response
            )
            return
        try:
            with socket.create_connection(("127.0.0.1", upstream_port), timeout=10) as s:
                s.sendall(head + b"\r\n\r\n" + body)
                s.shutdown(socket.SHUT_WR)
                status_checked = False
                while True:
                    chunk = s.recv(65536)
                    if not chunk:
                        break
                    if not status_checked:
                        status_checked = True
                        st = chunk.split(b" ", 2)
                        if len(st) > 1 and st[1][:1] == b"5":
                            violate(f"5xx response: {method} {path} -> {st[1].decode()}")
                    self.request.sendall(chunk)
        except OSError:
            # upstream down: surface a refusal so the client errors cleanly
            try:
                self.request.sendall(
                    b"HTTP/1.1 502 Bad Gateway\r\n"
                    b"Content-Length: 0\r\nConnection: close\r\n\r\n")
            except OSError:
                pass

class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

with Server(("127.0.0.1", 0), Handler) as srv:
    print(srv.server_address[1], flush=True)
    srv.serve_forever()
PY

: >"$TMP/violations.log"
: >"$TMP/counts.log"
: >"$TMP/response-mode"
python3 "$TMP/proxy.py" "$SRV_PORT" "$TMP/violations.log" "$TMP/counts.log" "$TMP/response-mode" >"$TMP/proxy.log" 2>"$TMP/proxy.err" &
PROXY_PID=$!
PROXY_PORT=""
for _ in $(seq 1 50); do
  PROXY_PORT="$(head -1 "$TMP/proxy.log" 2>/dev/null || true)"
  [ -n "$PROXY_PORT" ] && break
  sleep 0.1
done
if [ -z "$PROXY_PORT" ]; then
  echo "FAIL: proxy did not start"; cat "$TMP/proxy.err" 2>/dev/null || true; exit 1
fi

URL="http://127.0.0.1:$PROXY_PORT/repo.db"
DB="$DOLTLITE"
A="$TMP/a.db"
B="$TMP/b.db"

echo "--- 1. initial push over http (schema + index + FK + 2MB blob) ---"
"$DB" "$A" <<SQL >/dev/null
CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT, age INTEGER);
INSERT INTO users VALUES(1,'alice',30),(2,'bob',25),(3,'charlie',35);
CREATE INDEX users_age ON users(age);
CREATE TABLE scores(uid INTEGER, score REAL, FOREIGN KEY(uid) REFERENCES users(id));
INSERT INTO scores VALUES(1,95.5),(2,87.3),(3,91.0);
CREATE TABLE blobs(id INTEGER PRIMARY KEY, data BLOB);
INSERT INTO blobs VALUES(1, randomblob(2097152));
SELECT dolt_add('-A');
SELECT dolt_commit('-m','initial');
SELECT dolt_remote('add','origin','$URL');
SQL
result=$("$DB" "$A" "SELECT dolt_push('origin','main');" 2>&1)
check "initial push returns 0" "0" "$result"

batch_root=$("$DB" "$A" "SELECT dolt_hashof('HEAD');")
batch_parent=$("$DB" "$A" "SELECT dolt_hashof('HEAD~1');")
result=$(python3 - "$PROXY_PORT" "$batch_root" "$batch_parent" <<'PY'
import http.client
import struct
import sys

port = int(sys.argv[1])
root, parent = (bytes.fromhex(h) for h in sys.argv[2:])

def request(method, path, body=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    conn.request(method, "/repo.db/" + path, body=body)
    response = conn.getresponse()
    assert response.status == 200, response.status
    data = response.read()
    conn.close()
    return data

expected = {h: request("GET", "chunk/" + h.hex()) for h in (root, parent)}
missing = bytes(20)
hashes = [root, parent] * 130 + [missing, root, parent]
data = request("POST", "get-chunks", b"".join(hashes))
offset = 0
for h in hashes:
    size, = struct.unpack_from(">I", data, offset)
    offset += 4
    if h == missing:
        assert size == 0xffffffff
    else:
        assert size == len(expected[h])
        assert data[offset:offset + size] == expected[h]
        offset += size
assert offset == len(data)
print("ok")
PY
)
check "batch replies preserve order, duplicates and missing slots" "ok" "$result"

echo "--- 1b. lazy clone faults chunks over http after reopen ---"
LAZY="$TMP/lazy.db"
LAZY_URI="file:$LAZY?lazy_origin=1"
before_chunk_posts=$(grep -ac "^POST chunks$" "$TMP/counts.log")
before_chunk_fetches=$(grep -Eac "^(GET chunk|POST get-chunks)$" "$TMP/counts.log")
result=$("$DB" "$LAZY" "SELECT dolt_clone('--lazy','$URL');" 2>&1)
after_clone_chunk_posts=$(grep -ac "^POST chunks$" "$TMP/counts.log")
after_clone_chunk_fetches=$(grep -Eac "^(GET chunk|POST get-chunks)$" "$TMP/counts.log")
check "lazy clone returns 0" "0" "$result"
check "lazy clone posts no chunk payloads" "$before_chunk_posts" "$after_clone_chunk_posts"
check "lazy clone fetches refs without chunk data" "$before_chunk_fetches" "$after_clone_chunk_fetches"

result=$("$DB" "$LAZY_URI" "SELECT count(*)||'|'||sum(age) FROM users; SELECT sum(length(data)) FROM blobs;" 2>&1)
after_reopen_chunk_fetches=$(grep -Eac "^(GET chunk|POST get-chunks)$" "$TMP/counts.log")
check "reopened lazy clone reads origin-backed rows" "3|90
2097152" "$result"
if [ "$after_reopen_chunk_fetches" -gt "$after_clone_chunk_fetches" ]; then
  echo "  PASS: reopened lazy clone fetched chunks on demand"; pass=$((pass+1))
else
  echo "  FAIL: reopened lazy clone did not fetch chunks on demand"
  fail=$((fail+1))
fi

LAZY_REV="$TMP/lazy_rev.db"
result=$("$DB" "$LAZY_REV" "SELECT dolt_clone('--lazy','$URL');" 2>&1)
check "revision lazy clone returns 0" "0" "$result"
result=$("$DB" "file:$LAZY_REV@$batch_root?lazy_origin=1" "SELECT IFNULL(active_branch(),'NULL'); SELECT count(*) FROM users;" 2>&1)
check "lazy clone opens an unfetched hash over http" "NULL
3" "$result"
result=$("$DB" "file:$LAZY_REV@main~1?lazy_origin=1" "SELECT IFNULL(active_branch(),'NULL'); SELECT count(*) FROM sqlite_master;" 2>&1)
check "lazy clone opens an ancestor over http" "NULL
0" "$result"

echo "--- 2. clone over http, full parity ---"
result=$("$DB" "$B" "SELECT dolt_clone('$URL');" 2>&1)
check "clone returns 0" "0" "$result"
src_state=$("$DB" "$A" "SELECT count(*)||'|'||sum(age) FROM users; SELECT round(sum(score),1) FROM scores; SELECT sum(length(data)) FROM blobs; SELECT count(*) FROM dolt_log; SELECT commit_hash FROM dolt_log LIMIT 1;")
cln_state=$("$DB" "$B" "SELECT count(*)||'|'||sum(age) FROM users; SELECT round(sum(score),1) FROM scores; SELECT sum(length(data)) FROM blobs; SELECT count(*) FROM dolt_log; SELECT commit_hash FROM dolt_log LIMIT 1;")
check "clone content and history match source" "$src_state" "$cln_state"
result=$("$DB" "$B" "SELECT count(*) FROM users WHERE age>26;")
check "clone index query works" "2" "$result"

echo "--- 2b. tag push and fetch over http ---"
result=$("$DB" "$A" \
  "SELECT dolt_tag('http-v1','-m','http release'); SELECT dolt_push('origin','http-v1');" 2>&1 | tail -1)
check "tag push over http returns 0" "0" "$result"
result=$("$DB" "$B" \
  "SELECT dolt_fetch('origin','main'); SELECT tag_name || '|' || message FROM dolt_tags WHERE tag_name='http-v1';" 2>&1)
check "fetch over http installs the remote tag" $'0\nhttp-v1|http release' "$result"

echo "--- 2c. tag delete over http ---"
result=$("$DB" "$A" \
  "SELECT dolt_tag('http-v2','-m','to delete'); SELECT dolt_push('origin','http-v2'); SELECT dolt_push('origin',':refs/tags/http-v2');" 2>&1 | tail -1)
check "tag delete over http returns 0" "0" "$result"
"$DB" "$TMP/tag_delete_clone.db" "SELECT dolt_clone('$URL');" >/dev/null 2>&1
result=$("$DB" "$TMP/tag_delete_clone.db" \
  "SELECT (SELECT count(*) FROM dolt_tags WHERE tag_name='http-v2') || '|' || (SELECT count(*) FROM dolt_tags WHERE tag_name='http-v1');" 2>&1)
check "tag delete over http removes only that tag" "0|1" "$result"
result=$("$DB" "$A" "SELECT dolt_push('origin',':refs/tags/http-v2');" 2>&1)
check_match "deleting a missing tag over http fails" "tag not found" "$result"

echo "--- 3. malformed has-chunks responses stop push before refs update ---"
"$DB" "$A" "INSERT INTO users VALUES(99,'protocol',99); SELECT dolt_commit('-am','protocol response');" >/dev/null
for mode in short long invalid; do
  before=$(grep -ac "PUT refs-if" "$TMP/counts.log")
  printf '%s\n' "$mode" >"$TMP/response-mode"
  result=$("$DB" "$A" "SELECT dolt_push('origin','main');" 2>&1)
  after=$(grep -ac "PUT refs-if" "$TMP/counts.log")
  check_match "$mode has-chunks response is rejected" "ERROR|Error|error|protocol" "$result"
  check "$mode has-chunks response stops before refs update" "$before" "$after"
done
: >"$TMP/response-mode"
result=$("$DB" "$A" "SELECT dolt_push('origin','main');" 2>&1)
check "push succeeds after valid has-chunks response" "0" "$result"
result=$("$DB" "$TMP/response-clone.db" "SELECT dolt_clone('$URL'); SELECT count(*) FROM users WHERE id=99;" 2>&1)
check "successful retry publishes complete graph" "0
1" "$result"

echo "--- 4. incremental push, fast-forward pull ---"
result=$("$DB" "$A" "UPDATE users SET age=31 WHERE id=1; SELECT dolt_commit('-am','bday');
CREATE TABLE extra(k TEXT PRIMARY KEY, v TEXT); INSERT INTO extra VALUES('x','y');
SELECT dolt_add('-A'); SELECT dolt_commit('-m','extra table'); SELECT dolt_push('origin','main');" 2>&1 | tail -1)
check "incremental push returns 0" "0" "$result"
result=$("$DB" "$B" "SELECT dolt_pull('origin','main');" 2>&1 | tail -1)
check_match "pull succeeds" "^0$|fast" "$result"
a_head=$("$DB" "$A" "SELECT commit_hash FROM dolt_log LIMIT 1;")
b_head=$("$DB" "$B" "SELECT commit_hash FROM dolt_log LIMIT 1; SELECT v FROM extra WHERE k='x'; SELECT age FROM users WHERE id=1;")
check "pull converges to source head with new data" "$a_head
y
31" "$b_head"

echo "--- 5. no-op push uploads no chunks ---"
before=$(grep -ac "POST chunks" "$TMP/counts.log")
size_before=$(wc -c < "$TMP/srv/repo.db" | tr -d ' ')
result=$("$DB" "$A" "SELECT dolt_push('origin','main');" 2>&1)
after=$(grep -ac "POST chunks" "$TMP/counts.log")
size_after=$(wc -c < "$TMP/srv/repo.db" | tr -d ' ')
check "no-op push returns 0" "0" "$result"
check "no-op push posts no chunk payloads" "$before" "$after"
check "no-op push does not grow server store" "$size_before" "$size_after"

echo "--- 6. branch push + fetch + checkout ---"
result=$("$DB" "$A" "SELECT dolt_checkout('-b','feature'); INSERT INTO users VALUES(4,'dave',40); SELECT dolt_commit('-am','dave'); SELECT dolt_push('origin','feature'); SELECT dolt_checkout('main');" 2>&1 | grep -c "^0$")
check "feature branch push steps all return 0" "3" "$result"
result=$("$DB" "$B" "SELECT dolt_fetch('origin','feature'); SELECT dolt_checkout('-b','feature_local','origin/feature'); SELECT count(*) FROM users; SELECT dolt_checkout('main');" 2>&1)
check "fetch + tracking checkout of pushed branch sees its rows" "0
0
5
0" "$result"

echo "--- 7. divergent histories: pull merges ---"
result=$("$DB" "$A" "INSERT INTO users VALUES(5,'erin',22); SELECT dolt_commit('-am','erin'); SELECT dolt_push('origin','main');" 2>&1 | tail -1)
check "A-side divergent push returns 0" "0" "$result"
"$DB" "$B" "INSERT INTO users VALUES(6,'frank',50); SELECT dolt_commit('-am','frank');" >/dev/null 2>&1
result=$("$DB" "$B" "SELECT dolt_pull('origin','main');" 2>&1 | tail -1)
check_match "divergent pull merges" "^0$|merge" "$result"
result=$("$DB" "$B" "SELECT count(*) FROM users WHERE id IN (5,6);")
check "merge kept both sides' rows" "2" "$result"
result=$("$DB" "$B" "SELECT dolt_push('origin','main');" 2>&1)
check "merged push returns 0" "0" "$result"
result=$("$DB" "$A" "SELECT dolt_pull('origin','main'); SELECT count(*) FROM users WHERE id IN (5,6);" 2>&1 | tail -1)
check "both clients converge" "2" "$result"

echo "--- 8. stale push rejected until pull ---"
result=$("$DB" "$A" "UPDATE users SET age=23 WHERE id=5; SELECT dolt_commit('-am','a-side'); SELECT dolt_push('origin','main');" 2>&1 | tail -1)
check "a-side push returns 0" "0" "$result"
"$DB" "$B" "UPDATE users SET name='francis' WHERE id=6; SELECT dolt_commit('-am','b-side');" >/dev/null 2>&1
result=$("$DB" "$B" "SELECT dolt_push('origin','main');" 2>&1)
check_match "stale push is rejected" "reject|fetch|behind|fast|stale|ERROR|Error" "$result"
result=$("$DB" "$B" "SELECT dolt_pull('origin','main'); SELECT dolt_push('origin','main');" 2>&1 | tail -1)
check "push succeeds after pull" "0" "$result"

echo "--- 9. second database on the same server ---"
"$DB" "$TMP/c.db" "CREATE TABLE t(a INTEGER PRIMARY KEY); INSERT INTO t VALUES(42); SELECT dolt_commit('-Am','c1'); SELECT dolt_remote('add','origin','http://127.0.0.1:$PROXY_PORT/second.db'); SELECT dolt_push('origin','main');" >/dev/null 2>&1
result=$("$DB" "$TMP/c2.db" "SELECT dolt_clone('http://127.0.0.1:$PROXY_PORT/second.db'); SELECT a FROM t;" 2>&1)
check "second db pushes and clones independently" "0
42" "$result"
origin_users=$("$DB" "$B" "SELECT count(*) FROM users;")
result=$("$DB" "$TMP/c3.db" "SELECT dolt_clone('$URL'); SELECT count(*) FROM users;" 2>&1)
check "first db unaffected by second" "0
$origin_users" "$result"

echo "--- 10. connection refused surfaces an error, local db intact ---"
DEAD_PORT=1
result=$("$DB" "$A" "SELECT dolt_remote('add','dead','http://127.0.0.1:$DEAD_PORT/x.db'); SELECT dolt_push('dead','main');" 2>&1)
check_match "push to dead endpoint errors" "ERROR|Error|error|failed|refused" "$result"
a_users=$("$DB" "$A" "SELECT count(*) FROM users;")
result=$("$DB" "$A" "SELECT count(*) FROM users; SELECT dolt_remote('remove','dead');")
check "local db intact after failed push" "$a_users
0" "$result"

echo "--- 11. server death mid-stream: error now, success after restart ---"
result=$("$DB" "$A" "SELECT dolt_pull('origin','main');" 2>&1 | tail -1)
check "A syncs with origin before the outage" "0" "$result"
stop_process "$SRV_PID" 2>/dev/null; wait "$SRV_PID" 2>/dev/null || true; SRV_PID=""
"$DB" "$A" "INSERT INTO blobs VALUES(2, randomblob(2097152)); SELECT dolt_commit('-am','blob2');" >/dev/null 2>&1
result=$("$DB" "$A" "SELECT dolt_push('origin','main');" 2>&1)
check_match "push with server down errors" "ERROR|Error|error|failed|refused" "$result"
restart_server_same_port
result=$("$DB" "$A" "SELECT dolt_push('origin','main');" 2>&1)
check "push succeeds after server restart" "0" "$result"
result=$("$DB" "$TMP/d.db" "SELECT dolt_clone('$URL'); SELECT sum(length(data)) FROM blobs;" 2>&1)
check "restarted server serves complete store" "0
4194304" "$result"

echo "--- 12. push rejects a server-side working set ---"
DIRTY_URL="http://127.0.0.1:$PROXY_PORT/dirty.db"
"$DB" "$TMP/dirty-src.db" "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); SELECT dolt_commit('-Am','initial'); SELECT dolt_remote('add','origin','$DIRTY_URL'); SELECT dolt_push('origin','main');" >/dev/null
"$DB" "$TMP/srv/dirty.db" "INSERT INTO t VALUES(99); CREATE TABLE staged_only(id INTEGER PRIMARY KEY); INSERT INTO staged_only VALUES(7); SELECT dolt_add('staged_only');" >/dev/null
dirty_head_before=$("$DB" "$TMP/srv/dirty.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
result=$("$DB" "$TMP/dirty-src.db" "SELECT dolt_push('origin','main');" 2>&1)
check_match "HTTP no-op push reports the target working set" \
  "remote branch has uncommitted changes" "$result"
result=$("$DB" "$TMP/dirty-src.db" \
  "SELECT dolt_push('origin','main','--force');" 2>&1)
check_match "HTTP no-op force push reports the target working set" \
  "remote branch has uncommitted changes" "$result"
"$DB" "$TMP/dirty-src.db" "INSERT INTO t VALUES(2); SELECT dolt_commit('-am','next');" >/dev/null
result=$("$DB" "$TMP/dirty-src.db" "SELECT dolt_push('origin','main');" 2>&1)
check_match "HTTP push reports the target working set" \
  "remote branch has uncommitted changes" "$result"
result=$("$DB" "$TMP/dirty-src.db" \
  "SELECT dolt_push('origin','main','--force');" 2>&1)
check_match "HTTP force push reports the target working set" \
  "remote branch has uncommitted changes" "$result"
dirty_head_after=$("$DB" "$TMP/srv/dirty.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
check "rejected HTTP push leaves remote head unchanged" \
  "$dirty_head_before" "$dirty_head_after"
result=$("$DB" "$TMP/srv/dirty.db" \
  "SELECT group_concat(id, ',') FROM (SELECT id FROM t ORDER BY id); SELECT id FROM staged_only; SELECT count(*) FROM dolt_status;")
check "rejected HTTP push preserves server-side changes" "1,99
7
2" "$result"

echo "--- 12b. unreachable HTTP remote reports the connect failure ---"
"$DB" "$TMP/unreach.db" "CREATE TABLE t(id INTEGER PRIMARY KEY); SELECT dolt_commit('-Am','c'); SELECT dolt_remote('add','gone','http://127.0.0.1:1/db');" >/dev/null 2>&1
for op in "dolt_pull('gone','main')" "dolt_fetch('gone')" "dolt_fetch('gone','main')"; do
  result=$("$DB" "$TMP/unreach.db" "SELECT $op;" 2>&1)
  check_match "unreachable remote: $op names the failure" "could not connect to remote" "$result"
done

echo "--- 12c. missing remote chunks name their hashes ---"
missing_hash=$("$DB" "$TMP/missing-source.db" "CREATE TABLE remote_t(id INTEGER PRIMARY KEY); INSERT INTO remote_t VALUES(1); SELECT dolt_commit('-Am','remote');")
"$DB" "$TMP/srv/missing-lazy.db" "SELECT dolt_clone('--lazy','file://$TMP/missing-source.db');" >/dev/null
missing_url="http://127.0.0.1:$PROXY_PORT/missing-lazy.db"
for operation in fetch-all fetch-branch fetch-glob pull-all pull-branch clone clone-branch; do
  target="$TMP/missing-$operation.db"
  case "$operation" in
    clone*) ;;
    *)
      "$DB" "$target" "CREATE TABLE local_t(id INTEGER PRIMARY KEY); INSERT INTO local_t VALUES(42); SELECT dolt_commit('-Am','local'); SELECT dolt_remote('add','lz','$missing_url');" >/dev/null
      ;;
  esac
  case "$operation" in
    fetch-all) sql="SELECT dolt_fetch('lz');" ;;
    fetch-branch) sql="SELECT dolt_fetch('lz','main');" ;;
    fetch-glob) sql="SELECT dolt_fetch('lz','refs/heads/*:refs/remotes/lz/*');" ;;
    pull-all) sql="SELECT dolt_pull('lz');" ;;
    pull-branch) sql="SELECT dolt_pull('lz','main');" ;;
    clone) sql="SELECT dolt_clone('$missing_url');" ;;
    clone-branch) sql="SELECT dolt_clone('--branch','main','$missing_url');" ;;
  esac
  result=$("$DB" "$target" "$sql" 2>&1)
  check "$operation missing chunk returns an error" "1" "$?"
  check_match "$operation names the missing remote chunk" "remote is missing chunk $missing_hash" "$result"
  result=$("$DB" "$target" "SELECT count(*) FROM dolt_remote_branches; SELECT count(*) FROM sqlite_master WHERE name='remote_t';")
  check "$operation missing chunk installs no tracking ref or table" "0
0" "$result"
  case "$operation" in
    clone*) ;;
    *)
      result=$("$DB" "$target" "SELECT id FROM local_t; SELECT count(*) FROM dolt_remotes WHERE name='lz';")
      check "$operation missing chunk preserves local data and remote" "42
1" "$result"
      result=$("$DB" "$target" "SELECT dolt_pull('lz','absent');" 2>&1)
      check_match "$operation still distinguishes a missing branch" "fetch failed: branch not found on remote" "$result"
      ;;
  esac
done

echo "--- 13. protocol conformance across the whole run ---"
if [ -s "$TMP/violations.log" ]; then
  echo "  FAIL: HTTP protocol violations recorded:"
  sed 's/^/    /' "$TMP/violations.log" | head -10
  fail=$((fail+1))
else
  echo "  PASS: no HTTP protocol violations across $(grep -ac . "$TMP/counts.log") requests"
  pass=$((pass+1))
fi

echo ""
echo "Results: $pass passed, $fail failed"
[ "$fail" -eq 0 ]
