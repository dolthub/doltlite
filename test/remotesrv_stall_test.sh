#!/usr/bin/env bash
set -euo pipefail

DOLTLITE="${1:-$(dirname "$0")/../build/doltlite}"
REMOTESRV="${2:-$(dirname "$0")/../build/doltlite-remotesrv}"
. "$(dirname "$0")/lib/openssl_test_cert.sh"
. "$(dirname "$0")/lib/stop_process.sh"

if ! command -v python3 >/dev/null 2>&1; then
  echo "SKIP: python3 not available"
  exit 0
fi
if [ ! -x "$DOLTLITE" ] || [ ! -x "$REMOTESRV" ]; then
  echo "SKIP: doltlite/doltlite-remotesrv binaries not found ($DOLTLITE, $REMOTESRV)"
  exit 0
fi

TMP="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-remotesrv-stall.XXXXXX")"
export DOLTLITE_CREDS_DIR="$TMP/creds"
export DOLTLITE_CREDS_KID=anonymous
mkdir -p "$DOLTLITE_CREDS_DIR"
SRV_PID=""
CLIENT_PID=""
BLACKHOLE_PID=""
cleanup() {
  [ -n "$BLACKHOLE_PID" ] && { stop_process "$BLACKHOLE_PID" 2>/dev/null || true; wait "$BLACKHOLE_PID" 2>/dev/null || true; }
  [ -n "$CLIENT_PID" ] && { stop_process "$CLIENT_PID" 2>/dev/null || true; wait "$CLIENT_PID" 2>/dev/null || true; }
  [ -n "$SRV_PID" ] && { stop_process "$SRV_PID" 2>/dev/null || true; wait "$SRV_PID" 2>/dev/null || true; }
  rm -rf "$TMP"
}
trap cleanup EXIT

start_server() {
  local log="$1"
  local timeout_ms="$2"
  shift 2
  mkdir -p "$TMP/srv"
  "$REMOTESRV" --timeout-ms "$timeout_ms" -p 0 --bind 127.0.0.1 "$@" \
    "$TMP/srv" >"$log" 2>&1 &
  SRV_PID=$!
  PORT=""
  for _ in $(seq 1 50); do
    PORT="$(sed -n 's#.*://127.0.0.1:\([0-9][0-9]*\).*#\1#p' "$log" | head -1)"
    [ -n "$PORT" ] && return
    sleep 0.1
  done
  echo "FAIL: server did not start"
  cat "$log"
  exit 1
}

stop_server_with_stalled_clients() {
  local port="$1"
  python3 - "$port" "${2:-header}" <<'PY' &
import socket
import sys
import time

sockets = []
for _ in range(24):
    try:
        s = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
        payload = b"G" if sys.argv[2]=="header" else (
            b"POST /repo.db/chunks HTTP/1.1\r\n"
            b"Host: x\r\nContent-Length: 1000\r\n\r\nx"
        )
        s.sendall(payload)
        sockets.append(s)
    except OSError:
        pass
time.sleep(30)
PY
  CLIENT_PID=$!
  sleep 0.2
  stop_process "$SRV_PID"
  for _ in $(seq 1 30); do
    kill -0 "$SRV_PID" 2>/dev/null || break
    sleep 0.1
  done
  if kill -0 "$SRV_PID" 2>/dev/null; then
    echo "FAIL: server shutdown blocked on stalled client"
    exit 1
  fi
  wait "$SRV_PID" 2>/dev/null || true
  SRV_PID=""
  stop_process "$CLIENT_PID" 2>/dev/null || true
  wait "$CLIENT_PID" 2>/dev/null || true
  CLIENT_PID=""
  echo "  PASS: shutdown interrupts active and queued stalled clients"
}

check_stalled_bodies() {
  python3 - "$PORT" "$DOLTLITE" "$1" "${2:-}" <<'PY'
import os
import socket
import ssl
import subprocess
import sys
import time

port = int(sys.argv[1])
doltlite = sys.argv[2]
clone_db = sys.argv[3]
cert = sys.argv[4]
context = ssl.create_default_context(cafile=cert) if cert else None
scheme = "https" if cert else "http"
url = "%s://127.0.0.1:%d/repo.db" % (scheme, port)
env = os.environ.copy()
if cert:
    env["DOLTLITE_CA_FILE"] = cert

def connect():
    sock = socket.create_connection(("127.0.0.1", port), timeout=2)
    return context.wrap_socket(sock, server_hostname="localhost") if context else sock
# The stall stays open for the 2s header budget plus 1s per 64KiB already
# received. 192KiB makes that about 5s. Clone has to finish while the
# stall is still open; macOS has taken about 1.5s for this clone.
payload = (
    b"POST /repo.db/chunks HTTP/1.1\r\n"
    b"Host: x\r\nContent-Length: 400000\r\n\r\n"
    + b"x" * (3 * 64 * 1024)
)

stalls = []
for _ in range(4):
    stalled = connect()
    stalled.sendall(payload)
    stalls.append(stalled)
time.sleep(0.5)

start = time.monotonic()
try:
    result = subprocess.run(
        [doltlite, clone_db, "SELECT dolt_clone('%s');" % url],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=15,
        env=env,
    )
except subprocess.TimeoutExpired as exc:
    raise AssertionError("clone waited out the stalled bodies") from exc
elapsed = time.monotonic() - start
assert result.returncode == 0, result.stdout
assert elapsed < 3.0, elapsed

for stalled in stalls:
    stalled.settimeout(0.01)
    try:
        data = stalled.recv(1)
    except socket.timeout:
        pass
    else:
        raise AssertionError("clone waited until a stalled body was closed: %r" % data)

body = b"\0" * (20 * 8192)
with connect() as healthy:
    head = (
        "POST /repo.db/has-chunks HTTP/1.1\r\n"
        "Host: localhost\r\nContent-Length: %d\r\n\r\n" % len(body)
    ).encode()
    healthy.sendall(head + body[:7])
    time.sleep(0.02)
    healthy.sendall(body[7:])
    response = b""
    while True:
        data = healthy.recv(16384)
        if not data:
            break
        response += data
    header, _, result_body = response.partition(b"\r\n\r\n")
    assert header.startswith(b"HTTP/1.1 200 "), header
    assert result_body == b"\0" * 8192, len(result_body)
print("  PASS: fragmented request body completes while four other bodies are stalled")

deadline = time.monotonic() + 6
for stalled in stalls:
    stalled.settimeout(6)
    while stalled.recv(4096):
        if time.monotonic() > deadline:
            raise AssertionError("stalled body was not closed within the short budget")
    stalled.close()
print("  PASS: four stalled bodies leave clone immediate (%.2fs)" % elapsed)
PY

}

echo "=== remote client progress and stalls ==="
python3 - "$TMP/blackhole.port" <<'PY' &
import socket
import sys
import time

server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("127.0.0.1", 0))
server.listen(2)
server.settimeout(5)
with open(sys.argv[1], "w") as f:
    f.write(str(server.getsockname()[1]))

for progressing in (True, False):
    conn, _ = server.accept()
    with conn:
        request = b""
        while b"\r\n\r\n" not in request:
            data = conn.recv(4096)
            if not data:
                break
            request += data
        body = b"repository not found"
        status = b"404 Not Found" if progressing else b"200 OK"
        header = (b"HTTP/1.1 " + status + b"\r\nContent-Length: "
                  + str(len(body)).encode() + b"\r\n\r\n")
        if progressing:
            response = header + body
            for offset in range(0, len(response), 8):
                time.sleep(0.2)
                try:
                    conn.sendall(response[offset:offset + 8])
                except OSError:
                    break
        else:
            conn.sendall(header + body[:4])
            time.sleep(2)
server.close()
PY
BLACKHOLE_PID=$!

BLACKHOLE_PORT=""
for _ in $(seq 1 50); do
  BLACKHOLE_PORT="$(cat "$TMP/blackhole.port" 2>/dev/null || true)"
  [ -n "$BLACKHOLE_PORT" ] && break
  sleep 0.1
done
if [ -z "$BLACKHOLE_PORT" ]; then
  echo "FAIL: stalled remote did not start"
  exit 1
fi

python3 - "$DOLTLITE" "$TMP/client" "$BLACKHOLE_PORT" <<'PY'
import os
import subprocess
import sys
import time

env = os.environ.copy()
env["DOLTLITE_HTTP_TIMEOUT_MS"] = "750"
url = "http://127.0.0.1:{}/repo.db".format(sys.argv[3])
for mode in ("progress", "stall"):
    start = time.monotonic()
    try:
        result = subprocess.run(
            [sys.argv[1], sys.argv[2] + "-" + mode + ".db",
             "SELECT dolt_clone('{}');".format(url)],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=4,
        )
    except subprocess.TimeoutExpired as exc:
        raise AssertionError("HTTP remote client ignored its inactivity deadline") from exc
    elapsed = time.monotonic() - start
    assert result.returncode == 1, result.stdout
    if mode == "progress":
        assert b"repository not found" in result.stdout, result.stdout
        assert elapsed >= 0.9, elapsed
        print("  PASS: HTTP remote client receives a progressing response beyond its idle budget")
    else:
        assert b"remote response timed out" in result.stdout, result.stdout
        assert 0.3 < elapsed < 3.0, elapsed
        print("  PASS: HTTP remote client cuts a response that stops progressing")
PY
stop_process "$BLACKHOLE_PID" 2>/dev/null || true
wait "$BLACKHOLE_PID" 2>/dev/null || true
BLACKHOLE_PID=""

echo "=== plaintext stalled clients ==="
start_server "$TMP/plain.log" 2000
python3 - "$PORT" <<'PY'
import socket
import sys
import time

port = int(sys.argv[1])

def connect(payload):
    s = socket.create_connection(("127.0.0.1", port), timeout=2)
    s.sendall(payload)
    return s

def healthy_request():
    start = time.monotonic()
    s = connect(b"GET /missing.db/root HTTP/1.1\r\nHost: localhost\r\n\r\n")
    response = b""
    while b"\r\n\r\n" not in response:
        response += s.recv(4096)
    s.close()
    elapsed = time.monotonic() - start
    assert response.startswith(b"HTTP/1.1 404 "), response
    assert elapsed < 1.5, elapsed

def expect_closed(s):
    s.settimeout(4)
    while s.recv(4096):
        pass
    s.close()

def expect_dribble_closed(prefix):
    # Dribble bytes slower than the total request deadline but faster than the
    # per-recv timeout, so every recv succeeds yet the connection must still be
    # cut. Without a total deadline this pins a worker indefinitely.
    s = socket.create_connection(("127.0.0.1", port), timeout=2)
    s.sendall(prefix)
    start = time.monotonic()
    closed_at = None
    for _ in range(20):
        try:
            s.sendall(b"X")
        except OSError:
            closed_at = time.monotonic() - start
            break
        s.settimeout(1.0)
        try:
            if s.recv(4096) == b"":
                closed_at = time.monotonic() - start
                break
        except socket.timeout:
            pass
        except OSError:
            closed_at = time.monotonic() - start
            break
        time.sleep(0.5)
    s.close()
    assert closed_at is not None, "server never cut the dribbling client"
    assert closed_at < 8, closed_at

header = connect(b"G")
body = connect(
    b"POST /repo.db/chunks HTTP/1.1\r\n"
    b"Host: localhost\r\nContent-Length: 10\r\n\r\nx"
)
healthy_request()
expect_closed(header)
expect_closed(body)
print("  PASS: partial headers and bodies do not block healthy requests")
print("  PASS: plaintext read deadlines close stalled clients")

# A never-ending header, one byte at a time.
expect_dribble_closed(b"GET /repo.db/roo")
# A body that never reaches its declared Content-Length.
expect_dribble_closed(
    b"POST /repo.db/chunks HTTP/1.1\r\n"
    b"Host: localhost\r\nContent-Length: 100000\r\n\r\n"
)
healthy_request()
print("  PASS: dribbling header and body clients are cut by the request deadline")
PY
stop_server_with_stalled_clients "$PORT"

echo "=== slow get-chunks reader does not pin the database ==="
rm -rf "$TMP/srv"
mkdir -p "$TMP/srv"
"$REMOTESRV" --timeout-ms 15000 -p 0 --bind 127.0.0.1 \
  "$TMP/srv" >"$TMP/slow.log" 2>&1 &
SRV_PID=$!
PORT=""
for _ in $(seq 1 50); do
  PORT="$(sed -n 's#.*://127.0.0.1:\([0-9][0-9]*\).*#\1#p' "$TMP/slow.log" | head -1)"
  [ -n "$PORT" ] && break
  sleep 0.1
done
if [ -z "$PORT" ]; then
  echo "FAIL: slow-read server did not start"
  cat "$TMP/slow.log"
  exit 1
fi

"$DOLTLITE" "$TMP/seed_repo.db" <<SQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'repo');
SELECT dolt_commit('-A','-m','repo');
SELECT dolt_remote('add','origin','http://127.0.0.1:$PORT/repo.db');
SQL
repo_push="$("$DOLTLITE" "$TMP/seed_repo.db" "SELECT dolt_push('origin','main');" 2>&1 || true)"
if [ "$repo_push" != "0" ]; then
  echo "FAIL: repo push: $repo_push"
  exit 1
fi
"$DOLTLITE" "$TMP/seed_other.db" <<SQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'other');
SELECT dolt_commit('-A','-m','other');
SELECT dolt_remote('add','origin','http://127.0.0.1:$PORT/other.db');
SQL
other_push="$("$DOLTLITE" "$TMP/seed_other.db" "SELECT dolt_push('origin','main');" 2>&1 || true)"
if [ "$other_push" != "0" ]; then
  echo "FAIL: other push: $other_push"
  exit 1
fi

python3 - "$DOLTLITE" "$PORT" "$TMP" <<'PY'
import socket
import subprocess
import sys
import threading
import time

doltlite, port_s, tmp = sys.argv[1:]
port = int(port_s)
limit_s = 8.0

def exchange(method, path, body=b"", timeout=10):
    sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    sock.settimeout(timeout)
    head = (
        "%s %s HTTP/1.1\r\n"
        "Host: localhost\r\n"
        "Content-Length: %d\r\n"
        "Connection: close\r\n"
        "\r\n" % (method, path, len(body))
    ).encode("ascii")
    sock.sendall(head + body)
    data = b""
    while True:
        try:
            chunk = sock.recv(65536)
        except socket.timeout:
            break
        if not chunk:
            break
        data += chunk
    sock.close()
    return data

def split_response(data):
    head, sep, body = data.partition(b"\r\n\r\n")
    if not sep:
        raise AssertionError("short response %r" % (data[:80],))
    line = head.split(b"\r\n", 1)[0]
    status = int(line.split(b" ")[1])
    headers = {}
    for raw in head.split(b"\r\n")[1:]:
        if b":" not in raw:
            continue
        name, value = raw.split(b":", 1)
        headers[name.strip().lower()] = value.strip()
    return status, headers, body

root = exchange("GET", "/repo.db/root")
status, headers, root_body = split_response(root)
assert status == 200 and len(root_body) == 20, root[:120]

one = exchange("POST", "/repo.db/get-chunks", root_body)
status, headers, one_body = split_response(one)
assert status == 200 and len(one_body) >= 4, one[:120]
chunk_len = int.from_bytes(one_body[:4], "big")
assert chunk_len != 0xFFFFFFFF and chunk_len + 4 == len(one_body), one_body[:16]
unit = 4 + chunk_len
target = 8 * 1024 * 1024
repeats = max(1, (target + unit - 1) // unit)
payload = root_body * repeats

ready = threading.Event()
hold = threading.Event()
hog_error = []
hog_state = {}

def hog():
    try:
        sock = socket.create_connection(("127.0.0.1", port), timeout=10)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        rcvbuf = sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF)
        head = (
            "POST /repo.db/get-chunks HTTP/1.1\r\n"
            "Host: localhost\r\n"
            "Content-Length: %d\r\n"
            "Connection: close\r\n"
            "\r\n" % len(payload)
        ).encode("ascii")
        sock.sendall(head + payload)
        sock.settimeout(10)
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(1)
            if not chunk:
                break
            data += chunk
        status, headers, _ = split_response(data)
        length = int(headers.get(b"content-length", b"0"))
        hog_state["rcvbuf"] = rcvbuf
        hog_state["length"] = length
        hog_state["sock"] = sock
        if status != 200 or length < target or length <= rcvbuf:
            hog_error.append(
                "hog response %s len %s rcvbuf %s" % (status, length, rcvbuf))
        ready.set()
        # Leave the body unread so the server write fills the window.
        hold.wait(timeout=30)
        sock.close()
    except Exception as exc:
        hog_error.append(repr(exc))
        ready.set()

threading.Thread(target=hog, daemon=True).start()
assert ready.wait(timeout=20), "hog never received a response"
if hog_error:
    raise AssertionError(hog_error[0])

results = {}

def run_clone():
    started = time.monotonic()
    try:
        proc = subprocess.run(
            [doltlite, tmp + "/clone_repo.db",
             "SELECT dolt_clone('http://127.0.0.1:%d/repo.db'); SELECT v FROM t;" % port],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=20,
        )
        results["clone"] = (proc.returncode, proc.stdout.decode("utf-8", "replace"),
                            time.monotonic() - started)
    except Exception as exc:
        results["clone"] = (1, repr(exc), time.monotonic() - started)

def run_get(name, path):
    started = time.monotonic()
    try:
        data = exchange("GET", path, timeout=12)
        status, _, body = split_response(data)
        results[name] = (status, len(body), time.monotonic() - started)
    except Exception as exc:
        results[name] = (0, repr(exc), time.monotonic() - started)

threads = [
    threading.Thread(target=run_clone),
    threading.Thread(target=run_get, args=("repo_a", "/repo.db/root")),
    threading.Thread(target=run_get, args=("repo_b", "/repo.db/root")),
    threading.Thread(target=run_get, args=("other", "/other.db/root")),
]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
# Probes finished without reading the body. The receive buffer must still
# hold less than the response, which is the unread tail blocking the write.
try:
    import array
    import fcntl
    import termios
    queued = array.array("i", [0])
    fcntl.ioctl(hog_state["sock"].fileno(), termios.FIONREAD, queued, True)
    assert queued[0] < hog_state["length"], (queued[0], hog_state["length"])
except AssertionError:
    raise
except Exception:
    pass
hold.set()

clone_rc, clone_out, clone_s = results["clone"]
clone_lines = [line for line in clone_out.replace("\r", "").split("\n") if line != ""]
assert clone_rc == 0 and clone_lines[-2:] == ["0", "repo"], (clone_rc, clone_out)
assert clone_s < limit_s, clone_s
for name in ("repo_a", "repo_b", "other"):
    status, nbody, elapsed = results[name]
    assert status == 200 and nbody == 20, (name, results[name])
    assert elapsed < limit_s, (name, elapsed)
print("  PASS: unread get-chunks does not block clone (%.2fs, %d byte response)" % (
    clone_s, hog_state["length"]))
print("  PASS: unread get-chunks does not block other readers "
      "(repo %.2fs/%.2fs, other %.2fs)" % (
          results["repo_a"][2], results["repo_b"][2], results["other"][2]))
PY

stop_process "$SRV_PID" 2>/dev/null || true
wait "$SRV_PID" 2>/dev/null || true
SRV_PID=""

echo "=== idle headers do not stall the pool ==="
rm -rf "$TMP/srv"
start_server "$TMP/starve.log" 30000
"$DOLTLITE" "$TMP/srv/repo.db" <<SQL >/dev/null
CREATE TABLE t(x INT PRIMARY KEY);
INSERT INTO t VALUES (1);
SELECT dolt_commit('-A','-m','b');
SQL
python3 - "$PORT" "$DOLTLITE" "$TMP/clone.db" <<'PY'
import socket
import subprocess
import sys
import time

port = int(sys.argv[1])
doltlite = sys.argv[2]
clone_db = sys.argv[3]
url = "http://127.0.0.1:%d/repo.db" % port

idles = []
for _ in range(8):
    idle = socket.create_connection(("127.0.0.1", port), timeout=2)
    idle.sendall(b"GET /repo.db/refs HTTP/1.1\r\n")
    idles.append(idle)
time.sleep(0.2)

start = time.monotonic()
healthy = socket.create_connection(("127.0.0.1", port), timeout=2)
healthy.sendall(b"GET /missing.db/root HTTP/1.1\r\nHost: localhost\r\n\r\n")
healthy.settimeout(2)
response = b""
while b"\r\n\r\n" not in response:
    chunk = healthy.recv(4096)
    if not chunk:
        break
    response += chunk
healthy.close()
elapsed = time.monotonic() - start
assert response.startswith(b"HTTP/1.1 404 "), response
assert elapsed < 1.5, elapsed

start = time.monotonic()
result = subprocess.run(
    [doltlite, clone_db, "SELECT dolt_clone('%s');" % url],
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    timeout=5,
)
elapsed = time.monotonic() - start
assert result.returncode == 0, result.stdout
assert elapsed < 3.0, elapsed
for idle in idles:
    idle.close()
print("  PASS: eight idle partial headers leave clone and GET immediate")
PY
stop_server_with_stalled_clients "$PORT"

echo "=== stalled request bodies do not hold the worker pool ==="
rm -rf "$TMP/srv"
start_server "$TMP/body.log" 30000
"$DOLTLITE" "$TMP/srv/repo.db" <<SQL >/dev/null
CREATE TABLE t(x INT PRIMARY KEY);
INSERT INTO t VALUES (1);
SELECT dolt_commit('-A','-m','b');
SQL
check_stalled_bodies "$TMP/body-clone.db"
stop_server_with_stalled_clients "$PORT" body

check_trickling_response_readers() {
  local log="$1"
  local cert="${2:-}"
  shift
  [ $# -gt 0 ] && shift
  rm -rf "$TMP/srv"
  mkdir -p "$TMP/srv"
  "$DOLTLITE" "$TMP/srv/repo.db" <<SQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO t VALUES (1, randomblob(32768));
SELECT dolt_commit('-A','-m','seed');
SQL
  start_server "$log" 1500 "$@"
  python3 - "$PORT" "$cert" <<'PY'
import socket
import ssl
import sys
import threading
import time

port = int(sys.argv[1])
cert = sys.argv[2]
ctx = ssl.create_default_context(cafile=cert) if cert else None

def connect(timeout=10):
    s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    if ctx:
        s = ctx.wrap_socket(s, server_hostname="localhost")
    return s

def exchange(method, path, body=b"", timeout=10):
    s = connect(timeout=timeout)
    s.settimeout(timeout)
    head = (
        "%s %s HTTP/1.1\r\nHost: localhost\r\n"
        "Content-Length: %d\r\nConnection: close\r\n\r\n"
        % (method, path, len(body))
    ).encode("ascii")
    s.sendall(head + body)
    data = b""
    while True:
        chunk = s.recv(65536)
        if not chunk:
            break
        data += chunk
    s.close()
    h, sep, b = data.partition(b"\r\n\r\n")
    assert sep, data[:80]
    status = int(h.split(b"\r\n", 1)[0].split(b" ")[1])
    return status, b

st, root = exchange("GET", "/repo.db/root")
assert st == 200 and len(root) == 20
st, one = exchange("POST", "/repo.db/get-chunks", root)
assert st == 200 and len(one) >= 4
unit = len(one)
target = 8 * 1024 * 1024
payload = root * max(1, (target + unit - 1) // unit)
req = (
    "POST /repo.db/get-chunks HTTP/1.1\r\nHost: localhost\r\n"
    "Content-Length: %d\r\nConnection: close\r\n\r\n" % len(payload)
).encode("ascii") + payload

# Four trickling readers (filling all SERVER_WORKERS) drain 1 byte every 0.4s
# (faster than timeoutMs=1.5s). Without a response write deadline + rate check,
# all four workers stay pinned indefinitely and the four concurrent healthy
# probes below cannot complete until the tricklers stop.
started = threading.Barrier(5)
stop_trickle = threading.Event()
total_bytes = [0] * 4
errors = []

def trickler(idx):
    try:
        raw = socket.create_connection(("127.0.0.1", port), timeout=5)
        raw.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        s = ctx.wrap_socket(raw, server_hostname="localhost") if ctx else raw
        s.settimeout(10)
        s.sendall(req)
        hdr = b""
        while b"\r\n\r\n" not in hdr:
            ch = s.recv(1)
            if not ch:
                raise AssertionError("eof before headers")
            hdr += ch
        assert hdr.startswith(b"HTTP/1.1 200 "), hdr
        started.wait(timeout=10)
        got = 0
        # Dribble 1 byte every 0.4s while healthy probes test worker recovery.
        while not stop_trickle.is_set():
            try:
                ch = s.recv(1)
            except OSError:
                break
            if not ch:
                break
            got += len(ch)
            stop_trickle.wait(timeout=0.4)
        # Drain whatever remained in the local socket buffer and verify the
        # server aborted the response well before sending the full 8 MiB.
        s.settimeout(3)
        while True:
            try:
                ch = s.recv(65536)
            except OSError:
                break
            if not ch:
                break
            got += len(ch)
        total_bytes[idx] = got
        s.close()
    except Exception as exc:
        errors.append((idx, repr(exc)))
        try:
            started.wait(timeout=1)
        except Exception:
            pass

threads = [threading.Thread(target=trickler, args=(i,)) for i in range(4)]
for t in threads:
    t.start()
started.wait(timeout=10)

# Give the workers a moment to fill kernel buffers and block on the 4 tricklers,
# then run 4 concurrent healthy probes; workers must be reclaimed promptly.
trickle_t0 = time.monotonic()
time.sleep(0.2)
probe_t0 = time.monotonic()
probe_res = [None] * 4
def run_probe(i):
    try:
        probe_res[i] = exchange("GET", "/repo.db/root", timeout=10)
    except Exception as exc:
        probe_res[i] = (0, repr(exc))
probes = [threading.Thread(target=run_probe, args=(i,)) for i in range(4)]
for p in probes:
    p.start()
for p in probes:
    p.join(timeout=12)
probe_elapsed = time.monotonic() - probe_t0
# Keep all 4 tricklers dribbling past timeoutMs (1.5s) before draining so every
# worker has timed out rather than finishing the response at full speed.
rem_wait = 2.5 - (time.monotonic() - trickle_t0)
if rem_wait > 0:
    time.sleep(rem_wait)
stop_trickle.set()
for t in threads:
    t.join(timeout=12)

assert not errors, errors
for i, res in enumerate(probe_res):
    assert res is not None and res[0] == 200 and len(res[1]) == 20, (i, res)
assert probe_elapsed < 8.0, "healthy probes blocked on trickling readers: %.2fs" % probe_elapsed
for i, nb in enumerate(total_bytes):
    assert nb < target, "trickling reader %d was not cut short (%d >= %d)" % (i, nb, target)
label = "HTTPS" if cert else "HTTP"
print("  PASS: four trickling %s response readers cut promptly (probes %.2fs, max bytes %d < %d)" % (
    label, probe_elapsed, max(total_bytes), target))
PY
  stop_process "$SRV_PID" 2>/dev/null || true
  wait "$SRV_PID" 2>/dev/null || true
  SRV_PID=""
}

echo "=== plaintext trickling response readers do not exhaust workers (#6152) ==="
check_trickling_response_readers "$TMP/plain-trickle.log" ""

if ! command -v openssl >/dev/null 2>&1; then
  tls_unavailable "openssl not available; TLS stall checks skipped"
fi
openssl_test_cert "$TMP/key.pem" "$TMP/cert.pem" "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" \
  >/dev/null 2>&1 || tls_unavailable "openssl cert generation failed"

echo "=== TLS stalled client ==="
rm -rf "$TMP/srv"
start_server "$TMP/tls.log" 2000 --cert "$TMP/cert.pem" --key "$TMP/key.pem"
python3 - "$PORT" <<'PY'
import socket
import ssl
import sys
import time

port = int(sys.argv[1])
stalled = socket.create_connection(("127.0.0.1", port), timeout=2)

start = time.monotonic()
context = ssl._create_unverified_context()
healthy = context.wrap_socket(
    socket.create_connection(("127.0.0.1", port), timeout=2),
    server_hostname="localhost",
)
healthy.sendall(b"GET /missing.db/root HTTP/1.1\r\nHost: localhost\r\n\r\n")
response = b""
while b"\r\n\r\n" not in response:
    response += healthy.recv(4096)
healthy.close()
elapsed = time.monotonic() - start
assert response.startswith(b"HTTP/1.1 404 "), response
assert elapsed < 1.5, elapsed

stalled.settimeout(4)
while stalled.recv(4096):
    pass
stalled.close()
print("  PASS: stalled TLS handshake does not block healthy requests")
print("  PASS: TLS handshake deadline closes stalled clients")
PY
stop_server_with_stalled_clients "$PORT"


echo "=== TLS stalled request bodies ==="
"$DOLTLITE" "$TMP/srv/repo.db" <<SQL >/dev/null
CREATE TABLE t(x INT PRIMARY KEY);
INSERT INTO t VALUES (1);
SELECT dolt_commit('-A','-m','b');
SQL
start_server "$TMP/tls-body.log" 30000 --cert "$TMP/cert.pem" --key "$TMP/key.pem"
check_stalled_bodies "$TMP/tls-body-clone.db" "$TMP/cert.pem"
stop_server_with_stalled_clients "$PORT"

echo "=== TLS trickling response readers do not exhaust workers (#6152) ==="
check_trickling_response_readers "$TMP/tls-trickle.log" "$TMP/cert.pem" \
  --cert "$TMP/cert.pem" --key "$TMP/key.pem"

echo "=== TLS response write deadline starts after hook/commit (#6152) ==="
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    echo "  SKIP: --pre-receive is not supported on Windows"
    ;;
  *)
    rm -rf "$TMP/srv"
    mkdir -p "$TMP/srv"
    cat >"$TMP/slow-hook.sh" <<EOF
#!/bin/sh
echo "hit" >> "$TMP/hook-hits.log"
sleep 1.8
exit 0
EOF
    chmod +x "$TMP/slow-hook.sh"
    rm -f "$TMP/hook-hits.log"
    start_server "$TMP/tls-hook.log" 1200 \
      --cert "$TMP/cert.pem" --key "$TMP/key.pem" \
      --pre-receive "$TMP/slow-hook.sh" --pre-receive-timeout-ms 5000
    "$DOLTLITE" "$TMP/tls_hook_src.db" <<SQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'after-slow-hook');
SELECT dolt_commit('-A','-m','slow hook push');
SELECT dolt_remote('add','origin','https://127.0.0.1:$PORT/hook.db');
SQL
    push_out="$(DOLTLITE_CA_FILE="$TMP/cert.pem" "$DOLTLITE" "$TMP/tls_hook_src.db" \
      "SELECT dolt_push('origin','main');" 2>&1 || true)"
    if [ "$push_out" != "0" ]; then
      echo "FAIL: HTTPS push with slow pre-receive hook failed: $push_out"
      cat "$TMP/tls-hook.log"
      exit 1
    fi
    hook_hits="$(wc -l < "$TMP/hook-hits.log" | tr -d ' ')"
    if [ "$hook_hits" != "1" ]; then
      echo "FAIL: expected 1 hook invocation (no silent response loss/retry), got $hook_hits"
      exit 1
    fi
    clone_val="$(DOLTLITE_CA_FILE="$TMP/cert.pem" "$DOLTLITE" "$TMP/tls_hook_clone.db" \
      "SELECT dolt_clone('https://127.0.0.1:$PORT/hook.db'); SELECT v FROM t;" | tail -1)"
    if [ "$clone_val" != "after-slow-hook" ]; then
      echo "FAIL: cloned value mismatch after HTTPS slow-hook push: $clone_val"
      exit 1
    fi
    echo "  PASS: HTTPS response succeeds after pre-receive hook exceeds --timeout-ms (1 hook hit)"
    stop_process "$SRV_PID" 2>/dev/null || true
    wait "$SRV_PID" 2>/dev/null || true
    SRV_PID=""
    ;;
esac

echo "=== rapid connect/disconnect during shutdown ==="
for cycle in 1 2 3 4 5; do
  start_server "$TMP/churn-$cycle.log" 5000
  python3 - "$PORT" <<'PY' &
import socket
import sys
import threading

port = int(sys.argv[1])
stop = threading.Event()
req = b"GET /missing.db/root HTTP/1.1\r\nHost: localhost\r\n\r\n"

def worker():
    while not stop.is_set():
        s = None
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1)
            s.sendall(req)
            s.recv(256)
        except OSError:
            pass
        finally:
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass

threads = [threading.Thread(target=worker) for _ in range(8)]
for t in threads:
    t.start()
stop.wait(10)
for t in threads:
    t.join(timeout=1)
PY
  CLIENT_PID=$!
  sleep 0.15
  stop_process "$SRV_PID"
  for _ in $(seq 1 30); do
    kill -0 "$SRV_PID" 2>/dev/null || break
    sleep 0.1
  done
  if kill -0 "$SRV_PID" 2>/dev/null; then
    echo "FAIL: server shutdown blocked during rapid connect/disconnect (cycle $cycle)"
    exit 1
  fi
  wait "$SRV_PID" 2>/dev/null || true
  SRV_PID=""
  stop_process "$CLIENT_PID" 2>/dev/null || true
  wait "$CLIENT_PID" 2>/dev/null || true
  CLIENT_PID=""
done
echo "  PASS: rapid connect/disconnect during shutdown completes cleanly"
