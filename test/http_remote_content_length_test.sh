#!/usr/bin/env bash
set -euo pipefail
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

TMP="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-http-cl.XXXXXX")"
SRV_PID=""
PROXY_PID=""
cleanup() {
  if [ -n "$PROXY_PID" ]; then
    stop_process "$PROXY_PID" 2>/dev/null || true
    wait "$PROXY_PID" 2>/dev/null || true
  fi
  if [ -n "$SRV_PID" ]; then
    stop_process "$SRV_PID" 2>/dev/null || true
    wait "$SRV_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT

if "$REMOTESRV" -p 12x "$TMP/srv" >"$TMP/bad-cli.out" 2>&1 \
 || ! grep -q "invalid port" "$TMP/bad-cli.out"; then
  echo "FAIL: server accepted a malformed CLI port"
  exit 1
fi
if "$REMOTESRV" --timeout-ms 999999999999 "$TMP/srv" \
    >"$TMP/bad-timeout.out" 2>&1 \
 || ! grep -q "invalid timeout" "$TMP/bad-timeout.out"; then
  echo "FAIL: server accepted an overflowing CLI timeout"
  exit 1
fi
echo "remote server checked CLI numbers: PASS"

mkdir -p "$TMP/srv"
"$REMOTESRV" -p 0 --bind 127.0.0.1 "$TMP/srv" >"$TMP/srv.log" 2>&1 &
SRV_PID=$!

SRV_PORT=""
for _ in $(seq 1 50); do
  SRV_PORT="$(sed -n 's#.*://127.0.0.1:\([0-9][0-9]*\).*#\1#p' "$TMP/srv.log" | head -1)"
  [ -n "$SRV_PORT" ] && break
  sleep 0.1
done
if [ -z "$SRV_PORT" ]; then
  echo "FAIL: server did not start"
  cat "$TMP/srv.log"
  exit 1
fi

cat >"$TMP/proxy.py" <<'PY'
import os
import socket
import socketserver
import sys
import threading
import time

upstream_port = int(sys.argv[1])
marker = sys.argv[2]
mode_path = sys.argv[3]
connection_log = sys.argv[4]
request_log = sys.argv[5]
budget_lock = threading.Lock()
budget_get_count = 0

def response_mode():
    try:
        with open(mode_path, "r") as f:
            return f.read().strip()
    except OSError:
        return ""

def alter_response(response, mode):
    head, sep, body = response.partition(b"\r\n\r\n")
    if not sep:
        return response
    lines = head.split(b"\r\n")
    length_index = next(
        (i for i, line in enumerate(lines)
         if line.lower().startswith(b"content-length:")),
        None,
    )
    if length_index is None:
        return response
    length = len(body)
    if mode == "invalid":
        lines[length_index] = f"Content-Length: {length}x".encode()
    elif mode == "duplicate":
        lines.insert(length_index + 1, f"Content-Length: {length}".encode())
    elif mode == "overflow":
        lines[length_index] = b"Content-Length: 999999999999999999999999"
    elif mode == "over-cap":
        lines[length_index] = b"Content-Length: 1073741825"
    elif mode == "truncated":
        lines[length_index] = f"Content-Length: {length + 1}".encode()
    elif mode == "transfer":
        lines.append(b"Transfer-Encoding: chunked")
    elif mode == "te-gzip":
        lines[length_index] = b"Transfer-Encoding: gzip"
    return b"\r\n".join(lines) + sep + body

def keepalive_response(response):
    head, sep, body = response.partition(b"\r\n\r\n")
    if not sep:
        return response
    lines = [
        line for line in head.split(b"\r\n")
        if not line.lower().startswith(b"connection:")
    ]
    lines.append(b"Connection: keep-alive")
    return b"\r\n".join(lines) + sep + body

def chunked_keepalive_response(response):
    head, sep, body = response.partition(b"\r\n\r\n")
    if not sep:
        return response
    lines = [
        line for line in head.split(b"\r\n")
        if not line.lower().startswith(b"connection:")
        and not line.lower().startswith(b"content-length:")
        and not line.lower().startswith(b"transfer-encoding:")
    ]
    lines.append(b"Transfer-Encoding: chunked")
    lines.append(b"Connection: keep-alive")
    chunks = []
    step = max(1, len(body) // 3) if body else 1
    off = 0
    while off < len(body):
        part = body[off:off + step]
        ext = b";ext=test" if off == 0 else b""
        chunks.append(f"{len(part):x}".encode() + ext + b"\r\n" + part + b"\r\n")
        off += len(part)
    chunks.append(b"0;done=1\r\nX-Proxy-Trailer: ok\r\n\r\n")
    return b"\r\n".join(lines) + sep + b"".join(chunks)

class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        global budget_get_count
        keepalive = response_mode() in ("keepalive", "stale", "budget", "chunked", "interim100")
        if keepalive:
            with open(connection_log, "a") as f:
                f.write("connection\n")
        while True:
            data = b""
            while b"\r\n\r\n" not in data:
                chunk = self.request.recv(1)
                if not chunk:
                    return
                data += chunk
                if len(data) > 65536:
                    return
            head, rest = data.split(b"\r\n\r\n", 1)
            lines = head.decode("iso-8859-1").split("\r\n")
            parts = lines[0].split(" ", 2)
            if len(parts) < 2:
                return
            method, path = parts[0], parts[1]
            headers = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            expected_host = f"127.0.0.1:{self.server.server_address[1]}"
            if headers.get("host") != expected_host:
                self.request.sendall(
                    b"HTTP/1.1 400 Bad Request\r\n"
                    b"Content-Length: 15\r\nConnection: close\r\n\r\n"
                    b"Bad Host Header"
                )
                return
            if method == "POST" and "content-length" not in headers:
                self.request.sendall(
                    b"HTTP/1.1 411 Length Required\r\n"
                    b"Content-Length: 15\r\nConnection: close\r\n\r\n"
                    b"Length Required"
                )
                return
            nbody = int(headers.get("content-length", "0"))
            body = rest
            while len(body) < nbody:
                chunk = self.request.recv(nbody - len(body))
                if not chunk:
                    return
                body += chunk
            if keepalive:
                with open(request_log, "a") as f:
                    f.write(path + "\n")
            budget_request = 0
            if response_mode() == "budget" and path.endswith("/get-chunks"):
                with budget_lock:
                    budget_get_count += 1
                    budget_request = budget_get_count
            if method == "POST" and path.endswith("/commit") and headers.get("content-length") == "0":
                with open(marker, "w") as f:
                    f.write("ok\n")
            with socket.create_connection(("127.0.0.1", upstream_port), timeout=5) as s:
                s.sendall(head + b"\r\n\r\n" + body)
                s.shutdown(socket.SHUT_WR)
                response = b""
                while True:
                    chunk = s.recv(65536)
                    if not chunk:
                        break
                    response += chunk
            mode = response_mode()
            if mode == "budget" and budget_request == 2:
                time.sleep(0.65)
                return
            if mode == "budget" and budget_request == 3:
                time.sleep(0.65)
            if mode == "304-cl":
                try:
                    self.request.sendall(
                        b"HTTP/1.1 304 Not Modified\r\n"
                        b"Content-Length: 1000\r\n"
                        b"Connection: keep-alive\r\n\r\n"
                    )
                    time.sleep(2.5)
                except OSError:
                    pass
                return
            if mode == "chunked":
                response = chunked_keepalive_response(response)
            elif mode in ("keepalive", "stale", "budget", "interim100"):
                response = keepalive_response(response)
            else:
                response = alter_response(response, mode)
            try:
                if mode == "interim100":
                    self.request.sendall(b"HTTP/1.1 100 Continue\r\n\r\n")
                    time.sleep(0.01)
                self.request.sendall(response)
            except OSError:
                return
            if mode not in ("keepalive", "budget", "chunked", "interim100"):
                return

class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True

with Server(("127.0.0.1", 0), Handler) as srv:
    print(srv.server_address[1], flush=True)
    srv.serve_forever()
PY

: >"$TMP/response-mode"
python3 "$TMP/proxy.py" "$SRV_PORT" "$TMP/commit-content-length-ok" \
  "$TMP/response-mode" "$TMP/connections" "$TMP/requests" \
  >"$TMP/proxy.log" 2>"$TMP/proxy.err" &
PROXY_PID=$!

PROXY_PORT=""
for _ in $(seq 1 50); do
  PROXY_PORT="$(head -1 "$TMP/proxy.log" 2>/dev/null || true)"
  [ -n "$PROXY_PORT" ] && break
  sleep 0.1
done
if [ -z "$PROXY_PORT" ]; then
  echo "FAIL: proxy did not start"
  cat "$TMP/proxy.err" 2>/dev/null || true
  exit 1
fi

URL="http://127.0.0.1:$PROXY_PORT/repo.db"
"$DOLTLITE" "$TMP/src.db" <<SQL >/dev/null
CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO users VALUES(1,'alice'),(2,'bob'),(3,'charlie');
SELECT dolt_commit('-A','-m','initial');
SELECT dolt_remote('add','origin','$URL');
SQL

result="$("$DOLTLITE" "$TMP/src.db" "SELECT dolt_push('origin','main');" 2>&1)"
if [ "$result" != "0" ]; then
  echo "FAIL: expected push to return 0, got: $result"
  cat "$TMP/proxy.err" 2>/dev/null || true
  exit 1
fi
if [ ! -f "$TMP/commit-content-length-ok" ]; then
  echo "FAIL: proxy did not observe Content-Length: 0 on POST /commit"
  exit 1
fi

bad_url="http://127.0.0.1:${PROXY_PORT}junk/repo.db"
if "$DOLTLITE" "$TMP/bad-port.db" "SELECT dolt_clone('$bad_url');" \
    >"$TMP/bad-port.out" 2>&1; then
  echo "FAIL: URL port with trailing characters was accepted"
  exit 1
fi
echo "http remote checked URL port: PASS"

python3 - "$DOLTLITE" "$TMP" <<'PY'
import socket
import subprocess
import sys
import threading

doltlite, tmpdir = sys.argv[1:]
received = []
stop_event = threading.Event()

srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", 0))
srv.listen(16)
srv.settimeout(0.1)
port = srv.getsockname()[1]

def serve():
    while not stop_event.is_set():
        try:
            conn, _ = srv.accept()
        except socket.timeout:
            continue
        except OSError:
            break
        try:
            conn.settimeout(1.0)
            data = conn.recv(4096)
            received.append(data)
            conn.sendall(
                b"HTTP/1.1 400 Bad Request\r\n"
                b"Content-Length: 11\r\nConnection: close\r\n\r\n"
                b"Bad Request"
            )
        except OSError:
            pass
        finally:
            conn.close()

t = threading.Thread(target=serve, daemon=True)
t.start()

cases = [
    ("path-crlf", f"http://127.0.0.1:{port}/repo.db\r\nX-Injected: 1"),
    ("path-lf", f"http://127.0.0.1:{port}/repo.db\nX-Injected: 1"),
    ("path-cr", f"http://127.0.0.1:{port}/repo.db\rX-Injected: 1"),
    ("path-space", f"http://127.0.0.1:{port}/repo.db HTTP/1.1"),
    ("path-tab", f"http://127.0.0.1:{port}/repo\t.db"),
    ("path-ctrl", f"http://127.0.0.1:{port}/repo\x01.db"),
    ("path-del", f"http://127.0.0.1:{port}/repo\x7f.db"),
    ("path-query", f"http://127.0.0.1:{port}/repo.db?foo=bar"),
    ("path-fragment", f"http://127.0.0.1:{port}/repo.db#frag"),
    ("host-crlf", f"http://127.0.0.1\r\nX-Injected: 1:{port}/repo.db"),
    ("host-space", "http://127.0.0.1 evil/repo.db"),
    ("host-ctrl", "http://127.0.0.1\x01/repo.db"),
    ("host-del", "http://127.0.0.1\x7f/repo.db"),
    ("host-query", "http://127.0.0.1?foo/repo.db"),
    ("host-fragment", "http://127.0.0.1#frag/repo.db"),
]

try:
    for i, (name, bad_url) in enumerate(cases):
        before = len(received)
        escaped = bad_url.replace("'", "''")
        proc = subprocess.run(
            [doltlite, f"{tmpdir}/bad-url-{i}.db", f"SELECT dolt_clone('{escaped}');"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=5,
            text=True,
        )
        if proc.returncode == 0:
            print(f"FAIL: {name}: clone succeeded unexpectedly")
            sys.exit(1)
        if len(received) != before:
            print(f"FAIL: {name}: client sent HTTP request for invalid URL: {received[-1]!r}")
            sys.exit(1)
        if "failed to open remote" not in proc.stdout:
            print(f"FAIL: {name}: expected 'failed to open remote', got: {proc.stdout!r}")
            sys.exit(1)
finally:
    stop_event.set()
    t.join(timeout=2)
    srv.close()
PY
echo "http remote rejected unsafe URL characters: PASS"

for mode in invalid duplicate overflow over-cap truncated transfer te-gzip; do
  printf '%s\n' "$mode" >"$TMP/response-mode"
  if "$DOLTLITE" "$TMP/bad-response-$mode.db" \
      "SELECT dolt_clone('$URL');" >"$TMP/bad-response-$mode.out" 2>&1; then
    echo "FAIL: malformed $mode response framing was accepted"
    exit 1
  fi
done
: >"$TMP/response-mode"
echo "http remote strict response framing: PASS"

printf '%s\n' keepalive >"$TMP/response-mode"
: >"$TMP/connections"
: >"$TMP/requests"
result=$(DOLTLITE_HTTP_TIMEOUT_MS=1000 "$DOLTLITE" \
  "file:$TMP/lazy?mode=memory&cache=private&lazy_origin=1" \
  "SELECT dolt_clone('--lazy','$URL'); SELECT count(*) FROM dolt_log('main');" \
  2>&1 | tr -d '\r') || {
  echo "FAIL: persistent lazy read failed: $result"
  exit 1
}
if [ "$result" != $'0\n2' ]; then
  echo "FAIL: unexpected persistent lazy read result: $result"
  exit 1
fi
connections=$(wc -l <"$TMP/connections" | tr -d ' ')
requests=$(grep -c '/get-chunks$' "$TMP/requests" || true)
if [ "$connections" != "2" ] || [ "$requests" -lt 2 ]; then
  echo "FAIL: persistent lazy read used $connections connections for $requests chunk requests"
  exit 1
fi
echo "http remote persistent lazy reads: PASS"

printf '%s\n' stale >"$TMP/response-mode"
result=$(DOLTLITE_HTTP_TIMEOUT_MS=1000 "$DOLTLITE" \
  "file:$TMP/stale?mode=memory&cache=private&lazy_origin=1" \
  "SELECT dolt_clone('--lazy','$URL'); SELECT count(*) FROM dolt_log('main');" \
  2>&1 | tr -d '\r') || {
  echo "FAIL: stale persistent connection was not retried: $result"
  exit 1
}
if [ "$result" != $'0\n2' ]; then
  echo "FAIL: unexpected stale connection retry result: $result"
  exit 1
fi
echo "http remote stale read retry: PASS"

printf '%s\n' budget >"$TMP/response-mode"
python3 - "$DOLTLITE" "$TMP/deadline" "$URL" <<'PY'
import os
import subprocess
import sys
import time

doltlite, db_path, url = sys.argv[1:]
env = os.environ.copy()
env["DOLTLITE_HTTP_TIMEOUT_MS"] = "1000"
start = time.monotonic()
proc = subprocess.run(
    [
        doltlite,
        f"file:{db_path}?mode=memory&cache=private&lazy_origin=1",
        f"SELECT dolt_clone('--lazy','{url}'); "
        "SELECT count(*) FROM dolt_log('main');",
    ],
    env=env,
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    timeout=4,
    text=True,
)
elapsed = time.monotonic() - start
if proc.returncode == 0:
    print(f"FAIL: retry received a fresh timeout budget ({elapsed:.2f}s)")
    sys.exit(1)
if elapsed > 1.8:
    print(f"FAIL: logical request exceeded its timeout budget ({elapsed:.2f}s)")
    sys.exit(1)
PY
echo "http remote retry deadline: PASS"

printf '%s\n' chunked >"$TMP/response-mode"
: >"$TMP/connections"
: >"$TMP/requests"
result=$("$DOLTLITE" "$TMP/chunked-clone.db" \
  "SELECT dolt_clone('$URL'); SELECT count(*) FROM users;" \
  2>&1 | tr -d '\r') || {
  echo "FAIL: chunked clone failed: $result"
  exit 1
}
if [ "$result" != $'0\n3' ]; then
  echo "FAIL: unexpected chunked clone result: $result"
  exit 1
fi
result=$("$DOLTLITE" "$TMP/chunked-clone.db" \
  "INSERT INTO users VALUES(4,'dana'); SELECT dolt_commit('-Am','add dana'); SELECT dolt_push('origin','main');" \
  2>&1 | tr -d '\r') || {
  echo "FAIL: chunked push failed: $result"
  exit 1
}
echo "http remote chunked keep-alive clone/push: PASS"

printf '%s\n' interim100 >"$TMP/response-mode"
result=$("$DOLTLITE" "$TMP/interim-clone.db" \
  "SELECT dolt_clone('$URL'); SELECT count(*) FROM users;" \
  2>&1 | tr -d '\r') || {
  echo "FAIL: 100 Continue clone failed: $result"
  exit 1
}
if [ "$result" != $'0\n4' ]; then
  echo "FAIL: unexpected 100 Continue clone result: $result"
  exit 1
fi
echo "http remote 100 Continue keep-alive clone: PASS"

printf '%s\n' stale >"$TMP/response-mode"
result=$("$DOLTLITE" "$TMP/interim-clone.db" \
  "INSERT INTO users VALUES(5,'eve'); SELECT dolt_commit('-Am','add eve'); SELECT dolt_push('origin','main');" \
  2>&1 | tr -d '\r') || {
  echo "FAIL: stale keep-alive push failed: $result"
  exit 1
}
result=$("$DOLTLITE" "$TMP/stale-verify.db" \
  "SELECT dolt_clone('$URL'); SELECT count(*) FROM users;" \
  2>&1 | tr -d '\r') || {
  echo "FAIL: verify clone after stale push failed: $result"
  exit 1
}
if [ "$result" != $'0\n5' ]; then
  echo "FAIL: unexpected count after stale push: $result"
  exit 1
fi
echo "http remote stale keep-alive push: PASS"

printf '%s\n' 304-cl >"$TMP/response-mode"
python3 - "$DOLTLITE" "$TMP/not-modified.db" "$URL" <<'PY'
import os
import subprocess
import sys
import time

doltlite, db_path, url = sys.argv[1:]
env = os.environ.copy()
env["DOLTLITE_HTTP_TIMEOUT_MS"] = "3000"
start = time.monotonic()
proc = subprocess.run(
    [doltlite, db_path, f"SELECT dolt_clone('{url}');"],
    env=env,
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    timeout=6,
    text=True,
)
elapsed = time.monotonic() - start
if proc.returncode == 0:
    print("FAIL: 304 clone unexpectedly succeeded")
    sys.exit(1)
if elapsed > 1.5:
    print(f"FAIL: 304 Not Modified with Content-Length hung ({elapsed:.2f}s)")
    sys.exit(1)
PY
echo "http remote 304 Not Modified with Content-Length: PASS"

echo "http remote empty POST Content-Length: PASS"
