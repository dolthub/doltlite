#!/usr/bin/env bash
set -euo pipefail
. "$(dirname "$0")/lib/stop_process.sh"

build_dir="${1:-.}"
cd "$build_dir"

cc_bin="${CC:-cc}"
remotesrv="${REMOTESRV:-./doltlite-remotesrv}"
if [ ! -f ./sqlite3.c ] || [ ! -f ./sqlite3.h ]; then
  echo "SKIP: sqlite3.c/sqlite3.h not found in $PWD"
  exit 0
fi
if [ ! -x "$remotesrv" ]; then
  echo "SKIP: doltlite-remotesrv not found at $remotesrv"
  exit 0
fi
if ! command -v openssl >/dev/null 2>&1; then
  echo "SKIP: openssl not available"
  exit 0
fi

for source in ssl_tls13_client.c ssl_tls13_generic.c ssl_tls13_keys.c threading.c; do
  if ! grep -q "Begin file $source" ./sqlite3.c; then
    echo "FAIL: TLS 1.3 / threading source missing from amalgamation: $source"
    exit 1
  fi
done

tmp="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-amalg-https.XXXXXX")"
srv_pid=""
cleanup() {
  if [ -n "$srv_pid" ]; then
    stop_process "$srv_pid" 2>/dev/null || true
    wait "$srv_pid" 2>/dev/null || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT

probe_libs=(-lz -lpthread -lm)
case "$(uname -s)" in
  Linux*) probe_libs+=(-ldl) ;;
  MINGW*|MSYS*|CYGWIN*) probe_libs+=(-lws2_32 -lbcrypt -lcrypt32) ;;
esac

probe="${DOLTLITE_AMALG_HTTP_PROBE:-}"
if [ -z "$probe" ]; then
  probe="$tmp/amalg_https_probe"
  case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*) probe="${probe}.exe" ;;
  esac
  "$cc_bin" -Wno-comment -I. ../test/amalgamation_http_probe.c \
    ./sqlite3.c "${probe_libs[@]}" -o "$probe"
fi
if [ ! -x "$probe" ]; then
  echo "FAIL: amalgamation HTTPS probe not found at $probe"
  exit 1
fi

openssl_key="$tmp/key.pem"
openssl_cert="$tmp/cert.pem"
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    openssl_key="$(cygpath -w "$openssl_key")"
    openssl_cert="$(cygpath -w "$openssl_cert")"
    MSYS2_ARG_CONV_EXCL='*' openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
      -keyout "$openssl_key" -out "$openssl_cert" \
      -subj "/CN=localhost" \
      -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" >/dev/null 2>&1
    ;;
  *)
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
      -keyout "$openssl_key" -out "$openssl_cert" \
      -subj "/CN=localhost" \
      -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" >/dev/null 2>&1
    ;;
esac

mkdir -p "$tmp/srv"
"$remotesrv" --cert "$tmp/cert.pem" --key "$tmp/key.pem" \
  -p 0 --bind 127.0.0.1 "$tmp/srv" >"$tmp/srv.log" 2>&1 &
srv_pid=$!

port=""
for _ in $(seq 1 50); do
  port="$(sed -n 's#.*://127.0.0.1:\([0-9][0-9]*\).*#\1#p' "$tmp/srv.log" | head -1)"
  [ -n "$port" ] && break
  sleep 0.1
done
if [ -z "$port" ]; then
  echo "FAIL: HTTPS server did not start"
  cat "$tmp/srv.log"
  exit 1
fi

DOLTLITE_CA_FILE="$tmp/cert.pem" DOLTLITE_CREDS_DIR="$tmp/creds" \
  "$probe" "$tmp/src.db" "$tmp/clone.db" \
  "https://localhost:$port/repo.db"

# Verify amalgamation MbedTLS threading and PSA key slot configuration.
cat >"$tmp/mbedtls_cfg_check.c" <<'EOF'
#include "sqlite3.c"
#if !defined(MBEDTLS_PSA_KEY_SLOT_COUNT) || MBEDTLS_PSA_KEY_SLOT_COUNT < 256
#error "MBEDTLS_PSA_KEY_SLOT_COUNT must be >= 256"
#endif
#if defined(EXPECT_THREADING)
#if !defined(MBEDTLS_THREADING_C) || !defined(MBEDTLS_THREADING_PTHREAD)
#error "expected MBEDTLS_THREADING_C and MBEDTLS_THREADING_PTHREAD in threadsafe POSIX amalgamation"
#endif
#else
#if defined(MBEDTLS_THREADING_C) || defined(MBEDTLS_THREADING_PTHREAD)
#error "expected MBEDTLS_THREADING_C/PTHREAD disabled"
#endif
#endif
int mbedtls_cfg_check_ok(void) { return MBEDTLS_PSA_KEY_SLOT_COUNT; }
EOF
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    "$cc_bin" -Wno-comment -I. -DSQLITE_THREADSAFE=1 \
      -c "$tmp/mbedtls_cfg_check.c" -o "$tmp/mbedtls_cfg_check.o"
    ;;
  *)
    "$cc_bin" -Wno-comment -I. -DSQLITE_THREADSAFE=1 -DEXPECT_THREADING=1 \
      -c "$tmp/mbedtls_cfg_check.c" -o "$tmp/mbedtls_cfg_check_mt.o"
    "$cc_bin" -Wno-comment -I. -DSQLITE_THREADSAFE=0 \
      -c "$tmp/mbedtls_cfg_check.c" -o "$tmp/mbedtls_cfg_check_st.o"
    ;;
esac

# Verify >16 concurrent TLS 1.3 connections do not exhaust PSA key slots.
if command -v python3 >/dev/null 2>&1; then
  python3 - "$port" "$tmp/cert.pem" <<'PY'
import concurrent.futures
import socket
import ssl
import sys
import time

port = int(sys.argv[1])
cafile = sys.argv[2]
n_conns = 24

ctx = ssl.create_default_context(cafile=cafile)
if hasattr(ssl, "TLSVersion"):
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3

connect_secs = []

def open_conn(_):
    start = time.monotonic()
    raw = socket.create_connection(("127.0.0.1", port), timeout=10)
    connect_secs.append(time.monotonic() - start)
    tls = ctx.wrap_socket(raw, server_hostname="localhost")
    return tls

conns = []
try:
    with concurrent.futures.ThreadPoolExecutor(max_workers=n_conns) as ex:
        conns = list(ex.map(open_conn, range(n_conns)))
    assert len(conns) == n_conns, f"expected {n_conns} TLS connections, got {len(conns)}"
    # A loopback connect is instant unless the listen queue overflowed and the
    # kernel made the client retry, which takes at least a second.
    assert max(connect_secs) < 0.9, f"a TCP connect waited {max(connect_secs):.2f}s for the listen queue"
    for tls in conns:
        tls.sendall(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        resp = tls.recv(256)
        assert resp.startswith(b"HTTP/1.1 "), f"unexpected response: {resp!r}"
finally:
    for tls in conns:
        try:
            tls.close()
        except Exception:
            pass
PY
fi

echo "amalgamation TLS 1.3 HTTPS remote: PASS"
