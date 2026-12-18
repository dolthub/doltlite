#!/bin/bash

# dolt_commit -S through the shell's signer. A stand-in program plays gpg, so
# the developer's keyring is never read or changed.

set -u

DOLTLITE="${1:-./doltlite}"
TMPROOT=$(mktemp -d)
trap "rm -rf $TMPROOT" EXIT
pass=0
fail=0
FAILED_NAMES=""

check() {
  local name="$1" expected="$2" actual="${3//$'\r'/}"
  if [ "$expected" = "$actual" ]; then
    pass=$((pass+1))
  else
    fail=$((fail+1))
    FAILED_NAMES="$FAILED_NAMES $name"
    echo "  FAIL: $name"
    echo "    expected: $expected"
    echo "    actual:   $actual"
  fi
}

check_match() {
  local name="$1" pattern="$2" actual="$3"
  case "$actual" in
    *"$pattern"*) pass=$((pass+1)) ;;
    *) fail=$((fail+1)); FAILED_NAMES="$FAILED_NAMES $name"
       echo "  FAIL: $name"; echo "    wanted: $pattern"; echo "    got:    $actual" ;;
  esac
}

SIGNER="$TMPROOT/signer.sh"
printf '%s\n' '#!/bin/sh' \
  'case " $* " in *" --verify "*) printf "CHECKED %s over %s bytes" "$(cat <&3)" "$(wc -c | tr -d " ")"; exit 1;; esac' \
  'key=""' \
  'while [ $# -gt 0 ]; do [ "$1" = "--local-user" ] && key="$2"; shift; done' \
  'printf "FAKESIG key=%s bytes=%s" "$key" "$(wc -c | tr -d " ")"' > "$SIGNER"
chmod +x "$SIGNER"
BROKEN="$TMPROOT/broken.sh"
printf '%s\n' '#!/bin/sh' 'cat >/dev/null' 'exit 3' > "$BROKEN"
chmod +x "$BROKEN"
WINDOWS=0
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    WINDOWS=1
    "${CC:-gcc}" -O1 -o "$TMPROOT/signer.exe" "$(dirname "$0")/commit_sign_standin.c" \
      || { echo "cannot build the stand-in signer"; exit 1; }
    cp "$TMPROOT/signer.exe" "$TMPROOT/broken.exe"
    SIGNER=$(cygpath -w "$TMPROOT/signer.exe")
    BROKEN=$(cygpath -w "$TMPROOT/broken.exe")
    ;;
esac

DB="$TMPROOT/a.db"
export DOLTLITE_GPG_PROGRAM="$SIGNER"

"$DOLTLITE" "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY); SELECT dolt_commit('-Am','unsigned');" >/dev/null 2>&1
out=$("$DOLTLITE" "$DB" "SELECT dolt_signature('HEAD') IS NULL;")
check "unsigned_commit_has_no_signature" "1" "$out"

"$DOLTLITE" "$DB" "INSERT INTO t VALUES(1); SELECT dolt_commit('-S','-am','signed');" >/dev/null 2>&1
out=$("$DOLTLITE" "$DB" "SELECT dolt_signature('HEAD') LIKE 'FAKESIG key= bytes=%', message FROM dolt_log LIMIT 1;")
check "S_signs_the_commit" "1|signed" "$out"

out=$("$DOLTLITE" "$DB" "SELECT dolt_signature('HEAD~1') IS NULL;")
check "parent_stays_unsigned" "1" "$out"

"$DOLTLITE" "$DB" "SELECT dolt_config('user.signingkey','ABC123'); INSERT INTO t VALUES(2); SELECT dolt_commit('--gpg-sign','-am','keyed');" >/dev/null 2>&1
out=$("$DOLTLITE" "$DB" "SELECT dolt_signature('HEAD') LIKE 'FAKESIG key=ABC123 bytes=%';")
check "signing_key_reaches_the_signer" "1" "$out"

before=$("$DOLTLITE" "$DB" "SELECT dolt_hashof('HEAD');")
out=$(DOLTLITE_GPG_PROGRAM="$BROKEN" "$DOLTLITE" "$DB" "INSERT INTO t VALUES(3); SELECT dolt_commit('-S','-am','nope');" 2>&1)
check_match "failed_signer_fails_the_commit" "did not produce a signature" "$out"
out=$("$DOLTLITE" "$DB" "SELECT dolt_hashof('HEAD'), count(*) FROM t;")
check "failed_signing_keeps_head_and_rows" "$before|3" "$out"

out=$(DOLTLITE_GPG_PROGRAM="$TMPROOT/missing" "$DOLTLITE" "$DB" "SELECT dolt_commit('-S','-am','nope');" 2>&1)
check_match "missing_signer_is_reported" "cannot run" "$out"
out=$("$DOLTLITE" "$DB" "SELECT dolt_hashof('HEAD');")
check "missing_signer_keeps_head" "$before" "$out"

"$DOLTLITE" "$DB" "SELECT dolt_commit('-am','later unsigned');" >/dev/null 2>&1
out=$("$DOLTLITE" "$DB" "SELECT dolt_signature('HEAD') IS NULL, count(*) FROM dolt_log;")
check "sign_flag_does_not_stick" "1|5" "$out"

"$DOLTLITE" "$DB" "SELECT dolt_gc();" >/dev/null 2>&1
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_log WHERE dolt_signature(commit_hash) IS NOT NULL;")
check "signatures_survive_gc" "2" "$out"

"$DOLTLITE" "$DB" "SELECT dolt_remote('add','origin','file://$TMPROOT/r.db'); SELECT dolt_push('origin','main');" >/dev/null 2>&1
"$DOLTLITE" "$TMPROOT/c.db" "SELECT dolt_clone('file://$TMPROOT/r.db');" >/dev/null 2>&1
out=$("$DOLTLITE" "$TMPROOT/c.db" "SELECT count(*) FROM dolt_log WHERE dolt_signature(commit_hash) LIKE 'FAKESIG%';")
check "signatures_survive_push_and_clone" "2" "$out"

K="$TMPROOT/k.db"
"$DOLTLITE" "$K" "CREATE TABLE t(id INTEGER PRIMARY KEY); SELECT dolt_config('user.signingkey','CONFIGKEY'); SELECT dolt_commit('-Am','flag key','-S','FLAGKEY'); INSERT INTO t VALUES(1); SELECT dolt_commit('-S','-am','config key');" >/dev/null 2>&1
out=$("$DOLTLITE" "$K" "SELECT dolt_signature('HEAD~1') LIKE 'FAKESIG key=FLAGKEY bytes=%', dolt_signature('HEAD') LIKE 'FAKESIG key=CONFIGKEY bytes=%';")
check "key_on_the_flag_wins_for_that_commit_only" "1|1" "$out"
out=$("$DOLTLITE" "$K" "SELECT message, signature LIKE 'CHECKED '||dolt_signature(commit_hash)||' over % bytes', length(signature)>0 FROM dolt_log WHERE message LIKE '%key' ORDER BY message; SELECT count(*) FROM dolt_log('HEAD') WHERE signature LIKE 'CHECKED FAKESIG key=CONFIGKEY%';")
check "dolt_log_signature_column" "config key|1|1
flag key|1|1
1" "$out"
out=$("$DOLTLITE" "$K" "SELECT count(*) FROM dolt_log WHERE signature LIKE '% over '||(SELECT min(substr(dolt_signature(commit_hash), instr(dolt_signature(commit_hash),'bytes=')+6)) FROM dolt_log WHERE message='config key')||' bytes' AND message='config key';")
check "verifier_gets_the_bytes_that_were_signed" "1" "$out"
out=$(DOLTLITE_GPG_PROGRAM="$TMPROOT/missing" "$DOLTLITE" "$K" "SELECT signature FROM dolt_log;" 2>&1)
check_match "missing_verifier_program_is_reported" "cannot run" "$out"
out=$(DOLTLITE_GPG_PROGRAM="$TMPROOT/missing" "$DOLTLITE" "$K" "SELECT count(*) FROM dolt_log; SELECT count(message) FROM dolt_log;" 2>&1)
check "unread_signature_column_runs_no_verifier" "3
3" "$out"
out=$("$DOLTLITE" "$DB" "SELECT signature FROM dolt_log WHERE message='unsigned';")
check "dolt_log_signature_empty_when_unsigned" "" "$out"

if [ "$WINDOWS" = 0 ]; then
  # More input than a pipe holds, to a program that never reads it, and to
  # one that fills its output first.
  P="$TMPROOT/pipe.db"
  EARLY="$TMPROOT/early.sh"
  printf '%s\n' '#!/bin/sh' 'exit 3' > "$EARLY"
  CHATTY="$TMPROOT/chatty.sh"
  printf '%s\n' '#!/bin/sh' 'head -c 300000 /dev/zero | tr "\000" a' 'cat >/dev/null' > "$CHATTY"
  chmod +x "$EARLY" "$CHATTY"
  "$DOLTLITE" "$P" "CREATE TABLE t(id INTEGER PRIMARY KEY); SELECT dolt_config('user.name', printf('%.*c', 60000, 'n'));" >/dev/null 2>&1
  out=$(DOLTLITE_GPG_PROGRAM="$EARLY" "$DOLTLITE" "$P" "SELECT dolt_commit('-S','-Am', printf('%.*c', 60000, 'm'));" 2>&1)
  check_match "signer_that_exits_unread_is_reported" "did not produce a signature" "$out"
  out=$(DOLTLITE_GPG_PROGRAM="$CHATTY" "$DOLTLITE" "$P" "SELECT length(dolt_commit('-S','-Am', printf('%.*c', 60000, 'm'))); SELECT length(dolt_signature('HEAD'));" 2>&1)
  check "signer_that_writes_before_reading_is_drained" "40
300000" "$out"
fi

if [ "$WINDOWS" = 1 ]; then
  printf '@echo FAKESIG\r\n' > "$TMPROOT/signer.cmd"
  out=$(DOLTLITE_GPG_PROGRAM="$(cygpath -w "$TMPROOT/signer.cmd")" "$DOLTLITE" "$K" "INSERT INTO t VALUES(9); SELECT dolt_commit('-S','-am','nope');" 2>&1)
  check_match "batch_file_signer_is_refused" "cannot run" "$out"
fi

echo
echo "doltlite_commit_sign: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
