#!/bin/bash

# A node keeps two-byte offset tables, widens them to four bytes only when its
# keys or values pass 64 KiB, and stores no table it can derive. Whichever
# shape a node takes has to depend on its contents alone.

set -u

DOLTLITE="${1:-./doltlite}"
TMPROOT=$(mktemp -d)
trap "rm -rf $TMPROOT" EXIT
pass=0
fail=0
FAILED_NAMES=""

check() {
  local name="$1" expected="$2" actual="$3"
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

check_lt() {
  local name="$1" limit="$2" actual="$3"
  case "$actual" in
    ''|*[!0-9]*) actual=-1 ;;
  esac
  if [ "$actual" -ge 0 ] && [ "$actual" -lt "$limit" ]; then
    pass=$((pass+1))
  else
    fail=$((fail+1))
    FAILED_NAMES="$FAILED_NAMES $name"
    echo "  FAIL: $name: $actual is not below $limit"
  fi
}

HASHES="SELECT dolt_hashof_table('w') || ' ' || dolt_hashof_table('r');"
SEED="
  CREATE TABLE w(k TEXT PRIMARY KEY, v) WITHOUT ROWID;
  CREATE TABLE r(a INTEGER PRIMARY KEY, b TEXT);
  CREATE INDEX rb ON r(b);
  INSERT INTO w SELECT 'key-'||value, 'v'||value FROM generate_series(1,300);
  INSERT INTO r SELECT value, 'b'||value FROM generate_series(1,300);"

DB="$TMPROOT/a.db"
"$DOLTLITE" "$DB" "$SEED" >/dev/null 2>&1
H0=$("$DOLTLITE" "$DB" "$HASHES" 2>&1)

check "oversized_keys_read_back" "301|101997|301|ok" \
  "$("$DOLTLITE" "$DB" "
    INSERT INTO w VALUES(printf('key-2%.*c',100000,'x'), 'big');
    INSERT INTO r VALUES(1000, printf('%.*c',100000,'y'));
    SELECT count(*), sum(length(k)) FROM w;
    SELECT count(*) FROM r INDEXED BY rb WHERE b>'a';
    PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"
check "oversized_keys_survive_reopen_and_edit" "101997|100000|ok" \
  "$("$DOLTLITE" "$DB" "
    UPDATE w SET v='changed' WHERE k='key-150';
    UPDATE w SET v='v150' WHERE k='key-150';
    SELECT sum(length(k)) FROM w;
    SELECT length(b) FROM r INDEXED BY rb WHERE b>'x';
    PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"
"$DOLTLITE" "$DB" "DELETE FROM w WHERE length(k)>1000; DELETE FROM r WHERE a=1000;" >/dev/null 2>&1
check "removing_oversized_keys_restores_the_hash" "$H0" "$("$DOLTLITE" "$DB" "$HASHES" 2>&1)"

check "values_emptied" "300|0|ok" \
  "$("$DOLTLITE" "$DB" "
    UPDATE w SET v='';
    SELECT count(*), sum(length(v)) FROM w;
    PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"
"$DOLTLITE" "$DB" "UPDATE w SET v='v'||substr(k,5);" >/dev/null 2>&1
check "refilling_values_restores_the_hash" "$H0" "$("$DOLTLITE" "$DB" "$HASHES" 2>&1)"

"$DOLTLITE" "$DB" "
  DELETE FROM w; DELETE FROM r;
  INSERT INTO w SELECT 'key-'||value, 'v'||value FROM generate_series(300,1,-1);
  INSERT INTO r SELECT value, 'b'||value FROM generate_series(300,1,-1);" >/dev/null 2>&1
check "reverse_insert_order_same_hash" "$H0" "$("$DOLTLITE" "$DB" "$HASHES" 2>&1)"

# One oversized key among many rows, added and removed one row at a time.
D2="$TMPROOT/b.db"
"$DOLTLITE" "$D2" "
  CREATE TABLE w(k TEXT PRIMARY KEY, v) WITHOUT ROWID;
  CREATE TABLE r(a INTEGER PRIMARY KEY, b TEXT);
  INSERT INTO w SELECT printf('k%06d',value), value FROM generate_series(1,20000);" >/dev/null 2>&1
H1=$("$DOLTLITE" "$D2" "$HASHES" 2>&1)
check "oversized_key_in_a_large_tree" "20001|ok" \
  "$("$DOLTLITE" "$D2" "
    INSERT INTO w VALUES(printf('k010000%.*c',70000,'z'), 0);
    INSERT INTO w VALUES('k010000a', 1);
    DELETE FROM w WHERE k='k010000a';
    SELECT count(*) FROM w;
    PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"
"$DOLTLITE" "$D2" "DELETE FROM w WHERE length(k)>100;" >/dev/null 2>&1
check "large_tree_hash_restored" "$H1" "$("$DOLTLITE" "$D2" "$HASHES" 2>&1)"

# 300,000 two-column rows and their index took 14.4 MB with four-byte tables.
D3="$TMPROOT/c.db"
"$DOLTLITE" "$D3" "
  CREATE TABLE t(a INTEGER PRIMARY KEY, b INT);
  INSERT INTO t SELECT value, value%1000 FROM generate_series(1,300000);
  CREATE INDEX tb ON t(b);
  SELECT dolt_commit('-Am','rows');
  SELECT dolt_gc();" >/dev/null 2>&1
check_lt "small_rows_stay_small" 12500000 "$(wc -c < "$D3" | tr -d ' ')"
check "small_rows_read_back" "300000|149850000|300|ok" \
  "$("$DOLTLITE" "$D3" "
    SELECT count(*), sum(b) FROM t;
    SELECT count(*) FROM t INDEXED BY tb WHERE b=7;
    PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"

echo
echo "doltlite_node_layout: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
