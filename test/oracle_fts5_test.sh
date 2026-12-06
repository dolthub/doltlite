#!/bin/bash

set -uo pipefail

source "$(dirname "$0")/lib/stock_oracle_common.sh"
stock_oracle_setup "$@" || exit 1

normalize() {
  tr -d '\r'
}

make_inserts() {
  local n="$1" first="${2:-1}"
  local i
  for i in $(seq "$first" "$((first+n-1))"); do
    echo "INSERT INTO chunks(rowid, content) VALUES($i, 'x');"
  done
}

echo "=== Oracle Tests: FTS5 virtual table ==="
echo ""

echo "--- FTS5 crisis-merge threshold ---"

SETUP="CREATE VIRTUAL TABLE chunks USING fts5(content, tokenize='unicode61');"

oracle "fts5_16_inserts_count" "$SETUP
$(make_inserts 16)
SELECT count(*) FROM chunks;"

oracle "fts5_16_inserts_match" "$SETUP
$(make_inserts 16)
SELECT count(*) FROM chunks WHERE chunks MATCH 'x';"

oracle "fts5_32_inserts_count" "$SETUP
$(make_inserts 32)
SELECT count(*) FROM chunks;"

oracle "fts5_64_inserts_count" "$SETUP
$(make_inserts 64)
SELECT count(*) FROM chunks;"

echo "--- FTS5 mixed scenarios ---"

oracle "fts5_insert_match_interleave" "$SETUP
$(make_inserts 15)
SELECT count(*) FROM chunks WHERE chunks MATCH 'x';
$(make_inserts 15 16)
SELECT count(*) FROM chunks WHERE chunks MATCH 'x';"

oracle "fts5_rebuild_after_16" "$SETUP
$(make_inserts 16)
INSERT INTO chunks(chunks) VALUES('rebuild');
SELECT count(*) FROM chunks;"

oracle "fts5_delete_after_16" "$SETUP
$(make_inserts 16)
DELETE FROM chunks WHERE rowid=8;
SELECT count(*) FROM chunks;"

stock_oracle_finish
