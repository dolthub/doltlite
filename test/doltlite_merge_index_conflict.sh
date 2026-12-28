#!/bin/bash

set -u
. "$(dirname "$0")/lib/doltlite_test_common.sh"

TMPROOT="$DLTEST_TMPDIR"

DB="$TMPROOT/ours.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v=2 WHERE id=1;
INSERT INTO t VALUES(2,20);
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
UPDATE t SET v=3 WHERE id=1;
INSERT INTO t VALUES(3,30);
SELECT dolt_commit('-A','-m','main');
BEGIN;
SELECT dolt_merge('feat');
SELECT dolt_conflicts_resolve('--ours','t');
SELECT dolt_commit('-A','-m','resolved');
COMMIT;
EOF
out=$("$DOLTLITE" "$DB" "SELECT id || '|' || v FROM t ORDER BY id;")
dltest_assert_equal "ours_table_state" "$out" "1|3
2|20
3|30"
out=$("$DOLTLITE" "$DB" "SELECT id || '|' || v FROM t INDEXED BY iv WHERE v > 0 ORDER BY v;")
dltest_assert_equal "ours_iv_three_rows" "$out" "1|3
2|20
3|30"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t INDEXED BY iv WHERE v > 0;")
dltest_assert_equal "ours_iv_count_matches" "$out" "3"

DB="$TMPROOT/theirs.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v=2 WHERE id=1;
INSERT INTO t VALUES(2,20);
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
UPDATE t SET v=3 WHERE id=1;
INSERT INTO t VALUES(3,30);
SELECT dolt_commit('-A','-m','main');
BEGIN;
SELECT dolt_merge('feat');
SELECT dolt_conflicts_resolve('--theirs','t');
SELECT dolt_commit('-A','-m','resolved');
COMMIT;
EOF
out=$("$DOLTLITE" "$DB" "SELECT id || '|' || v FROM t ORDER BY id;")
dltest_assert_equal "theirs_table_state" "$out" "1|2
2|20
3|30"
out=$("$DOLTLITE" "$DB" "SELECT id || '|' || v FROM t INDEXED BY iv WHERE v > 0 ORDER BY v;")
dltest_assert_equal "theirs_iv_three_rows" "$out" "1|2
2|20
3|30"

DB="$TMPROOT/clean.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,20);
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,30);
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT id || '|' || v FROM t INDEXED BY iv WHERE v > 0 ORDER BY v;")
dltest_assert_equal "clean_merge_iv_complete" "$out" "1|1
2|20
3|30"

DB="$TMPROOT/explicit_ipk_index.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, score INT NOT NULL);
CREATE INDEX score_id ON t(score,id);
CREATE INDEX id_score ON t(id,score);
CREATE UNIQUE INDEX unique_score_id ON t(score,id);
CREATE INDEX expression_id ON t((score+1),id);
INSERT INTO t VALUES(1,1),(2,2),(3,3);
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','feature');
UPDATE t SET score=101 WHERE id=1;
DELETE FROM t WHERE id=3;
INSERT INTO t VALUES(4,104);
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET score=202 WHERE id=2;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
EOF
out=$("$DOLTLITE" "$DB" "SELECT group_concat(id || ':' || score, ',') FROM (SELECT * FROM t NOT INDEXED ORDER BY id);")
dltest_assert_equal "explicit_ipk_table_rows" "$out" "1:101,2:202,4:104"
out=$("$DOLTLITE" "$DB" "SELECT group_concat(id || ':' || score, ',') FROM (SELECT * FROM t INDEXED BY score_id WHERE score>0 ORDER BY score,id);")
dltest_assert_equal "explicit_ipk_score_index_rows" "$out" "1:101,4:104,2:202"
out=$("$DOLTLITE" "$DB" "SELECT group_concat(id || ':' || score, ',') FROM (SELECT * FROM t INDEXED BY id_score WHERE id>0 ORDER BY id,score);")
dltest_assert_equal "explicit_ipk_leading_index_rows" "$out" "1:101,2:202,4:104"
out=$("$DOLTLITE" "$DB" "SELECT group_concat(id || ':' || score, ',') FROM (SELECT * FROM t INDEXED BY unique_score_id WHERE score>0 ORDER BY score,id);")
dltest_assert_equal "explicit_ipk_unique_index_rows" "$out" "1:101,4:104,2:202"
out=$("$DOLTLITE" "$DB" "SELECT group_concat(id || ':' || score, ',') FROM (SELECT * FROM t INDEXED BY expression_id WHERE score+1>0 ORDER BY score+1,id);")
dltest_assert_equal "explicit_ipk_expression_index_rows" "$out" "1:101,4:104,2:202"
out=$("$DOLTLITE" "$DB" "PRAGMA integrity_check;")
dltest_assert_equal "explicit_ipk_index_integrity" "$out" "ok"

DB="$TMPROOT/twoidx.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
CREATE INDEX iv ON t(v);
CREATE INDEX iw ON t(w);
INSERT INTO t VALUES(1,1,10);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v=2, w=20 WHERE id=1;
INSERT INTO t VALUES(2,200,2000);
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
UPDATE t SET v=3, w=30 WHERE id=1;
INSERT INTO t VALUES(3,300,3000);
SELECT dolt_commit('-A','-m','main');
BEGIN;
SELECT dolt_merge('feat');
SELECT dolt_conflicts_resolve('--ours','t');
SELECT dolt_commit('-A','-m','resolved');
COMMIT;
EOF
out=$("$DOLTLITE" "$DB" "SELECT id || '|' || v FROM t INDEXED BY iv WHERE v > 0 ORDER BY v;")
dltest_assert_equal "two_idx_iv" "$out" "1|3
2|200
3|300"
out=$("$DOLTLITE" "$DB" "SELECT id || '|' || w FROM t INDEXED BY iw WHERE w > 0 ORDER BY w;")
dltest_assert_equal "two_idx_iw" "$out" "1|30
2|2000
3|3000"

DB="$TMPROOT/delmod.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
DELETE FROM t WHERE id=1;
SELECT dolt_commit('-A','-m','feat-delete');
SELECT dolt_checkout('main');
UPDATE t SET v=3 WHERE id=1;
SELECT dolt_commit('-A','-m','main-update');
BEGIN;
SELECT dolt_merge('feat');
SELECT dolt_conflicts_resolve('--ours','t');
SELECT dolt_commit('-A','-m','resolved');
COMMIT;
EOF
out=$("$DOLTLITE" "$DB" "SELECT id || '|' || v FROM t INDEXED BY iv WHERE v > 0 ORDER BY v;")
dltest_assert_equal "delmod_iv_one_row" "$out" "1|3"

DB="$TMPROOT/index_vs_table_drop.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE keep(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
CREATE INDEX iv ON t(v);
SELECT dolt_commit('-A','-m','main-index');
EOF
"$DOLTLITE" "$DB/feat" <<'EOF' >/dev/null 2>&1
DROP TABLE t;
CREATE TABLE added(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','feat-drop');
EOF
out=$("$DOLTLITE" "$DB" <<'EOF' 2>/dev/null | tail -1
BEGIN;
SELECT dolt_merge('feat');
SELECT (SELECT count(*) FROM dolt_schema_conflicts) || '|' ||
       (SELECT count(*) FROM dolt_status WHERE status='schema conflict') || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='t') || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='added');
ROLLBACK;
EOF
)
dltest_assert_equal "added_index_vs_table_drop_conflicts" "$out" "1|1|1|1"

DB="$TMPROOT/table_drop_vs_index.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE keep(id INTEGER PRIMARY KEY);
CREATE TABLE obsolete(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
DROP TABLE t;
CREATE TABLE added(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','main-drop');
EOF
"$DOLTLITE" "$DB/feat" <<'EOF' >/dev/null 2>&1
DROP TABLE obsolete;
CREATE INDEX iv ON t(v);
SELECT dolt_commit('-A','-m','feat-index');
EOF
out=$("$DOLTLITE" "$DB" <<'EOF' 2>/dev/null | tail -1
BEGIN;
SELECT dolt_merge('feat');
SELECT (SELECT count(*) FROM dolt_schema_conflicts) || '|' ||
       (SELECT count(*) FROM dolt_status WHERE status='schema conflict') || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='t') || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='added') || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='obsolete');
ROLLBACK;
EOF
)
dltest_assert_equal "table_drop_vs_added_index_conflicts" "$out" "1|1|0|1|0"

DB="$TMPROOT/index_on_conflicted_add.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT, c1 TEXT);
CREATE TABLE kv(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('src');
CREATE TABLE ours_only(id INTEGER PRIMARY KEY, payload TEXT, c2 TEXT);
CREATE TABLE shared_name(id INTEGER PRIMARY KEY, payload TEXT, c3 TEXT);
CREATE INDEX idx_t ON t(payload);
CREATE INDEX idx_ours_1 ON shared_name(payload);
CREATE INDEX idx_ours_2 ON shared_name(payload);
SELECT dolt_commit('-A','-m','ours');
EOF
"$DOLTLITE" "$DB/src" <<'EOF' >/dev/null 2>&1
DROP TABLE t;
CREATE TABLE shared_name(id INTEGER PRIMARY KEY, payload TEXT);
CREATE TABLE theirs_only(id INTEGER PRIMARY KEY, payload TEXT);
CREATE INDEX idx_theirs ON shared_name(payload);
SELECT dolt_commit('-A','-m','theirs');
EOF
out=$("$DOLTLITE" "$DB" <<'EOF' 2>/dev/null | tail -1
BEGIN;
SELECT dolt_merge('src');
SELECT (SELECT count(*) FROM dolt_schema_conflicts) || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='idx_theirs') || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='idx_t');
ROLLBACK;
EOF
)
dltest_assert_equal "source_index_on_conflicted_table_is_not_adopted" "$out" "2|0|1"

DB="$TMPROOT/rename_vs_drop.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE first(id INTEGER PRIMARY KEY);
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
DROP TABLE first;
ALTER TABLE t RENAME TO renamed;
SELECT dolt_commit('-A','-m','rename');
EOF
"$DOLTLITE" "$DB/feat" <<'EOF' >/dev/null 2>&1
DROP TABLE t;
CREATE TABLE replacement(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','drop-add');
EOF
# As in Dolt, the renamed table comes back beside the one that replaced it.
out=$("$DOLTLITE" "$DB/feat" "SELECT dolt_cherry_pick('main');" 2>/dev/null)
rc=$?
dltest_assert_equal "rename_vs_drop_cherry_pick_applies" "$rc" "0"
out=$("$DOLTLITE" "$DB/feat" \
  "SELECT group_concat(name, ',') FROM (SELECT name FROM sqlite_schema WHERE name IN ('first','t','renamed','iv','replacement') ORDER BY name);")
dltest_assert_equal "rename_vs_drop_keeps_renamed" "$out" "iv,renamed,replacement"
out=$("$DOLTLITE" "$DB/feat" \
  "SELECT (SELECT count(*) FROM dolt_status) || '|' || (SELECT message FROM dolt_log LIMIT 1) || '|' || (SELECT v FROM renamed WHERE id=1) || '|' || (SELECT * FROM (PRAGMA_integrity_check));")
dltest_assert_equal "rename_vs_drop_commits_rename" "$out" "0|rename|1|ok"

DB="$TMPROOT/index_drop_vs_parent_rename.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE dropme(id INTEGER PRIMARY KEY);
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
DROP TABLE dropme;
ALTER TABLE t RENAME TO renamed;
SELECT dolt_commit('-A','-m','drop-and-rename');
EOF
"$DOLTLITE" "$DB/feat" <<'EOF' >/dev/null 2>&1
DROP INDEX iv;
SELECT dolt_commit('-A','-m','drop-index');
EOF
out=$("$DOLTLITE" "$DB/feat" <<'EOF' 2>"$TMPROOT/parent-rename.err" | tail -1
BEGIN;
SELECT dolt_cherry_pick('main');
SELECT (SELECT count(*) FROM dolt_status WHERE status='schema conflict') || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='t') || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='renamed') || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='iv') || '|' ||
       (SELECT count(*) FROM sqlite_schema WHERE name='dropme') || '|' ||
       (SELECT count(*) FROM dolt_status) || '|' ||
       (SELECT message FROM dolt_log LIMIT 1);
ROLLBACK;
EOF
)
dltest_assert_equal "index_drop_vs_parent_rename_keeps_state" "$out" "0|1|0|0|1|0|drop-index"
dltest_assert_equal "index_drop_vs_parent_rename_refuses" "$(grep -c 'cannot apply: schema conflicts detected' "$TMPROOT/parent-rename.err")" "1"

DB="$TMPROOT/index_retarget_to_divergent_rename.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE a(id INTEGER PRIMARY KEY, payload TEXT, n INT);
CREATE TABLE b(id INTEGER PRIMARY KEY, payload TEXT, n INT);
CREATE INDEX i1 ON b(payload);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
ALTER TABLE a RENAME TO ours_a;
DROP TABLE b;
SELECT dolt_commit('-A','-m','ours');
EOF
"$DOLTLITE" "$DB/feat" <<'EOF' >/dev/null 2>&1
ALTER TABLE a RENAME TO theirs_a;
ALTER TABLE theirs_a ADD COLUMN extra TEXT;
DROP TABLE b;
CREATE INDEX i1 ON theirs_a(payload);
CREATE INDEX i2 ON theirs_a(payload);
SELECT dolt_commit('-A','-m','theirs');
EOF
out=$("$DOLTLITE" "$DB" <<'EOF' 2>/dev/null | tail -1
BEGIN;
SELECT dolt_merge('feat');
SELECT (SELECT coalesce(sum(num_conflicts),0) FROM dolt_conflicts) || '|' ||
       (SELECT group_concat(name, ',') FROM
          (SELECT name FROM sqlite_schema
           WHERE name IN ('ours_a','theirs_a','i1','i2') ORDER BY name));
ROLLBACK;
EOF
)
dltest_assert_equal "retarget_to_divergent_rename_keeps_index_catalog_valid" "$out" "0|i1,i2,ours_a,theirs_a"

DB="$TMPROOT/index_on_excluded_rename.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE a(id INTEGER PRIMARY KEY, payload TEXT);
CREATE TABLE c(id INTEGER PRIMARY KEY, payload TEXT);
CREATE INDEX ic ON c(payload);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
ALTER TABLE a RENAME TO ours_a;
DROP INDEX ic;
SELECT dolt_commit('-A','-m','ours');
EOF
"$DOLTLITE" "$DB/feat" <<'EOF' >/dev/null 2>&1
ALTER TABLE a RENAME TO theirs_a;
DROP TABLE c;
CREATE INDEX ic ON theirs_a(payload);
CREATE INDEX incoming_new ON theirs_a(payload);
SELECT dolt_commit('-A','-m','theirs');
EOF
out=$("$DOLTLITE" "$DB" <<'EOF' 2>/dev/null | tail -1
BEGIN;
SELECT dolt_merge('feat');
SELECT (SELECT count(*) FROM dolt_schema_conflicts) || '|' ||
       (SELECT group_concat(name, ',') FROM
          (SELECT name FROM sqlite_schema ORDER BY name));
ROLLBACK;
EOF
)
dltest_assert_equal "index_on_excluded_rename_is_not_adopted" "$out" "1|c,ours_a"

# Index delta for a cell-wise merge must key against ours, not base.
DB="$TMPROOT/cellmerge.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(pk INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT);
CREATE INDEX iab ON t(a,b);
CREATE INDEX iabc ON t(a,b,c);
INSERT INTO t VALUES(1,'a0','b0','c0'),(2,'p0','q0','r0');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET b='b1' WHERE pk=1;
UPDATE t SET b='q1' WHERE pk=2;
SELECT dolt_commit('-A','-m','theirs');
SELECT dolt_checkout('main');
UPDATE t SET a='a1' WHERE pk=1;
UPDATE t SET a='p1' WHERE pk=2;
SELECT dolt_commit('-A','-m','ours');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT group_concat(pk||':'||a||':'||b,' ') FROM (SELECT pk,a,b FROM t NOT INDEXED ORDER BY pk);")
dltest_assert_equal "cellmerge_table_scan_rows" "$out" "1:a1:b1 2:p1:q1"
out=$("$DOLTLITE" "$DB" "SELECT group_concat(pk||':'||a||':'||b,' ') FROM (SELECT pk,a,b FROM t INDEXED BY iab WHERE a>='' ORDER BY a,b,pk);")
dltest_assert_equal "cellmerge_composite_index_has_no_stale_entry" "$out" "1:a1:b1 2:p1:q1"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM (SELECT pk FROM t INDEXED BY iab WHERE a>='');")
dltest_assert_equal "cellmerge_composite_index_count" "$out" "2"
out=$("$DOLTLITE" "$DB" "SELECT group_concat(pk||':'||a||':'||b||':'||c,' ') FROM (SELECT pk,a,b,c FROM t INDEXED BY iabc WHERE a>='' ORDER BY a,b,c,pk);")
dltest_assert_equal "cellmerge_three_col_index_has_no_stale_entry" "$out" "1:a1:b1:c0 2:p1:q1:r0"
out=$("$DOLTLITE" "$DB" "SELECT pk||':'||a||':'||b FROM t INDEXED BY iab WHERE a='a1';")
dltest_assert_equal "cellmerge_index_seek_serves_merged_row_only" "$out" "1:a1:b1"

PRE=$("$DOLTLITE" "$DB" "SELECT group_concat(pk||':'||a||':'||b,' ') FROM (SELECT pk,a,b FROM t INDEXED BY iab WHERE a>='' ORDER BY a,b,pk);")
"$DOLTLITE" "$DB" "REINDEX iab;" >/dev/null 2>&1
POST=$("$DOLTLITE" "$DB" "SELECT group_concat(pk||':'||a||':'||b,' ') FROM (SELECT pk,a,b FROM t INDEXED BY iab WHERE a>='' ORDER BY a,b,pk);")
dltest_assert_equal "cellmerge_index_matches_full_rebuild" "$PRE" "$POST"

DB="$TMPROOT/cellmerge_pick.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(pk INTEGER PRIMARY KEY, a TEXT, b TEXT);
CREATE INDEX iab ON t(a,b);
INSERT INTO t VALUES(1,'a0','b0');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET b='b1' WHERE pk=1;
SELECT dolt_commit('-A','-m','theirs');
SELECT dolt_checkout('main');
UPDATE t SET a='a1' WHERE pk=1;
SELECT dolt_commit('-A','-m','ours');
SELECT dolt_cherry_pick('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT group_concat(pk||':'||a||':'||b,' ') FROM (SELECT pk,a,b FROM t NOT INDEXED ORDER BY pk);")
dltest_assert_equal "cherry_pick_cellmerge_table_scan_rows" "$out" "1:a1:b1"
out=$("$DOLTLITE" "$DB" "SELECT group_concat(pk||':'||a||':'||b,' ') FROM (SELECT pk,a,b FROM t INDEXED BY iab WHERE a>='' ORDER BY a,b,pk);")
dltest_assert_equal "cherry_pick_cellmerge_index_has_no_stale_entry" "$out" "1:a1:b1"

# Rename vs drop keeps the table and its index.
for direction in theirs ours; do
  DB="$TMPROOT/rename_over_drop_$direction.db"
  rm -rf "$DB"
  if [ "$direction" = theirs ]; then ren=feat; drp=main; else ren=main; drp=feat; fi
  "$DOLTLITE" "$DB" <<EOF >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE INDEX i_v ON t(v);
INSERT INTO t VALUES(1,'a'),(2,'b');
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('$ren');
ALTER TABLE t RENAME TO t2;
SELECT dolt_commit('-Am','rename');
SELECT dolt_checkout('$drp');
DROP TABLE t;
SELECT dolt_commit('-Am','drop');
SELECT dolt_checkout('main');
EOF
  if [ "$direction" = theirs ]; then merge_from=feat; else merge_from=feat; fi
  out=$("$DOLTLITE" "$DB" "SELECT length(dolt_merge('$merge_from'));" 2>/dev/null)
  dltest_assert_equal "rename_over_drop_${direction}_merge_clean" "$out" "40"
  out=$("$DOLTLITE" "$DB" \
    "SELECT (SELECT count(*) FROM t2) || '|' ||
            (SELECT group_concat(name,',') FROM (SELECT name FROM sqlite_schema WHERE type='index' AND name NOT LIKE 'sqlite_%' ORDER BY name)) || '|' ||
            (SELECT * FROM pragma_integrity_check LIMIT 1);" 2>/dev/null)
  dltest_assert_equal "rename_over_drop_${direction}_keeps_table" "$out" "2|i_v|ok"
done

# Dual rename is delete+add; both tables stay.
DB="$TMPROOT/rename_vs_rename.db"; rm -rf "$DB"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME TO theirs_t;
SELECT dolt_commit('-Am','theirs rename');
SELECT dolt_checkout('main');
ALTER TABLE t RENAME TO ours_t;
SELECT dolt_commit('-Am','ours rename');
EOF
out=$("$DOLTLITE" "$DB" "SELECT length(dolt_merge('feat'));" 2>/dev/null)
dltest_assert_equal "rename_vs_rename_merge_clean" "$out" "40"
out=$("$DOLTLITE" "$DB" \
  "SELECT (SELECT group_concat(name,',') FROM (SELECT name FROM sqlite_master WHERE type='table' AND name IN ('ours_t','theirs_t','t') ORDER BY name)) || '|' ||
          (SELECT count(*) FROM ours_t) || '|' ||
          (SELECT count(*) FROM theirs_t) || '|' ||
          (SELECT coalesce(sum(num_conflicts),0) FROM dolt_conflicts);" 2>/dev/null)
dltest_assert_equal "rename_vs_rename_keeps_both_tables" "$out" "ours_t,theirs_t|1|1|0"

DB="$TMPROOT/indexed_rename_vs_rename.db"; rm -rf "$DB"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE a(id INTEGER PRIMARY KEY, payload TEXT);
CREATE TABLE b(id INTEGER PRIMARY KEY, payload TEXT);
CREATE INDEX i1 ON a(payload);
CREATE INDEX i2 ON b(payload);
INSERT INTO a VALUES(1,'a');
INSERT INTO b VALUES(2,'b');
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE a RENAME TO theirs_a;
SELECT dolt_commit('-Am','theirs rename');
SELECT dolt_checkout('main');
ALTER TABLE a RENAME TO ours_a;
SELECT dolt_commit('-Am','ours rename');
EOF
out=$("$DOLTLITE" "$DB" "SELECT coalesce(length(dolt_merge('feat')), 'null');")
dltest_assert_equal "indexed_rename_vs_rename_merge_clean" "$out" "40"
out=$("$DOLTLITE" "$DB" \
  "SELECT (SELECT group_concat(name,',') FROM (SELECT name FROM sqlite_master WHERE type='table' AND name IN ('ours_a','theirs_a') ORDER BY name)) || '|' ||
          (SELECT group_concat(name || ':' || tbl_name,',') FROM (SELECT name,tbl_name FROM sqlite_master WHERE type='index' AND name IN ('i1','i2') ORDER BY name)) || '|' ||
          (SELECT * FROM pragma_integrity_check LIMIT 1);" 2>/dev/null)
dltest_assert_equal "indexed_rename_vs_rename_keeps_catalog_valid" "$out" "ours_a,theirs_a|i1:ours_a,i2:b|ok"

theirs_index_base() {
  "$DOLTLITE" "$1" <<EOF >/dev/null 2>&1
CREATE TABLE t(id $2 PRIMARY KEY, c1);
INSERT INTO t VALUES($3, 2),($4, 3);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
UPDATE t SET c1=$5 WHERE id=$3;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('f');
CREATE INDEX x_t ON t(c1);
UPDATE t SET c1=$6 WHERE id=$3;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
EOF
}

DB="$TMPROOT/theirs_index_conflicted.db"
theirs_index_base "$DB" INTEGER 1 2 9 7
out=$("$DOLTLITE" "$DB" <<'EOF' 2>/dev/null
BEGIN;
SELECT dolt_merge('f');
SELECT group_concat(id||':'||c1) FROM (SELECT id, c1 FROM t INDEXED BY x_t WHERE c1 IS NOT NULL ORDER BY id);
SELECT * FROM pragma_integrity_check;
EOF
)
dltest_assert_equal "theirs_index_conflicted_merge_matches_rows" "$out" "1:9,2:3
ok"

DB="$TMPROOT/theirs_index_resolve_ours.db"
theirs_index_base "$DB" INTEGER 1 2 9 7
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
BEGIN;
SELECT dolt_merge('f');
SELECT dolt_conflicts_resolve('--ours','t');
SELECT dolt_commit('-Am','resolved ours');
EOF
out=$("$DOLTLITE" "$DB" "SELECT message FROM dolt_log LIMIT 1;
SELECT count(*) FROM t WHERE c1=9;
SELECT count(*) FROM t WHERE c1=7;
SELECT * FROM pragma_integrity_check;" 2>/dev/null)
dltest_assert_equal "theirs_index_resolve_ours" "$out" "resolved ours
1
0
ok"

DB="$TMPROOT/theirs_index_resolve_theirs.db"
theirs_index_base "$DB" INTEGER 1 2 9 7
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
BEGIN;
SELECT dolt_merge('f');
SELECT dolt_conflicts_resolve('--theirs','t');
SELECT dolt_commit('-Am','resolved theirs');
EOF
out=$("$DOLTLITE" "$DB" "SELECT message FROM dolt_log LIMIT 1;
SELECT count(*) FROM t WHERE c1=9;
SELECT count(*) FROM t WHERE c1=7;
SELECT * FROM pragma_integrity_check;" 2>/dev/null)
dltest_assert_equal "theirs_index_resolve_theirs" "$out" "resolved theirs
0
1
ok"

DB="$TMPROOT/theirs_index_text_pk.db"
theirs_index_base "$DB" TEXT "'k0'" "'k1'" 9.5 NULL
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
BEGIN;
SELECT dolt_merge('f');
SELECT dolt_conflicts_resolve('--ours','t');
SELECT dolt_commit('-Am','resolved ours');
EOF
out=$("$DOLTLITE" "$DB" "SELECT quote(id) FROM t INDEXED BY x_t WHERE c1=9.5;
SELECT count(*) FROM t INDEXED BY x_t WHERE c1 IS NULL;
SELECT * FROM pragma_integrity_check;" 2>/dev/null)
dltest_assert_equal "theirs_index_text_pk_resolve_ours" "$out" "'k0'
0
ok"

DB="$TMPROOT/renumbered_dual_rename.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, r REAL);
CREATE UNIQUE INDEX t_p ON t(a) WHERE a IS NOT NULL;
CREATE INDEX t_r ON t(r);
INSERT INTO t VALUES(1,1,1.5),(2,2,2.5);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
CREATE TABLE a0(x);
ALTER TABLE t RENAME COLUMN a TO b;
SELECT dolt_commit('-Am','ours renumbers');
SELECT dolt_checkout('other');
ALTER TABLE t RENAME COLUMN a TO b;
ALTER TABLE t RENAME COLUMN r TO s;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
EOF
out=$("$DOLTLITE" "$DB" "SELECT length(dolt_merge('other'))>0;" 2>&1)
dltest_assert_equal "renumbered_dual_rename_merges" "$out" "1"
out=$("$DOLTLITE" "$DB" "SELECT sql FROM sqlite_master WHERE name IN ('t','t_p','t_r') ORDER BY name;
SELECT id FROM t INDEXED BY t_r WHERE s>2;
SELECT * FROM pragma_integrity_check;" 2>&1)
dltest_assert_equal "renumbered_dual_rename_index_follows" "$out" "CREATE TABLE t(id INTEGER PRIMARY KEY, b INTEGER, s REAL)
CREATE UNIQUE INDEX t_p ON t(b) WHERE b IS NOT NULL
CREATE INDEX t_r ON t(s)
2
ok"

# Index keys that sort equal but differ in bytes are not conflicts.
for variant in real nocase nocase_pk; do
  DB="$TMPROOT/sortequal_$variant.db"
  case $variant in
    real)
      SETUP="CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT, m);
CREATE INDEX im ON t(m, s);
INSERT INTO t VALUES(1,'abc',1);"
      OURS="UPDATE t SET s='xyz' WHERE id=1;"
      THEIRS="UPDATE t SET m=1.0 WHERE id=1;"
      WANT="1|xyz|real" ;;
    nocase)
      SETUP="CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT COLLATE NOCASE, m INT);
CREATE INDEX im ON t(m, s);
INSERT INTO t VALUES(1,'abc',1);"
      OURS="UPDATE t SET m=2 WHERE id=1;"
      THEIRS="UPDATE t SET s='ABC' WHERE id=1;"
      WANT="1|ABC|integer" ;;
    nocase_pk)
      SETUP="CREATE TABLE t(s TEXT COLLATE NOCASE PRIMARY KEY, m INT, id INT);
CREATE INDEX im ON t(m);
INSERT INTO t VALUES('abc',1,1);"
      OURS="UPDATE t SET m=2 WHERE id=1;"
      THEIRS="UPDATE t SET s='ABC' WHERE id=1;"
      WANT="1|ABC|integer" ;;
  esac
  "$DOLTLITE" "$DB" <<EOF >/dev/null 2>&1
$SETUP
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
$THEIRS
SELECT dolt_commit('-am','feat');
SELECT dolt_checkout('main');
$OURS
SELECT dolt_commit('-am','main');
EOF
  out=$("$DOLTLITE" "$DB" "SELECT length(dolt_merge('feat'))=40;" 2>&1)
  dltest_assert_equal "sortequal_${variant}_merges" "$out" "1"
  out=$("$DOLTLITE" "$DB" "SELECT id, s, typeof(m) FROM t;
SELECT count(*) FROM dolt_conflicts;
SELECT count(*) FROM t INDEXED BY im WHERE m=2 OR m=1.0;
SELECT * FROM pragma_integrity_check;" 2>&1)
  dltest_assert_equal "sortequal_${variant}_result" "$out" "$WANT
0
1
ok"
done

DB="$TMPROOT/sortequal_unique.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT COLLATE NOCASE UNIQUE, m);
INSERT INTO t VALUES(1,'abc',1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET s='Abc', m=2 WHERE id=1;
SELECT dolt_commit('-am','feat');
SELECT dolt_checkout('main');
UPDATE t SET s='ABC' WHERE id=1;
SELECT dolt_commit('-am','main');
EOF
out=$("$DOLTLITE" "$DB" 2>/dev/null <<'EOF'
BEGIN;
SELECT dolt_merge('feat');
SELECT "table" || ':' || num_conflicts FROM dolt_conflicts;
SELECT dolt_conflicts_resolve('--theirs','t');
COMMIT;
SELECT id || ':' || s || ':' || m FROM t INDEXED BY sqlite_autoindex_t_1 WHERE s='abc';
SELECT * FROM pragma_integrity_check;
EOF
)
dltest_assert_equal "sortequal_unique_only_table_conflict" "$out" "t:1
0
1:Abc:2
ok"

DB="$TMPROOT/short_default_normal.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
.dbconfig defensive off
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1, 10);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT DEFAULT 42)' WHERE name='t';
PRAGMA writable_schema=RESET;
CREATE INDEX idx_b ON t(b);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES (2, 20, 99);
SELECT dolt_commit('-Am', 'main insert');
SELECT dolt_checkout('feat');
DELETE FROM t WHERE id = 1;
SELECT dolt_commit('-Am', 'feat delete');
SELECT dolt_checkout('main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t INDEXED BY idx_b WHERE b = 42; PRAGMA integrity_check;")
dltest_assert_equal "short_default_normal_index" "$out" "0
ok"

DB="$TMPROOT/short_default_expr_partial.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
.dbconfig defensive off
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, v INT AS (a * 2) VIRTUAL);
INSERT INTO t(id, a) VALUES (1, 10);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, v INT AS (a * 2) VIRTUAL, b INT DEFAULT 42)' WHERE name='t';
PRAGMA writable_schema=RESET;
CREATE INDEX idx_expr ON t(b + 1);
CREATE INDEX idx_vb ON t(v + b);
CREATE INDEX idx_part ON t(a) WHERE b = 42;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
INSERT INTO t(id, a, b) VALUES (2, 20, 99);
SELECT dolt_commit('-Am', 'main insert');
SELECT dolt_checkout('feat');
DELETE FROM t WHERE id = 1;
SELECT dolt_commit('-Am', 'feat delete');
SELECT dolt_checkout('main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t INDEXED BY idx_expr WHERE (b + 1) = 43;
SELECT count(*) FROM t INDEXED BY idx_vb WHERE (v + b) = 62;
SELECT count(*) FROM t INDEXED BY idx_part WHERE b = 42 AND a = 10;
PRAGMA integrity_check;")
dltest_assert_equal "short_default_expr_partial_virtual" "$out" "0
0
0
ok"

DB="$TMPROOT/short_default_without_rowid.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
.dbconfig defensive off
CREATE TABLE t(k TEXT PRIMARY KEY, a INT) WITHOUT ROWID;
INSERT INTO t VALUES ('k1', 10);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(k TEXT PRIMARY KEY, a INT, b INT DEFAULT 42) WITHOUT ROWID' WHERE name='t';
PRAGMA writable_schema=RESET;
CREATE INDEX idx_b ON t(b);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES ('k2', 20, 99);
SELECT dolt_commit('-Am', 'main insert');
SELECT dolt_checkout('feat');
DELETE FROM t WHERE k = 'k1';
SELECT dolt_commit('-Am', 'feat delete');
SELECT dolt_checkout('main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t INDEXED BY idx_b WHERE b = 42; PRAGMA integrity_check;")
dltest_assert_equal "short_default_without_rowid" "$out" "0
ok"

DB="$TMPROOT/short_default_types.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
.dbconfig defensive off
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1, 10);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, ni INT DEFAULT -7, r REAL DEFAULT 42, tx TEXT DEFAULT ''hello'', bl BLOB DEFAULT x''deadbeef'', af TEXT DEFAULT 123, nl INT DEFAULT NULL)' WHERE name='t';
PRAGMA writable_schema=RESET;
CREATE INDEX idx_ni ON t(ni);
CREATE INDEX idx_r ON t(r);
CREATE INDEX idx_tx ON t(tx);
CREATE INDEX idx_bl ON t(bl);
CREATE INDEX idx_af ON t(af);
CREATE INDEX idx_nl ON t(nl);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES (2, 20, 1, 2.5, 'x', x'01', 'y', 5);
SELECT dolt_commit('-Am', 'main insert');
SELECT dolt_checkout('feat');
DELETE FROM t WHERE id = 1;
SELECT dolt_commit('-Am', 'feat delete');
SELECT dolt_checkout('main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t INDEXED BY idx_ni WHERE ni = -7;
SELECT count(*) FROM t INDEXED BY idx_r WHERE r = 42.0;
SELECT count(*) FROM t INDEXED BY idx_tx WHERE tx = 'hello';
SELECT count(*) FROM t INDEXED BY idx_bl WHERE bl = x'deadbeef';
SELECT count(*) FROM t INDEXED BY idx_af WHERE af = '123';
SELECT count(*) FROM t INDEXED BY idx_nl WHERE nl IS NULL;
PRAGMA integrity_check;")
dltest_assert_equal "short_default_types" "$out" "0
0
0
0
0
0
ok"

DB="$TMPROOT/short_default_unique_without_rowid.db"
out=$("$DOLTLITE" "$DB" <<'EOF' 2>/dev/null
.dbconfig defensive off
CREATE TABLE t(id INT PRIMARY KEY, a INT) WITHOUT ROWID;
INSERT INTO t VALUES (1, 10);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT DEFAULT 42) WITHOUT ROWID' WHERE name='t';
PRAGMA writable_schema=RESET;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES (2, 20, 42);
SELECT dolt_commit('-Am', 'main adds row 2 with b=42');
SELECT dolt_checkout('feat');
CREATE UNIQUE INDEX idx_b ON t(b);
SELECT dolt_commit('-Am', 'feat adds unique index on b');
SELECT dolt_checkout('main');
BEGIN;
SELECT dolt_merge('feat');
.headers off
.mode list
SELECT 'M|' || "table" || '|' || num_violations FROM dolt_constraint_violations;
SELECT 'MR|' || id || '|' || b FROM dolt_constraint_violations_t ORDER BY id;
DELETE FROM dolt_constraint_violations_t;
SELECT 'V|' || dolt_verify_constraints('--all');
SELECT 'VA|' || "table" || '|' || num_violations FROM dolt_constraint_violations;
ROLLBACK;
EOF
)
out=$(printf '%s\n' "$out" | grep -E '^(M|MR|V|VA)\|')
dltest_assert_equal "short_default_unique_without_rowid" "$out" "M|t|2
MR|1|42
MR|2|42
V|1
VA|t|2"

DB="$TMPROOT/short_default_unique_without_rowid_types.db"
out=$("$DOLTLITE" "$DB" <<'EOF' 2>/dev/null
.dbconfig defensive off
CREATE TABLE t(k TEXT PRIMARY KEY, a INT) WITHOUT ROWID;
INSERT INTO t VALUES ('k1', 10);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(k TEXT PRIMARY KEY, a INT, ni INT DEFAULT -7, r REAL DEFAULT 42, tx TEXT DEFAULT ''hello'', bl BLOB DEFAULT x''deadbeef'', af TEXT DEFAULT 123, nl INT DEFAULT NULL) WITHOUT ROWID' WHERE name='t';
PRAGMA writable_schema=RESET;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES ('k2', 20, -7, 42.0, 'hello', x'deadbeef', '123', NULL);
SELECT dolt_commit('-Am', 'main adds colliding row');
SELECT dolt_checkout('feat');
CREATE UNIQUE INDEX idx_ni ON t(ni);
CREATE UNIQUE INDEX idx_r ON t(r);
CREATE UNIQUE INDEX idx_tx ON t(tx);
CREATE UNIQUE INDEX idx_bl ON t(bl);
CREATE UNIQUE INDEX idx_af ON t(af);
CREATE UNIQUE INDEX idx_nl ON t(nl);
SELECT dolt_commit('-Am', 'feat adds unique indexes');
SELECT dolt_checkout('main');
BEGIN;
SELECT dolt_merge('feat');
.headers off
.mode list
SELECT 'M|' || "table" || '|' || num_violations FROM dolt_constraint_violations;
SELECT 'MI|' || json_extract(violation_info, '$.Name') || '|' || count(*) FROM dolt_constraint_violations_t GROUP BY json_extract(violation_info, '$.Name') ORDER BY 1;
DELETE FROM dolt_constraint_violations_t;
SELECT 'V|' || dolt_verify_constraints('--all');
SELECT 'VA|' || "table" || '|' || num_violations FROM dolt_constraint_violations;
ROLLBACK;
EOF
)
out=$(printf '%s\n' "$out" | grep -E '^(M|MI|V|VA)\|')
dltest_assert_equal "short_default_unique_without_rowid_types" "$out" "M|t|10
MI|idx_af|2
MI|idx_bl|2
MI|idx_ni|2
MI|idx_r|2
MI|idx_tx|2
V|1
VA|t|10"

DB="$TMPROOT/short_default_unique_without_rowid_virtual.db"
out=$("$DOLTLITE" "$DB" <<'EOF' 2>/dev/null
.dbconfig defensive off
CREATE TABLE t(id INT PRIMARY KEY, a INT) WITHOUT ROWID;
INSERT INTO t VALUES (1, 10);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT DEFAULT 42, v INT AS (b + 1) VIRTUAL) WITHOUT ROWID' WHERE name='t';
PRAGMA writable_schema=RESET;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
INSERT INTO t(id, a, b) VALUES (2, 20, 42);
SELECT dolt_commit('-Am', 'main adds row 2 with b=42');
SELECT dolt_checkout('feat');
CREATE UNIQUE INDEX idx_v ON t(v);
SELECT dolt_commit('-Am', 'feat adds unique index on v');
SELECT dolt_checkout('main');
BEGIN;
SELECT dolt_merge('feat');
.headers off
.mode list
SELECT 'M|' || "table" || '|' || num_violations FROM dolt_constraint_violations;
SELECT 'MR|' || id || '|' || b FROM dolt_constraint_violations_t ORDER BY id;
DELETE FROM dolt_constraint_violations_t;
SELECT 'V|' || dolt_verify_constraints('--all');
SELECT 'VA|' || "table" || '|' || num_violations FROM dolt_constraint_violations;
ROLLBACK;
EOF
)
out=$(printf '%s\n' "$out" | grep -E '^(M|MR|V|VA)\|')
dltest_assert_equal "short_default_unique_without_rowid_virtual" "$out" "M|t|2
MR|1|42
MR|2|42
V|1
VA|t|2"

# Fast-path secondary index merge across multiple index shapes (regular,
# UNIQUE, partial, expression, NOCASE, DESC) matches REINDEX bit-for-bit.
DB="$TMPROOT/fast_merge_multi_index.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, u INT UNIQUE, s TEXT COLLATE NOCASE);
CREATE INDEX ik_desc ON t(k DESC);
CREATE INDEX ipart ON t(k) WHERE k % 3 = 0;
CREATE INDEX iexpr ON t(k + 10);
CREATE INDEX is_nc ON t(s);
INSERT INTO t(id,k,u,s)
  WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<400)
  SELECT i, (i * 17) % 1000, i * 10, 'Val_' || i FROM c;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET k = k + 3, u = u + 1, s = 'Feat_' || id WHERE id % 2 = 0;
DELETE FROM t WHERE id IN (4, 8, 12);
INSERT INTO t VALUES (501, 333, 5010, 'FeatNew');
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
UPDATE t SET k = k + 5, u = u + 2, s = 'Main_' || id WHERE id % 2 = 1;
DELETE FROM t WHERE id IN (3, 7, 11);
INSERT INTO t VALUES (502, 666, 5020, 'MainNew');
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t;
SELECT count(*) FROM t INDEXED BY ik_desc WHERE k >= 0;
SELECT count(*) FROM t NOT INDEXED WHERE k % 3 = 0;
SELECT count(*) FROM t INDEXED BY ipart WHERE k % 3 = 0;
SELECT count(*) FROM t INDEXED BY iexpr WHERE (k + 10) >= 0;
SELECT count(*) FROM t INDEXED BY is_nc WHERE s >= '';
PRAGMA integrity_check;")
dltest_assert_equal "fast_merge_multi_index_counts_and_integrity" "$out" "396
396
132
132
396
396
ok"
"$DOLTLITE" "$DB" "REINDEX t;" >/dev/null 2>&1
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_status;")
dltest_assert_equal "fast_merge_multi_index_bit_identical_to_reindex" "$out" "0"

# Fast-path UNIQUE secondary index merge still surfaces cross-branch collisions.
DB="$TMPROOT/fast_merge_unique_violation.db"
out=$("$DOLTLITE" "$DB" <<'EOF' 2>/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, u INT UNIQUE, k INT);
CREATE INDEX ik ON t(k);
INSERT INTO t(id,u,k)
  WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<200)
  SELECT i, i, i * 3 FROM c;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (301, 9999, 11);
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (302, 9999, 22);
SELECT dolt_commit('-Am','main');
BEGIN;
SELECT dolt_merge('feat');
SELECT 'CV|' || "table" || '|' || num_violations FROM dolt_constraint_violations;
SELECT 'ROW|' || id || '|' || u FROM dolt_constraint_violations_t ORDER BY id;
ROLLBACK;
EOF
)
out=$(printf '%s\n' "$out" | grep -E '^(CV|ROW)\|')
dltest_assert_equal "fast_merge_unique_violation_detected" "$out" "CV|t|2
ROW|301|9999
ROW|302|9999"

dltest_finish
