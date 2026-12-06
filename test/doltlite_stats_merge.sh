#!/bin/bash

set -u
. "$(dirname "$0")/lib/doltlite_test_common.sh"

TMPROOT=$(mktemp -d)
trap 'rm -rf "$TMPROOT"' EXIT

DB="$TMPROOT/both.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX iv ON t(v);
INSERT INTO t SELECT x, x%10 FROM (
  WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r WHERE x<200)
  SELECT x FROM r);
ANALYZE;
SELECT dolt_commit('-A','-m','init');

SELECT dolt_checkout('-b','feat');
INSERT INTO t SELECT x, x%5 FROM (
  WITH RECURSIVE r(x) AS (SELECT 201 UNION ALL SELECT x+1 FROM r WHERE x<400)
  SELECT x FROM r);
ANALYZE;
SELECT dolt_commit('-A','-m','feat');

SELECT dolt_checkout('main');
DELETE FROM t WHERE id > 100;
ANALYZE;
SELECT dolt_commit('-A','-m','main shrink');

SELECT dolt_merge('feat');
EOF

out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t;")
dltest_assert_equal "both_analyzed_rows_merged" "$out" "300"

out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "both_analyzed_no_conflicts" "$out" "0"

out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "both_analyzed_stats_fresh" "$out" "^300 "

DB="$TMPROOT/onefeat.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,2);
ANALYZE;
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,3);
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t;")
dltest_assert_equal "one_analyzed_rows_merged" "$out" "3"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "one_analyzed_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "one_analyzed_stats_fresh" "$out" "^3 "

DB="$TMPROOT/none.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,2);
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,3);
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM sqlite_master WHERE name='sqlite_stat1';")
dltest_assert_equal "no_analyze_no_stat_table_created" "$out" "0"

DB="$TMPROOT/realconf.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v=2 WHERE id=1;
ANALYZE;
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
UPDATE t SET v=3 WHERE id=1;
ANALYZE;
SELECT dolt_commit('-A','-m','main');
EOF
err=$("$DOLTLITE" "$DB" 2>&1 <<'SQL'
BEGIN; SELECT dolt_merge('feat');
SELECT "table" FROM dolt_conflicts; ROLLBACK;
SQL
)
dltest_assert_match "real_table_conflict_still_surfaces" "$err" "^t$"

DB="$TMPROOT/freshboth.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1),(2,2),(3,3);
SELECT dolt_commit('-A','-m','init-no-analyze');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(4,4),(5,5);
ANALYZE;
SELECT dolt_commit('-A','-m','feat-first-analyze');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(6,6),(7,7),(8,8);
ANALYZE;
SELECT dolt_commit('-A','-m','main-first-analyze');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t;")
dltest_assert_equal "fresh_on_both_rows_merged" "$out" "8"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "fresh_on_both_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "fresh_on_both_stats_fresh" "$out" "^8 "

DB="$TMPROOT/identical.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1),(2,2),(3,3);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
ANALYZE;
SELECT dolt_commit('-A','-m','feat-analyze');
SELECT dolt_checkout('main');
ANALYZE;
SELECT dolt_commit('-A','-m','main-analyze');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "identical_stats_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "identical_stats_post_merge" "$out" "^3 "

DB="$TMPROOT/remerge.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1),(2,2);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','f1');
INSERT INTO t VALUES(3,3);
ANALYZE;
SELECT dolt_commit('-A','-m','f1');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(4,4);
ANALYZE;
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('f1');
EOF
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "remerge_stats_fresh" "$out" "^4 "

DB="$TMPROOT/dropidx.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
CREATE INDEX iv ON t(v); CREATE INDEX iw ON t(w);
INSERT INTO t VALUES(1,1,10),(2,2,20),(3,3,30);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(4,4,40),(5,5,50);
ANALYZE;
SELECT dolt_commit('-A','-m','feat add+analyze');
SELECT dolt_checkout('main');
DROP INDEX iw;
ANALYZE;
SELECT dolt_commit('-A','-m','main drop iw+analyze');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "drop_index_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t;")
dltest_assert_equal "drop_index_rows_merged" "$out" "5"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='iw';")
dltest_assert_equal "drop_index_iw_gone" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM sqlite_stat1 WHERE idx='iw';")
dltest_assert_equal "drop_index_no_iw_stat" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "drop_index_iv_fresh" "$out" "^5 "


DB="$TMPROOT/twoidx.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
CREATE INDEX iv ON t(v); CREATE INDEX iw ON t(w);
INSERT INTO t VALUES(1,1,10),(2,2,20);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(3,3,30),(4,4,40);
ANALYZE;
SELECT dolt_commit('-A','-m','feat add+analyze');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(5,5,50);
ANALYZE;
SELECT dolt_commit('-A','-m','main add+analyze');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "two_idx_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM sqlite_stat1 WHERE idx IN ('iv','iw');")
dltest_assert_equal "two_idx_both_have_stats" "$out" "2"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "two_idx_iv_fresh" "$out" "^5 "
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iw';")
dltest_assert_match "two_idx_iw_fresh" "$out" "^5 "

DB="$TMPROOT/compidx.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
CREATE INDEX ivw ON t(v, w);
INSERT INTO t VALUES(1,1,10),(2,2,20);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(3,3,30);
ANALYZE;
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(4,4,40);
ANALYZE;
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "composite_idx_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='ivw';")
dltest_assert_match "composite_idx_stats_fresh" "$out" "^4 "

DB="$TMPROOT/multi.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE a(id INTEGER PRIMARY KEY, v INT); CREATE INDEX av ON a(v);
CREATE TABLE b(id INTEGER PRIMARY KEY, w INT); CREATE INDEX bw ON b(w);
INSERT INTO a VALUES(1,1),(2,2);
INSERT INTO b VALUES(1,10),(2,20);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO a VALUES(3,3);
INSERT INTO b VALUES(3,30);
ANALYZE;
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO a VALUES(4,4);
INSERT INTO b VALUES(4,40);
ANALYZE;
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "multi_table_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='av';")
dltest_assert_match "multi_table_av_fresh" "$out" "^4 "
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='bw';")
dltest_assert_match "multi_table_bw_fresh" "$out" "^4 "

DB="$TMPROOT/persist.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1),(2,2),(3,3);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(4,4),(5,5);
ANALYZE;
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(6,6);
ANALYZE;
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "stats_persisted_in_commit" "$out" "^6 "
out=$("$DOLTLITE" "$DB" "SELECT message FROM dolt_log LIMIT 1;")
dltest_assert_match "no_extra_analyze_commit" "$out" "Merge branch.*feat"

DB="$TMPROOT/empty.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
ANALYZE;
SELECT dolt_commit('-A','-m','init empty+analyze');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(1,1);
ANALYZE;
SELECT dolt_commit('-A','-m','feat add+analyze');
SELECT dolt_checkout('main');
ANALYZE;
SELECT dolt_commit('-A','-m','main re-analyze still empty');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "empty_then_filled_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t;")
dltest_assert_equal "empty_then_filled_row_count" "$out" "1"

DB="$TMPROOT/abort.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,2);
-- Generate a real conflict by overlapping with main.
UPDATE t SET v=99 WHERE id=1;
ANALYZE;
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
UPDATE t SET v=88 WHERE id=1;
ANALYZE;
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');
SELECT dolt_merge('--abort');
EOF
out=$("$DOLTLITE" "$DB" "SELECT v FROM t WHERE id=1;")
dltest_assert_equal "abort_restores_main_value" "$out" "88"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "abort_clears_conflicts" "$out" "0"

DB="$TMPROOT/uniq.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE UNIQUE INDEX iv ON t(v);
INSERT INTO t VALUES(1,10),(2,20);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(3,30);
ANALYZE;
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(4,40);
ANALYZE;
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "unique_idx_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_equal "unique_idx_dups_one" "$out" "4 1"

DB="$TMPROOT/textidx.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT);
CREATE INDEX iname ON t(name);
INSERT INTO t VALUES(1,'alice'),(2,'bob');
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(3,'carol');
ANALYZE;
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(4,'dave');
ANALYZE;
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "text_idx_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iname';")
dltest_assert_match "text_idx_fresh" "$out" "^4 "

DB="$TMPROOT/noff.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,2),(3,3);
ANALYZE;
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
SELECT dolt_merge('feat','--no-ff','-m','forced merge');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "no_ff_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "no_ff_stats_fresh" "$out" "^3 "

DB="$TMPROOT/twomerges.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1),(2,2);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','f1');
INSERT INTO t VALUES(3,3);
ANALYZE;
SELECT dolt_commit('-A','-m','f1');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(10,10);
ANALYZE;
SELECT dolt_commit('-A','-m','main1');
SELECT dolt_merge('f1');
SELECT dolt_checkout('-b','f2');
INSERT INTO t VALUES(20,20);
ANALYZE;
SELECT dolt_commit('-A','-m','f2');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(30,30);
ANALYZE;
SELECT dolt_commit('-A','-m','main2');
SELECT dolt_merge('f2');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "two_merges_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM t;")
dltest_assert_equal "two_merges_row_count" "$out" "6"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "two_merges_stats_fresh" "$out" "^6 "

DB="$TMPROOT/asymm.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,2),(3,3);
-- feat does NOT analyze
SELECT dolt_commit('-A','-m','feat-no-analyze');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(4,4);
ANALYZE;
SELECT dolt_commit('-A','-m','main-analyze');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "asymm_no_conflicts" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "asymm_stats_fresh" "$out" "^4 "

DB="$TMPROOT/resolve.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
ANALYZE;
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
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
case "$out" in
  "1 1"|""|"NULL") dltest_fail "resolve_commit_reanalyzed" "  expected refresh away from pre-merge '1 1'\n  got: $out" ;;
  *) dltest_pass ;;
esac

DB="$TMPROOT/noop_reanalyze.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1),(2,2);
ANALYZE;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
ANALYZE;
SELECT dolt_commit('--allow-empty','-A','-m','feat re-analyze');
SELECT dolt_checkout('main');
ANALYZE;
SELECT dolt_commit('--allow-empty','-A','-m','main re-analyze');
SELECT dolt_merge('feat');
EOF
out=$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_conflicts;")
dltest_assert_equal "noop_reanalyze_no_conflicts" "$out" "0"

# sqlite_stat1 is an ordinary versioned table here, so every read surface has
# to handle it. Replaying its stored CREATE to learn its columns is refused
# outside schema parsing, because the name is reserved.
DB="$TMPROOT/statdiff.db"
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-Am','base');
INSERT INTO t VALUES(2,2);
ANALYZE;
SELECT dolt_commit('-Am','analyze');
EOF

out=$("$DOLTLITE" -list "$DB" \
  "SELECT group_concat(table_name) FROM (SELECT table_name FROM dolt_diff_stat('HEAD~1','HEAD') ORDER BY table_name);" 2>&1)
dltest_assert_equal "diff_stat_range_includes_stat1" "$out" "sqlite_stat1,t"

out=$("$DOLTLITE" -list "$DB" \
  "SELECT table_name||'|'||rows_added FROM dolt_diff_stat('HEAD~1','HEAD','sqlite_stat1');" 2>&1)
dltest_assert_equal "diff_stat_filter_on_stat1" "$out" "sqlite_stat1|1"

# diff_stat and diff_summary must agree on which tables changed.
out=$("$DOLTLITE" -list "$DB" \
  "SELECT group_concat(n) FROM (SELECT to_table_name AS n FROM dolt_diff_summary('HEAD~1','HEAD') ORDER BY to_table_name);" 2>&1)
dltest_assert_equal "diff_summary_agrees_with_stat" "$out" "sqlite_stat1,t"

# Dropping it leaves a range whose stored definition is the only source for
# the column list, so the live schema cannot stand in.
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
DROP TABLE sqlite_stat1;
SELECT dolt_commit('-Am','dropped');
EOF
out=$("$DOLTLITE" -list "$DB" \
  "SELECT table_name||'|'||rows_deleted FROM dolt_diff_stat('HEAD~1','HEAD');" 2>&1)
dltest_assert_equal "diff_stat_over_dropped_stat1" "$out" "sqlite_stat1|1"

DB="$TMPROOT/attach_auto_main.db"
AUX="$TMPROOT/attach_auto_aux.db"
"$DOLTLITE" "$AUX" <<'EOF' >/dev/null 2>&1
CREATE TABLE u(id INTEGER PRIMARY KEY, x INT);
CREATE INDEX ux ON u(x);
INSERT INTO u VALUES(1,10),(2,20);
EOF
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
ANALYZE;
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
COMMIT;
EOF
err=$("$DOLTLITE" "$DB" 2>&1 <<EOF
ATTACH '$AUX' AS aux;
SELECT dolt_commit('-A','-m','resolved-autocommit');
EOF
)
rc=$?
dltest_assert_equal "attach_autocommit_exit_ok" "$rc" "0"
out=$("$DOLTLITE" "$DB" "SELECT message FROM dolt_log LIMIT 1;")
dltest_assert_equal "attach_autocommit_msg" "$out" "resolved-autocommit"
out=$("$DOLTLITE" "$AUX" "SELECT count(*) FROM sqlite_master WHERE name='sqlite_stat1';")
dltest_assert_equal "attach_autocommit_aux_no_stat1" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "attach_autocommit_main_stat1_fresh" "$out" "^3 "

DB="$TMPROOT/attach_tx_main.db"
AUX="$TMPROOT/attach_tx_aux.db"
"$DOLTLITE" "$AUX" <<'EOF' >/dev/null 2>&1
CREATE TABLE u(id INTEGER PRIMARY KEY, x INT);
CREATE INDEX ux ON u(x);
INSERT INTO u VALUES(1,10),(2,20);
EOF
"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX iv ON t(v);
INSERT INTO t VALUES(1,1);
ANALYZE;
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
COMMIT;
EOF
err=$("$DOLTLITE" "$DB" 2>&1 <<EOF
ATTACH '$AUX' AS aux;
BEGIN;
SELECT dolt_commit('-A','-m','resolved-tx');
COMMIT;
EOF
)
rc=$?
dltest_assert_equal "attach_tx_exit_ok" "$rc" "0"
out=$("$DOLTLITE" "$DB" "SELECT message FROM dolt_log LIMIT 1;")
dltest_assert_equal "attach_tx_msg" "$out" "resolved-tx"
out=$("$DOLTLITE" "$AUX" "SELECT count(*) FROM sqlite_master WHERE name='sqlite_stat1';")
dltest_assert_equal "attach_tx_aux_no_stat1" "$out" "0"
out=$("$DOLTLITE" "$DB" "SELECT stat FROM sqlite_stat1 WHERE idx='iv';")
dltest_assert_match "attach_tx_main_stat1_fresh" "$out" "^3 "

dltest_finish
