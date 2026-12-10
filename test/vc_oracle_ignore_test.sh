#!/bin/bash

set -u
set -o pipefail

source "$(dirname "$0")/lib/vc_oracle_common.sh"
vc_oracle_setup "$@" || exit 1

normalize() { tr -d '\r' | grep -v '^S|dolt_ignore|' | sort; }

oracle() {
  local name="$1" setup="$2" allow_empty="${3:-}"
  local dir="$TMPROOT/$name"
  mkdir -p "$dir/dl" "$dir/dt"

  local dl_out
  dl_out=$(printf "%s\n.headers off\n.mode list\n.separator '\t'\nSELECT 'S|' || table_name || '|' || staged || '|' || status FROM dolt_status;\n" "$setup" \
           | vc_oracle_run_doltlite "$dir/dl/db" 2>"$dir/dl.err" \
           | grep '^S|' \
           | normalize)

  local dolt_setup
  dolt_setup=$(vc_oracle_translate_for_dolt "$setup")

  (
    cd "$dir/dt" || exit 1
    vc_oracle_init_repo
    printf "%s\nSELECT concat('S|', table_name, '|', staged, '|', status) FROM dolt_status;\n" "$dolt_setup" \
      | "$DOLT" sql -c -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"

  local dt_out
  dt_out=$(grep '^S|' "$dir/dt.raw" | tr -d '"' | normalize)

  if [ "$allow_empty" = "EXPECT_EMPTY" ]; then
    vc_oracle_assert_match_allow_empty "$name" "$dl_out" "$dt_out"
  else
    vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
  fi
}

doltlite_schema_reject() {
  local name="$1" sql="$2"
  local dir="$TMPROOT/${name}_rej"
  mkdir -p "$dir/dl"
  echo "$sql" | vc_oracle_run_doltlite --expect-error "$dir/dl/db" > "$dir/out" 2>&1
  if grep -qiE 'dolt_ignore|reserved for internal use' "$dir/out" \
     && grep -qiE 'error|fail' "$dir/out"; then
    pass=$((pass+1))
  else
    fail=$((fail+1))
    FAILED_NAMES="$FAILED_NAMES $name"
    echo "  FAIL: $name (expected doltlite to reject)"
    echo "    output:"; sed 's/^/      /' "$dir/out"
  fi
}


echo "=== Version Control Oracle Tests: dolt_ignore ==="
echo ""

echo "--- schema & bootstrap ---"

oracle "empty_ignore" "
CREATE TABLE t(x INT PRIMARY KEY);
CREATE TABLE u(x INT PRIMARY KEY);
"

echo "--- basic pattern matching ---"

oracle "literal" "
INSERT INTO dolt_ignore VALUES ('secret', 1);
CREATE TABLE secret(x INT PRIMARY KEY);
CREATE TABLE public(x INT PRIMARY KEY);
"

oracle "star_wild" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_a(x INT PRIMARY KEY);
CREATE TABLE tmp_b(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
"

oracle "percent_wild" "
INSERT INTO dolt_ignore VALUES ('tmp_%', 1);
CREATE TABLE tmp_a(x INT PRIMARY KEY);
CREATE TABLE tmp_b(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
"

oracle "trailing_wild" "
INSERT INTO dolt_ignore VALUES ('%_temp', 1);
CREATE TABLE foo_temp(x INT PRIMARY KEY);
CREATE TABLE foo(x INT PRIMARY KEY);
"

oracle "mid_wild" "
INSERT INTO dolt_ignore VALUES ('a_%_z', 1);
CREATE TABLE a_b_z(x INT PRIMARY KEY);
CREATE TABLE a_bc_z(x INT PRIMARY KEY);
CREATE TABLE a_b(x INT PRIMARY KEY);
CREATE TABLE b_z(x INT PRIMARY KEY);
"

oracle "question_mark" "
INSERT INTO dolt_ignore VALUES ('d_?', 1);
CREATE TABLE d_x(x INT PRIMARY KEY);
CREATE TABLE d_xy(x INT PRIMARY KEY);
CREATE TABLE d_(x INT PRIMARY KEY);
"

oracle "question_mark_multi" "
INSERT INTO dolt_ignore VALUES ('e??', 1);
CREATE TABLE eab(x INT PRIMARY KEY);
CREATE TABLE ea(x INT PRIMARY KEY);
CREATE TABLE eabc(x INT PRIMARY KEY);
"

oracle "question_mark_utf8" "
INSERT INTO dolt_ignore VALUES ('tmp_?', 1);
CREATE TABLE \"tmp_é\"(x INT PRIMARY KEY);
CREATE TABLE tmp_xy(x INT PRIMARY KEY);
"

oracle "case_sensitive" "
INSERT INTO dolt_ignore VALUES ('TMP_*', 1);
CREATE TABLE tmp_a(x INT PRIMARY KEY);
"

echo "--- specificity ---"

oracle "exact_over_wild" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
INSERT INTO dolt_ignore VALUES ('tmp_keep', 0);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE tmp_keep(x INT PRIMARY KEY);
"

oracle "cascade" "
INSERT INTO dolt_ignore VALUES ('*', 1);
INSERT INTO dolt_ignore VALUES ('data_*', 0);
INSERT INTO dolt_ignore VALUES ('data_secret', 1);
CREATE TABLE data_public(x INT PRIMARY KEY);
CREATE TABLE data_secret(x INT PRIMARY KEY);
CREATE TABLE random_thing(x INT PRIMARY KEY);
"

oracle "unignore_then_ignore_again" "
INSERT INTO dolt_ignore VALUES ('foo_%', 1);
INSERT INTO dolt_ignore VALUES ('foo_keep_%', 0);
INSERT INTO dolt_ignore VALUES ('foo_keep_never', 1);
CREATE TABLE foo_drop(x INT PRIMARY KEY);
CREATE TABLE foo_keep_a(x INT PRIMARY KEY);
CREATE TABLE foo_keep_never(x INT PRIMARY KEY);
"

echo "--- conflicts ---"

vc_oracle_error "conflict_two_wild" "
INSERT INTO dolt_ignore VALUES ('foo_%', 1);
INSERT INTO dolt_ignore VALUES ('%_bar', 0);
CREATE TABLE foo_bar(x INT PRIMARY KEY);
SELECT table_name FROM dolt_status;
"

vc_oracle_error "conflict_dolt_add_A" "
INSERT INTO dolt_ignore VALUES ('foo_%', 1);
INSERT INTO dolt_ignore VALUES ('%_bar', 0);
CREATE TABLE foo_bar(x INT PRIMARY KEY);
SELECT dolt_add('-A');
"

vc_oracle_error "conflict_dolt_add_name" "
INSERT INTO dolt_ignore VALUES ('foo_%', 1);
INSERT INTO dolt_ignore VALUES ('%_bar', 0);
CREATE TABLE foo_bar(x INT PRIMARY KEY);
SELECT dolt_add('foo_bar');
"

vc_oracle_error "conflict_incomparable_specificity" "
INSERT INTO dolt_ignore VALUES ('a*bc', 1);
INSERT INTO dolt_ignore VALUES ('ab*', 0);
CREATE TABLE abxbc(x INT PRIMARY KEY);
SELECT dolt_add('-A');
"

echo "--- dolt_add ---"

oracle "add_dash_A_skips_ignored" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_add('-A');
"

oracle "add_dot_skips_ignored" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_add('.');
"

oracle "add_explicit_ignored_is_noop" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_add('tmp_foo');
"

oracle "add_explicit_non_ignored" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_add('keep');
"

echo "--- dolt_add -f ---"

oracle "add_force_explicit_ignored" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_add('-f', 'tmp_foo');
"

oracle "add_force_long_option" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
SELECT dolt_add('--force', 'tmp_foo');
"

oracle "add_force_dash_A_stages_ignored" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_add('-A', '-f');
"

oracle "add_force_dot_stages_ignored" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_add('-f', '.');
"

echo "--- dolt_commit -A ---"

oracle "commit_A_skips_ignored" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
INSERT INTO tmp_foo VALUES (1);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'first');
CREATE TABLE tmp_bar(x INT PRIMARY KEY);
INSERT INTO keep VALUES (1);
"

oracle_head_commit() {
  local name="$1" setup="$2" expect="${3:---success}"
  local dir="$TMPROOT/$name"
  mkdir -p "$dir/dl" "$dir/dt"

  local q="SELECT CONCAT('H|', coalesce(from_table_name,''), '|', coalesce(to_table_name,''), '|', diff_type) FROM dolt_diff_summary('HEAD~1','HEAD') ORDER BY to_table_name;"
  if [ -n "${4:-}" ]; then q="$4"; fi

  local dl_out
  dl_out=$(printf "%s\n.headers off\n.mode list\n%s\n" "$setup" "$q" \
           | vc_oracle_run_doltlite "$expect" "$dir/dl/db" 2>"$dir/dl.err" \
           | tr -d '\r' | grep '^H|' | sort)

  local dolt_setup
  dolt_setup=$(vc_oracle_translate_for_dolt "$setup")
  (
    cd "$dir/dt" || exit 1
    vc_oracle_init_repo
    {
      echo "$dolt_setup"
      echo "$q"
    } | "$DOLT" sql -c -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"

  local dt_out
  dt_out=$(tr -d '"\r' < "$dir/dt.raw" | grep '^H|' | sort)

  vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
}

for txn in autocommit transaction; do
  begin=""; end=""
  if [ "$txn" = transaction ]; then begin="BEGIN;"; end="COMMIT;"; fi
  oracle_head_commit "add_named_ignored_head_noop_$txn" "
CREATE TABLE w(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO w VALUES(1,'base');
SELECT dolt_commit('-Am','base');
$begin
INSERT INTO dolt_ignore VALUES('tmp_*',1);
CREATE TABLE tmp_foo(id INT PRIMARY KEY);
INSERT INTO tmp_foo VALUES(1);
SELECT dolt_add('tmp_foo');
SELECT CONCAT('H|staged|',count(*)) FROM dolt_schema_diff('HEAD','STAGED') WHERE to_table_name='tmp_foo';
SELECT dolt_commit('--allow-empty','-m','ignored noop');
$end
" --success "SELECT CONCAT('H|changes|',count(*)) FROM dolt_diff_summary('HEAD~1','HEAD');"
done

oracle_head_commit "commit_A_head_skips_ignored" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
INSERT INTO tmp_foo VALUES (1);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'first');
"

oracle_head_commit "commit_A_head_skips_ignored_committed_pattern" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_commit('-A', '-m', 'pattern');
CREATE TABLE tmp_x(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'second');
"

oracle_head_commit "commit_A_head_conflicting_patterns_refused" "
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'keep');
INSERT INTO dolt_ignore VALUES ('a*', 1), ('*b', 0);
CREATE TABLE ab(x INT PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'ab');
" --expect-error

oracle_head_commit "commit_A_head_tracked_ignored" "
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'track');
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
INSERT INTO tmp_foo VALUES (1);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'second');
"

for stage in "dolt_add('.')" "dolt_add('-A')"; do
  tag=dot; [ "$stage" = "dolt_add('-A')" ] && tag=A
  oracle "add_${tag}_rename_into_ignored_unstaged" "
CREATE TABLE t(id INT PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_commit('-Am', 'base');
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_commit('-Am', 'pattern');
ALTER TABLE t RENAME TO tmp_t;
SELECT $stage;
"
  oracle "add_${tag}_renames_across_ignore" "
CREATE TABLE t(id INT PRIMARY KEY, v INT);
CREATE TABLE tmp_old(id INT PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
INSERT INTO tmp_old VALUES (5, 5);
SELECT dolt_commit('-Am', 'base');
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_commit('-Am', 'pattern');
ALTER TABLE t RENAME TO tmp_t;
ALTER TABLE tmp_old RENAME TO kept;
SELECT $stage;
"
done

oracle_head_commit "commit_A_head_renames_across_ignore" "
CREATE TABLE t(id INT PRIMARY KEY, v INT);
CREATE TABLE tmp_old(id INT PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
INSERT INTO tmp_old VALUES (5, 5);
SELECT dolt_commit('-Am', 'base');
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_commit('-Am', 'pattern');
ALTER TABLE t RENAME TO tmp_t;
ALTER TABLE tmp_old RENAME TO kept;
SELECT dolt_commit('-Am', 'renames');
"

oracle_head_commit "commit_A_head_rename_into_ignored_nothing_to_commit" "
CREATE TABLE t(id INT PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_commit('-Am', 'base');
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_commit('-Am', 'pattern');
ALTER TABLE t RENAME TO tmp_t;
SELECT dolt_commit('-Am', 'rename');
" --expect-error

echo "--- ignored rename pairs ---"

rename_conflict_base="
CREATE TABLE ab(id INT PRIMARY KEY);
INSERT INTO ab VALUES(1);
SELECT dolt_commit('-Am','base');
INSERT INTO dolt_ignore VALUES('a*',1),('*b',0);
"

for stage in dot all commit; do
  case "$stage" in
    dot) sql="SELECT dolt_add('.'); SELECT dolt_commit('-m','rename');" ;;
    all) sql="SELECT dolt_add('-A'); SELECT dolt_commit('-m','rename');" ;;
    commit) sql="SELECT dolt_commit('-Am','rename');" ;;
  esac
  oracle_head_commit "rename_source_conflict_$stage" "
$rename_conflict_base
ALTER TABLE ab RENAME TO kept;
$sql
" --success "SELECT CONCAT('H|',from_table_name,'|',to_table_name,'|',diff_type)
FROM dolt_diff_summary('HEAD~1','HEAD') WHERE to_table_name='kept';"
done

oracle "rename_source_conflict_ignored_destination" "
$rename_conflict_base
INSERT INTO dolt_ignore VALUES('kept',1);
ALTER TABLE ab RENAME TO kept;
SELECT dolt_add('-A');
"

vc_oracle_error "rename_destination_conflict" "
$rename_conflict_base
ALTER TABLE ab RENAME TO azb;
SELECT dolt_add('-A');
"

vc_oracle_error "drop_conflict" "
$rename_conflict_base
DROP TABLE ab;
SELECT dolt_add('-A');
"

oracle "unchanged_table_with_conflicting_ignore_patterns" "
$rename_conflict_base
CREATE TABLE other(id INT PRIMARY KEY);
SELECT dolt_add('-A');
"

vc_oracle_error "modified_table_with_conflicting_ignore_patterns" "
$rename_conflict_base
INSERT INTO ab VALUES(2);
SELECT dolt_add('-A');
"

vc_oracle_error "index_change_with_conflicting_ignore_patterns" "
$rename_conflict_base
CREATE INDEX idx_ab ON ab(id);
SELECT dolt_add('-A');
"

for stage in dot all force commit; do
  for pattern in working committed; do
    for variant in plain indexed modified empty staged; do
      setup="CREATE TABLE t(id INT PRIMARY KEY, v INT);
CREATE TABLE tmp_old(id INT PRIMARY KEY, w INT);"
      if [ "$variant" != empty ]; then
        setup+="INSERT INTO t VALUES(1,10); INSERT INTO tmp_old VALUES(5,50);"
      fi
      if [ "$variant" = indexed ]; then
        setup+="CREATE INDEX t_v ON t(v); CREATE INDEX old_w ON tmp_old(w);"
      fi
      setup+="SELECT dolt_commit('-Am','base');"
      if [ "$variant" = staged ]; then
        setup+="UPDATE t SET v=11; SELECT dolt_add('t'); UPDATE t SET v=12;"
      fi
      setup+="INSERT INTO dolt_ignore VALUES('tmp_*',1);"
      if [ "$pattern" = committed ]; then
        setup+="SELECT dolt_add('dolt_ignore'); SELECT dolt_commit('-m','pattern');"
      fi
      setup+="ALTER TABLE t RENAME TO tmp_t; ALTER TABLE tmp_old RENAME TO kept;"
      if [ "$variant" = modified ]; then
        setup+="INSERT INTO tmp_t VALUES(2,20); INSERT INTO kept VALUES(6,60);"
      fi
      case "$stage" in
        dot) setup+="SELECT dolt_add('.');" ;;
        all) setup+="SELECT dolt_add('-A');" ;;
        force) setup+="SELECT dolt_add('-A','-f');" ;;
        commit) setup+="SELECT dolt_commit('-Am','renames');" ;;
      esac
      if [ "$stage" != commit ]; then
        oracle "rename_${stage}_${pattern}_${variant}_status" "$setup"
        setup+="SELECT dolt_commit('-m','renames');"
      fi
      oracle_head_commit "rename_${stage}_${pattern}_${variant}_head" "$setup"
    done
  done
done

echo "--- scope: only gates new tables ---"

oracle "already_tracked_still_shows" "
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
INSERT INTO tmp_foo VALUES (1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'init');
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'add pattern');
INSERT INTO tmp_foo VALUES (2);
"

oracle "tracked_ignored_not_staged_by_A" "
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
INSERT INTO tmp_foo VALUES (1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'init');
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'add pattern');
INSERT INTO tmp_foo VALUES (2);
CREATE TABLE keep(x INT PRIMARY KEY);
SELECT dolt_add('-A');
"

echo "--- dynamic pattern changes ---"

oracle "remove_pattern_exposes" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
DELETE FROM dolt_ignore WHERE pattern='tmp_*';
"

echo "--- persistence ---"

oracle "persists_across_commit" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'init');
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
"

echo "--- no special-case for dolt_ignore ---"

oracle "star_hides_dolt_ignore" "
INSERT INTO dolt_ignore VALUES ('*', 1);
CREATE TABLE foo(x INT PRIMARY KEY);
" "EXPECT_EMPTY"

echo "--- schema guard ---"

doltlite_schema_reject "schema_one_column" "
CREATE TABLE dolt_ignore(pattern TEXT NOT NULL PRIMARY KEY);
"

doltlite_schema_reject "schema_three_columns" "
CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, ignored TINYINT NOT NULL, extra INT, PRIMARY KEY(pattern));
"

doltlite_schema_reject "schema_wrong_first_name" "
CREATE TABLE dolt_ignore(foo TEXT NOT NULL, ignored TINYINT NOT NULL, PRIMARY KEY(foo));
"

doltlite_schema_reject "schema_wrong_second_name" "
CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, flagged TINYINT NOT NULL, PRIMARY KEY(pattern));
"

doltlite_schema_reject "schema_wrong_pattern_type" "
CREATE TABLE dolt_ignore(pattern INTEGER NOT NULL, ignored TINYINT NOT NULL, PRIMARY KEY(pattern));
"

doltlite_schema_reject "schema_wrong_ignored_type" "
CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, ignored TEXT NOT NULL, PRIMARY KEY(pattern));
"

doltlite_schema_reject "schema_pattern_nullable" "
CREATE TABLE dolt_ignore(pattern TEXT, ignored TINYINT NOT NULL, PRIMARY KEY(pattern));
"

doltlite_schema_reject "schema_ignored_nullable" "
CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, ignored TINYINT, PRIMARY KEY(pattern));
"

doltlite_schema_reject "schema_compound_pk" "
CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, ignored TINYINT NOT NULL, PRIMARY KEY(pattern, ignored));
"

doltlite_schema_reject "schema_no_pk" "
CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, ignored TINYINT NOT NULL);
"

doltlite_schema_accept() {
  local name="$1" sql="$2"
  local dir="$TMPROOT/${name}_acc"
  mkdir -p "$dir/dl"
  echo "$sql" | vc_oracle_run_doltlite "$dir/dl/db" > "$dir/out" 2>&1
  if ! grep -qiE 'error|fail' "$dir/out"; then
    pass=$((pass+1))
  else
    fail=$((fail+1))
    FAILED_NAMES="$FAILED_NAMES $name"
    echo "  FAIL: $name (expected doltlite to accept)"
    echo "    output:"; sed 's/^/      /' "$dir/out"
  fi
}

doltlite_schema_accept "schema_varchar_boolean" "
CREATE TABLE dolt_ignore(pattern VARCHAR(255) NOT NULL, ignored BOOLEAN NOT NULL, PRIMARY KEY(pattern));
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT * FROM dolt_ignore;
"

doltlite_schema_accept "schema_integer_ignored" "
CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, ignored INTEGER NOT NULL, PRIMARY KEY(pattern));
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT * FROM dolt_ignore;
"

doltlite_runtime_expect() {
  local name="$1" sql="$2" expect="$3"
  local dir="$TMPROOT/${name}_rt"
  mkdir -p "$dir/dl"
  printf "%s\n.headers off\n.mode list\n.separator '|'\nSELECT table_name || '|' || staged || '|' || status FROM dolt_status;\n" "$sql" \
    | vc_oracle_run_doltlite "$dir/dl/db" > "$dir/out" 2>&1
  local got
  got=$(grep '^[^|].*|' "$dir/out" | grep -v '^dolt_ignore|' | sort)
  if [ "$got" = "$expect" ]; then
    pass=$((pass+1))
  else
    fail=$((fail+1))
    FAILED_NAMES="$FAILED_NAMES $name"
    echo "  FAIL: $name (unexpected doltlite status)"
    echo "    expected:"; echo "$expect" | sed 's/^/      /'
    echo "    got:"; echo "$got" | sed 's/^/      /'
    echo "    output:"; sed 's/^/      /' "$dir/out"
  fi
}

doltlite_runtime_expect "temp_shadow_ignored_main_wins" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
CREATE TEMP TABLE dolt_ignore(pattern TEXT NOT NULL, ignored TINYINT NOT NULL, PRIMARY KEY(pattern));
INSERT INTO temp.dolt_ignore VALUES ('tmp_*', 0);
CREATE TABLE tmp_shadowed(x INT PRIMARY KEY);
" ""

doltlite_schema_reject "create_view_dolt_ignore_reserved" "
CREATE VIEW dolt_ignore AS SELECT 'tmp_*' AS pattern;
"

echo "--- cross-branch + merge + reset ---"

oracle "pattern_survives_branch_create" "
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_commit('-A', '-m', 'add pattern');
SELECT dolt_checkout('-b', 'feat');
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
"

oracle "pattern_different_on_branches" "
SELECT dolt_checkout('-b', 'bA');
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_commit('-A', '-m', 'bA ignores tmp_');
SELECT dolt_checkout('main');
SELECT dolt_checkout('-b', 'bB');
INSERT INTO dolt_ignore VALUES ('cache_*', 1);
SELECT dolt_commit('-A', '-m', 'bB ignores cache_');
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
CREATE TABLE cache_bar(x INT PRIMARY KEY);
"

oracle "pattern_committed_then_reset" "
CREATE TABLE sentinel(x INT PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'base');
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_commit('-A', '-m', 'add pattern');
CREATE TABLE tmp_foo(x INT PRIMARY KEY);
SELECT dolt_reset('--hard', 'HEAD~1');
CREATE TABLE tmp_bar(x INT PRIMARY KEY);
"

oracle "merge_adds_pattern_ff" "
CREATE TABLE sentinel(x INT PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'base');
SELECT dolt_checkout('-b', 'feature');
INSERT INTO dolt_ignore VALUES ('tmp_*', 1);
SELECT dolt_commit('-A', '-m', 'feature adds pattern');
SELECT dolt_checkout('main');
SELECT dolt_merge('feature');
CREATE TABLE tmp_new(x INT PRIMARY KEY);
CREATE TABLE keep(x INT PRIMARY KEY);
"

vc_oracle_error "merge_conflicting_patterns" "
CREATE TABLE sentinel(x INT PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'base');
SELECT dolt_checkout('-b', 'b1');
INSERT INTO dolt_ignore VALUES ('shared_pat', 1);
SELECT dolt_commit('-A', '-m', 'b1 ignores shared_pat');
SELECT dolt_checkout('main');
SELECT dolt_checkout('-b', 'b2');
INSERT INTO dolt_ignore VALUES ('shared_pat', 0);
SELECT dolt_commit('-A', '-m', 'b2 unignores shared_pat');
SELECT dolt_checkout('main');
SELECT dolt_merge('b1');
SELECT dolt_merge('b2');
"

echo "--- working-set diff hides ignored untracked tables ---"

oracle_working_diff() {
  local name="$1" setup="$2"
  local dir="$TMPROOT/$name"
  mkdir -p "$dir/dl" "$dir/dt"

  local q="SELECT CONCAT('D|', table_name) FROM dolt_diff WHERE commit_hash='WORKING' ORDER BY table_name;
SELECT CONCAT('M|', coalesce(from_table_name,''), '|', coalesce(to_table_name,''), '|', diff_type) FROM dolt_diff_summary('HEAD','WORKING') ORDER BY to_table_name;"

  local dl_out
  dl_out=$(printf "%s\n.headers off\n.mode list\n%s\n" "$setup" "$q" \
           | vc_oracle_run_doltlite "$dir/dl/db" 2>"$dir/dl.err" \
           | tr -d '\r' \
           | grep -E '^D|^M' | sort)

  local dolt_setup
  dolt_setup=$(vc_oracle_translate_for_dolt "$setup")
  (
    cd "$dir/dt" || exit 1
    vc_oracle_init_repo
    {
      echo "$dolt_setup"
      echo "$q"
    } | "$DOLT" sql -c -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"

  local dt_out
  dt_out=$(tr -d '"\r' < "$dir/dt.raw" | grep -E '^D|^M' | sort)

  vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
}

oracle_working_diff "working_diff_and_summary_hide_ignored_untracked" "
CREATE TABLE keep(id INTEGER PRIMARY KEY);
INSERT INTO keep VALUES(1);
SELECT dolt_commit('-Am','seed');
INSERT INTO dolt_ignore VALUES('tmp_*', 1);
CREATE TABLE tmp_secret(id INTEGER PRIMARY KEY);
INSERT INTO tmp_secret VALUES(1);
"

for value in -128 -2 -1 0 1 2 127; do
  setup="CREATE TABLE base(id INT PRIMARY KEY);
    SELECT dolt_commit('-Am','base');
    INSERT INTO dolt_ignore VALUES('f_one',$value);
    CREATE TABLE f_one(id INT PRIMARY KEY);
    CREATE TABLE keep(id INT PRIMARY KEY);"
  for operation in status dot all named; do
    sql=''
    case "$operation" in
      dot) sql="SELECT dolt_add('.');" ;;
      all) sql="SELECT dolt_add('-A');" ;;
      named) sql="SELECT dolt_add('f_one');" ;;
    esac
    oracle "ignored_value_${value}_$operation" "$setup $sql"
  done
  oracle_head_commit "ignored_value_${value}_commit" \
    "$setup SELECT dolt_commit('-Am','values');"
done

oracle "non_boolean_exact_over_ignore" "
INSERT INTO dolt_ignore VALUES('f_%',1),('f_keep',2);
CREATE TABLE f_keep(id INT PRIMARY KEY);
CREATE TABLE f_hidden(id INT PRIMARY KEY);
"
oracle "ignore_exact_over_non_boolean" "
INSERT INTO dolt_ignore VALUES('f_%',-1),('f_hidden',1);
CREATE TABLE f_keep(id INT PRIMARY KEY);
CREATE TABLE f_hidden(id INT PRIMARY KEY);
"
for value in -1 2; do
  vc_oracle_error "non_boolean_conflict_$value" "
    INSERT INTO dolt_ignore VALUES('f_*',1),('f_%',$value);
    CREATE TABLE f_one(id INT PRIMARY KEY);
    SELECT table_name FROM dolt_status;
  "
done

vc_oracle_finish
