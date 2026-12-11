#!/bin/bash

set -u
set -o pipefail

source "$(dirname "$0")/lib/vc_oracle_common.sh"
vc_oracle_setup "$@" || exit 1

oracle() {
  local name="$1" setup="$2" ref1="$3" ref2="$4"
  local dir="$TMPROOT/$name"
  mkdir -p "$dir/dl" "$dir/dt"

  local q="SELECT CONCAT('ANS|', coalesce((SELECT message FROM dolt_log WHERE commit_hash = dolt_merge_base($ref1, $ref2)), 'NULL'));"

  local dl_out
  dl_out=$(printf "%s\n.headers off\n.mode list\n%s\n" "$setup" "$q" \
           | vc_oracle_run_doltlite "$dir/dl/db" 2>"$dir/dl.err" \
           | tr -d '\r' \
           | grep '^ANS|' \
           | sed 's/^ANS|//')

  local dolt_setup
  dolt_setup=$(vc_oracle_translate_for_dolt "$setup")

  local dt_out
  (
    cd "$dir/dt" || exit 1
    vc_oracle_init_repo
    {
      echo "$dolt_setup"
      echo "$q"
    } | "$DOLT" sql -c -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"
  dt_out=$(tr -d '"\r' < "$dir/dt.raw" | grep '^ANS|' | sed 's/^ANS|//')

  vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
}

oracle_in_set() {
  local name="$1" setup="$2" ref1="$3" ref2="$4" expect_set="$5"
  local dir="$TMPROOT/${name}_set"
  mkdir -p "$dir/dl" "$dir/dt"

  local q="SELECT CONCAT('ANS|', coalesce((SELECT message FROM dolt_log WHERE commit_hash = dolt_merge_base($ref1, $ref2)), 'NULL'));"

  local dl_out
  dl_out=$(printf "%s\n.headers off\n.mode list\n%s\n" "$setup" "$q" \
           | vc_oracle_run_doltlite "$dir/dl/db" 2>"$dir/dl.err" \
           | tr -d '\r' \
           | grep '^ANS|' \
           | sed 's/^ANS|//')

  local dolt_setup
  dolt_setup=$(vc_oracle_translate_for_dolt "$setup")

  local dt_out
  (
    cd "$dir/dt" || exit 1
    vc_oracle_init_repo
    {
      echo "$dolt_setup"
      echo "$q"
    } | "$DOLT" sql -c -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"
  dt_out=$(tr -d '"\r' < "$dir/dt.raw" | grep '^ANS|' | sed 's/^ANS|//')

  local dl_ok=0 dt_ok=0
  for cand in $expect_set; do
    [ "$dl_out" = "$cand" ] && dl_ok=1
    [ "$dt_out" = "$cand" ] && dt_ok=1
  done

  if [ "$dl_ok" = 1 ] && [ "$dt_ok" = 1 ]; then
    pass=$((pass+1))
  else
    fail=$((fail+1))
    FAILED_NAMES="$FAILED_NAMES $name"
    echo "  FAIL: $name (expected both in set: $expect_set)"
    echo "    doltlite: $dl_out"
    echo "    dolt:     $dt_out"
  fi
}


echo "=== Version Control Oracle Tests: dolt_merge_base ==="
echo ""

LINEAR="
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 10);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'c1');
INSERT INTO t VALUES (2, 20);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'c2');
INSERT INTO t VALUES (3, 30);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'c3');
"

BRANCHED="
$LINEAR
SELECT dolt_checkout('-b', 'feat');
INSERT INTO t VALUES (10, 100);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'feat_c1');
INSERT INTO t VALUES (11, 110);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'feat_c2');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (4, 40);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'main_c4');
"

echo "--- linear history ---"

oracle "linear_self" "$LINEAR" "'main'" "'main'"
oracle "linear_head_head" "$LINEAR" "'HEAD'" "'HEAD'"
oracle "linear_head_parent" "$LINEAR" "'HEAD'" "'HEAD~1'"
oracle "linear_parent_head" "$LINEAR" "'HEAD~1'" "'HEAD'"
oracle "linear_head_grandparent" "$LINEAR" "'HEAD'" "'HEAD~2'"

echo "--- two branches off a common commit ---"

oracle "branched_main_feat" "$BRANCHED" "'main'" "'feat'"
oracle "branched_feat_main" "$BRANCHED" "'feat'" "'main'"
oracle "branched_head_feat" "$BRANCHED" "'HEAD'" "'feat'"

echo "--- post-merge ---"

POST_MERGE="
$BRANCHED
SELECT dolt_merge('feat');
"

oracle "merged_main_feat" "$POST_MERGE" "'main'" "'feat'"
oracle "merged_feat_head" "$POST_MERGE" "'feat'" "'HEAD'"
oracle "merged_second_parent_self" "$POST_MERGE" "'HEAD^2'" "'HEAD^2'"
oracle "merged_second_parent_vs_first_parent" "$POST_MERGE" "'HEAD^2'" "'HEAD~1'"

echo "--- tag refs ---"

WITH_TAG="
$LINEAR
SELECT dolt_tag('v1', (SELECT commit_hash FROM dolt_log WHERE message='c1'));
SELECT dolt_branch('from_tag', 'v1');
INSERT INTO t VALUES (4, 40);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'c4');
"

oracle "tag_vs_head" "$WITH_TAG" "'v1'" "'HEAD'"
oracle "tag_vs_tag" "$WITH_TAG" "'v1'" "'v1'"
oracle "branch_from_tag_vs_main" "$WITH_TAG" "'from_tag'" "'main'"

echo "--- bare commit hash ref ---"

oracle "hash_vs_branch" "$LINEAR" "(SELECT commit_hash FROM dolt_log WHERE message='c1')" "'main'"

echo "--- copied and renamed branches ---"

WITH_COPY="
$LINEAR
SELECT dolt_branch('src');
SELECT dolt_branch('-c', 'src', 'copy');
"

oracle "copied_branch_vs_source" "$WITH_COPY" "'src'" "'copy'"

WITH_RENAME="
$LINEAR
SELECT dolt_branch('old');
SELECT dolt_branch('-m', 'old', 'renamed');
"

oracle "renamed_branch_vs_main" "$WITH_RENAME" "'main'" "'renamed'"

echo "--- criss-cross ---"

CRISS_CROSS="
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 10);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'base', '--date', '2020-01-01T00:00:00');
SELECT dolt_branch('A');
SELECT dolt_branch('B');
SELECT dolt_checkout('A');
INSERT INTO t VALUES (2, 20);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'a1', '--date', '2030-01-01T00:00:00');
SELECT dolt_checkout('B');
INSERT INTO t VALUES (3, 30);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'b1', '--date', '2020-06-01T00:00:00');
SELECT dolt_branch('C', 'A');
SELECT dolt_branch('D', 'B');
SELECT dolt_checkout('C');
SELECT dolt_merge('B');
SELECT dolt_checkout('D');
SELECT dolt_merge('A');
SELECT dolt_checkout('C');
"

oracle_in_set "criss_cross_c_d" "$CRISS_CROSS" "'C'" "'D'" "a1 b1"
oracle_in_set "criss_cross_d_c" "$CRISS_CROSS" "'D'" "'C'" "a1 b1"
oracle "criss_cross_c_c" "$CRISS_CROSS" "'C'" "'C'"

echo "--- dolt_merge_bases ---"

plural="$CRISS_CROSS
SELECT concat('B|',message) FROM (
  SELECT merge_base, row_number() OVER () AS rn FROM dolt_merge_bases('C','D')
) b JOIN dolt_log l ON b.merge_base=l.commit_hash ORDER BY rn;
SELECT concat('B|',message) FROM (
  SELECT merge_base, row_number() OVER () AS rn FROM dolt_merge_bases('D','C')
) b JOIN dolt_log l ON b.merge_base=l.commit_hash ORDER BY rn;
SELECT concat('B|',count(*)) FROM dolt_merge_bases(dolt_hashof(upper('c')),dolt_hashof('D'));
SELECT concat('B|',merge_base=dolt_hashof('C')) FROM dolt_merge_bases('HEAD','C');
SELECT concat('B|',merge_base=dolt_hashof('A')) FROM dolt_merge_bases('C~1','D');
SELECT concat('B|',count(*)) FROM dolt_merge_bases(NULL,'D');
SELECT concat('B|',count(*)) FROM dolt_merge_bases('C',NULL);"
plural_dir="$TMPROOT/plural"
mkdir -p "$plural_dir/dt"
vc_oracle_run_doltlite_script "$plural_dir/db" "$plural_dir/dl.out" \
  "$plural_dir/dl.err" "$plural"
plural_dl_rc=$?
# Dolt tracks author and committer dates separately.
plural_dolt=$(vc_oracle_translate_for_dolt "$plural" | sed 's/dolt_hashof(/hashof(/g' | awk -F"'" '
  /CALL dolt_commit.*--date/ { printf "SET dolt_committer_date = \047%s\047;\n", $8 }
  { print }
')
vc_oracle_run_dolt_script "$plural_dir/dt" "$plural_dir/dt.out" \
  "$plural_dir/dt.err" "$plural_dolt" -r csv
plural_dt_rc=$?
vc_oracle_assert_match plural_execution "$plural_dl_rc/$plural_dt_rc" "0/0"
plural_dl=$(tr -d '\r' < "$plural_dir/dl.out" | grep '^B|')
plural_dt=$(tr -d '"\r' < "$plural_dir/dt.out" | grep '^B|')
vc_oracle_assert_match plural_reference "$plural_dt" \
  $'B|a1\nB|b1\nB|a1\nB|b1\nB|2\nB|1\nB|1\nB|0\nB|0'
vc_oracle_assert_match plural_results "$plural_dl" "$plural_dt"

vc_oracle_error plural_unknown_ref "$CRISS_CROSS
SELECT * FROM dolt_merge_bases('C','nope');"
vc_oracle_error plural_non_text "$CRISS_CROSS
SELECT * FROM dolt_merge_bases(1,'D');"
vc_oracle_error plural_one_arg "$CRISS_CROSS
SELECT * FROM dolt_merge_bases('C');"
vc_oracle_error plural_three_args "$CRISS_CROSS
SELECT * FROM dolt_merge_bases('C','D','A');"

CRISS_CROSS_REV="
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 10);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'base', '--date', '2020-01-01T00:00:00');
SELECT dolt_branch('A');
SELECT dolt_branch('B');
SELECT dolt_checkout('A');
INSERT INTO t VALUES (2, 20);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'a1', '--date', '2020-06-01T00:00:00');
SELECT dolt_checkout('B');
INSERT INTO t VALUES (3, 30);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'b1', '--date', '2030-01-01T00:00:00');
SELECT dolt_branch('C', 'A');
SELECT dolt_branch('D', 'B');
SELECT dolt_checkout('C');
SELECT dolt_merge('B');
SELECT dolt_checkout('D');
SELECT dolt_merge('A');
SELECT dolt_checkout('C');
"

oracle_in_set "criss_cross_rev_c_d" "$CRISS_CROSS_REV" "'C'" "'D'" "a1 b1"

DEEP_CRISS_CROSS="
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 10);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'base', '--date', '2020-01-01T00:00:00');
SELECT dolt_branch('A');
SELECT dolt_branch('B');
SELECT dolt_checkout('A');
INSERT INTO t VALUES (2, 20);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'a1', '--date', '2030-01-01T00:00:00');
SELECT dolt_checkout('B');
INSERT INTO t VALUES (3, 30);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'b1', '--date', '2020-06-01T00:00:00');
SELECT dolt_branch('C', 'A');
SELECT dolt_branch('D', 'B');
SELECT dolt_checkout('C');
SELECT dolt_merge('B');
INSERT INTO t VALUES (4, 40);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'c2', '--date', '2030-02-01T00:00:00');
SELECT dolt_checkout('D');
SELECT dolt_merge('A');
INSERT INTO t VALUES (5, 50);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'd2', '--date', '2030-03-01T00:00:00');
SELECT dolt_checkout('C');
"

oracle_in_set "deep_criss_cross_c_d" "$DEEP_CRISS_CROSS" "'C'" "'D'" "a1 b1"

echo "--- unequal-height criss-cross ---"

# x3 is taller than y1. The merge base is x3, so P's later edit of row 1 survives.
UNEQUAL_CRISS="
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 0), (2, 0);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('Y');
SELECT dolt_checkout('-b', 'X');
UPDATE t SET v = 1 WHERE id = 1;
SELECT dolt_commit('-am', 'x1');
SELECT dolt_commit('--allow-empty', '-m', 'x2');
SELECT dolt_commit('--allow-empty', '-m', 'x3');
SELECT dolt_checkout('Y');
UPDATE t SET v = 7 WHERE id = 2;
SELECT dolt_commit('-am', 'y1');
SELECT dolt_checkout('-b', 'P');
SELECT dolt_merge('X', '--no-ff', '-m', 'P merge');
UPDATE t SET v = 0 WHERE id = 1;
SELECT dolt_commit('-am', 'p2');
SELECT dolt_checkout('X');
SELECT dolt_checkout('-b', 'Q');
SELECT dolt_commit('--allow-empty', '-m', 'q1');
SELECT dolt_merge('Y', '--no-ff', '-m', 'Q merge');
"

oracle "unequal_height_criss_cross" "$UNEQUAL_CRISS" "'P'" "'Q'"
oracle "unequal_height_criss_cross_rev" "$UNEQUAL_CRISS" "'Q'" "'P'"

oracle_rows() {
  local name="$1" setup="$2"
  local dir="$TMPROOT/${name}_rows"
  mkdir -p "$dir/dl" "$dir/dt"
  local q="SELECT CONCAT('R|', id, '|', v) FROM t ORDER BY id;"

  local dl_out
  dl_out=$(printf "%s\n.headers off\n.mode list\n%s\n" "$setup" "$q" \
           | vc_oracle_run_doltlite "$dir/dl/db" 2>"$dir/dl.err" \
           | tr -d '\r' \
           | grep '^R|' )

  local dolt_setup
  dolt_setup=$(vc_oracle_translate_for_dolt "$setup")

  local dt_out
  (
    cd "$dir/dt" || exit 1
    vc_oracle_init_repo
    {
      echo "$dolt_setup"
      echo "$q"
    } | "$DOLT" sql -c -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"
  dt_out=$(tr -d '"\r' < "$dir/dt.raw" | grep '^R|')

  vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
}

oracle_rows "unequal_height_criss_cross_merge" "
$UNEQUAL_CRISS
SELECT dolt_checkout('P');
SELECT dolt_merge('Q', '-m', 'final');
"

UNEQUAL_CRISS_EDIT="
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 0), (2, 0);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('Y');
SELECT dolt_checkout('-b', 'X');
UPDATE t SET v = 1 WHERE id = 1;
SELECT dolt_commit('-am', 'x1');
SELECT dolt_commit('--allow-empty', '-m', 'x2');
SELECT dolt_commit('--allow-empty', '-m', 'x3');
SELECT dolt_checkout('Y');
UPDATE t SET v = 7 WHERE id = 2;
SELECT dolt_commit('-am', 'y1');
SELECT dolt_checkout('-b', 'P');
SELECT dolt_merge('X', '--no-ff', '-m', 'P merge');
UPDATE t SET v = 2 WHERE id = 1;
SELECT dolt_commit('-am', 'p2');
SELECT dolt_checkout('X');
SELECT dolt_checkout('-b', 'Q');
SELECT dolt_commit('--allow-empty', '-m', 'q1');
SELECT dolt_merge('Y', '--no-ff', '-m', 'Q merge');
SELECT dolt_checkout('P');
SELECT dolt_merge('Q', '-m', 'final');
"

oracle_rows "unequal_height_criss_cross_keeps_edit" "$UNEQUAL_CRISS_EDIT"

# The merge is stored on P. A later connection has to open that branch;
# the new column and both edited rows must still be there.
oracle_reopen_branch_rows() {
  local name="$1" setup="$2" branch="$3"
  local dir="$TMPROOT/${name}"
  mkdir -p "$dir/dl" "$dir/dt"
  local q="SELECT 'R|' || id || '|' || v || '|' || note FROM t ORDER BY id;"
  local qdt="SELECT CONCAT('R|', id, '|', v, '|', note) FROM t ORDER BY id;"

  printf "%s\n" "$setup" | vc_oracle_run_doltlite "$dir/dl/db" >/dev/null 2>"$dir/dl.err"
  local dl_out
  dl_out=$(printf ".headers off\n.mode list\n%s\n" "$q" \
           | vc_oracle_run_doltlite "$dir/dl/db/$branch" 2>>"$dir/dl.err" \
           | tr -d '\r' \
           | grep '^R|' )

  local dolt_setup
  dolt_setup=$(vc_oracle_translate_for_dolt "$setup")
  (
    cd "$dir/dt" || exit 1
    vc_oracle_init_repo
    printf '%s\n' "$dolt_setup" | "$DOLT" sql -c >/dev/null 2>"$dir/dt.err"
    # SQL checkout stays in that session. The next process follows the repo branch.
    "$DOLT" checkout "$branch" >>"$dir/dt.err" 2>&1
    "$DOLT" sql -r csv -q "$qdt" 2>>"$dir/dt.err"
  ) > "$dir/dt.raw"
  local dt_out
  dt_out=$(tr -d '"\r' < "$dir/dt.raw" | grep '^R|')

  vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
}

oracle_reopen_branch_rows "unequal_height_note_reopen" "
$UNEQUAL_CRISS
SELECT dolt_checkout('P');
ALTER TABLE t ADD COLUMN note TEXT DEFAULT 'n';
UPDATE t SET v = 2 WHERE id = 1;
SELECT dolt_commit('-am', 'p note');
SELECT dolt_merge('Q', '-m', 'final');
" "P"

echo "--- multi-merge fan-in ---"

FANIN="
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 10);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'm1', '--date', '2020-01-01T00:00:00');
SELECT dolt_checkout('-b', 'feat');
INSERT INTO t VALUES (2, 20);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'f1', '--date', '2020-02-01T00:00:00');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (3, 30);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'm2', '--date', '2020-03-01T00:00:00');
SELECT dolt_merge('feat');
INSERT INTO t VALUES (4, 40);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'm3', '--date', '2020-04-01T00:00:00');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (5, 50);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'f2', '--date', '2020-05-01T00:00:00');
SELECT dolt_checkout('main');
SELECT dolt_merge('feat');
"

oracle "fanin_main_feat" "$FANIN" "'main'" "'feat'"
oracle "fanin_feat_main" "$FANIN" "'feat'" "'main'"
oracle "fanin_head_feat" "$FANIN" "'HEAD'" "'feat'"
oracle "fanin_head_parent_feat" "$FANIN" "'HEAD~1'" "'feat'"

echo "--- virtual merge base conflicted cells ---"

# The merge bases m1 and s1 conflict on row 1. The virtual base keeps the
# older value there, and a tip that differs from the other in that cell
# conflicts even when the other tip still holds the older value.
oracle_conflicted_cells() {
  local name="$1" setup="$2"
  local dir="$TMPROOT/${name}_cells"
  mkdir -p "$dir/dl" "$dir/dt"
  local q="SELECT CONCAT('R|', id, '|', v) FROM t ORDER BY id;
SELECT CONCAT('C|', base_v, '|', our_v, '|', their_v) FROM dolt_conflicts_t;"

  local dl_out
  dl_out=$(printf "%s\n.headers off\n.mode list\n%s\n" "$setup" "$q" \
           | vc_oracle_run_doltlite "$dir/dl/db" 2>"$dir/dl.err" \
           | tr -d '\r' \
           | grep -E '^(R|C)\|' )

  local dolt_setup
  dolt_setup=$(vc_oracle_translate_for_dolt "$setup")

  local dt_out
  (
    cd "$dir/dt" || exit 1
    vc_oracle_init_repo
    {
      echo "$dolt_setup"
      echo "$q"
    } | "$DOLT" sql -c -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"
  dt_out=$(tr -d '"\r' < "$dir/dt.raw" | grep -E '^(R|C)\|')

  vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
}

CONFLICTED_BASES="
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 0), (2, 0), (3, 0);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('side');
UPDATE t SET v = 1 WHERE id = 1;
SELECT dolt_commit('-am', 'm1');
SELECT dolt_tag('m1');
SELECT dolt_checkout('side');
UPDATE t SET v = 2 WHERE id = 1;
SELECT dolt_commit('-am', 's1');
SELECT dolt_checkout('main');
BEGIN;
SELECT dolt_merge('side', '--no-ff', '-m', 'mm');
SELECT dolt_conflicts_resolve('--ours', 't');
SELECT dolt_commit('-am', 'mm');
COMMIT;
SELECT dolt_checkout('side');
BEGIN;
SELECT dolt_merge('m1', '--no-ff', '-m', 'sm');
SELECT dolt_conflicts_resolve('--theirs', 't');
SELECT dolt_commit('-am', 'sm');
COMMIT;
SELECT dolt_checkout('main');
UPDATE t SET v = 5 WHERE id = 3;
"

VC_ORACLE_EXPECTATION=allow-error oracle_conflicted_cells "virtual_base_conflicted_clean" "
$CONFLICTED_BASES
SELECT dolt_commit('-am', 'm2');
SELECT dolt_checkout('side');
UPDATE t SET v = 6 WHERE id = 2;
SELECT dolt_commit('-am', 's2');
SELECT dolt_checkout('main');
SELECT dolt_merge('side');
"

VC_ORACLE_EXPECTATION=allow-error oracle_conflicted_cells "virtual_base_conflicted_tips_differ" "
$CONFLICTED_BASES
SELECT dolt_commit('-am', 'm2');
SELECT dolt_checkout('side');
UPDATE t SET v = 6 WHERE id = 2;
UPDATE t SET v = 7 WHERE id = 1;
SELECT dolt_commit('-am', 's2');
SELECT dolt_checkout('main');
BEGIN;
SELECT dolt_merge('side');
"

VC_ORACLE_EXPECTATION=allow-error oracle_conflicted_cells "virtual_base_conflicted_back_to_base" "
$CONFLICTED_BASES
UPDATE t SET v = 0 WHERE id = 1;
SELECT dolt_commit('-am', 'm2');
SELECT dolt_checkout('side');
UPDATE t SET v = 6 WHERE id = 2;
SELECT dolt_commit('-am', 's2');
SELECT dolt_checkout('main');
BEGIN;
SELECT dolt_merge('side');
"

echo "--- error paths ---"

vc_oracle_error "bad_ref1" "
$LINEAR
SELECT dolt_merge_base('nope', 'main');
"

vc_oracle_error "bad_ref2" "
$LINEAR
SELECT dolt_merge_base('main', 'nope');
"

vc_oracle_error "no_args" "
$LINEAR
SELECT dolt_merge_base();
"

vc_oracle_error "one_arg" "
$LINEAR
SELECT dolt_merge_base('main');
"

vc_oracle_error "three_args" "
$LINEAR
SELECT dolt_merge_base('main', 'main', 'main');
"

vc_oracle_finish
