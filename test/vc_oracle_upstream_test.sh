#!/bin/bash
# Compare which upstream each branch tracks, and what push and pull with no
# arguments do with it. Names and row counts only; not hashes or dates.
# Not compared: delete and rename. Dolt leaves a deleted branch's upstream for
# the next branch of that name and drops it on rename; DoltLite follows git.

set -u

source "$(dirname "$0")/lib/vc_oracle_common.sh"
vc_oracle_setup "$@" || exit 1

# $seed/$advance/$consume; @REMOTE@ is substituted with the remote URL/dir.
remote_flow() {
  local name="$1" seed="$2" advance="$3" consume="$4" dl_query="$5" dt_query="$6"
  local dir="$TMPROOT/$name"; mkdir -p "$dir"

  local dl_remote="file://$dir/remote.db"
  local dl_src="$dir/src.db" dl_con="$dir/con.db"
  printf '%s\n' "${seed//@REMOTE@/$dl_remote}" \
    | vc_oracle_run_doltlite "$dl_src" >/dev/null 2>"$dir/dl_seed.err"
  printf 'SELECT dolt_clone('"'"'%s'"'"');\n' "$dl_remote" \
    | vc_oracle_run_doltlite "$dl_con" >/dev/null 2>"$dir/dl_clone.err"
  if [ -n "$advance" ]; then
    printf '%s\n' "${advance//@REMOTE@/$dl_remote}" \
      | vc_oracle_run_doltlite "$dl_src" >/dev/null 2>"$dir/dl_advance.err"
  fi
  if [ -n "$consume" ]; then
    printf '%s\n' "$consume" | vc_oracle_run_doltlite "$dl_con" >/dev/null 2>"$dir/dl_consume.err"
  fi
  local dl_out
  dl_out=$(printf '.headers off\n.mode list\n%s\n' "$dl_query" \
           | vc_oracle_run_doltlite "$dl_con" 2>"$dir/dl.err" | tr -d '\r' | grep '^R|' | sort)

  local dt_remote="$dir/dt_remote"
  local dt_seed dt_advance dt_consume dt_q
  dt_seed=$(vc_oracle_translate_for_dolt "${seed//@REMOTE@/file://$dt_remote}")
  dt_advance=$(vc_oracle_translate_for_dolt "${advance//@REMOTE@/file://$dt_remote}")
  dt_consume=$(vc_oracle_translate_for_dolt "$consume")
  dt_q=$(vc_oracle_translate_for_dolt "$dt_query")
  local dt_out
  (
    mkdir -p "$dir/dsrc" "$dt_remote"
    cd "$dir/dsrc" || exit 1
    "$DOLT" init --name oracle --email oracle@test >/dev/null 2>&1
    printf '%s\n' "$dt_seed" | "$DOLT" sql -c >/dev/null 2>"$dir/dt_seed.err"
    cd "$dir" || exit 1
    "$DOLT" clone "file://$dt_remote" dcon >/dev/null 2>"$dir/dt_clone.err"
    if [ -n "$dt_advance" ]; then
      ( cd "$dir/dsrc" && printf '%s\n' "$dt_advance" | "$DOLT" sql -c >/dev/null 2>"$dir/dt_advance.err" )
    fi
    cd "$dir/dcon" || exit 1
    if [ -n "$dt_consume" ]; then
      printf '%s\n' "$dt_consume" | "$DOLT" sql -c >/dev/null 2>"$dir/dt_consume.err"
    fi
    printf '%s\n' "$dt_q" | "$DOLT" sql -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"
  dt_out=$(tr -d '"\r' < "$dir/dt.raw" | grep '^R|' | sort)

  vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
}

echo "=== Version Control Oracle Test: branch upstreams ==="
echo ""

SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1,'one');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feature');
INSERT INTO t VALUES (2,'two');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_checkout('main');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','feature');
"
UP_DL="SELECT 'R|'||name||'|'||coalesce(remote,'')||'|'||coalesce(branch,'') FROM dolt_branches ORDER BY name;"
UP_DT="SELECT CONCAT('R|',name,'|',coalesce(remote,''),'|',coalesce(branch,'')) FROM dolt_branches ORDER BY name;"
ROWS_DL="SELECT 'R|rows|'||count(*) FROM t;"
ROWS_DT="SELECT CONCAT('R|rows|',count(*)) FROM t;"
TRACK_DL="SELECT 'R|'||name||'|'||latest_commit_message FROM dolt_remote_branches ORDER BY name;"
TRACK_DT="SELECT CONCAT('R|',name,'|',latest_commit_message) FROM dolt_remote_branches ORDER BY name;"

up_flow() {
  remote_flow "$1" "$SEED" "$2" "$3" "$UP_DL" "$UP_DT"
}

echo "--- which branches track what ---"
up_flow "clone_tracks_the_cloned_branch" "" ""
up_flow "checkout_of_remote_branch_tracks_it" "" \
  "SELECT dolt_checkout('feature');"
up_flow "checkout_track" "" \
  "SELECT dolt_checkout('--track','origin/feature');"
up_flow "checkout_b_track" "" \
  "SELECT dolt_checkout('-b','mine','--track','origin/feature');"
up_flow "plain_new_branch_tracks_nothing" "" \
  "SELECT dolt_branch('plain');"
up_flow "push_u_sets_upstream" "" \
  "SELECT dolt_checkout('-b','mine');
INSERT INTO t VALUES (10,'ten');
SELECT dolt_commit('-A','-m','mine');
SELECT dolt_push('-u','origin','mine');"
up_flow "push_set_upstream_long_form" "" \
  "SELECT dolt_checkout('-b','mine');
SELECT dolt_push('--set-upstream','origin','mine');"
up_flow "push_without_u_sets_nothing" "" \
  "SELECT dolt_checkout('-b','mine');
SELECT dolt_push('origin','mine');"

echo "--- push with no branch ---"
remote_flow "argless_push_uses_upstream" "$SEED" "" \
  "SELECT dolt_checkout('-b','mine');
INSERT INTO t VALUES (10,'ten');
SELECT dolt_commit('-A','-m','mine1');
SELECT dolt_push('-u','origin','mine');
INSERT INTO t VALUES (11,'eleven');
SELECT dolt_commit('-A','-m','mine2');
SELECT dolt_push();" "$TRACK_DL" "$TRACK_DT"
remote_flow "argless_push_on_cloned_branch" "$SEED" "" \
  "INSERT INTO t VALUES (10,'ten');
SELECT dolt_commit('-A','-m','local main');
SELECT dolt_push();" "$TRACK_DL" "$TRACK_DT"
VC_ORACLE_EXPECTATION=allow-error remote_flow "argless_push_without_upstream_pushes_nothing" "$SEED" "" \
  "SELECT dolt_checkout('-b','mine');
INSERT INTO t VALUES (10,'ten');
SELECT dolt_commit('-A','-m','mine1');
SELECT dolt_push();" "$TRACK_DL" "$TRACK_DT"

echo "--- pull with no branch ---"
FEATURE_ADVANCE="
SELECT dolt_checkout('feature');
INSERT INTO t VALUES (3,'three');
SELECT dolt_commit('-A','-m','c3');
SELECT dolt_push('origin','feature');
"
remote_flow "argless_pull_uses_upstream" "$SEED" "$FEATURE_ADVANCE" \
  "SELECT dolt_checkout('feature');
SELECT dolt_pull();" "$ROWS_DL" "$ROWS_DT"
remote_flow "argless_pull_on_branch_tracking_another_name" "$SEED" "$FEATURE_ADVANCE" \
  "SELECT dolt_checkout('-b','mine','--track','origin/feature');
SELECT dolt_pull();" "$ROWS_DL" "$ROWS_DT"

echo "--- delete checks the upstream ---"
BR_DL="SELECT 'R|' || name FROM dolt_branches;"
BR_DT="SELECT concat('R|', name) FROM dolt_branches;"
remote_flow "delete_branch_level_with_upstream" "$SEED" "" \
  "SELECT dolt_checkout('feature');
SELECT dolt_checkout('main');
SELECT dolt_branch('-d','feature');" "$BR_DL" "$BR_DT"
VC_ORACLE_EXPECTATION=allow-error remote_flow "delete_branch_ahead_of_upstream_refused" "$SEED" "" \
  "SELECT dolt_checkout('feature');
INSERT INTO t VALUES (20,'twenty');
SELECT dolt_commit('-A','-m','ahead');
SELECT dolt_checkout('main');
SELECT dolt_merge('feature');
SELECT dolt_branch('-d','feature');" "$BR_DL" "$BR_DT"

vc_oracle_finish
