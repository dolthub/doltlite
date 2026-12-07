#!/bin/bash
# After clone, fetch/pull later pushes vs Dolt. file:// .db vs directory remote;
# hashes/dates are never compared.

set -u

source "$(dirname "$0")/lib/vc_oracle_common.sh"
vc_oracle_setup "$@" || exit 1

# seed (source push), advance (more from source), consume (cloned consumer). @REMOTE@.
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
  printf '%s\n' "$consume" | vc_oracle_run_doltlite "$dl_con" >/dev/null 2>"$dir/dl_consume.err"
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
    printf '%s\n' "$dt_consume" | "$DOLT" sql -c >/dev/null 2>"$dir/dt_consume.err"
    printf '%s\n' "$dt_q" | "$DOLT" sql -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"
  dt_out=$(tr -d '"\r' < "$dir/dt.raw" | grep '^R|' | sort)

  local dl_seed_sql dl_adv_sql dl_con_sql dl_q
  dl_seed_sql=$(printf '%s\n' "${seed//@REMOTE@/$dl_remote}")
  dl_adv_sql=$(printf '%s\n' "${advance//@REMOTE@/$dl_remote}")
  dl_con_sql=$(printf '%s\n' "$consume")
  dl_q=$(printf '.headers off\n.mode list\n%s\n' "$dl_query")
  if [ -n "$advance" ]; then
    vc_oracle_assert_refusal_files "$name" \
      "$dl_seed_sql" "$dir/dl_seed.err" "$dt_seed" "$dir/dt_seed.err" \
      "$dl_adv_sql" "$dir/dl_advance.err" "$dt_advance" "$dir/dt_advance.err" \
      "$dl_con_sql" "$dir/dl_consume.err" "$dt_consume" "$dir/dt_consume.err" \
      "$dl_q" "$dir/dl.err" "$dt_q" "$dir/dt.err"
  else
    vc_oracle_assert_refusal_files "$name" \
      "$dl_seed_sql" "$dir/dl_seed.err" "$dt_seed" "$dir/dt_seed.err" \
      "$dl_con_sql" "$dir/dl_consume.err" "$dt_consume" "$dir/dt_consume.err" \
      "$dl_q" "$dir/dl.err" "$dt_q" "$dir/dt.err"
  fi
  vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
}

echo "=== Version Control Oracle Test: fetch/pull convergence ==="
echo ""

FF_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1,'one');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
"
FF_ADVANCE="
INSERT INTO t VALUES (2,'two');
SELECT dolt_commit('-A','-m','c2');
INSERT INTO t VALUES (3,'three');
SELECT dolt_commit('-A','-m','c3');
SELECT dolt_push('origin','main');
"
FF_PULL="SELECT dolt_pull('origin','main');"

echo "--- multi-ref push continues after non-fast-forward rejections ---"
PUSH_SEED="$FF_SEED
SELECT dolt_branch('stale');
SELECT dolt_push('origin','stale');
"
PUSH_ADVANCE="$FF_ADVANCE
SELECT dolt_push('origin','main:stale');
"
PUSH_LOCAL="
INSERT INTO t VALUES (100,'local');
SELECT dolt_commit('-A','-m','local');
SELECT dolt_branch('b2');
SELECT dolt_branch('b3');
SELECT dolt_branch('stale');
"
for mode in first last multiple mapped; do
  pushed=b2
  fetch_extra=""
  case "$mode" in
    first) refs="'main','b2'" ;;
    last) refs="'b2','main'" ;;
    multiple) refs="'main','b2','stale','b3'"; fetch_extra="SELECT dolt_fetch('origin','b3');" ;;
    mapped) refs="'main:main','b2:renamed'"; pushed=renamed ;;
  esac
  VC_ORACLE_EXPECTATION=allow-error remote_flow "push_rejection_$mode" \
    "$PUSH_SEED" "$PUSH_ADVANCE" \
    "$PUSH_LOCAL
     SELECT dolt_push('origin',$refs);
     SELECT dolt_fetch('origin','$pushed');
     $fetch_extra" \
    "SELECT 'R|tracking|'||name||'|'||latest_commit_message FROM dolt_remote_branches;
     SELECT 'R|row|'||id||'|'||v FROM dolt_at_t('origin/$pushed');" \
    "SELECT CONCAT('R|tracking|',name,'|',latest_commit_message) FROM dolt_remote_branches;
     SELECT CONCAT('R|row|',id,'|',v) FROM t AS OF 'origin/$pushed';"
done

echo "--- fast-forward pull ---"
remote_flow "ff_contents" "$FF_SEED" "$FF_ADVANCE" "$FF_PULL" \
  "SELECT 'R|'||id||'|'||v FROM t;" \
  "SELECT CONCAT('R|',id,'|',v) FROM t;"
remote_flow "ff_log_messages" "$FF_SEED" "$FF_ADVANCE" "$FF_PULL" \
  "SELECT 'R|'||message FROM dolt_log;" \
  "SELECT CONCAT('R|',message) FROM dolt_log;"
remote_flow "ff_log_count" "$FF_SEED" "$FF_ADVANCE" "$FF_PULL" \
  "SELECT 'R|'||count(*) FROM dolt_log;" \
  "SELECT CONCAT('R|',count(*)) FROM dolt_log;"

echo "--- fast-forward-only pull ancestry ---"
LOCAL_AHEAD="
INSERT INTO t VALUES (100,'local');
SELECT dolt_commit('-A','-m','local ahead');
"
FF_STATE_DL="
SELECT 'R|row|'||id||'|'||v FROM t;
SELECT 'R|log|'||message FROM dolt_log;
SELECT 'R|status|'||table_name||'|'||staged||'|'||status FROM dolt_status;
SELECT 'R|tracking|'||latest_commit_message FROM dolt_remote_branches WHERE name='remotes/origin/main';
SELECT 'R|staged|'||id||'|'||v FROM dolt_at_t('STAGED');
"
FF_STATE_DT="
SELECT CONCAT('R|row|',id,'|',v) FROM t;
SELECT CONCAT('R|log|',message) FROM dolt_log;
SELECT CONCAT('R|status|',table_name,'|',staged,'|',status) FROM dolt_status;
SELECT CONCAT('R|tracking|',latest_commit_message) FROM dolt_remote_branches WHERE name='remotes/origin/main';
SELECT CONCAT('R|staged|',id,'|',v) FROM t AS OF 'STAGED';
"
for pull_args in "'--ff-only','origin','main'" "'--ff-only','origin'" "'--ff-only'"; do
  case "$pull_args" in
    *main*) mode=explicit ;;
    *origin*) mode=remote ;;
    *) mode=default ;;
  esac
  remote_flow "ff_only_ahead_$mode" "$FF_SEED" "" \
    "$LOCAL_AHEAD SELECT dolt_pull($pull_args);" \
    "$FF_STATE_DL" "$FF_STATE_DT"
done
remote_flow "ff_only_ahead_keeps_staged_and_working" "$FF_SEED" "" \
  "$LOCAL_AHEAD
   UPDATE t SET v='staged' WHERE id=1;
   SELECT dolt_add('t');
   INSERT INTO t VALUES (101,'unstaged');
   SELECT dolt_pull('--ff-only','origin','main');" \
  "$FF_STATE_DL" "$FF_STATE_DT"
remote_flow "ff_only_equal" "$FF_SEED" "" \
  "SELECT dolt_pull('--ff-only','origin','main');" \
  "$FF_STATE_DL" "$FF_STATE_DT"
remote_flow "ff_only_behind" "$FF_SEED" "$FF_ADVANCE" \
  "SELECT dolt_pull('--ff-only','origin','main');" \
  "$FF_STATE_DL" "$FF_STATE_DT"
VC_ORACLE_EXPECTATION=allow-error remote_flow "ff_only_diverged_refuses" "$FF_SEED" "$FF_ADVANCE" \
  "$LOCAL_AHEAD SELECT dolt_pull('--ff-only','origin','main');" \
  "$FF_STATE_DL" "$FF_STATE_DT"

echo "--- fetch then track origin/main ---"
FETCH_TRACK="
SELECT dolt_fetch('origin','main');
SELECT dolt_checkout('-b','topic','origin/main');
"
remote_flow "fetch_track_contents" "$FF_SEED" "$FF_ADVANCE" "$FETCH_TRACK" \
  "SELECT 'R|'||active_branch()||'|'||count(*) FROM t;" \
  "SELECT CONCAT('R|',active_branch(),'|',count(*)) FROM t;"

echo "--- fresh remote non-main branch pull/fetch ---"
NONMAIN_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1,'base');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_checkout('-b','feature');
INSERT INTO t VALUES (2,'feature-base');
SELECT dolt_commit('-A','-m','feature base');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','feature');
"
NONMAIN_ADVANCE="
INSERT INTO t VALUES (3,'feature-remote');
SELECT dolt_commit('-A','-m','feature remote');
SELECT dolt_push('origin','feature');
"
remote_flow "nonmain_pull_contents" "$NONMAIN_SEED" "$NONMAIN_ADVANCE" \
  "SELECT dolt_pull('origin','feature');" \
  "SELECT 'R|'||active_branch()||'|'||id||'|'||v FROM t;" \
  "SELECT CONCAT('R|',active_branch(),'|',id,'|',v) FROM t;"
remote_flow "nonmain_fetch_track_contents" "$NONMAIN_SEED" "$NONMAIN_ADVANCE" \
  "SELECT dolt_fetch('origin','feature'); SELECT dolt_checkout('-b','topic','origin/feature');" \
  "SELECT 'R|'||active_branch()||'|'||id||'|'||v FROM t;" \
  "SELECT CONCAT('R|',active_branch(),'|',id,'|',v) FROM t;"

echo "--- pull remote branch into current branch ---"
REMOTE_REF_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1,'base');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
"
REMOTE_REF_ADVANCE="
SELECT dolt_checkout('-b','other');
INSERT INTO t VALUES (2,'remote-other');
SELECT dolt_commit('-A','-m','remote other');
SELECT dolt_push('origin','other');
"
remote_flow "pull_remote_ref_without_local_branch" \
  "$REMOTE_REF_SEED" "$REMOTE_REF_ADVANCE" \
  "SELECT dolt_pull('origin','other');" \
  "SELECT 'R|active|'||active_branch();
   SELECT 'R|rows|'||group_concat(id||':'||v, ',') FROM (SELECT id,v FROM t ORDER BY id);
   SELECT 'R|local-other|'||count(*) FROM dolt_branches WHERE name='other';" \
  "SELECT CONCAT('R|active|',active_branch());
   SELECT CONCAT('R|rows|',group_concat(CONCAT(id,':',v) ORDER BY id SEPARATOR ',')) FROM t;
   SELECT CONCAT('R|local-other|',count(*)) FROM dolt_branches WHERE name='other';"

remote_flow "pull_remote_ref_leaves_divergent_local_namesake" \
  "$REMOTE_REF_SEED" "$REMOTE_REF_ADVANCE" \
  "SELECT dolt_branch('other');
   SELECT dolt_checkout('other');
   INSERT INTO t VALUES (3,'local-other');
   SELECT dolt_commit('-A','-m','local other');
   SELECT dolt_checkout('main');
   SELECT dolt_pull('origin','other');" \
  "SELECT 'R|active|'||active_branch();
   SELECT 'R|main|'||group_concat(id||':'||v, ',') FROM (SELECT id,v FROM t ORDER BY id);
   SELECT 'R|other|'||group_concat(id||':'||v, ',') FROM (SELECT id,v FROM dolt_at_t WHERE commit_ref='other' ORDER BY id);" \
  "SELECT CONCAT('R|active|',active_branch());
   SELECT CONCAT('R|main|',group_concat(CONCAT(id,':',v) ORDER BY id SEPARATOR ',')) FROM t;
   SELECT CONCAT('R|other|',group_concat(CONCAT(id,':',v) ORDER BY id SEPARATOR ',')) FROM t AS OF 'other';"

remote_flow "pull_remote_ref_merges_into_divergent_current" \
  "$REMOTE_REF_SEED" "$REMOTE_REF_ADVANCE" \
  "INSERT INTO t VALUES (3,'local-main');
   SELECT dolt_commit('-A','-m','local main');
   SELECT dolt_pull('origin','other');" \
  "SELECT 'R|active|'||active_branch();
   SELECT 'R|rows|'||group_concat(id||':'||v, ',') FROM (SELECT id,v FROM t ORDER BY id);
   SELECT 'R|local-other|'||count(*) FROM dolt_branches WHERE name='other';" \
  "SELECT CONCAT('R|active|',active_branch());
   SELECT CONCAT('R|rows|',group_concat(CONCAT(id,':',v) ORDER BY id SEPARATOR ',')) FROM t;
   SELECT CONCAT('R|local-other|',count(*)) FROM dolt_branches WHERE name='other';"

VC_ORACLE_EXPECTATION=allow-error remote_flow "pull_remote_ref_dirty_current_fails_without_local_branch" \
  "$REMOTE_REF_SEED" "$REMOTE_REF_ADVANCE" \
  "INSERT INTO t VALUES (3,'dirty-main');
   SELECT dolt_pull('origin','other');" \
  "SELECT 'R|active|'||active_branch();
   SELECT 'R|rows|'||group_concat(id||':'||v, ',') FROM (SELECT id,v FROM t ORDER BY id);
   SELECT 'R|local-other|'||count(*) FROM dolt_branches WHERE name='other';" \
  "SELECT CONCAT('R|active|',active_branch());
   SELECT CONCAT('R|rows|',group_concat(CONCAT(id,':',v) ORDER BY id SEPARATOR ',')) FROM t;
   SELECT CONCAT('R|local-other|',count(*)) FROM dolt_branches WHERE name='other';"

echo "--- divergent pull from refreshed remote tracking branch ---"
TOPIC_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1,'base');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
SELECT dolt_checkout('-b','branchA');
INSERT INTO t VALUES (2,'branchA-base');
SELECT dolt_commit('-A','-m','branchA base');
SELECT dolt_push('origin','branchA');
SELECT dolt_checkout('main');
"
TOPIC_ADVANCE="
SELECT dolt_checkout('branchA');
INSERT INTO t VALUES (200,'branchA-remote');
SELECT dolt_commit('-A','-m','branchA remote');
SELECT dolt_push('origin','branchA');
SELECT dolt_checkout('main');
"
TOPIC_PULL="
SELECT dolt_fetch('origin','branchA');
SELECT dolt_checkout('-b','topic','origin/branchA');
INSERT INTO t VALUES (100,'topic-local');
SELECT dolt_commit('-A','-m','topic local');
SELECT dolt_pull('origin','branchA');
"
remote_flow "tracking_branch_pull_contents" "$TOPIC_SEED" "$TOPIC_ADVANCE" "$TOPIC_PULL" \
  "SELECT 'R|'||active_branch()||'|'||id||'|'||v FROM t;" \
  "SELECT CONCAT('R|',active_branch(),'|',id,'|',v) FROM t;"
remote_flow "tracking_branch_pull_log_count" "$TOPIC_SEED" "$TOPIC_ADVANCE" "$TOPIC_PULL" \
  "SELECT 'R|'||active_branch()||'|'||count(*) FROM dolt_log;" \
  "SELECT CONCAT('R|',active_branch(),'|',count(*)) FROM dolt_log;"

echo "--- divergent pull auto-merge (no conflict) ---"
MERGE_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1,'base');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
"
MERGE_ADVANCE="
INSERT INTO t VALUES (200,'from-remote');
SELECT dolt_commit('-A','-m','remote row');
SELECT dolt_push('origin','main');
"
MERGE_PULL="
INSERT INTO t VALUES (100,'from-local');
SELECT dolt_commit('-A','-m','local row');
SELECT dolt_pull('origin','main');
"
remote_flow "merge_contents" "$MERGE_SEED" "$MERGE_ADVANCE" "$MERGE_PULL" \
  "SELECT 'R|'||id||'|'||v FROM t;" \
  "SELECT CONCAT('R|',id,'|',v) FROM t;"
remote_flow "merge_rowcount" "$MERGE_SEED" "$MERGE_ADVANCE" "$MERGE_PULL" \
  "SELECT 'R|'||count(*) FROM t;" \
  "SELECT CONCAT('R|',count(*)) FROM t;"
remote_flow "merge_log_count" "$MERGE_SEED" "$MERGE_ADVANCE" "$MERGE_PULL" \
  "SELECT 'R|'||count(*) FROM dolt_log;" \
  "SELECT CONCAT('R|',count(*)) FROM dolt_log;"

echo "--- divergent pull auto-merge (schema + data) ---"
SCHEMA_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1,'base');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
"
SCHEMA_ADVANCE="
ALTER TABLE t ADD COLUMN note TEXT DEFAULT 'remote-default';
UPDATE t SET note='remote-note' WHERE id=1;
INSERT INTO t(id,v,note) VALUES (200,'from-remote','remote-row');
SELECT dolt_commit('-A','-m','remote schema');
SELECT dolt_push('origin','main');
"
SCHEMA_PULL="
INSERT INTO t VALUES (100,'from-local');
SELECT dolt_commit('-A','-m','local row');
SELECT dolt_pull('origin','main');
"
remote_flow "merge_schema_rows" "$SCHEMA_SEED" "$SCHEMA_ADVANCE" "$SCHEMA_PULL" \
  "SELECT 'R|'||id||'|'||v||'|'||IFNULL(note,'NULL') FROM t;" \
  "SELECT CONCAT('R|',id,'|',v,'|',IFNULL(note,'NULL')) FROM t;"
remote_flow "merge_schema_shape" "$SCHEMA_SEED" "$SCHEMA_ADVANCE" "$SCHEMA_PULL" \
  "SELECT 'R|'||name FROM pragma_table_info('t') ORDER BY cid;" \
  "SELECT CONCAT('R|',column_name) FROM information_schema.columns WHERE table_name='t' ORDER BY ordinal_position;"

echo "--- divergent pull auto-merge (new table + local row) ---"
TABLE_ADVANCE="
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO u VALUES (7,'remote-table');
SELECT dolt_commit('-A','-m','remote table');
SELECT dolt_push('origin','main');
"
remote_flow "merge_new_table_and_local_row" "$MERGE_SEED" "$TABLE_ADVANCE" "$MERGE_PULL" \
  "SELECT 'R|t|'||id||'|'||v FROM t UNION ALL SELECT 'R|u|'||id||'|'||v FROM u;" \
  "SELECT CONCAT('R|t|',id,'|',v) FROM t UNION ALL SELECT CONCAT('R|u|',id,'|',v) FROM u;"

# Conflict: compare post-state, not error text.
echo "--- divergent pull conflict post-state ---"
CONFLICT_ADVANCE="
UPDATE t SET v='from-remote' WHERE id=1;
SELECT dolt_commit('-A','-m','remote update');
SELECT dolt_push('origin','main');
"
CONFLICT_PULL="
UPDATE t SET v='from-local' WHERE id=1;
SELECT dolt_commit('-A','-m','local update');
SELECT dolt_pull('origin','main');
"
VC_ORACLE_EXPECTATION=allow-error remote_flow "pull_conflict_poststate" "$MERGE_SEED" "$CONFLICT_ADVANCE" "$CONFLICT_PULL" \
  "SELECT 'R|'||(SELECT count(*) FROM dolt_conflicts)||'|'||(SELECT v FROM t WHERE id=1);" \
  "SELECT CONCAT('R|',(SELECT COUNT(*) FROM dolt_conflicts),'|',(SELECT v FROM t WHERE id=1));"

echo "--- divergent pull auto-merge (independent indexes) ---"
INDEX_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v VARCHAR(32), tag VARCHAR(32));
INSERT INTO t VALUES (1,'base','base-tag');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
"
INDEX_ADVANCE="
CREATE INDEX t_v_idx ON t(v);
INSERT INTO t VALUES (200,'from-remote','remote-tag');
SELECT dolt_commit('-A','-m','remote index');
SELECT dolt_push('origin','main');
"
INDEX_PULL="
CREATE INDEX t_tag_idx ON t(tag);
INSERT INTO t VALUES (100,'from-local','local-tag');
SELECT dolt_commit('-A','-m','local index');
SELECT dolt_pull('origin','main');
"
remote_flow "merge_independent_indexes_rows" "$INDEX_SEED" "$INDEX_ADVANCE" "$INDEX_PULL" \
  "SELECT 'R|row|'||id||'|'||v||'|'||tag FROM t
   UNION ALL
   SELECT 'R|idx|'||name FROM pragma_index_list('t') WHERE name IN ('t_tag_idx','t_v_idx');" \
  "SELECT CONCAT('R|row|',id,'|',v,'|',tag) FROM t
   UNION ALL
   SELECT CONCAT('R|idx|',index_name) FROM information_schema.statistics
    WHERE table_name='t' AND index_name IN ('t_tag_idx','t_v_idx');"

echo "--- divergent pull auto-merge (rename/add column + local insert) ---"
RENAME_ADVANCE="
ALTER TABLE t RENAME COLUMN v TO val;
ALTER TABLE t ADD COLUMN note TEXT DEFAULT 'remote-default';
UPDATE t SET note='remote-note' WHERE id=1;
INSERT INTO t(id,val,note) VALUES (200,'from-remote','remote-row');
SELECT dolt_commit('-A','-m','remote rename');
SELECT dolt_push('origin','main');
"
remote_flow "merge_rename_add_column_local_insert" "$SCHEMA_SEED" "$RENAME_ADVANCE" "$SCHEMA_PULL" \
  "SELECT 'R|col|'||name FROM pragma_table_info('t')
   UNION ALL
   SELECT 'R|row|'||id||'|'||val||'|'||IFNULL(note,'NULL') FROM t;" \
  "SELECT CONCAT('R|col|',column_name) FROM information_schema.columns WHERE table_name='t'
   UNION ALL
   SELECT CONCAT('R|row|',id,'|',val,'|',IFNULL(note,'NULL')) FROM t;"

echo "--- divergent pull conflict (remote drop + local edit) ---"
DROP_ADVANCE="
DROP TABLE t;
SELECT dolt_commit('-A','-m','remote drop');
SELECT dolt_push('origin','main');
"
DROP_PULL="
UPDATE t SET v='from-local' WHERE id=1;
SELECT dolt_commit('-A','-m','local edit');
SELECT dolt_pull('origin','main');
"
VC_ORACLE_EXPECTATION=allow-error remote_flow "pull_drop_edit_conflict_poststate" "$MERGE_SEED" "$DROP_ADVANCE" "$DROP_PULL" \
  "SELECT 'R|conflicts|'||(SELECT count(*) FROM dolt_conflicts)
   UNION ALL
   SELECT 'R|tables|'||count(*) FROM sqlite_master WHERE type='table' AND name='t';" \
  "SELECT CONCAT('R|conflicts|',(SELECT COUNT(*) FROM dolt_conflicts))
   UNION ALL
   SELECT CONCAT('R|tables|',count(*)) FROM information_schema.tables
    WHERE table_schema=database() AND table_name='t';"

echo "--- multi-branch fetch + tracking ---"
MB_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1,'base');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
SELECT dolt_checkout('-b','featA');
INSERT INTO t VALUES (2,'a');
SELECT dolt_commit('-A','-m','a');
SELECT dolt_push('origin','featA');
SELECT dolt_checkout('main');
SELECT dolt_checkout('-b','featB');
INSERT INTO t VALUES (3,'b');
SELECT dolt_commit('-A','-m','b');
SELECT dolt_push('origin','featB');
SELECT dolt_checkout('main');
"
remote_flow "mb_featA" "$MB_SEED" "" \
  "SELECT dolt_fetch('origin','featA'); SELECT dolt_checkout('-b','ta','origin/featA');" \
  "SELECT 'R|'||id||'|'||v FROM t;" \
  "SELECT CONCAT('R|',id,'|',v) FROM t;"
remote_flow "mb_featB" "$MB_SEED" "" \
  "SELECT dolt_fetch('origin','featB'); SELECT dolt_checkout('-b','tb','origin/featB');" \
  "SELECT 'R|'||id||'|'||v FROM t;" \
  "SELECT CONCAT('R|',id,'|',v) FROM t;"

echo ""
echo "--- schema objects (views, triggers, indexes) ---"

# Per-engine scripts: trigger bodies cannot share SQLite vs MySQL dialect.
remote_flow_dual() {
  local name="$1" dl_seed="$2" dt_seed="$3" advance_dl="$4" advance_dt="$5" consume="$6" dl_query="$7" dt_query="$8"
  local dir="$TMPROOT/$name"; mkdir -p "$dir"

  local dl_remote="file://$dir/remote.db"
  local dl_src="$dir/src.db" dl_con="$dir/con.db"
  printf '%s\n' "${dl_seed//@REMOTE@/$dl_remote}" \
    | vc_oracle_run_doltlite "$dl_src" >/dev/null 2>"$dir/dl_seed.err"
  printf 'SELECT dolt_clone('"'"'%s'"'"');\n' "$dl_remote" \
    | vc_oracle_run_doltlite "$dl_con" >/dev/null 2>"$dir/dl_clone.err"
  if [ -n "$advance_dl" ]; then
    printf '%s\n' "${advance_dl//@REMOTE@/$dl_remote}" \
      | vc_oracle_run_doltlite "$dl_src" >/dev/null 2>"$dir/dl_advance.err"
  fi
  printf '%s\n' "$consume" | vc_oracle_run_doltlite "$dl_con" >/dev/null 2>"$dir/dl_consume.err"
  local dl_out
  dl_out=$(printf '.headers off\n.mode list\n%s\n' "$dl_query" \
           | vc_oracle_run_doltlite "$dl_con" 2>"$dir/dl.err" | tr -d '\r' | grep '^R|' | sort)

  local dt_remote="$dir/dt_remote"
  local dt_seed dt_advance dt_consume dt_q
  dt_seed=$(vc_oracle_translate_for_dolt "${dt_seed//@REMOTE@/file://$dt_remote}")
  dt_advance=$(vc_oracle_translate_for_dolt "${advance_dt//@REMOTE@/file://$dt_remote}")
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
    printf '%s\n' "$dt_consume" | "$DOLT" sql -c >/dev/null 2>"$dir/dt_consume.err"
    printf '%s\n' "$dt_q" | "$DOLT" sql -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"
  dt_out=$(tr -d '"\r' < "$dir/dt.raw" | grep '^R|' | sort)

  local dl_seed_sql dl_adv_sql dl_con_sql dl_q
  dl_seed_sql=$(printf '%s\n' "${dl_seed//@REMOTE@/$dl_remote}")
  dl_adv_sql=$(printf '%s\n' "${advance_dl//@REMOTE@/$dl_remote}")
  dl_con_sql=$(printf '%s\n' "$consume")
  dl_q=$(printf '.headers off\n.mode list\n%s\n' "$dl_query")
  if [ -n "$advance_dl$advance_dt" ]; then
    vc_oracle_assert_refusal_files "$name" \
      "$dl_seed_sql" "$dir/dl_seed.err" "$dt_seed" "$dir/dt_seed.err" \
      "$dl_adv_sql" "$dir/dl_advance.err" "$dt_advance" "$dir/dt_advance.err" \
      "$dl_con_sql" "$dir/dl_consume.err" "$dt_consume" "$dir/dt_consume.err" \
      "$dl_q" "$dir/dl.err" "$dt_q" "$dir/dt.err"
  else
    vc_oracle_assert_refusal_files "$name" \
      "$dl_seed_sql" "$dir/dl_seed.err" "$dt_seed" "$dir/dt_seed.err" \
      "$dl_con_sql" "$dir/dl_consume.err" "$dt_consume" "$dir/dt_consume.err" \
      "$dl_q" "$dir/dl.err" "$dt_q" "$dir/dt.err"
  fi
  vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
}

SO_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 10), (2, 10);
CREATE VIEW w AS SELECT id FROM t;
CREATE INDEX idx ON t(v);
SELECT dolt_commit('-Am','base with objects');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
"

remote_flow "clone_carries_view_and_index" "$SO_SEED" "" "" \
  "SELECT 'R|w|'||group_concat(id, ',') FROM (SELECT id FROM w ORDER BY id);
   SELECT 'R|idx|'||count(*) FROM sqlite_master WHERE name='idx';
   SELECT 'R|rows|'||group_concat(id, ',') FROM (SELECT id FROM t WHERE v = 10 ORDER BY id);" \
  "SELECT CONCAT('R|w|', group_concat(id ORDER BY id SEPARATOR ',')) FROM w;
   SELECT CONCAT('R|idx|', count(*)) FROM information_schema.statistics WHERE table_name='t' AND index_name='idx';
   SELECT CONCAT('R|rows|', group_concat(id ORDER BY id SEPARATOR ',')) FROM t WHERE v = 10;"

remote_flow "ff_pull_view_add" "$FF_SEED" "
CREATE VIEW w AS SELECT id FROM t;
SELECT dolt_commit('-Am','add view');
SELECT dolt_push('origin','main');
" "$FF_PULL" \
  "SELECT 'R|'||group_concat(id, ',') FROM (SELECT id FROM w ORDER BY id);" \
  "SELECT CONCAT('R|', group_concat(id ORDER BY id SEPARATOR ',')) FROM w;"

IDX_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 10);
SELECT dolt_commit('-Am','base');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
"
remote_flow "ff_pull_index_add" "$IDX_SEED" "
CREATE INDEX idx ON t(v);
INSERT INTO t VALUES (2, 10);
SELECT dolt_commit('-Am','add index');
SELECT dolt_push('origin','main');
" "$FF_PULL" \
  "SELECT 'R|'||(SELECT count(*) FROM sqlite_master WHERE name='idx')||'|'||(SELECT group_concat(id, ',') FROM (SELECT id FROM t WHERE v = 10 ORDER BY id));" \
  "SELECT CONCAT('R|', (SELECT count(*) FROM information_schema.statistics WHERE table_name='t' AND index_name='idx'), '|', (SELECT group_concat(id ORDER BY id SEPARATOR ',') FROM t WHERE v = 10));"

remote_flow "pull_merge_view_add_keeps_local_commit" "$FF_SEED" "
CREATE VIEW w AS SELECT id FROM t;
SELECT dolt_commit('-Am','add view');
SELECT dolt_push('origin','main');
" "
INSERT INTO t VALUES (7,'local');
SELECT dolt_commit('-am','local data');
SELECT dolt_pull('origin','main');
" \
  "SELECT 'R|'||(SELECT group_concat(id, ',') FROM (SELECT id FROM w ORDER BY id))||'|'||(SELECT count(*) FROM t);" \
  "SELECT CONCAT('R|', (SELECT group_concat(id ORDER BY id SEPARATOR ',') FROM w), '|', (SELECT count(*) FROM t));"

remote_flow "pull_merge_view_drop" "$SO_SEED" "
DROP VIEW w;
SELECT dolt_commit('-Am','drop view');
SELECT dolt_push('origin','main');
" "
INSERT INTO t VALUES (7, 70);
SELECT dolt_commit('-am','local data');
SELECT dolt_pull('origin','main');
" \
  "SELECT 'R|'||(SELECT count(*) FROM sqlite_master WHERE type='view')||'|'||(SELECT count(*) FROM t);" \
  "SELECT CONCAT('R|', (SELECT count(*) FROM dolt_schemas WHERE type='view'), '|', (SELECT count(*) FROM t));"

remote_flow "pull_merge_both_drop_view" "$SO_SEED" "
DROP VIEW w;
SELECT dolt_commit('-Am','remote drop');
SELECT dolt_push('origin','main');
" "
DROP VIEW w;
SELECT dolt_commit('-Am','local drop');
SELECT dolt_pull('origin','main');
" \
  "SELECT 'R|'||count(*) FROM sqlite_master WHERE type='view';" \
  "SELECT CONCAT('R|', count(*)) FROM dolt_schemas WHERE type='view';"

TRG_DL_SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY);
CREATE TABLE audit(id INTEGER PRIMARY KEY);
CREATE TRIGGER trg AFTER INSERT ON t BEGIN INSERT INTO audit VALUES (NEW.id); END;
SELECT dolt_commit('-Am','base with trigger');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
"
TRG_DT_SEED="
CREATE TABLE t(id INT PRIMARY KEY);
CREATE TABLE audit(id INT PRIMARY KEY);
CREATE TRIGGER trg AFTER INSERT ON t FOR EACH ROW INSERT INTO audit VALUES (NEW.id);
SELECT dolt_commit('-Am','base with trigger');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
"

remote_flow_dual "clone_trigger_fires" \
  "$TRG_DL_SEED" "$TRG_DT_SEED" "" "" \
  "INSERT INTO t VALUES (5);" \
  "SELECT 'R|'||count(*)||'|'||coalesce((SELECT id FROM audit), '~') FROM audit;" \
  "SELECT CONCAT('R|', count(*), '|', coalesce((SELECT id FROM audit), '~')) FROM audit;"

remote_flow_dual "ff_pull_trigger_fires" \
  "
CREATE TABLE t(id INTEGER PRIMARY KEY);
CREATE TABLE audit(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','base');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
" "
CREATE TABLE t(id INT PRIMARY KEY);
CREATE TABLE audit(id INT PRIMARY KEY);
SELECT dolt_commit('-Am','base');
SELECT dolt_remote('add','origin','@REMOTE@');
SELECT dolt_push('origin','main');
" "
CREATE TRIGGER trg AFTER INSERT ON t BEGIN INSERT INTO audit VALUES (NEW.id); END;
SELECT dolt_commit('-Am','add trigger');
SELECT dolt_push('origin','main');
" "
CREATE TRIGGER trg AFTER INSERT ON t FOR EACH ROW INSERT INTO audit VALUES (NEW.id);
SELECT dolt_commit('-Am','add trigger');
SELECT dolt_push('origin','main');
" "
SELECT dolt_pull('origin','main');
INSERT INTO t VALUES (5);
" \
  "SELECT 'R|'||count(*)||'|'||coalesce((SELECT id FROM audit), '~') FROM audit;" \
  "SELECT CONCAT('R|', count(*), '|', coalesce((SELECT id FROM audit), '~')) FROM audit;"

VC_ORACLE_EXPECTATION=allow-error remote_flow_dual "ff_pull_dirty_working_set_refused" \
  "$TRG_DL_SEED" "$TRG_DT_SEED" \
  "
CREATE VIEW w AS SELECT id FROM t;
SELECT dolt_commit('-Am','remote view');
SELECT dolt_push('origin','main');
" "
CREATE VIEW w AS SELECT id FROM t;
SELECT dolt_commit('-Am','remote view');
SELECT dolt_push('origin','main');
" "
INSERT INTO t VALUES (9);
SELECT dolt_pull('origin','main');
" \
  "SELECT 'R|'||(SELECT count(*) FROM sqlite_master WHERE type='view')||'|'||(SELECT count(*) FROM dolt_log);" \
  "SELECT CONCAT('R|', (SELECT count(*) FROM dolt_schemas WHERE type='view'), '|', (SELECT count(*) FROM dolt_log));"

vc_oracle_finish
