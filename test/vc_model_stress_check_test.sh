#!/usr/bin/env bash
# Replays hand-written model logs through `vc_model_stress_test --check`.
#
#   bash test/vc_model_stress_check_test.sh path/to/vc_model_stress_test path/to/doltlite

set -u

BIN="${1:-./vc_model_stress_test}"
DOLTLITE="${2:-./doltlite}"
for f in "$BIN" "$DOLTLITE"; do
  if [ ! -x "$f" ]; then echo "ERROR: $f not built" >&2; exit 2; fi
done

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
fails=0

check(){
  name=$1 want=$2 dir=$3
  status=0
  out=$("$BIN" --check "$dir" "${4:-1}" 2>&1) || status=$?
  want_status=0
  if [ "$want" -ne 0 ]; then want_status=1; fi
  got=$(echo "$out" | grep -c '^VIOLATION')
  pattern_ok=1
  if [ -n "${5:-}" ] && ! grep -Fq -- "$5" <<<"$out"; then pattern_ok=0; fi
  if [ "$got" = "$want" ] && [ "$status" = "$want_status" ] && [ "$pattern_ok" -eq 1 ]; then
    echo "ok $name"
  else
    echo "FAIL $name: expected $want violations/status $want_status, got $got/status $status"
    echo "$out" | sed 's/^/  /'
    fails=$((fails+1))
  fi
}

newdir(){
  d="$TMP/$1"
  mkdir -p "$d"
  "$DOLTLITE" "$d/db.db" "CREATE TABLE w(id ${2:-INTEGER} PRIMARY KEY, v TEXT);
SELECT dolt_commit('-Am','base'); SELECT dolt_branch('b1'); SELECT dolt_branch('b2');" >/dev/null
  echo "$d"
}

# A row committed in m_9, amended into m_13 while a reset --hard HEAD~1
# waited for the lock; the reset then dropped m_13 (its logged victim).
d=$(newdir amend_then_reset)
printf '%s\n' \
  $'I\t100000012\tmain\t1000\t1100' \
  $'C\tm_9\tmain\t2000\t2100\t1' \
  $'X\t7\tmain\t3000\t9000\treset_hard_1\tm_13' \
  $'X\t4\tmain\t4000\t4500\tamend\tm_9\tm_13' \
  $'C\tm_13\tmain\t4000\t4500\t1' > "$d/log.0"
check amend_then_reset_excused 0 "$d"

# Same history, but the reset dropped an unrelated commit: the row is lost.
d=$(newdir reset_other_victim)
printf '%s\n' \
  $'I\t100000012\tmain\t1000\t1100' \
  $'C\tm_9\tmain\t2000\t2100\t1' \
  $'X\t7\tmain\t3000\t9000\treset_hard_1\tm_other' \
  $'X\t4\tmain\t4000\t4500\tamend\tm_9\tm_13' \
  $'C\tm_13\tmain\t4000\t4500\t1' > "$d/log.0"
check reset_other_victim_lost 1 "$d"

d=$(newdir multiline_amend)
"$DOLTLITE" "$d/db.db" "INSERT INTO w VALUES(100000012,'acked');
SELECT dolt_commit('-am','previous' || char(9,13,10) || 'line');
SELECT dolt_revert('HEAD');
INSERT INTO w VALUES(100000012,'acked');" >/dev/null
if "$BIN" --record-amend "$d" > "$d/amend.log" \
 && grep -Eq $'^X\t4\tmain\t[0-9]+\t[0-9]+\tamend\tRevert "previous   line"  This reverts commit [0-9a-f]{40}[.]\tm_0_0_1$' "$d/amend.log"; then
  echo "ok multiline_amend_records_new_message"
else
  echo "FAIL multiline_amend_records_new_message"
  cat "$d/amend.log"
  fails=$((fails+1))
fi

for swapped in 0 1; do
  for victim in m_d m_unrelated; do
    d=$(newdir "amend_chain_${swapped}_${victim}")
    printf '%s\n' \
      $'I\t100000012\tmain\t1000\t1100' \
      $'X\t4\tmain\t2000\t2100\tamend\tm_before\tm_a' \
      $'C\tm_a\tmain\t2000\t2100\t1' \
      $'X\t4\tmain\t4000\t4100\tamend\tm_c\tm_d' \
      $'C\tm_d\tmain\t4000\t4100\t1' > "$d/log.$swapped"
    printf 'X\t7\tmain\t5000\t5100\treset_hard_1\t%s\n' "$victim" >> "$d/log.$swapped"
    printf '%s\n' \
      $'X\t4\tmain\t3000\t3100\tamend\tm_a\tm_c' \
      $'C\tm_c\tmain\t3000\t3100\t1' > "$d/log.$((1-swapped))"
    want=0
    if [ "$victim" = m_unrelated ]; then want=1; fi
    check "amend_chain_${swapped}_${victim}" "$want" "$d" 2
  done
done

d=$(newdir hard_reset_victim_after_lock)
"$DOLTLITE" "$d/db.db" "INSERT INTO w VALUES(100000012,'acked');
SELECT dolt_commit('-Am','m_protected'); SELECT dolt_commit('--allow-empty','-m','m_top');" >/dev/null
printf '%s\n' $'I\t100000012\tmain\t1000\t1100' \
  $'C\tm_protected\tmain\t2000\t2100\t1' > "$d/log.0"
if "$BIN" --record-hard-reset "$d" >> "$d/log.0" \
 && grep -Eq $'^X\t7\tmain\t[0-9]+\t[0-9]+\treset_hard_1\tm_amended$' "$d/log.0"; then
  echo "ok hard_reset_records_victim_after_lock"
else
  echo "FAIL hard_reset_records_victim_after_lock"
  cat "$d/log.0"
  fails=$((fails+1))
fi
check hard_reset_accounts_for_removed_row 0 "$d"
reset_end=$(awk -F '\t' '$1=="X" && $6=="reset_hard_1" {print $5}' "$d/log.0")
printf 'I\t100000013\tmain\t%s\t%s\n' "$((reset_end + 1))" "$((reset_end + 2))" >> "$d/log.0"
check hard_reset_still_detects_later_lost_write 1 "$d" 1 'LOST acked id 100000013'

for soft_branch in main b1; do
  d=$(newdir "soft_reset_while_waiting_${soft_branch}")
  if [ "$soft_branch" = main ]; then
    "$DOLTLITE" "$d/db.db" "INSERT INTO w VALUES(100000012,'acked'); SELECT dolt_commit('-Am','m_victim');" >/dev/null
  fi
  "$DOLTLITE" "$d/db.db" "SELECT dolt_commit('--allow-empty','-m','m_top');" >/dev/null
  if [ "$soft_branch" = main ]; then
    "$DOLTLITE" "$d/db.db" "SELECT dolt_reset('--soft','HEAD~1'); SELECT dolt_reset('--hard','HEAD~1');" >/dev/null
  fi
  printf '%s\n' \
    $'I\t100000012\tmain\t1000\t1100' \
    $'C\tm_victim\tmain\t2000\t2100\t1' \
    $'C\tm_top\tmain\t2500\t2600\t1' \
    $'S\t3000\t6000\tc0\tBEGIN IMMEDIATE' \
    $'X\t7\tmain\t3000\t9000\treset_hard_1\tm_victim' > "$d/log.0"
  printf 'X\t6\t%s\t4000\t4500\treset_soft_1\tm_top\n' "$soft_branch" > "$d/log.1"
  want=0
  name=soft_reset_while_waiting_excused
  if [ "$soft_branch" = b1 ]; then
    want=1
    name=other_branch_reset_cannot_excuse_lost_write
  fi
  check "$name" "$want" "$d" 2
  if [ "$soft_branch" = main ]; then
    printf 'I\t100000013\tmain\t10000\t10100\n' >> "$d/log.0"
    check write_after_resets_lost 1 "$d" 2
  fi
done

# A plain reset --hard waits for the lock while a peer's reset --soft HEAD~1
# drops the commit holding the row; the hard reset then reads the older HEAD.
for soft_branch in main b1; do
  d=$(newdir "plain_reset_after_soft_${soft_branch}")
  "$DOLTLITE" "$d/db.db" "INSERT INTO w VALUES(100000012,'acked'); SELECT dolt_commit('-Am','m_victim');" >/dev/null
  if [ "$soft_branch" = main ]; then
    "$DOLTLITE" "$d/db.db" "SELECT dolt_reset('--soft','HEAD~1'); SELECT dolt_reset('--hard');" >/dev/null
  else
    "$DOLTLITE" "$d/db.db" "DELETE FROM w WHERE id=100000012;" >/dev/null
  fi
  printf '%s\n' \
    $'I\t100000012\tmain\t1000\t1100' \
    $'C\tm_victim\tmain\t2000\t2100\t1' \
    $'S\t3000\t6000\tc0\tBEGIN IMMEDIATE' \
    $'X\t1\tmain\t3000\t9000\treset_hard\t*' > "$d/log.0"
  printf 'X\t6\t%s\t4000\t4500\treset_soft_1\tm_victim\n' "$soft_branch" > "$d/log.1"
  if [ "$soft_branch" = main ]; then
    check plain_reset_after_soft_reset_excused 0 "$d" 2
  else
    check plain_reset_other_branch_soft_reset_lost 1 "$d" 2
  fi
done

# A soft reset on main whose connection could not read its branch while a
# peer's gc held the lock logs the excuse on "?". Without FG it covers no
# branch and the rewound commit reads as lost.
for flags in 6 14; do
  d=$(newdir "soft_reset_unknown_branch_${flags}")
  "$DOLTLITE" "$d/db.db" "INSERT INTO w VALUES(100000012,'acked'); SELECT dolt_commit('-Am','m_victim');
SELECT dolt_reset('--soft','HEAD~1');" >/dev/null
  printf '%s\n' \
    $'I\t100000012\tmain\t1000\t1100' \
    $'C\tm_victim\tmain\t2000\t2100\t1' > "$d/log.0"
  printf 'X\t%s\t?\t3000\t3500\treset_soft_1\tm_victim\n' "$flags" > "$d/log.1"
  if [ "$flags" = 14 ]; then
    check soft_reset_unknown_branch_global_excused 0 "$d" 2
  else
    check soft_reset_unknown_branch_lost 2 "$d" 2 "LOST acked commit 'm_victim'"
  fi
done

d=$(newdir commit_during_lock_wait)
"$DOLTLITE" "$d/db.db" "SELECT dolt_commit('--allow-empty','-m','m_protected');" >/dev/null
printf '%s\n' \
  $'I\t100000012\tmain\t1000\t1100' \
  $'C\tm_protected\tmain\t4000\t4500\t1' \
  $'S\t3000\t6000\tc0\tBEGIN IMMEDIATE' \
  $'X\t7\tmain\t3000\t9000\treset_hard_1\tm_other' > "$d/log.0"
check commit_during_lock_wait_protects_row 1 "$d"

for key in INTEGER INT; do
  d=$(newdir "hard_reset_before_create_$key" "$key")
  "$DOLTLITE" "$d/db.db" "INSERT INTO w VALUES(100000012,'acked');
SELECT dolt_commit('-Am','m_victim');
SELECT dolt_reset('--hard','HEAD~1'); SELECT dolt_reset('--hard','HEAD~1');" >/dev/null
  printf '%s\n' \
    $'I\t100000012\tmain\t1000\t1100' \
    $'C\tm_victim\tmain\t2000\t2100\t1' \
    $'X\t7\tmain\t3000\t3100\treset_hard_1\tm_victim' \
    $'X\t7\tmain\t4000\t4100\treset_hard_1\tbase' > "$d/log.0"
  check "hard_reset_before_create_$key" 0 "$d"
  printf 'I\t100000013\tmain\t5000\t5100\n' >> "$d/log.0"
  check "missing_table_still_checks_later_writes_$key" 1 "$d" 1 \
    'LOST acked id 100000013'

  d=$(newdir "soft_reset_before_create_$key" "$key")
  "$DOLTLITE" "$d/db.db" "INSERT INTO w VALUES(100000012,'acked');
SELECT dolt_commit('-Am','m_victim');
SELECT dolt_reset('--soft','HEAD~1'); SELECT dolt_reset('--soft','HEAD~1');" >/dev/null
  printf '%s\n' \
    $'I\t100000012\tmain\t1000\t1100' \
    $'C\tm_victim\tmain\t2000\t2100\t1' \
    $'X\t6\tmain\t3000\t3100\treset_soft_1\tm_victim' \
    $'X\t6\tmain\t4000\t4100\treset_soft_1\tbase' > "$d/log.0"
  check "soft_reset_before_create_$key" 0 "$d"
  printf 'C\tm_missing\tmain\t5000\t5100\t1\n' >> "$d/log.0"
  check "missing_head_still_checks_commits_$key" 2 "$d" 1 \
    "LOST acked commit 'm_missing'"

  for missing in working both; do
    d=$(newdir "unexplained_missing_${missing}_$key" "$key")
    "$DOLTLITE" "$d/db.db" "INSERT INTO w VALUES(100000012,'acked');
SELECT dolt_commit('-Am','m_victim');" >/dev/null
    want=1
    if [ "$missing" = working ]; then
      "$DOLTLITE" "$d/db.db" 'DROP TABLE w;' >/dev/null
    else
      "$DOLTLITE" "$d/db.db" "SELECT dolt_reset('--hard','HEAD~2');" >/dev/null
      want=3
    fi
    printf '%s\n' \
      $'I\t100000012\tmain\t1000\t1100' \
      $'C\tm_victim\tmain\t2000\t2100\t1' > "$d/log.0"
    check "missing_${missing}_table_still_checks_acked_rows_$key" "$want" "$d" 1 \
      'LOST acked id 100000012'
  done

  d=$(newdir "invalid_schema_$key" "$key")
  "$DOLTLITE" "$d/db.db" 'ALTER TABLE w RENAME COLUMN id TO missing;' >/dev/null
  : > "$d/log.0"
  check "missing_column_still_fails_$key" 1 "$d" 1 'no such column: id'
done

for key in INTEGER INT; do
  for op in revert cherry_pick; do
    for mode in 0 1 2 3 4; do
      d=$(newdir "removal_diff_${op}_${key}_$mode" "$key")
      "$DOLTLITE" "$d/db.db" "INSERT INTO w VALUES(100000001,'removed'),(100000002,'also removed');
SELECT dolt_commit('-Am','inserted');" >/dev/null
      if [ "$op" = cherry_pick ]; then
        "$DOLTLITE" "$d/db.db" "SELECT dolt_checkout('-b','remove');
DELETE FROM w; SELECT dolt_commit('-am','removed'); SELECT dolt_checkout('main');" >/dev/null
      fi
      status=0
      out=$("$BIN" --record-removals "$d" "$mode" "$op" 2>&1) || status=$?
      expected=$(printf 'D\t100000001\nD\t100000002')
      if [ "$mode" -eq 3 ]; then expected=; fi
      name="removal_diff_with_peer_writer_${op}_${key}_$mode"
      if [ "$mode" -eq 4 ]; then name="replay_seal_blocks_peer_until_receipt_${op}_$key"; fi
      receipts=$(printf '%s\n' "$out" | grep '^D')
      if [ "$status" -eq 0 ] && [ "$receipts" = "$expected" ]; then
        echo "ok $name"
      else
        echo "FAIL $name: status=$status $out"
        fails=$((fails+1))
      fi
      printf '%s\n' $'I\t100000001\tmain\t1000\t1100' \
        $'I\t100000002\tmain\t1200\t1300' > "$d/log.0"
      printf '%s\n' "$out" >> "$d/log.0"
      if [ "$mode" -eq 3 ]; then
        check "failed_replay_keeps_rows_${op}_$key" 0 "$d"
        "$DOLTLITE" "$d/db.db" "DELETE FROM w;
SELECT dolt_commit('-am','deleted');" >/dev/null
        if [ "$op" = cherry_pick ]; then
          "$DOLTLITE" "$d/db.db" "SELECT dolt_branch('-D','remove');" >/dev/null
        fi
        check "failed_replay_has_no_removal_receipt_${op}_$key" 2 "$d" 1 \
          'LOST acked id 100000001'
      else
        check "recorded_removal_excuses_only_its_rows_${op}_${key}_$mode" 0 "$d"
        printf '%s\n' $'I\t100000003\tmain\t2000\t2100' >> "$d/log.0"
        check "recorded_removal_preserves_lost_write_detection_${op}_${key}_$mode" 1 "$d" 1 \
          'LOST acked id 100000003'
      fi
    done
  done
done

d=$(newdir removal_collection_failure)
printf 'COLLECT_ERROR\tfailed to read removal diff\n' > "$d/log.0"
check removal_collection_failure_is_not_ignored 1 "$d" 1 'removal collection failed'

for key in INTEGER INT; do
  d=$(newdir "nonlocal_$key" "$key")
  "$DOLTLITE" "$d/db.db" "SELECT dolt_checkout('-b','nl0');
CREATE TABLE model_shared(id $key PRIMARY KEY, v TEXT);
SELECT dolt_commit('-Am','nonlocal base'); SELECT dolt_branch('nl1');
SELECT dolt_tag('nl_ro'); SELECT dolt_checkout('main');" >/dev/null
  "$DOLTLITE" "$d/db.db@nl0" "INSERT INTO model_shared VALUES(100000012,'acked');" >/dev/null
  printf 'N\t100000012\tnl0\t1\n' > "$d/log.0"
  check "nonlocal_target_keeps_acked_write_$key" 0 "$d"
  nonlocal_hash=$("$DOLTLITE" "$d/db.db@nl0" "SELECT dolt_commit('-am','nonlocal snapshot');")
  printf 'N\t100000012\tnl0\t1\t%s\n' "$nonlocal_hash" > "$d/log.0"
  check "nonlocal_commit_keeps_acked_write_$key" 0 "$d"
  nonlocal_empty_hash=$("$DOLTLITE" "$d/db.db@nl_ro" "SELECT dolt_hashof('HEAD');")
  printf 'N\t100000012\tnl0\t1\t%s\n' "$nonlocal_empty_hash" > "$d/log.0"
  check "nonlocal_wrong_commit_is_detected_$key" 1 "$d" 1 'nonlocal commit'
  printf 'N\t100000012\tnl0\t1\n' > "$d/log.0"
  printf 'X\t15\tmain\t1000\t2000\treset_hard_1\t*\n' >> "$d/log.0"
  "$DOLTLITE" "$d/db.db@nl0" 'DELETE FROM model_shared;' >/dev/null
  check "source_reset_cannot_excuse_nonlocal_loss_$key" 1 "$d" 1 'LOST nonlocal id'
  "$DOLTLITE" "$d/db.db@nl1" "INSERT INTO model_shared VALUES(100000012,'misrouted');" >/dev/null
  check "nonlocal_wrong_target_is_detected_$key" 2 "$d" 1 'phantom nonlocal id'
  printf 'N\t100000012\tnl1\t0\n' > "$d/log.0"
  check "nonlocal_rollback_leak_is_detected_$key" 1 "$d" 1 'phantom nonlocal id'
  "$DOLTLITE" "$d/db.db@nl1" 'DELETE FROM model_shared;' >/dev/null
  check "nonlocal_rollback_is_absent_$key" 0 "$d"
  printf 'N\t100000013\tnl_ro\t0\n' >> "$d/log.0"
  check "nonlocal_readonly_ref_is_unchanged_$key" 0 "$d"

  for included in 0 1; do
    d=$(newdir "ignore_${key}_$included" "$key")
    "$DOLTLITE" "$d/db.db" "INSERT INTO dolt_ignore VALUES('model_ignored_*',1);
CREATE TABLE model_ignored_test(id INT PRIMARY KEY);
INSERT INTO model_ignored_test VALUES(1);" >/dev/null
    if [ "$included" -eq 1 ]; then
      "$DOLTLITE" "$d/db.db" "SELECT dolt_add('-f','model_ignored_test');" >/dev/null
    fi
    "$DOLTLITE" "$d/db.db" "SELECT dolt_commit('--allow-empty','-m','policy');" >/dev/null
    printf 'C\tpolicy\tmain\t1000\t1100\t0\nP\tmain\tpolicy\tmodel_ignored_test\t%s\n' "$included" > "$d/log.0"
    check "ignore_commit_expected_contents_${key}_$included" 0 "$d"
    if [ "$included" -eq 1 ]; then
      policy_hash=$("$DOLTLITE" "$d/db.db" "SELECT dolt_hashof('HEAD');")
      printf 'C\tpolicy\tmain\t1000\t1100\t0\nP\tmain\tpolicy\tmodel_ignored_test\t1\t%s\t1\n' "$policy_hash" > "$d/log.0"
      check "ignore_receipt_row_is_verified_$key" 0 "$d"
      printf 'C\tpolicy\tmain\t1000\t1100\t0\nP\tmain\tpolicy\tmodel_ignored_test\t1\t%s\t100000001\n' "$policy_hash" > "$d/log.0"
      check "ignore_receipt_wrong_row_is_detected_$key" 1 "$d" 1 'lost row'
    fi
    printf 'C\tpolicy\tmain\t1000\t1100\t0\nP\tmain\tpolicy\tmodel_ignored_test\t%s\n' "$((1-included))" > "$d/log.0"
    check "ignore_commit_wrong_contents_detected_${key}_$included" 1 "$d" 1 'ignore commit policy table'
    if [ "$included" -eq 0 ]; then
      policy_hash=$("$DOLTLITE" "$d/db.db" "SELECT dolt_hashof('HEAD');")
      "$DOLTLITE" "$d/db.db" "SELECT dolt_add('-f','model_ignored_test'); SELECT dolt_commit('-m','policy');" >/dev/null
      printf 'C\tpolicy\tmain\t1000\t1100\t0\nP\tmain\tpolicy\tmodel_ignored_test\t0\t%s\n' "$policy_hash" > "$d/log.0"
      check "ignore_duplicate_message_uses_exact_snapshot_$key" 0 "$d"
      printf 'C\tpolicy\tmain\t1000\t1100\t0\nP\tmain\tpolicy\tmodel_ignored_test\t0\t0000000000000000000000000000000000000000\n' > "$d/log.0"
      check "ignore_missing_snapshot_is_detected_$key" 1 "$d" 1 'expected one snapshot'
    else
      "$DOLTLITE" "$d/db.db" 'DELETE FROM model_ignored_test; SELECT dolt_commit("-am","later");' >/dev/null
      printf 'C\tpolicy\tmain\t1000\t1100\t0\nP\tmain\tpolicy\tmodel_ignored_test\t1\n' > "$d/log.0"
      check "ignore_verifies_snapshot_not_working_${key}" 0 "$d"
    fi
  done
done

d=$(newdir policy_check_failure)
printf 'MODEL_FAIL\tignored table was staged\n' > "$d/log.0"
check policy_check_failure_is_not_ignored 1 "$d" 1 'policy check failed'

for key in INTEGER INT; do
  for seed in 1 2 3 5 32 33 34 35; do
    d=$(newdir "ignore_reused_contents_${key}_$seed" "$key")
    "$DOLTLITE" "$d/db.db" "CREATE TABLE model_ignored_old(id INT PRIMARY KEY);
INSERT INTO model_ignored_old VALUES(1);
INSERT INTO dolt_ignore VALUES('model_ignored_*',1),('model_ignored_old',0);
SELECT dolt_commit('-Am','old policy table');
DROP TABLE model_ignored_old;
SELECT dolt_reset();" >/dev/null
    status=0
    "$BIN" --ignore-policy "$d" "$seed" > "$d.out" 2>&1 || status=$?
    if [ "$status" -eq 0 ] && grep -q $'^P\t' "$d/log.0"; then
      echo "ok ignore_reused_contents_${key}_$seed"
    else
      echo "FAIL ignore_reused_contents_${key}_$seed: status=$status"
      cat "$d.out" "$d/log.0"
      fails=$((fails+1))
    fi
  done
done

for clustered in 0 1; do
  d="$TMP/policy-workload-$clustered"
  status=0
  VCMODEL_CLUSTERED=$clustered "$BIN" "$((clustered*12))" "$d" 2 1 3 120 > "$d.out" 2>&1 || status=$?
  covered=1
  for pattern in $'^N\t[0-9]+\tnl[01]\t1$' $'^N\t[0-9]+\tnl[01]\t1\t[0-9a-f]{40}$' $'^N\t[0-9]+\tnl[01]\t0$' $'^N\t[0-9]+\tnl_ro\t0$' $'^P\t.*\t0\t[0-9a-f]{40}\t[0-9]+$' $'^P\t.*\t1\t[0-9a-f]{40}\t[0-9]+$'; do
    if ! grep -Eq "$pattern" "$d"/log.*; then covered=0; fi
  done
  if [ "$status" -eq 0 ] && [ "$covered" -eq 1 ]; then
    echo "ok policy_workload_clustered_$clustered"
  else
    echo "FAIL policy_workload_clustered_$clustered: status=$status covered=$covered"
    cat "$d.out"
    fails=$((fails+1))
  fi
done

if [ "$fails" -ne 0 ]; then
  echo "vc_model_stress_check: $fails failed"
  exit 1
fi
echo "vc_model_stress_check: all passed"
