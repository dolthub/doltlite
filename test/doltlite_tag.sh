#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite Tag Tests ==="
echo ""
DB="$DLTEST_TMPDIR/test_tag.db"; rm -f "$DB"
echo "CREATE TABLE t(x); INSERT INTO t VALUES(1); SELECT dolt_commit('-A','-m','first');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "tag_head" "SELECT dolt_tag('v1.0','-m','release one');" "0" "$DB"
run_test "list_tags" "SELECT count(*) FROM dolt_tags;" "1" "$DB"
run_test "tag_name" "SELECT tag_name FROM dolt_tags;" "v1.0" "$DB"
run_test_match "tag_hash" "SELECT tag_hash FROM dolt_tags;" "^[0-9a-f]{40}$" "$DB"
run_test "tag_message" "SELECT message FROM dolt_tags;" "release one" "$DB"

echo "INSERT INTO t VALUES(2); SELECT dolt_commit('-A','-m','second');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "tag_specific" \
  "SELECT dolt_tag('v0.9', (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" "0" "$DB"
run_test "tag_head_parent" \
  "SELECT dolt_tag('parent','HEAD^1');" "0" "$DB"
run_test "tag_head_tilde" \
  "SELECT dolt_tag('parenttilde','HEAD~1');" "0" "$DB"
run_test "four_tags" "SELECT count(*) FROM dolt_tags;" "4" "$DB"

DB2="$DLTEST_TMPDIR/test_tag_branch.db"; rm -f "$DB2"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat');
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
SELECT dolt_tag('feat-tag','feat');" | $DOLTLITE "$DB2" > /dev/null 2>&1
run_test "tag_branch_ref" "SELECT count(*) FROM dolt_tags WHERE tag_name='feat-tag';" "1" "$DB2"

run_test_error_match "dup_tag" "SELECT dolt_tag('v1.0');" "already exists" "$DB"

run_test_error_match "tag_missing_commit" \
  "SELECT dolt_tag('badtag','0123456789abcdef0123456789abcdef01234567');" \
  "commit not found" "$DB"

run_test_error_match "tag_empty_name" "SELECT dolt_tag('');" "invalid tag name" "$DB"
run_test_error_match "tag_reserved_working" "SELECT dolt_tag('WORKING');" "invalid tag name" "$DB"
run_test_error_match "tag_hash_name" \
  "SELECT dolt_tag('0123456789012345678901234567890123456789');" \
  "invalid tag name" "$DB"

run_test "delete_tag" "SELECT dolt_tag('-d','v0.9');" "0" "$DB"
run_test "delete_and_recreate_same_name" "SELECT dolt_tag('-d','parenttilde'); SELECT dolt_tag('parenttilde');" "0
0" "$DB"
run_test "three_tags_left" "SELECT count(*) FROM dolt_tags;" "3" "$DB"
run_test_error_match "delete_multiple_tags_with_missing" \
  "SELECT dolt_tag('-d','v1.0','extra');" \
  "not found" "$DB"
run_test "delete_multiple_tags_with_missing_keeps_tag" \
  "SELECT count(*) FROM dolt_tags WHERE tag_name='v1.0';" "1" "$DB"

run_test_error_match "delete_missing" "SELECT dolt_tag('-d','nope');" "not found" "$DB"

run_test "tag_persists" "SELECT tag_name FROM dolt_tags ORDER BY tag_name;" "parent
parenttilde
v1.0" "$DB"

DB3="$DLTEST_TMPDIR/test_tag_author.db"; rm -f "$DB3"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','base');" | $DOLTLITE "$DB3" > /dev/null 2>&1

run_test_error_match "tag_malformed_author" \
  "SELECT dolt_tag('bad','--author','not-an-author');" \
  "Author not formatted correctly" "$DB3"
run_test "tag_malformed_author_not_created" \
  "SELECT count(*) FROM dolt_tags WHERE tag_name='bad';" "0" "$DB3"
run_test "tag_author_without_closing_bracket" \
  "SELECT dolt_tag('missing-close','--author','Tag Name <tag@example.com');
SELECT tagger || '|' || email FROM dolt_tags WHERE tag_name='missing-close';" \
  "0
Tag Name|tag@example.com" "$DB3"
run_test "tag_author_resumes_after_parenthesis" \
  "SELECT dolt_tag('after-paren','--author','ignored)Real Name <real@example.com>');
SELECT tagger || '|' || email FROM dolt_tags WHERE tag_name='after-paren';" \
  "0
Real Name|real@example.com" "$DB3"

DB4="$DLTEST_TMPDIR/test_tag_batch.db"; rm -f "$DB4"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); SELECT dolt_commit('-A','-m','init'); SELECT dolt_tag('one'); SELECT dolt_tag('two');" | $DOLTLITE "$DB4" > /dev/null 2>&1
run_test "delete_multiple_tags" "SELECT dolt_tag('-d','one','two');" "0" "$DB4"
run_test "delete_multiple_tags_removed" "SELECT count(*) FROM dolt_tags;" "0" "$DB4"
echo "SELECT dolt_tag('one'); SELECT dolt_tag('two');" | $DOLTLITE "$DB4" > /dev/null 2>&1
run_test_error_match "delete_multiple_tags_missing_is_atomic" "SELECT dolt_tag('-d','one','missing','two');" "not found" "$DB4"
run_test "delete_multiple_tags_missing_keeps_tags" "SELECT count(*) FROM dolt_tags;" "2" "$DB4"
echo "SELECT dolt_tag('v1');" | $DOLTLITE "$DB4" > /dev/null 2>&1
run_test "delete_duplicate_tag_names" "SELECT dolt_tag('-d','v1','v1');" "0" "$DB4"
run_test "delete_duplicate_tag_names_removed" "SELECT count(*) FROM dolt_tags WHERE tag_name='v1';" "0" "$DB4"

DB5="$DLTEST_TMPDIR/test_tag_collide.db"; rm -f "$DB5"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A','-m','c');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-A','-m','later');
SELECT dolt_checkout('main');
SELECT dolt_tag('feat');" | $DOLTLITE "$DB5" > /dev/null 2>&1

run_test_error_match "checkout_colliding_name_is_tag" \
  "SELECT dolt_checkout('feat');" \
  "does not support a detached head state" "$DB5"

run_test "hashof_colliding_name_equals_branch" \
  "SELECT dolt_hashof('feat') = (SELECT hash FROM dolt_branches WHERE name='feat');" \
  "1" "$DB5"

run_test "hashof_colliding_name_not_tag" \
  "SELECT dolt_hashof('feat') = (SELECT tag_hash FROM dolt_tags WHERE tag_name='feat');" \
  "0" "$DB5"

run_test "checkout_unique_branch_still_works" \
  "SELECT dolt_checkout('main'); SELECT active_branch();" \
  "0
main" "$DB5"

run_test_lastline "checkout_b_from_colliding_name_uses_branch" \
  "SELECT dolt_checkout('-b','fromtag','feat');
SELECT active_branch();" \
  "fromtag" "$DB5"

run_test "checkout_b_from_colliding_name_at_branch_tip" \
  "SELECT (SELECT hash FROM dolt_branches WHERE name='fromtag')
          = (SELECT hash FROM dolt_branches WHERE name='feat');" \
  "1" "$DB5"

DB6="$DLTEST_TMPDIR/test_tag_collide_onbranch.db"; rm -f "$DB6"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A','-m','c');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB6" > /dev/null 2>&1

run_test_error_lastline "checkout_colliding_name_stays_on_branch" \
  "SELECT dolt_checkout('feat');
SELECT dolt_tag('feat');
SELECT dolt_checkout('feat');
SELECT active_branch();" \
  "feat" "$DB6" 'dolt\ does\ not\ support\ a\ detached\ head\ state\.\ To\ create\ a\ branch\ at\ this\ commit\ instead,\ run\ SELECT\ dolt_checkout\(<start_point>,\ '"'"'\-b'"'"',\ <new_branch_name>\)'

run_test_error_match "checkout_colliding_name_errors_while_on_branch" \
  "SELECT dolt_checkout('feat');
SELECT dolt_tag('feat');
SELECT dolt_checkout('feat');" \
  "does not support a detached head state" "$DB6"

run_test "tag_empty_long_message_does_not_steal_name" \
  "SELECT dolt_tag('--message=','empty-msg');
SELECT tag_name || '|' || length(message) FROM dolt_tags WHERE tag_name='empty-msg';" \
  "0
empty-msg|0" "$DB4"

DB7="$DLTEST_TMPDIR/test_tag_head_case.db"; rm -f "$DB7"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); SELECT dolt_commit('-Am','c1'); INSERT INTO t VALUES(2); SELECT dolt_commit('-am','c2');" | $DOLTLITE "$DB7" > /dev/null 2>&1
run_test_error_match "tag_HEAD_rejected" "SELECT dolt_tag('HEAD');" "invalid tag name" "$DB7"
run_test_error_match "tag_head_rejected" "SELECT dolt_tag('head');" "invalid tag name" "$DB7"
run_test "tag_Head_allowed_and_not_shadowed" "SELECT dolt_tag('Head', 'HEAD~1'); SELECT dolt_hashof('Head') = dolt_hashof('HEAD~1'), dolt_hashof('Head') = dolt_hashof('HEAD');" "0
1|0" "$DB7"
run_test "tag_header_allowed" "SELECT dolt_tag('header');" "0" "$DB7"
run_test "tag_my_head_allowed" "SELECT dolt_tag('my_head');" "0" "$DB7"

rm -f "$DB" "$DB2" "$DB3" "$DB4" "$DB5" "$DB6" "$DB7"
dltest_finish
