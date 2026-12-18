#!/bin/bash
# Compare which commits dolt_commit signs and which key it hands the signer.
# A stand-in program plays gpg on both sides, so no keyring is read; the
# signature bytes themselves are not compared.

set -u

source "$(dirname "$0")/lib/vc_oracle_common.sh"
vc_oracle_setup "$@" || exit 1

mkdir -p "$TMPROOT/bin"
# DoltLite's shell runs $DOLTLITE_GPG_PROGRAM --local-user <key>; Dolt runs
# gpg --clear-sign -u <key>. Reading dolt_log.signature runs --verify on both,
# and the column is what the program printed.
printf '%s\n' '#!/bin/sh' \
  'case " $* " in *" --verify "*) cat >/dev/null; echo verified >&2; exit 0;; esac' \
  'key=""' \
  'while [ $# -gt 0 ]; do' \
  '  case "$1" in -u|--local-user) key="$2";; esac' \
  '  shift' \
  'done' \
  'echo "K|$key" >> "$SIGN_LOG"' \
  '[ -n "${SIGN_FAIL:-}" ] && { cat >/dev/null; exit 3; }' \
  'cat' \
  'echo "-----BEGIN PGP SIGNATURE-----"' \
  'echo "stand-in"' \
  'echo "-----END PGP SIGNATURE-----"' > "$TMPROOT/bin/gpg"
chmod +x "$TMPROOT/bin/gpg"

DL_QUERY="SELECT 'R|'||message||'|'||(length(signature)>0)||'|'||replace(signature,char(10),'') FROM dolt_log;
SELECT 'R|rows|'||count(*) FROM t;"
DT_QUERY="SELECT CONCAT('R|',message,'|',length(coalesce(signature,''))>0,'|',replace(coalesce(signature,''),char(10),'')) FROM dolt_log;
SELECT CONCAT('R|rows|',count(*)) FROM t;"

SEED="
CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','seed');
"

sign_case() {
  local name="$1" sql="$2" env="${3:-}"
  local dir="$TMPROOT/$name"; mkdir -p "$dir/dt"
  local dl_out dt_out

  : > "$dir/dl.keys"
  (
    export SIGN_LOG="$dir/dl.keys" DOLTLITE_GPG_PROGRAM="$TMPROOT/bin/gpg"
    [ -n "$env" ] && export "$env"
    printf '%s\n' "$SEED" "$sql" \
      | vc_oracle_run_doltlite --allow-error "$dir/dl.db" >/dev/null 2>"$dir/dl.err"
  )
  dl_out=$( { printf '.headers off\n.mode list\n%s\n' "$DL_QUERY" \
              | DOLTLITE_GPG_PROGRAM="$TMPROOT/bin/gpg" vc_oracle_run_doltlite "$dir/dl.db" 2>>"$dir/dl.err" | tr -d '\r' | grep '^R|' | sort
              cat "$dir/dl.keys"; } )

  : > "$dir/dt.keys"
  (
    cd "$dir/dt" || exit 1
    "$DOLT" init --name oracle --email oracle@test >/dev/null 2>&1
    export PATH="$TMPROOT/bin:$PATH" SIGN_LOG="$dir/dt.keys"
    [ -n "$env" ] && export "$env"
    vc_oracle_translate_for_dolt "$SEED
$sql" | "$DOLT" sql >/dev/null 2>"$dir/dt_run.err"
    vc_oracle_translate_for_dolt "$DT_QUERY" | "$DOLT" sql -r csv 2>"$dir/dt.err"
  ) > "$dir/dt.raw"
  dt_out=$( { tr -d '"\r' < "$dir/dt.raw" | grep '^R|' | sort
              cat "$dir/dt.keys"; } )

  vc_oracle_assert_match "$name" "$dl_out" "$dt_out"
}

echo "=== Version Control Oracle Test: commit signing ==="
echo ""

echo "--- which commits are signed ---"
sign_case "unsigned_by_default" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','plain');"
sign_case "S_signs" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','signed','-S');"
sign_case "gpg_sign_signs" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','signed','--gpg-sign');"
sign_case "signing_does_not_stick" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','signed','-S');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-a','-m','later');"
sign_case "allow_empty_signed" \
  "SELECT dolt_commit('--allow-empty','-m','empty','-S');"

echo "--- which key the signer gets ---"
sign_case "S_with_key_last" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','keyed','-S','KEY1');"
sign_case "S_with_key_first" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-S','KEY2','-a','-m','keyed');"
sign_case "gpg_sign_equals_key" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('--gpg-sign=KEY3','-a','-m','keyed');"
sign_case "gpg_sign_then_key" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','keyed','--gpg-sign','KEY4');"
sign_case "S_with_attached_key" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-SKEY5','-a','-m','keyed');"
sign_case "S_before_an_option_takes_no_key" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-S','-m','signed');"
sign_case "key_is_per_commit" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','one','-S','KEY1');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-a','-m','two','-S');"

echo "--- amend ---"
sign_case "amend_with_S_signs" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','plain');
SELECT dolt_commit('--amend','-m','amended','-S');"
sign_case "amend_without_S_drops_signature" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','signed','-S');
SELECT dolt_commit('--amend','-m','amended');"

echo "--- other commit-creating operations ---"
sign_case "cherry_pick_of_signed_commit" \
  "SELECT dolt_checkout('-b','other');
INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','picked','-S');
SELECT dolt_checkout('main');
SELECT dolt_cherry_pick('other');"
sign_case "merge_commit_of_signed_sides" \
  "SELECT dolt_checkout('-b','other');
INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','theirs','-S');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-a','-m','ours','-S');
SELECT dolt_merge('other','--no-ff','-m','merged');"

echo "--- a signer that fails ---"
sign_case "failed_signer_makes_no_commit" \
  "INSERT INTO t VALUES(1);
SELECT dolt_commit('-a','-m','nope','-S');" "SIGN_FAIL=1"

vc_oracle_finish
