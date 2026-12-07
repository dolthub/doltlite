#!/usr/bin/env bash
# The AGENT.md row a fresh database serves must equal the fenced block under
# "## The default text" in doc/doltlite/agents.md.
#
# Usage: oracle_doc_agent_guide_test.sh [doltlite] [ignored]

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DOC="$SCRIPT_DIR/../doc/doltlite/agents.md"
source "$SCRIPT_DIR/lib/vc_oracle_common.sh"
vc_oracle_setup --no-dolt "$@" || exit 1

awk '/^## The default text$/{s=1} s && /^````markdown$/{f=1; next} f && /^````$/{exit} f' "$DOC" > "$TMPROOT/doc.md"
vc_oracle_run_doltlite -newline '' "$TMPROOT/fresh.db" "SELECT doc_text FROM dolt_docs WHERE doc_name='AGENT.md';" > "$TMPROOT/engine.md" 2>&1

vc_oracle_check_execution
if [ "$fail" -gt 0 ]; then
  echo "Results: 0 passed, $fail failed"; echo "__SUITE_COMPLETE__"; exit 1
fi
if [ ! -s "$TMPROOT/doc.md" ]; then
  echo "FAIL: agents.md has no fenced block under '## The default text'"; echo "Results: 0 passed, 1 failed"; echo "__SUITE_COMPLETE__"; exit 1
fi
if diff -u "$TMPROOT/doc.md" "$TMPROOT/engine.md" > "$TMPROOT/diff.txt"; then
  echo "PASS: AGENT.md default text matches agents.md"; echo "Results: 1 passed, 0 failed"; echo "__SUITE_COMPLETE__"; exit 0
fi
echo "FAIL: AGENT.md default text differs from agents.md (- doc, + engine)"; cat "$TMPROOT/diff.txt"
echo "Results: 0 passed, 1 failed"; echo "__SUITE_COMPLETE__"; exit 1
