#!/bin/bash
# Delete default-branch caches under a key prefix, keeping one key. Nothing is
# deleted unless the key to keep exists, so a failed save never empties the set.
set -euo pipefail
prefix="${1:?Usage: drop-superseded-caches.sh <key prefix> <key to keep>}"
keep="${2:?Usage: drop-superseded-caches.sh <key prefix> <key to keep>}"

caches=$(gh cache list -R "$GITHUB_REPOSITORY" --ref refs/heads/master --key "$prefix" \
  --limit 100 --json id,key --jq '.[] | [.id, .key] | @tsv')
if ! printf '%s\n' "$caches" | cut -f2 | grep -Fxq "$keep"; then
  echo "$keep is not cached; keeping every $prefix cache"
  exit 0
fi
printf '%s\n' "$caches" | while IFS=$'\t' read -r id key; do
  [ -n "$id" ] || continue
  [ "$key" = "$keep" ] && continue
  gh cache delete "$id" -R "$GITHUB_REPOSITORY"
  echo "deleted $key"
done
