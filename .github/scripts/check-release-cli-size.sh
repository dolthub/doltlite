#!/usr/bin/env bash
set -euo pipefail

binary="${1:?Usage: check-release-cli-size.sh <binary>}"
limit=4000000
size=$(wc -c < "$binary")
printf '%s is %d bytes (must be below %d bytes)\n' "$binary" "$size" "$limit"
if (( size <= 0 || size >= limit )); then
  printf '::error::%s is outside the release CLI size budget\n' "$binary" >&2
  exit 1
fi
