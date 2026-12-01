#!/usr/bin/env bash

set -euo pipefail

archive="${1:?Usage: package-ci-build.sh <archive.tar.gz|archive.tar.zst> <tar arguments...>}"
shift
case "$archive" in
  # Statically linked test binaries repeat the engine, which only a window
  # longer than one binary can see. 27 is the largest zstd decodes unasked.
  *.tar.zst) tar -cf - "$@" | zstd -q -3 -T0 --long=27 > "$archive" ;;
  *) tar -cf - "$@" | gzip -1 > "$archive" ;;
esac
