#!/bin/bash

set -euo pipefail

PKG_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$PKG_DIR/../.." && pwd)"
BUILD_DIR="$(cd "${1:-$ROOT/build}" && pwd)"

command -v dotnet >/dev/null || { echo "ERROR: dotnet is required" >&2; exit 1; }

STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
bash "$PKG_DIR/assemble.sh" "0.0.0-ci" "$STAGE/feed" "$BUILD_DIR"
bash "$PKG_DIR/test-archive.sh" "$STAGE/feed/DoltHub.Doltlite.0.0.0-ci.nupkg" "0.0.0-ci"
