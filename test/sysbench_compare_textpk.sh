#!/bin/bash
set -e

SYSBENCH_DEFER_INIT=1
source "$(dirname "$0")/lib/sysbench_benchmark.sh"

sysbench_run_suite \
  "textpk" \
  "textpk" \
  "Sysbench-Style Benchmark (TEXT PK)" \
  "_Companion to the classic Sysbench-Style Benchmark. Every workload here
runs against tables with a 32-char hex \`TEXT PRIMARY KEY\` (UUID-shaped)._"
