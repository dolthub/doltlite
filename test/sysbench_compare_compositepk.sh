#!/bin/bash
set -e

SYSBENCH_DEFER_INIT=1
source "$(dirname "$0")/lib/sysbench_benchmark.sh"

sysbench_run_suite \
  "compositepk" \
  "compositepk" \
  "Sysbench-Style Benchmark (composite PK)" \
  "_Companion to the classic Sysbench-Style Benchmark. Every workload here
runs against tables with a 2-column INTEGER \`PRIMARY KEY(a, b) WITHOUT ROWID\`._"
