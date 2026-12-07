#!/bin/bash
set -e

BENCH_MAX_MULTIPLIER=${BENCH_MAX_MULTIPLIER:-2.3}
BENCH_AVG_MAX_MULTIPLIER=${BENCH_AVG_MAX_MULTIPLIER:-1.8}
BENCH_AC_WRITE_MAX_MULTIPLIER=${BENCH_AC_WRITE_MAX_MULTIPLIER:-3.6}
BENCH_AC_WRITE_AVG_MAX_MULTIPLIER=${BENCH_AC_WRITE_AVG_MAX_MULTIPLIER:-2.6}

SYSBENCH_DEFER_INIT=1
source "$(dirname "$0")/lib/sysbench_benchmark.sh"

sysbench_run_suite \
  "compositepk" \
  "compositepk" \
  "Sysbench-Style Benchmark (composite PK)" \
  "_Companion to the classic Sysbench-Style Benchmark. Every workload here
runs against tables with a 2-column INTEGER \`PRIMARY KEY(a, b) WITHOUT ROWID\`._"
