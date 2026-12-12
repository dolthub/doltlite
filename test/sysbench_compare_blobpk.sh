#!/bin/bash
set -e

SYSBENCH_DEFER_INIT=1
source "$(dirname "$0")/lib/sysbench_benchmark.sh"

sysbench_run_suite \
  "blobpk" \
  "blobpk" \
  "Sysbench-Style Benchmark (BLOB PK)" \
  "_Companion to the classic Sysbench-Style Benchmark. Every workload here
runs against tables with a 16-byte big-endian \`BLOB PRIMARY KEY\`._"
