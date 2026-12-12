#!/bin/bash
set -e

SYSBENCH_DEFER_INIT=1
source "$(dirname "$0")/lib/sysbench_benchmark.sh"

sysbench_run_suite \
  "int" \
  "classic" \
  "Sysbench-Style Benchmark"
