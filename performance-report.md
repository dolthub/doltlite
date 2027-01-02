# DoltLite Performance Report

> Nightly result: **FAIL**
>
> Generated: 2027-01-02 10:43 UTC
>
> Commit: [`354d1a8cdaec835a7c019796f15d90c718f7f019`](https://github.com/dolthub/doltlite/commit/354d1a8cdaec835a7c019796f15d90c718f7f019)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/53278837632)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.44× | 2.7% | **PASS** |
| Writes | 0.63× | 1.6% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.39× | 1.7% | **PASS** |
| Writes | 0.60× | 2.7% | **PASS** |
| Autocommit writes | 1.48× | 2.6% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.40× | 0.44× | +9.6% (+0.04×) | **FAIL** |
| In-memory Writes | 0.62× | 0.63× | +1.0% (+0.01×) | **PASS** |
| Workload `oltp_index_scan` (mem_reads) | 0.49× | 0.60× | +22.4% (+0.11×) | **FAIL** |
| Workload `index_join_scan` (mem_reads) | 0.71× | 0.83× | +17.2% (+0.12×) | **FAIL** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.46× | 2.8% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.41× | 2.7% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.45× | 3.4% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.44× | 1.9% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.64× | 1.9% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.63× | 1.1% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.65× | 2.9% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.59× | 1.0% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.37× | 1.7% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.40× | 1.5% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.38× | 3.1% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.41× | 1.2% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.57× | 4.7% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.59× | 1.7% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.69× | 4.1% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.57× | 1.9% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.49× | 2.1% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.44× | 1.4% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.47× | 2.7% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.45× | 1.8% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.42× | 4.2% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.52× | 1.8% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.48× | 3.3% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.51× | 2.0% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 15.97ms | 6.74ms | 0.4× | 4.2% | PASS |
| mem_reads | `oltp_range_select` | 6.40ms | 4.04ms | 0.6× | 2.7% | PASS |
| mem_reads | `oltp_sum_range` | 6.01ms | 2.22ms | 0.4× | 2.8% | PASS |
| mem_reads | `oltp_order_range` | 1.60ms | 845µs | 0.5× | 3.3% | PASS |
| mem_reads | `oltp_distinct_range` | 2.13ms | 1.19ms | 0.6× | 1.8% | PASS |
| mem_reads | `oltp_index_scan` | 2.58ms | 1.51ms | 0.6× | 4.2% | PASS |
| mem_reads | `select_random_points` | 9.44ms | 5.68ms | 0.6× | 4.9% | PASS |
| mem_reads | `select_random_ranges` | 2.89ms | 974µs | 0.3× | 2.5% | PASS |
| mem_reads | `covering_index_scan` | 4.02ms | 925µs | 0.2× | 4.2% | PASS |
| mem_reads | `groupby_scan` | 17.49ms | 8.47ms | 0.5× | 1.9% | PASS |
| mem_reads | `index_join` | 3.52ms | 2.26ms | 0.6× | 3.1% | PASS |
| mem_reads | `index_join_scan` | 2.44ms | 1.71ms | 0.7× | 3.7% | PASS |
| mem_reads | `types_table_scan` | 717.63ms | 95.02ms | 0.1× | 1.5% | PASS |
| mem_reads | `table_scan` | 890.92ms | 113.37ms | 0.1× | 2.7% | PASS |
| mem_reads | `oltp_read_only` | 69.96ms | 33.60ms | 0.5× | 2.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 107.30ms | 38.77ms | 0.4× | 1.2% | PASS |
| mem_writes | `oltp_insert` | 9.25ms | 5.31ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_update_index` | 33.81ms | 27.33ms | 0.8× | 2.7% | PASS |
| mem_writes | `oltp_update_non_index` | 23.76ms | 15.45ms | 0.7× | 2.8% | PASS |
| mem_writes | `oltp_delete_insert` | 28.11ms | 19.33ms | 0.7× | 2.1% | PASS |
| mem_writes | `oltp_write_only` | 14.25ms | 11.26ms | 0.8× | 1.7% | PASS |
| mem_writes | `types_delete_insert` | 16.48ms | 9.27ms | 0.6× | 1.7% | PASS |
| mem_writes | `oltp_read_write` | 40.62ms | 28.92ms | 0.7× | 3.2% | PASS |
| file_reads | `oltp_point_select` | 65.21ms | 18.54ms | 0.3× | 1.7% | PASS |
| file_reads | `oltp_range_select` | 11.64ms | 5.26ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 11.44ms | 3.51ms | 0.3× | 1.9% | PASS |
| file_reads | `oltp_order_range` | 2.24ms | 1.06ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 2.74ms | 1.37ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 7.84ms | 2.78ms | 0.4× | 1.5% | PASS |
| file_reads | `select_random_points` | 14.92ms | 6.93ms | 0.5× | 4.7% | PASS |
| file_reads | `select_random_ranges` | 7.76ms | 2.17ms | 0.3× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 10.12ms | 2.46ms | 0.2× | 1.4% | PASS |
| file_reads | `groupby_scan` | 18.67ms | 9.02ms | 0.5× | 1.7% | PASS |
| file_reads | `index_join` | 7.19ms | 3.50ms | 0.5× | 3.8% | PASS |
| file_reads | `index_join_scan` | 3.18ms | 1.91ms | 0.6× | 4.9% | PASS |
| file_reads | `types_table_scan` | 730.88ms | 99.71ms | 0.1× | 2.7% | PASS |
| file_reads | `table_scan` | 886.36ms | 114.18ms | 0.1× | 1.7% | PASS |
| file_reads | `oltp_read_only` | 143.13ms | 51.41ms | 0.4× | 1.7% | PASS |
| file_writes | `oltp_bulk_insert` | 140.75ms | 79.89ms | 0.6× | 3.1% | PASS |
| file_writes | `oltp_insert` | 19.87ms | 11.90ms | 0.6× | 25.2% | PASS |
| file_writes | `oltp_update_index` | 124.08ms | 70.37ms | 0.6× | 8.7% | PASS |
| file_writes | `oltp_update_non_index` | 100.89ms | 55.28ms | 0.5× | 6.4% | PASS |
| file_writes | `oltp_delete_insert` | 102.84ms | 59.61ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_write_only` | 71.37ms | 39.90ms | 0.6× | 1.8% | PASS |
| file_writes | `types_delete_insert` | 60.70ms | 30.09ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_read_write` | 91.36ms | 57.39ms | 0.6× | 6.9% | PASS |
| ac_reads | `oltp_point_select` | 29.92ms | 17.14ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_range_select` | 8.33ms | 5.17ms | 0.6× | 2.2% | PASS |
| ac_reads | `oltp_sum_range` | 7.94ms | 3.43ms | 0.4× | 2.9% | PASS |
| ac_reads | `oltp_order_range` | 1.98ms | 1.06ms | 0.5× | 1.8% | PASS |
| ac_reads | `oltp_distinct_range` | 2.48ms | 1.39ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_index_scan` | 4.82ms | 2.87ms | 0.6× | 1.7% | PASS |
| ac_reads | `select_random_points` | 11.96ms | 7.13ms | 0.6× | 3.9% | PASS |
| ac_reads | `select_random_ranges` | 4.77ms | 2.20ms | 0.5× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 6.43ms | 2.38ms | 0.4× | 2.4% | PASS |
| ac_reads | `groupby_scan` | 17.32ms | 8.59ms | 0.5× | 1.6% | PASS |
| ac_reads | `index_join` | 5.05ms | 3.29ms | 0.7× | 4.7% | PASS |
| ac_reads | `index_join_scan` | 2.58ms | 1.83ms | 0.7× | 4.2% | PASS |
| ac_reads | `types_table_scan` | 651.16ms | 83.97ms | 0.1× | 1.3% | PASS |
| ac_reads | `table_scan` | 745.41ms | 94.72ms | 0.1× | 2.1% | PASS |
| ac_reads | `oltp_read_only` | 78.96ms | 43.92ms | 0.6× | 2.5% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 18.86ms | 21.24ms | 1.1× | 3.2% | PASS |
| ac_writes | `oltp_insert_ac` | 20.79ms | 26.35ms | 1.3× | 4.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 22.78ms | 42.10ms | 1.8× | 4.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 19.97ms | 25.05ms | 1.3× | 4.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.01ms | 33.41ms | 1.5× | 4.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 20.98ms | 32.72ms | 1.6× | 2.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 19.44ms | 26.23ms | 1.3× | 5.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 24.34ms | 33.44ms | 1.4× | 2.6% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.21ms | 6.87ms | 0.3× | 4.7% | PASS |
| mem_reads | `oltp_range_select` | 11.95ms | 5.86ms | 0.5× | 2.4% | PASS |
| mem_reads | `oltp_sum_range` | 11.79ms | 2.94ms | 0.2× | 4.3% | PASS |
| mem_reads | `oltp_order_range` | 2.28ms | 1.10ms | 0.5× | 3.9% | PASS |
| mem_reads | `oltp_distinct_range` | 3.00ms | 1.64ms | 0.5× | 2.2% | PASS |
| mem_reads | `oltp_index_scan` | 2.76ms | 1.42ms | 0.5× | 5.8% | PASS |
| mem_reads | `select_random_points` | 16.46ms | 8.31ms | 0.5× | 10.4% | PASS |
| mem_reads | `select_random_ranges` | 4.68ms | 1.12ms | 0.2× | 4.3% | PASS |
| mem_reads | `covering_index_scan` | 4.93ms | 1.19ms | 0.2× | 4.3% | PASS |
| mem_reads | `groupby_scan` | 23.52ms | 12.37ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 9.50ms | 3.62ms | 0.4× | 2.7% | PASS |
| mem_reads | `index_join_scan` | 2.83ms | 2.58ms | 0.9× | 2.7% | PASS |
| mem_reads | `types_table_scan` | 778.15ms | 136.16ms | 0.2× | 0.7% | PASS |
| mem_reads | `table_scan` | 875.44ms | 154.41ms | 0.2× | 2.0% | PASS |
| mem_reads | `oltp_read_only` | 94.29ms | 43.66ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 147.04ms | 59.05ms | 0.4× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 11.62ms | 8.02ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 47.74ms | 36.70ms | 0.8× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 33.58ms | 20.69ms | 0.6× | 2.1% | PASS |
| mem_writes | `oltp_delete_insert` | 38.65ms | 24.29ms | 0.6× | 1.7% | PASS |
| mem_writes | `oltp_write_only` | 20.45ms | 15.15ms | 0.7× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 27.54ms | 15.08ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 67.08ms | 41.70ms | 0.6× | 1.7% | PASS |
| file_reads | `oltp_point_select` | 45.46ms | 11.99ms | 0.3× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 14.11ms | 6.81ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_sum_range` | 14.29ms | 3.86ms | 0.3× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 2.66ms | 1.28ms | 0.5× | 1.9% | PASS |
| file_reads | `oltp_distinct_range` | 3.36ms | 1.81ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_index_scan` | 5.06ms | 2.37ms | 0.5× | 1.5% | PASS |
| file_reads | `select_random_points` | 22.02ms | 10.61ms | 0.5× | 1.5% | PASS |
| file_reads | `select_random_ranges` | 7.02ms | 1.82ms | 0.3× | 2.1% | PASS |
| file_reads | `covering_index_scan` | 7.11ms | 1.89ms | 0.3× | 0.8% | PASS |
| file_reads | `groupby_scan` | 24.03ms | 12.97ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 11.02ms | 4.34ms | 0.4× | 2.0% | PASS |
| file_reads | `index_join_scan` | 3.12ms | 2.76ms | 0.9× | 1.7% | PASS |
| file_reads | `types_table_scan` | 789.58ms | 137.63ms | 0.2× | 1.2% | PASS |
| file_reads | `table_scan` | 918.30ms | 155.87ms | 0.2× | 2.8% | PASS |
| file_reads | `oltp_read_only` | 129.74ms | 50.47ms | 0.4× | 1.0% | PASS |
| file_writes | `oltp_bulk_insert` | 162.01ms | 74.99ms | 0.5× | 1.4% | PASS |
| file_writes | `oltp_insert` | 15.75ms | 11.28ms | 0.7× | 1.9% | PASS |
| file_writes | `oltp_update_index` | 68.03ms | 48.57ms | 0.7× | 1.6% | PASS |
| file_writes | `oltp_update_non_index` | 51.28ms | 29.26ms | 0.6× | 1.1% | PASS |
| file_writes | `oltp_delete_insert` | 60.38ms | 34.45ms | 0.6× | 1.7% | PASS |
| file_writes | `oltp_write_only` | 37.29ms | 22.48ms | 0.6× | 3.3% | PASS |
| file_writes | `types_delete_insert` | 44.41ms | 21.63ms | 0.5× | 4.0% | PASS |
| file_writes | `oltp_read_write` | 88.30ms | 51.13ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_point_select` | 34.03ms | 12.38ms | 0.4× | 1.2% | PASS |
| ac_reads | `oltp_range_select` | 13.82ms | 6.92ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 13.99ms | 3.93ms | 0.3× | 1.3% | PASS |
| ac_reads | `oltp_order_range` | 2.66ms | 1.30ms | 0.5× | 1.9% | PASS |
| ac_reads | `oltp_distinct_range` | 3.30ms | 1.82ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_index_scan` | 3.93ms | 2.46ms | 0.6× | 1.3% | PASS |
| ac_reads | `select_random_points` | 21.31ms | 10.65ms | 0.5× | 1.6% | PASS |
| ac_reads | `select_random_ranges` | 5.95ms | 1.84ms | 0.3× | 1.9% | PASS |
| ac_reads | `covering_index_scan` | 5.83ms | 1.90ms | 0.3× | 1.6% | PASS |
| ac_reads | `groupby_scan` | 23.93ms | 13.02ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 10.66ms | 4.43ms | 0.4× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 3.12ms | 2.80ms | 0.9× | 1.0% | PASS |
| ac_reads | `types_table_scan` | 791.97ms | 137.27ms | 0.2× | 1.2% | PASS |
| ac_reads | `table_scan` | 915.20ms | 155.96ms | 0.2× | 3.4% | PASS |
| ac_reads | `oltp_read_only` | 112.52ms | 51.20ms | 0.5× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.11ms | 10.43ms | 1.1× | 1.0% | PASS |
| ac_writes | `oltp_insert_ac` | 10.45ms | 14.02ms | 1.3× | 1.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.79ms | 20.39ms | 1.9× | 1.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.84ms | 13.00ms | 1.5× | 2.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.33ms | 18.22ms | 1.8× | 1.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.23ms | 17.11ms | 1.7× | 1.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.40ms | 14.07ms | 1.5× | 3.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 14.11ms | 19.62ms | 1.4× | 1.8% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.60ms | 8.66ms | 0.4× | 3.6% | PASS |
| mem_reads | `oltp_range_select` | 10.93ms | 5.52ms | 0.5× | 3.2% | PASS |
| mem_reads | `oltp_sum_range` | 10.36ms | 3.10ms | 0.3× | 3.4% | PASS |
| mem_reads | `oltp_order_range` | 2.22ms | 1.07ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_distinct_range` | 2.76ms | 1.43ms | 0.5× | 1.8% | PASS |
| mem_reads | `oltp_index_scan` | 2.73ms | 2.12ms | 0.8× | 2.4% | PASS |
| mem_reads | `select_random_points` | 19.05ms | 9.36ms | 0.5× | 4.4% | PASS |
| mem_reads | `select_random_ranges` | 4.75ms | 1.47ms | 0.3× | 2.2% | PASS |
| mem_reads | `covering_index_scan` | 4.25ms | 1.68ms | 0.4× | 3.2% | PASS |
| mem_reads | `groupby_scan` | 21.49ms | 10.03ms | 0.5× | 1.6% | PASS |
| mem_reads | `index_join` | 8.72ms | 3.98ms | 0.5× | 4.5% | PASS |
| mem_reads | `index_join_scan` | 3.02ms | 2.80ms | 0.9× | 5.1% | PASS |
| mem_reads | `types_table_scan` | 789.78ms | 125.79ms | 0.2× | 10.8% | PASS |
| mem_reads | `table_scan` | 927.41ms | 149.86ms | 0.2× | 10.8% | PASS |
| mem_reads | `oltp_read_only` | 100.16ms | 39.89ms | 0.4× | 3.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 142.88ms | 62.32ms | 0.4× | 2.3% | PASS |
| mem_writes | `oltp_insert` | 11.56ms | 9.25ms | 0.8× | 1.6% | PASS |
| mem_writes | `oltp_update_index` | 51.07ms | 39.05ms | 0.8× | 3.6% | PASS |
| mem_writes | `oltp_update_non_index` | 37.74ms | 22.05ms | 0.6× | 3.9% | PASS |
| mem_writes | `oltp_delete_insert` | 38.22ms | 27.10ms | 0.7× | 3.9% | PASS |
| mem_writes | `oltp_write_only` | 20.84ms | 16.92ms | 0.8× | 2.6% | PASS |
| mem_writes | `types_delete_insert` | 28.22ms | 14.82ms | 0.5× | 3.1% | PASS |
| mem_writes | `oltp_read_write` | 76.22ms | 44.03ms | 0.6× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 80.64ms | 21.48ms | 0.3× | 1.5% | PASS |
| file_reads | `oltp_range_select` | 17.43ms | 7.23ms | 0.4× | 2.7% | PASS |
| file_reads | `oltp_sum_range` | 16.78ms | 4.72ms | 0.3× | 2.4% | PASS |
| file_reads | `oltp_order_range` | 2.96ms | 1.29ms | 0.4× | 3.1% | PASS |
| file_reads | `oltp_distinct_range` | 3.34ms | 1.59ms | 0.5× | 3.5% | PASS |
| file_reads | `oltp_index_scan` | 8.06ms | 3.29ms | 0.4× | 1.8% | PASS |
| file_reads | `select_random_points` | 22.57ms | 9.92ms | 0.4× | 5.1% | PASS |
| file_reads | `select_random_ranges` | 9.89ms | 2.69ms | 0.3× | 1.9% | PASS |
| file_reads | `covering_index_scan` | 9.65ms | 2.90ms | 0.3× | 2.7% | PASS |
| file_reads | `groupby_scan` | 20.33ms | 9.61ms | 0.5× | 2.7% | PASS |
| file_reads | `index_join` | 11.13ms | 4.60ms | 0.4× | 5.2% | PASS |
| file_reads | `index_join_scan` | 3.49ms | 2.83ms | 0.8× | 7.4% | PASS |
| file_reads | `types_table_scan` | 766.02ms | 108.18ms | 0.1× | 5.2% | PASS |
| file_reads | `table_scan` | 865.33ms | 134.33ms | 0.2× | 8.8% | PASS |
| file_reads | `oltp_read_only` | 165.47ms | 54.16ms | 0.3× | 3.7% | PASS |
| file_writes | `oltp_bulk_insert` | 208.96ms | 123.33ms | 0.6× | 3.7% | PASS |
| file_writes | `oltp_insert` | 18.91ms | 27.46ms | 1.5× | 4.4% | PASS |
| file_writes | `oltp_update_index` | 149.42ms | 108.39ms | 0.7× | 4.0% | PASS |
| file_writes | `oltp_update_non_index` | 125.58ms | 73.72ms | 0.6× | 5.0% | PASS |
| file_writes | `oltp_delete_insert` | 149.79ms | 79.19ms | 0.5× | 3.2% | PASS |
| file_writes | `oltp_write_only` | 101.03ms | 58.86ms | 0.6× | 2.9% | PASS |
| file_writes | `types_delete_insert` | 105.47ms | 49.28ms | 0.5× | 5.7% | PASS |
| file_writes | `oltp_read_write` | 138.96ms | 78.98ms | 0.6× | 4.2% | PASS |
| ac_reads | `oltp_point_select` | 42.06ms | 20.32ms | 0.5× | 3.0% | PASS |
| ac_reads | `oltp_range_select` | 13.21ms | 6.93ms | 0.5× | 2.3% | PASS |
| ac_reads | `oltp_sum_range` | 12.88ms | 4.50ms | 0.3× | 2.7% | PASS |
| ac_reads | `oltp_order_range` | 2.61ms | 1.27ms | 0.5× | 1.8% | PASS |
| ac_reads | `oltp_distinct_range` | 3.15ms | 1.63ms | 0.5× | 2.9% | PASS |
| ac_reads | `oltp_index_scan` | 4.95ms | 3.39ms | 0.7× | 2.1% | PASS |
| ac_reads | `select_random_points` | 18.70ms | 10.20ms | 0.5× | 5.0% | PASS |
| ac_reads | `select_random_ranges` | 6.79ms | 2.75ms | 0.4× | 1.8% | PASS |
| ac_reads | `covering_index_scan` | 6.89ms | 3.09ms | 0.4× | 3.0% | PASS |
| ac_reads | `groupby_scan` | 22.20ms | 10.65ms | 0.5× | 1.2% | PASS |
| ac_reads | `index_join` | 10.99ms | 5.24ms | 0.5× | 7.0% | PASS |
| ac_reads | `index_join_scan` | 3.13ms | 2.79ms | 0.9× | 4.4% | PASS |
| ac_reads | `types_table_scan` | 687.25ms | 102.31ms | 0.1× | 2.8% | PASS |
| ac_reads | `table_scan` | 794.96ms | 136.23ms | 0.2× | 1.3% | PASS |
| ac_reads | `oltp_read_only` | 105.72ms | 52.89ms | 0.5× | 1.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 24.10ms | 22.75ms | 0.9× | 2.8% | PASS |
| ac_writes | `oltp_insert_ac` | 26.72ms | 38.08ms | 1.4× | 4.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.76ms | 51.76ms | 1.9× | 3.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.30ms | 29.72ms | 1.4× | 3.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 26.53ms | 41.72ms | 1.6× | 3.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 25.64ms | 40.21ms | 1.6× | 2.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.84ms | 32.40ms | 1.5× | 3.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.05ms | 41.31ms | 1.4× | 3.5% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.53ms | 7.50ms | 0.3× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 14.17ms | 9.77ms | 0.7× | 0.5% | PASS |
| mem_reads | `oltp_sum_range` | 13.70ms | 2.87ms | 0.2× | 1.9% | PASS |
| mem_reads | `oltp_order_range` | 2.66ms | 1.53ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 3.29ms | 2.02ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.22ms | 1.61ms | 0.5× | 4.6% | PASS |
| mem_reads | `select_random_points` | 20.58ms | 8.13ms | 0.4× | 2.6% | PASS |
| mem_reads | `select_random_ranges` | 5.20ms | 1.10ms | 0.2× | 3.2% | PASS |
| mem_reads | `covering_index_scan` | 4.90ms | 1.13ms | 0.2× | 2.7% | PASS |
| mem_reads | `groupby_scan` | 24.67ms | 16.07ms | 0.7× | 0.6% | PASS |
| mem_reads | `index_join` | 5.88ms | 3.24ms | 0.6× | 2.1% | PASS |
| mem_reads | `index_join_scan` | 2.94ms | 2.27ms | 0.8× | 2.0% | PASS |
| mem_reads | `types_table_scan` | 773.10ms | 132.92ms | 0.2× | 0.4% | PASS |
| mem_reads | `table_scan` | 901.31ms | 148.12ms | 0.2× | 1.6% | PASS |
| mem_reads | `oltp_read_only` | 99.95ms | 54.32ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 151.12ms | 52.59ms | 0.3× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 12.45ms | 6.69ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 46.02ms | 30.85ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 33.65ms | 18.16ms | 0.5× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 34.36ms | 21.76ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 18.82ms | 12.77ms | 0.7× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 21.44ms | 14.00ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_read_write` | 64.94ms | 40.64ms | 0.6× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 42.13ms | 10.94ms | 0.3× | 1.5% | PASS |
| file_reads | `oltp_range_select` | 15.82ms | 10.10ms | 0.6× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 15.42ms | 3.24ms | 0.2× | 1.8% | PASS |
| file_reads | `oltp_order_range` | 2.87ms | 1.60ms | 0.6× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 3.52ms | 2.10ms | 0.6× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 5.32ms | 2.12ms | 0.4× | 1.7% | PASS |
| file_reads | `select_random_points` | 22.99ms | 9.28ms | 0.4× | 1.3% | PASS |
| file_reads | `select_random_ranges` | 7.36ms | 1.54ms | 0.2× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 7.05ms | 1.57ms | 0.2× | 1.2% | PASS |
| file_reads | `groupby_scan` | 24.82ms | 16.15ms | 0.7× | 0.5% | PASS |
| file_reads | `index_join` | 7.08ms | 3.54ms | 0.5× | 1.2% | PASS |
| file_reads | `index_join_scan` | 3.18ms | 2.37ms | 0.7× | 1.4% | PASS |
| file_reads | `types_table_scan` | 772.32ms | 133.47ms | 0.2× | 0.5% | PASS |
| file_reads | `table_scan` | 878.50ms | 148.30ms | 0.2× | 2.1% | PASS |
| file_reads | `oltp_read_only` | 127.69ms | 59.43ms | 0.5× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 160.92ms | 62.60ms | 0.4× | 1.1% | PASS |
| file_writes | `oltp_insert` | 15.77ms | 8.95ms | 0.6× | 2.8% | PASS |
| file_writes | `oltp_update_index` | 58.84ms | 37.75ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_update_non_index` | 44.82ms | 23.58ms | 0.5× | 1.7% | PASS |
| file_writes | `oltp_delete_insert` | 45.58ms | 26.92ms | 0.6× | 1.9% | PASS |
| file_writes | `oltp_write_only` | 28.25ms | 16.98ms | 0.6× | 1.9% | PASS |
| file_writes | `types_delete_insert` | 28.80ms | 17.97ms | 0.6× | 2.6% | PASS |
| file_writes | `oltp_read_write` | 75.23ms | 45.29ms | 0.6× | 1.2% | PASS |
| ac_reads | `oltp_point_select` | 28.46ms | 10.74ms | 0.4× | 1.8% | PASS |
| ac_reads | `oltp_range_select` | 14.69ms | 10.15ms | 0.7× | 1.1% | PASS |
| ac_reads | `oltp_sum_range` | 14.11ms | 3.22ms | 0.2× | 1.8% | PASS |
| ac_reads | `oltp_order_range` | 2.76ms | 1.59ms | 0.6× | 0.9% | PASS |
| ac_reads | `oltp_distinct_range` | 3.40ms | 2.09ms | 0.6× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 3.98ms | 2.02ms | 0.5× | 3.5% | PASS |
| ac_reads | `select_random_points` | 21.20ms | 8.76ms | 0.4× | 3.2% | PASS |
| ac_reads | `select_random_ranges` | 5.80ms | 1.40ms | 0.2× | 3.6% | PASS |
| ac_reads | `covering_index_scan` | 5.59ms | 1.28ms | 0.2× | 2.9% | PASS |
| ac_reads | `groupby_scan` | 24.53ms | 16.08ms | 0.7× | 0.8% | PASS |
| ac_reads | `index_join` | 6.31ms | 3.32ms | 0.5× | 1.9% | PASS |
| ac_reads | `index_join_scan` | 3.07ms | 2.28ms | 0.7× | 4.2% | PASS |
| ac_reads | `types_table_scan` | 767.93ms | 132.23ms | 0.2× | 0.4% | PASS |
| ac_reads | `table_scan` | 900.03ms | 148.19ms | 0.2× | 2.8% | PASS |
| ac_reads | `oltp_read_only` | 107.97ms | 59.43ms | 0.6× | 0.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.77ms | 10.48ms | 1.2× | 1.1% | PASS |
| ac_writes | `oltp_insert_ac` | 9.88ms | 15.44ms | 1.6× | 2.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.53ms | 18.29ms | 1.7× | 2.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.88ms | 12.46ms | 1.4× | 1.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.67ms | 16.51ms | 1.7× | 2.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.79ms | 15.94ms | 1.6× | 2.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.63ms | 13.40ms | 1.6× | 1.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.14ms | 18.11ms | 1.4× | 1.6% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 56s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 2,308 | 2,475 | 1.07× | 2,782 | 2,898 | 1.04× |
| `orm` | 100 | 90 | 0.90× | 154 | 108 | 0.70× |
| `cte` | 104 | 94 | 0.90× | 92 | 93 | 1.01× |
| `json` | 430 | 385 | 0.90× | 802 | 580 | 0.72× |
| `fp` | 45 | 48 | 1.07× | 43 | 51 | 1.19× |
| `parsenumber` | 18 | 2 | 0.11× | 19 | 2 | 0.11× |
| `orindex` | 389 | 350 | 0.90× | 390 | 354 | 0.91× |
| `star` | 27 | 32 | 1.19× | 31 | 41 | 1.32× |
| `app` | 78 | 53 | 0.68× | 219 | 242 | 1.11× |
| **TOTAL** | **3,499** | **3,529** | **1.01×** | **4,532** | **4,369** | **0.96×** |

## Version-control latency

Wall time: 9m 55s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 22.83ms | 22.00ms | 103.8% | 1.4% | FAIL |
| `status_dirty_many_tables` | 24.12ms | 24.00ms | 100.5% | 1.2% | FAIL |
| `diff_regular_working_one_table` | 23.46ms | 23.00ms | 102.0% | 1.1% | FAIL |
| `diff_regular_working_many_tables` | 23.83ms | 23.00ms | 103.6% | 1.0% | FAIL |
| `diff_stat_working_many_tables` | 23.69ms | 23.00ms | 103.0% | 1.1% | FAIL |
| `diff_schema_working_many_tables` | 24.40ms | 24.00ms | 101.7% | 0.9% | FAIL |
| `branch_list_many_branches` | 21.01ms | 21.00ms | 100.0% | 0.4% | FAIL |
| `branch_create_delete` | 24.81ms | 28.00ms | 88.6% | 0.5% | PASS |
| `at_literal_deep_history` | 20.33ms | 21.00ms | 96.8% | 0.5% | PASS |
| `diff_literal_deep_history` | 20.36ms | 21.00ms | 97.0% | 0.5% | PASS |
| `history_literal_deep_history` | 21.43ms | 22.00ms | 97.4% | 0.7% | PASS |
| `checkout_branch_clean` | 22.50ms | 22.00ms | 102.2% | 1.5% | FAIL |
| `merge_data_no_conflicts` | 24.66ms | 25.00ms | 98.7% | 0.6% | PASS |
| `merge_data_secondary_index` | 257.77ms | 300.00ms | 85.9% | 0.6% | PASS |
| `merge_schema_no_conflicts` | 21.37ms | 21.00ms | 101.8% | 1.3% | FAIL |
| `merge_data_conflicts` | 27.79ms | 26.00ms | 106.9% | 1.4% | FAIL |
| `merge_data_conflicts_with_resolve` | 30.50ms | 29.00ms | 105.2% | 1.3% | FAIL |

Version-control ceiling result: **FAIL**.

## File remote performance

Status: passed. Transport: local file-backed remote.

100,000,000 logical payload bytes; 100,000 rows; 1,000 changed rows; 5 repetitions per operation and binary.

SQL timings exclude fixture generation, copies, database open and verification. Each SQL sample uses a fresh process with the OS cache primed by setup verification. SQL client cache: 65,536 KiB. copy_fsync times shutil.copyfile plus fsync.

Throughput uses logical payload bytes; destination growth is file-size change, not transferred bytes.

Nightly median ceilings require three-attempt confirmation; copy_fsync is a control.

| Operation | Ceiling ms | Result |
|---|---:|---|
| push_initial | 2000 | PASS |
| clone_initial | 3000 | PASS |
| push_noop | 10 | PASS |
| fetch_noop | 10 | PASS |
| push_incremental | 750 | PASS |
| fetch_incremental | 300 | PASS |
| pull_fast_forward | 300 | PASS |

Timing gate: PASS after 1 attempt(s).

candidate: 354d1a8.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 58.214 | 56.454–59.682 | 39.105 | 1717.80 | 107967242 |
| push_initial | candidate | 256.648 | 253.752–258.442 | 235.658 | 389.64 | 107956976 |
| clone_initial | candidate | 258.455 | 257.542–259.943 | 233.565 | 386.91 | 108474990 |
| push_noop | candidate | 0.620 | 0.607–0.655 | 0.304 | — | 0 |
| fetch_noop | candidate | 0.103 | 0.101–0.138 | 0.106 | — | 0 |
| push_incremental | candidate | 43.313 | 43.174–44.451 | 40.358 | 23.09 | 7909775 |
| fetch_incremental | candidate | 50.725 | 49.654–51.275 | 48.088 | 19.71 | 7910084 |
| pull_fast_forward | candidate | 49.304 | 49.051–50.276 | 46.745 | 20.28 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.58 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.57 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.30 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.30 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.30 | 9.909 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 47.30 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.30 | 18.657 | 8.956 | 824 | 140 |

</details>


<details>
<summary>1 GB file remotes (observational)</summary>

Both database sizes use a fixed 1 MB scattered update and a warm OS cache. 1 GB timings have no ceiling while a baseline is collected.

### 1 GB file remote performance

Status: passed. Transport: local file-backed remote.

1,000,000,000 logical payload bytes; 1,000,000 rows; 1,000 changed rows; 3 repetitions per operation and binary.

SQL timings exclude fixture generation, copies, database open and verification. Each SQL sample uses a fresh process with the OS cache primed by setup verification. SQL client cache: 65,536 KiB. copy_fsync times shutil.copyfile plus fsync.

Throughput uses logical payload bytes; destination growth is file-size change, not transferred bytes.

No speed thresholds are enforced.

candidate: 354d1a8.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 4111.947 | 4108.474–4240.792 | 523.407 | 243.19 | 1079662637 |
| push_initial | candidate | 3954.694 | 3949.638–4087.349 | 1275.922 | 252.86 | 1079566479 |
| clone_initial | candidate | 3726.896 | 3420.720–4122.522 | 1558.502 | 268.32 | 1102407281 |
| push_noop | candidate | 0.377 | 0.368–0.468 | 0.174 | — | 0 |
| fetch_noop | candidate | 0.058 | 0.058–0.065 | 0.059 | — | 0 |
| push_incremental | candidate | 127.622 | 124.481–131.439 | 124.389 | 7.84 | 15821583 |
| fetch_incremental | candidate | 250.515 | 245.322–253.718 | 246.692 | 3.99 | 15822093 |
| pull_fast_forward | candidate | 247.955 | 246.470–253.375 | 243.612 | 4.03 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 144.98 | 1102.662 | 1079.567 | 23182 | 16530 |
| clone_initial | candidate | 145.17 | 1102.693 | 1103.453 | 23239 | 16950 |
| push_noop | candidate | 49.85 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.85 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.68 | 30.869 | 15.822 | 4095 | 245 |
| fetch_incremental | candidate | 49.85 | 42.077 | 15.822 | 5987 | 245 |
| pull_fast_forward | candidate | 49.85 | 42.080 | 16.868 | 6003 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
