# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-19 10:53 UTC
>
> Commit: [`1a26301f1f7701ef310e5ee2110bed7b8ec2c573`](https://github.com/dolthub/doltlite/commit/1a26301f1f7701ef310e5ee2110bed7b8ec2c573)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/50471153244)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.41× | 1.6% | **PASS** |
| Writes | 0.61× | 1.4% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.38× | 1.1% | **PASS** |
| Writes | 0.58× | 1.9% | **PASS** |
| Autocommit writes | 1.60× | 6.2% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.43× | 0.41× | -4.3% (-0.02×) | **PASS** |
| In-memory Writes | 0.63× | 0.61× | -3.3% (-0.02×) | **PASS** |
| Worst workload (`types_table_scan`) | 0.15× | 0.16× | +5.5% (+0.01×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.39× | 1.3% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.41× | 3.0% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.45× | 1.4% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.39× | 1.8% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.60× | 1.1% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.63× | 1.4% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.62× | 1.5% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.58× | 1.4% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.35× | 0.7% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.40× | 1.6% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.41× | 1.8% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.35× | 0.9% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.58× | 1.1% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.58× | 1.7% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.59× | 2.1% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.57× | 6.3% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.46× | 0.7% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.44× | 1.4% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.44× | 1.9% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.44× | 1.0% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.97× | 5.0% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.51× | 2.5% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.52× | 6.1% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.40× | 18.0% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 19.16ms | 6.07ms | 0.3× | 2.4% | PASS |
| mem_reads | `oltp_range_select` | 8.56ms | 5.18ms | 0.6× | 1.4% | PASS |
| mem_reads | `oltp_sum_range` | 7.58ms | 2.13ms | 0.3× | 1.7% | PASS |
| mem_reads | `oltp_order_range` | 2.11ms | 1.04ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 2.96ms | 1.60ms | 0.5× | 0.8% | PASS |
| mem_reads | `oltp_index_scan` | 3.12ms | 1.27ms | 0.4× | 3.2% | PASS |
| mem_reads | `select_random_points` | 10.21ms | 4.70ms | 0.5× | 3.1% | PASS |
| mem_reads | `select_random_ranges` | 3.66ms | 963µs | 0.3× | 3.1% | PASS |
| mem_reads | `covering_index_scan` | 6.01ms | 1.01ms | 0.2× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 25.92ms | 11.90ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 4.52ms | 2.37ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join_scan` | 2.59ms | 1.61ms | 0.6× | 1.3% | PASS |
| mem_reads | `types_table_scan` | 843.28ms | 121.11ms | 0.1× | 0.3% | PASS |
| mem_reads | `table_scan` | 947.62ms | 136.27ms | 0.1× | 0.3% | PASS |
| mem_reads | `oltp_read_only` | 80.50ms | 38.59ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 141.14ms | 50.52ms | 0.4× | 1.1% | PASS |
| mem_writes | `oltp_insert` | 12.18ms | 6.32ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 40.29ms | 29.88ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_update_non_index` | 28.21ms | 17.22ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_delete_insert` | 35.72ms | 23.06ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 17.81ms | 12.79ms | 0.7× | 1.4% | PASS |
| mem_writes | `types_delete_insert` | 19.62ms | 11.31ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 50.77ms | 33.01ms | 0.7× | 0.9% | PASS |
| file_reads | `oltp_point_select` | 80.07ms | 20.73ms | 0.3× | 0.5% | PASS |
| file_reads | `oltp_range_select` | 15.00ms | 6.78ms | 0.5× | 0.7% | PASS |
| file_reads | `oltp_sum_range` | 14.11ms | 3.87ms | 0.3× | 0.8% | PASS |
| file_reads | `oltp_order_range` | 2.90ms | 1.31ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_distinct_range` | 3.69ms | 1.84ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 9.58ms | 3.06ms | 0.3× | 0.7% | PASS |
| file_reads | `select_random_points` | 17.04ms | 6.85ms | 0.4× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 10.03ms | 2.54ms | 0.3× | 0.6% | PASS |
| file_reads | `covering_index_scan` | 12.61ms | 2.70ms | 0.2× | 0.7% | PASS |
| file_reads | `groupby_scan` | 26.67ms | 12.28ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 8.09ms | 3.46ms | 0.4× | 0.9% | PASS |
| file_reads | `index_join_scan` | 3.41ms | 1.88ms | 0.5× | 1.1% | PASS |
| file_reads | `types_table_scan` | 843.71ms | 121.81ms | 0.1× | 0.5% | PASS |
| file_reads | `table_scan` | 949.04ms | 136.52ms | 0.1× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 167.58ms | 59.61ms | 0.4× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 189.22ms | 101.64ms | 0.5× | 1.4% | PASS |
| file_writes | `oltp_insert` | 25.30ms | 18.34ms | 0.7× | 2.8% | PASS |
| file_writes | `oltp_update_index` | 139.34ms | 82.72ms | 0.6× | 0.8% | PASS |
| file_writes | `oltp_update_non_index` | 113.76ms | 60.54ms | 0.5× | 0.5% | PASS |
| file_writes | `oltp_delete_insert` | 120.96ms | 69.46ms | 0.6× | 0.8% | PASS |
| file_writes | `oltp_write_only` | 90.74ms | 51.66ms | 0.6× | 0.7% | PASS |
| file_writes | `types_delete_insert` | 76.60ms | 41.13ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_read_write` | 124.77ms | 71.67ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 39.16ms | 20.75ms | 0.5× | 0.5% | PASS |
| ac_reads | `oltp_range_select` | 11.02ms | 6.81ms | 0.6× | 0.8% | PASS |
| ac_reads | `oltp_sum_range` | 10.03ms | 3.87ms | 0.4× | 0.8% | PASS |
| ac_reads | `oltp_order_range` | 2.51ms | 1.31ms | 0.5× | 0.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.30ms | 1.84ms | 0.6× | 0.7% | PASS |
| ac_reads | `oltp_index_scan` | 5.54ms | 3.06ms | 0.6× | 0.8% | PASS |
| ac_reads | `select_random_points` | 12.96ms | 6.91ms | 0.5× | 0.9% | PASS |
| ac_reads | `select_random_ranges` | 5.92ms | 2.54ms | 0.4× | 0.9% | PASS |
| ac_reads | `covering_index_scan` | 8.45ms | 2.69ms | 0.3× | 0.6% | PASS |
| ac_reads | `groupby_scan` | 26.25ms | 12.24ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 6.05ms | 3.47ms | 0.6× | 0.7% | PASS |
| ac_reads | `index_join_scan` | 2.98ms | 1.87ms | 0.6× | 1.2% | PASS |
| ac_reads | `types_table_scan` | 842.79ms | 121.64ms | 0.1× | 0.4% | PASS |
| ac_reads | `table_scan` | 949.82ms | 136.54ms | 0.1× | 0.5% | PASS |
| ac_reads | `oltp_read_only` | 109.47ms | 59.67ms | 0.5× | 0.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 16.50ms | 21.75ms | 1.3× | 7.6% | PASS |
| ac_writes | `oltp_insert_ac` | 18.20ms | 33.56ms | 1.8× | 4.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 19.52ms | 49.28ms | 2.5× | 6.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 16.49ms | 30.24ms | 1.8× | 6.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 17.83ms | 39.23ms | 2.2× | 2.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 18.00ms | 38.53ms | 2.1× | 3.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 17.47ms | 33.73ms | 1.9× | 6.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 22.19ms | 43.44ms | 2.0× | 4.0% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.90ms | 8.19ms | 0.3× | 3.0% | PASS |
| mem_reads | `oltp_range_select` | 12.43ms | 5.97ms | 0.5× | 1.5% | PASS |
| mem_reads | `oltp_sum_range` | 11.92ms | 2.88ms | 0.2× | 4.9% | PASS |
| mem_reads | `oltp_order_range` | 2.43ms | 1.10ms | 0.5× | 3.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.08ms | 1.60ms | 0.5× | 1.6% | PASS |
| mem_reads | `oltp_index_scan` | 2.84ms | 1.67ms | 0.6× | 3.8% | PASS |
| mem_reads | `select_random_points` | 17.86ms | 8.72ms | 0.5× | 5.8% | PASS |
| mem_reads | `select_random_ranges` | 4.78ms | 1.21ms | 0.3× | 5.9% | PASS |
| mem_reads | `covering_index_scan` | 4.93ms | 1.27ms | 0.3× | 4.0% | PASS |
| mem_reads | `groupby_scan` | 23.67ms | 11.82ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 9.26ms | 3.25ms | 0.4× | 3.2% | PASS |
| mem_reads | `index_join_scan` | 2.81ms | 2.55ms | 0.9× | 2.5% | PASS |
| mem_reads | `types_table_scan` | 781.18ms | 137.59ms | 0.2× | 0.7% | PASS |
| mem_reads | `table_scan` | 879.72ms | 156.07ms | 0.2× | 1.8% | PASS |
| mem_reads | `oltp_read_only` | 97.80ms | 43.41ms | 0.4× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 146.86ms | 60.63ms | 0.4× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 11.69ms | 8.28ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 48.66ms | 37.09ms | 0.8× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 34.58ms | 21.33ms | 0.6× | 2.0% | PASS |
| mem_writes | `oltp_delete_insert` | 39.85ms | 25.46ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 20.71ms | 15.34ms | 0.7× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 28.12ms | 15.36ms | 0.5× | 1.6% | PASS |
| mem_writes | `oltp_read_write` | 69.24ms | 43.98ms | 0.6× | 1.4% | PASS |
| file_reads | `oltp_point_select` | 46.01ms | 12.55ms | 0.3× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 14.65ms | 6.56ms | 0.4× | 1.8% | PASS |
| file_reads | `oltp_sum_range` | 15.02ms | 3.94ms | 0.3× | 1.8% | PASS |
| file_reads | `oltp_order_range` | 2.73ms | 1.28ms | 0.5× | 1.8% | PASS |
| file_reads | `oltp_distinct_range` | 3.45ms | 1.74ms | 0.5× | 1.9% | PASS |
| file_reads | `oltp_index_scan` | 5.14ms | 2.44ms | 0.5× | 1.6% | PASS |
| file_reads | `select_random_points` | 22.22ms | 10.85ms | 0.5× | 1.6% | PASS |
| file_reads | `select_random_ranges` | 7.10ms | 1.84ms | 0.3× | 1.6% | PASS |
| file_reads | `covering_index_scan` | 7.10ms | 1.90ms | 0.3× | 1.4% | PASS |
| file_reads | `groupby_scan` | 23.77ms | 12.04ms | 0.5× | 1.0% | PASS |
| file_reads | `index_join` | 10.70ms | 4.09ms | 0.4× | 3.1% | PASS |
| file_reads | `index_join_scan` | 3.11ms | 2.74ms | 0.9× | 1.5% | PASS |
| file_reads | `types_table_scan` | 781.88ms | 140.15ms | 0.2× | 0.5% | PASS |
| file_reads | `table_scan` | 905.11ms | 156.84ms | 0.2× | 2.1% | PASS |
| file_reads | `oltp_read_only` | 127.76ms | 48.73ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 161.98ms | 75.69ms | 0.5× | 1.1% | PASS |
| file_writes | `oltp_insert` | 15.43ms | 10.56ms | 0.7× | 1.2% | PASS |
| file_writes | `oltp_update_index` | 65.98ms | 46.38ms | 0.7× | 1.7% | PASS |
| file_writes | `oltp_update_non_index` | 50.31ms | 28.50ms | 0.6× | 1.6% | PASS |
| file_writes | `oltp_delete_insert` | 58.85ms | 33.52ms | 0.6× | 1.8% | PASS |
| file_writes | `oltp_write_only` | 36.42ms | 22.32ms | 0.6× | 3.4% | PASS |
| file_writes | `types_delete_insert` | 43.16ms | 20.73ms | 0.5× | 2.2% | PASS |
| file_writes | `oltp_read_write` | 81.73ms | 47.99ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_point_select` | 32.43ms | 12.36ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 13.15ms | 6.51ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_sum_range` | 13.22ms | 3.79ms | 0.3× | 1.3% | PASS |
| ac_reads | `oltp_order_range` | 2.57ms | 1.23ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_distinct_range` | 3.24ms | 1.70ms | 0.5× | 1.9% | PASS |
| ac_reads | `oltp_index_scan` | 3.79ms | 2.37ms | 0.6× | 1.3% | PASS |
| ac_reads | `select_random_points` | 20.51ms | 10.71ms | 0.5× | 1.3% | PASS |
| ac_reads | `select_random_ranges` | 5.82ms | 1.79ms | 0.3× | 2.1% | PASS |
| ac_reads | `covering_index_scan` | 5.73ms | 1.88ms | 0.3× | 1.5% | PASS |
| ac_reads | `groupby_scan` | 23.66ms | 12.03ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 10.25ms | 3.97ms | 0.4× | 3.1% | PASS |
| ac_reads | `index_join_scan` | 3.03ms | 2.69ms | 0.9× | 3.4% | PASS |
| ac_reads | `types_table_scan` | 783.77ms | 140.05ms | 0.2× | 1.2% | PASS |
| ac_reads | `table_scan` | 912.39ms | 157.84ms | 0.2× | 1.5% | PASS |
| ac_reads | `oltp_read_only` | 108.06ms | 48.97ms | 0.5× | 1.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.04ms | 10.41ms | 1.2× | 1.0% | PASS |
| ac_writes | `oltp_insert_ac` | 10.24ms | 13.97ms | 1.4× | 3.2% | PASS |
| ac_writes | `oltp_update_index_ac` | 12.12ms | 22.72ms | 1.9× | 5.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.61ms | 14.18ms | 1.5× | 7.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.82ms | 18.75ms | 1.7× | 4.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.91ms | 16.64ms | 1.7× | 1.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.18ms | 13.62ms | 1.5× | 1.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.62ms | 19.09ms | 1.4× | 1.3% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.38ms | 8.29ms | 0.3× | 1.3% | PASS |
| mem_reads | `oltp_range_select` | 11.36ms | 5.93ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_sum_range` | 11.40ms | 3.35ms | 0.3× | 2.0% | PASS |
| mem_reads | `oltp_order_range` | 2.38ms | 1.18ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.06ms | 1.65ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.94ms | 2.09ms | 0.7× | 1.6% | PASS |
| mem_reads | `select_random_points` | 17.73ms | 10.00ms | 0.6× | 1.3% | PASS |
| mem_reads | `select_random_ranges` | 4.73ms | 1.44ms | 0.3× | 1.7% | PASS |
| mem_reads | `covering_index_scan` | 4.95ms | 1.56ms | 0.3× | 2.1% | PASS |
| mem_reads | `groupby_scan` | 23.32ms | 11.85ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 9.61ms | 4.05ms | 0.4× | 2.0% | PASS |
| mem_reads | `index_join_scan` | 2.71ms | 2.70ms | 1.0× | 3.3% | PASS |
| mem_reads | `types_table_scan` | 772.88ms | 136.31ms | 0.2× | 0.7% | PASS |
| mem_reads | `table_scan` | 869.45ms | 152.30ms | 0.2× | 1.5% | PASS |
| mem_reads | `oltp_read_only` | 89.71ms | 41.09ms | 0.5× | 1.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 144.06ms | 57.80ms | 0.4× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 11.79ms | 7.98ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 44.51ms | 32.88ms | 0.7× | 2.1% | PASS |
| mem_writes | `oltp_update_non_index` | 32.07ms | 18.61ms | 0.6× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 35.66ms | 22.50ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 17.19ms | 13.07ms | 0.8× | 2.8% | PASS |
| mem_writes | `types_delete_insert` | 25.11ms | 14.26ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_read_write` | 61.91ms | 38.92ms | 0.6× | 1.6% | PASS |
| file_reads | `oltp_point_select` | 44.80ms | 11.76ms | 0.3× | 1.8% | PASS |
| file_reads | `oltp_range_select` | 12.91ms | 6.42ms | 0.5× | 1.8% | PASS |
| file_reads | `oltp_sum_range` | 13.05ms | 3.76ms | 0.3× | 2.0% | PASS |
| file_reads | `oltp_order_range` | 2.59ms | 1.24ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 3.24ms | 1.71ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 4.98ms | 2.39ms | 0.5× | 2.7% | PASS |
| file_reads | `select_random_points` | 19.41ms | 9.51ms | 0.5× | 4.6% | PASS |
| file_reads | `select_random_ranges` | 6.71ms | 1.70ms | 0.3× | 3.4% | PASS |
| file_reads | `covering_index_scan` | 7.04ms | 1.82ms | 0.3× | 3.6% | PASS |
| file_reads | `groupby_scan` | 23.24ms | 11.86ms | 0.5× | 1.0% | PASS |
| file_reads | `index_join` | 10.45ms | 3.98ms | 0.4× | 5.2% | PASS |
| file_reads | `index_join_scan` | 2.98ms | 2.88ms | 1.0× | 1.8% | PASS |
| file_reads | `types_table_scan` | 769.42ms | 135.69ms | 0.2× | 0.5% | PASS |
| file_reads | `table_scan` | 869.21ms | 152.33ms | 0.2× | 0.7% | PASS |
| file_reads | `oltp_read_only` | 118.21ms | 47.25ms | 0.4× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 155.73ms | 69.54ms | 0.4× | 1.2% | PASS |
| file_writes | `oltp_insert` | 14.99ms | 10.14ms | 0.7× | 2.2% | PASS |
| file_writes | `oltp_update_index` | 56.69ms | 39.57ms | 0.7× | 2.3% | PASS |
| file_writes | `oltp_update_non_index` | 44.66ms | 24.79ms | 0.6× | 2.2% | PASS |
| file_writes | `oltp_delete_insert` | 52.52ms | 31.89ms | 0.6× | 1.9% | PASS |
| file_writes | `oltp_write_only` | 32.28ms | 20.91ms | 0.6× | 2.3% | PASS |
| file_writes | `types_delete_insert` | 37.46ms | 19.18ms | 0.5× | 1.9% | PASS |
| file_writes | `oltp_read_write` | 77.39ms | 47.04ms | 0.6× | 0.9% | PASS |
| ac_reads | `oltp_point_select` | 31.13ms | 11.93ms | 0.4× | 1.5% | PASS |
| ac_reads | `oltp_range_select` | 11.77ms | 6.44ms | 0.5× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 11.78ms | 3.76ms | 0.3× | 1.7% | PASS |
| ac_reads | `oltp_order_range` | 2.40ms | 1.18ms | 0.5× | 2.1% | PASS |
| ac_reads | `oltp_distinct_range` | 3.03ms | 1.63ms | 0.5× | 1.8% | PASS |
| ac_reads | `oltp_index_scan` | 3.42ms | 1.86ms | 0.5× | 4.2% | PASS |
| ac_reads | `select_random_points` | 17.85ms | 9.16ms | 0.5× | 4.6% | PASS |
| ac_reads | `select_random_ranges` | 5.36ms | 1.61ms | 0.3× | 2.4% | PASS |
| ac_reads | `covering_index_scan` | 5.64ms | 1.67ms | 0.3× | 6.7% | PASS |
| ac_reads | `groupby_scan` | 22.93ms | 11.47ms | 0.5× | 1.5% | PASS |
| ac_reads | `index_join` | 9.86ms | 3.86ms | 0.4× | 3.7% | PASS |
| ac_reads | `index_join_scan` | 2.92ms | 2.80ms | 1.0× | 3.6% | PASS |
| ac_reads | `types_table_scan` | 770.29ms | 136.19ms | 0.2× | 0.7% | PASS |
| ac_reads | `table_scan` | 868.71ms | 152.15ms | 0.2× | 0.6% | PASS |
| ac_reads | `oltp_read_only` | 99.34ms | 47.28ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 10.18ms | 10.91ms | 1.1× | 4.2% | PASS |
| ac_writes | `oltp_insert_ac` | 11.27ms | 17.74ms | 1.6× | 6.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 12.15ms | 22.02ms | 1.8× | 6.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.77ms | 15.04ms | 1.5× | 9.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 11.51ms | 19.10ms | 1.7× | 5.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 11.02ms | 18.77ms | 1.7× | 6.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.35ms | 13.98ms | 1.5× | 2.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.57ms | 20.12ms | 1.5× | 2.5% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 26.54ms | 7.88ms | 0.3× | 1.7% | PASS |
| mem_reads | `oltp_range_select` | 15.83ms | 9.66ms | 0.6× | 1.5% | PASS |
| mem_reads | `oltp_sum_range` | 14.22ms | 2.82ms | 0.2× | 1.8% | PASS |
| mem_reads | `oltp_order_range` | 2.98ms | 1.53ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 3.76ms | 2.07ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.69ms | 1.59ms | 0.4× | 4.0% | PASS |
| mem_reads | `select_random_points` | 21.60ms | 8.08ms | 0.4× | 2.6% | PASS |
| mem_reads | `select_random_ranges` | 6.01ms | 1.17ms | 0.2× | 2.3% | PASS |
| mem_reads | `covering_index_scan` | 6.03ms | 1.15ms | 0.2× | 2.5% | PASS |
| mem_reads | `groupby_scan` | 30.82ms | 16.58ms | 0.5× | 0.9% | PASS |
| mem_reads | `index_join` | 6.20ms | 3.13ms | 0.5× | 2.5% | PASS |
| mem_reads | `index_join_scan` | 3.16ms | 2.10ms | 0.7× | 2.2% | PASS |
| mem_reads | `types_table_scan` | 867.13ms | 129.32ms | 0.1× | 0.9% | PASS |
| mem_reads | `table_scan` | 1.04s | 147.32ms | 0.1× | 2.0% | PASS |
| mem_reads | `oltp_read_only` | 119.19ms | 55.51ms | 0.5× | 1.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 192.78ms | 66.74ms | 0.3× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 15.12ms | 8.30ms | 0.5× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 53.73ms | 36.21ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 41.82ms | 21.66ms | 0.5× | 1.5% | PASS |
| mem_writes | `oltp_delete_insert` | 40.03ms | 26.06ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 22.30ms | 15.73ms | 0.7× | 1.8% | PASS |
| mem_writes | `types_delete_insert` | 26.40ms | 15.56ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_read_write` | 78.21ms | 46.64ms | 0.6× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 88.30ms | 22.70ms | 0.3× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 22.62ms | 11.35ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 20.93ms | 4.52ms | 0.2× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 3.71ms | 1.76ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 4.51ms | 2.31ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_index_scan` | 10.20ms | 3.35ms | 0.3× | 0.9% | PASS |
| file_reads | `select_random_points` | 28.50ms | 9.92ms | 0.3× | 1.0% | PASS |
| file_reads | `select_random_ranges` | 12.41ms | 2.78ms | 0.2× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 12.65ms | 2.89ms | 0.2× | 0.8% | PASS |
| file_reads | `groupby_scan` | 31.52ms | 16.61ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 9.80ms | 4.35ms | 0.4× | 0.9% | PASS |
| file_reads | `index_join_scan` | 3.93ms | 2.36ms | 0.6× | 1.5% | PASS |
| file_reads | `types_table_scan` | 867.53ms | 130.03ms | 0.1× | 0.6% | PASS |
| file_reads | `table_scan` | 1.05s | 148.01ms | 0.1× | 1.6% | PASS |
| file_reads | `oltp_read_only` | 211.44ms | 77.71ms | 0.4× | 1.0% | PASS |
| file_writes | `oltp_bulk_insert` | 242.77ms | 117.27ms | 0.5× | 6.0% | PASS |
| file_writes | `oltp_insert` | 28.92ms | 19.91ms | 0.7× | 15.5% | PASS |
| file_writes | `oltp_update_index` | 156.48ms | 92.47ms | 0.6× | 4.3% | PASS |
| file_writes | `oltp_update_non_index` | 135.38ms | 63.17ms | 0.5× | 4.1% | PASS |
| file_writes | `oltp_delete_insert` | 131.71ms | 77.95ms | 0.6× | 6.1% | PASS |
| file_writes | `oltp_write_only` | 90.72ms | 51.30ms | 0.6× | 10.6% | PASS |
| file_writes | `types_delete_insert` | 80.84ms | 50.22ms | 0.6× | 7.5% | PASS |
| file_writes | `oltp_read_write` | 156.09ms | 87.88ms | 0.6× | 6.6% | PASS |
| ac_reads | `oltp_point_select` | 46.94ms | 22.88ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 18.68ms | 11.39ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 17.11ms | 4.61ms | 0.3× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 3.37ms | 1.77ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_distinct_range` | 4.14ms | 2.31ms | 0.6× | 0.7% | PASS |
| ac_reads | `oltp_index_scan` | 6.20ms | 3.38ms | 0.5× | 0.7% | PASS |
| ac_reads | `select_random_points` | 24.70ms | 10.18ms | 0.4× | 1.0% | PASS |
| ac_reads | `select_random_ranges` | 8.35ms | 2.80ms | 0.3× | 0.8% | PASS |
| ac_reads | `covering_index_scan` | 8.57ms | 2.90ms | 0.3× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 31.26ms | 16.58ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 7.83ms | 4.39ms | 0.6× | 1.1% | PASS |
| ac_reads | `index_join_scan` | 3.66ms | 2.40ms | 0.7× | 3.1% | PASS |
| ac_reads | `types_table_scan` | 881.24ms | 132.03ms | 0.1× | 1.4% | PASS |
| ac_reads | `table_scan` | 1.19s | 160.86ms | 0.1× | 4.5% | PASS |
| ac_reads | `oltp_read_only` | 151.30ms | 77.94ms | 0.5× | 1.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 22.12ms | 22.35ms | 1.0× | 12.1% | PASS |
| ac_writes | `oltp_insert_ac` | 25.71ms | 35.34ms | 1.4× | 14.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 27.45ms | 49.71ms | 1.8× | 17.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 23.45ms | 27.93ms | 1.2× | 22.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 23.77ms | 39.58ms | 1.7× | 19.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 25.67ms | 35.99ms | 1.4× | 17.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 25.25ms | 34.11ms | 1.4× | 19.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.37ms | 40.28ms | 1.4× | 18.6% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 42s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,820 | 1,832 | 1.01× | 2,734 | 2,422 | 0.89× |
| `orm` | 74 | 68 | 0.92× | 230 | 110 | 0.48× |
| `cte` | 78 | 66 | 0.85× | 68 | 67 | 0.99× |
| `json` | 355 | 300 | 0.85× | 1,337 | 1,055 | 0.79× |
| `fp` | 34 | 34 | 1.00× | 33 | 37 | 1.12× |
| `parsenumber` | 14 | 2 | 0.14× | 14 | 2 | 0.14× |
| `orindex` | 323 | 299 | 0.93× | 323 | 305 | 0.94× |
| `star` | 21 | 22 | 1.05× | 24 | 30 | 1.25× |
| `app` | 51 | 32 | 0.63× | 158 | 172 | 1.09× |
| **TOTAL** | **2,770** | **2,655** | **0.96×** | **4,921** | **4,200** | **0.85×** |

## Version-control latency

Wall time: 5m 16s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 18.78ms | 22.00ms | 85.4% | 1.1% | PASS |
| `status_dirty_many_tables` | 20.28ms | 24.00ms | 84.5% | 0.8% | PASS |
| `diff_regular_working_one_table` | 19.33ms | 23.00ms | 84.1% | 0.7% | PASS |
| `diff_regular_working_many_tables` | 19.91ms | 23.00ms | 86.6% | 0.8% | PASS |
| `diff_stat_working_many_tables` | 19.91ms | 23.00ms | 86.6% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 20.51ms | 24.00ms | 85.5% | 0.6% | PASS |
| `branch_list_many_branches` | 17.78ms | 21.00ms | 84.7% | 0.9% | PASS |
| `branch_create_delete` | 21.20ms | 28.00ms | 75.7% | 1.3% | PASS |
| `at_literal_deep_history` | 17.44ms | 21.00ms | 83.1% | 0.9% | PASS |
| `diff_literal_deep_history` | 17.52ms | 21.00ms | 83.4% | 1.1% | PASS |
| `history_literal_deep_history` | 18.47ms | 22.00ms | 83.9% | 0.8% | PASS |
| `checkout_branch_clean` | 19.17ms | 22.00ms | 87.1% | 1.1% | PASS |
| `merge_data_no_conflicts` | 20.85ms | 25.00ms | 83.4% | 1.0% | PASS |
| `merge_data_secondary_index` | 259.63ms | 300.00ms | 86.5% | 0.7% | PASS |
| `merge_schema_no_conflicts` | 18.56ms | 21.00ms | 88.4% | 1.5% | PASS |
| `merge_data_conflicts` | 22.50ms | 26.00ms | 86.6% | 0.9% | PASS |
| `merge_data_conflicts_with_resolve` | 24.17ms | 29.00ms | 83.3% | 1.2% | PASS |

Version-control ceiling result: **PASS**.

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

candidate: 1a26301.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 405.438 | 403.789–510.674 | 31.299 | 246.65 | 107967242 |
| push_initial | candidate | 549.717 | 546.838–701.924 | 191.461 | 181.91 | 107956976 |
| clone_initial | candidate | 622.825 | 605.137–671.484 | 192.177 | 160.56 | 108474990 |
| push_noop | candidate | 0.531 | 0.498–0.606 | 0.250 | — | 0 |
| fetch_noop | candidate | 0.101 | 0.098–0.125 | 0.103 | — | 0 |
| push_incremental | candidate | 51.636 | 50.429–65.300 | 34.732 | 19.37 | 7909775 |
| fetch_incremental | candidate | 59.052 | 57.145–61.925 | 41.221 | 16.93 | 7910084 |
| pull_fast_forward | candidate | 62.259 | 59.899–119.350 | 41.435 | 16.06 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.76 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.73 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.22 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.22 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.22 | 9.907 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 47.22 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.22 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 1a26301.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2662.490 | 2646.668–2680.439 | 381.938 | 375.59 | 1079662637 |
| push_initial | candidate | 3871.464 | 3833.975–3947.686 | 1724.607 | 258.30 | 1079566479 |
| clone_initial | candidate | 2660.792 | 2628.395–2690.027 | 1778.527 | 375.83 | 1102407281 |
| push_noop | candidate | 0.875 | 0.839–0.955 | 0.238 | — | 0 |
| fetch_noop | candidate | 0.108 | 0.096–0.126 | 0.108 | — | 0 |
| push_incremental | candidate | 192.022 | 189.329–195.430 | 187.038 | 5.21 | 15821583 |
| fetch_incremental | candidate | 349.365 | 336.751–352.253 | 339.193 | 2.86 | 15822093 |
| pull_fast_forward | candidate | 369.741 | 361.384–395.661 | 364.508 | 2.70 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.16 | 1102.131 | 1079.567 | 23052 | 16530 |
| clone_initial | candidate | 140.55 | 1102.163 | 1103.453 | 23109 | 16950 |
| push_noop | candidate | 49.73 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.73 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.62 | 31.051 | 15.822 | 4139 | 245 |
| fetch_incremental | candidate | 49.73 | 42.259 | 15.822 | 6031 | 245 |
| pull_fast_forward | candidate | 49.73 | 42.262 | 16.868 | 6047 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
