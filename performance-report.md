# DoltLite Performance Report

> Nightly result: **FAIL**
>
> Generated: 2026-12-31 11:04 UTC
>
> Commit: [`0959f5d4a361157e11c9e114c55d927d3abd6937`](https://github.com/dolthub/doltlite/commit/0959f5d4a361157e11c9e114c55d927d3abd6937)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/52940226647)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.39× | 1.7% | **PASS** |
| Writes | 0.61× | 1.4% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.35× | 1.1% | **PASS** |
| Writes | 0.59× | 8.9% | **PASS** |
| Autocommit writes | 1.80× | 34.6% | **FAIL** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.40× | 0.39× | -1.7% (-0.01×) | **PASS** |
| In-memory Writes | 0.63× | 0.61× | -2.5% (-0.02×) | **PASS** |
| Worst workload (`table_scan`) | 0.14× | 0.16× | +9.7% (+0.01×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.40× | 1.9% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.38× | 1.8% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.40× | 1.5% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.39× | 1.9% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.60× | 1.9% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.64× | 1.5% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.65× | 1.0% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.57× | 1.1% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.35× | 1.2% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.34× | 1.0% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.35× | 1.0% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.36× | 1.2% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.58× | 9.7% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.59× | 20.3% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.64× | 2.5% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.56× | 8.1% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.46× | 0.9% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.43× | 1.3% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.45× | 0.8% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.44× | 1.2% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.83× | 46.8% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.41× | 53.5% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 2.06× | 7.1% | **FAIL** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.90× | 21.4% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 19.24ms | 6.32ms | 0.3× | 2.6% | PASS |
| mem_reads | `oltp_range_select` | 8.70ms | 5.19ms | 0.6× | 2.6% | PASS |
| mem_reads | `oltp_sum_range` | 7.74ms | 2.20ms | 0.3× | 2.9% | PASS |
| mem_reads | `oltp_order_range` | 2.12ms | 1.07ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 2.96ms | 1.65ms | 0.6× | 1.2% | PASS |
| mem_reads | `oltp_index_scan` | 3.09ms | 1.32ms | 0.4× | 3.1% | PASS |
| mem_reads | `select_random_points` | 10.45ms | 5.05ms | 0.5× | 3.7% | PASS |
| mem_reads | `select_random_ranges` | 3.68ms | 965µs | 0.3× | 2.5% | PASS |
| mem_reads | `covering_index_scan` | 6.03ms | 977µs | 0.2× | 1.9% | PASS |
| mem_reads | `groupby_scan` | 25.57ms | 12.76ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 4.52ms | 2.38ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join_scan` | 2.63ms | 1.65ms | 0.6× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 842.34ms | 119.37ms | 0.1× | 0.5% | PASS |
| mem_reads | `table_scan` | 953.20ms | 134.50ms | 0.1× | 0.5% | PASS |
| mem_reads | `oltp_read_only` | 81.14ms | 39.12ms | 0.5× | 1.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 140.89ms | 49.55ms | 0.4× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 12.23ms | 6.26ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 40.98ms | 30.44ms | 0.7× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 28.97ms | 17.54ms | 0.6× | 2.4% | PASS |
| mem_writes | `oltp_delete_insert` | 36.47ms | 23.17ms | 0.6× | 1.8% | PASS |
| mem_writes | `oltp_write_only` | 18.17ms | 13.06ms | 0.7× | 2.4% | PASS |
| mem_writes | `types_delete_insert` | 20.20ms | 11.33ms | 0.6× | 2.1% | PASS |
| mem_writes | `oltp_read_write` | 52.39ms | 33.88ms | 0.6× | 2.2% | PASS |
| file_reads | `oltp_point_select` | 80.11ms | 20.48ms | 0.3× | 0.6% | PASS |
| file_reads | `oltp_range_select` | 15.22ms | 6.76ms | 0.4× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 14.11ms | 3.79ms | 0.3× | 1.2% | PASS |
| file_reads | `oltp_order_range` | 2.90ms | 1.30ms | 0.4× | 1.8% | PASS |
| file_reads | `oltp_distinct_range` | 3.66ms | 1.85ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 9.50ms | 3.04ms | 0.3× | 1.4% | PASS |
| file_reads | `select_random_points` | 16.84ms | 6.82ms | 0.4× | 2.0% | PASS |
| file_reads | `select_random_ranges` | 10.01ms | 2.51ms | 0.3× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 12.47ms | 2.67ms | 0.2× | 1.3% | PASS |
| file_reads | `groupby_scan` | 26.33ms | 13.01ms | 0.5× | 0.5% | PASS |
| file_reads | `index_join` | 8.09ms | 3.48ms | 0.4× | 1.5% | PASS |
| file_reads | `index_join_scan` | 3.41ms | 1.90ms | 0.6× | 1.8% | PASS |
| file_reads | `types_table_scan` | 843.27ms | 119.96ms | 0.1× | 0.4% | PASS |
| file_reads | `table_scan` | 959.07ms | 134.73ms | 0.1× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 168.34ms | 59.91ms | 0.4× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 192.25ms | 103.16ms | 0.5× | 8.6% | PASS |
| file_writes | `oltp_insert` | 27.52ms | 18.57ms | 0.7× | 16.5% | PASS |
| file_writes | `oltp_update_index` | 140.18ms | 84.10ms | 0.6× | 4.9% | PASS |
| file_writes | `oltp_update_non_index` | 115.54ms | 60.57ms | 0.5× | 5.9% | PASS |
| file_writes | `oltp_delete_insert` | 121.12ms | 70.41ms | 0.6× | 10.4% | PASS |
| file_writes | `oltp_write_only` | 97.89ms | 52.07ms | 0.5× | 10.1% | PASS |
| file_writes | `types_delete_insert` | 77.94ms | 41.98ms | 0.5× | 9.2% | PASS |
| file_writes | `oltp_read_write` | 137.86ms | 73.04ms | 0.5× | 14.0% | PASS |
| ac_reads | `oltp_point_select` | 39.21ms | 20.47ms | 0.5× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 11.21ms | 6.79ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 10.11ms | 3.81ms | 0.4× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 2.54ms | 1.30ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 3.31ms | 1.85ms | 0.6× | 0.7% | PASS |
| ac_reads | `oltp_index_scan` | 5.50ms | 3.04ms | 0.6× | 0.8% | PASS |
| ac_reads | `select_random_points` | 13.05ms | 6.80ms | 0.5× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 5.92ms | 2.52ms | 0.4× | 0.8% | PASS |
| ac_reads | `covering_index_scan` | 8.45ms | 2.64ms | 0.3× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 25.85ms | 13.03ms | 0.5× | 0.6% | PASS |
| ac_reads | `index_join` | 6.09ms | 3.49ms | 0.6× | 0.9% | PASS |
| ac_reads | `index_join_scan` | 3.01ms | 1.88ms | 0.6× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 839.94ms | 119.83ms | 0.1× | 0.4% | PASS |
| ac_reads | `table_scan` | 954.62ms | 134.43ms | 0.1× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 110.02ms | 60.02ms | 0.5× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 28.75ms | 50.85ms | 1.8× | 58.2% | PASS |
| ac_writes | `oltp_insert_ac` | 37.08ms | 73.09ms | 2.0× | 59.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 44.52ms | 102.02ms | 2.3× | 43.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 32.03ms | 45.03ms | 1.4× | 50.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 28.22ms | 61.82ms | 2.2× | 39.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 27.58ms | 49.30ms | 1.8× | 41.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 33.02ms | 50.26ms | 1.5× | 50.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 46.32ms | 88.19ms | 1.9× | 34.2% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 30.62ms | 8.85ms | 0.3× | 1.7% | PASS |
| mem_reads | `oltp_range_select` | 15.14ms | 6.98ms | 0.5× | 2.5% | PASS |
| mem_reads | `oltp_sum_range` | 12.79ms | 3.41ms | 0.3× | 2.2% | PASS |
| mem_reads | `oltp_order_range` | 2.87ms | 1.27ms | 0.4× | 1.9% | PASS |
| mem_reads | `oltp_distinct_range` | 3.59ms | 1.80ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_index_scan` | 3.20ms | 1.53ms | 0.5× | 1.1% | PASS |
| mem_reads | `select_random_points` | 17.32ms | 8.29ms | 0.5× | 1.5% | PASS |
| mem_reads | `select_random_ranges` | 5.36ms | 1.36ms | 0.3× | 1.5% | PASS |
| mem_reads | `covering_index_scan` | 6.19ms | 1.20ms | 0.2× | 2.1% | PASS |
| mem_reads | `groupby_scan` | 29.50ms | 14.17ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 8.84ms | 3.15ms | 0.4× | 1.7% | PASS |
| mem_reads | `index_join_scan` | 3.20ms | 2.45ms | 0.8× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 1.13s | 178.59ms | 0.2× | 10.2% | PASS |
| mem_reads | `table_scan` | 1.28s | 251.81ms | 0.2× | 3.8% | PASS |
| mem_reads | `oltp_read_only` | 113.95ms | 47.15ms | 0.4× | 2.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 188.01ms | 77.16ms | 0.4× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 14.45ms | 10.86ms | 0.8× | 1.8% | PASS |
| mem_writes | `oltp_update_index` | 53.81ms | 42.63ms | 0.8× | 1.0% | PASS |
| mem_writes | `oltp_update_non_index` | 41.81ms | 25.99ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 46.67ms | 31.41ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 23.48ms | 18.79ms | 0.8× | 1.6% | PASS |
| mem_writes | `types_delete_insert` | 32.90ms | 17.19ms | 0.5× | 2.0% | PASS |
| mem_writes | `oltp_read_write` | 80.92ms | 47.29ms | 0.6× | 1.6% | PASS |
| file_reads | `oltp_point_select` | 91.77ms | 22.79ms | 0.2× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 21.38ms | 8.46ms | 0.4× | 1.2% | PASS |
| file_reads | `oltp_sum_range` | 19.35ms | 4.93ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_order_range` | 3.61ms | 1.47ms | 0.4× | 0.8% | PASS |
| file_reads | `oltp_distinct_range` | 4.39ms | 2.04ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 9.72ms | 3.40ms | 0.3× | 0.9% | PASS |
| file_reads | `select_random_points` | 25.02ms | 10.27ms | 0.4× | 1.1% | PASS |
| file_reads | `select_random_ranges` | 12.09ms | 2.99ms | 0.2× | 0.7% | PASS |
| file_reads | `covering_index_scan` | 12.66ms | 3.07ms | 0.2× | 0.8% | PASS |
| file_reads | `groupby_scan` | 30.53ms | 14.52ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 13.12ms | 4.57ms | 0.3× | 1.2% | PASS |
| file_reads | `index_join_scan` | 3.98ms | 2.57ms | 0.6× | 1.6% | PASS |
| file_reads | `types_table_scan` | 957.79ms | 136.54ms | 0.1× | 2.1% | PASS |
| file_reads | `table_scan` | 1.05s | 156.45ms | 0.1× | 2.9% | PASS |
| file_reads | `oltp_read_only` | 206.58ms | 69.15ms | 0.3× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 300.90ms | 170.91ms | 0.6× | 23.5% | PASS |
| file_writes | `oltp_insert` | 37.98ms | 39.38ms | 1.0× | 49.1% | PASS |
| file_writes | `oltp_update_index` | 197.55ms | 121.18ms | 0.6× | 21.0% | PASS |
| file_writes | `oltp_update_non_index` | 154.37ms | 83.53ms | 0.5× | 19.6% | PASS |
| file_writes | `oltp_delete_insert` | 183.42ms | 94.61ms | 0.5× | 5.9% | PASS |
| file_writes | `oltp_write_only` | 131.43ms | 72.31ms | 0.6× | 10.7% | PASS |
| file_writes | `types_delete_insert` | 167.77ms | 60.97ms | 0.4× | 26.2% | PASS |
| file_writes | `oltp_read_write` | 201.68ms | 107.25ms | 0.5× | 19.4% | PASS |
| ac_reads | `oltp_point_select` | 53.18ms | 23.33ms | 0.4× | 1.9% | PASS |
| ac_reads | `oltp_range_select` | 17.41ms | 8.49ms | 0.5× | 2.2% | PASS |
| ac_reads | `oltp_sum_range` | 15.34ms | 4.90ms | 0.3× | 1.3% | PASS |
| ac_reads | `oltp_order_range` | 3.28ms | 1.48ms | 0.4× | 0.9% | PASS |
| ac_reads | `oltp_distinct_range` | 4.02ms | 2.05ms | 0.5× | 0.6% | PASS |
| ac_reads | `oltp_index_scan` | 5.76ms | 3.43ms | 0.6× | 0.7% | PASS |
| ac_reads | `select_random_points` | 20.97ms | 10.31ms | 0.5× | 1.0% | PASS |
| ac_reads | `select_random_ranges` | 8.04ms | 3.00ms | 0.4× | 0.9% | PASS |
| ac_reads | `covering_index_scan` | 8.52ms | 3.07ms | 0.4× | 0.5% | PASS |
| ac_reads | `groupby_scan` | 29.80ms | 14.42ms | 0.5× | 0.6% | PASS |
| ac_reads | `index_join` | 11.20ms | 4.57ms | 0.4× | 1.4% | PASS |
| ac_reads | `index_join_scan` | 3.66ms | 2.61ms | 0.7× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 1.00s | 143.24ms | 0.1× | 4.6% | PASS |
| ac_reads | `table_scan` | 1.03s | 158.46ms | 0.2× | 3.6% | PASS |
| ac_reads | `oltp_read_only` | 142.94ms | 68.25ms | 0.5× | 1.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 123.38ms | 96.81ms | 0.8× | 72.9% | PASS |
| ac_writes | `oltp_insert_ac` | 38.00ms | 55.25ms | 1.5× | 72.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 32.55ms | 74.90ms | 2.3× | 45.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 34.61ms | 38.91ms | 1.1× | 49.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 34.91ms | 59.01ms | 1.7× | 32.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 70.31ms | 55.32ms | 0.8× | 57.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 45.95ms | 65.13ms | 1.4× | 66.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 40.13ms | 49.02ms | 1.2× | 35.0% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 27.30ms | 8.12ms | 0.3× | 1.4% | PASS |
| mem_reads | `oltp_range_select` | 13.24ms | 6.56ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_sum_range` | 11.90ms | 3.06ms | 0.3× | 1.6% | PASS |
| mem_reads | `oltp_order_range` | 2.73ms | 1.22ms | 0.4× | 1.5% | PASS |
| mem_reads | `oltp_distinct_range` | 3.53ms | 1.79ms | 0.5× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.20ms | 1.59ms | 0.5× | 3.4% | PASS |
| mem_reads | `select_random_points` | 16.89ms | 8.62ms | 0.5× | 2.3% | PASS |
| mem_reads | `select_random_ranges` | 5.59ms | 1.53ms | 0.3× | 1.5% | PASS |
| mem_reads | `covering_index_scan` | 6.18ms | 1.66ms | 0.3× | 2.1% | PASS |
| mem_reads | `groupby_scan` | 29.72ms | 14.10ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 8.94ms | 3.89ms | 0.4× | 4.1% | PASS |
| mem_reads | `index_join_scan` | 3.05ms | 2.53ms | 0.8× | 1.6% | PASS |
| mem_reads | `types_table_scan` | 1.00s | 136.36ms | 0.1× | 1.1% | PASS |
| mem_reads | `table_scan` | 1.10s | 165.47ms | 0.2× | 6.0% | PASS |
| mem_reads | `oltp_read_only` | 120.01ms | 48.91ms | 0.4× | 1.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 187.82ms | 76.44ms | 0.4× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 14.87ms | 11.21ms | 0.8× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 56.53ms | 44.27ms | 0.8× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 41.25ms | 25.27ms | 0.6× | 2.7% | PASS |
| mem_writes | `oltp_delete_insert` | 42.70ms | 30.06ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 22.95ms | 18.34ms | 0.8× | 1.1% | PASS |
| mem_writes | `types_delete_insert` | 30.09ms | 16.33ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_read_write` | 81.72ms | 47.67ms | 0.6× | 3.0% | PASS |
| file_reads | `oltp_point_select` | 93.17ms | 23.23ms | 0.2× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 21.17ms | 8.39ms | 0.4× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 19.67ms | 4.97ms | 0.3× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 3.54ms | 1.46ms | 0.4× | 0.7% | PASS |
| file_reads | `oltp_distinct_range` | 4.33ms | 2.03ms | 0.5× | 0.7% | PASS |
| file_reads | `oltp_index_scan` | 9.72ms | 3.52ms | 0.4× | 0.7% | PASS |
| file_reads | `select_random_points` | 24.61ms | 10.58ms | 0.4× | 1.3% | PASS |
| file_reads | `select_random_ranges` | 11.88ms | 3.01ms | 0.3× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 12.74ms | 3.19ms | 0.3× | 0.6% | PASS |
| file_reads | `groupby_scan` | 30.43ms | 14.32ms | 0.5× | 0.5% | PASS |
| file_reads | `index_join` | 12.89ms | 4.91ms | 0.4× | 1.7% | PASS |
| file_reads | `index_join_scan` | 3.87ms | 2.70ms | 0.7× | 1.2% | PASS |
| file_reads | `types_table_scan` | 861.98ms | 128.35ms | 0.1× | 1.4% | PASS |
| file_reads | `table_scan` | 959.13ms | 145.11ms | 0.2× | 0.6% | PASS |
| file_reads | `oltp_read_only` | 195.46ms | 66.87ms | 0.3× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 258.85ms | 145.72ms | 0.6× | 3.8% | PASS |
| file_writes | `oltp_insert` | 29.01ms | 31.64ms | 1.1× | 2.6% | PASS |
| file_writes | `oltp_update_index` | 164.41ms | 117.69ms | 0.7× | 1.5% | PASS |
| file_writes | `oltp_update_non_index` | 142.42ms | 80.66ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_delete_insert` | 168.02ms | 95.73ms | 0.6× | 1.1% | PASS |
| file_writes | `oltp_write_only` | 120.39ms | 71.27ms | 0.6× | 2.0% | PASS |
| file_writes | `types_delete_insert` | 125.80ms | 57.89ms | 0.5× | 7.1% | PASS |
| file_writes | `oltp_read_write` | 178.63ms | 97.98ms | 0.5× | 14.4% | PASS |
| ac_reads | `oltp_point_select` | 48.91ms | 22.85ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 16.55ms | 8.32ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_sum_range` | 14.90ms | 4.81ms | 0.3× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 3.14ms | 1.45ms | 0.5× | 0.8% | PASS |
| ac_reads | `oltp_distinct_range` | 3.89ms | 2.03ms | 0.5× | 0.8% | PASS |
| ac_reads | `oltp_index_scan` | 5.64ms | 3.53ms | 0.6× | 0.7% | PASS |
| ac_reads | `select_random_points` | 19.79ms | 10.45ms | 0.5× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 7.70ms | 3.01ms | 0.4× | 0.6% | PASS |
| ac_reads | `covering_index_scan` | 8.56ms | 3.17ms | 0.4× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 29.41ms | 14.22ms | 0.5× | 0.6% | PASS |
| ac_reads | `index_join` | 10.45ms | 4.79ms | 0.5× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 3.52ms | 2.69ms | 0.8× | 1.3% | PASS |
| ac_reads | `types_table_scan` | 855.50ms | 127.80ms | 0.1× | 0.3% | PASS |
| ac_reads | `table_scan` | 957.30ms | 145.31ms | 0.2× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 137.01ms | 66.83ms | 0.5× | 0.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 17.35ms | 21.48ms | 1.2× | 4.1% | PASS |
| ac_writes | `oltp_insert_ac` | 19.57ms | 43.19ms | 2.2× | 7.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 20.22ms | 56.08ms | 2.8× | 5.1% | FAIL |
| ac_writes | `oltp_update_non_index_ac` | 17.41ms | 34.16ms | 2.0× | 16.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 19.98ms | 45.89ms | 2.3× | 7.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 19.31ms | 43.38ms | 2.2× | 6.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 18.01ms | 33.09ms | 1.8× | 6.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 25.08ms | 48.22ms | 1.9× | 11.8% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 27.50ms | 8.14ms | 0.3× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 16.93ms | 10.32ms | 0.6× | 1.8% | PASS |
| mem_reads | `oltp_sum_range` | 15.10ms | 2.92ms | 0.2× | 1.6% | PASS |
| mem_reads | `oltp_order_range` | 3.06ms | 1.62ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_distinct_range` | 3.86ms | 2.19ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.86ms | 1.71ms | 0.4× | 3.0% | PASS |
| mem_reads | `select_random_points` | 23.41ms | 8.54ms | 0.4× | 2.5% | PASS |
| mem_reads | `select_random_ranges` | 6.13ms | 1.21ms | 0.2× | 1.6% | PASS |
| mem_reads | `covering_index_scan` | 6.06ms | 1.13ms | 0.2× | 2.9% | PASS |
| mem_reads | `groupby_scan` | 31.66ms | 17.61ms | 0.6× | 0.7% | PASS |
| mem_reads | `index_join` | 6.43ms | 3.28ms | 0.5× | 2.4% | PASS |
| mem_reads | `index_join_scan` | 3.41ms | 2.22ms | 0.6× | 2.8% | PASS |
| mem_reads | `types_table_scan` | 922.59ms | 128.96ms | 0.1× | 2.2% | PASS |
| mem_reads | `table_scan` | 1.09s | 147.90ms | 0.1× | 7.7% | PASS |
| mem_reads | `oltp_read_only` | 117.12ms | 56.90ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 193.05ms | 65.50ms | 0.3× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 15.15ms | 8.13ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 52.81ms | 35.35ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 41.01ms | 20.87ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_delete_insert` | 40.02ms | 25.68ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 22.09ms | 15.14ms | 0.7× | 1.1% | PASS |
| mem_writes | `types_delete_insert` | 26.30ms | 15.12ms | 0.6× | 2.2% | PASS |
| mem_writes | `oltp_read_write` | 78.85ms | 46.64ms | 0.6× | 1.8% | PASS |
| file_reads | `oltp_point_select` | 87.79ms | 22.30ms | 0.3× | 0.5% | PASS |
| file_reads | `oltp_range_select` | 23.08ms | 11.79ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_sum_range` | 21.14ms | 4.49ms | 0.2× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 3.63ms | 1.80ms | 0.5× | 1.8% | PASS |
| file_reads | `oltp_distinct_range` | 4.45ms | 2.39ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_index_scan` | 10.12ms | 3.34ms | 0.3× | 1.4% | PASS |
| file_reads | `select_random_points` | 28.75ms | 10.11ms | 0.4× | 1.0% | PASS |
| file_reads | `select_random_ranges` | 12.43ms | 2.74ms | 0.2× | 0.7% | PASS |
| file_reads | `covering_index_scan` | 12.63ms | 2.85ms | 0.2× | 0.9% | PASS |
| file_reads | `groupby_scan` | 31.92ms | 17.88ms | 0.6× | 0.6% | PASS |
| file_reads | `index_join` | 9.94ms | 4.40ms | 0.4× | 1.2% | PASS |
| file_reads | `index_join_scan` | 4.03ms | 2.43ms | 0.6× | 1.8% | PASS |
| file_reads | `types_table_scan` | 905.89ms | 129.77ms | 0.1× | 1.7% | PASS |
| file_reads | `table_scan` | 1.16s | 150.41ms | 0.1× | 4.3% | PASS |
| file_reads | `oltp_read_only` | 215.71ms | 80.67ms | 0.4× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 246.51ms | 125.25ms | 0.5× | 10.7% | PASS |
| file_writes | `oltp_insert` | 34.55ms | 21.88ms | 0.6× | 7.6% | PASS |
| file_writes | `oltp_update_index` | 166.33ms | 97.79ms | 0.6× | 3.9% | PASS |
| file_writes | `oltp_update_non_index` | 138.99ms | 67.77ms | 0.5× | 8.6% | PASS |
| file_writes | `oltp_delete_insert` | 135.07ms | 77.71ms | 0.6× | 3.2% | PASS |
| file_writes | `oltp_write_only` | 98.81ms | 57.03ms | 0.6× | 4.9% | PASS |
| file_writes | `types_delete_insert` | 88.51ms | 51.96ms | 0.6× | 9.4% | PASS |
| file_writes | `oltp_read_write` | 166.48ms | 92.94ms | 0.6× | 16.1% | PASS |
| ac_reads | `oltp_point_select` | 48.47ms | 23.07ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_range_select` | 19.69ms | 11.96ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_sum_range` | 17.68ms | 4.67ms | 0.3× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 3.43ms | 1.82ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_distinct_range` | 4.21ms | 2.40ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 6.23ms | 3.36ms | 0.5× | 0.8% | PASS |
| ac_reads | `select_random_points` | 24.62ms | 10.11ms | 0.4× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 8.39ms | 2.74ms | 0.3× | 0.7% | PASS |
| ac_reads | `covering_index_scan` | 8.60ms | 2.84ms | 0.3× | 0.9% | PASS |
| ac_reads | `groupby_scan` | 31.61ms | 17.87ms | 0.6× | 0.7% | PASS |
| ac_reads | `index_join` | 7.90ms | 4.40ms | 0.6× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 3.69ms | 2.41ms | 0.7× | 1.9% | PASS |
| ac_reads | `types_table_scan` | 909.32ms | 129.51ms | 0.1× | 3.2% | PASS |
| ac_reads | `table_scan` | 997.39ms | 146.82ms | 0.1× | 1.4% | PASS |
| ac_reads | `oltp_read_only` | 148.36ms | 78.28ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 24.97ms | 28.35ms | 1.1× | 37.0% | PASS |
| ac_writes | `oltp_insert_ac` | 26.91ms | 59.65ms | 2.2× | 46.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 24.01ms | 58.61ms | 2.4× | 26.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 18.62ms | 35.55ms | 1.9× | 19.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 19.49ms | 45.97ms | 2.4× | 22.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 20.95ms | 44.26ms | 2.1× | 20.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 18.64ms | 35.47ms | 1.9× | 14.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 27.17ms | 45.07ms | 1.7× | 17.0% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 9s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,446 | 1,503 | 1.04× | 2,221 | 1,968 | 0.89× |
| `orm` | 59 | 52 | 0.88× | 206 | 89 | 0.43× |
| `cte` | 53 | 48 | 0.91× | 46 | 46 | 1.00× |
| `json` | 281 | 211 | 0.75× | 1,255 | 943 | 0.75× |
| `fp` | 26 | 26 | 1.00× | 25 | 27 | 1.08× |
| `parsenumber` | 11 | 1 | 0.09× | 11 | 1 | 0.09× |
| `orindex` | 197 | 195 | 0.99× | 195 | 192 | 0.98× |
| `star` | 15 | 17 | 1.13× | 19 | 25 | 1.32× |
| `app` | 34 | 20 | 0.59× | 97 | 111 | 1.14× |
| **TOTAL** | **2,122** | **2,073** | **0.98×** | **4,075** | **3,402** | **0.83×** |

## Version-control latency

Wall time: 5m 2s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 16.20ms | 22.00ms | 73.6% | 1.7% | PASS |
| `status_dirty_many_tables` | 17.36ms | 24.00ms | 72.4% | 1.7% | PASS |
| `diff_regular_working_one_table` | 16.64ms | 23.00ms | 72.3% | 1.2% | PASS |
| `diff_regular_working_many_tables` | 16.89ms | 23.00ms | 73.4% | 1.9% | PASS |
| `diff_stat_working_many_tables` | 17.17ms | 23.00ms | 74.6% | 1.7% | PASS |
| `diff_schema_working_many_tables` | 17.59ms | 24.00ms | 73.3% | 2.3% | PASS |
| `branch_list_many_branches` | 15.19ms | 21.00ms | 72.3% | 2.9% | PASS |
| `branch_create_delete` | 19.40ms | 28.00ms | 69.3% | 5.8% | PASS |
| `at_literal_deep_history` | 15.03ms | 21.00ms | 71.6% | 2.8% | PASS |
| `diff_literal_deep_history` | 14.85ms | 21.00ms | 70.7% | 2.3% | PASS |
| `history_literal_deep_history` | 15.80ms | 22.00ms | 71.8% | 2.5% | PASS |
| `checkout_branch_clean` | 16.77ms | 22.00ms | 76.2% | 1.9% | PASS |
| `merge_data_no_conflicts` | 18.48ms | 25.00ms | 73.9% | 2.6% | PASS |
| `merge_data_secondary_index` | 226.80ms | 300.00ms | 75.6% | 1.8% | PASS |
| `merge_schema_no_conflicts` | 15.92ms | 21.00ms | 75.8% | 4.3% | PASS |
| `merge_data_conflicts` | 20.27ms | 26.00ms | 77.9% | 2.6% | PASS |
| `merge_data_conflicts_with_resolve` | 22.06ms | 29.00ms | 76.1% | 2.5% | PASS |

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

candidate: 0959f5d.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 436.362 | 404.618–545.141 | 31.797 | 229.17 | 107967242 |
| push_initial | candidate | 515.389 | 508.217–519.280 | 157.935 | 194.03 | 107956976 |
| clone_initial | candidate | 684.806 | 662.662–698.823 | 162.706 | 146.03 | 108474990 |
| push_noop | candidate | 0.526 | 0.499–0.906 | 0.244 | — | 0 |
| fetch_noop | candidate | 0.098 | 0.092–0.111 | 0.100 | — | 0 |
| push_incremental | candidate | 46.830 | 42.851–56.661 | 28.474 | 21.35 | 7909775 |
| fetch_incremental | candidate | 51.935 | 46.338–53.250 | 33.088 | 19.25 | 7910084 |
| pull_fast_forward | candidate | 53.794 | 51.197–56.197 | 34.499 | 18.59 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.75 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.75 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.26 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.26 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.26 | 9.909 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 47.26 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.26 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 0959f5d.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2652.880 | 2652.793–2653.898 | 394.283 | 376.95 | 1079662637 |
| push_initial | candidate | 3965.441 | 3956.775–4037.007 | 1904.462 | 252.18 | 1079566479 |
| clone_initial | candidate | 2650.120 | 2640.409–2673.217 | 1859.384 | 377.34 | 1102407281 |
| push_noop | candidate | 0.799 | 0.606–0.809 | 0.318 | — | 0 |
| fetch_noop | candidate | 0.110 | 0.110–0.120 | 0.112 | — | 0 |
| push_incremental | candidate | 162.847 | 162.660–165.364 | 158.188 | 6.14 | 15821583 |
| fetch_incremental | candidate | 307.853 | 303.434–318.694 | 301.717 | 3.25 | 15822093 |
| pull_fast_forward | candidate | 325.123 | 290.771–334.605 | 314.614 | 3.08 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.96 | 1102.883 | 1079.567 | 23236 | 16530 |
| clone_initial | candidate | 144.11 | 1102.915 | 1103.453 | 23293 | 16950 |
| push_noop | candidate | 50.09 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 50.09 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.63 | 31.369 | 15.822 | 4217 | 245 |
| fetch_incremental | candidate | 50.09 | 42.577 | 15.822 | 6109 | 245 |
| pull_fast_forward | candidate | 50.09 | 42.580 | 16.868 | 6125 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
