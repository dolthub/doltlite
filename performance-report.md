# DoltLite Performance Report

> Nightly result: **FAIL**
>
> Generated: 2027-01-01 10:58 UTC
>
> Commit: [`0959f5d4a361157e11c9e114c55d927d3abd6937`](https://github.com/dolthub/doltlite/commit/0959f5d4a361157e11c9e114c55d927d3abd6937)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/53119762622)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.41× | 1.3% | **PASS** |
| Writes | 0.62× | 1.3% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.37× | 1.4% | **PASS** |
| Writes | 0.59× | 2.1% | **PASS** |
| Autocommit writes | 1.48× | 5.4% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.40× | 0.41× | +3.2% (+0.01×) | **PASS** |
| In-memory Writes | 0.63× | 0.62× | -1.0% (-0.01×) | **PASS** |
| Worst workload (`oltp_range_select`) | 0.55× | 0.62× | +11.3% (+0.06×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.40× | 1.4% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.42× | 1.1% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.40× | 1.7% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.43× | 1.7% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.62× | 1.3% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.65× | 1.0% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.65× | 1.6% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.58× | 1.5% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.34× | 1.4% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.38× | 1.3% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.35× | 1.2% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.41× | 2.9% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.50× | 2.1% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.60× | 2.0% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.62× | 4.2% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.63× | 1.1% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.44× | 1.4% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.43× | 1.2% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.44× | 1.3% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.45× | 1.8% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.46× | 5.3% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.39× | 6.1% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.55× | 13.0% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.53× | 2.3% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 22.91ms | 7.24ms | 0.3× | 1.7% | PASS |
| mem_reads | `oltp_range_select` | 9.45ms | 6.27ms | 0.7× | 1.8% | PASS |
| mem_reads | `oltp_sum_range` | 8.95ms | 2.22ms | 0.2× | 2.3% | PASS |
| mem_reads | `oltp_order_range` | 2.41ms | 1.29ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.45ms | 2.06ms | 0.6× | 0.8% | PASS |
| mem_reads | `oltp_index_scan` | 3.63ms | 1.40ms | 0.4× | 2.4% | PASS |
| mem_reads | `select_random_points` | 11.80ms | 5.15ms | 0.4× | 1.9% | PASS |
| mem_reads | `select_random_ranges` | 4.26ms | 1.06ms | 0.2× | 2.3% | PASS |
| mem_reads | `covering_index_scan` | 7.84ms | 1.22ms | 0.2× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 29.56ms | 16.72ms | 0.6× | 0.6% | PASS |
| mem_reads | `index_join` | 5.60ms | 2.82ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join_scan` | 2.82ms | 1.81ms | 0.6× | 2.0% | PASS |
| mem_reads | `types_table_scan` | 1.04s | 142.70ms | 0.1× | 0.3% | PASS |
| mem_reads | `table_scan` | 1.15s | 162.32ms | 0.1× | 0.3% | PASS |
| mem_reads | `oltp_read_only` | 100.40ms | 49.92ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 179.34ms | 69.04ms | 0.4× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 15.30ms | 8.59ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 49.27ms | 36.69ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 33.60ms | 20.78ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 43.27ms | 28.36ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 21.00ms | 15.86ms | 0.8× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 25.16ms | 14.78ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_read_write` | 70.83ms | 44.41ms | 0.6× | 2.9% | PASS |
| file_reads | `oltp_point_select` | 87.93ms | 21.98ms | 0.2× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 17.55ms | 8.00ms | 0.5× | 3.3% | PASS |
| file_reads | `oltp_sum_range` | 17.07ms | 3.89ms | 0.2× | 3.1% | PASS |
| file_reads | `oltp_order_range` | 3.43ms | 1.56ms | 0.5× | 2.9% | PASS |
| file_reads | `oltp_distinct_range` | 4.44ms | 2.30ms | 0.5× | 2.1% | PASS |
| file_reads | `oltp_index_scan` | 10.45ms | 3.13ms | 0.3× | 1.4% | PASS |
| file_reads | `select_random_points` | 20.01ms | 7.20ms | 0.4× | 3.7% | PASS |
| file_reads | `select_random_ranges` | 11.24ms | 2.64ms | 0.2× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 14.66ms | 2.80ms | 0.2× | 0.9% | PASS |
| file_reads | `groupby_scan` | 30.51ms | 17.04ms | 0.6× | 0.9% | PASS |
| file_reads | `index_join` | 9.46ms | 3.84ms | 0.4× | 1.4% | PASS |
| file_reads | `index_join_scan` | 4.05ms | 2.06ms | 0.5× | 2.1% | PASS |
| file_reads | `types_table_scan` | 1.04s | 143.10ms | 0.1× | 0.3% | PASS |
| file_reads | `table_scan` | 1.15s | 162.50ms | 0.1× | 0.5% | PASS |
| file_reads | `oltp_read_only` | 198.99ms | 70.94ms | 0.4× | 1.0% | PASS |
| file_writes | `oltp_bulk_insert` | 194.84ms | 82.75ms | 0.4× | 1.0% | PASS |
| file_writes | `oltp_insert` | 22.02ms | 10.30ms | 0.5× | 1.9% | PASS |
| file_writes | `oltp_update_index` | 78.10ms | 45.61ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_update_non_index` | 59.20ms | 28.12ms | 0.5× | 2.6% | PASS |
| file_writes | `oltp_delete_insert` | 69.21ms | 36.46ms | 0.5× | 2.5% | PASS |
| file_writes | `oltp_write_only` | 44.79ms | 21.87ms | 0.5× | 1.9% | PASS |
| file_writes | `types_delete_insert` | 40.24ms | 20.34ms | 0.5× | 2.8% | PASS |
| file_writes | `oltp_read_write` | 96.52ms | 50.60ms | 0.5× | 2.1% | PASS |
| ac_reads | `oltp_point_select` | 46.10ms | 22.25ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_range_select` | 12.69ms | 7.89ms | 0.6× | 2.4% | PASS |
| ac_reads | `oltp_sum_range` | 11.90ms | 3.85ms | 0.3× | 1.5% | PASS |
| ac_reads | `oltp_order_range` | 2.87ms | 1.53ms | 0.5× | 2.5% | PASS |
| ac_reads | `oltp_distinct_range` | 3.92ms | 2.28ms | 0.6× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 6.17ms | 3.14ms | 0.5× | 1.4% | PASS |
| ac_reads | `select_random_points` | 15.31ms | 7.18ms | 0.5× | 1.4% | PASS |
| ac_reads | `select_random_ranges` | 6.83ms | 2.64ms | 0.4× | 1.6% | PASS |
| ac_reads | `covering_index_scan` | 10.23ms | 2.84ms | 0.3× | 1.0% | PASS |
| ac_reads | `groupby_scan` | 30.61ms | 17.13ms | 0.6× | 0.7% | PASS |
| ac_reads | `index_join` | 7.58ms | 3.96ms | 0.5× | 3.1% | PASS |
| ac_reads | `index_join_scan` | 3.72ms | 2.09ms | 0.6× | 2.5% | PASS |
| ac_reads | `types_table_scan` | 1.06s | 143.49ms | 0.1× | 0.7% | PASS |
| ac_reads | `table_scan` | 1.16s | 162.76ms | 0.1× | 0.8% | PASS |
| ac_reads | `oltp_read_only` | 137.00ms | 71.46ms | 0.5× | 1.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 20.43ms | 25.58ms | 1.3× | 5.5% | PASS |
| ac_writes | `oltp_insert_ac` | 23.14ms | 33.07ms | 1.4× | 5.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 24.83ms | 39.50ms | 1.6× | 5.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.91ms | 28.73ms | 1.4× | 6.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 23.18ms | 36.16ms | 1.6× | 5.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.04ms | 34.44ms | 1.5× | 5.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 20.15ms | 31.10ms | 1.5× | 5.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 27.70ms | 38.43ms | 1.4× | 4.5% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 32.45ms | 9.61ms | 0.3× | 1.1% | PASS |
| mem_reads | `oltp_range_select` | 14.47ms | 7.71ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_sum_range` | 14.25ms | 3.65ms | 0.3× | 1.1% | PASS |
| mem_reads | `oltp_order_range` | 3.04ms | 1.48ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.95ms | 2.20ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.68ms | 2.09ms | 0.6× | 1.1% | PASS |
| mem_reads | `select_random_points` | 21.33ms | 10.83ms | 0.5× | 1.1% | PASS |
| mem_reads | `select_random_ranges` | 5.82ms | 1.62ms | 0.3× | 1.0% | PASS |
| mem_reads | `covering_index_scan` | 6.79ms | 1.60ms | 0.2× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 33.25ms | 16.60ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 10.61ms | 4.31ms | 0.4× | 1.3% | PASS |
| mem_reads | `index_join_scan` | 3.27ms | 2.75ms | 0.8× | 0.8% | PASS |
| mem_reads | `types_table_scan` | 1.01s | 167.44ms | 0.2× | 0.4% | PASS |
| mem_reads | `table_scan` | 1.20s | 189.79ms | 0.2× | 1.4% | PASS |
| mem_reads | `oltp_read_only` | 126.09ms | 57.43ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 195.76ms | 80.40ms | 0.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 15.44ms | 10.74ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 58.92ms | 47.01ms | 0.8× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 43.04ms | 26.70ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 48.24ms | 32.22ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 24.46ms | 19.27ms | 0.8× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 34.68ms | 20.25ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_read_write` | 86.42ms | 55.35ms | 0.6× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 61.00ms | 15.50ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 17.80ms | 8.58ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 17.45ms | 4.41ms | 0.3× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 3.43ms | 1.59ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 4.38ms | 2.33ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 6.69ms | 2.82ms | 0.4× | 1.6% | PASS |
| file_reads | `select_random_points` | 25.37ms | 11.95ms | 0.5× | 1.3% | PASS |
| file_reads | `select_random_ranges` | 9.16ms | 2.27ms | 0.2× | 1.6% | PASS |
| file_reads | `covering_index_scan` | 9.87ms | 2.28ms | 0.2× | 0.7% | PASS |
| file_reads | `groupby_scan` | 34.39ms | 16.93ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 12.96ms | 4.94ms | 0.4× | 1.3% | PASS |
| file_reads | `index_join_scan` | 3.83ms | 2.92ms | 0.8× | 1.9% | PASS |
| file_reads | `types_table_scan` | 1.06s | 169.37ms | 0.2× | 1.5% | PASS |
| file_reads | `table_scan` | 1.29s | 191.80ms | 0.1× | 1.5% | PASS |
| file_reads | `oltp_read_only` | 170.20ms | 66.25ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 280.32ms | 161.61ms | 0.6× | 2.5% | PASS |
| file_writes | `oltp_insert` | 30.53ms | 27.62ms | 0.9× | 1.5% | PASS |
| file_writes | `oltp_update_index` | 191.97ms | 138.97ms | 0.7× | 4.7% | PASS |
| file_writes | `oltp_update_non_index` | 172.57ms | 94.47ms | 0.5× | 3.7% | PASS |
| file_writes | `oltp_delete_insert` | 182.71ms | 109.19ms | 0.6× | 1.5% | PASS |
| file_writes | `oltp_write_only` | 141.12ms | 69.36ms | 0.5× | 0.6% | PASS |
| file_writes | `types_delete_insert` | 151.63ms | 60.16ms | 0.4× | 5.6% | PASS |
| file_writes | `oltp_read_write` | 192.63ms | 109.40ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_point_select` | 42.19ms | 15.49ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 15.77ms | 8.53ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_sum_range` | 15.49ms | 4.42ms | 0.3× | 0.8% | PASS |
| ac_reads | `oltp_order_range` | 3.24ms | 1.61ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 4.15ms | 2.34ms | 0.6× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 4.96ms | 2.80ms | 0.6× | 1.3% | PASS |
| ac_reads | `select_random_points` | 23.43ms | 11.96ms | 0.5× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 7.34ms | 2.26ms | 0.3× | 1.8% | PASS |
| ac_reads | `covering_index_scan` | 7.93ms | 2.28ms | 0.3× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 33.84ms | 16.82ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 11.88ms | 4.90ms | 0.4× | 1.1% | PASS |
| ac_reads | `index_join_scan` | 3.64ms | 2.89ms | 0.8× | 1.4% | PASS |
| ac_reads | `types_table_scan` | 1.01s | 168.90ms | 0.2× | 0.6% | PASS |
| ac_reads | `table_scan` | 1.19s | 190.76ms | 0.2× | 1.2% | PASS |
| ac_reads | `oltp_read_only` | 138.49ms | 65.53ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 31.09ms | 33.44ms | 1.1× | 6.3% | PASS |
| ac_writes | `oltp_insert_ac` | 33.10ms | 40.42ms | 1.2× | 4.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 33.52ms | 61.61ms | 1.8× | 6.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 29.85ms | 38.90ms | 1.3× | 6.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 32.90ms | 48.94ms | 1.5× | 4.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 32.29ms | 47.38ms | 1.5× | 7.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 31.62ms | 44.14ms | 1.4× | 6.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 37.53ms | 48.95ms | 1.3× | 3.2% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 28.45ms | 8.67ms | 0.3× | 2.8% | PASS |
| mem_reads | `oltp_range_select` | 13.88ms | 6.79ms | 0.5× | 1.7% | PASS |
| mem_reads | `oltp_sum_range` | 12.45ms | 3.29ms | 0.3× | 2.3% | PASS |
| mem_reads | `oltp_order_range` | 2.79ms | 1.27ms | 0.5× | 1.8% | PASS |
| mem_reads | `oltp_distinct_range` | 3.58ms | 1.84ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 3.25ms | 1.82ms | 0.6× | 3.8% | PASS |
| mem_reads | `select_random_points` | 17.45ms | 8.75ms | 0.5× | 2.0% | PASS |
| mem_reads | `select_random_ranges` | 5.44ms | 1.49ms | 0.3× | 1.7% | PASS |
| mem_reads | `covering_index_scan` | 6.16ms | 1.41ms | 0.2× | 4.4% | PASS |
| mem_reads | `groupby_scan` | 29.34ms | 13.99ms | 0.5× | 0.9% | PASS |
| mem_reads | `index_join` | 8.82ms | 3.54ms | 0.4× | 2.8% | PASS |
| mem_reads | `index_join_scan` | 3.15ms | 2.57ms | 0.8× | 1.7% | PASS |
| mem_reads | `types_table_scan` | 879.10ms | 128.41ms | 0.1× | 0.9% | PASS |
| mem_reads | `table_scan` | 996.88ms | 150.21ms | 0.2× | 1.1% | PASS |
| mem_reads | `oltp_read_only` | 112.37ms | 46.80ms | 0.4× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 187.55ms | 76.25ms | 0.4× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 14.75ms | 10.80ms | 0.7× | 1.7% | PASS |
| mem_writes | `oltp_update_index` | 53.55ms | 42.58ms | 0.8× | 1.5% | PASS |
| mem_writes | `oltp_update_non_index` | 40.68ms | 24.27ms | 0.6× | 2.2% | PASS |
| mem_writes | `oltp_delete_insert` | 43.32ms | 30.52ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 23.43ms | 18.60ms | 0.8× | 1.6% | PASS |
| mem_writes | `types_delete_insert` | 30.99ms | 16.83ms | 0.5× | 2.1% | PASS |
| mem_writes | `oltp_read_write` | 77.46ms | 45.98ms | 0.6× | 2.1% | PASS |
| file_reads | `oltp_point_select` | 90.73ms | 22.84ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 20.66ms | 8.32ms | 0.4× | 1.4% | PASS |
| file_reads | `oltp_sum_range` | 19.29ms | 4.89ms | 0.3× | 1.6% | PASS |
| file_reads | `oltp_order_range` | 3.53ms | 1.46ms | 0.4× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 4.29ms | 2.04ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_index_scan` | 9.74ms | 3.54ms | 0.4× | 1.1% | PASS |
| file_reads | `select_random_points` | 24.34ms | 10.41ms | 0.4× | 2.1% | PASS |
| file_reads | `select_random_ranges` | 11.83ms | 3.01ms | 0.3× | 0.8% | PASS |
| file_reads | `covering_index_scan` | 12.68ms | 3.19ms | 0.3× | 1.0% | PASS |
| file_reads | `groupby_scan` | 29.95ms | 14.26ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 12.70ms | 4.84ms | 0.4× | 1.9% | PASS |
| file_reads | `index_join_scan` | 3.95ms | 2.75ms | 0.7× | 2.1% | PASS |
| file_reads | `types_table_scan` | 878.64ms | 129.48ms | 0.1× | 1.2% | PASS |
| file_reads | `table_scan` | 1.00s | 152.04ms | 0.2× | 2.0% | PASS |
| file_reads | `oltp_read_only` | 201.83ms | 68.14ms | 0.3× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 252.69ms | 138.80ms | 0.5× | 3.9% | PASS |
| file_writes | `oltp_insert` | 26.16ms | 27.62ms | 1.1× | 9.2% | PASS |
| file_writes | `oltp_update_index` | 152.41ms | 115.77ms | 0.8× | 2.6% | PASS |
| file_writes | `oltp_update_non_index` | 130.38ms | 77.12ms | 0.6× | 5.5% | PASS |
| file_writes | `oltp_delete_insert` | 159.33ms | 87.91ms | 0.6× | 1.8% | PASS |
| file_writes | `oltp_write_only` | 110.45ms | 59.07ms | 0.5× | 1.7% | PASS |
| file_writes | `types_delete_insert` | 120.92ms | 50.04ms | 0.4× | 7.3% | PASS |
| file_writes | `oltp_read_write` | 170.44ms | 88.96ms | 0.5× | 4.6% | PASS |
| ac_reads | `oltp_point_select` | 49.26ms | 22.87ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_range_select` | 16.59ms | 8.33ms | 0.5× | 2.1% | PASS |
| ac_reads | `oltp_sum_range` | 15.30ms | 4.89ms | 0.3× | 2.1% | PASS |
| ac_reads | `oltp_order_range` | 3.17ms | 1.46ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_distinct_range` | 3.92ms | 2.03ms | 0.5× | 0.7% | PASS |
| ac_reads | `oltp_index_scan` | 5.70ms | 3.54ms | 0.6× | 1.1% | PASS |
| ac_reads | `select_random_points` | 20.40ms | 10.44ms | 0.5× | 2.8% | PASS |
| ac_reads | `select_random_ranges` | 7.86ms | 3.02ms | 0.4× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 8.60ms | 3.17ms | 0.4× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 29.55ms | 14.28ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 10.75ms | 4.85ms | 0.5× | 2.3% | PASS |
| ac_reads | `index_join_scan` | 3.65ms | 2.76ms | 0.8× | 3.3% | PASS |
| ac_reads | `types_table_scan` | 876.11ms | 129.58ms | 0.1× | 1.2% | PASS |
| ac_reads | `table_scan` | 999.84ms | 152.50ms | 0.2× | 1.9% | PASS |
| ac_reads | `oltp_read_only` | 142.40ms | 68.01ms | 0.5× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 24.36ms | 26.34ms | 1.1× | 19.9% | PASS |
| ac_writes | `oltp_insert_ac` | 27.62ms | 42.20ms | 1.5× | 13.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 27.86ms | 57.91ms | 2.1× | 12.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.58ms | 31.28ms | 1.4× | 9.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 26.83ms | 41.84ms | 1.6× | 9.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 26.15ms | 41.13ms | 1.6× | 12.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 20.36ms | 33.73ms | 1.7× | 14.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 31.84ms | 45.51ms | 1.4× | 16.2% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 18.55ms | 5.56ms | 0.3× | 4.8% | PASS |
| mem_reads | `oltp_range_select` | 11.18ms | 8.71ms | 0.8× | 1.7% | PASS |
| mem_reads | `oltp_sum_range` | 10.76ms | 2.26ms | 0.2× | 4.7% | PASS |
| mem_reads | `oltp_order_range` | 2.16ms | 1.33ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 2.77ms | 1.82ms | 0.7× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.62ms | 1.15ms | 0.4× | 3.1% | PASS |
| mem_reads | `select_random_points` | 17.70ms | 6.35ms | 0.4× | 3.5% | PASS |
| mem_reads | `select_random_ranges` | 4.28ms | 815µs | 0.2× | 3.1% | PASS |
| mem_reads | `covering_index_scan` | 4.53ms | 827µs | 0.2× | 1.1% | PASS |
| mem_reads | `groupby_scan` | 22.64ms | 14.79ms | 0.7× | 0.9% | PASS |
| mem_reads | `index_join` | 4.97ms | 2.68ms | 0.5× | 1.8% | PASS |
| mem_reads | `index_join_scan` | 2.29ms | 1.57ms | 0.7× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 716.09ms | 123.29ms | 0.2× | 0.6% | PASS |
| mem_reads | `table_scan` | 841.67ms | 137.95ms | 0.2× | 1.1% | PASS |
| mem_reads | `oltp_read_only` | 88.37ms | 49.59ms | 0.6× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 139.98ms | 47.59ms | 0.3× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 11.34ms | 5.93ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 39.28ms | 25.87ms | 0.7× | 1.8% | PASS |
| mem_writes | `oltp_update_non_index` | 27.99ms | 14.69ms | 0.5× | 2.2% | PASS |
| mem_writes | `oltp_delete_insert` | 28.42ms | 17.73ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_write_only` | 14.90ms | 10.44ms | 0.7× | 1.5% | PASS |
| mem_writes | `types_delete_insert` | 18.43ms | 12.19ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_read_write` | 58.49ms | 37.50ms | 0.6× | 1.8% | PASS |
| file_reads | `oltp_point_select` | 38.70ms | 10.12ms | 0.3× | 2.7% | PASS |
| file_reads | `oltp_range_select` | 13.87ms | 9.37ms | 0.7× | 2.9% | PASS |
| file_reads | `oltp_sum_range` | 13.18ms | 2.95ms | 0.2× | 5.4% | PASS |
| file_reads | `oltp_order_range` | 2.52ms | 1.45ms | 0.6× | 3.3% | PASS |
| file_reads | `oltp_distinct_range` | 3.10ms | 1.91ms | 0.6× | 2.5% | PASS |
| file_reads | `oltp_index_scan` | 4.83ms | 1.77ms | 0.4× | 4.0% | PASS |
| file_reads | `select_random_points` | 20.66ms | 8.07ms | 0.4× | 3.3% | PASS |
| file_reads | `select_random_ranges` | 6.60ms | 1.33ms | 0.2× | 3.9% | PASS |
| file_reads | `covering_index_scan` | 6.53ms | 1.26ms | 0.2× | 3.5% | PASS |
| file_reads | `groupby_scan` | 22.90ms | 14.90ms | 0.7× | 0.7% | PASS |
| file_reads | `index_join` | 6.26ms | 3.00ms | 0.5× | 1.9% | PASS |
| file_reads | `index_join_scan` | 2.65ms | 1.77ms | 0.7× | 3.5% | PASS |
| file_reads | `types_table_scan` | 716.79ms | 123.65ms | 0.2× | 0.5% | PASS |
| file_reads | `table_scan` | 841.20ms | 139.06ms | 0.2× | 1.3% | PASS |
| file_reads | `oltp_read_only` | 117.17ms | 55.23ms | 0.5× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 193.76ms | 106.62ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_insert` | 27.36ms | 23.21ms | 0.8× | 2.7% | PASS |
| file_writes | `oltp_update_index` | 144.64ms | 91.62ms | 0.6× | 1.0% | PASS |
| file_writes | `oltp_update_non_index` | 121.73ms | 66.04ms | 0.5× | 1.0% | PASS |
| file_writes | `oltp_delete_insert` | 120.16ms | 73.71ms | 0.6× | 1.1% | PASS |
| file_writes | `oltp_write_only` | 88.62ms | 57.16ms | 0.6× | 1.2% | PASS |
| file_writes | `types_delete_insert` | 80.13ms | 47.00ms | 0.6× | 1.3% | PASS |
| file_writes | `oltp_read_write` | 132.27ms | 84.44ms | 0.6× | 0.7% | PASS |
| ac_reads | `oltp_point_select` | 26.46ms | 10.56ms | 0.4× | 1.3% | PASS |
| ac_reads | `oltp_range_select` | 14.12ms | 9.59ms | 0.7× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 13.76ms | 3.21ms | 0.2× | 2.4% | PASS |
| ac_reads | `oltp_order_range` | 2.55ms | 1.49ms | 0.6× | 2.2% | PASS |
| ac_reads | `oltp_distinct_range` | 3.18ms | 1.97ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_index_scan` | 3.64ms | 1.85ms | 0.5× | 4.3% | PASS |
| ac_reads | `select_random_points` | 19.28ms | 7.86ms | 0.4× | 4.0% | PASS |
| ac_reads | `select_random_ranges` | 5.12ms | 1.26ms | 0.2× | 3.0% | PASS |
| ac_reads | `covering_index_scan` | 5.19ms | 1.26ms | 0.2× | 2.2% | PASS |
| ac_reads | `groupby_scan` | 22.80ms | 15.01ms | 0.7× | 0.9% | PASS |
| ac_reads | `index_join` | 5.64ms | 3.05ms | 0.5× | 1.8% | PASS |
| ac_reads | `index_join_scan` | 2.50ms | 1.85ms | 0.7× | 3.7% | PASS |
| ac_reads | `types_table_scan` | 716.66ms | 124.33ms | 0.2× | 0.5% | PASS |
| ac_reads | `table_scan` | 837.52ms | 139.49ms | 0.2× | 1.5% | PASS |
| ac_reads | `oltp_read_only` | 100.85ms | 55.65ms | 0.6× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 35.08ms | 39.39ms | 1.1× | 3.2% | PASS |
| ac_writes | `oltp_insert_ac` | 35.94ms | 56.23ms | 1.6× | 2.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 37.21ms | 67.86ms | 1.8× | 2.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 33.90ms | 49.45ms | 1.5× | 2.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 35.85ms | 61.20ms | 1.7× | 2.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 35.65ms | 56.80ms | 1.6× | 2.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 33.90ms | 49.93ms | 1.5× | 4.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 40.10ms | 59.56ms | 1.5× | 2.2% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 3m 8s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 2,175 | 2,241 | 1.03× | 3,171 | 2,871 | 0.91× |
| `orm` | 89 | 83 | 0.93× | 250 | 128 | 0.51× |
| `cte` | 96 | 84 | 0.88× | 85 | 81 | 0.95× |
| `json` | 427 | 368 | 0.86× | 1,469 | 997 | 0.68× |
| `fp` | 41 | 41 | 1.00× | 41 | 45 | 1.10× |
| `parsenumber` | 17 | 2 | 0.12× | 17 | 2 | 0.12× |
| `orindex` | 388 | 365 | 0.94× | 388 | 370 | 0.95× |
| `star` | 25 | 27 | 1.08× | 29 | 35 | 1.21× |
| `app` | 64 | 39 | 0.61× | 193 | 209 | 1.08× |
| **TOTAL** | **3,322** | **3,250** | **0.98×** | **5,643** | **4,738** | **0.84×** |

## Version-control latency

Wall time: 16m 18s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 21.87ms | 22.00ms | 99.4% | 2.9% | PASS |
| `status_dirty_many_tables` | 23.29ms | 24.00ms | 97.1% | 1.7% | PASS |
| `diff_regular_working_one_table` | 21.90ms | 23.00ms | 95.2% | 1.6% | PASS |
| `diff_regular_working_many_tables` | 22.98ms | 23.00ms | 99.9% | 1.5% | PASS |
| `diff_stat_working_many_tables` | 22.06ms | 23.00ms | 95.9% | 2.0% | PASS |
| `diff_schema_working_many_tables` | 23.34ms | 24.00ms | 97.3% | 1.8% | PASS |
| `branch_list_many_branches` | 19.57ms | 21.00ms | 93.2% | 1.3% | PASS |
| `branch_create_delete` | 23.29ms | 28.00ms | 83.2% | 1.6% | PASS |
| `at_literal_deep_history` | 19.36ms | 21.00ms | 92.2% | 1.6% | PASS |
| `diff_literal_deep_history` | 19.82ms | 21.00ms | 94.4% | 1.6% | PASS |
| `history_literal_deep_history` | 20.54ms | 22.00ms | 93.4% | 1.9% | PASS |
| `checkout_branch_clean` | 20.58ms | 22.00ms | 93.5% | 1.9% | PASS |
| `merge_data_no_conflicts` | 22.93ms | 25.00ms | 91.7% | 2.5% | PASS |
| `merge_data_secondary_index` | 292.80ms | 300.00ms | 97.6% | 3.1% | PASS |
| `merge_schema_no_conflicts` | 21.01ms | 21.00ms | 100.0% | 1.9% | FAIL |
| `merge_data_conflicts` | 26.41ms | 26.00ms | 101.6% | 2.3% | FAIL |
| `merge_data_conflicts_with_resolve` | 28.28ms | 29.00ms | 97.5% | 2.9% | PASS |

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

candidate: 0959f5d.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 542.045 | 484.390–544.551 | 38.598 | 184.49 | 107967242 |
| push_initial | candidate | 598.372 | 595.754–736.257 | 232.152 | 167.12 | 107956976 |
| clone_initial | candidate | 594.347 | 586.293–595.577 | 228.746 | 168.25 | 108474990 |
| push_noop | candidate | 0.627 | 0.547–0.681 | 0.299 | — | 0 |
| fetch_noop | candidate | 0.110 | 0.100–0.134 | 0.112 | — | 0 |
| push_incremental | candidate | 71.130 | 66.204–81.301 | 41.193 | 14.06 | 7909775 |
| fetch_incremental | candidate | 65.469 | 63.609–80.296 | 47.985 | 15.27 | 7910084 |
| pull_fast_forward | candidate | 69.865 | 67.662–73.211 | 48.993 | 14.31 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.79 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.71 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.18 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.18 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.18 | 9.907 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 47.18 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.18 | 18.657 | 8.956 | 824 | 140 |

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
| copy_fsync | candidate | 5457.687 | 5267.978–5911.289 | 302.152 | 183.23 | 1079662637 |
| push_initial | candidate | 5272.298 | 5264.451–5274.257 | 1489.025 | 189.67 | 1079566479 |
| clone_initial | candidate | 5970.384 | 5417.060–6722.039 | 1511.899 | 167.49 | 1102407281 |
| push_noop | candidate | 0.556 | 0.516–0.609 | 0.256 | — | 0 |
| fetch_noop | candidate | 0.093 | 0.090–0.136 | 0.095 | — | 0 |
| push_incremental | candidate | 213.377 | 207.490–226.927 | 136.017 | 4.69 | 15821583 |
| fetch_incremental | candidate | 340.521 | 331.757–341.616 | 260.170 | 2.94 | 15822093 |
| pull_fast_forward | candidate | 346.935 | 344.456–674.095 | 265.476 | 2.88 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.02 | 1102.944 | 1079.567 | 23251 | 16530 |
| clone_initial | candidate | 143.39 | 1102.976 | 1103.453 | 23308 | 16950 |
| push_noop | candidate | 49.98 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.98 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.39 | 31.652 | 15.822 | 4287 | 245 |
| fetch_incremental | candidate | 49.98 | 42.880 | 15.822 | 6184 | 245 |
| pull_fast_forward | candidate | 49.98 | 42.883 | 16.868 | 6200 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
