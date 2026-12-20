# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-20 11:04 UTC
>
> Commit: [`bee69f380e4a0616f847436287366c07c4a5bef4`](https://github.com/dolthub/doltlite/commit/bee69f380e4a0616f847436287366c07c4a5bef4)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/50607980894)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.39× | 2.1% | **PASS** |
| Writes | 0.62× | 1.5% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.35× | 1.3% | **PASS** |
| Writes | 0.56× | 3.1% | **PASS** |
| Autocommit writes | 1.65× | 4.7% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.42× | 0.39× | -6.5% (-0.03×) | **PASS** |
| In-memory Writes | 0.63× | 0.62× | -2.1% (-0.01×) | **PASS** |
| Worst workload (`oltp_point_select`) | 0.32× | 0.32× | +0.9% (+0.00×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.42× | 2.8% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.39× | 2.0% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.38× | 1.7% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.39× | 2.4% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.60× | 1.6% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.64× | 1.2% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.65× | 1.7% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.57× | 1.5% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.38× | 2.5% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.35× | 1.4% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.34× | 1.4% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.35× | 1.2% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.58× | 2.4% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.58× | 3.0% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.51× | 2.6% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.56× | 13.1% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.45× | 1.7% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.43× | 1.2% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.41× | 1.8% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.44× | 1.1% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.55× | 1.6% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.90× | 3.8% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.41× | 5.0% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.75× | 56.6% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 15.67ms | 6.02ms | 0.4× | 4.5% | PASS |
| mem_reads | `oltp_range_select` | 7.92ms | 4.47ms | 0.6× | 3.3% | PASS |
| mem_reads | `oltp_sum_range` | 7.09ms | 2.14ms | 0.3× | 5.3% | PASS |
| mem_reads | `oltp_order_range` | 1.96ms | 933µs | 0.5× | 2.8% | PASS |
| mem_reads | `oltp_distinct_range` | 2.55ms | 1.38ms | 0.5× | 2.5% | PASS |
| mem_reads | `oltp_index_scan` | 2.46ms | 1.06ms | 0.4× | 2.3% | PASS |
| mem_reads | `select_random_points` | 9.57ms | 4.20ms | 0.4× | 5.2% | PASS |
| mem_reads | `select_random_ranges` | 2.98ms | 778µs | 0.3× | 3.0% | PASS |
| mem_reads | `covering_index_scan` | 4.87ms | 902µs | 0.2× | 4.8% | PASS |
| mem_reads | `groupby_scan` | 21.01ms | 10.18ms | 0.5× | 1.5% | PASS |
| mem_reads | `index_join` | 4.20ms | 2.44ms | 0.6× | 4.2% | PASS |
| mem_reads | `index_join_scan` | 2.29ms | 1.64ms | 0.7× | 2.7% | PASS |
| mem_reads | `types_table_scan` | 756.43ms | 126.95ms | 0.2× | 0.5% | PASS |
| mem_reads | `table_scan` | 854.07ms | 141.35ms | 0.2× | 0.5% | PASS |
| mem_reads | `oltp_read_only` | 68.63ms | 34.82ms | 0.5× | 0.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 107.21ms | 39.68ms | 0.4× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 9.57ms | 4.97ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 32.66ms | 23.07ms | 0.7× | 1.9% | PASS |
| mem_writes | `oltp_update_non_index` | 21.48ms | 13.07ms | 0.6× | 2.7% | PASS |
| mem_writes | `oltp_delete_insert` | 30.83ms | 18.38ms | 0.6× | 1.8% | PASS |
| mem_writes | `oltp_write_only` | 15.11ms | 10.56ms | 0.7× | 1.4% | PASS |
| mem_writes | `types_delete_insert` | 16.12ms | 10.24ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 41.75ms | 28.70ms | 0.7× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 35.44ms | 9.78ms | 0.3× | 2.3% | PASS |
| file_reads | `oltp_range_select` | 9.94ms | 4.97ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 9.08ms | 2.63ms | 0.3× | 3.0% | PASS |
| file_reads | `oltp_order_range` | 2.18ms | 1.03ms | 0.5× | 3.8% | PASS |
| file_reads | `oltp_distinct_range` | 2.82ms | 1.46ms | 0.5× | 2.0% | PASS |
| file_reads | `oltp_index_scan` | 4.80ms | 1.70ms | 0.4× | 5.6% | PASS |
| file_reads | `select_random_points` | 12.15ms | 5.46ms | 0.4× | 7.6% | PASS |
| file_reads | `select_random_ranges` | 5.00ms | 1.20ms | 0.2× | 5.2% | PASS |
| file_reads | `covering_index_scan` | 6.97ms | 1.28ms | 0.2× | 3.2% | PASS |
| file_reads | `groupby_scan` | 21.57ms | 10.31ms | 0.5× | 1.1% | PASS |
| file_reads | `index_join` | 5.21ms | 2.55ms | 0.5× | 2.5% | PASS |
| file_reads | `index_join_scan` | 2.44ms | 1.61ms | 0.7× | 5.8% | PASS |
| file_reads | `types_table_scan` | 759.63ms | 127.38ms | 0.2× | 0.3% | PASS |
| file_reads | `table_scan` | 850.78ms | 142.12ms | 0.2× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 97.47ms | 40.93ms | 0.4× | 0.5% | PASS |
| file_writes | `oltp_bulk_insert` | 116.23ms | 49.49ms | 0.4× | 1.5% | PASS |
| file_writes | `oltp_insert` | 12.84ms | 6.52ms | 0.5× | 2.0% | PASS |
| file_writes | `oltp_update_index` | 45.92ms | 31.19ms | 0.7× | 2.5% | PASS |
| file_writes | `oltp_update_non_index` | 33.10ms | 20.04ms | 0.6× | 4.6% | PASS |
| file_writes | `oltp_delete_insert` | 40.83ms | 25.23ms | 0.6× | 2.9% | PASS |
| file_writes | `oltp_write_only` | 25.43ms | 15.28ms | 0.6× | 3.5% | PASS |
| file_writes | `types_delete_insert` | 23.37ms | 14.18ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_read_write` | 53.34ms | 34.34ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_point_select` | 22.36ms | 10.05ms | 0.4× | 1.4% | PASS |
| ac_reads | `oltp_range_select` | 8.91ms | 5.04ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 8.13ms | 2.85ms | 0.4× | 1.7% | PASS |
| ac_reads | `oltp_order_range` | 2.13ms | 1.06ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 2.81ms | 1.53ms | 0.5× | 2.1% | PASS |
| ac_reads | `oltp_index_scan` | 3.58ms | 1.88ms | 0.5× | 3.3% | PASS |
| ac_reads | `select_random_points` | 11.37ms | 6.09ms | 0.5× | 2.3% | PASS |
| ac_reads | `select_random_ranges` | 3.89ms | 1.35ms | 0.3× | 2.7% | PASS |
| ac_reads | `covering_index_scan` | 5.67ms | 1.38ms | 0.2× | 2.0% | PASS |
| ac_reads | `groupby_scan` | 21.22ms | 10.51ms | 0.5× | 1.0% | PASS |
| ac_reads | `index_join` | 4.83ms | 2.94ms | 0.6× | 2.2% | PASS |
| ac_reads | `index_join_scan` | 2.58ms | 1.88ms | 0.7× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 762.38ms | 127.89ms | 0.2× | 0.3% | PASS |
| ac_reads | `table_scan` | 871.37ms | 143.21ms | 0.2× | 1.0% | PASS |
| ac_reads | `oltp_read_only` | 83.01ms | 41.95ms | 0.5× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.34ms | 10.40ms | 1.2× | 1.1% | PASS |
| ac_writes | `oltp_insert_ac` | 9.63ms | 14.40ms | 1.5× | 2.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.39ms | 18.35ms | 1.8× | 2.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.54ms | 12.54ms | 1.5× | 1.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.31ms | 15.63ms | 1.7× | 1.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.46ms | 15.68ms | 1.7× | 1.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.35ms | 13.28ms | 1.6× | 1.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 11.98ms | 18.05ms | 1.5× | 1.6% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 30.67ms | 9.94ms | 0.3× | 2.3% | PASS |
| mem_reads | `oltp_range_select` | 14.85ms | 7.20ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_sum_range` | 13.72ms | 3.91ms | 0.3× | 2.8% | PASS |
| mem_reads | `oltp_order_range` | 3.03ms | 1.35ms | 0.4× | 2.0% | PASS |
| mem_reads | `oltp_distinct_range` | 3.98ms | 1.96ms | 0.5× | 1.5% | PASS |
| mem_reads | `oltp_index_scan` | 3.53ms | 1.86ms | 0.5× | 3.3% | PASS |
| mem_reads | `select_random_points` | 17.82ms | 8.66ms | 0.5× | 2.0% | PASS |
| mem_reads | `select_random_ranges` | 5.72ms | 1.50ms | 0.3× | 2.1% | PASS |
| mem_reads | `covering_index_scan` | 6.46ms | 1.30ms | 0.2× | 2.1% | PASS |
| mem_reads | `groupby_scan` | 31.31ms | 14.24ms | 0.5× | 1.9% | PASS |
| mem_reads | `index_join` | 9.45ms | 3.32ms | 0.4× | 2.1% | PASS |
| mem_reads | `index_join_scan` | 3.35ms | 2.57ms | 0.8× | 1.6% | PASS |
| mem_reads | `types_table_scan` | 904.75ms | 135.69ms | 0.1× | 0.8% | PASS |
| mem_reads | `table_scan` | 1.01s | 156.58ms | 0.2× | 0.9% | PASS |
| mem_reads | `oltp_read_only` | 115.71ms | 48.50ms | 0.4× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 200.86ms | 84.76ms | 0.4× | 1.2% | PASS |
| mem_writes | `oltp_insert` | 15.15ms | 10.92ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 56.32ms | 44.72ms | 0.8× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 42.34ms | 26.55ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 47.01ms | 31.50ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 24.83ms | 19.14ms | 0.8× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 33.92ms | 17.37ms | 0.5× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 80.72ms | 48.92ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 97.22ms | 24.76ms | 0.3× | 1.1% | PASS |
| file_reads | `oltp_range_select` | 22.55ms | 9.06ms | 0.4× | 1.4% | PASS |
| file_reads | `oltp_sum_range` | 20.28ms | 5.37ms | 0.3× | 1.5% | PASS |
| file_reads | `oltp_order_range` | 3.81ms | 1.57ms | 0.4× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 4.66ms | 2.16ms | 0.5× | 2.4% | PASS |
| file_reads | `oltp_index_scan` | 10.39ms | 3.75ms | 0.4× | 1.3% | PASS |
| file_reads | `select_random_points` | 25.96ms | 10.90ms | 0.4× | 1.8% | PASS |
| file_reads | `select_random_ranges` | 12.47ms | 3.13ms | 0.3× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 13.22ms | 3.30ms | 0.2× | 1.5% | PASS |
| file_reads | `groupby_scan` | 31.97ms | 14.49ms | 0.5× | 1.2% | PASS |
| file_reads | `index_join` | 13.53ms | 4.83ms | 0.4× | 1.7% | PASS |
| file_reads | `index_join_scan` | 4.11ms | 2.73ms | 0.7× | 1.6% | PASS |
| file_reads | `types_table_scan` | 937.36ms | 140.47ms | 0.1× | 1.4% | PASS |
| file_reads | `table_scan` | 1.05s | 159.48ms | 0.2× | 0.9% | PASS |
| file_reads | `oltp_read_only` | 209.10ms | 70.71ms | 0.3× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 286.53ms | 159.72ms | 0.6× | 2.9% | PASS |
| file_writes | `oltp_insert` | 35.75ms | 30.92ms | 0.9× | 3.7% | PASS |
| file_writes | `oltp_update_index` | 183.55ms | 125.37ms | 0.7× | 2.3% | PASS |
| file_writes | `oltp_update_non_index` | 157.33ms | 84.43ms | 0.5× | 2.2% | PASS |
| file_writes | `oltp_delete_insert` | 193.92ms | 97.44ms | 0.5× | 3.9% | PASS |
| file_writes | `oltp_write_only` | 129.02ms | 73.06ms | 0.6× | 3.1% | PASS |
| file_writes | `types_delete_insert` | 154.12ms | 60.94ms | 0.4× | 4.6% | PASS |
| file_writes | `oltp_read_write` | 187.74ms | 101.31ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_point_select` | 52.72ms | 24.45ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_range_select` | 17.90ms | 9.04ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 16.16ms | 5.37ms | 0.3× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 3.46ms | 1.59ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 4.31ms | 2.20ms | 0.5× | 1.8% | PASS |
| ac_reads | `oltp_index_scan` | 6.38ms | 3.88ms | 0.6× | 1.2% | PASS |
| ac_reads | `select_random_points` | 23.55ms | 11.77ms | 0.5× | 1.0% | PASS |
| ac_reads | `select_random_ranges` | 8.98ms | 3.42ms | 0.4× | 1.4% | PASS |
| ac_reads | `covering_index_scan` | 9.56ms | 3.49ms | 0.4× | 1.3% | PASS |
| ac_reads | `groupby_scan` | 33.47ms | 15.23ms | 0.5× | 1.4% | PASS |
| ac_reads | `index_join` | 12.43ms | 5.17ms | 0.4× | 1.4% | PASS |
| ac_reads | `index_join_scan` | 4.05ms | 2.92ms | 0.7× | 2.0% | PASS |
| ac_reads | `types_table_scan` | 1.00s | 150.28ms | 0.2× | 1.0% | PASS |
| ac_reads | `table_scan` | 1.12s | 171.65ms | 0.2× | 0.7% | PASS |
| ac_reads | `oltp_read_only` | 150.70ms | 72.72ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 18.47ms | 22.49ms | 1.2× | 3.1% | PASS |
| ac_writes | `oltp_insert_ac` | 20.55ms | 33.80ms | 1.6× | 5.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 21.16ms | 55.58ms | 2.6× | 4.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 17.29ms | 31.70ms | 1.8× | 4.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 20.39ms | 44.25ms | 2.2× | 3.1% | PASS |
| ac_writes | `oltp_write_only_ac` | 19.85ms | 43.09ms | 2.2× | 4.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 18.50ms | 33.12ms | 1.8× | 3.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 26.33ms | 47.50ms | 1.8× | 2.9% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 37.95ms | 10.66ms | 0.3× | 2.7% | PASS |
| mem_reads | `oltp_range_select` | 16.81ms | 8.06ms | 0.5× | 1.7% | PASS |
| mem_reads | `oltp_sum_range` | 15.19ms | 3.43ms | 0.2× | 1.5% | PASS |
| mem_reads | `oltp_order_range` | 3.21ms | 1.51ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 4.26ms | 2.26ms | 0.5× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 4.02ms | 2.03ms | 0.5× | 3.0% | PASS |
| mem_reads | `select_random_points` | 22.63ms | 10.43ms | 0.5× | 2.1% | PASS |
| mem_reads | `select_random_ranges` | 6.72ms | 1.76ms | 0.3× | 1.4% | PASS |
| mem_reads | `covering_index_scan` | 7.98ms | 1.76ms | 0.2× | 4.1% | PASS |
| mem_reads | `groupby_scan` | 34.28ms | 17.05ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 10.55ms | 4.24ms | 0.4× | 2.3% | PASS |
| mem_reads | `index_join_scan` | 3.84ms | 2.69ms | 0.7× | 2.2% | PASS |
| mem_reads | `types_table_scan` | 1.10s | 156.21ms | 0.1× | 1.2% | PASS |
| mem_reads | `table_scan` | 1.22s | 177.38ms | 0.1× | 1.2% | PASS |
| mem_reads | `oltp_read_only` | 137.33ms | 58.81ms | 0.4× | 1.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 243.82ms | 105.05ms | 0.4× | 1.6% | PASS |
| mem_writes | `oltp_insert` | 18.70ms | 13.78ms | 0.7× | 1.8% | PASS |
| mem_writes | `oltp_update_index` | 64.46ms | 50.44ms | 0.8× | 1.6% | PASS |
| mem_writes | `oltp_update_non_index` | 48.63ms | 29.26ms | 0.6× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 54.78ms | 37.59ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 28.70ms | 23.18ms | 0.8× | 1.5% | PASS |
| mem_writes | `types_delete_insert` | 39.79ms | 21.49ms | 0.5× | 1.9% | PASS |
| mem_writes | `oltp_read_write` | 100.64ms | 59.27ms | 0.6× | 3.2% | PASS |
| file_reads | `oltp_point_select` | 101.33ms | 24.66ms | 0.2× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 23.30ms | 9.55ms | 0.4× | 2.0% | PASS |
| file_reads | `oltp_sum_range` | 22.10ms | 4.92ms | 0.2× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 4.08ms | 1.70ms | 0.4× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 5.21ms | 2.45ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 10.63ms | 3.67ms | 0.3× | 1.1% | PASS |
| file_reads | `select_random_points` | 30.59ms | 12.11ms | 0.4× | 2.6% | PASS |
| file_reads | `select_random_ranges` | 13.65ms | 3.24ms | 0.2× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 14.81ms | 3.37ms | 0.2× | 1.3% | PASS |
| file_reads | `groupby_scan` | 35.35ms | 17.20ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 14.80ms | 5.39ms | 0.4× | 2.7% | PASS |
| file_reads | `index_join_scan` | 4.89ms | 2.88ms | 0.6× | 2.2% | PASS |
| file_reads | `types_table_scan` | 1.13s | 159.01ms | 0.1× | 1.7% | PASS |
| file_reads | `table_scan` | 1.22s | 178.36ms | 0.1× | 1.4% | PASS |
| file_reads | `oltp_read_only` | 236.76ms | 79.50ms | 0.3× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 265.86ms | 121.41ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_insert` | 25.84ms | 15.77ms | 0.6× | 3.3% | PASS |
| file_writes | `oltp_update_index` | 98.31ms | 60.65ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_update_non_index` | 82.36ms | 36.69ms | 0.4× | 5.6% | PASS |
| file_writes | `oltp_delete_insert` | 89.04ms | 46.64ms | 0.5× | 2.4% | PASS |
| file_writes | `oltp_write_only` | 59.13ms | 30.50ms | 0.5× | 3.2% | PASS |
| file_writes | `types_delete_insert` | 66.74ms | 29.18ms | 0.4× | 2.7% | PASS |
| file_writes | `oltp_read_write` | 140.59ms | 68.40ms | 0.5× | 2.2% | PASS |
| ac_reads | `oltp_point_select` | 58.59ms | 24.73ms | 0.4× | 1.0% | PASS |
| ac_reads | `oltp_range_select` | 19.20ms | 9.56ms | 0.5× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 17.70ms | 4.96ms | 0.3× | 2.0% | PASS |
| ac_reads | `oltp_order_range` | 3.71ms | 1.71ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 4.73ms | 2.46ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_index_scan` | 6.55ms | 3.70ms | 0.6× | 1.9% | PASS |
| ac_reads | `select_random_points` | 25.82ms | 12.17ms | 0.5× | 2.5% | PASS |
| ac_reads | `select_random_ranges` | 9.27ms | 3.24ms | 0.3× | 1.8% | PASS |
| ac_reads | `covering_index_scan` | 10.86ms | 3.40ms | 0.3× | 1.5% | PASS |
| ac_reads | `groupby_scan` | 34.97ms | 17.28ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 12.98ms | 5.44ms | 0.4× | 2.6% | PASS |
| ac_reads | `index_join_scan` | 4.46ms | 2.90ms | 0.6× | 3.0% | PASS |
| ac_reads | `types_table_scan` | 1.11s | 157.89ms | 0.1× | 2.2% | PASS |
| ac_reads | `table_scan` | 1.22s | 177.43ms | 0.1× | 1.7% | PASS |
| ac_reads | `oltp_read_only` | 174.31ms | 79.78ms | 0.5× | 1.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 22.14ms | 24.74ms | 1.1× | 7.1% | PASS |
| ac_writes | `oltp_insert_ac` | 24.48ms | 35.22ms | 1.4× | 4.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.27ms | 41.33ms | 1.6× | 4.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.90ms | 28.86ms | 1.4× | 5.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 23.99ms | 36.73ms | 1.5× | 4.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.30ms | 36.86ms | 1.5× | 5.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.66ms | 31.41ms | 1.4× | 4.6% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.17ms | 40.30ms | 1.3× | 5.2% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 28.05ms | 8.68ms | 0.3× | 2.2% | PASS |
| mem_reads | `oltp_range_select` | 17.54ms | 9.89ms | 0.6× | 1.7% | PASS |
| mem_reads | `oltp_sum_range` | 14.86ms | 3.08ms | 0.2× | 1.9% | PASS |
| mem_reads | `oltp_order_range` | 3.06ms | 1.57ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.85ms | 2.11ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.88ms | 1.76ms | 0.5× | 2.5% | PASS |
| mem_reads | `select_random_points` | 22.95ms | 8.34ms | 0.4× | 2.8% | PASS |
| mem_reads | `select_random_ranges` | 6.11ms | 1.21ms | 0.2× | 2.5% | PASS |
| mem_reads | `covering_index_scan` | 6.04ms | 1.16ms | 0.2× | 4.1% | PASS |
| mem_reads | `groupby_scan` | 30.83ms | 16.55ms | 0.5× | 0.9% | PASS |
| mem_reads | `index_join` | 6.37ms | 3.27ms | 0.5× | 3.1% | PASS |
| mem_reads | `index_join_scan` | 3.40ms | 2.20ms | 0.6× | 3.0% | PASS |
| mem_reads | `types_table_scan` | 889.04ms | 129.88ms | 0.1× | 2.4% | PASS |
| mem_reads | `table_scan` | 1.06s | 148.34ms | 0.1× | 3.7% | PASS |
| mem_reads | `oltp_read_only` | 130.72ms | 59.22ms | 0.5× | 1.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 195.38ms | 67.46ms | 0.3× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 15.38ms | 8.64ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 56.36ms | 37.40ms | 0.7× | 1.5% | PASS |
| mem_writes | `oltp_update_non_index` | 43.65ms | 22.65ms | 0.5× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 41.57ms | 26.77ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 23.05ms | 16.21ms | 0.7× | 1.5% | PASS |
| mem_writes | `types_delete_insert` | 27.50ms | 15.56ms | 0.6× | 2.1% | PASS |
| mem_writes | `oltp_read_write` | 79.07ms | 46.77ms | 0.6× | 2.5% | PASS |
| file_reads | `oltp_point_select` | 88.43ms | 22.63ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 22.82ms | 11.28ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_sum_range` | 21.33ms | 4.59ms | 0.2× | 2.0% | PASS |
| file_reads | `oltp_order_range` | 3.75ms | 1.77ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_distinct_range` | 4.54ms | 2.31ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 10.26ms | 3.37ms | 0.3× | 1.0% | PASS |
| file_reads | `select_random_points` | 28.51ms | 9.88ms | 0.3× | 1.2% | PASS |
| file_reads | `select_random_ranges` | 12.43ms | 2.79ms | 0.2× | 0.8% | PASS |
| file_reads | `covering_index_scan` | 12.71ms | 2.90ms | 0.2× | 0.8% | PASS |
| file_reads | `groupby_scan` | 31.41ms | 16.64ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 9.92ms | 4.39ms | 0.4× | 1.3% | PASS |
| file_reads | `index_join_scan` | 4.00ms | 2.40ms | 0.6× | 1.5% | PASS |
| file_reads | `types_table_scan` | 865.17ms | 130.11ms | 0.2× | 0.8% | PASS |
| file_reads | `table_scan` | 993.12ms | 146.50ms | 0.1× | 1.2% | PASS |
| file_reads | `oltp_read_only` | 210.71ms | 77.18ms | 0.4× | 1.2% | PASS |
| file_writes | `oltp_bulk_insert` | 249.42ms | 125.24ms | 0.5× | 6.5% | PASS |
| file_writes | `oltp_insert` | 35.57ms | 22.65ms | 0.6× | 33.5% | PASS |
| file_writes | `oltp_update_index` | 167.32ms | 99.63ms | 0.6× | 16.7% | PASS |
| file_writes | `oltp_update_non_index` | 140.49ms | 69.59ms | 0.5× | 13.3% | PASS |
| file_writes | `oltp_delete_insert` | 141.63ms | 77.86ms | 0.5× | 10.4% | PASS |
| file_writes | `oltp_write_only` | 106.81ms | 59.45ms | 0.6× | 18.0% | PASS |
| file_writes | `types_delete_insert` | 88.40ms | 49.03ms | 0.6× | 9.4% | PASS |
| file_writes | `oltp_read_write` | 166.50ms | 89.79ms | 0.5× | 12.8% | PASS |
| ac_reads | `oltp_point_select` | 47.73ms | 22.97ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 19.22ms | 11.44ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 17.26ms | 4.67ms | 0.3× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 3.40ms | 1.77ms | 0.5× | 0.7% | PASS |
| ac_reads | `oltp_distinct_range` | 4.17ms | 2.32ms | 0.6× | 0.8% | PASS |
| ac_reads | `oltp_index_scan` | 6.33ms | 3.41ms | 0.5× | 1.0% | PASS |
| ac_reads | `select_random_points` | 25.77ms | 10.45ms | 0.4× | 1.6% | PASS |
| ac_reads | `select_random_ranges` | 8.52ms | 2.82ms | 0.3× | 0.8% | PASS |
| ac_reads | `covering_index_scan` | 8.68ms | 2.94ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 31.35ms | 16.71ms | 0.5× | 0.4% | PASS |
| ac_reads | `index_join` | 8.02ms | 4.53ms | 0.6× | 1.8% | PASS |
| ac_reads | `index_join_scan` | 3.72ms | 2.45ms | 0.7× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 997.24ms | 133.81ms | 0.1× | 1.6% | PASS |
| ac_reads | `table_scan` | 1.24s | 157.02ms | 0.1× | 2.7% | PASS |
| ac_reads | `oltp_read_only` | 157.15ms | 79.15ms | 0.5× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 31.59ms | 30.20ms | 1.0× | 39.1% | PASS |
| ac_writes | `oltp_insert_ac` | 56.66ms | 82.31ms | 1.5× | 69.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 42.20ms | 87.99ms | 2.1× | 60.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 34.62ms | 50.63ms | 1.5× | 60.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 32.46ms | 110.13ms | 3.4× (paired 2.0×) | 52.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 37.47ms | 61.46ms | 1.6× | 62.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 20.27ms | 41.37ms | 2.0× | 45.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 38.80ms | 53.35ms | 1.4× | 43.5% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 50s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,835 | 1,840 | 1.00× | 2,831 | 2,612 | 0.92× |
| `orm` | 77 | 71 | 0.92× | 232 | 114 | 0.49× |
| `cte` | 79 | 68 | 0.86× | 69 | 67 | 0.97× |
| `json` | 368 | 306 | 0.83× | 1,416 | 1,085 | 0.77× |
| `fp` | 34 | 34 | 1.00× | 33 | 44 | 1.33× |
| `parsenumber` | 14 | 2 | 0.14× | 14 | 2 | 0.14× |
| `orindex` | 319 | 304 | 0.95× | 321 | 311 | 0.97× |
| `star` | 21 | 22 | 1.05× | 25 | 35 | 1.40× |
| `app` | 53 | 32 | 0.60× | 159 | 173 | 1.09× |
| **TOTAL** | **2,800** | **2,679** | **0.96×** | **5,100** | **4,443** | **0.87×** |

## Version-control latency

Wall time: 5m 39s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 18.28ms | 22.00ms | 83.1% | 0.7% | PASS |
| `status_dirty_many_tables` | 19.77ms | 24.00ms | 82.4% | 0.5% | PASS |
| `diff_regular_working_one_table` | 18.86ms | 23.00ms | 82.0% | 0.5% | PASS |
| `diff_regular_working_many_tables` | 19.37ms | 23.00ms | 84.2% | 0.5% | PASS |
| `diff_stat_working_many_tables` | 19.39ms | 23.00ms | 84.3% | 0.5% | PASS |
| `diff_schema_working_many_tables` | 20.14ms | 24.00ms | 83.9% | 0.7% | PASS |
| `branch_list_many_branches` | 17.59ms | 21.00ms | 83.7% | 1.2% | PASS |
| `branch_create_delete` | 22.09ms | 28.00ms | 78.9% | 1.5% | PASS |
| `at_literal_deep_history` | 16.93ms | 21.00ms | 80.6% | 1.0% | PASS |
| `diff_literal_deep_history` | 17.49ms | 21.00ms | 83.3% | 2.4% | PASS |
| `history_literal_deep_history` | 18.96ms | 22.00ms | 86.2% | 2.2% | PASS |
| `checkout_branch_clean` | 18.77ms | 22.00ms | 85.3% | 1.0% | PASS |
| `merge_data_no_conflicts` | 20.26ms | 25.00ms | 81.0% | 0.9% | PASS |
| `merge_data_secondary_index` | 287.84ms | 300.00ms | 95.9% | 6.7% | PASS |
| `merge_schema_no_conflicts` | 17.71ms | 21.00ms | 84.3% | 2.6% | PASS |
| `merge_data_conflicts` | 21.74ms | 26.00ms | 83.6% | 0.7% | PASS |
| `merge_data_conflicts_with_resolve` | 23.17ms | 29.00ms | 79.9% | 0.5% | PASS |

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

candidate: bee69f3.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 412.750 | 410.141–542.951 | 31.478 | 242.28 | 107967242 |
| push_initial | candidate | 569.021 | 565.746–574.882 | 189.806 | 175.74 | 107956976 |
| clone_initial | candidate | 621.189 | 613.779–735.988 | 193.040 | 160.98 | 108474990 |
| push_noop | candidate | 0.508 | 0.475–0.542 | 0.253 | — | 0 |
| fetch_noop | candidate | 0.089 | 0.087–0.102 | 0.090 | — | 0 |
| push_incremental | candidate | 63.761 | 61.084–177.115 | 33.886 | 15.68 | 7909775 |
| fetch_incremental | candidate | 69.686 | 68.270–129.504 | 40.597 | 14.35 | 7910084 |
| pull_fast_forward | candidate | 70.269 | 66.398–138.099 | 40.794 | 14.23 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.71 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.79 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.10 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.10 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.10 | 9.909 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 47.10 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.10 | 18.657 | 8.956 | 824 | 140 |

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

candidate: bee69f3.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 5277.738 | 5206.192–5373.866 | 308.445 | 189.48 | 1079662637 |
| push_initial | candidate | 5362.657 | 5356.657–5575.973 | 1541.683 | 186.47 | 1079566479 |
| clone_initial | candidate | 6580.842 | 6052.332–7113.906 | 1563.225 | 151.96 | 1102407281 |
| push_noop | candidate | 0.723 | 0.609–4.702 | 0.258 | — | 0 |
| fetch_noop | candidate | 0.104 | 0.100–0.111 | 0.106 | — | 0 |
| push_incremental | candidate | 219.992 | 204.900–400.518 | 136.688 | 4.55 | 15821583 |
| fetch_incremental | candidate | 335.274 | 333.360–372.430 | 273.317 | 2.98 | 15822093 |
| pull_fast_forward | candidate | 352.841 | 337.531–379.893 | 273.897 | 2.83 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.16 | 1102.496 | 1079.567 | 23141 | 16530 |
| clone_initial | candidate | 144.22 | 1102.527 | 1103.453 | 23198 | 16950 |
| push_noop | candidate | 49.89 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.89 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.74 | 31.500 | 15.822 | 4249 | 245 |
| fetch_incremental | candidate | 49.89 | 42.708 | 15.822 | 6141 | 245 |
| pull_fast_forward | candidate | 49.89 | 42.711 | 16.868 | 6157 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
