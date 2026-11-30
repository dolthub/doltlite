# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-11-30 11:28 UTC
>
> Commit: [`d6d16a7c42129d81a10fbfeae5ca6cb0ba2a5b23`](https://github.com/dolthub/doltlite/commit/d6d16a7c42129d81a10fbfeae5ca6cb0ba2a5b23)
>
> Runner: ubuntu24 20261122.23.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/46391955434)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 1.13× | 1.4% | **PASS** |
| Writes | 1.64× | 1.2% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.93× | 1.3% | **PASS** |
| Writes | 1.25× | 2.3% | **PASS** |
| Autocommit writes | 1.89× | 3.8% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 1.15× | 1.3% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 1.10× | 1.0% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 1.09× | 2.7% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 1.17× | 1.7% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.64× | 1.4% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.71× | 1.1% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.64× | 1.1% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.58× | 1.6% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.84× | 1.4% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.94× | 1.0% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.94× | 1.9% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 1.00× | 1.4% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 1.23× | 2.7% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 1.05× | 3.3% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 1.39× | 2.0% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 1.34× | 1.6% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 1.07× | 1.7% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 1.06× | 1.1% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 1.05× | 1.4% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 1.12× | 0.8% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 2.00× | 7.1% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.40× | 5.6% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 2.08× | 1.7% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 2.07× | 2.2% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 23.82ms | 28.50ms | 1.2× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 10.20ms | 12.03ms | 1.2× | 1.3% | PASS |
| mem_reads | `oltp_sum_range` | 9.38ms | 10.86ms | 1.2× | 1.2% | PASS |
| mem_reads | `oltp_order_range` | 2.58ms | 2.80ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_distinct_range` | 3.64ms | 3.93ms | 1.1× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 3.84ms | 5.03ms | 1.3× | 1.5% | PASS |
| mem_reads | `select_random_points` | 12.93ms | 11.33ms | 0.9× | 2.4% | PASS |
| mem_reads | `select_random_ranges` | 4.60ms | 4.90ms | 1.1× | 1.3% | PASS |
| mem_reads | `covering_index_scan` | 7.64ms | 11.09ms | 1.5× | 1.1% | PASS |
| mem_reads | `groupby_scan` | 30.14ms | 31.87ms | 1.1× | 0.7% | PASS |
| mem_reads | `index_join` | 5.76ms | 8.30ms | 1.4× | 1.8% | PASS |
| mem_reads | `index_join_scan` | 3.32ms | 5.46ms | 1.6× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 1.02s | 760.89ms | 0.7× | 0.7% | PASS |
| mem_reads | `table_scan` | 1.17s | 870.03ms | 0.7× | 1.4% | PASS |
| mem_reads | `oltp_read_only` | 102.98ms | 116.07ms | 1.1× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 182.49ms | 271.50ms | 1.5× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 15.25ms | 26.37ms | 1.7× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 49.94ms | 90.15ms | 1.8× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 35.88ms | 55.48ms | 1.5× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 45.17ms | 74.92ms | 1.7× | 1.5% | PASS |
| mem_writes | `oltp_write_only` | 22.05ms | 43.79ms | 2.0× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 24.65ms | 32.27ms | 1.3× | 1.8% | PASS |
| mem_writes | `oltp_read_write` | 66.18ms | 103.05ms | 1.6× | 1.6% | PASS |
| file_reads | `oltp_point_select` | 88.84ms | 45.63ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 17.29ms | 14.09ms | 0.8× | 1.4% | PASS |
| file_reads | `oltp_sum_range` | 16.20ms | 12.95ms | 0.8× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 3.42ms | 3.12ms | 0.9× | 3.4% | PASS |
| file_reads | `oltp_distinct_range` | 4.48ms | 4.26ms | 1.0× | 1.7% | PASS |
| file_reads | `oltp_index_scan` | 10.57ms | 7.32ms | 0.7× | 1.7% | PASS |
| file_reads | `select_random_points` | 20.75ms | 13.52ms | 0.7× | 2.0% | PASS |
| file_reads | `select_random_ranges` | 11.40ms | 6.87ms | 0.6× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 14.56ms | 13.44ms | 0.9× | 1.0% | PASS |
| file_reads | `groupby_scan` | 31.16ms | 32.41ms | 1.0× | 0.8% | PASS |
| file_reads | `index_join` | 9.51ms | 10.07ms | 1.1× | 2.3% | PASS |
| file_reads | `index_join_scan` | 4.21ms | 5.76ms | 1.4× | 2.2% | PASS |
| file_reads | `types_table_scan` | 1.02s | 767.12ms | 0.8× | 0.8% | PASS |
| file_reads | `table_scan` | 1.16s | 868.18ms | 0.7× | 1.0% | PASS |
| file_reads | `oltp_read_only` | 199.42ms | 142.97ms | 0.7× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 198.00ms | 286.19ms | 1.4× | 1.0% | PASS |
| file_writes | `oltp_insert` | 22.37ms | 30.20ms | 1.4× | 1.8% | PASS |
| file_writes | `oltp_update_index` | 80.80ms | 107.28ms | 1.3× | 2.6% | PASS |
| file_writes | `oltp_update_non_index` | 60.84ms | 63.43ms | 1.0× | 2.8% | PASS |
| file_writes | `oltp_delete_insert` | 70.96ms | 85.78ms | 1.2× | 3.5% | PASS |
| file_writes | `oltp_write_only` | 45.90ms | 55.96ms | 1.2× | 2.7% | PASS |
| file_writes | `types_delete_insert` | 41.13ms | 39.59ms | 1.0× | 2.7% | PASS |
| file_writes | `oltp_read_write` | 93.77ms | 118.63ms | 1.3× | 1.8% | PASS |
| ac_reads | `oltp_point_select` | 45.97ms | 45.73ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 13.19ms | 14.22ms | 1.1× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 12.17ms | 13.04ms | 1.1× | 2.1% | PASS |
| ac_reads | `oltp_order_range` | 3.07ms | 3.16ms | 1.0× | 2.4% | PASS |
| ac_reads | `oltp_distinct_range` | 4.09ms | 4.28ms | 1.0× | 1.8% | PASS |
| ac_reads | `oltp_index_scan` | 6.39ms | 7.38ms | 1.2× | 1.6% | PASS |
| ac_reads | `select_random_points` | 15.98ms | 13.44ms | 0.8× | 1.7% | PASS |
| ac_reads | `select_random_ranges` | 6.94ms | 6.91ms | 1.0× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 10.27ms | 13.45ms | 1.3× | 1.7% | PASS |
| ac_reads | `groupby_scan` | 30.62ms | 32.41ms | 1.1× | 0.9% | PASS |
| ac_reads | `index_join` | 7.21ms | 10.02ms | 1.4× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 3.71ms | 5.83ms | 1.6× | 2.6% | PASS |
| ac_reads | `types_table_scan` | 1.02s | 766.22ms | 0.7× | 0.8% | PASS |
| ac_reads | `table_scan` | 1.15s | 865.50ms | 0.8× | 0.9% | PASS |
| ac_reads | `oltp_read_only` | 135.61ms | 143.03ms | 1.1× | 1.3% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.06ms | 33.97ms | 1.6× | 7.4% | PASS |
| ac_writes | `oltp_insert_ac` | 23.54ms | 47.26ms | 2.0× | 7.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.65ms | 63.35ms | 2.5× | 5.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.89ms | 40.89ms | 1.9× | 9.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 23.78ms | 50.82ms | 2.1× | 7.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.73ms | 50.94ms | 2.1× | 6.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.68ms | 41.54ms | 1.8× | 7.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.22ms | 57.64ms | 2.0× | 4.8% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 31.95ms | 31.57ms | 1.0× | 1.0% | PASS |
| mem_reads | `oltp_range_select` | 14.42ms | 15.57ms | 1.1× | 0.7% | PASS |
| mem_reads | `oltp_sum_range` | 13.85ms | 13.97ms | 1.0× | 1.6% | PASS |
| mem_reads | `oltp_order_range` | 3.04ms | 3.25ms | 1.1× | 1.5% | PASS |
| mem_reads | `oltp_distinct_range` | 3.98ms | 4.27ms | 1.1× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 3.65ms | 5.35ms | 1.5× | 1.5% | PASS |
| mem_reads | `select_random_points` | 20.78ms | 19.23ms | 0.9× | 1.1% | PASS |
| mem_reads | `select_random_ranges` | 5.72ms | 5.52ms | 1.0× | 1.0% | PASS |
| mem_reads | `covering_index_scan` | 6.59ms | 10.23ms | 1.6× | 0.7% | PASS |
| mem_reads | `groupby_scan` | 34.03ms | 34.63ms | 1.0× | 0.6% | PASS |
| mem_reads | `index_join` | 10.69ms | 9.40ms | 0.9× | 1.4% | PASS |
| mem_reads | `index_join_scan` | 3.28ms | 6.29ms | 1.9× | 1.5% | PASS |
| mem_reads | `types_table_scan` | 1.01s | 786.84ms | 0.8× | 0.6% | PASS |
| mem_reads | `table_scan` | 1.16s | 887.78ms | 0.8× | 0.7% | PASS |
| mem_reads | `oltp_read_only` | 124.30ms | 132.01ms | 1.1× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 195.46ms | 275.82ms | 1.4× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 15.23ms | 31.47ms | 2.1× | 2.1% | PASS |
| mem_writes | `oltp_update_index` | 57.93ms | 117.72ms | 2.0× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 41.87ms | 71.13ms | 1.7× | 1.0% | PASS |
| mem_writes | `oltp_delete_insert` | 47.71ms | 86.30ms | 1.8× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 24.20ms | 49.99ms | 2.1× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 34.78ms | 43.58ms | 1.3× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 93.29ms | 128.59ms | 1.4× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 63.06ms | 39.23ms | 0.6× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 17.82ms | 16.73ms | 0.9× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 17.35ms | 15.02ms | 0.9× | 1.1% | PASS |
| file_reads | `oltp_order_range` | 3.47ms | 3.50ms | 1.0× | 0.9% | PASS |
| file_reads | `oltp_distinct_range` | 4.44ms | 4.50ms | 1.0× | 0.7% | PASS |
| file_reads | `oltp_index_scan` | 6.76ms | 6.41ms | 0.9× | 1.1% | PASS |
| file_reads | `select_random_points` | 24.98ms | 20.73ms | 0.8× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 9.08ms | 6.51ms | 0.7× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 9.73ms | 11.11ms | 1.1× | 0.5% | PASS |
| file_reads | `groupby_scan` | 34.51ms | 34.83ms | 1.0× | 0.5% | PASS |
| file_reads | `index_join` | 12.57ms | 10.16ms | 0.8× | 1.1% | PASS |
| file_reads | `index_join_scan` | 3.69ms | 6.53ms | 1.8× | 1.4% | PASS |
| file_reads | `types_table_scan` | 1.04s | 798.84ms | 0.8× | 0.7% | PASS |
| file_reads | `table_scan` | 1.16s | 896.26ms | 0.8× | 1.2% | PASS |
| file_reads | `oltp_read_only` | 163.11ms | 140.79ms | 0.9× | 0.4% | PASS |
| file_writes | `oltp_bulk_insert` | 282.65ms | 359.98ms | 1.3× | 2.1% | PASS |
| file_writes | `oltp_insert` | 30.11ms | 56.92ms | 1.9× | 1.4% | PASS |
| file_writes | `oltp_update_index` | 183.51ms | 211.32ms | 1.2× | 4.5% | PASS |
| file_writes | `oltp_update_non_index` | 170.45ms | 140.34ms | 0.8× | 3.0% | PASS |
| file_writes | `oltp_delete_insert` | 182.80ms | 165.98ms | 0.9× | 4.9% | PASS |
| file_writes | `oltp_write_only` | 133.68ms | 110.17ms | 0.8× | 2.3% | PASS |
| file_writes | `types_delete_insert` | 149.99ms | 91.16ms | 0.6× | 4.4% | PASS |
| file_writes | `oltp_read_write` | 199.08ms | 183.38ms | 0.9× | 3.7% | PASS |
| ac_reads | `oltp_point_select` | 42.12ms | 38.35ms | 0.9× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 15.64ms | 16.60ms | 1.1× | 0.9% | PASS |
| ac_reads | `oltp_sum_range` | 15.32ms | 15.02ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 3.29ms | 3.48ms | 1.1× | 1.1% | PASS |
| ac_reads | `oltp_distinct_range` | 4.18ms | 4.46ms | 1.1× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 4.85ms | 6.25ms | 1.3× | 1.3% | PASS |
| ac_reads | `select_random_points` | 22.83ms | 20.47ms | 0.9× | 1.3% | PASS |
| ac_reads | `select_random_ranges` | 7.07ms | 6.44ms | 0.9× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 7.74ms | 11.01ms | 1.4× | 0.9% | PASS |
| ac_reads | `groupby_scan` | 33.96ms | 34.55ms | 1.0× | 0.6% | PASS |
| ac_reads | `index_join` | 11.78ms | 10.12ms | 0.9× | 1.2% | PASS |
| ac_reads | `index_join_scan` | 3.59ms | 6.62ms | 1.8× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 1.04s | 795.99ms | 0.8× | 0.6% | PASS |
| ac_reads | `table_scan` | 1.15s | 889.85ms | 0.8× | 0.5% | PASS |
| ac_reads | `oltp_read_only` | 136.67ms | 140.64ms | 1.0× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 34.22ms | 35.55ms | 1.0× | 6.4% | PASS |
| ac_writes | `oltp_insert_ac` | 37.15ms | 44.85ms | 1.2× | 6.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 37.06ms | 67.32ms | 1.8× | 5.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 32.14ms | 41.06ms | 1.3× | 5.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 36.50ms | 54.77ms | 1.5× | 6.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 35.52ms | 51.62ms | 1.5× | 5.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 36.49ms | 46.72ms | 1.3× | 5.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 39.70ms | 60.62ms | 1.5× | 4.9% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 22.64ms | 21.86ms | 1.0× | 2.1% | PASS |
| mem_reads | `oltp_range_select` | 10.14ms | 11.04ms | 1.1× | 4.9% | PASS |
| mem_reads | `oltp_sum_range` | 10.05ms | 10.12ms | 1.0× | 5.8% | PASS |
| mem_reads | `oltp_order_range` | 2.21ms | 2.33ms | 1.1× | 3.2% | PASS |
| mem_reads | `oltp_distinct_range` | 2.88ms | 3.00ms | 1.0× | 2.4% | PASS |
| mem_reads | `oltp_index_scan` | 2.69ms | 3.83ms | 1.4× | 3.5% | PASS |
| mem_reads | `select_random_points` | 15.50ms | 14.35ms | 0.9× | 4.2% | PASS |
| mem_reads | `select_random_ranges` | 4.29ms | 3.99ms | 0.9× | 5.2% | PASS |
| mem_reads | `covering_index_scan` | 4.77ms | 7.09ms | 1.5× | 0.5% | PASS |
| mem_reads | `groupby_scan` | 22.95ms | 24.36ms | 1.1× | 0.4% | PASS |
| mem_reads | `index_join` | 7.64ms | 7.03ms | 0.9× | 2.9% | PASS |
| mem_reads | `index_join_scan` | 2.26ms | 4.19ms | 1.9× | 2.7% | PASS |
| mem_reads | `types_table_scan` | 764.01ms | 581.36ms | 0.8× | 0.3% | PASS |
| mem_reads | `table_scan` | 868.00ms | 649.42ms | 0.7× | 0.9% | PASS |
| mem_reads | `oltp_read_only` | 89.37ms | 93.51ms | 1.0× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 143.71ms | 192.00ms | 1.3× | 0.3% | PASS |
| mem_writes | `oltp_insert` | 11.65ms | 22.64ms | 1.9× | 0.5% | PASS |
| mem_writes | `oltp_update_index` | 44.64ms | 85.89ms | 1.9× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 32.43ms | 52.27ms | 1.6× | 0.9% | PASS |
| mem_writes | `oltp_delete_insert` | 36.29ms | 62.69ms | 1.7× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 18.85ms | 36.18ms | 1.9× | 2.0% | PASS |
| mem_writes | `types_delete_insert` | 25.66ms | 30.74ms | 1.2× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 59.34ms | 83.39ms | 1.4× | 1.2% | PASS |
| file_reads | `oltp_point_select` | 43.36ms | 27.08ms | 0.6× | 1.1% | PASS |
| file_reads | `oltp_range_select` | 12.28ms | 11.71ms | 1.0× | 2.8% | PASS |
| file_reads | `oltp_sum_range` | 11.91ms | 10.79ms | 0.9× | 3.2% | PASS |
| file_reads | `oltp_order_range` | 2.49ms | 2.42ms | 1.0× | 1.9% | PASS |
| file_reads | `oltp_distinct_range` | 3.12ms | 3.08ms | 1.0× | 2.2% | PASS |
| file_reads | `oltp_index_scan` | 4.71ms | 4.39ms | 0.9× | 2.0% | PASS |
| file_reads | `select_random_points` | 18.22ms | 15.39ms | 0.8× | 2.9% | PASS |
| file_reads | `select_random_ranges` | 6.51ms | 4.56ms | 0.7× | 2.3% | PASS |
| file_reads | `covering_index_scan` | 6.88ms | 7.62ms | 1.1× | 0.3% | PASS |
| file_reads | `groupby_scan` | 23.25ms | 24.54ms | 1.1× | 0.5% | PASS |
| file_reads | `index_join` | 9.51ms | 7.62ms | 0.8× | 1.8% | PASS |
| file_reads | `index_join_scan` | 2.62ms | 4.90ms | 1.9× | 3.4% | PASS |
| file_reads | `types_table_scan` | 764.03ms | 580.37ms | 0.8× | 0.3% | PASS |
| file_reads | `table_scan` | 867.18ms | 650.59ms | 0.8× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 117.03ms | 100.18ms | 0.9× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 155.78ms | 203.00ms | 1.3× | 1.2% | PASS |
| file_writes | `oltp_insert` | 14.87ms | 26.25ms | 1.8× | 1.5% | PASS |
| file_writes | `oltp_update_index` | 57.16ms | 92.66ms | 1.6× | 1.8% | PASS |
| file_writes | `oltp_update_non_index` | 42.50ms | 57.84ms | 1.4× | 3.1% | PASS |
| file_writes | `oltp_delete_insert` | 48.59ms | 69.58ms | 1.4× | 2.3% | PASS |
| file_writes | `oltp_write_only` | 30.52ms | 43.30ms | 1.4× | 3.1% | PASS |
| file_writes | `types_delete_insert` | 37.73ms | 35.64ms | 0.9× | 3.8% | PASS |
| file_writes | `oltp_read_write` | 74.72ms | 93.70ms | 1.3× | 1.7% | PASS |
| ac_reads | `oltp_point_select` | 30.21ms | 27.33ms | 0.9× | 1.3% | PASS |
| ac_reads | `oltp_range_select` | 11.43ms | 11.96ms | 1.0× | 3.4% | PASS |
| ac_reads | `oltp_sum_range` | 11.31ms | 11.22ms | 1.0× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 2.44ms | 2.50ms | 1.0× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.11ms | 3.19ms | 1.0× | 0.7% | PASS |
| ac_reads | `oltp_index_scan` | 3.49ms | 4.61ms | 1.3× | 1.8% | PASS |
| ac_reads | `select_random_points` | 17.44ms | 15.81ms | 0.9× | 1.8% | PASS |
| ac_reads | `select_random_ranges` | 5.27ms | 4.66ms | 0.9× | 2.1% | PASS |
| ac_reads | `covering_index_scan` | 5.53ms | 7.61ms | 1.4× | 0.6% | PASS |
| ac_reads | `groupby_scan` | 23.08ms | 24.69ms | 1.1× | 0.4% | PASS |
| ac_reads | `index_join` | 9.64ms | 7.91ms | 0.8× | 1.9% | PASS |
| ac_reads | `index_join_scan` | 2.82ms | 5.33ms | 1.9× | 2.8% | PASS |
| ac_reads | `types_table_scan` | 762.04ms | 580.75ms | 0.8× | 0.4% | PASS |
| ac_reads | `table_scan` | 865.91ms | 649.14ms | 0.7× | 0.5% | PASS |
| ac_reads | `oltp_read_only` | 99.72ms | 100.98ms | 1.0× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.20ms | 12.70ms | 1.4× | 0.8% | PASS |
| ac_writes | `oltp_insert_ac` | 10.30ms | 22.02ms | 2.1× | 1.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.61ms | 30.30ms | 2.9× | 1.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.92ms | 16.15ms | 1.8× | 1.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.15ms | 23.18ms | 2.3× | 1.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.95ms | 22.48ms | 2.3× | 2.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.34ms | 16.81ms | 1.8× | 1.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.19ms | 27.07ms | 2.1× | 1.8% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 20.94ms | 23.21ms | 1.1× | 1.2% | PASS |
| mem_reads | `oltp_range_select` | 12.92ms | 15.74ms | 1.2× | 4.4% | PASS |
| mem_reads | `oltp_sum_range` | 12.13ms | 14.43ms | 1.2× | 4.7% | PASS |
| mem_reads | `oltp_order_range` | 2.37ms | 2.77ms | 1.2× | 1.7% | PASS |
| mem_reads | `oltp_distinct_range` | 3.07ms | 3.50ms | 1.1× | 2.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.06ms | 3.87ms | 1.3× | 2.2% | PASS |
| mem_reads | `select_random_points` | 19.49ms | 20.22ms | 1.0× | 2.0% | PASS |
| mem_reads | `select_random_ranges` | 4.84ms | 5.47ms | 1.1× | 2.0% | PASS |
| mem_reads | `covering_index_scan` | 4.77ms | 7.09ms | 1.5× | 0.3% | PASS |
| mem_reads | `groupby_scan` | 24.99ms | 28.09ms | 1.1× | 0.4% | PASS |
| mem_reads | `index_join` | 5.48ms | 7.47ms | 1.4× | 1.6% | PASS |
| mem_reads | `index_join_scan` | 2.53ms | 4.24ms | 1.7× | 2.5% | PASS |
| mem_reads | `types_table_scan` | 773.06ms | 560.99ms | 0.7× | 0.3% | PASS |
| mem_reads | `table_scan` | 864.76ms | 645.42ms | 0.7× | 1.6% | PASS |
| mem_reads | `oltp_read_only` | 97.96ms | 113.98ms | 1.2× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 151.19ms | 192.34ms | 1.3× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 12.32ms | 20.34ms | 1.7× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 43.75ms | 75.52ms | 1.7× | 2.1% | PASS |
| mem_writes | `oltp_update_non_index` | 32.08ms | 49.08ms | 1.5× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 32.87ms | 56.32ms | 1.7× | 1.6% | PASS |
| mem_writes | `oltp_write_only` | 17.67ms | 32.52ms | 1.8× | 1.6% | PASS |
| mem_writes | `types_delete_insert` | 20.25ms | 28.93ms | 1.4× | 2.0% | PASS |
| mem_writes | `oltp_read_write` | 61.35ms | 90.00ms | 1.5× | 1.6% | PASS |
| file_reads | `oltp_point_select` | 40.62ms | 27.78ms | 0.7× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 15.01ms | 16.31ms | 1.1× | 2.6% | PASS |
| file_reads | `oltp_sum_range` | 14.19ms | 15.01ms | 1.1× | 3.6% | PASS |
| file_reads | `oltp_order_range` | 2.69ms | 2.86ms | 1.1× | 2.6% | PASS |
| file_reads | `oltp_distinct_range` | 3.33ms | 3.55ms | 1.1× | 2.1% | PASS |
| file_reads | `oltp_index_scan` | 5.09ms | 4.42ms | 0.9× | 1.4% | PASS |
| file_reads | `select_random_points` | 22.40ms | 21.51ms | 1.0× | 1.9% | PASS |
| file_reads | `select_random_ranges` | 7.03ms | 6.10ms | 0.9× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 6.88ms | 7.56ms | 1.1× | 0.7% | PASS |
| file_reads | `groupby_scan` | 25.31ms | 28.14ms | 1.1× | 0.4% | PASS |
| file_reads | `index_join` | 6.79ms | 7.92ms | 1.2× | 1.2% | PASS |
| file_reads | `index_join_scan` | 2.78ms | 4.34ms | 1.6× | 3.4% | PASS |
| file_reads | `types_table_scan` | 774.57ms | 562.17ms | 0.7× | 0.3% | PASS |
| file_reads | `table_scan` | 886.38ms | 646.80ms | 0.7× | 1.5% | PASS |
| file_reads | `oltp_read_only` | 125.79ms | 120.08ms | 1.0× | 0.5% | PASS |
| file_writes | `oltp_bulk_insert` | 159.79ms | 197.98ms | 1.2× | 0.5% | PASS |
| file_writes | `oltp_insert` | 15.53ms | 23.25ms | 1.5× | 1.5% | PASS |
| file_writes | `oltp_update_index` | 56.83ms | 82.85ms | 1.5× | 1.7% | PASS |
| file_writes | `oltp_update_non_index` | 43.82ms | 54.07ms | 1.2× | 2.3% | PASS |
| file_writes | `oltp_delete_insert` | 45.20ms | 62.89ms | 1.4× | 1.4% | PASS |
| file_writes | `oltp_write_only` | 28.41ms | 39.77ms | 1.4× | 2.1% | PASS |
| file_writes | `types_delete_insert` | 28.83ms | 34.77ms | 1.2× | 2.7% | PASS |
| file_writes | `oltp_read_write` | 75.52ms | 99.77ms | 1.3× | 1.2% | PASS |
| ac_reads | `oltp_point_select` | 27.87ms | 28.62ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 14.70ms | 16.58ms | 1.1× | 0.8% | PASS |
| ac_reads | `oltp_sum_range` | 14.31ms | 15.40ms | 1.1× | 0.7% | PASS |
| ac_reads | `oltp_order_range` | 2.81ms | 2.96ms | 1.1× | 1.4% | PASS |
| ac_reads | `oltp_distinct_range` | 3.47ms | 3.64ms | 1.0× | 0.7% | PASS |
| ac_reads | `oltp_index_scan` | 4.00ms | 4.87ms | 1.2× | 1.2% | PASS |
| ac_reads | `select_random_points` | 21.40ms | 21.95ms | 1.0× | 0.7% | PASS |
| ac_reads | `select_random_ranges` | 5.83ms | 6.41ms | 1.1× | 1.0% | PASS |
| ac_reads | `covering_index_scan` | 5.54ms | 7.74ms | 1.4× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 25.16ms | 28.18ms | 1.1× | 0.4% | PASS |
| ac_reads | `index_join` | 6.36ms | 8.57ms | 1.3× | 1.1% | PASS |
| ac_reads | `index_join_scan` | 3.12ms | 5.17ms | 1.7× | 2.0% | PASS |
| ac_reads | `types_table_scan` | 773.31ms | 561.72ms | 0.7× | 0.3% | PASS |
| ac_reads | `table_scan` | 868.86ms | 646.94ms | 0.7× | 1.4% | PASS |
| ac_reads | `oltp_read_only` | 107.11ms | 120.37ms | 1.1× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.76ms | 12.68ms | 1.4× | 0.7% | PASS |
| ac_writes | `oltp_insert_ac` | 9.73ms | 20.24ms | 2.1× | 2.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.54ms | 28.09ms | 2.7× | 2.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.14ms | 16.73ms | 1.8× | 2.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.59ms | 21.91ms | 2.3× | 1.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.61ms | 21.09ms | 2.2× | 2.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.47ms | 16.56ms | 2.0× | 2.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.77ms | 26.39ms | 2.1× | 2.2% | PASS |

</details>

</details>

## Version-control latency

Wall time: 4m 25s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 31.58ms | 38.00ms | 83.1% | 0.9% | PASS |
| `status_dirty_many_tables` | 35.24ms | 42.00ms | 83.9% | 0.7% | PASS |
| `diff_regular_working_one_table` | 30.43ms | 33.00ms | 92.2% | 0.9% | PASS |
| `diff_regular_working_many_tables` | 39.97ms | 50.00ms | 79.9% | 1.0% | PASS |
| `diff_stat_working_many_tables` | 39.99ms | 48.00ms | 83.3% | 1.1% | PASS |
| `diff_schema_working_many_tables` | 40.37ms | 48.00ms | 84.1% | 0.7% | PASS |
| `branch_list_many_branches` | 22.79ms | 25.00ms | 91.2% | 1.1% | PASS |
| `branch_create_delete` | 25.26ms | 27.00ms | 93.5% | 1.2% | PASS |
| `at_literal_deep_history` | 25.00ms | 28.00ms | 89.3% | 1.7% | PASS |
| `diff_literal_deep_history` | 24.86ms | 28.00ms | 88.8% | 2.3% | PASS |
| `history_literal_deep_history` | 25.50ms | 30.00ms | 85.0% | 1.1% | PASS |
| `checkout_branch_clean` | 32.01ms | 43.00ms | 74.4% | 1.3% | PASS |
| `merge_data_no_conflicts` | 28.12ms | 33.00ms | 85.2% | 1.1% | PASS |
| `merge_data_secondary_index` | 863.97ms | 944.00ms | 91.5% | 0.5% | PASS |
| `merge_schema_no_conflicts` | 21.85ms | 24.00ms | 91.0% | 1.0% | PASS |
| `merge_data_conflicts` | 30.82ms | 33.00ms | 93.4% | 1.0% | PASS |
| `merge_data_conflicts_with_resolve` | 31.41ms | 34.00ms | 92.4% | 0.9% | PASS |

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

candidate: d6d16a7.

Fixture file bytes: base 107,968,301; delta 115,879,032.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 56.048 | 55.292–56.575 | 38.757 | 1784.18 | 107968301 |
| push_initial | candidate | 500.837 | 498.241–503.384 | 486.145 | 199.67 | 107956807 |
| clone_initial | candidate | 415.975 | 411.728–417.895 | 391.595 | 240.40 | 108475105 |
| push_noop | candidate | 0.610 | 0.603–0.673 | 0.337 | — | 0 |
| fetch_noop | candidate | 0.163 | 0.147–0.166 | 0.164 | — | 0 |
| push_incremental | candidate | 65.052 | 63.753–65.486 | 62.278 | 15.37 | 7909775 |
| fetch_incremental | candidate | 75.904 | 74.953–76.574 | 73.503 | 13.17 | 7910084 |
| pull_fast_forward | candidate | 77.284 | 76.662–77.951 | 74.476 | 12.94 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 90.43 | 175.487 | 108.763 | 18329 | 2066 |
| clone_initial | candidate | 92.21 | 110.421 | 110.833 | 3037 | 2353 |
| push_noop | candidate | 41.88 | 0.073 | 0.000 | 27 | 2 |
| fetch_noop | candidate | 41.88 | 0.068 | 0.000 | 22 | 0 |
| push_incremental | candidate | 41.88 | 10.741 | 7.910 | 1375 | 125 |
| fetch_incremental | candidate | 41.88 | 26.494 | 7.910 | 7016 | 124 |
| pull_fast_forward | candidate | 41.88 | 26.497 | 8.959 | 7032 | 142 |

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

candidate: d6d16a7.

Fixture file bytes: base 1,087,718,066; delta 1,103,525,194.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2643.359 | 2635.783–2660.401 | 367.024 | 378.31 | 1087718066 |
| push_initial | candidate | 5938.265 | 5921.337–5963.750 | 3688.688 | 168.40 | 1079566310 |
| clone_initial | candidate | 3337.130 | 3317.256–3338.924 | 3129.110 | 299.66 | 1102407396 |
| push_noop | candidate | 0.752 | 0.639–0.765 | 0.240 | — | 0 |
| fetch_noop | candidate | 0.112 | 0.097–0.112 | 0.114 | — | 0 |
| push_incremental | candidate | 212.007 | 209.509–217.861 | 207.870 | 4.72 | 15806003 |
| fetch_incremental | candidate | 221.756 | 219.658–223.106 | 216.310 | 4.51 | 15806513 |
| pull_fast_forward | candidate | 219.541 | 218.709–221.322 | 213.486 | 4.55 | 15807273 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 135.92 | 2090.892 | 1087.622 | 263257 | 20541 |
| clone_initial | candidate | 142.04 | 1122.842 | 1133.868 | 35171 | 32259 |
| push_noop | candidate | 44.62 | 0.078 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 44.62 | 0.069 | 0.000 | 22 | 0 |
| push_incremental | candidate | 55.01 | 45.616 | 15.928 | 9841 | 313 |
| fetch_incremental | candidate | 50.46 | 61.196 | 15.928 | 13640 | 313 |
| pull_fast_forward | candidate | 50.57 | 61.199 | 16.978 | 13656 | 331 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
