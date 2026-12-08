# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-08 11:19 UTC
>
> Commit: [`8d0de1fef509c6487fd9b89c16f342e892603eb5`](https://github.com/dolthub/doltlite/commit/8d0de1fef509c6487fd9b89c16f342e892603eb5)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/48030354052)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.85× | 1.9% | **PASS** |
| Writes | 1.32× | 1.5% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.69× | 1.4% | **PASS** |
| Writes | 1.05× | 2.5% | **PASS** |
| Autocommit writes | 1.73× | 2.1% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.92× | 0.8% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.77× | 1.9% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.84× | 2.8% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.88× | 2.1% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.35× | 0.6% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.36× | 1.6% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.32× | 1.4% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.24× | 1.8% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.76× | 1.4% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.60× | 1.3% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.73× | 1.6% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.68× | 1.1% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 1.18× | 2.2% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.95× | 4.3% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 1.18× | 2.1% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.89× | 9.2% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.88× | 1.5% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.75× | 1.3% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.83× | 2.1% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.85× | 1.2% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.78× | 1.7% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.84× | 2.9% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.81× | 1.7% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.50× | 23.4% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 14.39ms | 15.41ms | 1.1× | 1.5% | PASS |
| mem_reads | `oltp_range_select` | 6.18ms | 6.62ms | 1.1× | 4.2% | PASS |
| mem_reads | `oltp_sum_range` | 6.02ms | 6.27ms | 1.0× | 5.0% | PASS |
| mem_reads | `oltp_order_range` | 1.69ms | 1.77ms | 1.0× | 0.8% | PASS |
| mem_reads | `oltp_distinct_range` | 2.31ms | 2.42ms | 1.0× | 0.7% | PASS |
| mem_reads | `oltp_index_scan` | 2.34ms | 2.57ms | 1.1× | 1.5% | PASS |
| mem_reads | `select_random_points` | 8.55ms | 6.16ms | 0.7× | 1.6% | PASS |
| mem_reads | `select_random_ranges` | 2.62ms | 2.10ms | 0.8× | 1.7% | PASS |
| mem_reads | `covering_index_scan` | 4.82ms | 2.31ms | 0.5× | 0.8% | PASS |
| mem_reads | `groupby_scan` | 20.28ms | 21.16ms | 1.0× | 0.7% | PASS |
| mem_reads | `index_join` | 3.76ms | 4.07ms | 1.1× | 0.8% | PASS |
| mem_reads | `index_join_scan` | 1.93ms | 2.08ms | 1.1× | 0.7% | PASS |
| mem_reads | `types_table_scan` | 746.65ms | 443.11ms | 0.6× | 0.3% | PASS |
| mem_reads | `table_scan` | 845.88ms | 500.46ms | 0.6× | 0.3% | PASS |
| mem_reads | `oltp_read_only` | 64.94ms | 69.18ms | 1.1× | 0.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 106.02ms | 147.22ms | 1.4× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 9.47ms | 13.02ms | 1.4× | 0.5% | PASS |
| mem_writes | `oltp_update_index` | 30.52ms | 44.28ms | 1.5× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 19.20ms | 25.37ms | 1.3× | 2.2% | PASS |
| mem_writes | `oltp_delete_insert` | 27.34ms | 34.71ms | 1.3× | 0.5% | PASS |
| mem_writes | `oltp_write_only` | 12.37ms | 18.34ms | 1.5× | 0.7% | PASS |
| mem_writes | `types_delete_insert` | 13.97ms | 17.16ms | 1.2× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 39.24ms | 50.07ms | 1.3× | 0.6% | PASS |
| file_reads | `oltp_point_select` | 33.93ms | 19.04ms | 0.6× | 1.4% | PASS |
| file_reads | `oltp_range_select` | 8.46ms | 7.19ms | 0.8× | 4.3% | PASS |
| file_reads | `oltp_sum_range` | 8.23ms | 6.83ms | 0.8× | 3.0% | PASS |
| file_reads | `oltp_order_range` | 1.93ms | 1.83ms | 1.0× | 1.6% | PASS |
| file_reads | `oltp_distinct_range` | 2.58ms | 2.48ms | 1.0× | 1.4% | PASS |
| file_reads | `oltp_index_scan` | 4.47ms | 3.07ms | 0.7× | 1.4% | PASS |
| file_reads | `select_random_points` | 10.90ms | 6.99ms | 0.6× | 3.1% | PASS |
| file_reads | `select_random_ranges` | 4.75ms | 2.54ms | 0.5× | 1.6% | PASS |
| file_reads | `covering_index_scan` | 6.89ms | 2.70ms | 0.4× | 0.5% | PASS |
| file_reads | `groupby_scan` | 20.66ms | 21.68ms | 1.0× | 1.5% | PASS |
| file_reads | `index_join` | 5.02ms | 4.44ms | 0.9× | 1.4% | PASS |
| file_reads | `index_join_scan` | 2.44ms | 2.69ms | 1.1× | 3.1% | PASS |
| file_reads | `types_table_scan` | 749.78ms | 443.52ms | 0.6× | 0.3% | PASS |
| file_reads | `table_scan` | 848.62ms | 499.90ms | 0.6× | 0.3% | PASS |
| file_reads | `oltp_read_only` | 94.04ms | 75.34ms | 0.8× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 113.89ms | 156.97ms | 1.4× | 1.1% | PASS |
| file_writes | `oltp_insert` | 12.33ms | 14.86ms | 1.2× | 1.6% | PASS |
| file_writes | `oltp_update_index` | 41.88ms | 51.84ms | 1.2× | 3.3% | PASS |
| file_writes | `oltp_update_non_index` | 29.02ms | 31.33ms | 1.1× | 2.7% | PASS |
| file_writes | `oltp_delete_insert` | 36.85ms | 41.47ms | 1.1× | 2.2% | PASS |
| file_writes | `oltp_write_only` | 21.73ms | 26.25ms | 1.2× | 2.1% | PASS |
| file_writes | `types_delete_insert` | 20.82ms | 21.29ms | 1.0× | 2.6% | PASS |
| file_writes | `oltp_read_write` | 49.90ms | 58.48ms | 1.2× | 2.1% | PASS |
| ac_reads | `oltp_point_select` | 21.01ms | 19.48ms | 0.9× | 1.4% | PASS |
| ac_reads | `oltp_range_select` | 6.94ms | 7.22ms | 1.0× | 4.5% | PASS |
| ac_reads | `oltp_sum_range` | 6.65ms | 6.79ms | 1.0× | 4.5% | PASS |
| ac_reads | `oltp_order_range` | 1.81ms | 1.85ms | 1.0× | 1.8% | PASS |
| ac_reads | `oltp_distinct_range` | 2.44ms | 2.50ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_index_scan` | 3.22ms | 3.13ms | 1.0× | 2.3% | PASS |
| ac_reads | `select_random_points` | 9.95ms | 7.82ms | 0.8× | 5.7% | PASS |
| ac_reads | `select_random_ranges` | 3.67ms | 2.66ms | 0.7× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 5.55ms | 2.73ms | 0.5× | 0.9% | PASS |
| ac_reads | `groupby_scan` | 20.95ms | 22.26ms | 1.1× | 1.5% | PASS |
| ac_reads | `index_join` | 4.35ms | 4.49ms | 1.0× | 1.6% | PASS |
| ac_reads | `index_join_scan` | 2.08ms | 2.15ms | 1.0× | 1.2% | PASS |
| ac_reads | `types_table_scan` | 748.23ms | 443.40ms | 0.6× | 0.3% | PASS |
| ac_reads | `table_scan` | 847.84ms | 500.21ms | 0.6× | 0.3% | PASS |
| ac_reads | `oltp_read_only` | 74.36ms | 74.68ms | 1.0× | 0.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.11ms | 10.90ms | 1.3× | 0.8% | PASS |
| ac_writes | `oltp_insert_ac` | 9.02ms | 14.96ms | 1.7× | 1.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 9.62ms | 20.73ms | 2.2× | 1.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.22ms | 13.60ms | 1.7× | 1.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 8.89ms | 17.29ms | 1.9× | 1.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 8.97ms | 16.98ms | 1.9× | 1.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.06ms | 14.21ms | 1.8× | 2.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 11.02ms | 20.31ms | 1.8× | 1.9% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 37.28ms | 31.74ms | 0.9× | 2.7% | PASS |
| mem_reads | `oltp_range_select` | 17.91ms | 12.46ms | 0.7× | 3.5% | PASS |
| mem_reads | `oltp_sum_range` | 16.41ms | 11.50ms | 0.7× | 1.9% | PASS |
| mem_reads | `oltp_order_range` | 3.61ms | 2.92ms | 0.8× | 2.4% | PASS |
| mem_reads | `oltp_distinct_range` | 4.63ms | 3.95ms | 0.9× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 4.13ms | 4.92ms | 1.2× | 1.4% | PASS |
| mem_reads | `select_random_points` | 23.21ms | 16.23ms | 0.7× | 4.3% | PASS |
| mem_reads | `select_random_ranges` | 7.05ms | 4.61ms | 0.7× | 1.4% | PASS |
| mem_reads | `covering_index_scan` | 8.06ms | 4.22ms | 0.5× | 1.9% | PASS |
| mem_reads | `groupby_scan` | 38.19ms | 34.13ms | 0.9× | 1.0% | PASS |
| mem_reads | `index_join` | 11.43ms | 7.64ms | 0.7× | 3.5% | PASS |
| mem_reads | `index_join_scan` | 4.11ms | 4.21ms | 1.0× | 2.5% | PASS |
| mem_reads | `types_table_scan` | 1.34s | 816.84ms | 0.6× | 1.0% | PASS |
| mem_reads | `table_scan` | 1.53s | 900.91ms | 0.6× | 0.7% | PASS |
| mem_reads | `oltp_read_only` | 160.78ms | 124.16ms | 0.8× | 1.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 241.60ms | 322.16ms | 1.3× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 18.64ms | 33.40ms | 1.8× | 1.6% | PASS |
| mem_writes | `oltp_update_index` | 72.91ms | 115.26ms | 1.6× | 1.5% | PASS |
| mem_writes | `oltp_update_non_index` | 56.45ms | 66.80ms | 1.2× | 2.1% | PASS |
| mem_writes | `oltp_delete_insert` | 62.75ms | 87.91ms | 1.4× | 1.7% | PASS |
| mem_writes | `oltp_write_only` | 32.70ms | 51.47ms | 1.6× | 1.6% | PASS |
| mem_writes | `types_delete_insert` | 44.04ms | 41.26ms | 0.9× | 1.6% | PASS |
| mem_writes | `oltp_read_write` | 108.44ms | 114.38ms | 1.1× | 2.4% | PASS |
| file_reads | `oltp_point_select` | 120.03ms | 51.39ms | 0.4× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 27.82ms | 14.63ms | 0.5× | 2.2% | PASS |
| file_reads | `oltp_sum_range` | 25.57ms | 13.68ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 4.63ms | 3.17ms | 0.7× | 1.6% | PASS |
| file_reads | `oltp_distinct_range` | 5.57ms | 4.17ms | 0.7× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 12.29ms | 7.01ms | 0.6× | 1.3% | PASS |
| file_reads | `select_random_points` | 33.52ms | 18.48ms | 0.6× | 4.5% | PASS |
| file_reads | `select_random_ranges` | 15.20ms | 6.52ms | 0.4× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 16.36ms | 6.19ms | 0.4× | 1.3% | PASS |
| file_reads | `groupby_scan` | 39.35ms | 34.55ms | 0.9× | 1.2% | PASS |
| file_reads | `index_join` | 16.73ms | 9.04ms | 0.5× | 2.8% | PASS |
| file_reads | `index_join_scan` | 5.03ms | 4.43ms | 0.9× | 3.0% | PASS |
| file_reads | `types_table_scan` | 1.30s | 797.25ms | 0.6× | 3.4% | PASS |
| file_reads | `table_scan` | 1.52s | 896.27ms | 0.6× | 1.2% | PASS |
| file_reads | `oltp_read_only` | 256.96ms | 146.52ms | 0.6× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 267.81ms | 328.13ms | 1.2× | 0.8% | PASS |
| file_writes | `oltp_insert` | 25.69ms | 36.15ms | 1.4× | 1.1% | PASS |
| file_writes | `oltp_update_index` | 132.30ms | 121.81ms | 0.9× | 6.9% | PASS |
| file_writes | `oltp_update_non_index` | 99.01ms | 78.78ms | 0.8× | 13.4% | PASS |
| file_writes | `oltp_delete_insert` | 95.75ms | 94.97ms | 1.0× | 1.3% | PASS |
| file_writes | `oltp_write_only` | 82.82ms | 59.58ms | 0.7× | 10.5% | PASS |
| file_writes | `types_delete_insert` | 72.29ms | 52.49ms | 0.7× | 1.6% | PASS |
| file_writes | `oltp_read_write` | 146.99ms | 121.17ms | 0.8× | 8.0% | PASS |
| ac_reads | `oltp_point_select` | 62.36ms | 50.46ms | 0.8× | 1.0% | PASS |
| ac_reads | `oltp_range_select` | 20.92ms | 14.37ms | 0.7× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 19.28ms | 13.36ms | 0.7× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 4.08ms | 3.17ms | 0.8× | 1.1% | PASS |
| ac_reads | `oltp_distinct_range` | 5.02ms | 4.19ms | 0.8× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 7.05ms | 7.00ms | 1.0× | 1.4% | PASS |
| ac_reads | `select_random_points` | 27.54ms | 18.31ms | 0.7× | 3.1% | PASS |
| ac_reads | `select_random_ranges` | 9.94ms | 6.52ms | 0.7× | 1.0% | PASS |
| ac_reads | `covering_index_scan` | 11.01ms | 6.18ms | 0.6× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 38.30ms | 34.33ms | 0.9× | 0.9% | PASS |
| ac_reads | `index_join` | 13.78ms | 8.92ms | 0.6× | 2.3% | PASS |
| ac_reads | `index_join_scan` | 4.67ms | 4.59ms | 1.0× | 3.3% | PASS |
| ac_reads | `types_table_scan` | 1.24s | 793.42ms | 0.6× | 2.9% | PASS |
| ac_reads | `table_scan` | 1.49s | 893.23ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_read_only` | 200.64ms | 151.47ms | 0.8× | 1.3% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 16.81ms | 21.86ms | 1.3× | 4.2% | PASS |
| ac_writes | `oltp_insert_ac` | 19.13ms | 30.42ms | 1.6× | 4.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 19.06ms | 45.10ms | 2.4× | 2.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 16.13ms | 29.77ms | 1.8× | 2.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 18.25ms | 38.04ms | 2.1× | 3.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 18.94ms | 39.11ms | 2.1× | 2.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 16.51ms | 27.71ms | 1.7× | 3.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 24.82ms | 44.66ms | 1.8× | 2.0% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 23.17ms | 19.55ms | 0.8× | 2.0% | PASS |
| mem_reads | `oltp_range_select` | 9.93ms | 8.19ms | 0.8× | 6.9% | PASS |
| mem_reads | `oltp_sum_range` | 9.52ms | 7.82ms | 0.8× | 6.4% | PASS |
| mem_reads | `oltp_order_range` | 2.22ms | 1.98ms | 0.9× | 2.0% | PASS |
| mem_reads | `oltp_distinct_range` | 2.81ms | 2.63ms | 0.9× | 2.8% | PASS |
| mem_reads | `oltp_index_scan` | 2.61ms | 3.23ms | 1.2× | 3.6% | PASS |
| mem_reads | `select_random_points` | 15.96ms | 11.69ms | 0.7× | 2.9% | PASS |
| mem_reads | `select_random_ranges` | 4.11ms | 2.80ms | 0.7× | 5.3% | PASS |
| mem_reads | `covering_index_scan` | 4.88ms | 2.57ms | 0.5× | 1.9% | PASS |
| mem_reads | `groupby_scan` | 22.82ms | 22.23ms | 1.0× | 1.0% | PASS |
| mem_reads | `index_join` | 8.10ms | 5.87ms | 0.7× | 7.4% | PASS |
| mem_reads | `index_join_scan` | 2.27ms | 2.85ms | 1.3× | 3.5% | PASS |
| mem_reads | `types_table_scan` | 762.56ms | 472.20ms | 0.6× | 0.2% | PASS |
| mem_reads | `table_scan` | 845.16ms | 538.19ms | 0.6× | 0.7% | PASS |
| mem_reads | `oltp_read_only` | 88.36ms | 78.78ms | 0.9× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 143.03ms | 180.29ms | 1.3× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 11.62ms | 17.15ms | 1.5× | 0.5% | PASS |
| mem_writes | `oltp_update_index` | 42.87ms | 63.18ms | 1.5× | 2.4% | PASS |
| mem_writes | `oltp_update_non_index` | 28.66ms | 36.01ms | 1.3× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 32.72ms | 46.50ms | 1.4× | 0.8% | PASS |
| mem_writes | `oltp_write_only` | 16.59ms | 25.60ms | 1.5× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 24.41ms | 24.16ms | 1.0× | 1.9% | PASS |
| mem_writes | `oltp_read_write` | 59.02ms | 66.45ms | 1.1× | 2.6% | PASS |
| file_reads | `oltp_point_select` | 43.07ms | 23.72ms | 0.6× | 1.1% | PASS |
| file_reads | `oltp_range_select` | 12.71ms | 9.00ms | 0.7× | 2.0% | PASS |
| file_reads | `oltp_sum_range` | 12.18ms | 8.44ms | 0.7× | 2.3% | PASS |
| file_reads | `oltp_order_range` | 2.40ms | 2.05ms | 0.9× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.07ms | 2.68ms | 0.9× | 1.6% | PASS |
| file_reads | `oltp_index_scan` | 4.76ms | 3.80ms | 0.8× | 2.1% | PASS |
| file_reads | `select_random_points` | 18.19ms | 12.42ms | 0.7× | 3.3% | PASS |
| file_reads | `select_random_ranges` | 6.31ms | 3.24ms | 0.5× | 2.5% | PASS |
| file_reads | `covering_index_scan` | 6.98ms | 3.00ms | 0.4× | 1.1% | PASS |
| file_reads | `groupby_scan` | 22.94ms | 22.28ms | 1.0× | 0.6% | PASS |
| file_reads | `index_join` | 9.41ms | 6.20ms | 0.7× | 2.3% | PASS |
| file_reads | `index_join_scan` | 2.64ms | 3.37ms | 1.3× | 2.7% | PASS |
| file_reads | `types_table_scan` | 761.32ms | 472.97ms | 0.6× | 0.2% | PASS |
| file_reads | `table_scan` | 862.68ms | 538.66ms | 0.6× | 0.5% | PASS |
| file_reads | `oltp_read_only` | 115.65ms | 85.21ms | 0.7× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 154.71ms | 190.05ms | 1.2× | 0.7% | PASS |
| file_writes | `oltp_insert` | 14.89ms | 21.68ms | 1.5× | 1.4% | PASS |
| file_writes | `oltp_update_index` | 57.74ms | 75.61ms | 1.3× | 2.1% | PASS |
| file_writes | `oltp_update_non_index` | 42.66ms | 47.06ms | 1.1× | 2.1% | PASS |
| file_writes | `oltp_delete_insert` | 48.63ms | 57.75ms | 1.2× | 2.1% | PASS |
| file_writes | `oltp_write_only` | 30.30ms | 35.55ms | 1.2× | 2.6% | PASS |
| file_writes | `types_delete_insert` | 36.28ms | 31.73ms | 0.9× | 2.5% | PASS |
| file_writes | `oltp_read_write` | 72.96ms | 76.10ms | 1.0× | 1.9% | PASS |
| ac_reads | `oltp_point_select` | 29.77ms | 24.04ms | 0.8× | 1.9% | PASS |
| ac_reads | `oltp_range_select` | 11.08ms | 8.81ms | 0.8× | 3.9% | PASS |
| ac_reads | `oltp_sum_range` | 11.07ms | 8.48ms | 0.8× | 4.3% | PASS |
| ac_reads | `oltp_order_range` | 2.30ms | 2.06ms | 0.9× | 2.7% | PASS |
| ac_reads | `oltp_distinct_range` | 2.96ms | 2.71ms | 0.9× | 1.9% | PASS |
| ac_reads | `oltp_index_scan` | 3.36ms | 3.76ms | 1.1× | 1.9% | PASS |
| ac_reads | `select_random_points` | 17.12ms | 12.75ms | 0.7× | 2.1% | PASS |
| ac_reads | `select_random_ranges` | 5.12ms | 3.27ms | 0.6× | 3.1% | PASS |
| ac_reads | `covering_index_scan` | 5.61ms | 3.04ms | 0.5× | 2.2% | PASS |
| ac_reads | `groupby_scan` | 22.84ms | 22.32ms | 1.0× | 0.9% | PASS |
| ac_reads | `index_join` | 8.75ms | 6.22ms | 0.7× | 2.4% | PASS |
| ac_reads | `index_join_scan` | 2.68ms | 3.63ms | 1.4× | 3.2% | PASS |
| ac_reads | `types_table_scan` | 762.09ms | 473.50ms | 0.6× | 0.3% | PASS |
| ac_reads | `table_scan` | 860.51ms | 538.39ms | 0.6× | 0.5% | PASS |
| ac_reads | `oltp_read_only` | 97.00ms | 85.08ms | 0.9× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.94ms | 10.95ms | 1.2× | 0.8% | PASS |
| ac_writes | `oltp_insert_ac` | 10.03ms | 18.15ms | 1.8× | 1.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.26ms | 23.62ms | 2.3× | 2.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.67ms | 14.54ms | 1.7× | 1.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.84ms | 20.05ms | 2.0× | 1.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.69ms | 19.53ms | 2.0× | 2.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.09ms | 14.38ms | 1.6× | 1.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.71ms | 22.92ms | 1.8× | 2.0% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 28.35ms | 27.30ms | 1.0× | 2.4% | PASS |
| mem_reads | `oltp_range_select` | 17.17ms | 14.22ms | 0.8× | 1.9% | PASS |
| mem_reads | `oltp_sum_range` | 15.09ms | 13.50ms | 0.9× | 2.0% | PASS |
| mem_reads | `oltp_order_range` | 3.08ms | 2.79ms | 0.9× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.85ms | 3.62ms | 0.9× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 3.87ms | 4.21ms | 1.1× | 2.2% | PASS |
| mem_reads | `select_random_points` | 24.06ms | 20.75ms | 0.9× | 3.4% | PASS |
| mem_reads | `select_random_ranges` | 6.24ms | 5.92ms | 0.9× | 1.0% | PASS |
| mem_reads | `covering_index_scan` | 6.14ms | 3.23ms | 0.5× | 2.1% | PASS |
| mem_reads | `groupby_scan` | 31.23ms | 29.94ms | 1.0× | 0.8% | PASS |
| mem_reads | `index_join` | 6.48ms | 6.95ms | 1.1× | 3.0% | PASS |
| mem_reads | `index_join_scan` | 3.50ms | 3.50ms | 1.0× | 3.1% | PASS |
| mem_reads | `types_table_scan` | 962.71ms | 618.78ms | 0.6× | 3.1% | PASS |
| mem_reads | `table_scan` | 1.15s | 680.69ms | 0.6× | 5.5% | PASS |
| mem_reads | `oltp_read_only` | 132.85ms | 118.67ms | 0.9× | 1.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 192.95ms | 241.20ms | 1.3× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 15.41ms | 21.58ms | 1.4× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 58.99ms | 77.86ms | 1.3× | 2.3% | PASS |
| mem_writes | `oltp_update_non_index` | 45.19ms | 48.40ms | 1.1× | 1.7% | PASS |
| mem_writes | `oltp_delete_insert` | 44.27ms | 60.32ms | 1.4× | 2.0% | PASS |
| mem_writes | `oltp_write_only` | 25.11ms | 34.41ms | 1.4× | 2.1% | PASS |
| mem_writes | `types_delete_insert` | 28.34ms | 30.00ms | 1.1× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 87.35ms | 96.08ms | 1.1× | 2.7% | PASS |
| file_reads | `oltp_point_select` | 90.54ms | 42.41ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 24.18ms | 15.88ms | 0.7× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 21.82ms | 15.14ms | 0.7× | 1.6% | PASS |
| file_reads | `oltp_order_range` | 3.80ms | 2.98ms | 0.8× | 0.9% | PASS |
| file_reads | `oltp_distinct_range` | 4.59ms | 3.82ms | 0.8× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 10.34ms | 5.81ms | 0.6× | 1.1% | PASS |
| file_reads | `select_random_points` | 30.33ms | 22.55ms | 0.7× | 1.5% | PASS |
| file_reads | `select_random_ranges` | 12.67ms | 7.50ms | 0.6× | 1.2% | PASS |
| file_reads | `covering_index_scan` | 12.87ms | 4.87ms | 0.4× | 0.7% | PASS |
| file_reads | `groupby_scan` | 31.82ms | 30.18ms | 0.9× | 0.7% | PASS |
| file_reads | `index_join` | 10.25ms | 8.29ms | 0.8× | 1.0% | PASS |
| file_reads | `index_join_scan` | 4.09ms | 3.81ms | 0.9× | 1.5% | PASS |
| file_reads | `types_table_scan` | 976.97ms | 625.39ms | 0.6× | 1.3% | PASS |
| file_reads | `table_scan` | 1.24s | 691.60ms | 0.6× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 220.23ms | 139.56ms | 0.6× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 247.75ms | 301.20ms | 1.2× | 6.5% | PASS |
| file_writes | `oltp_insert` | 29.28ms | 30.43ms | 1.0× | 7.9% | PASS |
| file_writes | `oltp_update_index` | 161.06ms | 139.47ms | 0.9× | 12.1% | PASS |
| file_writes | `oltp_update_non_index` | 140.82ms | 91.36ms | 0.6× | 9.4% | PASS |
| file_writes | `oltp_delete_insert` | 134.50ms | 113.01ms | 0.8× | 5.3% | PASS |
| file_writes | `oltp_write_only` | 93.45ms | 81.00ms | 0.9× | 9.0% | PASS |
| file_writes | `types_delete_insert` | 83.00ms | 65.46ms | 0.8× | 10.3% | PASS |
| file_writes | `oltp_read_write` | 169.49ms | 145.52ms | 0.9× | 14.9% | PASS |
| ac_reads | `oltp_point_select` | 48.52ms | 42.42ms | 0.9× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 19.84ms | 16.00ms | 0.8× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 17.82ms | 15.33ms | 0.9× | 1.2% | PASS |
| ac_reads | `oltp_order_range` | 3.42ms | 2.99ms | 0.9× | 0.7% | PASS |
| ac_reads | `oltp_distinct_range` | 4.20ms | 3.82ms | 0.9× | 0.9% | PASS |
| ac_reads | `oltp_index_scan` | 6.31ms | 5.83ms | 0.9× | 1.2% | PASS |
| ac_reads | `select_random_points` | 26.50ms | 22.80ms | 0.9× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 8.43ms | 7.46ms | 0.9× | 1.1% | PASS |
| ac_reads | `covering_index_scan` | 8.65ms | 4.86ms | 0.6× | 0.9% | PASS |
| ac_reads | `groupby_scan` | 31.41ms | 30.17ms | 1.0× | 0.8% | PASS |
| ac_reads | `index_join` | 8.04ms | 8.15ms | 1.0× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 3.73ms | 3.81ms | 1.0× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 873.11ms | 611.28ms | 0.7× | 2.2% | PASS |
| ac_reads | `table_scan` | 1.10s | 678.59ms | 0.6× | 6.8% | PASS |
| ac_reads | `oltp_read_only` | 157.46ms | 138.37ms | 0.9× | 1.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.52ms | 24.52ms | 1.1× | 22.4% | PASS |
| ac_writes | `oltp_insert_ac` | 24.85ms | 39.04ms | 1.6× | 24.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 28.09ms | 51.30ms | 1.8× | 18.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.43ms | 33.38ms | 1.5× | 19.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.67ms | 41.63ms | 1.6× | 14.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 35.61ms | 50.53ms | 1.4× | 69.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 29.00ms | 40.28ms | 1.4× | 26.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 33.00ms | 51.78ms | 1.6× | 24.9% | PASS |

</details>

</details>

## Version-control latency

Wall time: 4m 13s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 21.69ms | 38.00ms | 57.1% | 0.9% | PASS |
| `status_dirty_many_tables` | 20.25ms | 42.00ms | 48.2% | 0.6% | PASS |
| `diff_regular_working_one_table` | 19.55ms | 33.00ms | 59.3% | 1.4% | PASS |
| `diff_regular_working_many_tables` | 20.32ms | 50.00ms | 40.6% | 0.8% | PASS |
| `diff_stat_working_many_tables` | 20.02ms | 48.00ms | 41.7% | 0.8% | PASS |
| `diff_schema_working_many_tables` | 21.27ms | 48.00ms | 44.3% | 1.0% | PASS |
| `branch_list_many_branches` | 15.02ms | 25.00ms | 60.1% | 0.5% | PASS |
| `branch_create_delete` | 16.62ms | 27.00ms | 61.6% | 0.5% | PASS |
| `at_literal_deep_history` | 20.44ms | 28.00ms | 73.0% | 0.4% | PASS |
| `diff_literal_deep_history` | 20.55ms | 28.00ms | 73.4% | 0.5% | PASS |
| `history_literal_deep_history` | 21.13ms | 30.00ms | 70.4% | 0.4% | PASS |
| `checkout_branch_clean` | 20.97ms | 43.00ms | 48.8% | 0.8% | PASS |
| `merge_data_no_conflicts` | 18.00ms | 33.00ms | 54.5% | 0.9% | PASS |
| `merge_data_secondary_index` | 178.04ms | 944.00ms | 18.9% | 0.4% | PASS |
| `merge_schema_no_conflicts` | 14.38ms | 24.00ms | 59.9% | 0.8% | PASS |
| `merge_data_conflicts` | 19.91ms | 33.00ms | 60.3% | 0.4% | PASS |
| `merge_data_conflicts_with_resolve` | 21.37ms | 34.00ms | 62.9% | 0.4% | PASS |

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

candidate: 8d0de1f.

Fixture file bytes: base 107,965,438; delta 115,876,169.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 45.598 | 45.005–59.798 | 43.599 | 2193.08 | 107965438 |
| push_initial | candidate | 335.534 | 328.233–344.073 | 332.608 | 298.03 | 107956807 |
| clone_initial | candidate | 271.219 | 267.607–276.765 | 261.763 | 368.71 | 108474990 |
| push_noop | candidate | 0.352 | 0.317–0.401 | 0.210 | — | 0 |
| fetch_noop | candidate | 0.083 | 0.080–0.114 | 0.082 | — | 0 |
| push_incremental | candidate | 46.677 | 46.218–49.086 | 45.778 | 21.42 | 7909775 |
| fetch_incremental | candidate | 50.792 | 50.243–51.437 | 49.740 | 19.69 | 7910084 |
| pull_fast_forward | candidate | 51.739 | 51.279–52.892 | 50.406 | 19.33 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 90.65 | 242.599 | 175.875 | 19354 | 2695 |
| clone_initial | candidate | 92.51 | 110.421 | 110.833 | 3038 | 1706 |
| push_noop | candidate | 44.50 | 0.073 | 0.000 | 27 | 1 |
| fetch_noop | candidate | 44.50 | 0.068 | 0.000 | 22 | 0 |
| push_incremental | candidate | 44.50 | 10.741 | 7.910 | 1375 | 123 |
| fetch_incremental | candidate | 44.50 | 26.495 | 7.910 | 7019 | 122 |
| pull_fast_forward | candidate | 44.50 | 26.498 | 8.959 | 7035 | 139 |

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

candidate: 8d0de1f.

Fixture file bytes: base 1,088,178,566; delta 1,103,990,582.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 4153.223 | 4153.008–4160.383 | 549.360 | 240.78 | 1088178566 |
| push_initial | candidate | 7437.537 | 7349.310–7937.132 | 3703.849 | 134.45 | 1079566310 |
| clone_initial | candidate | 4028.769 | 3771.405–4111.486 | 2921.386 | 248.21 | 1102407281 |
| push_noop | candidate | 0.447 | 0.402–0.463 | 0.215 | — | 0 |
| fetch_noop | candidate | 0.089 | 0.085–0.089 | 0.090 | — | 0 |
| push_incremental | candidate | 291.942 | 289.692–297.356 | 289.135 | 3.43 | 15810891 |
| fetch_incremental | candidate | 230.274 | 226.776–230.380 | 226.229 | 4.34 | 15811401 |
| pull_fast_forward | candidate | 231.758 | 231.305–232.431 | 227.693 | 4.31 | 15812161 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 134.90 | 3098.583 | 2094.295 | 278924 | 32014 |
| clone_initial | candidate | 142.60 | 1123.861 | 1133.867 | 35492 | 17500 |
| push_noop | candidate | 47.17 | 0.078 | 0.000 | 28 | 1 |
| fetch_noop | candidate | 47.17 | 0.069 | 0.000 | 22 | 0 |
| push_incremental | candidate | 56.55 | 46.325 | 15.811 | 10014 | 244 |
| fetch_incremental | candidate | 50.73 | 61.890 | 15.811 | 13811 | 244 |
| pull_fast_forward | candidate | 50.71 | 61.893 | 16.861 | 13827 | 261 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
