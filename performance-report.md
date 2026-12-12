# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-12 10:52 UTC
>
> Commit: [`10d313655ce9afd8cf5452b1b951cdd4dbc9a6ac`](https://github.com/dolthub/doltlite/commit/10d313655ce9afd8cf5452b1b951cdd4dbc9a6ac)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/48958262665)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.45× | 1.9% | **PASS** |
| Writes | 0.67× | 1.5% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.39× | 1.7% | **PASS** |
| Writes | 0.62× | 2.9% | **PASS** |
| Autocommit writes | 1.39× | 4.5% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.49× | 2.1% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.46× | 1.4% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.47× | 3.4% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.41× | 1.3% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.67× | 1.7% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.67× | 1.0% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.70× | 2.5% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.62× | 1.3% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.42× | 2.2% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.41× | 1.3% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.38× | 1.7% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.36× | 1.2% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.65× | 5.8% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.61× | 1.7% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.67× | 3.9% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.53× | 1.8% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.48× | 2.3% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.45× | 1.2% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.48× | 2.0% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.44× | 1.3% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.20× | 5.5% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.49× | 1.9% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.42× | 3.6% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.42× | 6.7% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 16.70ms | 7.16ms | 0.4× | 2.0% | PASS |
| mem_reads | `oltp_range_select` | 8.75ms | 4.92ms | 0.6× | 2.3% | PASS |
| mem_reads | `oltp_sum_range` | 7.94ms | 2.79ms | 0.4× | 2.2% | PASS |
| mem_reads | `oltp_order_range` | 2.09ms | 1.10ms | 0.5× | 2.6% | PASS |
| mem_reads | `oltp_distinct_range` | 2.75ms | 1.58ms | 0.6× | 2.3% | PASS |
| mem_reads | `oltp_index_scan` | 2.91ms | 1.78ms | 0.6× | 1.9% | PASS |
| mem_reads | `select_random_points` | 11.22ms | 6.55ms | 0.6× | 2.5% | PASS |
| mem_reads | `select_random_ranges` | 3.33ms | 1.42ms | 0.4× | 2.0% | PASS |
| mem_reads | `covering_index_scan` | 5.13ms | 1.31ms | 0.3× | 2.3% | PASS |
| mem_reads | `groupby_scan` | 22.02ms | 11.31ms | 0.5× | 1.9% | PASS |
| mem_reads | `index_join` | 4.46ms | 2.96ms | 0.7× | 2.7% | PASS |
| mem_reads | `index_join_scan` | 2.54ms | 2.46ms | 1.0× | 1.5% | PASS |
| mem_reads | `types_table_scan` | 801.19ms | 131.69ms | 0.2× | 0.9% | PASS |
| mem_reads | `table_scan` | 906.28ms | 147.45ms | 0.2× | 2.1% | PASS |
| mem_reads | `oltp_read_only` | 76.55ms | 38.29ms | 0.5× | 1.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 113.05ms | 56.18ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_insert` | 10.25ms | 6.17ms | 0.6× | 1.7% | PASS |
| mem_writes | `oltp_update_index` | 36.99ms | 28.52ms | 0.8× | 2.5% | PASS |
| mem_writes | `oltp_update_non_index` | 24.96ms | 17.61ms | 0.7× | 2.2% | PASS |
| mem_writes | `oltp_delete_insert` | 33.34ms | 21.99ms | 0.7× | 1.6% | PASS |
| mem_writes | `oltp_write_only` | 16.32ms | 12.23ms | 0.7× | 1.8% | PASS |
| mem_writes | `types_delete_insert` | 16.99ms | 11.72ms | 0.7× | 1.9% | PASS |
| mem_writes | `oltp_read_write` | 46.92ms | 33.37ms | 0.7× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 38.17ms | 11.03ms | 0.3× | 3.1% | PASS |
| file_reads | `oltp_range_select` | 11.09ms | 5.28ms | 0.5× | 2.3% | PASS |
| file_reads | `oltp_sum_range` | 10.38ms | 3.23ms | 0.3× | 2.2% | PASS |
| file_reads | `oltp_order_range` | 2.37ms | 1.19ms | 0.5× | 3.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.06ms | 1.65ms | 0.5× | 2.5% | PASS |
| file_reads | `oltp_index_scan` | 5.24ms | 2.19ms | 0.4× | 2.8% | PASS |
| file_reads | `select_random_points` | 13.60ms | 6.94ms | 0.5× | 2.2% | PASS |
| file_reads | `select_random_ranges` | 5.53ms | 1.76ms | 0.3× | 3.0% | PASS |
| file_reads | `covering_index_scan` | 7.69ms | 1.80ms | 0.2× | 1.7% | PASS |
| file_reads | `groupby_scan` | 22.96ms | 11.66ms | 0.5× | 1.5% | PASS |
| file_reads | `index_join` | 6.04ms | 3.45ms | 0.6× | 2.1% | PASS |
| file_reads | `index_join_scan` | 2.95ms | 2.46ms | 0.8× | 2.5% | PASS |
| file_reads | `types_table_scan` | 827.41ms | 138.49ms | 0.2× | 1.4% | PASS |
| file_reads | `table_scan` | 928.12ms | 151.59ms | 0.2× | 1.7% | PASS |
| file_reads | `oltp_read_only` | 105.58ms | 45.27ms | 0.4× | 1.5% | PASS |
| file_writes | `oltp_bulk_insert` | 150.31ms | 106.72ms | 0.7× | 4.2% | PASS |
| file_writes | `oltp_insert` | 19.89ms | 17.77ms | 0.9× | 5.9% | PASS |
| file_writes | `oltp_update_index` | 121.32ms | 73.30ms | 0.6× | 4.3% | PASS |
| file_writes | `oltp_update_non_index` | 94.23ms | 58.52ms | 0.6× | 5.3% | PASS |
| file_writes | `oltp_delete_insert` | 101.04ms | 65.76ms | 0.7× | 6.9% | PASS |
| file_writes | `oltp_write_only` | 71.46ms | 45.21ms | 0.6× | 5.7% | PASS |
| file_writes | `types_delete_insert` | 60.44ms | 30.20ms | 0.5× | 6.3% | PASS |
| file_writes | `oltp_read_write` | 101.72ms | 65.02ms | 0.6× | 5.8% | PASS |
| ac_reads | `oltp_point_select` | 22.93ms | 10.76ms | 0.5× | 2.5% | PASS |
| ac_reads | `oltp_range_select` | 9.51ms | 5.22ms | 0.5× | 2.7% | PASS |
| ac_reads | `oltp_sum_range` | 8.58ms | 3.11ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 2.22ms | 1.17ms | 0.5× | 2.8% | PASS |
| ac_reads | `oltp_distinct_range` | 3.00ms | 1.69ms | 0.6× | 2.2% | PASS |
| ac_reads | `oltp_index_scan` | 4.02ms | 2.21ms | 0.5× | 2.3% | PASS |
| ac_reads | `select_random_points` | 12.47ms | 7.03ms | 0.6× | 2.3% | PASS |
| ac_reads | `select_random_ranges` | 4.27ms | 1.81ms | 0.4× | 2.1% | PASS |
| ac_reads | `covering_index_scan` | 6.11ms | 1.80ms | 0.3× | 2.7% | PASS |
| ac_reads | `groupby_scan` | 22.26ms | 11.43ms | 0.5× | 1.8% | PASS |
| ac_reads | `index_join` | 5.32ms | 3.47ms | 0.7× | 1.8% | PASS |
| ac_reads | `index_join_scan` | 2.77ms | 2.46ms | 0.9× | 3.6% | PASS |
| ac_reads | `types_table_scan` | 823.75ms | 135.92ms | 0.2× | 0.9% | PASS |
| ac_reads | `table_scan` | 926.27ms | 147.68ms | 0.2× | 2.8% | PASS |
| ac_reads | `oltp_read_only` | 86.77ms | 44.65ms | 0.5× | 2.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 35.64ms | 35.91ms | 1.0× | 13.3% | PASS |
| ac_writes | `oltp_insert_ac` | 38.05ms | 41.17ms | 1.1× | 9.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 36.60ms | 49.71ms | 1.4× | 6.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 31.71ms | 37.20ms | 1.2× | 3.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 34.53ms | 43.81ms | 1.3× | 5.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 33.07ms | 41.56ms | 1.3× | 3.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 31.80ms | 37.15ms | 1.2× | 4.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 36.21ms | 44.66ms | 1.2× | 5.2% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 25.39ms | 9.09ms | 0.4× | 1.4% | PASS |
| mem_reads | `oltp_range_select` | 12.48ms | 6.44ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 12.70ms | 3.58ms | 0.3× | 1.4% | PASS |
| mem_reads | `oltp_order_range` | 2.50ms | 1.24ms | 0.5× | 1.9% | PASS |
| mem_reads | `oltp_distinct_range` | 3.13ms | 1.72ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 2.89ms | 1.99ms | 0.7× | 1.5% | PASS |
| mem_reads | `select_random_points` | 18.60ms | 9.71ms | 0.5× | 1.4% | PASS |
| mem_reads | `select_random_ranges` | 4.93ms | 1.80ms | 0.4× | 1.5% | PASS |
| mem_reads | `covering_index_scan` | 4.93ms | 1.53ms | 0.3× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 23.74ms | 12.12ms | 0.5× | 0.5% | PASS |
| mem_reads | `index_join` | 9.68ms | 3.72ms | 0.4× | 2.4% | PASS |
| mem_reads | `index_join_scan` | 2.86ms | 3.08ms | 1.1× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 795.35ms | 137.10ms | 0.2× | 1.4% | PASS |
| mem_reads | `table_scan` | 916.48ms | 155.57ms | 0.2× | 4.5% | PASS |
| mem_reads | `oltp_read_only` | 99.22ms | 45.16ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 147.24ms | 77.11ms | 0.5× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 11.59ms | 8.92ms | 0.8× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 47.91ms | 37.77ms | 0.8× | 1.0% | PASS |
| mem_writes | `oltp_update_non_index` | 34.41ms | 22.22ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_delete_insert` | 39.66ms | 26.56ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 20.49ms | 15.87ms | 0.8× | 1.5% | PASS |
| mem_writes | `types_delete_insert` | 28.39ms | 16.31ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_read_write` | 71.40ms | 45.34ms | 0.6× | 0.8% | PASS |
| file_reads | `oltp_point_select` | 46.11ms | 12.69ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 14.64ms | 6.92ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_sum_range` | 14.54ms | 4.00ms | 0.3× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 2.68ms | 1.29ms | 0.5× | 2.3% | PASS |
| file_reads | `oltp_distinct_range` | 3.40ms | 1.76ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 5.06ms | 2.40ms | 0.5× | 1.3% | PASS |
| file_reads | `select_random_points` | 21.74ms | 10.34ms | 0.5× | 0.9% | PASS |
| file_reads | `select_random_ranges` | 7.00ms | 2.17ms | 0.3× | 1.6% | PASS |
| file_reads | `covering_index_scan` | 7.11ms | 1.95ms | 0.3× | 1.1% | PASS |
| file_reads | `groupby_scan` | 23.81ms | 12.16ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 10.89ms | 4.28ms | 0.4× | 1.9% | PASS |
| file_reads | `index_join_scan` | 3.13ms | 3.08ms | 1.0× | 1.3% | PASS |
| file_reads | `types_table_scan` | 784.79ms | 137.37ms | 0.2× | 1.1% | PASS |
| file_reads | `table_scan` | 899.58ms | 156.37ms | 0.2× | 2.5% | PASS |
| file_reads | `oltp_read_only` | 134.10ms | 50.88ms | 0.4× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 161.85ms | 91.54ms | 0.6× | 1.0% | PASS |
| file_writes | `oltp_insert` | 15.42ms | 11.74ms | 0.8× | 1.9% | PASS |
| file_writes | `oltp_update_index` | 68.41ms | 49.59ms | 0.7× | 2.1% | PASS |
| file_writes | `oltp_update_non_index` | 52.93ms | 30.83ms | 0.6× | 1.2% | PASS |
| file_writes | `oltp_delete_insert` | 59.90ms | 34.84ms | 0.6× | 1.5% | PASS |
| file_writes | `oltp_write_only` | 36.14ms | 22.43ms | 0.6× | 1.1% | PASS |
| file_writes | `types_delete_insert` | 44.42ms | 22.19ms | 0.5× | 2.7% | PASS |
| file_writes | `oltp_read_write` | 90.24ms | 52.76ms | 0.6× | 3.0% | PASS |
| ac_reads | `oltp_point_select` | 33.57ms | 12.89ms | 0.4× | 1.2% | PASS |
| ac_reads | `oltp_range_select` | 13.73ms | 6.99ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 13.86ms | 4.03ms | 0.3× | 1.2% | PASS |
| ac_reads | `oltp_order_range` | 2.63ms | 1.29ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_distinct_range` | 3.30ms | 1.77ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_index_scan` | 3.84ms | 2.41ms | 0.6× | 1.0% | PASS |
| ac_reads | `select_random_points` | 20.61ms | 10.29ms | 0.5× | 1.3% | PASS |
| ac_reads | `select_random_ranges` | 5.91ms | 2.19ms | 0.4× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 5.77ms | 1.98ms | 0.3× | 1.3% | PASS |
| ac_reads | `groupby_scan` | 23.82ms | 12.21ms | 0.5× | 0.6% | PASS |
| ac_reads | `index_join` | 10.81ms | 4.36ms | 0.4× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 3.10ms | 3.12ms | 1.0× | 1.4% | PASS |
| ac_reads | `types_table_scan` | 786.59ms | 137.91ms | 0.2× | 1.1% | PASS |
| ac_reads | `table_scan` | 924.96ms | 156.13ms | 0.2× | 3.1% | PASS |
| ac_reads | `oltp_read_only` | 105.67ms | 49.42ms | 0.5× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.34ms | 10.76ms | 1.2× | 1.4% | PASS |
| ac_writes | `oltp_insert_ac` | 10.57ms | 14.22ms | 1.3× | 1.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 12.80ms | 22.91ms | 1.8× | 6.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.05ms | 13.09ms | 1.4× | 1.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.48ms | 18.23ms | 1.7× | 1.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.22ms | 16.81ms | 1.6× | 2.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.51ms | 13.94ms | 1.5× | 2.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.95ms | 19.23ms | 1.4× | 1.3% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 30.00ms | 10.36ms | 0.3× | 3.8% | PASS |
| mem_reads | `oltp_range_select` | 13.02ms | 6.93ms | 0.5× | 2.2% | PASS |
| mem_reads | `oltp_sum_range` | 12.47ms | 4.37ms | 0.4× | 2.8% | PASS |
| mem_reads | `oltp_order_range` | 2.60ms | 1.30ms | 0.5× | 2.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.16ms | 1.65ms | 0.5× | 1.7% | PASS |
| mem_reads | `oltp_index_scan` | 3.17ms | 2.55ms | 0.8× | 3.7% | PASS |
| mem_reads | `select_random_points` | 19.91ms | 10.22ms | 0.5× | 4.7% | PASS |
| mem_reads | `select_random_ranges` | 5.24ms | 2.19ms | 0.4× | 2.5% | PASS |
| mem_reads | `covering_index_scan` | 4.74ms | 1.79ms | 0.4× | 7.1% | PASS |
| mem_reads | `groupby_scan` | 23.88ms | 10.87ms | 0.5× | 1.7% | PASS |
| mem_reads | `index_join` | 9.36ms | 4.08ms | 0.4× | 3.6% | PASS |
| mem_reads | `index_join_scan` | 3.19ms | 3.28ms | 1.0× | 3.0% | PASS |
| mem_reads | `types_table_scan` | 826.93ms | 118.96ms | 0.1× | 3.4% | PASS |
| mem_reads | `table_scan` | 935.24ms | 134.85ms | 0.1× | 4.2% | PASS |
| mem_reads | `oltp_read_only` | 94.17ms | 39.68ms | 0.4× | 3.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 166.79ms | 92.85ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 13.46ms | 11.43ms | 0.8× | 1.8% | PASS |
| mem_writes | `oltp_update_index` | 60.22ms | 47.47ms | 0.8× | 2.5% | PASS |
| mem_writes | `oltp_update_non_index` | 41.49ms | 26.40ms | 0.6× | 3.3% | PASS |
| mem_writes | `oltp_delete_insert` | 39.53ms | 28.96ms | 0.7× | 2.8% | PASS |
| mem_writes | `oltp_write_only` | 21.39ms | 17.78ms | 0.8× | 2.0% | PASS |
| mem_writes | `types_delete_insert` | 29.26ms | 16.41ms | 0.6× | 2.8% | PASS |
| mem_writes | `oltp_read_write` | 63.09ms | 42.67ms | 0.7× | 2.6% | PASS |
| file_reads | `oltp_point_select` | 85.00ms | 23.29ms | 0.3× | 1.7% | PASS |
| file_reads | `oltp_range_select` | 18.17ms | 7.64ms | 0.4× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 18.07ms | 5.35ms | 0.3× | 3.5% | PASS |
| file_reads | `oltp_order_range` | 3.24ms | 1.42ms | 0.4× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.85ms | 1.83ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_index_scan` | 9.38ms | 3.91ms | 0.4× | 1.7% | PASS |
| file_reads | `select_random_points` | 26.69ms | 11.59ms | 0.4× | 4.2% | PASS |
| file_reads | `select_random_ranges` | 11.11ms | 3.52ms | 0.3× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 11.29ms | 3.40ms | 0.3× | 1.7% | PASS |
| file_reads | `groupby_scan` | 24.42ms | 11.08ms | 0.5× | 1.8% | PASS |
| file_reads | `index_join` | 12.52ms | 5.09ms | 0.4× | 2.6% | PASS |
| file_reads | `index_join_scan` | 3.74ms | 3.25ms | 0.9× | 1.5% | PASS |
| file_reads | `types_table_scan` | 825.15ms | 116.19ms | 0.1× | 2.5% | PASS |
| file_reads | `table_scan` | 958.01ms | 146.18ms | 0.2× | 5.1% | PASS |
| file_reads | `oltp_read_only` | 188.12ms | 63.47ms | 0.3× | 2.5% | PASS |
| file_writes | `oltp_bulk_insert` | 235.34ms | 154.69ms | 0.7× | 2.5% | PASS |
| file_writes | `oltp_insert` | 23.63ms | 27.19ms | 1.2× | 12.2% | PASS |
| file_writes | `oltp_update_index` | 153.18ms | 117.34ms | 0.8× | 3.7% | PASS |
| file_writes | `oltp_update_non_index` | 129.81ms | 77.92ms | 0.6× | 2.6% | PASS |
| file_writes | `oltp_delete_insert` | 158.41ms | 92.31ms | 0.6× | 4.8% | PASS |
| file_writes | `oltp_write_only` | 110.02ms | 58.66ms | 0.5× | 3.5% | PASS |
| file_writes | `types_delete_insert` | 118.65ms | 49.67ms | 0.4× | 4.5% | PASS |
| file_writes | `oltp_read_write` | 179.39ms | 97.39ms | 0.5× | 4.2% | PASS |
| ac_reads | `oltp_point_select` | 50.55ms | 24.68ms | 0.5× | 2.0% | PASS |
| ac_reads | `oltp_range_select` | 14.09ms | 7.53ms | 0.5× | 2.9% | PASS |
| ac_reads | `oltp_sum_range` | 13.64ms | 5.03ms | 0.4× | 2.0% | PASS |
| ac_reads | `oltp_order_range` | 2.92ms | 1.44ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_distinct_range` | 3.52ms | 1.82ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_index_scan` | 5.52ms | 3.79ms | 0.7× | 1.7% | PASS |
| ac_reads | `select_random_points` | 20.48ms | 10.94ms | 0.5× | 3.8% | PASS |
| ac_reads | `select_random_ranges` | 7.16ms | 3.47ms | 0.5× | 1.6% | PASS |
| ac_reads | `covering_index_scan` | 7.32ms | 3.36ms | 0.5× | 2.5% | PASS |
| ac_reads | `groupby_scan` | 24.30ms | 11.12ms | 0.5× | 1.5% | PASS |
| ac_reads | `index_join` | 10.57ms | 5.08ms | 0.5× | 2.7% | PASS |
| ac_reads | `index_join_scan` | 3.42ms | 3.29ms | 1.0× | 2.3% | PASS |
| ac_reads | `types_table_scan` | 798.33ms | 112.78ms | 0.1× | 1.7% | PASS |
| ac_reads | `table_scan` | 942.10ms | 137.36ms | 0.1× | 3.2% | PASS |
| ac_reads | `oltp_read_only` | 125.12ms | 61.72ms | 0.5× | 2.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 27.39ms | 29.19ms | 1.1× | 1.9% | PASS |
| ac_writes | `oltp_insert_ac` | 29.80ms | 39.96ms | 1.3× | 4.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 29.79ms | 53.79ms | 1.8× | 2.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 25.22ms | 32.47ms | 1.3× | 2.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 29.19ms | 43.62ms | 1.5× | 3.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 28.24ms | 40.94ms | 1.4× | 4.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.06ms | 34.37ms | 1.6× | 3.6% | PASS |
| ac_writes | `oltp_read_write_ac` | 32.65ms | 44.25ms | 1.4× | 5.0% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 33.62ms | 9.90ms | 0.3× | 1.6% | PASS |
| mem_reads | `oltp_range_select` | 19.37ms | 13.95ms | 0.7× | 1.8% | PASS |
| mem_reads | `oltp_sum_range` | 18.05ms | 3.04ms | 0.2× | 2.2% | PASS |
| mem_reads | `oltp_order_range` | 3.51ms | 1.95ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 4.67ms | 2.71ms | 0.6× | 1.2% | PASS |
| mem_reads | `oltp_index_scan` | 4.47ms | 1.91ms | 0.4× | 2.0% | PASS |
| mem_reads | `select_random_points` | 27.65ms | 9.54ms | 0.3× | 1.6% | PASS |
| mem_reads | `select_random_ranges` | 7.67ms | 1.97ms | 0.3× | 1.6% | PASS |
| mem_reads | `covering_index_scan` | 7.90ms | 1.59ms | 0.2× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 36.63ms | 21.98ms | 0.6× | 0.8% | PASS |
| mem_reads | `index_join` | 7.94ms | 3.76ms | 0.5× | 1.2% | PASS |
| mem_reads | `index_join_scan` | 3.97ms | 2.84ms | 0.7× | 2.5% | PASS |
| mem_reads | `types_table_scan` | 1.05s | 150.21ms | 0.1× | 0.3% | PASS |
| mem_reads | `table_scan` | 1.19s | 171.76ms | 0.1× | 0.6% | PASS |
| mem_reads | `oltp_read_only` | 149.52ms | 74.23ms | 0.5× | 1.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 250.06ms | 119.39ms | 0.5× | 1.1% | PASS |
| mem_writes | `oltp_insert` | 19.05ms | 12.43ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_update_index` | 66.54ms | 45.16ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 51.45ms | 27.72ms | 0.5× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 49.79ms | 33.46ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 27.01ms | 19.79ms | 0.7× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 33.24ms | 20.63ms | 0.6× | 1.8% | PASS |
| mem_writes | `oltp_read_write` | 101.62ms | 61.38ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_point_select` | 99.20ms | 24.39ms | 0.2× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 26.30ms | 15.49ms | 0.6× | 2.2% | PASS |
| file_reads | `oltp_sum_range` | 25.13ms | 4.56ms | 0.2× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 4.41ms | 2.19ms | 0.5× | 1.9% | PASS |
| file_reads | `oltp_distinct_range` | 5.57ms | 2.93ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_index_scan` | 11.19ms | 3.58ms | 0.3× | 2.1% | PASS |
| file_reads | `select_random_points` | 36.37ms | 11.47ms | 0.3× | 2.1% | PASS |
| file_reads | `select_random_ranges` | 14.70ms | 3.52ms | 0.2× | 1.0% | PASS |
| file_reads | `covering_index_scan` | 14.77ms | 3.27ms | 0.2× | 1.1% | PASS |
| file_reads | `groupby_scan` | 37.62ms | 22.13ms | 0.6× | 0.8% | PASS |
| file_reads | `index_join` | 11.83ms | 4.89ms | 0.4× | 1.2% | PASS |
| file_reads | `index_join_scan` | 4.92ms | 3.09ms | 0.6× | 1.7% | PASS |
| file_reads | `types_table_scan` | 1.06s | 150.75ms | 0.1× | 0.4% | PASS |
| file_reads | `table_scan` | 1.19s | 171.91ms | 0.1× | 0.6% | PASS |
| file_reads | `oltp_read_only` | 248.90ms | 94.65ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 263.84ms | 135.28ms | 0.5× | 1.1% | PASS |
| file_writes | `oltp_insert` | 26.63ms | 15.13ms | 0.6× | 2.9% | PASS |
| file_writes | `oltp_update_index` | 96.34ms | 56.39ms | 0.6× | 1.3% | PASS |
| file_writes | `oltp_update_non_index` | 77.57ms | 35.45ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_delete_insert` | 77.52ms | 41.84ms | 0.5× | 2.5% | PASS |
| file_writes | `oltp_write_only` | 51.59ms | 26.79ms | 0.5× | 1.7% | PASS |
| file_writes | `types_delete_insert` | 50.02ms | 27.99ms | 0.6× | 3.1% | PASS |
| file_writes | `oltp_read_write` | 129.44ms | 68.73ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 55.94ms | 24.32ms | 0.4× | 1.3% | PASS |
| ac_reads | `oltp_range_select` | 22.13ms | 15.56ms | 0.7× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 20.54ms | 4.57ms | 0.2× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 3.93ms | 2.24ms | 0.6× | 2.0% | PASS |
| ac_reads | `oltp_distinct_range` | 5.09ms | 2.97ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 6.91ms | 3.58ms | 0.5× | 2.1% | PASS |
| ac_reads | `select_random_points` | 30.98ms | 11.46ms | 0.4× | 1.1% | PASS |
| ac_reads | `select_random_ranges` | 10.12ms | 3.54ms | 0.3× | 0.9% | PASS |
| ac_reads | `covering_index_scan` | 10.49ms | 3.29ms | 0.3× | 1.5% | PASS |
| ac_reads | `groupby_scan` | 36.98ms | 22.20ms | 0.6× | 0.6% | PASS |
| ac_reads | `index_join` | 9.53ms | 4.90ms | 0.5× | 2.0% | PASS |
| ac_reads | `index_join_scan` | 4.44ms | 3.08ms | 0.7× | 1.8% | PASS |
| ac_reads | `types_table_scan` | 1.05s | 150.95ms | 0.1× | 0.4% | PASS |
| ac_reads | `table_scan` | 1.19s | 172.16ms | 0.1× | 0.6% | PASS |
| ac_reads | `oltp_read_only` | 185.28ms | 94.95ms | 0.5× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 22.12ms | 27.65ms | 1.3× | 7.7% | PASS |
| ac_writes | `oltp_insert_ac` | 24.05ms | 35.96ms | 1.5× | 6.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.01ms | 39.94ms | 1.6× | 4.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 23.19ms | 29.83ms | 1.3× | 6.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.87ms | 36.14ms | 1.6× | 4.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.25ms | 35.27ms | 1.5× | 8.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.77ms | 33.16ms | 1.5× | 8.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.27ms | 40.95ms | 1.4× | 5.2% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 0s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,614 | 1,623 | 1.01× | 2,203 | 1,824 | 0.83× |
| `orm` | 62 | 56 | 0.90× | 94 | 67 | 0.71× |
| `cte` | 66 | 59 | 0.89× | 60 | 58 | 0.97× |
| `json` | 289 | 279 | 0.97× | 521 | 463 | 0.89× |
| `fp` | 30 | 31 | 1.03× | 29 | 34 | 1.17× |
| `parsenumber` | 12 | 1 | 0.08× | 13 | 1 | 0.08× |
| `orindex` | 222 | 209 | 0.94× | 223 | 212 | 0.95× |
| `star` | 18 | 21 | 1.17× | 18 | 26 | 1.44× |
| `app` | 45 | 27 | 0.60× | 139 | 156 | 1.12× |
| **TOTAL** | **2,358** | **2,306** | **0.98×** | **3,300** | **2,841** | **0.86×** |

## Version-control latency

Wall time: 4m 9s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 15.89ms | 30.00ms | 53.0% | 1.0% | PASS |
| `status_dirty_many_tables` | 17.47ms | 29.00ms | 60.2% | 1.5% | PASS |
| `diff_regular_working_one_table` | 16.61ms | 28.00ms | 59.3% | 0.8% | PASS |
| `diff_regular_working_many_tables` | 17.12ms | 29.00ms | 59.0% | 0.8% | PASS |
| `diff_stat_working_many_tables` | 16.79ms | 29.00ms | 57.9% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 17.19ms | 30.00ms | 57.3% | 1.2% | PASS |
| `branch_list_many_branches` | 14.31ms | 21.00ms | 68.1% | 0.4% | PASS |
| `branch_create_delete` | 16.00ms | 26.00ms | 61.6% | 0.4% | PASS |
| `at_literal_deep_history` | 13.88ms | 25.00ms | 55.5% | 0.4% | PASS |
| `diff_literal_deep_history` | 13.86ms | 25.00ms | 55.4% | 0.5% | PASS |
| `history_literal_deep_history` | 14.43ms | 25.00ms | 57.7% | 0.4% | PASS |
| `checkout_branch_clean` | 15.03ms | 27.00ms | 55.7% | 0.6% | PASS |
| `merge_data_no_conflicts` | 16.30ms | 24.00ms | 67.9% | 0.4% | PASS |
| `merge_data_secondary_index` | 163.23ms | 321.00ms | 50.8% | 0.6% | PASS |
| `merge_schema_no_conflicts` | 14.23ms | 24.00ms | 59.3% | 0.6% | PASS |
| `merge_data_conflicts` | 18.52ms | 27.00ms | 68.6% | 0.4% | PASS |
| `merge_data_conflicts_with_resolve` | 20.05ms | 30.00ms | 66.8% | 0.4% | PASS |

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

candidate: 10d3136.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 49.316 | 45.364–61.893 | 46.923 | 2027.74 | 107967242 |
| push_initial | candidate | 151.902 | 145.413–158.554 | 149.978 | 658.32 | 107956976 |
| clone_initial | candidate | 172.330 | 167.133–174.314 | 160.533 | 580.28 | 108474990 |
| push_noop | candidate | 0.350 | 0.321–0.379 | 0.173 | — | 0 |
| fetch_noop | candidate | 0.055 | 0.054–0.066 | 0.057 | — | 0 |
| push_incremental | candidate | 29.633 | 28.969–31.205 | 28.546 | 33.75 | 7909775 |
| fetch_incremental | candidate | 34.966 | 33.872–35.235 | 34.175 | 28.60 | 7910084 |
| pull_fast_forward | candidate | 35.580 | 35.096–36.125 | 33.860 | 28.11 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.75 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.82 | 110.033 | 109.518 | 2298 | 1685 |
| push_noop | candidate | 46.80 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 46.80 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 46.80 | 9.909 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 46.80 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 46.80 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 10d3136.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 3644.590 | 3377.162–4139.557 | 571.376 | 274.38 | 1079662637 |
| push_initial | candidate | 4134.925 | 4096.603–4190.612 | 1465.338 | 241.84 | 1079566479 |
| clone_initial | candidate | 3701.857 | 3371.126–4098.467 | 1513.341 | 270.13 | 1102407281 |
| push_noop | candidate | 0.447 | 0.445–0.479 | 0.190 | — | 0 |
| fetch_noop | candidate | 0.056 | 0.054–0.057 | 0.056 | — | 0 |
| push_incremental | candidate | 131.722 | 130.496–131.770 | 128.572 | 7.59 | 15821583 |
| fetch_incremental | candidate | 254.841 | 254.418–260.174 | 251.611 | 3.92 | 15822093 |
| pull_fast_forward | candidate | 259.867 | 255.210–261.514 | 255.527 | 3.85 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.21 | 1102.506 | 1079.567 | 23144 | 16530 |
| clone_initial | candidate | 144.67 | 1102.538 | 1103.453 | 23201 | 16950 |
| push_noop | candidate | 49.46 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.46 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.74 | 31.311 | 15.822 | 4203 | 245 |
| fetch_incremental | candidate | 49.46 | 42.548 | 15.822 | 6102 | 245 |
| pull_fast_forward | candidate | 49.46 | 42.551 | 16.868 | 6118 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
