# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-03 15:20 UTC
>
> Commit: [`02cfa2ca43614b7de8004629bb2033128f0e36bf`](https://github.com/dolthub/doltlite/commit/02cfa2ca43614b7de8004629bb2033128f0e36bf)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/47078108759)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 1.15× | 1.4% | **PASS** |
| Writes | 1.66× | 1.3% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.91× | 1.7% | **PASS** |
| Writes | 1.30× | 1.8% | **PASS** |
| Autocommit writes | 2.06× | 3.7% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 1.17× | 2.1% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 1.14× | 1.6% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 1.11× | 1.2% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 1.19× | 1.1% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.64× | 1.7% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.76× | 1.7% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.65× | 1.6% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.60× | 1.0% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.83× | 2.2% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.84× | 1.8% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.96× | 2.2% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 1.02× | 1.0% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 1.24× | 1.8% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 1.17× | 3.7% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 1.41× | 1.7% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 1.37× | 1.6% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 1.05× | 2.7% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 1.09× | 1.3% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 1.06× | 1.5% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 1.13× | 1.1% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 2.05× | 5.0% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.99× | 3.8% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 2.10× | 1.4% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 2.09× | 2.9% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.41ms | 29.88ms | 1.2× | 2.1% | PASS |
| mem_reads | `oltp_range_select` | 11.73ms | 13.00ms | 1.1× | 4.6% | PASS |
| mem_reads | `oltp_sum_range` | 10.06ms | 11.82ms | 1.2× | 2.5% | PASS |
| mem_reads | `oltp_order_range` | 2.79ms | 3.26ms | 1.2× | 3.7% | PASS |
| mem_reads | `oltp_distinct_range` | 3.77ms | 4.42ms | 1.2× | 3.3% | PASS |
| mem_reads | `oltp_index_scan` | 3.89ms | 5.31ms | 1.4× | 2.4% | PASS |
| mem_reads | `select_random_points` | 13.12ms | 11.74ms | 0.9× | 3.0% | PASS |
| mem_reads | `select_random_ranges` | 4.61ms | 5.11ms | 1.1× | 1.8% | PASS |
| mem_reads | `covering_index_scan` | 8.13ms | 11.92ms | 1.5× | 1.8% | PASS |
| mem_reads | `groupby_scan` | 30.17ms | 32.69ms | 1.1× | 1.2% | PASS |
| mem_reads | `index_join` | 5.86ms | 8.36ms | 1.4× | 1.9% | PASS |
| mem_reads | `index_join_scan` | 3.27ms | 5.51ms | 1.7× | 2.5% | PASS |
| mem_reads | `types_table_scan` | 1.06s | 772.84ms | 0.7× | 1.1% | PASS |
| mem_reads | `table_scan` | 1.16s | 903.45ms | 0.8× | 1.2% | PASS |
| mem_reads | `oltp_read_only` | 102.87ms | 120.23ms | 1.2× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 180.51ms | 275.15ms | 1.5× | 1.3% | PASS |
| mem_writes | `oltp_insert` | 15.45ms | 26.63ms | 1.7× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 51.19ms | 93.39ms | 1.8× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 36.96ms | 57.89ms | 1.6× | 2.3% | PASS |
| mem_writes | `oltp_delete_insert` | 46.61ms | 77.02ms | 1.7× | 1.5% | PASS |
| mem_writes | `oltp_write_only` | 23.15ms | 46.21ms | 2.0× | 1.9% | PASS |
| mem_writes | `types_delete_insert` | 26.13ms | 33.45ms | 1.3× | 2.1% | PASS |
| mem_writes | `oltp_read_write` | 72.68ms | 112.00ms | 1.5× | 2.2% | PASS |
| file_reads | `oltp_point_select` | 90.54ms | 47.33ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 19.83ms | 15.62ms | 0.8× | 3.4% | PASS |
| file_reads | `oltp_sum_range` | 17.93ms | 14.28ms | 0.8× | 2.3% | PASS |
| file_reads | `oltp_order_range` | 4.11ms | 3.85ms | 0.9× | 3.0% | PASS |
| file_reads | `oltp_distinct_range` | 5.25ms | 5.04ms | 1.0× | 4.6% | PASS |
| file_reads | `oltp_index_scan` | 10.87ms | 7.59ms | 0.7× | 1.7% | PASS |
| file_reads | `select_random_points` | 21.53ms | 13.92ms | 0.6× | 3.4% | PASS |
| file_reads | `select_random_ranges` | 11.72ms | 7.16ms | 0.6× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 15.46ms | 14.01ms | 0.9× | 2.2% | PASS |
| file_reads | `groupby_scan` | 32.69ms | 34.23ms | 1.0× | 2.4% | PASS |
| file_reads | `index_join` | 9.80ms | 10.02ms | 1.0× | 2.0% | PASS |
| file_reads | `index_join_scan` | 4.51ms | 6.04ms | 1.3× | 3.5% | PASS |
| file_reads | `types_table_scan` | 1.08s | 774.63ms | 0.7× | 1.5% | PASS |
| file_reads | `table_scan` | 1.21s | 909.64ms | 0.8× | 2.2% | PASS |
| file_reads | `oltp_read_only` | 208.80ms | 148.85ms | 0.7× | 1.4% | PASS |
| file_writes | `oltp_bulk_insert` | 195.95ms | 287.69ms | 1.5× | 1.2% | PASS |
| file_writes | `oltp_insert` | 22.39ms | 30.71ms | 1.4× | 2.4% | PASS |
| file_writes | `oltp_update_index` | 79.85ms | 109.23ms | 1.4× | 1.2% | PASS |
| file_writes | `oltp_update_non_index` | 59.93ms | 64.52ms | 1.1× | 2.3% | PASS |
| file_writes | `oltp_delete_insert` | 69.44ms | 84.86ms | 1.2× | 1.9% | PASS |
| file_writes | `oltp_write_only` | 45.69ms | 56.92ms | 1.2× | 1.8% | PASS |
| file_writes | `types_delete_insert` | 40.90ms | 40.16ms | 1.0× | 1.7% | PASS |
| file_writes | `oltp_read_write` | 96.24ms | 118.44ms | 1.2× | 2.0% | PASS |
| ac_reads | `oltp_point_select` | 47.04ms | 47.11ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 15.21ms | 15.43ms | 1.0× | 2.8% | PASS |
| ac_reads | `oltp_sum_range` | 13.20ms | 13.91ms | 1.1× | 2.7% | PASS |
| ac_reads | `oltp_order_range` | 3.54ms | 3.65ms | 1.0× | 3.9% | PASS |
| ac_reads | `oltp_distinct_range` | 4.74ms | 4.84ms | 1.0× | 3.9% | PASS |
| ac_reads | `oltp_index_scan` | 6.66ms | 7.54ms | 1.1× | 1.2% | PASS |
| ac_reads | `select_random_points` | 16.61ms | 13.77ms | 0.8× | 3.0% | PASS |
| ac_reads | `select_random_ranges` | 7.15ms | 7.05ms | 1.0× | 1.6% | PASS |
| ac_reads | `covering_index_scan` | 11.03ms | 14.11ms | 1.3× | 2.9% | PASS |
| ac_reads | `groupby_scan` | 32.36ms | 34.56ms | 1.1× | 3.2% | PASS |
| ac_reads | `index_join` | 7.68ms | 10.08ms | 1.3× | 1.9% | PASS |
| ac_reads | `index_join_scan` | 4.09ms | 6.00ms | 1.5× | 3.6% | PASS |
| ac_reads | `types_table_scan` | 1.06s | 785.30ms | 0.7× | 1.1% | PASS |
| ac_reads | `table_scan` | 1.17s | 894.93ms | 0.8× | 1.4% | PASS |
| ac_reads | `oltp_read_only` | 137.74ms | 147.65ms | 1.1× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 19.94ms | 32.97ms | 1.7× | 5.1% | PASS |
| ac_writes | `oltp_insert_ac` | 23.91ms | 46.99ms | 2.0× | 6.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 24.89ms | 63.43ms | 2.5× | 4.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.71ms | 41.03ms | 1.9× | 4.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.04ms | 51.05ms | 2.3× | 4.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.01ms | 49.16ms | 2.1× | 6.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.01ms | 40.48ms | 1.9× | 5.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 28.66ms | 57.79ms | 2.0× | 4.9% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 34.71ms | 39.10ms | 1.1× | 2.0% | PASS |
| mem_reads | `oltp_range_select` | 15.82ms | 17.13ms | 1.1× | 1.9% | PASS |
| mem_reads | `oltp_sum_range` | 14.40ms | 15.94ms | 1.1× | 1.9% | PASS |
| mem_reads | `oltp_order_range` | 3.09ms | 3.49ms | 1.1× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 4.14ms | 4.55ms | 1.1× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.88ms | 6.18ms | 1.6× | 1.5% | PASS |
| mem_reads | `select_random_points` | 20.97ms | 21.46ms | 1.0× | 1.1% | PASS |
| mem_reads | `select_random_ranges` | 6.33ms | 6.84ms | 1.1× | 1.6% | PASS |
| mem_reads | `covering_index_scan` | 7.76ms | 11.70ms | 1.5× | 1.0% | PASS |
| mem_reads | `groupby_scan` | 33.40ms | 36.22ms | 1.1× | 1.0% | PASS |
| mem_reads | `index_join` | 10.02ms | 9.57ms | 1.0× | 1.4% | PASS |
| mem_reads | `index_join_scan` | 3.58ms | 6.07ms | 1.7× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 1.22s | 939.26ms | 0.8× | 2.8% | PASS |
| mem_reads | `table_scan` | 1.28s | 1.04s | 0.8× | 2.4% | PASS |
| mem_reads | `oltp_read_only` | 144.45ms | 152.48ms | 1.1× | 3.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 241.44ms | 344.77ms | 1.4× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 18.16ms | 38.96ms | 2.1× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 68.23ms | 140.15ms | 2.1× | 2.6% | PASS |
| mem_writes | `oltp_update_non_index` | 50.98ms | 86.14ms | 1.7× | 2.5% | PASS |
| mem_writes | `oltp_delete_insert` | 55.36ms | 102.19ms | 1.8× | 1.8% | PASS |
| mem_writes | `oltp_write_only` | 28.54ms | 60.42ms | 2.1× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 39.50ms | 52.14ms | 1.3× | 1.8% | PASS |
| mem_writes | `oltp_read_write` | 97.73ms | 142.77ms | 1.5× | 1.7% | PASS |
| file_reads | `oltp_point_select` | 102.34ms | 57.34ms | 0.6× | 1.6% | PASS |
| file_reads | `oltp_range_select` | 25.97ms | 20.64ms | 0.8× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 23.30ms | 18.57ms | 0.8× | 3.1% | PASS |
| file_reads | `oltp_order_range` | 4.14ms | 3.83ms | 0.9× | 1.8% | PASS |
| file_reads | `oltp_distinct_range` | 5.22ms | 4.93ms | 0.9× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 10.96ms | 8.56ms | 0.8× | 2.0% | PASS |
| file_reads | `select_random_points` | 36.49ms | 27.10ms | 0.7× | 2.6% | PASS |
| file_reads | `select_random_ranges` | 14.53ms | 9.21ms | 0.6× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 15.75ms | 14.70ms | 0.9× | 1.4% | PASS |
| file_reads | `groupby_scan` | 36.10ms | 37.73ms | 1.0× | 0.8% | PASS |
| file_reads | `index_join` | 16.82ms | 12.69ms | 0.8× | 4.0% | PASS |
| file_reads | `index_join_scan` | 4.90ms | 6.70ms | 1.4× | 3.0% | PASS |
| file_reads | `types_table_scan` | 1.17s | 928.48ms | 0.8× | 2.2% | PASS |
| file_reads | `table_scan` | 1.28s | 1.04s | 0.8× | 3.0% | PASS |
| file_reads | `oltp_read_only` | 241.12ms | 180.15ms | 0.7× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 266.60ms | 359.45ms | 1.3× | 1.0% | PASS |
| file_writes | `oltp_insert` | 25.86ms | 44.64ms | 1.7× | 2.0% | PASS |
| file_writes | `oltp_update_index` | 135.35ms | 159.48ms | 1.2× | 6.9% | PASS |
| file_writes | `oltp_update_non_index` | 100.89ms | 100.68ms | 1.0× | 13.8% | PASS |
| file_writes | `oltp_delete_insert` | 94.10ms | 117.97ms | 1.3× | 1.6% | PASS |
| file_writes | `oltp_write_only` | 88.69ms | 73.49ms | 0.8× | 7.1% | PASS |
| file_writes | `types_delete_insert` | 70.14ms | 63.35ms | 0.9× | 1.8% | PASS |
| file_writes | `oltp_read_write` | 142.53ms | 155.53ms | 1.1× | 5.4% | PASS |
| ac_reads | `oltp_point_select` | 57.03ms | 56.50ms | 1.0× | 1.3% | PASS |
| ac_reads | `oltp_range_select` | 18.49ms | 19.24ms | 1.0× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 17.13ms | 18.07ms | 1.1× | 1.3% | PASS |
| ac_reads | `oltp_order_range` | 3.47ms | 3.83ms | 1.1× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 4.50ms | 4.86ms | 1.1× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 6.24ms | 8.44ms | 1.4× | 1.5% | PASS |
| ac_reads | `select_random_points` | 24.48ms | 24.21ms | 1.0× | 2.0% | PASS |
| ac_reads | `select_random_ranges` | 8.83ms | 8.86ms | 1.0× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 10.09ms | 13.98ms | 1.4× | 1.3% | PASS |
| ac_reads | `groupby_scan` | 33.85ms | 36.55ms | 1.1× | 0.6% | PASS |
| ac_reads | `index_join` | 11.78ms | 11.51ms | 1.0× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 4.11ms | 6.53ms | 1.6× | 1.0% | PASS |
| ac_reads | `types_table_scan` | 1.07s | 899.81ms | 0.8× | 0.5% | PASS |
| ac_reads | `table_scan` | 1.19s | 1.02s | 0.9× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 167.86ms | 175.74ms | 1.0× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.11ms | 34.18ms | 1.5× | 3.8% | PASS |
| ac_writes | `oltp_insert_ac` | 24.20ms | 43.72ms | 1.8× | 3.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.65ms | 65.68ms | 2.6× | 3.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.89ms | 40.17ms | 1.9× | 3.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.03ms | 54.80ms | 2.2× | 4.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.07ms | 51.33ms | 2.1× | 3.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.70ms | 40.54ms | 1.8× | 4.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.90ms | 59.80ms | 2.0× | 3.9% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 23.79ms | 24.10ms | 1.0× | 1.3% | PASS |
| mem_reads | `oltp_range_select` | 11.23ms | 11.76ms | 1.0× | 1.3% | PASS |
| mem_reads | `oltp_sum_range` | 11.01ms | 11.17ms | 1.0× | 1.0% | PASS |
| mem_reads | `oltp_order_range` | 2.33ms | 2.49ms | 1.1× | 0.9% | PASS |
| mem_reads | `oltp_distinct_range` | 2.98ms | 3.18ms | 1.1× | 0.7% | PASS |
| mem_reads | `oltp_index_scan` | 2.82ms | 4.41ms | 1.6× | 2.2% | PASS |
| mem_reads | `select_random_points` | 16.81ms | 16.11ms | 1.0× | 1.4% | PASS |
| mem_reads | `select_random_ranges` | 4.57ms | 4.37ms | 1.0× | 1.2% | PASS |
| mem_reads | `covering_index_scan` | 4.90ms | 7.35ms | 1.5× | 0.7% | PASS |
| mem_reads | `groupby_scan` | 22.85ms | 24.64ms | 1.1× | 0.3% | PASS |
| mem_reads | `index_join` | 7.18ms | 6.96ms | 1.0× | 4.1% | PASS |
| mem_reads | `index_join_scan` | 2.19ms | 3.90ms | 1.8× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 759.83ms | 595.97ms | 0.8× | 0.3% | PASS |
| mem_reads | `table_scan` | 841.79ms | 658.33ms | 0.8× | 1.0% | PASS |
| mem_reads | `oltp_read_only` | 87.69ms | 94.24ms | 1.1× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 142.86ms | 191.07ms | 1.3× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 11.60ms | 22.68ms | 2.0× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 42.18ms | 82.34ms | 2.0× | 2.3% | PASS |
| mem_writes | `oltp_update_non_index` | 30.91ms | 50.56ms | 1.6× | 2.0% | PASS |
| mem_writes | `oltp_delete_insert` | 35.25ms | 60.95ms | 1.7× | 1.7% | PASS |
| mem_writes | `oltp_write_only` | 18.06ms | 35.12ms | 1.9× | 2.2% | PASS |
| mem_writes | `types_delete_insert` | 24.71ms | 30.14ms | 1.2× | 1.5% | PASS |
| mem_writes | `oltp_read_write` | 58.54ms | 83.69ms | 1.4× | 1.3% | PASS |
| file_reads | `oltp_point_select` | 43.52ms | 27.45ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_range_select` | 11.73ms | 11.69ms | 1.0× | 3.5% | PASS |
| file_reads | `oltp_sum_range` | 11.95ms | 10.95ms | 0.9× | 3.9% | PASS |
| file_reads | `oltp_order_range` | 2.41ms | 2.43ms | 1.0× | 2.2% | PASS |
| file_reads | `oltp_distinct_range` | 3.02ms | 3.11ms | 1.0× | 2.1% | PASS |
| file_reads | `oltp_index_scan` | 4.71ms | 4.40ms | 0.9× | 2.3% | PASS |
| file_reads | `select_random_points` | 17.64ms | 15.12ms | 0.9× | 3.4% | PASS |
| file_reads | `select_random_ranges` | 6.11ms | 4.54ms | 0.7× | 3.6% | PASS |
| file_reads | `covering_index_scan` | 6.95ms | 7.64ms | 1.1× | 0.5% | PASS |
| file_reads | `groupby_scan` | 22.91ms | 24.57ms | 1.1× | 0.5% | PASS |
| file_reads | `index_join` | 10.12ms | 7.87ms | 0.8× | 2.6% | PASS |
| file_reads | `index_join_scan` | 2.80ms | 5.16ms | 1.8× | 2.6% | PASS |
| file_reads | `types_table_scan` | 760.21ms | 595.46ms | 0.8× | 0.4% | PASS |
| file_reads | `table_scan` | 862.97ms | 659.71ms | 0.8× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 114.84ms | 100.95ms | 0.9× | 1.2% | PASS |
| file_writes | `oltp_bulk_insert` | 154.72ms | 200.75ms | 1.3× | 1.1% | PASS |
| file_writes | `oltp_insert` | 14.68ms | 26.18ms | 1.8× | 1.7% | PASS |
| file_writes | `oltp_update_index` | 56.20ms | 92.12ms | 1.6× | 2.3% | PASS |
| file_writes | `oltp_update_non_index` | 42.69ms | 59.32ms | 1.4× | 2.1% | PASS |
| file_writes | `oltp_delete_insert` | 50.34ms | 71.40ms | 1.4× | 1.5% | PASS |
| file_writes | `oltp_write_only` | 31.86ms | 45.53ms | 1.4× | 1.5% | PASS |
| file_writes | `types_delete_insert` | 37.09ms | 36.80ms | 1.0× | 3.1% | PASS |
| file_writes | `oltp_read_write` | 76.79ms | 98.35ms | 1.3× | 1.8% | PASS |
| ac_reads | `oltp_point_select` | 30.87ms | 28.80ms | 0.9× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 11.80ms | 12.25ms | 1.0× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 11.68ms | 11.69ms | 1.0× | 1.6% | PASS |
| ac_reads | `oltp_order_range` | 2.43ms | 2.54ms | 1.0× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 2.88ms | 3.11ms | 1.1× | 2.4% | PASS |
| ac_reads | `oltp_index_scan` | 3.33ms | 4.37ms | 1.3× | 3.0% | PASS |
| ac_reads | `select_random_points` | 17.09ms | 15.16ms | 0.9× | 2.2% | PASS |
| ac_reads | `select_random_ranges` | 5.00ms | 4.51ms | 0.9× | 3.8% | PASS |
| ac_reads | `covering_index_scan` | 5.57ms | 7.62ms | 1.4× | 0.5% | PASS |
| ac_reads | `groupby_scan` | 22.74ms | 24.35ms | 1.1× | 0.6% | PASS |
| ac_reads | `index_join` | 8.49ms | 7.37ms | 0.9× | 4.4% | PASS |
| ac_reads | `index_join_scan` | 2.42ms | 4.28ms | 1.8× | 2.7% | PASS |
| ac_reads | `types_table_scan` | 760.48ms | 596.18ms | 0.8× | 0.4% | PASS |
| ac_reads | `table_scan` | 864.66ms | 660.12ms | 0.8× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 98.96ms | 102.06ms | 1.0× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.15ms | 12.65ms | 1.4× | 0.6% | PASS |
| ac_writes | `oltp_insert_ac` | 10.18ms | 22.09ms | 2.2× | 2.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.49ms | 30.47ms | 2.9× | 1.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.90ms | 16.53ms | 1.9× | 1.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.98ms | 23.27ms | 2.3× | 2.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.77ms | 22.39ms | 2.3× | 0.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.12ms | 16.46ms | 1.8× | 1.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.76ms | 26.55ms | 2.1× | 1.9% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 20.99ms | 23.95ms | 1.1× | 0.8% | PASS |
| mem_reads | `oltp_range_select` | 13.57ms | 16.24ms | 1.2× | 1.1% | PASS |
| mem_reads | `oltp_sum_range` | 12.63ms | 14.80ms | 1.2× | 2.9% | PASS |
| mem_reads | `oltp_order_range` | 2.51ms | 2.87ms | 1.1× | 2.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.20ms | 3.60ms | 1.1× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 3.21ms | 4.31ms | 1.3× | 1.8% | PASS |
| mem_reads | `select_random_points` | 20.27ms | 21.03ms | 1.0× | 0.9% | PASS |
| mem_reads | `select_random_ranges` | 5.14ms | 6.09ms | 1.2× | 0.9% | PASS |
| mem_reads | `covering_index_scan` | 4.90ms | 7.45ms | 1.5× | 0.9% | PASS |
| mem_reads | `groupby_scan` | 24.52ms | 28.46ms | 1.2× | 0.3% | PASS |
| mem_reads | `index_join` | 5.88ms | 8.49ms | 1.4× | 1.1% | PASS |
| mem_reads | `index_join_scan` | 2.92ms | 5.02ms | 1.7× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 770.53ms | 572.00ms | 0.7× | 0.3% | PASS |
| mem_reads | `table_scan` | 903.30ms | 660.04ms | 0.7× | 2.8% | PASS |
| mem_reads | `oltp_read_only` | 101.04ms | 117.78ms | 1.2× | 1.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 151.24ms | 192.12ms | 1.3× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 12.40ms | 20.76ms | 1.7× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 46.74ms | 84.86ms | 1.8× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 33.94ms | 52.67ms | 1.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 34.53ms | 60.71ms | 1.8× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 19.07ms | 35.54ms | 1.9× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 21.66ms | 31.49ms | 1.5× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 68.03ms | 99.24ms | 1.5× | 0.9% | PASS |
| file_reads | `oltp_point_select` | 43.06ms | 29.83ms | 0.7× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 16.05ms | 17.08ms | 1.1× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 15.79ms | 15.81ms | 1.0× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 2.85ms | 3.05ms | 1.1× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 3.56ms | 3.76ms | 1.1× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 5.45ms | 5.21ms | 1.0× | 1.3% | PASS |
| file_reads | `select_random_points` | 23.71ms | 22.93ms | 1.0× | 1.0% | PASS |
| file_reads | `select_random_ranges` | 7.37ms | 6.78ms | 0.9× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 7.03ms | 8.00ms | 1.1× | 0.7% | PASS |
| file_reads | `groupby_scan` | 24.62ms | 28.46ms | 1.2× | 0.5% | PASS |
| file_reads | `index_join` | 7.12ms | 8.64ms | 1.2× | 1.0% | PASS |
| file_reads | `index_join_scan` | 3.18ms | 5.11ms | 1.6× | 2.4% | PASS |
| file_reads | `types_table_scan` | 771.57ms | 571.79ms | 0.7× | 0.4% | PASS |
| file_reads | `table_scan` | 899.57ms | 656.01ms | 0.7× | 3.0% | PASS |
| file_reads | `oltp_read_only` | 128.57ms | 123.98ms | 1.0× | 1.6% | PASS |
| file_writes | `oltp_bulk_insert` | 161.96ms | 201.95ms | 1.2× | 0.7% | PASS |
| file_writes | `oltp_insert` | 16.02ms | 24.79ms | 1.5× | 1.4% | PASS |
| file_writes | `oltp_update_index` | 61.21ms | 92.42ms | 1.5× | 1.5% | PASS |
| file_writes | `oltp_update_non_index` | 46.09ms | 57.20ms | 1.2× | 1.8% | PASS |
| file_writes | `oltp_delete_insert` | 46.46ms | 66.43ms | 1.4× | 1.7% | PASS |
| file_writes | `oltp_write_only` | 29.59ms | 41.95ms | 1.4× | 2.1% | PASS |
| file_writes | `types_delete_insert` | 29.99ms | 37.43ms | 1.2× | 2.0% | PASS |
| file_writes | `oltp_read_write` | 81.05ms | 107.08ms | 1.3× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 29.40ms | 30.04ms | 1.0× | 0.6% | PASS |
| ac_reads | `oltp_range_select` | 15.46ms | 17.27ms | 1.1× | 1.1% | PASS |
| ac_reads | `oltp_sum_range` | 14.95ms | 15.94ms | 1.1× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 2.77ms | 3.02ms | 1.1× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 3.42ms | 3.74ms | 1.1× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 4.08ms | 4.99ms | 1.2× | 1.7% | PASS |
| ac_reads | `select_random_points` | 21.83ms | 22.47ms | 1.0× | 0.8% | PASS |
| ac_reads | `select_random_ranges` | 5.95ms | 6.71ms | 1.1× | 1.1% | PASS |
| ac_reads | `covering_index_scan` | 5.68ms | 8.00ms | 1.4× | 0.6% | PASS |
| ac_reads | `groupby_scan` | 24.64ms | 28.59ms | 1.2× | 0.5% | PASS |
| ac_reads | `index_join` | 6.48ms | 8.82ms | 1.4× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 3.14ms | 5.14ms | 1.6× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 771.37ms | 571.41ms | 0.7× | 0.4% | PASS |
| ac_reads | `table_scan` | 870.57ms | 658.24ms | 0.8× | 0.9% | PASS |
| ac_reads | `oltp_read_only` | 108.74ms | 123.86ms | 1.1× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.26ms | 13.52ms | 1.5× | 5.2% | PASS |
| ac_writes | `oltp_insert_ac` | 11.16ms | 22.76ms | 2.0× | 5.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 11.03ms | 29.84ms | 2.7× | 3.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.87ms | 16.57ms | 1.9× | 2.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.67ms | 22.96ms | 2.4× | 1.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.81ms | 22.24ms | 2.3× | 3.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.43ms | 16.94ms | 2.0× | 2.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.90ms | 26.81ms | 2.1× | 1.6% | PASS |

</details>

</details>

## Version-control latency

Wall time: 6m 35s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 25.09ms | 38.00ms | 66.0% | 0.5% | PASS |
| `status_dirty_many_tables` | 27.65ms | 42.00ms | 65.8% | 0.4% | PASS |
| `diff_regular_working_one_table` | 23.79ms | 33.00ms | 72.1% | 0.5% | PASS |
| `diff_regular_working_many_tables` | 31.84ms | 50.00ms | 63.7% | 0.4% | PASS |
| `diff_stat_working_many_tables` | 31.92ms | 48.00ms | 66.5% | 0.6% | PASS |
| `diff_schema_working_many_tables` | 32.17ms | 48.00ms | 67.0% | 0.5% | PASS |
| `branch_list_many_branches` | 18.21ms | 25.00ms | 72.8% | 0.6% | PASS |
| `branch_create_delete` | 21.91ms | 27.00ms | 81.1% | 1.7% | PASS |
| `at_literal_deep_history` | 19.68ms | 28.00ms | 70.3% | 0.6% | PASS |
| `diff_literal_deep_history` | 19.68ms | 28.00ms | 70.3% | 0.6% | PASS |
| `history_literal_deep_history` | 20.78ms | 30.00ms | 69.3% | 0.7% | PASS |
| `checkout_branch_clean` | 25.45ms | 43.00ms | 59.2% | 0.7% | PASS |
| `merge_data_no_conflicts` | 22.02ms | 33.00ms | 66.7% | 0.7% | PASS |
| `merge_data_secondary_index` | 738.70ms | 944.00ms | 78.3% | 0.5% | PASS |
| `merge_schema_no_conflicts` | 17.29ms | 24.00ms | 72.1% | 1.0% | PASS |
| `merge_data_conflicts` | 24.53ms | 33.00ms | 74.3% | 0.5% | PASS |
| `merge_data_conflicts_with_resolve` | 25.70ms | 34.00ms | 75.6% | 0.7% | PASS |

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

candidate: 02cfa2c.

Fixture file bytes: base 107,968,301; delta 115,879,032.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 414.039 | 412.071–526.353 | 31.893 | 241.52 | 107968301 |
| push_initial | candidate | 745.314 | 739.900–873.048 | 367.659 | 134.17 | 107956807 |
| clone_initial | candidate | 828.163 | 805.277–836.188 | 292.751 | 120.75 | 108475105 |
| push_noop | candidate | 0.550 | 0.506–0.581 | 0.298 | — | 0 |
| fetch_noop | candidate | 0.126 | 0.124–0.136 | 0.128 | — | 0 |
| push_incremental | candidate | 84.869 | 82.584–104.208 | 56.210 | 11.78 | 7909775 |
| fetch_incremental | candidate | 89.232 | 85.254–257.955 | 58.643 | 11.21 | 7910084 |
| pull_fast_forward | candidate | 90.449 | 86.449–93.366 | 58.952 | 11.06 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 90.60 | 242.599 | 175.875 | 19354 | 3091 |
| clone_initial | candidate | 92.42 | 110.421 | 110.833 | 3038 | 2353 |
| push_noop | candidate | 42.82 | 0.075 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 42.82 | 0.068 | 0.000 | 22 | 0 |
| push_incremental | candidate | 42.82 | 10.738 | 7.910 | 1374 | 125 |
| fetch_incremental | candidate | 42.82 | 26.495 | 7.910 | 7019 | 124 |
| pull_fast_forward | candidate | 42.82 | 26.498 | 8.959 | 7036 | 142 |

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

candidate: 02cfa2c.

Fixture file bytes: base 1,087,718,066; delta 1,103,525,194.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2669.498 | 2652.838–2674.578 | 389.188 | 374.60 | 1087718066 |
| push_initial | candidate | 8223.783 | 8183.333–8267.494 | 5467.058 | 121.60 | 1079566310 |
| clone_initial | candidate | 4314.252 | 4310.810–4331.769 | 4026.937 | 231.79 | 1102407396 |
| push_noop | candidate | 0.853 | 0.684–0.870 | 0.368 | — | 0 |
| fetch_noop | candidate | 0.167 | 0.156–0.185 | 0.169 | — | 0 |
| push_incremental | candidate | 370.235 | 369.062–371.807 | 364.853 | 2.70 | 15806003 |
| fetch_incremental | candidate | 304.894 | 302.874–307.671 | 298.852 | 3.28 | 15806513 |
| pull_fast_forward | candidate | 308.712 | 304.801–309.981 | 301.422 | 3.24 | 15807273 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 136.17 | 3097.967 | 2094.295 | 278716 | 35902 |
| clone_initial | candidate | 141.86 | 1123.245 | 1133.868 | 35284 | 32259 |
| push_noop | candidate | 45.35 | 0.078 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 45.35 | 0.069 | 0.000 | 22 | 0 |
| push_incremental | candidate | 56.28 | 46.186 | 15.928 | 9980 | 313 |
| fetch_incremental | candidate | 50.46 | 61.767 | 15.928 | 13782 | 313 |
| pull_fast_forward | candidate | 50.43 | 61.770 | 16.978 | 13799 | 331 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
