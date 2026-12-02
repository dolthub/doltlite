# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-02 11:27 UTC
>
> Commit: [`899bac1f64b70cf58f85838b540328228b8f6d32`](https://github.com/dolthub/doltlite/commit/899bac1f64b70cf58f85838b540328228b8f6d32)
>
> Runner: ubuntu24 20261122.23.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/46853120317)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 1.13× | 1.6% | **PASS** |
| Writes | 1.66× | 1.3% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.84× | 1.3% | **PASS** |
| Writes | 1.21× | 1.9% | **PASS** |
| Autocommit writes | 2.20× | 5.5% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 1.18× | 2.3% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 1.05× | 1.7% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 1.16× | 1.5% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 1.13× | 1.3% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.62× | 2.2% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.63× | 1.6% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.77× | 1.2% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.60× | 1.0% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.85× | 1.5% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.79× | 1.1% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.88× | 2.0% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.85× | 1.0% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 1.25× | 1.7% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 1.01× | 5.6% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 1.32× | 1.7% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 1.26× | 1.3% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 1.09× | 1.4% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.98× | 1.1% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 1.09× | 1.6% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 1.05× | 1.2% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 2.01× | 5.0% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 2.47× | 21.1% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 2.04× | 3.9% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 2.27× | 6.3% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 25.61ms | 30.36ms | 1.2× | 2.4% | PASS |
| mem_reads | `oltp_range_select` | 11.23ms | 12.56ms | 1.1× | 2.8% | PASS |
| mem_reads | `oltp_sum_range` | 10.03ms | 12.15ms | 1.2× | 1.6% | PASS |
| mem_reads | `oltp_order_range` | 2.66ms | 3.08ms | 1.2× | 2.6% | PASS |
| mem_reads | `oltp_distinct_range` | 3.58ms | 4.04ms | 1.1× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 3.69ms | 5.12ms | 1.4× | 1.8% | PASS |
| mem_reads | `select_random_points` | 11.98ms | 11.38ms | 1.0× | 2.1% | PASS |
| mem_reads | `select_random_ranges` | 4.57ms | 5.03ms | 1.1× | 2.5% | PASS |
| mem_reads | `covering_index_scan` | 7.69ms | 11.26ms | 1.5× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 29.90ms | 32.25ms | 1.1× | 0.8% | PASS |
| mem_reads | `index_join` | 5.84ms | 8.40ms | 1.4× | 2.5% | PASS |
| mem_reads | `index_join_scan` | 3.30ms | 5.67ms | 1.7× | 3.7% | PASS |
| mem_reads | `types_table_scan` | 1.08s | 768.80ms | 0.7× | 1.2% | PASS |
| mem_reads | `table_scan` | 1.20s | 949.15ms | 0.8× | 2.3% | PASS |
| mem_reads | `oltp_read_only` | 106.63ms | 122.23ms | 1.1× | 2.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 180.83ms | 273.42ms | 1.5× | 1.1% | PASS |
| mem_writes | `oltp_insert` | 15.50ms | 26.58ms | 1.7× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 52.17ms | 93.87ms | 1.8× | 2.2% | PASS |
| mem_writes | `oltp_update_non_index` | 36.65ms | 57.02ms | 1.6× | 2.5% | PASS |
| mem_writes | `oltp_delete_insert` | 47.07ms | 76.33ms | 1.6× | 2.2% | PASS |
| mem_writes | `oltp_write_only` | 22.77ms | 45.12ms | 2.0× | 1.9% | PASS |
| mem_writes | `types_delete_insert` | 25.45ms | 33.36ms | 1.3× | 2.8% | PASS |
| mem_writes | `oltp_read_write` | 71.70ms | 106.06ms | 1.5× | 2.8% | PASS |
| file_reads | `oltp_point_select` | 90.76ms | 47.38ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_range_select` | 18.29ms | 14.24ms | 0.8× | 2.6% | PASS |
| file_reads | `oltp_sum_range` | 17.19ms | 14.05ms | 0.8× | 1.5% | PASS |
| file_reads | `oltp_order_range` | 3.76ms | 3.46ms | 0.9× | 2.8% | PASS |
| file_reads | `oltp_distinct_range` | 4.73ms | 4.64ms | 1.0× | 3.7% | PASS |
| file_reads | `oltp_index_scan` | 10.81ms | 7.66ms | 0.7× | 1.5% | PASS |
| file_reads | `select_random_points` | 21.66ms | 14.18ms | 0.7× | 4.1% | PASS |
| file_reads | `select_random_ranges` | 11.60ms | 7.06ms | 0.6× | 1.2% | PASS |
| file_reads | `covering_index_scan` | 15.03ms | 13.70ms | 0.9× | 1.5% | PASS |
| file_reads | `groupby_scan` | 31.19ms | 33.02ms | 1.1× | 1.0% | PASS |
| file_reads | `index_join` | 9.73ms | 10.35ms | 1.1× | 2.2% | PASS |
| file_reads | `index_join_scan` | 4.31ms | 6.03ms | 1.4× | 3.0% | PASS |
| file_reads | `types_table_scan` | 1.05s | 761.11ms | 0.7× | 0.5% | PASS |
| file_reads | `table_scan` | 1.15s | 934.29ms | 0.8× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 193.93ms | 144.99ms | 0.7× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 195.18ms | 284.37ms | 1.5× | 1.2% | PASS |
| file_writes | `oltp_insert` | 21.89ms | 29.68ms | 1.4× | 2.3% | PASS |
| file_writes | `oltp_update_index` | 74.94ms | 103.40ms | 1.4× | 1.5% | PASS |
| file_writes | `oltp_update_non_index` | 56.66ms | 61.97ms | 1.1× | 1.6% | PASS |
| file_writes | `oltp_delete_insert` | 66.31ms | 81.75ms | 1.2× | 1.4% | PASS |
| file_writes | `oltp_write_only` | 43.37ms | 53.84ms | 1.2× | 1.8% | PASS |
| file_writes | `types_delete_insert` | 39.60ms | 38.86ms | 1.0× | 2.0% | PASS |
| file_writes | `oltp_read_write` | 94.23ms | 114.09ms | 1.2× | 2.2% | PASS |
| ac_reads | `oltp_point_select` | 45.56ms | 47.26ms | 1.0× | 1.4% | PASS |
| ac_reads | `oltp_range_select` | 13.19ms | 13.94ms | 1.1× | 2.0% | PASS |
| ac_reads | `oltp_sum_range` | 11.73ms | 13.67ms | 1.2× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 2.82ms | 3.15ms | 1.1× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.93ms | 4.32ms | 1.1× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 6.58ms | 7.51ms | 1.1× | 2.2% | PASS |
| ac_reads | `select_random_points` | 16.42ms | 14.06ms | 0.9× | 3.2% | PASS |
| ac_reads | `select_random_ranges` | 7.10ms | 6.99ms | 1.0× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 10.52ms | 13.57ms | 1.3× | 2.3% | PASS |
| ac_reads | `groupby_scan` | 30.41ms | 32.73ms | 1.1× | 0.9% | PASS |
| ac_reads | `index_join` | 7.50ms | 10.23ms | 1.4× | 2.3% | PASS |
| ac_reads | `index_join_scan` | 3.80ms | 6.03ms | 1.6× | 2.8% | PASS |
| ac_reads | `types_table_scan` | 1.09s | 768.43ms | 0.7× | 1.4% | PASS |
| ac_reads | `table_scan` | 1.20s | 946.20ms | 0.8× | 1.2% | PASS |
| ac_reads | `oltp_read_only` | 139.07ms | 146.97ms | 1.1× | 1.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 19.90ms | 33.03ms | 1.7× | 5.1% | PASS |
| ac_writes | `oltp_insert_ac` | 23.70ms | 45.65ms | 1.9× | 6.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 24.63ms | 59.94ms | 2.4× | 4.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.21ms | 39.82ms | 1.8× | 6.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.26ms | 49.17ms | 2.2× | 3.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 22.65ms | 48.12ms | 2.1× | 4.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.07ms | 40.28ms | 1.9× | 5.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 28.29ms | 55.94ms | 2.0× | 4.4% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 29.32ms | 29.64ms | 1.0× | 2.8% | PASS |
| mem_reads | `oltp_range_select` | 14.83ms | 12.86ms | 0.9× | 2.6% | PASS |
| mem_reads | `oltp_sum_range` | 13.55ms | 12.45ms | 0.9× | 2.7% | PASS |
| mem_reads | `oltp_order_range` | 2.90ms | 2.84ms | 1.0× | 1.7% | PASS |
| mem_reads | `oltp_distinct_range` | 3.65ms | 3.63ms | 1.0× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.26ms | 4.95ms | 1.5× | 1.2% | PASS |
| mem_reads | `select_random_points` | 19.01ms | 16.97ms | 0.9× | 3.6% | PASS |
| mem_reads | `select_random_ranges` | 5.64ms | 5.10ms | 0.9× | 2.2% | PASS |
| mem_reads | `covering_index_scan` | 6.17ms | 8.69ms | 1.4× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 30.41ms | 30.79ms | 1.0× | 1.0% | PASS |
| mem_reads | `index_join` | 9.31ms | 8.10ms | 0.9× | 3.7% | PASS |
| mem_reads | `index_join_scan` | 3.17ms | 5.37ms | 1.7× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 885.72ms | 735.01ms | 0.8× | 1.1% | PASS |
| mem_reads | `table_scan` | 1.01s | 811.01ms | 0.8× | 1.3% | PASS |
| mem_reads | `oltp_read_only` | 111.08ms | 110.49ms | 1.0× | 1.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 189.21ms | 259.54ms | 1.4× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 14.42ms | 30.35ms | 2.1× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 57.49ms | 110.63ms | 1.9× | 1.8% | PASS |
| mem_writes | `oltp_update_non_index` | 43.58ms | 67.54ms | 1.6× | 2.3% | PASS |
| mem_writes | `oltp_delete_insert` | 47.27ms | 80.02ms | 1.7× | 1.6% | PASS |
| mem_writes | `oltp_write_only` | 24.84ms | 47.38ms | 1.9× | 1.7% | PASS |
| mem_writes | `types_delete_insert` | 32.92ms | 38.16ms | 1.2× | 1.3% | PASS |
| mem_writes | `oltp_read_write` | 77.99ms | 105.47ms | 1.4× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 90.85ms | 45.21ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 21.52ms | 14.66ms | 0.7× | 1.8% | PASS |
| file_reads | `oltp_sum_range` | 19.62ms | 14.18ms | 0.7× | 1.1% | PASS |
| file_reads | `oltp_order_range` | 3.65ms | 3.09ms | 0.8× | 0.9% | PASS |
| file_reads | `oltp_distinct_range` | 4.43ms | 3.88ms | 0.9× | 0.9% | PASS |
| file_reads | `oltp_index_scan` | 9.82ms | 6.92ms | 0.7× | 1.0% | PASS |
| file_reads | `select_random_points` | 25.20ms | 18.70ms | 0.7× | 1.3% | PASS |
| file_reads | `select_random_ranges` | 12.16ms | 6.84ms | 0.6× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 12.77ms | 10.46ms | 0.8× | 0.7% | PASS |
| file_reads | `groupby_scan` | 30.62ms | 30.76ms | 1.0× | 0.9% | PASS |
| file_reads | `index_join` | 13.88ms | 9.73ms | 0.7× | 2.2% | PASS |
| file_reads | `index_join_scan` | 4.08ms | 6.12ms | 1.5× | 3.2% | PASS |
| file_reads | `types_table_scan` | 1.13s | 844.57ms | 0.7× | 1.1% | PASS |
| file_reads | `table_scan` | 1.01s | 808.88ms | 0.8× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 200.91ms | 133.58ms | 0.7× | 1.4% | PASS |
| file_writes | `oltp_bulk_insert` | 281.04ms | 341.79ms | 1.2× | 5.5% | PASS |
| file_writes | `oltp_insert` | 30.40ms | 56.10ms | 1.8× | 5.6% | PASS |
| file_writes | `oltp_update_index` | 186.64ms | 202.28ms | 1.1× | 5.2% | PASS |
| file_writes | `oltp_update_non_index` | 156.00ms | 133.54ms | 0.9× | 5.6% | PASS |
| file_writes | `oltp_delete_insert` | 202.09ms | 156.46ms | 0.8× | 12.3% | PASS |
| file_writes | `oltp_write_only` | 130.30ms | 108.49ms | 0.8× | 4.0% | PASS |
| file_writes | `types_delete_insert` | 158.82ms | 86.54ms | 0.5× | 8.5% | PASS |
| file_writes | `oltp_read_write` | 192.22ms | 169.53ms | 0.9× | 7.7% | PASS |
| ac_reads | `oltp_point_select` | 49.37ms | 45.27ms | 0.9× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 17.27ms | 14.60ms | 0.8× | 2.2% | PASS |
| ac_reads | `oltp_sum_range` | 15.80ms | 14.37ms | 0.9× | 1.9% | PASS |
| ac_reads | `oltp_order_range` | 3.29ms | 3.10ms | 0.9× | 0.9% | PASS |
| ac_reads | `oltp_distinct_range` | 4.00ms | 3.89ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_index_scan` | 5.76ms | 6.92ms | 1.2× | 1.1% | PASS |
| ac_reads | `select_random_points` | 21.36ms | 18.79ms | 0.9× | 1.6% | PASS |
| ac_reads | `select_random_ranges` | 8.11ms | 6.85ms | 0.8× | 0.9% | PASS |
| ac_reads | `covering_index_scan` | 8.58ms | 10.47ms | 1.2× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 29.77ms | 30.53ms | 1.0× | 0.7% | PASS |
| ac_reads | `index_join` | 11.30ms | 9.36ms | 0.8× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 3.60ms | 5.76ms | 1.6× | 1.3% | PASS |
| ac_reads | `types_table_scan` | 891.34ms | 738.16ms | 0.8× | 0.7% | PASS |
| ac_reads | `table_scan` | 1.13s | 835.87ms | 0.7× | 4.1% | PASS |
| ac_reads | `oltp_read_only` | 142.53ms | 134.09ms | 0.9× | 1.3% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 18.74ms | 31.36ms | 1.7× | 21.8% | PASS |
| ac_writes | `oltp_insert_ac` | 21.43ms | 49.29ms | 2.3× | 20.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 21.97ms | 81.75ms | 3.7× (paired 3.6×) | 30.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 19.42ms | 42.49ms | 2.2× | 13.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.44ms | 61.03ms | 2.7× | 17.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 21.73ms | 61.61ms | 2.8× | 25.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.03ms | 44.83ms | 2.1× | 31.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 28.15ms | 70.49ms | 2.5× | 17.9% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 33.68ms | 37.77ms | 1.1× | 1.5% | PASS |
| mem_reads | `oltp_range_select` | 15.14ms | 16.05ms | 1.1× | 1.5% | PASS |
| mem_reads | `oltp_sum_range` | 14.06ms | 15.64ms | 1.1× | 1.8% | PASS |
| mem_reads | `oltp_order_range` | 3.06ms | 3.47ms | 1.1× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 4.13ms | 4.58ms | 1.1× | 1.7% | PASS |
| mem_reads | `oltp_index_scan` | 3.85ms | 6.19ms | 1.6× | 1.5% | PASS |
| mem_reads | `select_random_points` | 20.29ms | 20.92ms | 1.0× | 2.6% | PASS |
| mem_reads | `select_random_ranges` | 6.18ms | 6.62ms | 1.1× | 2.0% | PASS |
| mem_reads | `covering_index_scan` | 7.76ms | 11.50ms | 1.5× | 0.9% | PASS |
| mem_reads | `groupby_scan` | 33.17ms | 35.95ms | 1.1× | 1.0% | PASS |
| mem_reads | `index_join` | 9.72ms | 9.89ms | 1.0× | 2.2% | PASS |
| mem_reads | `index_join_scan` | 3.60ms | 6.03ms | 1.7× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 1.06s | 892.26ms | 0.8× | 0.6% | PASS |
| mem_reads | `table_scan` | 1.16s | 1.07s | 0.9× | 0.4% | PASS |
| mem_reads | `oltp_read_only` | 130.16ms | 145.95ms | 1.1× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 242.95ms | 341.76ms | 1.4× | 1.1% | PASS |
| mem_writes | `oltp_insert` | 18.50ms | 38.66ms | 2.1× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 62.72ms | 131.07ms | 2.1× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 47.23ms | 81.39ms | 1.7× | 1.2% | PASS |
| mem_writes | `oltp_delete_insert` | 51.87ms | 98.36ms | 1.9× | 1.6% | PASS |
| mem_writes | `oltp_write_only` | 27.24ms | 58.04ms | 2.1× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 37.15ms | 49.57ms | 1.3× | 1.7% | PASS |
| mem_writes | `oltp_read_write` | 93.70ms | 138.00ms | 1.5× | 1.3% | PASS |
| file_reads | `oltp_point_select` | 99.96ms | 55.84ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_range_select` | 23.02ms | 18.43ms | 0.8× | 2.9% | PASS |
| file_reads | `oltp_sum_range` | 21.82ms | 18.25ms | 0.8× | 2.9% | PASS |
| file_reads | `oltp_order_range` | 4.05ms | 3.78ms | 0.9× | 2.5% | PASS |
| file_reads | `oltp_distinct_range` | 5.18ms | 4.88ms | 0.9× | 1.6% | PASS |
| file_reads | `oltp_index_scan` | 10.54ms | 8.46ms | 0.8× | 2.4% | PASS |
| file_reads | `select_random_points` | 28.82ms | 24.21ms | 0.8× | 2.3% | PASS |
| file_reads | `select_random_ranges` | 13.34ms | 8.74ms | 0.7× | 2.1% | PASS |
| file_reads | `covering_index_scan` | 14.59ms | 13.92ms | 1.0× | 1.0% | PASS |
| file_reads | `groupby_scan` | 34.18ms | 36.20ms | 1.1× | 0.8% | PASS |
| file_reads | `index_join` | 13.88ms | 11.94ms | 0.9× | 2.0% | PASS |
| file_reads | `index_join_scan` | 4.65ms | 6.50ms | 1.4× | 2.1% | PASS |
| file_reads | `types_table_scan` | 1.05s | 891.63ms | 0.8× | 0.5% | PASS |
| file_reads | `table_scan` | 1.16s | 1.06s | 0.9× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 232.30ms | 173.57ms | 0.7× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 265.03ms | 357.25ms | 1.3× | 1.0% | PASS |
| file_writes | `oltp_insert` | 25.58ms | 44.17ms | 1.7× | 2.6% | PASS |
| file_writes | `oltp_update_index` | 96.98ms | 152.26ms | 1.6× | 1.5% | PASS |
| file_writes | `oltp_update_non_index` | 89.21ms | 96.01ms | 1.1× | 11.1% | PASS |
| file_writes | `oltp_delete_insert` | 86.24ms | 115.39ms | 1.3× | 1.7% | PASS |
| file_writes | `oltp_write_only` | 56.30ms | 72.40ms | 1.3× | 1.7% | PASS |
| file_writes | `types_delete_insert` | 62.61ms | 60.35ms | 1.0× | 1.9% | PASS |
| file_writes | `oltp_read_write` | 125.76ms | 152.09ms | 1.2× | 1.1% | PASS |
| ac_reads | `oltp_point_select` | 56.71ms | 55.99ms | 1.0× | 1.7% | PASS |
| ac_reads | `oltp_range_select` | 18.54ms | 18.30ms | 1.0× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 17.29ms | 18.04ms | 1.0× | 1.9% | PASS |
| ac_reads | `oltp_order_range` | 3.59ms | 3.77ms | 1.0× | 2.1% | PASS |
| ac_reads | `oltp_distinct_range` | 4.65ms | 4.89ms | 1.1× | 1.6% | PASS |
| ac_reads | `oltp_index_scan` | 6.25ms | 8.46ms | 1.4× | 1.5% | PASS |
| ac_reads | `select_random_points` | 23.99ms | 24.28ms | 1.0× | 1.6% | PASS |
| ac_reads | `select_random_ranges` | 8.73ms | 8.69ms | 1.0× | 2.1% | PASS |
| ac_reads | `covering_index_scan` | 10.09ms | 13.84ms | 1.4× | 1.5% | PASS |
| ac_reads | `groupby_scan` | 33.66ms | 36.36ms | 1.1× | 0.7% | PASS |
| ac_reads | `index_join` | 11.58ms | 12.02ms | 1.0× | 2.2% | PASS |
| ac_reads | `index_join_scan` | 4.18ms | 6.55ms | 1.6× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 1.06s | 893.30ms | 0.8× | 0.5% | PASS |
| ac_reads | `table_scan` | 1.16s | 1.06s | 0.9× | 0.3% | PASS |
| ac_reads | `oltp_read_only` | 169.74ms | 174.22ms | 1.0× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 22.41ms | 32.54ms | 1.5× | 5.0% | PASS |
| ac_writes | `oltp_insert_ac` | 24.84ms | 51.15ms | 2.1× | 3.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 24.75ms | 64.95ms | 2.6× | 3.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.67ms | 41.80ms | 1.9× | 4.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.99ms | 53.73ms | 2.1× | 3.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.56ms | 51.42ms | 2.2× | 3.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.16ms | 40.79ms | 1.8× | 4.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.38ms | 60.03ms | 2.0× | 4.5% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 33.71ms | 37.34ms | 1.1× | 1.7% | PASS |
| mem_reads | `oltp_range_select` | 20.92ms | 22.43ms | 1.1× | 1.9% | PASS |
| mem_reads | `oltp_sum_range` | 18.87ms | 21.61ms | 1.1× | 1.2% | PASS |
| mem_reads | `oltp_order_range` | 3.81ms | 4.13ms | 1.1× | 0.8% | PASS |
| mem_reads | `oltp_distinct_range` | 4.80ms | 5.26ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 4.90ms | 6.33ms | 1.3× | 1.3% | PASS |
| mem_reads | `select_random_points` | 30.12ms | 29.62ms | 1.0× | 1.6% | PASS |
| mem_reads | `select_random_ranges` | 7.80ms | 8.23ms | 1.1× | 1.1% | PASS |
| mem_reads | `covering_index_scan` | 7.92ms | 11.17ms | 1.4× | 1.3% | PASS |
| mem_reads | `groupby_scan` | 39.85ms | 43.42ms | 1.1× | 0.6% | PASS |
| mem_reads | `index_join` | 8.17ms | 11.23ms | 1.4× | 1.7% | PASS |
| mem_reads | `index_join_scan` | 4.25ms | 6.44ms | 1.5× | 2.5% | PASS |
| mem_reads | `types_table_scan` | 1.18s | 951.95ms | 0.8× | 2.3% | PASS |
| mem_reads | `table_scan` | 1.51s | 1.09s | 0.7× | 1.4% | PASS |
| mem_reads | `oltp_read_only` | 155.82ms | 170.86ms | 1.1× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 247.20ms | 323.46ms | 1.3× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 19.46ms | 35.12ms | 1.8× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 67.79ms | 120.17ms | 1.8× | 1.0% | PASS |
| mem_writes | `oltp_update_non_index` | 53.47ms | 80.59ms | 1.5× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 52.36ms | 92.54ms | 1.8× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 29.59ms | 56.98ms | 1.9× | 1.6% | PASS |
| mem_writes | `types_delete_insert` | 35.51ms | 48.56ms | 1.4× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 113.18ms | 156.19ms | 1.4× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 115.78ms | 60.16ms | 0.5× | 0.6% | PASS |
| file_reads | `oltp_range_select` | 30.07ms | 24.98ms | 0.8× | 1.0% | PASS |
| file_reads | `oltp_sum_range` | 27.21ms | 23.65ms | 0.9× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 4.70ms | 4.38ms | 0.9× | 1.0% | PASS |
| file_reads | `oltp_distinct_range` | 5.77ms | 5.52ms | 1.0× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 13.44ms | 8.68ms | 0.6× | 1.0% | PASS |
| file_reads | `select_random_points` | 40.53ms | 33.79ms | 0.8× | 1.2% | PASS |
| file_reads | `select_random_ranges` | 16.20ms | 10.67ms | 0.7× | 0.7% | PASS |
| file_reads | `covering_index_scan` | 16.63ms | 13.65ms | 0.8× | 0.9% | PASS |
| file_reads | `groupby_scan` | 40.56ms | 43.99ms | 1.1× | 0.8% | PASS |
| file_reads | `index_join` | 12.70ms | 12.53ms | 1.0× | 1.8% | PASS |
| file_reads | `index_join_scan` | 5.08ms | 6.62ms | 1.3× | 1.7% | PASS |
| file_reads | `types_table_scan` | 1.15s | 938.27ms | 0.8× | 1.6% | PASS |
| file_reads | `table_scan` | 1.48s | 1.08s | 0.7× | 1.5% | PASS |
| file_reads | `oltp_read_only` | 273.32ms | 204.08ms | 0.7× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 263.64ms | 337.08ms | 1.3× | 0.8% | PASS |
| file_writes | `oltp_insert` | 27.29ms | 39.74ms | 1.5× | 1.8% | PASS |
| file_writes | `oltp_update_index` | 104.51ms | 140.65ms | 1.3× | 1.2% | PASS |
| file_writes | `oltp_update_non_index` | 83.32ms | 91.39ms | 1.1× | 1.0% | PASS |
| file_writes | `oltp_delete_insert` | 82.30ms | 105.14ms | 1.3× | 2.0% | PASS |
| file_writes | `oltp_write_only` | 54.11ms | 68.70ms | 1.3× | 2.6% | PASS |
| file_writes | `types_delete_insert` | 52.38ms | 57.33ms | 1.1× | 1.2% | PASS |
| file_writes | `oltp_read_write` | 136.76ms | 164.88ms | 1.2× | 1.4% | PASS |
| ac_reads | `oltp_point_select` | 62.34ms | 60.24ms | 1.0× | 1.0% | PASS |
| ac_reads | `oltp_range_select` | 24.66ms | 25.04ms | 1.0× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 22.16ms | 23.81ms | 1.1× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 4.20ms | 4.37ms | 1.0× | 0.7% | PASS |
| ac_reads | `oltp_distinct_range` | 5.21ms | 5.49ms | 1.1× | 0.9% | PASS |
| ac_reads | `oltp_index_scan` | 7.95ms | 8.53ms | 1.1× | 1.4% | PASS |
| ac_reads | `select_random_points` | 32.91ms | 31.82ms | 1.0× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 10.65ms | 10.40ms | 1.0× | 1.1% | PASS |
| ac_reads | `covering_index_scan` | 11.20ms | 13.53ms | 1.2× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 40.05ms | 44.02ms | 1.1× | 0.9% | PASS |
| ac_reads | `index_join` | 10.34ms | 12.70ms | 1.2× | 1.9% | PASS |
| ac_reads | `index_join_scan` | 4.90ms | 6.89ms | 1.4× | 2.3% | PASS |
| ac_reads | `types_table_scan` | 1.23s | 978.98ms | 0.8× | 1.4% | PASS |
| ac_reads | `table_scan` | 1.50s | 1.09s | 0.7× | 0.8% | PASS |
| ac_reads | `oltp_read_only` | 197.82ms | 205.88ms | 1.0× | 1.5% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 16.01ms | 27.26ms | 1.7× | 5.7% | PASS |
| ac_writes | `oltp_insert_ac` | 18.93ms | 43.13ms | 2.3× | 5.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 20.86ms | 58.66ms | 2.8× | 7.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 17.43ms | 37.12ms | 2.1× | 6.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 18.82ms | 46.72ms | 2.5× | 5.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 19.26ms | 45.67ms | 2.4× | 7.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 16.09ms | 34.74ms | 2.2× | 7.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 26.55ms | 57.04ms | 2.1× | 5.0% | PASS |

</details>

</details>

## Version-control latency

Wall time: 4m 41s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 21.77ms | 38.00ms | 57.3% | 0.6% | PASS |
| `status_dirty_many_tables` | 23.79ms | 42.00ms | 56.6% | 0.8% | PASS |
| `diff_regular_working_one_table` | 20.24ms | 33.00ms | 61.3% | 0.9% | PASS |
| `diff_regular_working_many_tables` | 26.51ms | 50.00ms | 53.0% | 0.7% | PASS |
| `diff_stat_working_many_tables` | 26.93ms | 48.00ms | 56.1% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 27.39ms | 48.00ms | 57.1% | 1.0% | PASS |
| `branch_list_many_branches` | 14.86ms | 25.00ms | 59.4% | 0.3% | PASS |
| `branch_create_delete` | 16.01ms | 27.00ms | 59.3% | 0.5% | PASS |
| `at_literal_deep_history` | 15.77ms | 28.00ms | 56.3% | 0.2% | PASS |
| `diff_literal_deep_history` | 15.84ms | 28.00ms | 56.6% | 0.3% | PASS |
| `history_literal_deep_history` | 16.41ms | 30.00ms | 54.7% | 0.3% | PASS |
| `checkout_branch_clean` | 21.32ms | 43.00ms | 49.6% | 0.3% | PASS |
| `merge_data_no_conflicts` | 17.50ms | 33.00ms | 53.0% | 0.3% | PASS |
| `merge_data_secondary_index` | 564.14ms | 944.00ms | 59.8% | 0.8% | PASS |
| `merge_schema_no_conflicts` | 14.25ms | 24.00ms | 59.4% | 0.6% | PASS |
| `merge_data_conflicts` | 19.87ms | 33.00ms | 60.2% | 0.3% | PASS |
| `merge_data_conflicts_with_resolve` | 21.25ms | 34.00ms | 62.5% | 0.4% | PASS |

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

candidate: 899bac1.

Fixture file bytes: base 107,968,301; delta 115,879,032.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 51.402 | 47.363–62.103 | 49.718 | 1945.45 | 107968301 |
| push_initial | candidate | 316.090 | 314.181–316.771 | 314.846 | 316.37 | 107956807 |
| clone_initial | candidate | 242.576 | 240.234–243.892 | 239.790 | 412.24 | 108475105 |
| push_noop | candidate | 0.332 | 0.298–0.396 | 0.201 | — | 0 |
| fetch_noop | candidate | 0.074 | 0.073–0.077 | 0.075 | — | 0 |
| push_incremental | candidate | 40.115 | 39.664–42.680 | 39.167 | 24.93 | 7909775 |
| fetch_incremental | candidate | 47.788 | 47.419–48.407 | 46.920 | 20.93 | 7910084 |
| pull_fast_forward | candidate | 48.633 | 48.020–48.944 | 47.355 | 20.56 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 90.55 | 242.599 | 175.875 | 19354 | 3091 |
| clone_initial | candidate | 92.44 | 110.421 | 110.833 | 3037 | 2353 |
| push_noop | candidate | 42.21 | 0.073 | 0.000 | 27 | 2 |
| fetch_noop | candidate | 42.21 | 0.068 | 0.000 | 22 | 0 |
| push_incremental | candidate | 42.21 | 10.741 | 7.910 | 1375 | 125 |
| fetch_incremental | candidate | 42.21 | 26.494 | 7.910 | 7016 | 124 |
| pull_fast_forward | candidate | 42.21 | 26.497 | 8.959 | 7032 | 142 |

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

candidate: 899bac1.

Fixture file bytes: base 1,087,718,066; delta 1,103,525,194.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 4146.177 | 3213.961–4147.154 | 546.710 | 241.19 | 1087718066 |
| push_initial | candidate | 8018.388 | 7568.096–8049.268 | 3396.286 | 124.71 | 1079566310 |
| clone_initial | candidate | 4001.538 | 3983.967–4183.505 | 2657.343 | 249.90 | 1102407396 |
| push_noop | candidate | 0.370 | 0.367–0.501 | 0.190 | — | 0 |
| fetch_noop | candidate | 0.076 | 0.074–0.076 | 0.076 | — | 0 |
| push_incremental | candidate | 183.697 | 178.525–184.664 | 180.536 | 5.44 | 15806003 |
| fetch_incremental | candidate | 190.400 | 188.047–192.534 | 186.766 | 5.25 | 15806513 |
| pull_fast_forward | candidate | 193.402 | 193.223–199.242 | 189.678 | 5.17 | 15807273 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 134.96 | 3098.135 | 2094.295 | 278757 | 35902 |
| clone_initial | candidate | 142.15 | 1123.411 | 1133.868 | 35310 | 32259 |
| push_noop | candidate | 44.79 | 0.078 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 44.79 | 0.069 | 0.000 | 22 | 0 |
| push_incremental | candidate | 56.33 | 46.661 | 15.928 | 10096 | 313 |
| fetch_incremental | candidate | 50.70 | 62.241 | 15.928 | 13895 | 313 |
| pull_fast_forward | candidate | 50.73 | 62.244 | 16.978 | 13911 | 331 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
