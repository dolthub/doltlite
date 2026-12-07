# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-07 11:29 UTC
>
> Commit: [`9bf04ad979edd1069d0131619dda37383760ad55`](https://github.com/dolthub/doltlite/commit/9bf04ad979edd1069d0131619dda37383760ad55)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/47791273345)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 1.14× | 1.4% | **PASS** |
| Writes | 1.65× | 1.6% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.91× | 1.4% | **PASS** |
| Writes | 1.16× | 2.7% | **PASS** |
| Autocommit writes | 2.06× | 4.2% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 1.19× | 1.0% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 1.11× | 2.6% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 1.07× | 2.4% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 1.21× | 0.9% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.63× | 1.1% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.71× | 2.3% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.65× | 2.0% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.60× | 1.4% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.98× | 0.9% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.84× | 2.4% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.80× | 1.8% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 1.02× | 2.1% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 1.01× | 1.8% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 1.18× | 3.7% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 1.06× | 14.5% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 1.38× | 1.5% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 1.13× | 0.8% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 1.03× | 2.2% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 1.00× | 1.6% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 1.16× | 1.4% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.97× | 2.6% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 2.00× | 5.6% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 2.22× | 49.2% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 2.06× | 1.9% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.06ms | 24.34ms | 1.2× | 0.8% | PASS |
| mem_reads | `oltp_range_select` | 9.55ms | 11.94ms | 1.2× | 1.2% | PASS |
| mem_reads | `oltp_sum_range` | 8.57ms | 10.55ms | 1.2× | 1.1% | PASS |
| mem_reads | `oltp_order_range` | 2.44ms | 2.78ms | 1.1× | 1.1% | PASS |
| mem_reads | `oltp_distinct_range` | 3.29ms | 3.75ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.48ms | 4.46ms | 1.3× | 1.2% | PASS |
| mem_reads | `select_random_points` | 12.06ms | 11.00ms | 0.9× | 1.3% | PASS |
| mem_reads | `select_random_ranges` | 3.90ms | 4.14ms | 1.1× | 0.8% | PASS |
| mem_reads | `covering_index_scan` | 6.54ms | 10.16ms | 1.6× | 0.7% | PASS |
| mem_reads | `groupby_scan` | 28.76ms | 31.62ms | 1.1× | 0.6% | PASS |
| mem_reads | `index_join` | 5.15ms | 7.79ms | 1.5× | 1.1% | PASS |
| mem_reads | `index_join_scan` | 2.79ms | 5.10ms | 1.8× | 1.5% | PASS |
| mem_reads | `types_table_scan` | 951.76ms | 671.00ms | 0.7× | 0.2% | PASS |
| mem_reads | `table_scan` | 1.07s | 797.14ms | 0.7× | 0.5% | PASS |
| mem_reads | `oltp_read_only` | 91.85ms | 109.82ms | 1.2× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 143.36ms | 219.18ms | 1.5× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 12.82ms | 21.20ms | 1.7× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 43.89ms | 80.02ms | 1.8× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 29.32ms | 48.03ms | 1.6× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 38.94ms | 62.41ms | 1.6× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 18.70ms | 36.39ms | 1.9× | 1.1% | PASS |
| mem_writes | `types_delete_insert` | 20.79ms | 27.45ms | 1.3× | 0.8% | PASS |
| mem_writes | `oltp_read_write` | 56.41ms | 88.13ms | 1.6× | 0.9% | PASS |
| file_reads | `oltp_point_select` | 47.21ms | 30.12ms | 0.6× | 0.6% | PASS |
| file_reads | `oltp_range_select` | 12.47ms | 12.74ms | 1.0× | 0.9% | PASS |
| file_reads | `oltp_sum_range` | 11.81ms | 11.47ms | 1.0× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 2.83ms | 2.96ms | 1.0× | 0.8% | PASS |
| file_reads | `oltp_distinct_range` | 3.66ms | 3.93ms | 1.1× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 6.28ms | 5.37ms | 0.9× | 1.1% | PASS |
| file_reads | `select_random_points` | 15.38ms | 12.06ms | 0.8× | 0.7% | PASS |
| file_reads | `select_random_ranges` | 6.68ms | 4.90ms | 0.7× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 9.45ms | 11.07ms | 1.2× | 0.7% | PASS |
| file_reads | `groupby_scan` | 29.62ms | 32.30ms | 1.1× | 0.6% | PASS |
| file_reads | `index_join` | 6.93ms | 8.48ms | 1.2× | 1.1% | PASS |
| file_reads | `index_join_scan` | 3.17ms | 5.40ms | 1.7× | 1.6% | PASS |
| file_reads | `types_table_scan` | 963.06ms | 674.37ms | 0.7× | 0.4% | PASS |
| file_reads | `table_scan` | 1.11s | 801.88ms | 0.7× | 1.1% | PASS |
| file_reads | `oltp_read_only` | 132.89ms | 120.09ms | 0.9× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 197.22ms | 278.48ms | 1.4× | 1.5% | PASS |
| file_writes | `oltp_insert` | 27.85ms | 37.37ms | 1.3× | 4.3% | PASS |
| file_writes | `oltp_update_index` | 150.02ms | 147.39ms | 1.0× | 4.2% | PASS |
| file_writes | `oltp_update_non_index` | 121.76ms | 96.61ms | 0.8× | 1.4% | PASS |
| file_writes | `oltp_delete_insert` | 130.04ms | 117.78ms | 0.9× | 2.0% | PASS |
| file_writes | `oltp_write_only` | 95.96ms | 85.71ms | 0.9× | 1.2% | PASS |
| file_writes | `types_delete_insert` | 82.54ms | 62.42ms | 0.8× | 3.4% | PASS |
| file_writes | `oltp_read_write` | 134.42ms | 136.60ms | 1.0× | 1.3% | PASS |
| ac_reads | `oltp_point_select` | 29.81ms | 30.21ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 10.88ms | 12.78ms | 1.2× | 0.8% | PASS |
| ac_reads | `oltp_sum_range` | 10.22ms | 11.52ms | 1.1× | 0.9% | PASS |
| ac_reads | `oltp_order_range` | 2.64ms | 2.97ms | 1.1× | 0.8% | PASS |
| ac_reads | `oltp_distinct_range` | 3.49ms | 3.94ms | 1.1× | 1.0% | PASS |
| ac_reads | `oltp_index_scan` | 4.69ms | 5.38ms | 1.1× | 0.8% | PASS |
| ac_reads | `select_random_points` | 13.73ms | 12.13ms | 0.9× | 1.0% | PASS |
| ac_reads | `select_random_ranges` | 4.98ms | 4.93ms | 1.0× | 0.8% | PASS |
| ac_reads | `covering_index_scan` | 7.58ms | 11.03ms | 1.5× | 0.6% | PASS |
| ac_reads | `groupby_scan` | 29.03ms | 31.90ms | 1.1× | 0.4% | PASS |
| ac_reads | `index_join` | 5.99ms | 8.43ms | 1.4× | 1.0% | PASS |
| ac_reads | `index_join_scan` | 3.03ms | 5.40ms | 1.8× | 1.2% | PASS |
| ac_reads | `types_table_scan` | 951.62ms | 669.68ms | 0.7× | 0.3% | PASS |
| ac_reads | `table_scan` | 1.09s | 801.11ms | 0.7× | 0.7% | PASS |
| ac_reads | `oltp_read_only` | 105.72ms | 119.58ms | 1.1× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 27.31ms | 37.77ms | 1.4× | 2.1% | PASS |
| ac_writes | `oltp_insert_ac` | 29.06ms | 54.05ms | 1.9× | 1.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 30.07ms | 76.92ms | 2.6× | 2.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 27.58ms | 49.91ms | 1.8× | 3.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 28.59ms | 60.92ms | 2.1× | 1.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 28.75ms | 60.70ms | 2.1× | 2.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 27.36ms | 49.91ms | 1.8× | 3.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 32.17ms | 66.95ms | 2.1× | 3.1% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 40.37ms | 41.64ms | 1.0× | 2.8% | PASS |
| mem_reads | `oltp_range_select` | 18.83ms | 18.68ms | 1.0× | 2.5% | PASS |
| mem_reads | `oltp_sum_range` | 16.97ms | 17.72ms | 1.0× | 3.6% | PASS |
| mem_reads | `oltp_order_range` | 3.51ms | 3.68ms | 1.0× | 2.0% | PASS |
| mem_reads | `oltp_distinct_range` | 4.54ms | 4.86ms | 1.1× | 2.6% | PASS |
| mem_reads | `oltp_index_scan` | 4.42ms | 7.31ms | 1.7× | 3.6% | PASS |
| mem_reads | `select_random_points` | 27.64ms | 25.16ms | 0.9× | 6.2% | PASS |
| mem_reads | `select_random_ranges` | 7.53ms | 7.34ms | 1.0× | 3.0% | PASS |
| mem_reads | `covering_index_scan` | 8.22ms | 13.60ms | 1.7× | 2.2% | PASS |
| mem_reads | `groupby_scan` | 35.55ms | 37.36ms | 1.1× | 1.1% | PASS |
| mem_reads | `index_join` | 12.61ms | 11.73ms | 0.9× | 4.6% | PASS |
| mem_reads | `index_join_scan` | 4.24ms | 7.23ms | 1.7× | 4.4% | PASS |
| mem_reads | `types_table_scan` | 1.30s | 1.01s | 0.8× | 1.1% | PASS |
| mem_reads | `table_scan` | 1.46s | 1.14s | 0.8× | 1.0% | PASS |
| mem_reads | `oltp_read_only` | 164.28ms | 166.67ms | 1.0× | 2.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 245.25ms | 361.33ms | 1.5× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 19.65ms | 41.60ms | 2.1× | 1.8% | PASS |
| mem_writes | `oltp_update_index` | 82.12ms | 161.41ms | 2.0× | 2.9% | PASS |
| mem_writes | `oltp_update_non_index` | 58.22ms | 93.09ms | 1.6× | 1.8% | PASS |
| mem_writes | `oltp_delete_insert` | 62.67ms | 110.98ms | 1.8× | 2.5% | PASS |
| mem_writes | `oltp_write_only` | 32.01ms | 65.13ms | 2.0× | 2.8% | PASS |
| mem_writes | `types_delete_insert` | 43.98ms | 56.64ms | 1.3× | 2.3% | PASS |
| mem_writes | `oltp_read_write` | 115.82ms | 156.84ms | 1.4× | 2.2% | PASS |
| file_reads | `oltp_point_select` | 108.80ms | 60.27ms | 0.6× | 1.4% | PASS |
| file_reads | `oltp_range_select` | 26.65ms | 20.87ms | 0.8× | 2.6% | PASS |
| file_reads | `oltp_sum_range` | 25.07ms | 19.81ms | 0.8× | 2.6% | PASS |
| file_reads | `oltp_order_range` | 4.66ms | 4.04ms | 0.9× | 2.8% | PASS |
| file_reads | `oltp_distinct_range` | 5.87ms | 5.27ms | 0.9× | 3.1% | PASS |
| file_reads | `oltp_index_scan` | 11.53ms | 9.15ms | 0.8× | 2.8% | PASS |
| file_reads | `select_random_points` | 37.49ms | 27.76ms | 0.7× | 2.4% | PASS |
| file_reads | `select_random_ranges` | 14.63ms | 9.35ms | 0.6× | 2.3% | PASS |
| file_reads | `covering_index_scan` | 16.22ms | 15.58ms | 1.0× | 2.0% | PASS |
| file_reads | `groupby_scan` | 37.17ms | 37.83ms | 1.0× | 1.1% | PASS |
| file_reads | `index_join` | 17.54ms | 12.97ms | 0.7× | 4.6% | PASS |
| file_reads | `index_join_scan` | 5.31ms | 7.87ms | 1.5× | 6.2% | PASS |
| file_reads | `types_table_scan` | 1.30s | 992.71ms | 0.8× | 0.8% | PASS |
| file_reads | `table_scan` | 1.47s | 1.12s | 0.8× | 1.0% | PASS |
| file_reads | `oltp_read_only` | 261.76ms | 193.06ms | 0.7× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 273.17ms | 376.35ms | 1.4× | 0.8% | PASS |
| file_writes | `oltp_insert` | 28.20ms | 46.98ms | 1.7× | 2.4% | PASS |
| file_writes | `oltp_update_index` | 133.61ms | 176.27ms | 1.3× | 9.3% | PASS |
| file_writes | `oltp_update_non_index` | 119.77ms | 109.98ms | 0.9× | 6.7% | PASS |
| file_writes | `oltp_delete_insert` | 106.91ms | 130.94ms | 1.2× | 2.7% | PASS |
| file_writes | `oltp_write_only` | 78.23ms | 79.72ms | 1.0× | 11.2% | PASS |
| file_writes | `types_delete_insert` | 79.94ms | 69.49ms | 0.9× | 2.6% | PASS |
| file_writes | `oltp_read_write` | 170.17ms | 175.20ms | 1.0× | 4.6% | PASS |
| ac_reads | `oltp_point_select` | 64.14ms | 60.20ms | 0.9× | 1.7% | PASS |
| ac_reads | `oltp_range_select` | 21.70ms | 21.16ms | 1.0× | 1.8% | PASS |
| ac_reads | `oltp_sum_range` | 20.00ms | 19.81ms | 1.0× | 2.6% | PASS |
| ac_reads | `oltp_order_range` | 4.20ms | 4.10ms | 1.0× | 4.1% | PASS |
| ac_reads | `oltp_distinct_range` | 5.11ms | 5.11ms | 1.0× | 4.1% | PASS |
| ac_reads | `oltp_index_scan` | 7.06ms | 8.99ms | 1.3× | 1.7% | PASS |
| ac_reads | `select_random_points` | 29.60ms | 27.22ms | 0.9× | 3.8% | PASS |
| ac_reads | `select_random_ranges` | 9.94ms | 9.22ms | 0.9× | 2.2% | PASS |
| ac_reads | `covering_index_scan` | 11.64ms | 15.41ms | 1.3× | 3.0% | PASS |
| ac_reads | `groupby_scan` | 36.45ms | 37.61ms | 1.0× | 1.4% | PASS |
| ac_reads | `index_join` | 14.16ms | 12.65ms | 0.9× | 2.9% | PASS |
| ac_reads | `index_join_scan` | 4.71ms | 7.68ms | 1.6× | 5.5% | PASS |
| ac_reads | `types_table_scan` | 1.29s | 987.55ms | 0.8× | 0.7% | PASS |
| ac_reads | `table_scan` | 1.45s | 1.10s | 0.8× | 0.6% | PASS |
| ac_reads | `oltp_read_only` | 185.73ms | 190.17ms | 1.0× | 1.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.29ms | 34.46ms | 1.5× | 5.8% | PASS |
| ac_writes | `oltp_insert_ac` | 26.79ms | 47.07ms | 1.8× | 5.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 27.94ms | 73.27ms | 2.6× | 5.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 23.72ms | 44.31ms | 1.9× | 5.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 26.24ms | 58.91ms | 2.2× | 5.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 25.95ms | 55.18ms | 2.1× | 5.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 23.13ms | 43.41ms | 1.9× | 6.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 34.10ms | 67.50ms | 2.0× | 4.7% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 29.16ms | 29.11ms | 1.0× | 3.0% | PASS |
| mem_reads | `oltp_range_select` | 14.57ms | 13.24ms | 0.9× | 3.1% | PASS |
| mem_reads | `oltp_sum_range` | 13.00ms | 12.74ms | 1.0× | 2.7% | PASS |
| mem_reads | `oltp_order_range` | 2.81ms | 2.83ms | 1.0× | 1.5% | PASS |
| mem_reads | `oltp_distinct_range` | 3.64ms | 3.64ms | 1.0× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.30ms | 5.04ms | 1.5× | 2.4% | PASS |
| mem_reads | `select_random_points` | 17.39ms | 16.21ms | 0.9× | 2.4% | PASS |
| mem_reads | `select_random_ranges` | 5.59ms | 5.06ms | 0.9× | 2.2% | PASS |
| mem_reads | `covering_index_scan` | 6.15ms | 8.98ms | 1.5× | 1.7% | PASS |
| mem_reads | `groupby_scan` | 29.50ms | 29.92ms | 1.0× | 1.2% | PASS |
| mem_reads | `index_join` | 9.10ms | 8.38ms | 0.9× | 4.0% | PASS |
| mem_reads | `index_join_scan` | 3.19ms | 5.56ms | 1.7× | 3.0% | PASS |
| mem_reads | `types_table_scan` | 990.80ms | 816.94ms | 0.8× | 2.1% | PASS |
| mem_reads | `table_scan` | 1.09s | 869.53ms | 0.8× | 2.6% | PASS |
| mem_reads | `oltp_read_only` | 109.61ms | 111.88ms | 1.0× | 3.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 188.75ms | 265.10ms | 1.4× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 14.84ms | 30.32ms | 2.0× | 1.9% | PASS |
| mem_writes | `oltp_update_index` | 53.08ms | 102.80ms | 1.9× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 40.16ms | 65.23ms | 1.6× | 2.0% | PASS |
| mem_writes | `oltp_delete_insert` | 43.41ms | 77.07ms | 1.8× | 2.2% | PASS |
| mem_writes | `oltp_write_only` | 23.62ms | 45.91ms | 1.9× | 2.4% | PASS |
| mem_writes | `types_delete_insert` | 33.06ms | 39.42ms | 1.2× | 2.0% | PASS |
| mem_writes | `oltp_read_write` | 87.12ms | 110.71ms | 1.3× | 2.6% | PASS |
| file_reads | `oltp_point_select` | 93.82ms | 45.70ms | 0.5× | 1.8% | PASS |
| file_reads | `oltp_range_select` | 21.37ms | 14.97ms | 0.7× | 1.9% | PASS |
| file_reads | `oltp_sum_range` | 20.44ms | 14.83ms | 0.7× | 1.7% | PASS |
| file_reads | `oltp_order_range` | 3.60ms | 3.11ms | 0.9× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 4.35ms | 3.89ms | 0.9× | 0.9% | PASS |
| file_reads | `oltp_index_scan` | 9.92ms | 6.99ms | 0.7× | 1.3% | PASS |
| file_reads | `select_random_points` | 26.83ms | 18.93ms | 0.7× | 4.0% | PASS |
| file_reads | `select_random_ranges` | 12.17ms | 6.89ms | 0.6× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 12.81ms | 11.05ms | 0.9× | 1.0% | PASS |
| file_reads | `groupby_scan` | 30.68ms | 30.66ms | 1.0× | 1.1% | PASS |
| file_reads | `index_join` | 13.54ms | 10.03ms | 0.7× | 2.3% | PASS |
| file_reads | `index_join_scan` | 4.03ms | 6.08ms | 1.5× | 2.7% | PASS |
| file_reads | `types_table_scan` | 972.46ms | 803.29ms | 0.8× | 2.8% | PASS |
| file_reads | `table_scan` | 1.09s | 868.98ms | 0.8× | 2.6% | PASS |
| file_reads | `oltp_read_only` | 211.05ms | 139.65ms | 0.7× | 1.8% | PASS |
| file_writes | `oltp_bulk_insert` | 274.72ms | 360.81ms | 1.3× | 9.3% | PASS |
| file_writes | `oltp_insert` | 30.82ms | 56.58ms | 1.8× | 15.0% | PASS |
| file_writes | `oltp_update_index` | 195.48ms | 200.39ms | 1.0× | 13.7% | PASS |
| file_writes | `oltp_update_non_index` | 174.15ms | 138.74ms | 0.8× | 14.0% | PASS |
| file_writes | `oltp_delete_insert` | 208.38ms | 202.54ms | 1.0× | 24.6% | PASS |
| file_writes | `oltp_write_only` | 177.71ms | 122.57ms | 0.7× | 21.2% | PASS |
| file_writes | `types_delete_insert` | 139.55ms | 102.70ms | 0.7× | 17.6% | PASS |
| file_writes | `oltp_read_write` | 199.74ms | 178.95ms | 0.9× | 9.5% | PASS |
| ac_reads | `oltp_point_select` | 49.65ms | 45.20ms | 0.9× | 1.7% | PASS |
| ac_reads | `oltp_range_select` | 16.62ms | 14.79ms | 0.9× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 15.17ms | 14.25ms | 0.9× | 1.6% | PASS |
| ac_reads | `oltp_order_range` | 3.23ms | 3.10ms | 1.0× | 1.2% | PASS |
| ac_reads | `oltp_distinct_range` | 3.96ms | 3.90ms | 1.0× | 0.8% | PASS |
| ac_reads | `oltp_index_scan` | 5.75ms | 6.91ms | 1.2× | 1.6% | PASS |
| ac_reads | `select_random_points` | 21.95ms | 19.02ms | 0.9× | 3.0% | PASS |
| ac_reads | `select_random_ranges` | 7.91ms | 6.86ms | 0.9× | 1.5% | PASS |
| ac_reads | `covering_index_scan` | 8.69ms | 11.00ms | 1.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 30.08ms | 30.56ms | 1.0× | 1.0% | PASS |
| ac_reads | `index_join` | 11.15ms | 9.79ms | 0.9× | 1.4% | PASS |
| ac_reads | `index_join_scan` | 3.62ms | 5.92ms | 1.6× | 2.5% | PASS |
| ac_reads | `types_table_scan` | 986.54ms | 812.61ms | 0.8× | 3.2% | PASS |
| ac_reads | `table_scan` | 1.08s | 867.70ms | 0.8× | 2.2% | PASS |
| ac_reads | `oltp_read_only` | 147.21ms | 137.05ms | 0.9× | 1.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 58.88ms | 85.56ms | 1.5× | 57.1% | PASS |
| ac_writes | `oltp_insert_ac` | 36.18ms | 93.21ms | 2.6× | 50.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 34.48ms | 121.51ms | 3.5× | 45.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 29.07ms | 60.50ms | 2.1× | 42.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 54.72ms | 120.34ms | 2.2× | 61.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 71.55ms | 115.47ms | 1.6× | 47.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 54.67ms | 92.66ms | 1.7× | 65.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 44.21ms | 136.70ms | 3.1× | 43.0% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.20ms | 24.76ms | 1.2× | 1.1% | PASS |
| mem_reads | `oltp_range_select` | 13.79ms | 16.47ms | 1.2× | 0.8% | PASS |
| mem_reads | `oltp_sum_range` | 13.22ms | 15.38ms | 1.2× | 1.3% | PASS |
| mem_reads | `oltp_order_range` | 2.62ms | 2.92ms | 1.1× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.27ms | 3.62ms | 1.1× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.27ms | 4.46ms | 1.4× | 1.7% | PASS |
| mem_reads | `select_random_points` | 20.95ms | 22.29ms | 1.1× | 0.7% | PASS |
| mem_reads | `select_random_ranges` | 5.18ms | 6.05ms | 1.2× | 0.7% | PASS |
| mem_reads | `covering_index_scan` | 4.90ms | 7.68ms | 1.6× | 0.8% | PASS |
| mem_reads | `groupby_scan` | 24.39ms | 28.91ms | 1.2× | 0.4% | PASS |
| mem_reads | `index_join` | 5.86ms | 8.67ms | 1.5× | 1.6% | PASS |
| mem_reads | `index_join_scan` | 2.65ms | 4.69ms | 1.8× | 3.2% | PASS |
| mem_reads | `types_table_scan` | 772.66ms | 580.26ms | 0.8× | 0.5% | PASS |
| mem_reads | `table_scan` | 867.86ms | 665.40ms | 0.8× | 3.0% | PASS |
| mem_reads | `oltp_read_only` | 93.71ms | 115.99ms | 1.2× | 0.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 149.97ms | 190.41ms | 1.3× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 12.34ms | 20.18ms | 1.6× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 44.50ms | 78.14ms | 1.8× | 1.6% | PASS |
| mem_writes | `oltp_update_non_index` | 32.69ms | 51.24ms | 1.6× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 33.78ms | 58.08ms | 1.7× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 17.94ms | 32.71ms | 1.8× | 1.7% | PASS |
| mem_writes | `types_delete_insert` | 20.43ms | 29.76ms | 1.5× | 1.9% | PASS |
| mem_writes | `oltp_read_write` | 60.99ms | 92.46ms | 1.5× | 0.9% | PASS |
| file_reads | `oltp_point_select` | 40.86ms | 28.19ms | 0.7× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 15.05ms | 16.77ms | 1.1× | 2.6% | PASS |
| file_reads | `oltp_sum_range` | 14.69ms | 15.69ms | 1.1× | 4.0% | PASS |
| file_reads | `oltp_order_range` | 2.76ms | 2.96ms | 1.1× | 2.1% | PASS |
| file_reads | `oltp_distinct_range` | 3.24ms | 3.59ms | 1.1× | 2.2% | PASS |
| file_reads | `oltp_index_scan` | 4.95ms | 4.36ms | 0.9× | 1.6% | PASS |
| file_reads | `select_random_points` | 21.75ms | 21.18ms | 1.0× | 2.4% | PASS |
| file_reads | `select_random_ranges` | 6.88ms | 6.13ms | 0.9× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 6.95ms | 8.01ms | 1.2× | 0.4% | PASS |
| file_reads | `groupby_scan` | 24.41ms | 28.79ms | 1.2× | 0.4% | PASS |
| file_reads | `index_join` | 6.88ms | 8.30ms | 1.2× | 1.2% | PASS |
| file_reads | `index_join_scan` | 3.15ms | 5.16ms | 1.6× | 2.8% | PASS |
| file_reads | `types_table_scan` | 816.40ms | 635.58ms | 0.8× | 5.9% | PASS |
| file_reads | `table_scan` | 1.35s | 759.86ms | 0.6× | 3.0% | PASS |
| file_reads | `oltp_read_only` | 138.93ms | 133.55ms | 1.0× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 162.24ms | 206.28ms | 1.3× | 0.8% | PASS |
| file_writes | `oltp_insert` | 15.94ms | 24.51ms | 1.5× | 1.4% | PASS |
| file_writes | `oltp_update_index` | 60.46ms | 92.02ms | 1.5× | 1.6% | PASS |
| file_writes | `oltp_update_non_index` | 45.57ms | 57.61ms | 1.3× | 1.7% | PASS |
| file_writes | `oltp_delete_insert` | 46.66ms | 67.27ms | 1.4× | 1.4% | PASS |
| file_writes | `oltp_write_only` | 29.57ms | 42.23ms | 1.4× | 1.9% | PASS |
| file_writes | `types_delete_insert` | 29.27ms | 36.57ms | 1.2× | 2.2% | PASS |
| file_writes | `oltp_read_write` | 75.88ms | 103.07ms | 1.4× | 0.8% | PASS |
| ac_reads | `oltp_point_select` | 28.51ms | 29.34ms | 1.0× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 14.42ms | 16.95ms | 1.2× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 13.27ms | 15.80ms | 1.2× | 3.2% | PASS |
| ac_reads | `oltp_order_range` | 2.41ms | 2.87ms | 1.2× | 2.0% | PASS |
| ac_reads | `oltp_distinct_range` | 3.11ms | 3.59ms | 1.2× | 2.4% | PASS |
| ac_reads | `oltp_index_scan` | 3.90ms | 4.69ms | 1.2× | 1.3% | PASS |
| ac_reads | `select_random_points` | 21.30ms | 22.24ms | 1.0× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 5.65ms | 6.26ms | 1.1× | 1.5% | PASS |
| ac_reads | `covering_index_scan` | 5.59ms | 8.02ms | 1.4× | 0.4% | PASS |
| ac_reads | `groupby_scan` | 24.40ms | 28.80ms | 1.2× | 0.3% | PASS |
| ac_reads | `index_join` | 6.37ms | 8.58ms | 1.3× | 1.9% | PASS |
| ac_reads | `index_join_scan` | 3.07ms | 5.16ms | 1.7× | 3.2% | PASS |
| ac_reads | `types_table_scan` | 771.73ms | 579.46ms | 0.8× | 0.4% | PASS |
| ac_reads | `table_scan` | 869.72ms | 667.16ms | 0.8× | 2.4% | PASS |
| ac_reads | `oltp_read_only` | 104.44ms | 122.88ms | 1.2× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.71ms | 12.63ms | 1.4× | 1.9% | PASS |
| ac_writes | `oltp_insert_ac` | 9.71ms | 20.13ms | 2.1× | 1.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.44ms | 27.82ms | 2.7× | 2.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.84ms | 16.02ms | 1.8× | 2.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.48ms | 21.87ms | 2.3× | 1.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.56ms | 20.99ms | 2.2× | 1.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.48ms | 16.43ms | 1.9× | 2.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.92ms | 26.45ms | 2.0× | 1.6% | PASS |

</details>

</details>

## Version-control latency

Wall time: 4m 49s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 22.25ms | 38.00ms | 58.6% | 0.8% | PASS |
| `status_dirty_many_tables` | 24.44ms | 42.00ms | 58.2% | 0.7% | PASS |
| `diff_regular_working_one_table` | 21.07ms | 33.00ms | 63.9% | 0.7% | PASS |
| `diff_regular_working_many_tables` | 27.71ms | 50.00ms | 55.4% | 0.6% | PASS |
| `diff_stat_working_many_tables` | 27.64ms | 48.00ms | 57.6% | 0.6% | PASS |
| `diff_schema_working_many_tables` | 27.96ms | 48.00ms | 58.3% | 0.6% | PASS |
| `branch_list_many_branches` | 14.95ms | 25.00ms | 59.8% | 0.4% | PASS |
| `branch_create_delete` | 16.11ms | 27.00ms | 59.7% | 0.5% | PASS |
| `at_literal_deep_history` | 15.92ms | 28.00ms | 56.9% | 0.4% | PASS |
| `diff_literal_deep_history` | 15.96ms | 28.00ms | 57.0% | 0.3% | PASS |
| `history_literal_deep_history` | 16.57ms | 30.00ms | 55.2% | 0.5% | PASS |
| `checkout_branch_clean` | 22.59ms | 43.00ms | 52.5% | 0.9% | PASS |
| `merge_data_no_conflicts` | 17.61ms | 33.00ms | 53.4% | 0.4% | PASS |
| `merge_data_secondary_index` | 629.76ms | 944.00ms | 66.7% | 0.7% | PASS |
| `merge_schema_no_conflicts` | 14.39ms | 24.00ms | 60.0% | 0.6% | PASS |
| `merge_data_conflicts` | 20.67ms | 33.00ms | 62.6% | 0.4% | PASS |
| `merge_data_conflicts_with_resolve` | 22.00ms | 34.00ms | 64.7% | 0.5% | PASS |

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

candidate: 9bf04ad.

Fixture file bytes: base 107,968,301; delta 115,879,032.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 49.837 | 46.893–55.272 | 43.925 | 2006.54 | 107968301 |
| push_initial | candidate | 318.748 | 314.981–324.751 | 317.590 | 313.73 | 107956807 |
| clone_initial | candidate | 243.417 | 237.761–245.938 | 238.898 | 410.82 | 108474990 |
| push_noop | candidate | 0.365 | 0.315–0.398 | 0.192 | — | 0 |
| fetch_noop | candidate | 0.087 | 0.075–0.091 | 0.088 | — | 0 |
| push_incremental | candidate | 49.298 | 48.810–51.244 | 48.387 | 20.28 | 7909775 |
| fetch_incremental | candidate | 51.070 | 50.629–51.407 | 49.926 | 19.58 | 7910084 |
| pull_fast_forward | candidate | 51.737 | 51.598–51.987 | 50.425 | 19.33 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 90.57 | 242.599 | 175.875 | 19354 | 3091 |
| clone_initial | candidate | 92.34 | 110.421 | 110.833 | 3038 | 2353 |
| push_noop | candidate | 42.14 | 0.073 | 0.000 | 27 | 2 |
| fetch_noop | candidate | 42.14 | 0.068 | 0.000 | 22 | 0 |
| push_incremental | candidate | 42.14 | 10.741 | 7.910 | 1375 | 125 |
| fetch_incremental | candidate | 42.14 | 26.495 | 7.910 | 7019 | 124 |
| pull_fast_forward | candidate | 42.14 | 26.498 | 8.959 | 7035 | 142 |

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

candidate: 9bf04ad.

Fixture file bytes: base 1,087,718,066; delta 1,103,525,194.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 4152.168 | 3894.083–4152.484 | 525.724 | 240.84 | 1087718066 |
| push_initial | candidate | 7966.196 | 7759.073–8384.530 | 3368.532 | 125.53 | 1079566310 |
| clone_initial | candidate | 4018.158 | 3987.842–4178.951 | 2599.663 | 248.87 | 1102407281 |
| push_noop | candidate | 0.453 | 0.431–0.674 | 0.198 | — | 0 |
| fetch_noop | candidate | 0.078 | 0.074–0.081 | 0.079 | — | 0 |
| push_incremental | candidate | 288.115 | 286.589–296.423 | 287.025 | 3.47 | 15806003 |
| fetch_incremental | candidate | 233.557 | 230.603–234.558 | 230.138 | 4.28 | 15806513 |
| pull_fast_forward | candidate | 232.702 | 231.119–236.465 | 229.216 | 4.30 | 15807273 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 136.60 | 3098.057 | 2094.295 | 278738 | 35902 |
| clone_initial | candidate | 140.71 | 1123.335 | 1133.867 | 35306 | 32259 |
| push_noop | candidate | 44.64 | 0.078 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 44.64 | 0.069 | 0.000 | 22 | 0 |
| push_incremental | candidate | 56.45 | 46.669 | 15.928 | 10098 | 313 |
| fetch_incremental | candidate | 50.71 | 62.250 | 15.928 | 13900 | 313 |
| pull_fast_forward | candidate | 50.75 | 62.253 | 16.978 | 13916 | 331 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
