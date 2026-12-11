# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-11 11:00 UTC
>
> Commit: [`81c255a3759fdf3283d9c5c73b64cb1b759c436f`](https://github.com/dolthub/doltlite/commit/81c255a3759fdf3283d9c5c73b64cb1b759c436f)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/48755540131)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.42× | 1.7% | **PASS** |
| Writes | 0.67× | 1.3% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.37× | 1.2% | **PASS** |
| Writes | 0.60× | 2.5% | **PASS** |
| Autocommit writes | 1.72× | 5.0% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.42× | 1.7% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.40× | 1.7% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.46× | 1.8% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.40× | 1.4% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.65× | 1.1% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.70× | 1.8% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.69× | 1.0% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.63× | 1.3% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.36× | 1.0% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.35× | 1.1% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.43× | 1.4% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.35× | 1.3% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.59× | 3.2% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.61× | 3.4% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.66× | 1.6% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.54× | 1.8% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.47× | 1.0% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.45× | 0.8% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.47× | 1.2% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.43× | 1.3% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.94× | 4.5% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.97× | 6.8% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.54× | 2.0% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.42× | 6.2% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 19.31ms | 6.40ms | 0.3× | 2.9% | PASS |
| mem_reads | `oltp_range_select` | 8.76ms | 5.13ms | 0.6× | 3.0% | PASS |
| mem_reads | `oltp_sum_range` | 7.81ms | 2.21ms | 0.3× | 3.1% | PASS |
| mem_reads | `oltp_order_range` | 2.14ms | 1.06ms | 0.5× | 2.5% | PASS |
| mem_reads | `oltp_distinct_range` | 2.98ms | 1.57ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 3.13ms | 1.32ms | 0.4× | 2.8% | PASS |
| mem_reads | `select_random_points` | 10.44ms | 4.83ms | 0.5× | 4.5% | PASS |
| mem_reads | `select_random_ranges` | 3.69ms | 1.34ms | 0.4× | 2.2% | PASS |
| mem_reads | `covering_index_scan` | 6.02ms | 1.28ms | 0.2× | 1.7% | PASS |
| mem_reads | `groupby_scan` | 25.59ms | 11.66ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 4.55ms | 2.45ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join_scan` | 2.60ms | 2.02ms | 0.8× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 839.23ms | 121.29ms | 0.1× | 0.3% | PASS |
| mem_reads | `table_scan` | 942.47ms | 136.77ms | 0.1× | 0.3% | PASS |
| mem_reads | `oltp_read_only` | 80.35ms | 38.29ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 141.02ms | 64.87ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 12.26ms | 7.10ms | 0.6× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 41.16ms | 33.25ms | 0.8× | 2.7% | PASS |
| mem_writes | `oltp_update_non_index` | 29.12ms | 19.19ms | 0.7× | 2.1% | PASS |
| mem_writes | `oltp_delete_insert` | 36.29ms | 24.43ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 18.07ms | 13.48ms | 0.7× | 1.8% | PASS |
| mem_writes | `types_delete_insert` | 19.62ms | 11.78ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_read_write` | 50.65ms | 33.57ms | 0.7× | 0.7% | PASS |
| file_reads | `oltp_point_select` | 80.05ms | 20.89ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 15.20ms | 6.66ms | 0.4× | 1.2% | PASS |
| file_reads | `oltp_sum_range` | 14.23ms | 3.94ms | 0.3× | 1.7% | PASS |
| file_reads | `oltp_order_range` | 2.92ms | 1.28ms | 0.4× | 2.0% | PASS |
| file_reads | `oltp_distinct_range` | 3.71ms | 1.80ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_index_scan` | 9.63ms | 3.12ms | 0.3× | 1.1% | PASS |
| file_reads | `select_random_points` | 17.26ms | 7.00ms | 0.4× | 1.5% | PASS |
| file_reads | `select_random_ranges` | 10.00ms | 2.93ms | 0.3× | 1.0% | PASS |
| file_reads | `covering_index_scan` | 12.56ms | 2.96ms | 0.2× | 0.9% | PASS |
| file_reads | `groupby_scan` | 26.38ms | 11.93ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 8.13ms | 3.56ms | 0.4× | 0.9% | PASS |
| file_reads | `index_join_scan` | 3.40ms | 2.22ms | 0.7× | 1.5% | PASS |
| file_reads | `types_table_scan` | 841.34ms | 121.67ms | 0.1× | 0.4% | PASS |
| file_reads | `table_scan` | 949.15ms | 136.81ms | 0.1× | 0.6% | PASS |
| file_reads | `oltp_read_only` | 168.66ms | 59.62ms | 0.4× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 188.09ms | 115.09ms | 0.6× | 7.4% | PASS |
| file_writes | `oltp_insert` | 27.80ms | 18.59ms | 0.7× | 2.5% | PASS |
| file_writes | `oltp_update_index` | 137.12ms | 84.28ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_update_non_index` | 110.72ms | 58.17ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_delete_insert` | 116.93ms | 69.75ms | 0.6× | 2.6% | PASS |
| file_writes | `oltp_write_only` | 86.82ms | 51.01ms | 0.6× | 3.8% | PASS |
| file_writes | `types_delete_insert` | 73.04ms | 42.02ms | 0.6× | 7.5% | PASS |
| file_writes | `oltp_read_write` | 124.77ms | 72.96ms | 0.6× | 3.9% | PASS |
| ac_reads | `oltp_point_select` | 39.65ms | 21.23ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_range_select` | 11.54ms | 6.73ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 10.54ms | 4.04ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 2.55ms | 1.28ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 3.31ms | 1.79ms | 0.5× | 0.8% | PASS |
| ac_reads | `oltp_index_scan` | 5.54ms | 3.10ms | 0.6× | 0.9% | PASS |
| ac_reads | `select_random_points` | 13.32ms | 7.00ms | 0.5× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 5.98ms | 2.94ms | 0.5× | 0.9% | PASS |
| ac_reads | `covering_index_scan` | 8.50ms | 3.02ms | 0.4× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 26.11ms | 11.96ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 6.17ms | 3.60ms | 0.6× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 3.02ms | 2.25ms | 0.7× | 1.1% | PASS |
| ac_reads | `types_table_scan` | 839.69ms | 121.71ms | 0.1× | 0.4% | PASS |
| ac_reads | `table_scan` | 948.15ms | 137.14ms | 0.1× | 0.7% | PASS |
| ac_reads | `oltp_read_only` | 109.78ms | 59.53ms | 0.5× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 15.71ms | 21.21ms | 1.3× | 4.3% | PASS |
| ac_writes | `oltp_insert_ac` | 17.79ms | 32.84ms | 1.8× | 5.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 19.32ms | 46.29ms | 2.4× | 5.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 15.80ms | 29.89ms | 1.9× | 4.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 17.85ms | 37.12ms | 2.1× | 4.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 17.90ms | 38.02ms | 2.1× | 4.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 15.75ms | 30.54ms | 1.9× | 4.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 21.53ms | 39.53ms | 1.8× | 2.2% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 29.03ms | 9.43ms | 0.3× | 2.1% | PASS |
| mem_reads | `oltp_range_select` | 14.05ms | 6.76ms | 0.5× | 1.7% | PASS |
| mem_reads | `oltp_sum_range` | 12.62ms | 3.69ms | 0.3× | 2.2% | PASS |
| mem_reads | `oltp_order_range` | 2.79ms | 1.25ms | 0.4× | 1.5% | PASS |
| mem_reads | `oltp_distinct_range` | 3.60ms | 1.74ms | 0.5× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.21ms | 1.62ms | 0.5× | 1.2% | PASS |
| mem_reads | `select_random_points` | 17.63ms | 8.85ms | 0.5× | 0.8% | PASS |
| mem_reads | `select_random_ranges` | 5.40ms | 1.93ms | 0.4× | 1.1% | PASS |
| mem_reads | `covering_index_scan` | 6.17ms | 1.46ms | 0.2× | 3.9% | PASS |
| mem_reads | `groupby_scan` | 29.34ms | 13.01ms | 0.4× | 0.8% | PASS |
| mem_reads | `index_join` | 8.91ms | 3.31ms | 0.4× | 2.8% | PASS |
| mem_reads | `index_join_scan` | 3.17ms | 2.85ms | 0.9× | 0.9% | PASS |
| mem_reads | `types_table_scan` | 950.48ms | 138.75ms | 0.1× | 2.3% | PASS |
| mem_reads | `table_scan` | 1.19s | 189.01ms | 0.2× | 5.0% | PASS |
| mem_reads | `oltp_read_only` | 115.06ms | 46.80ms | 0.4× | 1.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 188.52ms | 102.64ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 14.55ms | 12.19ms | 0.8× | 1.1% | PASS |
| mem_writes | `oltp_update_index` | 57.09ms | 48.66ms | 0.9× | 1.9% | PASS |
| mem_writes | `oltp_update_non_index` | 40.37ms | 27.01ms | 0.7× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 45.23ms | 32.09ms | 0.7× | 2.0% | PASS |
| mem_writes | `oltp_write_only` | 23.61ms | 19.19ms | 0.8× | 2.8% | PASS |
| mem_writes | `types_delete_insert` | 32.06ms | 17.70ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_read_write` | 82.41ms | 50.14ms | 0.6× | 2.2% | PASS |
| file_reads | `oltp_point_select` | 93.02ms | 23.79ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 21.72ms | 8.30ms | 0.4× | 1.2% | PASS |
| file_reads | `oltp_sum_range` | 19.72ms | 5.24ms | 0.3× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 3.62ms | 1.46ms | 0.4× | 0.8% | PASS |
| file_reads | `oltp_distinct_range` | 4.42ms | 1.97ms | 0.4× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 9.78ms | 3.51ms | 0.4× | 0.9% | PASS |
| file_reads | `select_random_points` | 26.51ms | 11.12ms | 0.4× | 1.7% | PASS |
| file_reads | `select_random_ranges` | 12.08ms | 3.55ms | 0.3× | 0.8% | PASS |
| file_reads | `covering_index_scan` | 12.70ms | 3.25ms | 0.3× | 0.7% | PASS |
| file_reads | `groupby_scan` | 30.62ms | 13.34ms | 0.4× | 0.8% | PASS |
| file_reads | `index_join` | 13.08ms | 4.56ms | 0.3× | 1.7% | PASS |
| file_reads | `index_join_scan` | 4.01ms | 3.02ms | 0.8× | 1.8% | PASS |
| file_reads | `types_table_scan` | 1.08s | 160.22ms | 0.1× | 5.1% | PASS |
| file_reads | `table_scan` | 1.21s | 227.29ms | 0.2× | 5.0% | PASS |
| file_reads | `oltp_read_only` | 218.27ms | 71.55ms | 0.3× | 1.0% | PASS |
| file_writes | `oltp_bulk_insert` | 274.22ms | 179.26ms | 0.7× | 2.4% | PASS |
| file_writes | `oltp_insert` | 33.76ms | 33.38ms | 1.0× | 6.3% | PASS |
| file_writes | `oltp_update_index` | 178.48ms | 125.80ms | 0.7× | 2.8% | PASS |
| file_writes | `oltp_update_non_index` | 153.57ms | 85.54ms | 0.6× | 3.9% | PASS |
| file_writes | `oltp_delete_insert` | 188.31ms | 98.51ms | 0.5× | 3.0% | PASS |
| file_writes | `oltp_write_only` | 127.23ms | 71.25ms | 0.6× | 3.9% | PASS |
| file_writes | `types_delete_insert` | 149.68ms | 59.02ms | 0.4× | 4.4% | PASS |
| file_writes | `oltp_read_write` | 181.28ms | 98.60ms | 0.5× | 2.4% | PASS |
| ac_reads | `oltp_point_select` | 49.45ms | 23.42ms | 0.5× | 0.6% | PASS |
| ac_reads | `oltp_range_select` | 16.47ms | 8.13ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_sum_range` | 15.03ms | 5.08ms | 0.3× | 0.9% | PASS |
| ac_reads | `oltp_order_range` | 3.21ms | 1.46ms | 0.5× | 0.8% | PASS |
| ac_reads | `oltp_distinct_range` | 3.96ms | 1.97ms | 0.5× | 0.8% | PASS |
| ac_reads | `oltp_index_scan` | 5.70ms | 3.48ms | 0.6× | 0.8% | PASS |
| ac_reads | `select_random_points` | 21.03ms | 10.87ms | 0.5× | 1.4% | PASS |
| ac_reads | `select_random_ranges` | 8.04ms | 3.56ms | 0.4× | 0.8% | PASS |
| ac_reads | `covering_index_scan` | 8.55ms | 3.27ms | 0.4× | 0.7% | PASS |
| ac_reads | `groupby_scan` | 29.75ms | 13.13ms | 0.4× | 0.7% | PASS |
| ac_reads | `index_join` | 10.84ms | 4.51ms | 0.4× | 1.2% | PASS |
| ac_reads | `index_join_scan` | 3.55ms | 2.93ms | 0.8× | 1.4% | PASS |
| ac_reads | `types_table_scan` | 893.41ms | 134.94ms | 0.2× | 1.0% | PASS |
| ac_reads | `table_scan` | 994.46ms | 152.48ms | 0.2× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 139.10ms | 66.79ms | 0.5× | 0.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 17.62ms | 21.49ms | 1.2× | 9.6% | PASS |
| ac_writes | `oltp_insert_ac` | 20.22ms | 32.22ms | 1.6× | 8.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 20.82ms | 54.27ms | 2.6× | 6.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 16.65ms | 30.07ms | 1.8× | 6.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 19.62ms | 46.41ms | 2.4× | 7.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 18.95ms | 43.79ms | 2.3× | 6.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 17.65ms | 33.09ms | 1.9× | 7.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 24.75ms | 50.11ms | 2.0× | 4.8% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 23.32ms | 7.52ms | 0.3× | 6.1% | PASS |
| mem_reads | `oltp_range_select` | 10.90ms | 5.68ms | 0.5× | 1.8% | PASS |
| mem_reads | `oltp_sum_range` | 10.99ms | 3.30ms | 0.3× | 1.8% | PASS |
| mem_reads | `oltp_order_range` | 2.32ms | 1.13ms | 0.5× | 1.9% | PASS |
| mem_reads | `oltp_distinct_range` | 2.87ms | 1.59ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 2.72ms | 1.61ms | 0.6× | 3.9% | PASS |
| mem_reads | `select_random_points` | 16.33ms | 8.72ms | 0.5× | 3.9% | PASS |
| mem_reads | `select_random_ranges` | 4.31ms | 1.59ms | 0.4× | 2.9% | PASS |
| mem_reads | `covering_index_scan` | 4.91ms | 1.41ms | 0.3× | 3.4% | PASS |
| mem_reads | `groupby_scan` | 22.95ms | 11.45ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 8.79ms | 3.58ms | 0.4× | 1.7% | PASS |
| mem_reads | `index_join_scan` | 2.68ms | 3.14ms | 1.2× | 2.3% | PASS |
| mem_reads | `types_table_scan` | 766.77ms | 134.18ms | 0.2× | 0.3% | PASS |
| mem_reads | `table_scan` | 847.41ms | 150.22ms | 0.2× | 1.4% | PASS |
| mem_reads | `oltp_read_only` | 88.09ms | 41.83ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 143.17ms | 71.74ms | 0.5× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 11.61ms | 8.46ms | 0.7× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 43.81ms | 37.17ms | 0.8× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 32.01ms | 20.24ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_delete_insert` | 36.33ms | 25.90ms | 0.7× | 1.7% | PASS |
| mem_writes | `oltp_write_only` | 18.91ms | 14.96ms | 0.8× | 1.4% | PASS |
| mem_writes | `types_delete_insert` | 25.07ms | 14.80ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 62.69ms | 42.40ms | 0.7× | 0.9% | PASS |
| file_reads | `oltp_point_select` | 44.75ms | 12.10ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 13.13ms | 6.36ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_sum_range` | 13.33ms | 3.88ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_order_range` | 2.58ms | 1.24ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.19ms | 1.73ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_index_scan` | 4.93ms | 2.42ms | 0.5× | 2.0% | PASS |
| file_reads | `select_random_points` | 19.42ms | 9.79ms | 0.5× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 6.71ms | 2.15ms | 0.3× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 7.01ms | 1.96ms | 0.3× | 1.7% | PASS |
| file_reads | `groupby_scan` | 23.07ms | 11.51ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 10.12ms | 3.94ms | 0.4× | 2.2% | PASS |
| file_reads | `index_join_scan` | 2.74ms | 3.01ms | 1.1× | 2.8% | PASS |
| file_reads | `types_table_scan` | 765.87ms | 134.78ms | 0.2× | 0.3% | PASS |
| file_reads | `table_scan` | 873.67ms | 153.02ms | 0.2× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 121.41ms | 48.21ms | 0.4× | 1.8% | PASS |
| file_writes | `oltp_bulk_insert` | 156.32ms | 86.06ms | 0.6× | 1.3% | PASS |
| file_writes | `oltp_insert` | 15.01ms | 11.57ms | 0.8× | 1.3% | PASS |
| file_writes | `oltp_update_index` | 59.44ms | 47.77ms | 0.8× | 1.5% | PASS |
| file_writes | `oltp_update_non_index` | 46.07ms | 27.65ms | 0.6× | 3.7% | PASS |
| file_writes | `oltp_delete_insert` | 52.33ms | 34.88ms | 0.7× | 1.6% | PASS |
| file_writes | `oltp_write_only` | 32.78ms | 22.01ms | 0.7× | 2.4% | PASS |
| file_writes | `types_delete_insert` | 37.85ms | 21.05ms | 0.6× | 1.6% | PASS |
| file_writes | `oltp_read_write` | 79.37ms | 51.38ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_point_select` | 31.85ms | 12.46ms | 0.4× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 12.18ms | 6.40ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 12.31ms | 3.87ms | 0.3× | 1.2% | PASS |
| ac_reads | `oltp_order_range` | 2.50ms | 1.25ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 3.11ms | 1.75ms | 0.6× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 3.75ms | 2.47ms | 0.7× | 1.8% | PASS |
| ac_reads | `select_random_points` | 19.37ms | 10.25ms | 0.5× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 5.65ms | 2.25ms | 0.4× | 2.3% | PASS |
| ac_reads | `covering_index_scan` | 5.69ms | 1.99ms | 0.3× | 1.8% | PASS |
| ac_reads | `groupby_scan` | 23.08ms | 11.70ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 9.94ms | 4.20ms | 0.4× | 3.0% | PASS |
| ac_reads | `index_join_scan` | 2.90ms | 3.17ms | 1.1× | 2.1% | PASS |
| ac_reads | `types_table_scan` | 771.75ms | 135.90ms | 0.2× | 0.4% | PASS |
| ac_reads | `table_scan` | 872.09ms | 153.18ms | 0.2× | 0.6% | PASS |
| ac_reads | `oltp_read_only` | 103.74ms | 48.97ms | 0.5× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.33ms | 10.64ms | 1.1× | 1.3% | PASS |
| ac_writes | `oltp_insert_ac` | 10.99ms | 16.96ms | 1.5× | 3.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 11.00ms | 20.35ms | 1.9× | 1.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.27ms | 13.81ms | 1.5× | 2.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.52ms | 18.29ms | 1.7× | 2.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.32ms | 17.14ms | 1.7× | 2.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.49ms | 14.07ms | 1.5× | 1.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.90ms | 19.50ms | 1.4× | 1.0% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 34.57ms | 10.27ms | 0.3× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 20.35ms | 12.47ms | 0.6× | 1.4% | PASS |
| mem_reads | `oltp_sum_range` | 18.37ms | 3.18ms | 0.2× | 1.6% | PASS |
| mem_reads | `oltp_order_range` | 3.58ms | 1.94ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 4.66ms | 2.69ms | 0.6× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 4.62ms | 2.00ms | 0.4× | 2.5% | PASS |
| mem_reads | `select_random_points` | 28.59ms | 10.22ms | 0.4× | 1.8% | PASS |
| mem_reads | `select_random_ranges` | 7.88ms | 2.07ms | 0.3× | 1.2% | PASS |
| mem_reads | `covering_index_scan` | 7.93ms | 1.66ms | 0.2× | 1.9% | PASS |
| mem_reads | `groupby_scan` | 37.08ms | 21.51ms | 0.6× | 0.7% | PASS |
| mem_reads | `index_join` | 8.06ms | 3.97ms | 0.5× | 1.8% | PASS |
| mem_reads | `index_join_scan` | 4.03ms | 2.97ms | 0.7× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 1.07s | 155.88ms | 0.1× | 0.5% | PASS |
| mem_reads | `table_scan` | 1.26s | 176.87ms | 0.1× | 1.0% | PASS |
| mem_reads | `oltp_read_only` | 155.91ms | 72.55ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 249.55ms | 117.37ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 19.29ms | 12.68ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 69.23ms | 49.62ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 53.95ms | 29.13ms | 0.5× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 51.30ms | 35.38ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 28.18ms | 21.00ms | 0.7× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 34.22ms | 20.96ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_read_write` | 105.40ms | 62.44ms | 0.6× | 1.4% | PASS |
| file_reads | `oltp_point_select` | 100.97ms | 24.52ms | 0.2× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 27.40ms | 13.90ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_sum_range` | 25.67ms | 4.65ms | 0.2× | 1.7% | PASS |
| file_reads | `oltp_order_range` | 4.48ms | 2.18ms | 0.5× | 1.9% | PASS |
| file_reads | `oltp_distinct_range` | 5.66ms | 2.95ms | 0.5× | 2.1% | PASS |
| file_reads | `oltp_index_scan` | 11.42ms | 3.66ms | 0.3× | 1.3% | PASS |
| file_reads | `select_random_points` | 37.38ms | 11.94ms | 0.3× | 1.7% | PASS |
| file_reads | `select_random_ranges` | 14.96ms | 3.59ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 15.08ms | 3.34ms | 0.2× | 0.9% | PASS |
| file_reads | `groupby_scan` | 38.07ms | 21.73ms | 0.6× | 0.8% | PASS |
| file_reads | `index_join` | 12.19ms | 5.10ms | 0.4× | 1.3% | PASS |
| file_reads | `index_join_scan` | 5.01ms | 3.16ms | 0.6× | 1.7% | PASS |
| file_reads | `types_table_scan` | 1.07s | 156.71ms | 0.1× | 0.8% | PASS |
| file_reads | `table_scan` | 1.26s | 175.56ms | 0.1× | 1.3% | PASS |
| file_reads | `oltp_read_only` | 255.57ms | 92.62ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 265.82ms | 133.06ms | 0.5× | 1.3% | PASS |
| file_writes | `oltp_insert` | 26.57ms | 16.10ms | 0.6× | 2.0% | PASS |
| file_writes | `oltp_update_index` | 98.33ms | 58.96ms | 0.6× | 1.2% | PASS |
| file_writes | `oltp_update_non_index` | 78.73ms | 35.48ms | 0.5× | 1.5% | PASS |
| file_writes | `oltp_delete_insert` | 79.20ms | 43.27ms | 0.5× | 2.5% | PASS |
| file_writes | `oltp_write_only` | 52.81ms | 27.77ms | 0.5× | 3.4% | PASS |
| file_writes | `types_delete_insert` | 51.70ms | 28.04ms | 0.5× | 2.9% | PASS |
| file_writes | `oltp_read_write` | 132.70ms | 69.33ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 56.71ms | 24.59ms | 0.4× | 1.0% | PASS |
| ac_reads | `oltp_range_select` | 23.45ms | 13.94ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 21.28ms | 4.70ms | 0.2× | 1.7% | PASS |
| ac_reads | `oltp_order_range` | 4.05ms | 2.20ms | 0.5× | 2.9% | PASS |
| ac_reads | `oltp_distinct_range` | 5.11ms | 2.97ms | 0.6× | 2.2% | PASS |
| ac_reads | `oltp_index_scan` | 7.23ms | 3.65ms | 0.5× | 1.0% | PASS |
| ac_reads | `select_random_points` | 32.01ms | 11.90ms | 0.4× | 1.4% | PASS |
| ac_reads | `select_random_ranges` | 10.39ms | 3.58ms | 0.3× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 10.74ms | 3.32ms | 0.3× | 1.5% | PASS |
| ac_reads | `groupby_scan` | 37.48ms | 21.72ms | 0.6× | 0.8% | PASS |
| ac_reads | `index_join` | 9.84ms | 5.10ms | 0.5× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 4.52ms | 3.18ms | 0.7× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 1.07s | 156.89ms | 0.1× | 0.8% | PASS |
| ac_reads | `table_scan` | 1.26s | 176.05ms | 0.1× | 1.1% | PASS |
| ac_reads | `oltp_read_only` | 190.00ms | 93.28ms | 0.5× | 1.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.16ms | 26.87ms | 1.3× | 9.9% | PASS |
| ac_writes | `oltp_insert_ac` | 24.06ms | 35.46ms | 1.5× | 4.2% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.60ms | 39.51ms | 1.5× | 7.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.03ms | 29.32ms | 1.3× | 6.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.38ms | 37.65ms | 1.5× | 5.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.07ms | 35.68ms | 1.5× | 5.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.36ms | 33.14ms | 1.5× | 10.6% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.62ms | 39.78ms | 1.3× | 5.1% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 3m 15s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 2,147 | 2,565 | 1.19× | 3,475 | 3,091 | 0.89× |
| `orm` | 91 | 81 | 0.89× | 239 | 124 | 0.52× |
| `cte` | 90 | 83 | 0.92× | 82 | 83 | 1.01× |
| `json` | 384 | 366 | 0.95× | 1,469 | 1,245 | 0.85× |
| `fp` | 42 | 43 | 1.02× | 41 | 49 | 1.20× |
| `parsenumber` | 17 | 1 | 0.06× | 16 | 2 | 0.12× |
| `orindex` | 296 | 314 | 1.06× | 301 | 319 | 1.06× |
| `star` | 24 | 28 | 1.17× | 30 | 47 | 1.57× |
| `app` | 62 | 35 | 0.56× | 196 | 213 | 1.09× |
| **TOTAL** | **3,153** | **3,516** | **1.12×** | **5,849** | **5,173** | **0.88×** |

## Version-control latency

Wall time: 5m 59s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 21.88ms | 38.00ms | 57.6% | 1.1% | PASS |
| `status_dirty_many_tables` | 23.59ms | 42.00ms | 56.2% | 0.9% | PASS |
| `diff_regular_working_one_table` | 22.50ms | 33.00ms | 68.2% | 0.6% | PASS |
| `diff_regular_working_many_tables` | 23.17ms | 50.00ms | 46.3% | 0.7% | PASS |
| `diff_stat_working_many_tables` | 23.17ms | 48.00ms | 48.3% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 24.26ms | 48.00ms | 50.5% | 0.7% | PASS |
| `branch_list_many_branches` | 19.46ms | 25.00ms | 77.8% | 1.0% | PASS |
| `branch_create_delete` | 23.44ms | 27.00ms | 86.8% | 0.9% | PASS |
| `at_literal_deep_history` | 20.39ms | 28.00ms | 72.8% | 1.0% | PASS |
| `diff_literal_deep_history` | 20.48ms | 28.00ms | 73.1% | 1.2% | PASS |
| `history_literal_deep_history` | 21.41ms | 30.00ms | 71.4% | 0.8% | PASS |
| `checkout_branch_clean` | 22.95ms | 43.00ms | 53.4% | 0.8% | PASS |
| `merge_data_no_conflicts` | 22.48ms | 33.00ms | 68.1% | 1.0% | PASS |
| `merge_data_secondary_index` | 292.77ms | 944.00ms | 31.0% | 0.7% | PASS |
| `merge_schema_no_conflicts` | 21.53ms | 24.00ms | 89.7% | 1.5% | PASS |
| `merge_data_conflicts` | 24.69ms | 33.00ms | 74.8% | 1.1% | PASS |
| `merge_data_conflicts_with_resolve` | 26.69ms | 34.00ms | 78.5% | 0.7% | PASS |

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

candidate: 81c255a.

Fixture file bytes: base 107,967,242; delta 115,939,859.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 565.921 | 495.090–604.498 | 39.306 | 176.70 | 107967242 |
| push_initial | candidate | 619.694 | 608.946–721.750 | 203.317 | 161.37 | 107956976 |
| clone_initial | candidate | 692.024 | 630.883–770.255 | 202.820 | 144.50 | 108474990 |
| push_noop | candidate | 0.856 | 0.828–0.955 | 0.324 | — | 0 |
| fetch_noop | candidate | 0.070 | 0.069–0.087 | 0.072 | — | 0 |
| push_incremental | candidate | 62.100 | 61.713–70.697 | 37.924 | 16.10 | 7971492 |
| fetch_incremental | candidate | 75.012 | 72.500–75.615 | 45.669 | 13.33 | 7972002 |
| pull_fast_forward | candidate | 78.670 | 73.083–79.765 | 46.346 | 12.71 | 7972762 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.64 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.78 | 110.033 | 109.519 | 2298 | 1685 |
| push_noop | candidate | 46.57 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 46.57 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 46.57 | 9.961 | 7.972 | 691 | 125 |
| fetch_incremental | candidate | 46.57 | 11.070 | 7.972 | 709 | 125 |
| pull_fast_forward | candidate | 46.57 | 11.073 | 9.018 | 725 | 142 |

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

candidate: 81c255a.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 3256.478 | 3166.654–4110.497 | 530.695 | 307.08 | 1079662637 |
| push_initial | candidate | 4018.350 | 3947.140–4217.900 | 1272.130 | 248.86 | 1079566479 |
| clone_initial | candidate | 3950.995 | 3889.038–3955.476 | 1468.368 | 253.10 | 1102407281 |
| push_noop | candidate | 0.438 | 0.419–0.458 | 0.185 | — | 0 |
| fetch_noop | candidate | 0.061 | 0.057–0.065 | 0.062 | — | 0 |
| push_incremental | candidate | 134.616 | 133.940–136.107 | 131.952 | 7.43 | 15821583 |
| fetch_incremental | candidate | 252.088 | 249.702–258.692 | 249.293 | 3.97 | 15822093 |
| pull_fast_forward | candidate | 253.722 | 247.780–254.813 | 249.982 | 3.94 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.20 | 1103.602 | 1079.567 | 23411 | 16530 |
| clone_initial | candidate | 144.57 | 1103.633 | 1103.454 | 23468 | 16950 |
| push_noop | candidate | 49.26 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.26 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.55 | 31.690 | 15.822 | 4295 | 245 |
| fetch_incremental | candidate | 49.26 | 42.964 | 15.822 | 6203 | 245 |
| pull_fast_forward | candidate | 49.26 | 42.967 | 16.869 | 6219 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
