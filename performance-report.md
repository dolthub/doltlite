# DoltLite Performance Report

> Nightly result: **FAIL**
>
> Generated: 2026-12-05 11:03 UTC
>
> Commit: [`f6d36a59394485d89e787049c42a0820d7e40b76`](https://github.com/dolthub/doltlite/commit/f6d36a59394485d89e787049c42a0820d7e40b76)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/47504744815)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 1.15× | 1.4% | **FAIL** |
| Writes | 1.65× | 1.1% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.90× | 1.2% | **PASS** |
| Writes | 1.19× | 2.9% | **PASS** |
| Autocommit writes | 2.05× | 2.3% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 1.14× | 1.3% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 1.12× | 2.8% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 1.16× | 2.2% | **FAIL** |
| In-memory | Reads | compositepk | 15 | 55 | 1.19× | 1.0% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.56× | 1.1% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.71× | 1.1% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.71× | 1.4% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.63× | 1.0% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.81× | 1.2% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.96× | 2.5% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.80× | 1.2% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 1.02× | 1.1% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.94× | 10.1% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 1.38× | 2.4% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 1.08× | 4.8% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 1.39× | 1.6% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 1.05× | 1.0% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 1.06× | 1.4% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 1.04× | 1.5% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 1.14× | 1.4% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 2.36× | 17.8% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 2.12× | 2.0% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.65× | 2.0% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 2.07× | 2.4% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 19.26ms | 22.66ms | 1.2× | 1.3% | PASS |
| mem_reads | `oltp_range_select` | 8.49ms | 9.66ms | 1.1× | 1.6% | PASS |
| mem_reads | `oltp_sum_range` | 7.62ms | 8.88ms | 1.2× | 1.3% | PASS |
| mem_reads | `oltp_order_range` | 2.15ms | 2.37ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_distinct_range` | 2.96ms | 3.19ms | 1.1× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.11ms | 3.92ms | 1.3× | 1.6% | PASS |
| mem_reads | `select_random_points` | 10.09ms | 9.37ms | 0.9× | 1.2% | PASS |
| mem_reads | `select_random_ranges` | 3.66ms | 3.70ms | 1.0× | 1.8% | PASS |
| mem_reads | `covering_index_scan` | 6.00ms | 8.42ms | 1.4× | 1.3% | PASS |
| mem_reads | `groupby_scan` | 25.41ms | 27.41ms | 1.1× | 0.4% | PASS |
| mem_reads | `index_join` | 4.54ms | 6.41ms | 1.4× | 1.4% | PASS |
| mem_reads | `index_join_scan` | 2.63ms | 4.57ms | 1.7× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 839.99ms | 640.87ms | 0.8× | 0.5% | PASS |
| mem_reads | `table_scan` | 949.68ms | 724.07ms | 0.8× | 0.4% | PASS |
| mem_reads | `oltp_read_only` | 80.64ms | 91.33ms | 1.1× | 0.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 143.30ms | 209.82ms | 1.5× | 1.1% | PASS |
| mem_writes | `oltp_insert` | 12.29ms | 20.44ms | 1.7× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 40.35ms | 70.26ms | 1.7× | 1.0% | PASS |
| mem_writes | `oltp_update_non_index` | 28.48ms | 42.99ms | 1.5× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 35.90ms | 56.05ms | 1.6× | 1.6% | PASS |
| mem_writes | `oltp_write_only` | 18.01ms | 33.67ms | 1.9× | 0.9% | PASS |
| mem_writes | `types_delete_insert` | 19.81ms | 23.51ms | 1.2× | 1.7% | PASS |
| mem_writes | `oltp_read_write` | 51.48ms | 76.43ms | 1.5× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 80.52ms | 39.02ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 15.17ms | 11.44ms | 0.8× | 1.8% | PASS |
| file_reads | `oltp_sum_range` | 14.13ms | 10.71ms | 0.8× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 2.92ms | 2.63ms | 0.9× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.67ms | 3.46ms | 0.9× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 9.55ms | 6.01ms | 0.6× | 1.2% | PASS |
| file_reads | `select_random_points` | 17.01ms | 11.46ms | 0.7× | 1.9% | PASS |
| file_reads | `select_random_ranges` | 9.92ms | 5.52ms | 0.6× | 1.2% | PASS |
| file_reads | `covering_index_scan` | 12.59ms | 10.49ms | 0.8× | 0.5% | PASS |
| file_reads | `groupby_scan` | 26.22ms | 27.84ms | 1.1× | 0.5% | PASS |
| file_reads | `index_join` | 8.17ms | 7.95ms | 1.0× | 1.2% | PASS |
| file_reads | `index_join_scan` | 3.38ms | 4.80ms | 1.4× | 1.0% | PASS |
| file_reads | `types_table_scan` | 848.77ms | 643.40ms | 0.8× | 0.9% | PASS |
| file_reads | `table_scan` | 958.68ms | 726.51ms | 0.8× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 167.96ms | 114.19ms | 0.7× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 192.12ms | 261.50ms | 1.4× | 5.5% | PASS |
| file_writes | `oltp_insert` | 28.80ms | 33.51ms | 1.2× | 11.6% | PASS |
| file_writes | `oltp_update_index` | 147.44ms | 129.22ms | 0.9× | 12.9% | PASS |
| file_writes | `oltp_update_non_index` | 112.84ms | 85.38ms | 0.8× | 5.9% | PASS |
| file_writes | `oltp_delete_insert` | 124.97ms | 103.57ms | 0.8× | 8.6% | PASS |
| file_writes | `oltp_write_only` | 91.34ms | 77.21ms | 0.8× | 16.4% | PASS |
| file_writes | `types_delete_insert` | 74.54ms | 54.03ms | 0.7× | 6.9% | PASS |
| file_writes | `oltp_read_write` | 145.83ms | 121.61ms | 0.8× | 19.5% | PASS |
| ac_reads | `oltp_point_select` | 39.57ms | 39.06ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 11.36ms | 11.54ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_sum_range` | 10.41ms | 10.82ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 2.55ms | 2.64ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_distinct_range` | 3.32ms | 3.49ms | 1.0× | 1.0% | PASS |
| ac_reads | `oltp_index_scan` | 5.65ms | 6.02ms | 1.1× | 0.8% | PASS |
| ac_reads | `select_random_points` | 13.21ms | 11.61ms | 0.9× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 5.97ms | 5.53ms | 0.9× | 0.9% | PASS |
| ac_reads | `covering_index_scan` | 8.55ms | 10.49ms | 1.2× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 25.84ms | 27.86ms | 1.1× | 0.6% | PASS |
| ac_reads | `index_join` | 6.18ms | 7.98ms | 1.3× | 1.0% | PASS |
| ac_reads | `index_join_scan` | 3.04ms | 4.87ms | 1.6× | 1.4% | PASS |
| ac_reads | `types_table_scan` | 849.43ms | 645.03ms | 0.8× | 0.7% | PASS |
| ac_reads | `table_scan` | 979.92ms | 728.94ms | 0.7× | 1.4% | PASS |
| ac_reads | `oltp_read_only` | 113.44ms | 116.14ms | 1.0× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 17.18ms | 28.83ms | 1.7× | 9.4% | PASS |
| ac_writes | `oltp_insert_ac` | 19.25ms | 44.96ms | 2.3× | 10.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 22.74ms | 73.30ms | 3.2× | 22.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 18.42ms | 40.23ms | 2.2× | 28.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 21.34ms | 54.46ms | 2.6× | 36.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 19.72ms | 51.33ms | 2.6× | 23.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 17.67ms | 39.00ms | 2.2× | 13.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 23.32ms | 55.56ms | 2.4× | 11.8% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.05ms | 24.25ms | 1.0× | 1.4% | PASS |
| mem_reads | `oltp_range_select` | 11.44ms | 11.89ms | 1.0× | 5.6% | PASS |
| mem_reads | `oltp_sum_range` | 10.89ms | 10.97ms | 1.0× | 6.9% | PASS |
| mem_reads | `oltp_order_range` | 2.19ms | 2.42ms | 1.1× | 3.8% | PASS |
| mem_reads | `oltp_distinct_range` | 2.83ms | 3.14ms | 1.1× | 2.8% | PASS |
| mem_reads | `oltp_index_scan` | 2.66ms | 4.00ms | 1.5× | 2.8% | PASS |
| mem_reads | `select_random_points` | 15.56ms | 15.11ms | 1.0× | 5.4% | PASS |
| mem_reads | `select_random_ranges` | 4.29ms | 4.23ms | 1.0× | 6.3% | PASS |
| mem_reads | `covering_index_scan` | 4.88ms | 7.30ms | 1.5× | 0.3% | PASS |
| mem_reads | `groupby_scan` | 22.79ms | 25.71ms | 1.1× | 0.8% | PASS |
| mem_reads | `index_join` | 8.55ms | 7.21ms | 0.8× | 4.1% | PASS |
| mem_reads | `index_join_scan` | 2.37ms | 4.40ms | 1.9× | 2.6% | PASS |
| mem_reads | `types_table_scan` | 775.28ms | 606.00ms | 0.8× | 0.8% | PASS |
| mem_reads | `table_scan` | 870.32ms | 683.48ms | 0.8× | 1.8% | PASS |
| mem_reads | `oltp_read_only` | 89.08ms | 98.27ms | 1.1× | 1.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 144.13ms | 194.31ms | 1.3× | 0.3% | PASS |
| mem_writes | `oltp_insert` | 11.36ms | 22.70ms | 2.0× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 41.91ms | 85.50ms | 2.0× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 28.87ms | 51.13ms | 1.8× | 1.7% | PASS |
| mem_writes | `oltp_delete_insert` | 34.38ms | 61.75ms | 1.8× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 16.75ms | 35.29ms | 2.1× | 2.0% | PASS |
| mem_writes | `types_delete_insert` | 24.78ms | 31.17ms | 1.3× | 3.7% | PASS |
| mem_writes | `oltp_read_write` | 63.20ms | 88.97ms | 1.4× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 43.88ms | 28.59ms | 0.7× | 1.4% | PASS |
| file_reads | `oltp_range_select` | 12.73ms | 12.49ms | 1.0× | 4.5% | PASS |
| file_reads | `oltp_sum_range` | 12.80ms | 11.64ms | 0.9× | 4.9% | PASS |
| file_reads | `oltp_order_range` | 2.43ms | 2.49ms | 1.0× | 3.7% | PASS |
| file_reads | `oltp_distinct_range` | 3.07ms | 3.23ms | 1.1× | 2.4% | PASS |
| file_reads | `oltp_index_scan` | 4.82ms | 4.57ms | 0.9× | 1.7% | PASS |
| file_reads | `select_random_points` | 19.25ms | 16.76ms | 0.9× | 2.6% | PASS |
| file_reads | `select_random_ranges` | 6.51ms | 4.73ms | 0.7× | 2.5% | PASS |
| file_reads | `covering_index_scan` | 6.99ms | 7.83ms | 1.1× | 0.5% | PASS |
| file_reads | `groupby_scan` | 23.35ms | 26.05ms | 1.1× | 0.5% | PASS |
| file_reads | `index_join` | 9.96ms | 7.48ms | 0.8× | 3.1% | PASS |
| file_reads | `index_join_scan` | 2.84ms | 5.38ms | 1.9× | 4.2% | PASS |
| file_reads | `types_table_scan` | 836.30ms | 615.63ms | 0.7× | 5.9% | PASS |
| file_reads | `table_scan` | 881.74ms | 684.00ms | 0.8× | 1.9% | PASS |
| file_reads | `oltp_read_only` | 121.09ms | 106.38ms | 0.9× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 159.74ms | 208.28ms | 1.3× | 1.1% | PASS |
| file_writes | `oltp_insert` | 15.08ms | 26.99ms | 1.8× | 1.6% | PASS |
| file_writes | `oltp_update_index` | 62.97ms | 100.51ms | 1.6× | 3.0% | PASS |
| file_writes | `oltp_update_non_index` | 47.47ms | 63.84ms | 1.3× | 2.8% | PASS |
| file_writes | `oltp_delete_insert` | 53.22ms | 71.75ms | 1.3× | 2.1% | PASS |
| file_writes | `oltp_write_only` | 32.54ms | 45.14ms | 1.4× | 3.4% | PASS |
| file_writes | `types_delete_insert` | 42.43ms | 39.15ms | 0.9× | 2.6% | PASS |
| file_writes | `oltp_read_write` | 79.13ms | 100.98ms | 1.3× | 1.8% | PASS |
| ac_reads | `oltp_point_select` | 31.16ms | 29.16ms | 0.9× | 1.4% | PASS |
| ac_reads | `oltp_range_select` | 13.39ms | 13.07ms | 1.0× | 2.1% | PASS |
| ac_reads | `oltp_sum_range` | 13.91ms | 12.49ms | 0.9× | 0.9% | PASS |
| ac_reads | `oltp_order_range` | 2.66ms | 2.74ms | 1.0× | 1.2% | PASS |
| ac_reads | `oltp_distinct_range` | 3.18ms | 3.36ms | 1.1× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 3.65ms | 5.02ms | 1.4× | 1.7% | PASS |
| ac_reads | `select_random_points` | 17.96ms | 16.21ms | 0.9× | 3.5% | PASS |
| ac_reads | `select_random_ranges` | 5.35ms | 4.76ms | 0.9× | 3.4% | PASS |
| ac_reads | `covering_index_scan` | 5.62ms | 7.92ms | 1.4× | 0.9% | PASS |
| ac_reads | `groupby_scan` | 23.43ms | 26.13ms | 1.1× | 0.5% | PASS |
| ac_reads | `index_join` | 10.07ms | 7.86ms | 0.8× | 2.9% | PASS |
| ac_reads | `index_join_scan` | 2.77ms | 5.44ms | 2.0× | 2.9% | PASS |
| ac_reads | `types_table_scan` | 775.50ms | 606.63ms | 0.8× | 0.8% | PASS |
| ac_reads | `table_scan` | 887.55ms | 684.33ms | 0.8× | 1.4% | PASS |
| ac_reads | `oltp_read_only` | 99.19ms | 104.31ms | 1.1× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.10ms | 12.69ms | 1.4× | 1.1% | PASS |
| ac_writes | `oltp_insert_ac` | 10.14ms | 18.72ms | 1.8× | 1.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.42ms | 31.23ms | 3.0× | 2.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.87ms | 16.64ms | 1.9× | 2.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.91ms | 24.73ms | 2.5× | 2.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.75ms | 23.03ms | 2.4× | 2.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.06ms | 16.75ms | 1.9× | 1.6% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.95ms | 27.92ms | 2.2× | 2.1% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 19.61ms | 21.33ms | 1.1× | 2.2% | PASS |
| mem_reads | `oltp_range_select` | 8.41ms | 9.20ms | 1.1× | 2.7% | PASS |
| mem_reads | `oltp_sum_range` | 8.11ms | 8.88ms | 1.1× | 3.4% | PASS |
| mem_reads | `oltp_order_range` | 1.86ms | 2.01ms | 1.1× | 2.5% | PASS |
| mem_reads | `oltp_distinct_range` | 2.41ms | 2.50ms | 1.0× | 2.3% | PASS |
| mem_reads | `oltp_index_scan` | 2.34ms | 3.86ms | 1.6× | 2.0% | PASS |
| mem_reads | `select_random_points` | 12.72ms | 13.34ms | 1.0× | 2.9% | PASS |
| mem_reads | `select_random_ranges` | 3.82ms | 3.84ms | 1.0× | 3.0% | PASS |
| mem_reads | `covering_index_scan` | 4.11ms | 6.08ms | 1.5× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 20.00ms | 20.40ms | 1.0× | 1.8% | PASS |
| mem_reads | `index_join` | 6.97ms | 6.47ms | 0.9× | 2.8% | PASS |
| mem_reads | `index_join_scan` | 2.10ms | 4.88ms | 2.3× | 1.4% | FAIL |
| mem_reads | `types_table_scan` | 700.96ms | 508.49ms | 0.7× | 0.5% | PASS |
| mem_reads | `table_scan` | 806.88ms | 584.00ms | 0.7× | 0.8% | PASS |
| mem_reads | `oltp_read_only` | 76.98ms | 80.97ms | 1.1× | 1.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 150.75ms | 213.29ms | 1.4× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 12.10ms | 25.44ms | 2.1× | 1.1% | PASS |
| mem_writes | `oltp_update_index` | 41.06ms | 83.56ms | 2.0× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 29.81ms | 49.39ms | 1.7× | 2.1% | PASS |
| mem_writes | `oltp_delete_insert` | 32.10ms | 58.61ms | 1.8× | 1.5% | PASS |
| mem_writes | `oltp_write_only` | 17.21ms | 35.25ms | 2.0× | 1.7% | PASS |
| mem_writes | `types_delete_insert` | 23.18ms | 27.88ms | 1.2× | 3.0% | PASS |
| mem_writes | `oltp_read_write` | 51.33ms | 76.15ms | 1.5× | 1.4% | PASS |
| file_reads | `oltp_point_select` | 71.64ms | 35.55ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_range_select` | 14.87ms | 11.11ms | 0.7× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 14.04ms | 10.27ms | 0.7× | 1.5% | PASS |
| file_reads | `oltp_order_range` | 2.59ms | 2.24ms | 0.9× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.09ms | 2.71ms | 0.9× | 0.9% | PASS |
| file_reads | `oltp_index_scan` | 7.54ms | 5.25ms | 0.7× | 1.2% | PASS |
| file_reads | `select_random_points` | 18.54ms | 14.01ms | 0.8× | 1.3% | PASS |
| file_reads | `select_random_ranges` | 9.02ms | 5.08ms | 0.6× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 9.14ms | 7.32ms | 0.8× | 1.2% | PASS |
| file_reads | `groupby_scan` | 19.62ms | 19.43ms | 1.0× | 0.7% | PASS |
| file_reads | `index_join` | 9.98ms | 7.52ms | 0.8× | 2.3% | PASS |
| file_reads | `index_join_scan` | 3.04ms | 4.72ms | 1.6× | 1.2% | PASS |
| file_reads | `types_table_scan` | 645.75ms | 467.14ms | 0.7× | 0.8% | PASS |
| file_reads | `table_scan` | 729.39ms | 530.25ms | 0.7× | 0.7% | PASS |
| file_reads | `oltp_read_only` | 147.84ms | 96.80ms | 0.7× | 1.2% | PASS |
| file_writes | `oltp_bulk_insert` | 206.47ms | 265.05ms | 1.3× | 4.4% | PASS |
| file_writes | `oltp_insert` | 19.10ms | 43.03ms | 2.3× | 9.9% | PASS |
| file_writes | `oltp_update_index` | 139.97ms | 153.50ms | 1.1× | 6.9% | PASS |
| file_writes | `oltp_update_non_index` | 119.49ms | 100.34ms | 0.8× | 4.2% | PASS |
| file_writes | `oltp_delete_insert` | 140.68ms | 116.03ms | 0.8× | 5.1% | PASS |
| file_writes | `oltp_write_only` | 97.26ms | 79.97ms | 0.8× | 5.4% | PASS |
| file_writes | `types_delete_insert` | 101.22ms | 59.26ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_read_write` | 130.85ms | 119.97ms | 0.9× | 1.2% | PASS |
| ac_reads | `oltp_point_select` | 36.40ms | 34.25ms | 0.9× | 1.6% | PASS |
| ac_reads | `oltp_range_select` | 10.46ms | 10.49ms | 1.0× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 10.15ms | 10.21ms | 1.0× | 1.9% | PASS |
| ac_reads | `oltp_order_range` | 2.16ms | 2.22ms | 1.0× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 2.66ms | 2.71ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 4.05ms | 5.24ms | 1.3× | 1.6% | PASS |
| ac_reads | `select_random_points` | 14.79ms | 13.95ms | 0.9× | 1.8% | PASS |
| ac_reads | `select_random_ranges` | 5.58ms | 5.12ms | 0.9× | 1.5% | PASS |
| ac_reads | `covering_index_scan` | 5.61ms | 7.44ms | 1.3× | 1.7% | PASS |
| ac_reads | `groupby_scan` | 19.18ms | 19.45ms | 1.0× | 1.1% | PASS |
| ac_reads | `index_join` | 7.91ms | 7.52ms | 1.0× | 2.4% | PASS |
| ac_reads | `index_join_scan` | 2.65ms | 4.70ms | 1.8× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 643.62ms | 468.13ms | 0.7× | 0.8% | PASS |
| ac_reads | `table_scan` | 728.24ms | 528.08ms | 0.7× | 0.7% | PASS |
| ac_reads | `oltp_read_only` | 93.83ms | 91.33ms | 1.0× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 22.90ms | 23.92ms | 1.0× | 2.1% | PASS |
| ac_writes | `oltp_insert_ac` | 25.91ms | 38.53ms | 1.5× | 1.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.33ms | 57.08ms | 2.3× | 5.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 19.87ms | 31.64ms | 1.6× | 1.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.09ms | 42.88ms | 1.7× | 2.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.86ms | 41.88ms | 1.8× | 2.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 18.97ms | 32.72ms | 1.7× | 1.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 26.61ms | 43.28ms | 1.6× | 3.6% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.95ms | 25.44ms | 1.2× | 1.4% | PASS |
| mem_reads | `oltp_range_select` | 14.27ms | 16.71ms | 1.2× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 13.98ms | 15.40ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_order_range` | 2.67ms | 2.99ms | 1.1× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 3.32ms | 3.70ms | 1.1× | 0.7% | PASS |
| mem_reads | `oltp_index_scan` | 3.27ms | 4.56ms | 1.4× | 2.2% | PASS |
| mem_reads | `select_random_points` | 21.05ms | 22.27ms | 1.1× | 1.0% | PASS |
| mem_reads | `select_random_ranges` | 5.24ms | 6.01ms | 1.1× | 1.2% | PASS |
| mem_reads | `covering_index_scan` | 4.90ms | 7.63ms | 1.6× | 0.9% | PASS |
| mem_reads | `groupby_scan` | 24.44ms | 29.50ms | 1.2× | 0.4% | PASS |
| mem_reads | `index_join` | 5.91ms | 8.82ms | 1.5× | 1.1% | PASS |
| mem_reads | `index_join_scan` | 2.98ms | 5.32ms | 1.8× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 777.92ms | 589.34ms | 0.8× | 0.9% | PASS |
| mem_reads | `table_scan` | 943.84ms | 675.93ms | 0.7× | 7.4% | PASS |
| mem_reads | `oltp_read_only` | 105.27ms | 120.12ms | 1.1× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 151.51ms | 193.05ms | 1.3× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 12.47ms | 21.52ms | 1.7× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 47.53ms | 87.24ms | 1.8× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 34.69ms | 54.70ms | 1.6× | 1.5% | PASS |
| mem_writes | `oltp_delete_insert` | 35.36ms | 63.91ms | 1.8× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 19.32ms | 37.19ms | 1.9× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 21.98ms | 32.23ms | 1.5× | 1.0% | PASS |
| mem_writes | `oltp_read_write` | 71.42ms | 102.92ms | 1.4× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 43.70ms | 30.82ms | 0.7× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 16.97ms | 17.48ms | 1.0× | 0.9% | PASS |
| file_reads | `oltp_sum_range` | 16.71ms | 16.17ms | 1.0× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 2.88ms | 3.09ms | 1.1× | 1.2% | PASS |
| file_reads | `oltp_distinct_range` | 3.56ms | 3.80ms | 1.1× | 1.4% | PASS |
| file_reads | `oltp_index_scan` | 5.46ms | 5.29ms | 1.0× | 1.6% | PASS |
| file_reads | `select_random_points` | 23.56ms | 23.22ms | 1.0× | 0.6% | PASS |
| file_reads | `select_random_ranges` | 7.33ms | 6.54ms | 0.9× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 7.04ms | 8.16ms | 1.2× | 0.5% | PASS |
| file_reads | `groupby_scan` | 24.85ms | 29.78ms | 1.2× | 0.4% | PASS |
| file_reads | `index_join` | 7.15ms | 9.04ms | 1.3× | 1.1% | PASS |
| file_reads | `index_join_scan` | 3.25ms | 5.40ms | 1.7× | 3.1% | PASS |
| file_reads | `types_table_scan` | 793.99ms | 589.49ms | 0.7× | 2.2% | PASS |
| file_reads | `table_scan` | 1.08s | 693.13ms | 0.6× | 10.8% | PASS |
| file_reads | `oltp_read_only` | 136.45ms | 130.65ms | 1.0× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 161.89ms | 201.72ms | 1.2× | 0.7% | PASS |
| file_writes | `oltp_insert` | 16.14ms | 25.22ms | 1.6× | 1.6% | PASS |
| file_writes | `oltp_update_index` | 62.30ms | 96.34ms | 1.5× | 2.1% | PASS |
| file_writes | `oltp_update_non_index` | 47.31ms | 59.19ms | 1.3× | 2.2% | PASS |
| file_writes | `oltp_delete_insert` | 48.93ms | 71.02ms | 1.5× | 1.8% | PASS |
| file_writes | `oltp_write_only` | 30.84ms | 44.91ms | 1.5× | 1.6% | PASS |
| file_writes | `types_delete_insert` | 30.52ms | 38.44ms | 1.3× | 1.6% | PASS |
| file_writes | `oltp_read_write` | 83.79ms | 110.62ms | 1.3× | 1.4% | PASS |
| ac_reads | `oltp_point_select` | 29.49ms | 30.57ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 15.47ms | 17.40ms | 1.1× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 15.03ms | 16.06ms | 1.1× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 2.82ms | 3.08ms | 1.1× | 2.2% | PASS |
| ac_reads | `oltp_distinct_range` | 3.47ms | 3.79ms | 1.1× | 1.8% | PASS |
| ac_reads | `oltp_index_scan` | 4.36ms | 5.33ms | 1.2× | 1.7% | PASS |
| ac_reads | `select_random_points` | 22.61ms | 23.66ms | 1.0× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 6.07ms | 6.69ms | 1.1× | 0.9% | PASS |
| ac_reads | `covering_index_scan` | 5.79ms | 8.27ms | 1.4× | 1.0% | PASS |
| ac_reads | `groupby_scan` | 24.63ms | 29.69ms | 1.2× | 0.4% | PASS |
| ac_reads | `index_join` | 6.66ms | 9.27ms | 1.4× | 1.6% | PASS |
| ac_reads | `index_join_scan` | 3.23ms | 5.54ms | 1.7× | 2.1% | PASS |
| ac_reads | `types_table_scan` | 777.23ms | 592.66ms | 0.8× | 1.4% | PASS |
| ac_reads | `table_scan` | 972.00ms | 678.64ms | 0.7× | 9.3% | PASS |
| ac_reads | `oltp_read_only` | 117.54ms | 127.46ms | 1.1× | 1.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.04ms | 13.18ms | 1.5× | 2.3% | PASS |
| ac_writes | `oltp_insert_ac` | 10.19ms | 21.44ms | 2.1× | 2.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 11.26ms | 30.26ms | 2.7× | 2.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.20ms | 16.84ms | 1.8× | 1.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.94ms | 23.10ms | 2.3× | 2.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.18ms | 22.45ms | 2.2× | 2.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.81ms | 17.32ms | 2.0× | 3.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.68ms | 28.20ms | 2.1× | 2.3% | PASS |

</details>

</details>

## Version-control latency

Wall time: 4m 24s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 31.45ms | 38.00ms | 82.8% | 1.0% | PASS |
| `status_dirty_many_tables` | 35.06ms | 42.00ms | 83.5% | 0.7% | PASS |
| `diff_regular_working_one_table` | 30.41ms | 33.00ms | 92.1% | 0.9% | PASS |
| `diff_regular_working_many_tables` | 39.55ms | 50.00ms | 79.1% | 0.7% | PASS |
| `diff_stat_working_many_tables` | 39.65ms | 48.00ms | 82.6% | 0.8% | PASS |
| `diff_schema_working_many_tables` | 40.23ms | 48.00ms | 83.8% | 0.8% | PASS |
| `branch_list_many_branches` | 22.59ms | 25.00ms | 90.4% | 0.8% | PASS |
| `branch_create_delete` | 24.98ms | 27.00ms | 92.5% | 1.0% | PASS |
| `at_literal_deep_history` | 24.57ms | 28.00ms | 87.8% | 1.1% | PASS |
| `diff_literal_deep_history` | 24.43ms | 28.00ms | 87.3% | 0.7% | PASS |
| `history_literal_deep_history` | 25.53ms | 30.00ms | 85.1% | 0.8% | PASS |
| `checkout_branch_clean` | 32.77ms | 43.00ms | 76.2% | 0.8% | PASS |
| `merge_data_no_conflicts` | 27.63ms | 33.00ms | 83.7% | 0.9% | PASS |
| `merge_data_secondary_index` | 860.34ms | 944.00ms | 91.1% | 0.4% | PASS |
| `merge_schema_no_conflicts` | 21.58ms | 24.00ms | 89.9% | 2.9% | PASS |
| `merge_data_conflicts` | 30.37ms | 33.00ms | 92.0% | 0.5% | PASS |
| `merge_data_conflicts_with_resolve` | 31.73ms | 34.00ms | 93.3% | 0.5% | PASS |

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

candidate: f6d36a5.

Fixture file bytes: base 107,968,301; delta 115,879,032.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 56.143 | 55.198–60.351 | 38.317 | 1781.17 | 107968301 |
| push_initial | candidate | 522.540 | 514.324–537.727 | 505.370 | 191.37 | 107956807 |
| clone_initial | candidate | 408.628 | 406.032–409.419 | 383.906 | 244.72 | 108475105 |
| push_noop | candidate | 0.595 | 0.574–0.729 | 0.344 | — | 0 |
| fetch_noop | candidate | 0.160 | 0.146–0.165 | 0.162 | — | 0 |
| push_incremental | candidate | 70.487 | 70.177–71.034 | 67.897 | 14.19 | 7909775 |
| fetch_incremental | candidate | 79.029 | 78.711–80.544 | 76.204 | 12.65 | 7910084 |
| pull_fast_forward | candidate | 80.209 | 78.948–82.096 | 77.197 | 12.47 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 90.45 | 242.599 | 175.875 | 19354 | 3091 |
| clone_initial | candidate | 92.21 | 110.421 | 110.833 | 3038 | 2353 |
| push_noop | candidate | 42.55 | 0.073 | 0.000 | 27 | 2 |
| fetch_noop | candidate | 42.55 | 0.068 | 0.000 | 22 | 0 |
| push_incremental | candidate | 42.55 | 10.741 | 7.910 | 1375 | 125 |
| fetch_incremental | candidate | 42.55 | 26.495 | 7.910 | 7019 | 124 |
| pull_fast_forward | candidate | 42.55 | 26.498 | 8.959 | 7035 | 142 |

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

candidate: f6d36a5.

Fixture file bytes: base 1,087,718,066; delta 1,103,525,194.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 4149.941 | 3443.841–4164.735 | 548.968 | 240.97 | 1087718066 |
| push_initial | candidate | 8374.401 | 7498.092–8543.803 | 3727.655 | 119.41 | 1079566310 |
| clone_initial | candidate | 4033.144 | 4024.957–4236.520 | 2877.686 | 247.95 | 1102407396 |
| push_noop | candidate | 0.507 | 0.389–0.514 | 0.253 | — | 0 |
| fetch_noop | candidate | 0.096 | 0.083–0.101 | 0.096 | — | 0 |
| push_incremental | candidate | 301.766 | 299.988–301.853 | 300.315 | 3.31 | 15806003 |
| fetch_incremental | candidate | 244.661 | 244.656–244.780 | 240.869 | 4.09 | 15806513 |
| pull_fast_forward | candidate | 247.779 | 246.491–249.858 | 243.583 | 4.04 | 15807273 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 136.73 | 3097.594 | 2094.295 | 278625 | 35902 |
| clone_initial | candidate | 142.23 | 1122.872 | 1133.868 | 35193 | 32259 |
| push_noop | candidate | 45.11 | 0.078 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 45.11 | 0.069 | 0.000 | 22 | 0 |
| push_incremental | candidate | 56.48 | 46.223 | 15.928 | 9989 | 313 |
| fetch_incremental | candidate | 50.64 | 61.803 | 15.928 | 13791 | 313 |
| pull_fast_forward | candidate | 50.55 | 61.806 | 16.978 | 13807 | 331 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
