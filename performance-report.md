# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-12 02:15 UTC
>
> Commit: [`e8736e92baa6438adf166408782cf74d06c6e6a7`](https://github.com/dolthub/doltlite/commit/e8736e92baa6438adf166408782cf74d06c6e6a7)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/48908724060)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.44× | 1.5% | **PASS** |
| Writes | 0.66× | 1.0% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.39× | 1.2% | **PASS** |
| Writes | 0.58× | 2.1% | **PASS** |
| Autocommit writes | 1.52× | 4.2% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.41× | 1.3% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.40× | 1.6% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.49× | 1.4% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.44× | 1.6% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.64× | 0.8% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.71× | 1.7% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.68× | 1.1% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.62× | 0.9% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.36× | 0.9% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.34× | 1.6% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.43× | 1.2% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.41× | 1.2% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.60× | 4.1% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.49× | 3.7% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.64× | 1.8% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.60× | 1.6% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.47× | 0.8% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.42× | 1.5% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.48× | 1.2% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.45× | 1.5% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.56× | 6.8% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.43× | 5.0% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.52× | 2.4% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.55× | 2.2% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 19.17ms | 6.06ms | 0.3× | 2.6% | PASS |
| mem_reads | `oltp_range_select` | 8.44ms | 5.15ms | 0.6× | 1.1% | PASS |
| mem_reads | `oltp_sum_range` | 7.50ms | 2.21ms | 0.3× | 4.0% | PASS |
| mem_reads | `oltp_order_range` | 2.11ms | 1.04ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 2.95ms | 1.56ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 3.10ms | 1.32ms | 0.4× | 2.4% | PASS |
| mem_reads | `select_random_points` | 10.08ms | 4.68ms | 0.5× | 2.1% | PASS |
| mem_reads | `select_random_ranges` | 3.64ms | 1.31ms | 0.4× | 2.5% | PASS |
| mem_reads | `covering_index_scan` | 6.01ms | 1.24ms | 0.2× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 25.66ms | 11.63ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 4.54ms | 2.46ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join_scan` | 2.58ms | 1.98ms | 0.8× | 1.1% | PASS |
| mem_reads | `types_table_scan` | 839.36ms | 119.42ms | 0.1× | 0.3% | PASS |
| mem_reads | `table_scan` | 946.88ms | 134.53ms | 0.1× | 0.2% | PASS |
| mem_reads | `oltp_read_only` | 80.68ms | 37.61ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 141.38ms | 65.73ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 12.19ms | 7.11ms | 0.6× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 39.80ms | 29.88ms | 0.8× | 0.6% | PASS |
| mem_writes | `oltp_update_non_index` | 28.01ms | 17.80ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_delete_insert` | 35.27ms | 23.64ms | 0.7× | 0.7% | PASS |
| mem_writes | `oltp_write_only` | 17.53ms | 13.01ms | 0.7× | 0.8% | PASS |
| mem_writes | `types_delete_insert` | 19.50ms | 11.77ms | 0.6× | 0.7% | PASS |
| mem_writes | `oltp_read_write` | 50.60ms | 33.40ms | 0.7× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 79.94ms | 20.87ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 14.33ms | 6.57ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_sum_range` | 13.51ms | 3.81ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 2.79ms | 1.26ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_distinct_range` | 3.56ms | 1.77ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_index_scan` | 9.33ms | 3.08ms | 0.3× | 0.9% | PASS |
| file_reads | `select_random_points` | 16.28ms | 6.86ms | 0.4× | 1.6% | PASS |
| file_reads | `select_random_ranges` | 9.66ms | 2.88ms | 0.3× | 0.6% | PASS |
| file_reads | `covering_index_scan` | 12.43ms | 2.92ms | 0.2× | 1.0% | PASS |
| file_reads | `groupby_scan` | 26.23ms | 11.86ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 7.98ms | 3.48ms | 0.4× | 1.0% | PASS |
| file_reads | `index_join_scan` | 3.33ms | 2.17ms | 0.7× | 1.3% | PASS |
| file_reads | `types_table_scan` | 840.03ms | 119.92ms | 0.1× | 0.3% | PASS |
| file_reads | `table_scan` | 949.12ms | 134.56ms | 0.1× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 167.32ms | 58.82ms | 0.4× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 179.94ms | 116.63ms | 0.6× | 4.4% | PASS |
| file_writes | `oltp_insert` | 19.67ms | 17.14ms | 0.9× | 15.1% | PASS |
| file_writes | `oltp_update_index` | 130.90ms | 78.02ms | 0.6× | 3.8% | PASS |
| file_writes | `oltp_update_non_index` | 100.62ms | 58.71ms | 0.6× | 1.4% | PASS |
| file_writes | `oltp_delete_insert` | 110.72ms | 65.77ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_write_only` | 80.62ms | 45.95ms | 0.6× | 2.7% | PASS |
| file_writes | `types_delete_insert` | 63.49ms | 30.04ms | 0.5× | 8.9% | PASS |
| file_writes | `oltp_read_write` | 120.39ms | 65.84ms | 0.5× | 6.1% | PASS |
| ac_reads | `oltp_point_select` | 38.98ms | 20.91ms | 0.5× | 0.6% | PASS |
| ac_reads | `oltp_range_select` | 10.90ms | 6.57ms | 0.6× | 0.9% | PASS |
| ac_reads | `oltp_sum_range` | 9.95ms | 3.80ms | 0.4× | 0.8% | PASS |
| ac_reads | `oltp_order_range` | 2.52ms | 1.26ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 3.29ms | 1.78ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_index_scan` | 5.54ms | 3.10ms | 0.6× | 0.7% | PASS |
| ac_reads | `select_random_points` | 12.86ms | 6.86ms | 0.5× | 0.8% | PASS |
| ac_reads | `select_random_ranges` | 5.88ms | 2.89ms | 0.5× | 0.8% | PASS |
| ac_reads | `covering_index_scan` | 8.50ms | 2.93ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 26.01ms | 11.87ms | 0.5× | 0.6% | PASS |
| ac_reads | `index_join` | 6.05ms | 3.47ms | 0.6× | 0.8% | PASS |
| ac_reads | `index_join_scan` | 2.98ms | 2.19ms | 0.7× | 1.3% | PASS |
| ac_reads | `types_table_scan` | 838.52ms | 119.87ms | 0.1× | 0.2% | PASS |
| ac_reads | `table_scan` | 948.54ms | 134.64ms | 0.1× | 0.3% | PASS |
| ac_reads | `oltp_read_only` | 109.26ms | 58.84ms | 0.5× | 0.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 16.26ms | 19.09ms | 1.2× | 8.7% | PASS |
| ac_writes | `oltp_insert_ac` | 18.63ms | 24.93ms | 1.3× | 12.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 19.31ms | 43.13ms | 2.2× | 6.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 16.54ms | 21.80ms | 1.3× | 8.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 19.08ms | 33.50ms | 1.8× | 4.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 18.11ms | 32.08ms | 1.8× | 5.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 16.22ms | 22.57ms | 1.4× | 7.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 22.19ms | 33.30ms | 1.5× | 6.2% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 35.57ms | 11.04ms | 0.3× | 1.6% | PASS |
| mem_reads | `oltp_range_select` | 16.43ms | 8.34ms | 0.5× | 1.7% | PASS |
| mem_reads | `oltp_sum_range` | 14.93ms | 3.64ms | 0.2× | 1.4% | PASS |
| mem_reads | `oltp_order_range` | 3.25ms | 1.53ms | 0.5× | 1.9% | PASS |
| mem_reads | `oltp_distinct_range` | 4.33ms | 2.26ms | 0.5× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.94ms | 2.02ms | 0.5× | 2.7% | PASS |
| mem_reads | `select_random_points` | 21.58ms | 10.80ms | 0.5× | 1.7% | PASS |
| mem_reads | `select_random_ranges` | 6.77ms | 2.28ms | 0.3× | 1.3% | PASS |
| mem_reads | `covering_index_scan` | 7.93ms | 1.72ms | 0.2× | 2.9% | PASS |
| mem_reads | `groupby_scan` | 34.71ms | 17.48ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 10.27ms | 3.92ms | 0.4× | 3.0% | PASS |
| mem_reads | `index_join_scan` | 3.67ms | 2.98ms | 0.8× | 1.1% | PASS |
| mem_reads | `types_table_scan` | 1.17s | 156.85ms | 0.1× | 1.7% | PASS |
| mem_reads | `table_scan` | 1.30s | 183.19ms | 0.1× | 1.6% | PASS |
| mem_reads | `oltp_read_only` | 142.56ms | 59.73ms | 0.4× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 235.36ms | 129.05ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 17.91ms | 15.41ms | 0.9× | 1.4% | PASS |
| mem_writes | `oltp_update_index` | 66.73ms | 54.05ms | 0.8× | 1.8% | PASS |
| mem_writes | `oltp_update_non_index` | 48.69ms | 32.13ms | 0.7× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 54.59ms | 39.35ms | 0.7× | 1.8% | PASS |
| mem_writes | `oltp_write_only` | 27.82ms | 24.00ms | 0.9× | 1.7% | PASS |
| mem_writes | `types_delete_insert` | 38.48ms | 22.57ms | 0.6× | 2.1% | PASS |
| mem_writes | `oltp_read_write` | 99.81ms | 61.03ms | 0.6× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 101.89ms | 24.99ms | 0.2× | 1.3% | PASS |
| file_reads | `oltp_range_select` | 23.83ms | 9.76ms | 0.4× | 1.8% | PASS |
| file_reads | `oltp_sum_range` | 22.32ms | 5.06ms | 0.2× | 1.2% | PASS |
| file_reads | `oltp_order_range` | 4.17ms | 1.72ms | 0.4× | 2.2% | PASS |
| file_reads | `oltp_distinct_range` | 5.26ms | 2.47ms | 0.5× | 1.8% | PASS |
| file_reads | `oltp_index_scan` | 10.75ms | 3.61ms | 0.3× | 1.0% | PASS |
| file_reads | `select_random_points` | 30.43ms | 12.38ms | 0.4× | 2.1% | PASS |
| file_reads | `select_random_ranges` | 13.70ms | 3.72ms | 0.3× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 14.97ms | 3.38ms | 0.2× | 1.2% | PASS |
| file_reads | `groupby_scan` | 35.64ms | 17.66ms | 0.5× | 0.6% | PASS |
| file_reads | `index_join` | 14.67ms | 5.03ms | 0.3× | 2.6% | PASS |
| file_reads | `index_join_scan` | 4.71ms | 3.16ms | 0.7× | 1.6% | PASS |
| file_reads | `types_table_scan` | 1.16s | 157.68ms | 0.1× | 2.4% | PASS |
| file_reads | `table_scan` | 1.32s | 183.89ms | 0.1× | 1.8% | PASS |
| file_reads | `oltp_read_only` | 242.89ms | 80.34ms | 0.3× | 1.4% | PASS |
| file_writes | `oltp_bulk_insert` | 261.03ms | 148.97ms | 0.6× | 0.8% | PASS |
| file_writes | `oltp_insert` | 25.81ms | 17.55ms | 0.7× | 2.5% | PASS |
| file_writes | `oltp_update_index` | 136.61ms | 66.42ms | 0.5× | 6.6% | PASS |
| file_writes | `oltp_update_non_index` | 98.58ms | 41.35ms | 0.4× | 6.8% | PASS |
| file_writes | `oltp_delete_insert` | 97.84ms | 49.26ms | 0.5× | 1.7% | PASS |
| file_writes | `oltp_write_only` | 83.38ms | 31.87ms | 0.4× | 11.0% | PASS |
| file_writes | `types_delete_insert` | 72.50ms | 30.39ms | 0.4× | 2.0% | PASS |
| file_writes | `oltp_read_write` | 146.05ms | 69.33ms | 0.5× | 5.0% | PASS |
| ac_reads | `oltp_point_select` | 57.36ms | 24.97ms | 0.4× | 1.7% | PASS |
| ac_reads | `oltp_range_select` | 19.58ms | 9.74ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_sum_range` | 17.88ms | 5.11ms | 0.3× | 2.0% | PASS |
| ac_reads | `oltp_order_range` | 3.75ms | 1.72ms | 0.5× | 2.5% | PASS |
| ac_reads | `oltp_distinct_range` | 4.80ms | 2.46ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 6.53ms | 3.61ms | 0.6× | 1.0% | PASS |
| ac_reads | `select_random_points` | 25.00ms | 12.39ms | 0.5× | 1.7% | PASS |
| ac_reads | `select_random_ranges` | 9.28ms | 3.70ms | 0.4× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 10.59ms | 3.38ms | 0.3× | 1.0% | PASS |
| ac_reads | `groupby_scan` | 34.95ms | 17.64ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 12.38ms | 5.03ms | 0.4× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 4.25ms | 3.17ms | 0.7× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 1.16s | 157.18ms | 0.1× | 1.4% | PASS |
| ac_reads | `table_scan` | 1.32s | 183.13ms | 0.1× | 2.1% | PASS |
| ac_reads | `oltp_read_only` | 176.94ms | 80.16ms | 0.5× | 1.3% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.27ms | 26.31ms | 1.1× | 6.2% | PASS |
| ac_writes | `oltp_insert_ac` | 25.09ms | 33.36ms | 1.3× | 5.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.59ms | 42.90ms | 1.6× | 4.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.39ms | 31.10ms | 1.4× | 5.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.21ms | 40.60ms | 1.6× | 4.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.96ms | 38.28ms | 1.5× | 5.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.39ms | 32.33ms | 1.4× | 4.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.90ms | 41.89ms | 1.4× | 3.8% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 25.09ms | 9.14ms | 0.4× | 1.6% | PASS |
| mem_reads | `oltp_range_select` | 11.54ms | 6.29ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 11.45ms | 3.52ms | 0.3× | 1.6% | PASS |
| mem_reads | `oltp_order_range` | 2.39ms | 1.24ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.04ms | 1.71ms | 0.6× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.93ms | 2.21ms | 0.8× | 1.5% | PASS |
| mem_reads | `select_random_points` | 18.05ms | 9.89ms | 0.5× | 1.1% | PASS |
| mem_reads | `select_random_ranges` | 4.76ms | 1.95ms | 0.4× | 1.7% | PASS |
| mem_reads | `covering_index_scan` | 4.97ms | 1.71ms | 0.3× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 23.22ms | 11.95ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 9.61ms | 4.30ms | 0.4× | 1.8% | PASS |
| mem_reads | `index_join_scan` | 2.75ms | 3.27ms | 1.2× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 774.11ms | 134.60ms | 0.2× | 0.7% | PASS |
| mem_reads | `table_scan` | 871.67ms | 153.64ms | 0.2× | 1.8% | PASS |
| mem_reads | `oltp_read_only` | 93.21ms | 44.10ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 144.94ms | 76.08ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 11.81ms | 8.99ms | 0.8× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 46.51ms | 37.35ms | 0.8× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 33.53ms | 21.51ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 37.86ms | 26.19ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 19.67ms | 15.15ms | 0.8× | 1.1% | PASS |
| mem_writes | `types_delete_insert` | 25.90ms | 15.25ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 63.43ms | 41.84ms | 0.7× | 0.8% | PASS |
| file_reads | `oltp_point_select` | 45.17ms | 12.28ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 13.20ms | 6.66ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_sum_range` | 13.23ms | 3.88ms | 0.3× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 2.59ms | 1.26ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.21ms | 1.72ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_index_scan` | 4.96ms | 2.45ms | 0.5× | 1.0% | PASS |
| file_reads | `select_random_points` | 20.08ms | 10.08ms | 0.5× | 1.0% | PASS |
| file_reads | `select_random_ranges` | 6.68ms | 2.12ms | 0.3× | 2.1% | PASS |
| file_reads | `covering_index_scan` | 7.02ms | 1.97ms | 0.3× | 3.0% | PASS |
| file_reads | `groupby_scan` | 23.08ms | 11.87ms | 0.5× | 0.6% | PASS |
| file_reads | `index_join` | 10.43ms | 4.24ms | 0.4× | 2.9% | PASS |
| file_reads | `index_join_scan` | 3.00ms | 3.29ms | 1.1× | 1.4% | PASS |
| file_reads | `types_table_scan` | 769.07ms | 134.85ms | 0.2× | 0.7% | PASS |
| file_reads | `table_scan` | 870.27ms | 153.13ms | 0.2× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 122.65ms | 49.08ms | 0.4× | 1.5% | PASS |
| file_writes | `oltp_bulk_insert` | 158.03ms | 89.94ms | 0.6× | 1.0% | PASS |
| file_writes | `oltp_insert` | 15.40ms | 11.66ms | 0.8× | 1.8% | PASS |
| file_writes | `oltp_update_index` | 63.55ms | 48.20ms | 0.8× | 1.5% | PASS |
| file_writes | `oltp_update_non_index` | 47.79ms | 28.88ms | 0.6× | 1.9% | PASS |
| file_writes | `oltp_delete_insert` | 54.94ms | 34.44ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_write_only` | 33.63ms | 22.07ms | 0.7× | 2.2% | PASS |
| file_writes | `types_delete_insert` | 39.20ms | 21.73ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_read_write` | 83.55ms | 51.26ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 31.71ms | 12.46ms | 0.4× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 12.49ms | 6.74ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_sum_range` | 12.48ms | 3.94ms | 0.3× | 1.5% | PASS |
| ac_reads | `oltp_order_range` | 2.52ms | 1.28ms | 0.5× | 2.1% | PASS |
| ac_reads | `oltp_distinct_range` | 3.18ms | 1.76ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_index_scan` | 3.85ms | 2.56ms | 0.7× | 1.7% | PASS |
| ac_reads | `select_random_points` | 19.41ms | 10.21ms | 0.5× | 1.4% | PASS |
| ac_reads | `select_random_ranges` | 5.64ms | 2.26ms | 0.4× | 2.0% | PASS |
| ac_reads | `covering_index_scan` | 5.72ms | 2.07ms | 0.4× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 23.22ms | 11.98ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 10.26ms | 4.65ms | 0.5× | 1.6% | PASS |
| ac_reads | `index_join_scan` | 3.01ms | 3.34ms | 1.1× | 1.1% | PASS |
| ac_reads | `types_table_scan` | 783.14ms | 137.25ms | 0.2× | 1.2% | PASS |
| ac_reads | `table_scan` | 879.98ms | 153.27ms | 0.2× | 1.2% | PASS |
| ac_reads | `oltp_read_only` | 104.19ms | 49.32ms | 0.5× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.40ms | 10.71ms | 1.1× | 1.7% | PASS |
| ac_writes | `oltp_insert_ac` | 10.57ms | 16.22ms | 1.5× | 3.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.98ms | 20.56ms | 1.9× | 2.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.05ms | 13.03ms | 1.4× | 1.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.38ms | 17.61ms | 1.7× | 2.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.34ms | 17.09ms | 1.7× | 2.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.54ms | 13.83ms | 1.4× | 2.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.93ms | 19.36ms | 1.4× | 2.1% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.31ms | 7.43ms | 0.3× | 2.4% | PASS |
| mem_reads | `oltp_range_select` | 13.88ms | 9.04ms | 0.7× | 0.8% | PASS |
| mem_reads | `oltp_sum_range` | 13.22ms | 2.69ms | 0.2× | 3.8% | PASS |
| mem_reads | `oltp_order_range` | 2.60ms | 1.45ms | 0.6× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 3.25ms | 1.92ms | 0.6× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 3.18ms | 1.61ms | 0.5× | 3.8% | PASS |
| mem_reads | `select_random_points` | 20.37ms | 7.63ms | 0.4× | 3.6% | PASS |
| mem_reads | `select_random_ranges` | 5.12ms | 1.45ms | 0.3× | 4.2% | PASS |
| mem_reads | `covering_index_scan` | 4.90ms | 1.30ms | 0.3× | 2.0% | PASS |
| mem_reads | `groupby_scan` | 24.54ms | 14.55ms | 0.6× | 0.4% | PASS |
| mem_reads | `index_join` | 5.85ms | 3.06ms | 0.5× | 1.2% | PASS |
| mem_reads | `index_join_scan` | 2.91ms | 2.61ms | 0.9× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 772.72ms | 133.73ms | 0.2× | 0.5% | PASS |
| mem_reads | `table_scan` | 873.65ms | 149.32ms | 0.2× | 1.6% | PASS |
| mem_reads | `oltp_read_only` | 102.13ms | 52.57ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 150.90ms | 66.79ms | 0.4× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 12.42ms | 7.45ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 46.22ms | 31.53ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 33.39ms | 18.62ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 34.21ms | 22.24ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 18.78ms | 13.12ms | 0.7× | 0.8% | PASS |
| mem_writes | `types_delete_insert` | 21.48ms | 14.43ms | 0.7× | 0.7% | PASS |
| mem_writes | `oltp_read_write` | 66.91ms | 41.92ms | 0.6× | 0.7% | PASS |
| file_reads | `oltp_point_select` | 42.66ms | 11.28ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 16.32ms | 9.52ms | 0.6× | 0.9% | PASS |
| file_reads | `oltp_sum_range` | 15.71ms | 3.45ms | 0.2× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 2.88ms | 1.56ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.58ms | 2.05ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 5.41ms | 2.24ms | 0.4× | 2.3% | PASS |
| file_reads | `select_random_points` | 23.38ms | 9.15ms | 0.4× | 1.1% | PASS |
| file_reads | `select_random_ranges` | 7.42ms | 1.93ms | 0.3× | 2.1% | PASS |
| file_reads | `covering_index_scan` | 7.04ms | 1.74ms | 0.2× | 1.5% | PASS |
| file_reads | `groupby_scan` | 24.94ms | 14.65ms | 0.6× | 0.6% | PASS |
| file_reads | `index_join` | 7.11ms | 3.63ms | 0.5× | 2.0% | PASS |
| file_reads | `index_join_scan` | 3.19ms | 2.69ms | 0.8× | 1.2% | PASS |
| file_reads | `types_table_scan` | 770.56ms | 134.00ms | 0.2× | 0.3% | PASS |
| file_reads | `table_scan` | 869.24ms | 149.43ms | 0.2× | 1.6% | PASS |
| file_reads | `oltp_read_only` | 133.02ms | 57.69ms | 0.4× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 162.02ms | 79.32ms | 0.5× | 1.1% | PASS |
| file_writes | `oltp_insert` | 16.32ms | 9.83ms | 0.6× | 2.0% | PASS |
| file_writes | `oltp_update_index` | 60.82ms | 40.58ms | 0.7× | 1.6% | PASS |
| file_writes | `oltp_update_non_index` | 46.33ms | 25.17ms | 0.5× | 1.5% | PASS |
| file_writes | `oltp_delete_insert` | 47.50ms | 29.39ms | 0.6× | 1.9% | PASS |
| file_writes | `oltp_write_only` | 29.97ms | 18.78ms | 0.6× | 1.7% | PASS |
| file_writes | `types_delete_insert` | 29.80ms | 19.53ms | 0.7× | 2.1% | PASS |
| file_writes | `oltp_read_write` | 79.91ms | 47.73ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_point_select` | 29.20ms | 11.27ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 15.04ms | 9.46ms | 0.6× | 0.9% | PASS |
| ac_reads | `oltp_sum_range` | 14.39ms | 3.39ms | 0.2× | 1.5% | PASS |
| ac_reads | `oltp_order_range` | 2.75ms | 1.54ms | 0.6× | 2.0% | PASS |
| ac_reads | `oltp_distinct_range` | 3.38ms | 1.99ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_index_scan` | 3.96ms | 2.03ms | 0.5× | 2.0% | PASS |
| ac_reads | `select_random_points` | 21.17ms | 8.51ms | 0.4× | 2.9% | PASS |
| ac_reads | `select_random_ranges` | 5.90ms | 1.83ms | 0.3× | 1.6% | PASS |
| ac_reads | `covering_index_scan` | 5.65ms | 1.64ms | 0.3× | 2.4% | PASS |
| ac_reads | `groupby_scan` | 24.57ms | 14.48ms | 0.6× | 0.6% | PASS |
| ac_reads | `index_join` | 6.32ms | 3.28ms | 0.5× | 2.3% | PASS |
| ac_reads | `index_join_scan` | 2.73ms | 2.21ms | 0.8× | 4.7% | PASS |
| ac_reads | `types_table_scan` | 770.09ms | 133.11ms | 0.2× | 0.4% | PASS |
| ac_reads | `table_scan` | 900.65ms | 148.97ms | 0.2× | 1.4% | PASS |
| ac_reads | `oltp_read_only` | 109.39ms | 57.07ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.66ms | 11.29ms | 1.2× | 5.1% | PASS |
| ac_writes | `oltp_insert_ac` | 10.48ms | 16.23ms | 1.5× | 2.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.79ms | 19.62ms | 1.8× | 1.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.03ms | 13.13ms | 1.5× | 2.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.78ms | 17.43ms | 1.8× | 2.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.91ms | 16.38ms | 1.7× | 2.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.65ms | 13.88ms | 1.6× | 1.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.40ms | 19.54ms | 1.5× | 2.4% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 1m 59s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,604 | 1,611 | 1.00× | 2,193 | 1,837 | 0.84× |
| `orm` | 61 | 56 | 0.92× | 94 | 69 | 0.73× |
| `cte` | 66 | 59 | 0.89× | 60 | 59 | 0.98× |
| `json` | 284 | 276 | 0.97× | 529 | 475 | 0.90× |
| `fp` | 31 | 31 | 1.00× | 29 | 34 | 1.17× |
| `parsenumber` | 12 | 1 | 0.08× | 12 | 1 | 0.08× |
| `orindex` | 222 | 209 | 0.94× | 222 | 211 | 0.95× |
| `star` | 18 | 21 | 1.17× | 19 | 27 | 1.42× |
| `app` | 46 | 27 | 0.59× | 139 | 156 | 1.12× |
| **TOTAL** | **2,344** | **2,291** | **0.98×** | **3,297** | **2,869** | **0.87×** |

## Version-control latency

Wall time: 4m 10s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 15.55ms | 30.00ms | 51.8% | 1.3% | PASS |
| `status_dirty_many_tables` | 17.47ms | 29.00ms | 60.2% | 1.2% | PASS |
| `diff_regular_working_one_table` | 16.70ms | 28.00ms | 59.6% | 0.7% | PASS |
| `diff_regular_working_many_tables` | 17.21ms | 29.00ms | 59.3% | 0.4% | PASS |
| `diff_stat_working_many_tables` | 17.38ms | 29.00ms | 59.9% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 18.02ms | 30.00ms | 60.1% | 1.1% | PASS |
| `branch_list_many_branches` | 14.51ms | 21.00ms | 69.1% | 0.5% | PASS |
| `branch_create_delete` | 16.32ms | 26.00ms | 62.8% | 0.5% | PASS |
| `at_literal_deep_history` | 13.96ms | 25.00ms | 55.8% | 0.6% | PASS |
| `diff_literal_deep_history` | 13.92ms | 25.00ms | 55.7% | 0.3% | PASS |
| `history_literal_deep_history` | 14.42ms | 25.00ms | 57.7% | 0.3% | PASS |
| `checkout_branch_clean` | 15.15ms | 27.00ms | 56.1% | 0.7% | PASS |
| `merge_data_no_conflicts` | 16.34ms | 24.00ms | 68.1% | 0.4% | PASS |
| `merge_data_secondary_index` | 162.61ms | 321.00ms | 50.7% | 0.7% | PASS |
| `merge_schema_no_conflicts` | 14.21ms | 24.00ms | 59.2% | 0.3% | PASS |
| `merge_data_conflicts` | 18.53ms | 27.00ms | 68.6% | 0.3% | PASS |
| `merge_data_conflicts_with_resolve` | 20.07ms | 30.00ms | 66.9% | 0.4% | PASS |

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

candidate: e8736e9.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 49.989 | 46.147–60.755 | 45.982 | 2000.44 | 107967242 |
| push_initial | candidate | 149.411 | 144.495–155.534 | 147.254 | 669.29 | 107956976 |
| clone_initial | candidate | 171.467 | 165.074–173.005 | 162.839 | 583.20 | 108474990 |
| push_noop | candidate | 0.325 | 0.266–0.347 | 0.170 | — | 0 |
| fetch_noop | candidate | 0.061 | 0.055–0.065 | 0.062 | — | 0 |
| push_incremental | candidate | 29.393 | 28.839–31.066 | 28.547 | 34.02 | 7909775 |
| fetch_incremental | candidate | 35.297 | 34.835–35.830 | 34.384 | 28.33 | 7910084 |
| pull_fast_forward | candidate | 36.319 | 35.875–36.506 | 35.053 | 27.53 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.80 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.75 | 110.033 | 109.518 | 2298 | 1685 |
| push_noop | candidate | 46.70 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 46.70 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 46.70 | 9.905 | 7.910 | 678 | 124 |
| fetch_incremental | candidate | 46.70 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 46.70 | 18.657 | 8.956 | 824 | 140 |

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

candidate: e8736e9.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 5821.559 | 5798.778–5910.032 | 328.965 | 171.78 | 1079662637 |
| push_initial | candidate | 6598.990 | 6579.385–6679.939 | 1275.983 | 151.54 | 1079566479 |
| clone_initial | candidate | 6917.448 | 6908.276–6948.540 | 1495.696 | 144.56 | 1102407281 |
| push_noop | candidate | 0.684 | 0.678–0.921 | 0.195 | — | 0 |
| fetch_noop | candidate | 0.077 | 0.062–0.077 | 0.078 | — | 0 |
| push_incremental | candidate | 211.945 | 206.737–212.805 | 131.173 | 4.72 | 15821583 |
| fetch_incremental | candidate | 315.774 | 312.993–338.369 | 256.208 | 3.17 | 15822093 |
| pull_fast_forward | candidate | 346.899 | 325.659–352.905 | 263.405 | 2.88 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.00 | 1102.510 | 1079.567 | 23145 | 16530 |
| clone_initial | candidate | 144.58 | 1102.542 | 1103.453 | 23202 | 16950 |
| push_noop | candidate | 49.52 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.52 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.61 | 31.172 | 15.822 | 4169 | 245 |
| fetch_incremental | candidate | 49.52 | 42.380 | 15.822 | 6061 | 245 |
| pull_fast_forward | candidate | 49.52 | 42.383 | 16.868 | 6077 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
