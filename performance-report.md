# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-10 10:46 UTC
>
> Commit: [`e7a4e9f5fb66025d059110f63e3330d770d3022e`](https://github.com/dolthub/doltlite/commit/e7a4e9f5fb66025d059110f63e3330d770d3022e)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/48516254437)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.52× | 1.6% | **PASS** |
| Writes | 0.74× | 1.1% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.45× | 1.5% | **PASS** |
| Writes | 0.69× | 2.3% | **PASS** |
| Autocommit writes | 1.55× | 1.9% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.56× | 1.3% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.50× | 1.6% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.54× | 1.4% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.49× | 3.0% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.75× | 0.9% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.74× | 1.2% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.77× | 0.9% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.71× | 3.5% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.47× | 1.3% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.45× | 1.7% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.47× | 1.1% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.40× | 2.0% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.71× | 2.0% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.67× | 2.1% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.71× | 1.9% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.65× | 5.6% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.54× | 1.3% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.49× | 1.7% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.53× | 1.3% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.51× | 2.4% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.54× | 1.3% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.50× | 1.9% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.53× | 1.7% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.63× | 3.8% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 16.18ms | 8.80ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_range_select` | 8.29ms | 5.29ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_sum_range` | 7.60ms | 3.01ms | 0.4× | 1.6% | PASS |
| mem_reads | `oltp_order_range` | 2.01ms | 1.27ms | 0.6× | 1.8% | PASS |
| mem_reads | `oltp_distinct_range` | 2.64ms | 1.81ms | 0.7× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.77ms | 1.87ms | 0.7× | 1.7% | PASS |
| mem_reads | `select_random_points` | 10.50ms | 6.48ms | 0.6× | 1.5% | PASS |
| mem_reads | `select_random_ranges` | 3.16ms | 1.61ms | 0.5× | 2.4% | PASS |
| mem_reads | `covering_index_scan` | 4.90ms | 1.57ms | 0.3× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 21.02ms | 12.36ms | 0.6× | 0.8% | PASS |
| mem_reads | `index_join` | 4.25ms | 3.34ms | 0.8× | 1.2% | PASS |
| mem_reads | `index_join_scan` | 2.38ms | 2.48ms | 1.0× | 1.6% | PASS |
| mem_reads | `types_table_scan` | 770.33ms | 127.19ms | 0.2× | 1.3% | PASS |
| mem_reads | `table_scan` | 866.54ms | 143.02ms | 0.2× | 1.0% | PASS |
| mem_reads | `oltp_read_only` | 70.85ms | 41.86ms | 0.6× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 107.77ms | 73.57ms | 0.7× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 9.77ms | 6.44ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_update_index` | 34.86ms | 30.94ms | 0.9× | 0.8% | PASS |
| mem_writes | `oltp_update_non_index` | 22.96ms | 17.95ms | 0.8× | 1.2% | PASS |
| mem_writes | `oltp_delete_insert` | 31.45ms | 23.31ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_write_only` | 15.35ms | 12.60ms | 0.8× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 16.61ms | 10.88ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_read_write` | 45.56ms | 34.13ms | 0.7× | 0.9% | PASS |
| file_reads | `oltp_point_select` | 36.43ms | 12.69ms | 0.3× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 10.27ms | 5.81ms | 0.6× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 9.50ms | 3.26ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_order_range` | 2.21ms | 1.31ms | 0.6× | 2.1% | PASS |
| file_reads | `oltp_distinct_range` | 2.88ms | 1.86ms | 0.6× | 2.6% | PASS |
| file_reads | `oltp_index_scan` | 4.93ms | 2.24ms | 0.5× | 1.5% | PASS |
| file_reads | `select_random_points` | 12.91ms | 7.16ms | 0.6× | 1.9% | PASS |
| file_reads | `select_random_ranges` | 5.22ms | 1.96ms | 0.4× | 1.7% | PASS |
| file_reads | `covering_index_scan` | 7.02ms | 1.98ms | 0.3× | 0.9% | PASS |
| file_reads | `groupby_scan` | 21.33ms | 12.24ms | 0.6× | 0.9% | PASS |
| file_reads | `index_join` | 5.44ms | 3.57ms | 0.7× | 1.3% | PASS |
| file_reads | `index_join_scan` | 2.64ms | 2.41ms | 0.9× | 1.9% | PASS |
| file_reads | `types_table_scan` | 767.14ms | 127.27ms | 0.2× | 0.9% | PASS |
| file_reads | `table_scan` | 903.29ms | 143.01ms | 0.2× | 2.6% | PASS |
| file_reads | `oltp_read_only` | 97.92ms | 48.20ms | 0.5× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 116.36ms | 84.00ms | 0.7× | 1.0% | PASS |
| file_writes | `oltp_insert` | 13.06ms | 8.92ms | 0.7× | 2.0% | PASS |
| file_writes | `oltp_update_index` | 47.25ms | 38.44ms | 0.8× | 1.2% | PASS |
| file_writes | `oltp_update_non_index` | 33.59ms | 23.89ms | 0.7× | 2.6% | PASS |
| file_writes | `oltp_delete_insert` | 41.35ms | 30.06ms | 0.7× | 2.5% | PASS |
| file_writes | `oltp_write_only` | 25.63ms | 18.15ms | 0.7× | 2.0% | PASS |
| file_writes | `types_delete_insert` | 24.28ms | 15.84ms | 0.7× | 2.9% | PASS |
| file_writes | `oltp_read_write` | 57.74ms | 40.15ms | 0.7× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 22.79ms | 12.62ms | 0.6× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 9.35ms | 5.79ms | 0.6× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 8.46ms | 3.29ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 2.15ms | 1.32ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_distinct_range` | 2.83ms | 1.86ms | 0.7× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 3.71ms | 2.24ms | 0.6× | 1.9% | PASS |
| ac_reads | `select_random_points` | 11.86ms | 7.17ms | 0.6× | 1.6% | PASS |
| ac_reads | `select_random_ranges` | 3.95ms | 1.94ms | 0.5× | 1.9% | PASS |
| ac_reads | `covering_index_scan` | 5.69ms | 1.96ms | 0.3× | 1.0% | PASS |
| ac_reads | `groupby_scan` | 21.01ms | 12.21ms | 0.6× | 0.5% | PASS |
| ac_reads | `index_join` | 4.88ms | 3.61ms | 0.7× | 1.0% | PASS |
| ac_reads | `index_join_scan` | 2.61ms | 2.42ms | 0.9× | 1.5% | PASS |
| ac_reads | `types_table_scan` | 773.06ms | 127.20ms | 0.2× | 1.0% | PASS |
| ac_reads | `table_scan` | 930.76ms | 143.52ms | 0.2× | 4.5% | PASS |
| ac_reads | `oltp_read_only` | 84.53ms | 49.39ms | 0.6× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.56ms | 10.72ms | 1.3× | 1.2% | PASS |
| ac_writes | `oltp_insert_ac` | 9.71ms | 14.52ms | 1.5× | 1.2% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.69ms | 18.25ms | 1.7× | 2.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.60ms | 12.59ms | 1.5× | 1.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.41ms | 15.79ms | 1.7× | 1.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.51ms | 15.41ms | 1.6× | 1.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.40ms | 13.78ms | 1.6× | 1.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 11.86ms | 17.48ms | 1.5× | 1.0% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 25.16ms | 10.96ms | 0.4× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 12.42ms | 6.37ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_sum_range` | 12.59ms | 3.91ms | 0.3× | 1.9% | PASS |
| mem_reads | `oltp_order_range` | 2.46ms | 1.37ms | 0.6× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 3.11ms | 1.93ms | 0.6× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.90ms | 2.17ms | 0.7× | 3.5% | PASS |
| mem_reads | `select_random_points` | 18.07ms | 10.22ms | 0.6× | 1.9% | PASS |
| mem_reads | `select_random_ranges` | 4.85ms | 2.04ms | 0.4× | 2.6% | PASS |
| mem_reads | `covering_index_scan` | 4.92ms | 1.83ms | 0.4× | 1.3% | PASS |
| mem_reads | `groupby_scan` | 23.50ms | 13.02ms | 0.6× | 0.7% | PASS |
| mem_reads | `index_join` | 9.32ms | 3.96ms | 0.4× | 3.2% | PASS |
| mem_reads | `index_join_scan` | 2.67ms | 2.91ms | 1.1× | 4.9% | PASS |
| mem_reads | `types_table_scan` | 773.61ms | 135.10ms | 0.2× | 0.8% | PASS |
| mem_reads | `table_scan` | 863.48ms | 154.51ms | 0.2× | 0.6% | PASS |
| mem_reads | `oltp_read_only` | 91.00ms | 47.42ms | 0.5× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 145.71ms | 96.35ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 11.58ms | 9.84ms | 0.9× | 0.4% | PASS |
| mem_writes | `oltp_update_index` | 47.06ms | 41.58ms | 0.9× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 32.87ms | 23.67ms | 0.7× | 2.0% | PASS |
| mem_writes | `oltp_delete_insert` | 38.99ms | 28.84ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 20.25ms | 16.42ms | 0.8× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 27.72ms | 15.47ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_read_write` | 67.23ms | 44.96ms | 0.7× | 1.6% | PASS |
| file_reads | `oltp_point_select` | 45.73ms | 15.03ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 14.57ms | 7.00ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 15.19ms | 4.43ms | 0.3× | 1.9% | PASS |
| file_reads | `oltp_order_range` | 2.74ms | 1.44ms | 0.5× | 2.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.41ms | 1.99ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 5.11ms | 2.68ms | 0.5× | 1.8% | PASS |
| file_reads | `select_random_points` | 21.52ms | 11.22ms | 0.5× | 1.7% | PASS |
| file_reads | `select_random_ranges` | 7.06ms | 2.54ms | 0.4× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 7.06ms | 2.35ms | 0.3× | 1.2% | PASS |
| file_reads | `groupby_scan` | 23.98ms | 13.47ms | 0.6× | 0.8% | PASS |
| file_reads | `index_join` | 11.31ms | 4.97ms | 0.4× | 1.2% | PASS |
| file_reads | `index_join_scan` | 3.16ms | 3.34ms | 1.1× | 1.9% | PASS |
| file_reads | `types_table_scan` | 825.18ms | 136.77ms | 0.2× | 3.7% | PASS |
| file_reads | `table_scan` | 1.01s | 155.74ms | 0.2× | 11.2% | PASS |
| file_reads | `oltp_read_only` | 133.11ms | 56.14ms | 0.4× | 2.5% | PASS |
| file_writes | `oltp_bulk_insert` | 161.82ms | 113.42ms | 0.7× | 1.1% | PASS |
| file_writes | `oltp_insert` | 15.38ms | 12.60ms | 0.8× | 1.0% | PASS |
| file_writes | `oltp_update_index` | 69.24ms | 55.02ms | 0.8× | 2.8% | PASS |
| file_writes | `oltp_update_non_index` | 53.05ms | 33.51ms | 0.6× | 2.0% | PASS |
| file_writes | `oltp_delete_insert` | 61.02ms | 38.82ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_write_only` | 37.20ms | 24.63ms | 0.7× | 2.5% | PASS |
| file_writes | `types_delete_insert` | 45.02ms | 22.22ms | 0.5× | 2.8% | PASS |
| file_writes | `oltp_read_write` | 84.38ms | 51.66ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_point_select` | 33.39ms | 15.21ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_range_select` | 13.87ms | 7.06ms | 0.5× | 2.0% | PASS |
| ac_reads | `oltp_sum_range` | 14.14ms | 4.40ms | 0.3× | 1.2% | PASS |
| ac_reads | `oltp_order_range` | 2.65ms | 1.45ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_distinct_range` | 3.29ms | 1.99ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 3.84ms | 2.64ms | 0.7× | 1.9% | PASS |
| ac_reads | `select_random_points` | 20.46ms | 11.26ms | 0.6× | 1.7% | PASS |
| ac_reads | `select_random_ranges` | 5.88ms | 2.50ms | 0.4× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 5.71ms | 2.33ms | 0.4× | 0.9% | PASS |
| ac_reads | `groupby_scan` | 23.77ms | 13.34ms | 0.6× | 0.7% | PASS |
| ac_reads | `index_join` | 10.68ms | 4.86ms | 0.5× | 1.6% | PASS |
| ac_reads | `index_join_scan` | 3.07ms | 3.29ms | 1.1× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 817.79ms | 136.88ms | 0.2× | 3.9% | PASS |
| ac_reads | `table_scan` | 1.03s | 155.99ms | 0.2× | 12.4% | PASS |
| ac_reads | `oltp_read_only` | 114.92ms | 57.03ms | 0.5× | 2.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.37ms | 10.95ms | 1.2× | 1.6% | PASS |
| ac_writes | `oltp_insert_ac` | 10.62ms | 14.54ms | 1.4× | 2.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 11.12ms | 20.29ms | 1.8× | 2.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.14ms | 13.49ms | 1.5× | 2.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.35ms | 17.15ms | 1.7× | 1.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.24ms | 17.30ms | 1.7× | 1.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.51ms | 13.97ms | 1.5× | 1.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 14.15ms | 19.76ms | 1.4× | 1.6% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.46ms | 11.11ms | 0.5× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 11.27ms | 6.40ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_sum_range` | 11.32ms | 3.92ms | 0.3× | 1.4% | PASS |
| mem_reads | `oltp_order_range` | 2.39ms | 1.40ms | 0.6× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 3.06ms | 1.96ms | 0.6× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 2.88ms | 2.31ms | 0.8× | 3.0% | PASS |
| mem_reads | `select_random_points` | 17.25ms | 10.42ms | 0.6× | 1.5% | PASS |
| mem_reads | `select_random_ranges` | 4.67ms | 2.26ms | 0.5× | 1.2% | PASS |
| mem_reads | `covering_index_scan` | 4.95ms | 2.01ms | 0.4× | 1.5% | PASS |
| mem_reads | `groupby_scan` | 23.12ms | 13.07ms | 0.6× | 0.5% | PASS |
| mem_reads | `index_join` | 9.49ms | 4.62ms | 0.5× | 2.0% | PASS |
| mem_reads | `index_join_scan` | 2.74ms | 3.35ms | 1.2× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 769.70ms | 135.43ms | 0.2× | 0.4% | PASS |
| mem_reads | `table_scan` | 854.84ms | 154.37ms | 0.2× | 0.8% | PASS |
| mem_reads | `oltp_read_only` | 89.92ms | 48.19ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 145.11ms | 98.67ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 11.85ms | 10.22ms | 0.9× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 47.26ms | 43.87ms | 0.9× | 0.7% | PASS |
| mem_writes | `oltp_update_non_index` | 34.03ms | 24.98ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_delete_insert` | 38.29ms | 30.50ms | 0.8× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 20.34ms | 17.53ms | 0.9× | 0.9% | PASS |
| mem_writes | `types_delete_insert` | 26.95ms | 16.48ms | 0.6× | 0.8% | PASS |
| mem_writes | `oltp_read_write` | 67.94ms | 48.01ms | 0.7× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 46.70ms | 15.28ms | 0.3× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 14.01ms | 7.22ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_sum_range` | 14.04ms | 4.41ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_order_range` | 2.64ms | 1.46ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_distinct_range` | 3.29ms | 2.02ms | 0.6× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 5.10ms | 2.82ms | 0.6× | 1.3% | PASS |
| file_reads | `select_random_points` | 21.37ms | 11.70ms | 0.5× | 1.3% | PASS |
| file_reads | `select_random_ranges` | 6.81ms | 2.67ms | 0.4× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 7.04ms | 2.42ms | 0.3× | 1.4% | PASS |
| file_reads | `groupby_scan` | 23.32ms | 13.07ms | 0.6× | 0.6% | PASS |
| file_reads | `index_join` | 10.70ms | 5.06ms | 0.5× | 1.7% | PASS |
| file_reads | `index_join_scan` | 3.05ms | 3.47ms | 1.1× | 1.1% | PASS |
| file_reads | `types_table_scan` | 774.70ms | 137.12ms | 0.2× | 0.4% | PASS |
| file_reads | `table_scan` | 871.86ms | 155.20ms | 0.2× | 0.7% | PASS |
| file_reads | `oltp_read_only` | 124.38ms | 55.13ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 157.32ms | 112.01ms | 0.7× | 0.8% | PASS |
| file_writes | `oltp_insert` | 15.30ms | 12.75ms | 0.8× | 1.9% | PASS |
| file_writes | `oltp_update_index` | 63.84ms | 53.83ms | 0.8× | 2.3% | PASS |
| file_writes | `oltp_update_non_index` | 48.63ms | 32.43ms | 0.7× | 1.7% | PASS |
| file_writes | `oltp_delete_insert` | 54.83ms | 39.04ms | 0.7× | 1.8% | PASS |
| file_writes | `oltp_write_only` | 34.46ms | 24.29ms | 0.7× | 3.0% | PASS |
| file_writes | `types_delete_insert` | 38.74ms | 21.77ms | 0.6× | 3.0% | PASS |
| file_writes | `oltp_read_write` | 81.41ms | 52.66ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 31.66ms | 14.98ms | 0.5× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 12.40ms | 7.14ms | 0.6× | 1.0% | PASS |
| ac_reads | `oltp_sum_range` | 12.52ms | 4.37ms | 0.3× | 0.9% | PASS |
| ac_reads | `oltp_order_range` | 2.50ms | 1.44ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_distinct_range` | 3.17ms | 2.01ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 3.85ms | 2.77ms | 0.7× | 1.9% | PASS |
| ac_reads | `select_random_points` | 19.45ms | 11.38ms | 0.6× | 1.3% | PASS |
| ac_reads | `select_random_ranges` | 5.62ms | 2.64ms | 0.5× | 1.8% | PASS |
| ac_reads | `covering_index_scan` | 5.77ms | 2.42ms | 0.4× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 23.21ms | 13.09ms | 0.6× | 0.7% | PASS |
| ac_reads | `index_join` | 10.45ms | 5.17ms | 0.5× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 3.03ms | 3.47ms | 1.1× | 1.1% | PASS |
| ac_reads | `types_table_scan` | 777.31ms | 136.97ms | 0.2× | 0.9% | PASS |
| ac_reads | `table_scan` | 874.04ms | 154.28ms | 0.2× | 2.1% | PASS |
| ac_reads | `oltp_read_only` | 107.84ms | 55.81ms | 0.5× | 1.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.29ms | 10.79ms | 1.2× | 1.2% | PASS |
| ac_writes | `oltp_insert_ac` | 11.01ms | 17.02ms | 1.5× | 2.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 11.00ms | 19.98ms | 1.8× | 1.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.02ms | 13.10ms | 1.5× | 1.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.27ms | 17.64ms | 1.7× | 2.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.11ms | 16.77ms | 1.7× | 1.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.32ms | 13.66ms | 1.5× | 2.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.66ms | 19.39ms | 1.4× | 1.1% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 19.71ms | 9.65ms | 0.5× | 3.4% | PASS |
| mem_reads | `oltp_range_select` | 10.85ms | 7.41ms | 0.7× | 4.1% | PASS |
| mem_reads | `oltp_sum_range` | 10.38ms | 3.00ms | 0.3× | 4.5% | PASS |
| mem_reads | `oltp_order_range` | 2.29ms | 1.34ms | 0.6× | 2.3% | PASS |
| mem_reads | `oltp_distinct_range` | 2.76ms | 1.70ms | 0.6× | 2.3% | PASS |
| mem_reads | `oltp_index_scan` | 2.55ms | 1.57ms | 0.6× | 2.7% | PASS |
| mem_reads | `select_random_points` | 15.77ms | 7.53ms | 0.5× | 4.7% | PASS |
| mem_reads | `select_random_ranges` | 4.22ms | 1.75ms | 0.4× | 3.1% | PASS |
| mem_reads | `covering_index_scan` | 4.02ms | 1.35ms | 0.3× | 3.4% | PASS |
| mem_reads | `groupby_scan` | 21.02ms | 12.22ms | 0.6× | 2.1% | PASS |
| mem_reads | `index_join` | 4.83ms | 2.89ms | 0.6× | 3.0% | PASS |
| mem_reads | `index_join_scan` | 2.82ms | 2.41ms | 0.9× | 5.1% | PASS |
| mem_reads | `types_table_scan` | 698.19ms | 95.17ms | 0.1× | 1.6% | PASS |
| mem_reads | `table_scan` | 798.77ms | 107.24ms | 0.1× | 2.8% | PASS |
| mem_reads | `oltp_read_only` | 95.69ms | 47.94ms | 0.5× | 2.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 146.89ms | 90.56ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 11.93ms | 8.99ms | 0.8× | 1.5% | PASS |
| mem_writes | `oltp_update_index` | 48.31ms | 38.84ms | 0.8× | 3.1% | PASS |
| mem_writes | `oltp_update_non_index` | 34.59ms | 22.28ms | 0.6× | 4.3% | PASS |
| mem_writes | `oltp_delete_insert` | 32.85ms | 25.98ms | 0.8× | 3.8% | PASS |
| mem_writes | `oltp_write_only` | 18.28ms | 14.88ms | 0.8× | 3.9% | PASS |
| mem_writes | `types_delete_insert` | 22.14ms | 14.07ms | 0.6× | 2.9% | PASS |
| mem_writes | `oltp_read_write` | 57.66ms | 38.01ms | 0.7× | 4.6% | PASS |
| file_reads | `oltp_point_select` | 73.22ms | 22.72ms | 0.3× | 1.6% | PASS |
| file_reads | `oltp_range_select` | 18.28ms | 8.95ms | 0.5× | 3.2% | PASS |
| file_reads | `oltp_sum_range` | 17.25ms | 4.72ms | 0.3× | 1.9% | PASS |
| file_reads | `oltp_order_range` | 2.96ms | 1.51ms | 0.5× | 2.2% | PASS |
| file_reads | `oltp_distinct_range` | 3.53ms | 1.90ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 8.71ms | 3.36ms | 0.4× | 2.8% | PASS |
| file_reads | `select_random_points` | 25.01ms | 10.30ms | 0.4× | 2.4% | PASS |
| file_reads | `select_random_ranges` | 10.38ms | 3.25ms | 0.3× | 1.7% | PASS |
| file_reads | `covering_index_scan` | 10.16ms | 3.08ms | 0.3× | 2.0% | PASS |
| file_reads | `groupby_scan` | 22.41ms | 12.68ms | 0.6× | 1.2% | PASS |
| file_reads | `index_join` | 8.54ms | 4.44ms | 0.5× | 3.6% | PASS |
| file_reads | `index_join_scan` | 3.71ms | 2.85ms | 0.8× | 4.0% | PASS |
| file_reads | `types_table_scan` | 755.34ms | 97.55ms | 0.1× | 1.8% | PASS |
| file_reads | `table_scan` | 939.76ms | 112.92ms | 0.1× | 2.9% | PASS |
| file_reads | `oltp_read_only` | 168.11ms | 63.93ms | 0.4× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 199.30ms | 138.61ms | 0.7× | 2.4% | PASS |
| file_writes | `oltp_insert` | 20.73ms | 17.68ms | 0.9× | 9.1% | PASS |
| file_writes | `oltp_update_index` | 145.78ms | 89.58ms | 0.6× | 3.3% | PASS |
| file_writes | `oltp_update_non_index` | 121.94ms | 65.94ms | 0.5× | 7.0% | PASS |
| file_writes | `oltp_delete_insert` | 112.57ms | 68.73ms | 0.6× | 2.5% | PASS |
| file_writes | `oltp_write_only` | 89.03ms | 58.19ms | 0.7× | 6.3% | PASS |
| file_writes | `types_delete_insert` | 78.86ms | 45.45ms | 0.6× | 9.4% | PASS |
| file_writes | `oltp_read_write` | 131.00ms | 80.26ms | 0.6× | 4.9% | PASS |
| ac_reads | `oltp_point_select` | 38.79ms | 22.37ms | 0.6× | 2.3% | PASS |
| ac_reads | `oltp_range_select` | 14.33ms | 8.74ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 13.18ms | 4.45ms | 0.3× | 2.4% | PASS |
| ac_reads | `oltp_order_range` | 2.69ms | 1.53ms | 0.6× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.15ms | 1.87ms | 0.6× | 2.8% | PASS |
| ac_reads | `oltp_index_scan` | 4.94ms | 3.17ms | 0.6× | 3.9% | PASS |
| ac_reads | `select_random_points` | 20.07ms | 9.93ms | 0.5× | 3.7% | PASS |
| ac_reads | `select_random_ranges` | 6.76ms | 3.18ms | 0.5× | 1.6% | PASS |
| ac_reads | `covering_index_scan` | 6.64ms | 3.06ms | 0.5× | 2.3% | PASS |
| ac_reads | `groupby_scan` | 21.87ms | 12.40ms | 0.6× | 1.7% | PASS |
| ac_reads | `index_join` | 6.92ms | 4.44ms | 0.6× | 4.2% | PASS |
| ac_reads | `index_join_scan` | 3.30ms | 2.71ms | 0.8× | 3.6% | PASS |
| ac_reads | `types_table_scan` | 739.64ms | 98.45ms | 0.1× | 2.1% | PASS |
| ac_reads | `table_scan` | 847.15ms | 112.83ms | 0.1× | 3.5% | PASS |
| ac_reads | `oltp_read_only` | 109.94ms | 61.70ms | 0.6× | 3.3% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.20ms | 29.31ms | 1.4× | 4.0% | PASS |
| ac_writes | `oltp_insert_ac` | 23.54ms | 37.70ms | 1.6× | 3.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 24.82ms | 50.15ms | 2.0× | 3.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 19.63ms | 30.62ms | 1.6× | 2.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.76ms | 40.86ms | 1.8× | 4.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 22.82ms | 39.62ms | 1.7× | 3.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 24.35ms | 32.24ms | 1.3× | 10.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 27.05ms | 42.49ms | 1.6× | 4.4% | PASS |

</details>

</details>

## Version-control latency

Wall time: 3m 7s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 27.79ms | 38.00ms | 73.1% | 1.5% | PASS |
| `status_dirty_many_tables` | 27.00ms | 42.00ms | 64.3% | 1.4% | PASS |
| `diff_regular_working_one_table` | 26.16ms | 33.00ms | 79.3% | 1.4% | PASS |
| `diff_regular_working_many_tables` | 26.71ms | 50.00ms | 53.4% | 1.5% | PASS |
| `diff_stat_working_many_tables` | 26.57ms | 48.00ms | 55.4% | 1.6% | PASS |
| `diff_schema_working_many_tables` | 28.14ms | 48.00ms | 58.6% | 1.8% | PASS |
| `branch_list_many_branches` | 18.96ms | 25.00ms | 75.8% | 1.2% | PASS |
| `branch_create_delete` | 22.01ms | 27.00ms | 81.5% | 1.3% | PASS |
| `at_literal_deep_history` | 23.07ms | 28.00ms | 82.4% | 1.4% | PASS |
| `diff_literal_deep_history` | 23.14ms | 28.00ms | 82.7% | 1.5% | PASS |
| `history_literal_deep_history` | 23.76ms | 30.00ms | 79.2% | 1.1% | PASS |
| `checkout_branch_clean` | 25.39ms | 43.00ms | 59.0% | 1.1% | PASS |
| `merge_data_no_conflicts` | 22.07ms | 33.00ms | 66.9% | 1.1% | PASS |
| `merge_data_secondary_index` | 208.65ms | 944.00ms | 22.1% | 0.4% | PASS |
| `merge_schema_no_conflicts` | 19.22ms | 24.00ms | 80.1% | 1.8% | PASS |
| `merge_data_conflicts` | 24.91ms | 33.00ms | 75.5% | 1.0% | PASS |
| `merge_data_conflicts_with_resolve` | 27.59ms | 34.00ms | 81.1% | 1.3% | PASS |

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

candidate: e7a4e9f.

Fixture file bytes: base 107,967,242; delta 115,877,973.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 53.845 | 53.592–54.965 | 35.746 | 1857.18 | 107967242 |
| push_initial | candidate | 202.755 | 198.607–205.510 | 184.114 | 493.21 | 107956976 |
| clone_initial | candidate | 206.217 | 205.030–208.489 | 184.571 | 484.93 | 108474990 |
| push_noop | candidate | 0.506 | 0.478–0.752 | 0.235 | — | 0 |
| fetch_noop | candidate | 0.108 | 0.103–0.159 | 0.110 | — | 0 |
| push_incremental | candidate | 37.369 | 37.251–38.899 | 34.948 | 26.76 | 7909775 |
| fetch_incremental | candidate | 47.293 | 46.626–49.428 | 44.758 | 21.14 | 7910084 |
| pull_fast_forward | candidate | 48.992 | 48.573–50.336 | 46.369 | 20.41 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.68 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.70 | 110.095 | 109.522 | 2303 | 1685 |
| push_noop | candidate | 46.25 | 0.073 | 0.000 | 18 | 1 |
| fetch_noop | candidate | 46.25 | 0.068 | 0.000 | 13 | 0 |
| push_incremental | candidate | 46.25 | 9.969 | 7.910 | 682 | 124 |
| fetch_incremental | candidate | 46.25 | 18.980 | 7.910 | 819 | 123 |
| pull_fast_forward | candidate | 46.25 | 18.983 | 8.959 | 835 | 140 |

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

candidate: e7a4e9f.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 4107.746 | 3542.851–4112.003 | 517.123 | 243.44 | 1079662637 |
| push_initial | candidate | 3982.415 | 3925.129–4031.132 | 1305.596 | 251.10 | 1079566479 |
| clone_initial | candidate | 3986.669 | 3949.647–4085.012 | 1423.074 | 250.84 | 1102407281 |
| push_noop | candidate | 0.440 | 0.382–0.451 | 0.204 | — | 0 |
| fetch_noop | candidate | 0.092 | 0.080–0.092 | 0.092 | — | 0 |
| push_incremental | candidate | 126.889 | 126.064–127.933 | 123.768 | 7.88 | 15821583 |
| fetch_incremental | candidate | 244.804 | 239.789–245.376 | 241.243 | 4.08 | 15822093 |
| pull_fast_forward | candidate | 243.784 | 241.957–244.346 | 240.315 | 4.10 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 143.89 | 1102.504 | 1079.567 | 23143 | 16530 |
| clone_initial | candidate | 143.57 | 1102.597 | 1103.455 | 23205 | 16950 |
| push_noop | candidate | 48.97 | 0.078 | 0.000 | 19 | 1 |
| fetch_noop | candidate | 48.97 | 0.069 | 0.000 | 13 | 0 |
| push_incremental | candidate | 54.50 | 31.092 | 15.822 | 4137 | 245 |
| fetch_incremental | candidate | 48.97 | 42.300 | 15.822 | 6029 | 245 |
| pull_fast_forward | candidate | 48.97 | 42.303 | 16.871 | 6045 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
