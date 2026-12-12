# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-12 18:50 UTC
>
> Commit: [`0fdf335c3d990d3bd494defeaf6823a1d53c5472`](https://github.com/dolthub/doltlite/commit/0fdf335c3d990d3bd494defeaf6823a1d53c5472)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/49004668258)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.45× | 1.7% | **PASS** |
| Writes | 0.65× | 1.2% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.40× | 1.4% | **PASS** |
| Writes | 0.62× | 1.9% | **PASS** |
| Autocommit writes | 1.60× | 4.0% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.43× | 2.5% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.46× | 1.1% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.49× | 1.7% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.43× | 2.1% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.63× | 1.7% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.67× | 0.9% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.66× | 1.2% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.62× | 1.6% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.35× | 1.1% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.41× | 1.9% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.44× | 1.0% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.40× | 2.0% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.57× | 10.6% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.61× | 1.5% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.64× | 1.5% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.65× | 2.2% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.46× | 1.4% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.46× | 1.2% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.47× | 1.4% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.44× | 3.1% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.75× | 40.0% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.50× | 2.0% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.54× | 4.3% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.63× | 3.7% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.69ms | 7.69ms | 0.4× | 3.0% | PASS |
| mem_reads | `oltp_range_select` | 9.91ms | 5.60ms | 0.6× | 2.3% | PASS |
| mem_reads | `oltp_sum_range` | 8.94ms | 2.82ms | 0.3× | 3.0% | PASS |
| mem_reads | `oltp_order_range` | 2.26ms | 1.16ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.07ms | 1.72ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.34ms | 1.75ms | 0.5× | 2.5% | PASS |
| mem_reads | `select_random_points` | 12.33ms | 5.96ms | 0.5× | 2.8% | PASS |
| mem_reads | `select_random_ranges` | 3.95ms | 1.60ms | 0.4× | 1.1% | PASS |
| mem_reads | `covering_index_scan` | 6.10ms | 1.43ms | 0.2× | 4.2% | PASS |
| mem_reads | `groupby_scan` | 26.29ms | 12.73ms | 0.5× | 0.5% | PASS |
| mem_reads | `index_join` | 4.67ms | 2.68ms | 0.6× | 2.5% | PASS |
| mem_reads | `index_join_scan` | 2.90ms | 2.19ms | 0.8× | 3.1% | PASS |
| mem_reads | `types_table_scan` | 847.96ms | 121.64ms | 0.1× | 0.7% | PASS |
| mem_reads | `table_scan` | 963.36ms | 136.94ms | 0.1× | 0.9% | PASS |
| mem_reads | `oltp_read_only` | 87.91ms | 40.55ms | 0.5× | 2.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 140.59ms | 66.13ms | 0.5× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 12.42ms | 7.55ms | 0.6× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 44.64ms | 33.09ms | 0.7× | 1.8% | PASS |
| mem_writes | `oltp_update_non_index` | 31.81ms | 20.87ms | 0.7× | 2.3% | PASS |
| mem_writes | `oltp_delete_insert` | 40.35ms | 25.97ms | 0.6× | 1.7% | PASS |
| mem_writes | `oltp_write_only` | 20.17ms | 15.00ms | 0.7× | 2.8% | PASS |
| mem_writes | `types_delete_insert` | 21.83ms | 12.87ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_read_write` | 58.72ms | 36.84ms | 0.6× | 2.4% | PASS |
| file_reads | `oltp_point_select` | 83.45ms | 21.65ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 16.52ms | 6.80ms | 0.4× | 1.3% | PASS |
| file_reads | `oltp_sum_range` | 15.50ms | 4.15ms | 0.3× | 1.2% | PASS |
| file_reads | `oltp_order_range` | 2.99ms | 1.30ms | 0.4× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 3.80ms | 1.87ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 10.05ms | 3.19ms | 0.3× | 1.0% | PASS |
| file_reads | `select_random_points` | 19.48ms | 7.41ms | 0.4× | 1.9% | PASS |
| file_reads | `select_random_ranges` | 10.34ms | 2.96ms | 0.3× | 0.7% | PASS |
| file_reads | `covering_index_scan` | 13.08ms | 3.05ms | 0.2× | 1.1% | PASS |
| file_reads | `groupby_scan` | 27.25ms | 12.88ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 8.61ms | 3.64ms | 0.4× | 2.0% | PASS |
| file_reads | `index_join_scan` | 3.65ms | 2.24ms | 0.6× | 2.5% | PASS |
| file_reads | `types_table_scan` | 909.90ms | 122.87ms | 0.1× | 2.1% | PASS |
| file_reads | `table_scan` | 1.08s | 138.57ms | 0.1× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 178.37ms | 61.78ms | 0.3× | 1.5% | PASS |
| file_writes | `oltp_bulk_insert` | 231.62ms | 132.82ms | 0.6× | 18.9% | PASS |
| file_writes | `oltp_insert` | 30.34ms | 18.22ms | 0.6× | 18.2% | PASS |
| file_writes | `oltp_update_index` | 141.15ms | 83.79ms | 0.6× | 5.9% | PASS |
| file_writes | `oltp_update_non_index` | 117.32ms | 59.98ms | 0.5× | 11.0% | PASS |
| file_writes | `oltp_delete_insert` | 125.07ms | 69.34ms | 0.6× | 6.1% | PASS |
| file_writes | `oltp_write_only` | 102.74ms | 52.04ms | 0.5× | 21.2% | PASS |
| file_writes | `types_delete_insert` | 74.66ms | 42.69ms | 0.6× | 10.3% | PASS |
| file_writes | `oltp_read_write` | 134.59ms | 76.27ms | 0.6× | 6.5% | PASS |
| ac_reads | `oltp_point_select` | 41.07ms | 21.13ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 11.48ms | 6.67ms | 0.6× | 2.8% | PASS |
| ac_reads | `oltp_sum_range` | 10.87ms | 4.09ms | 0.4× | 2.3% | PASS |
| ac_reads | `oltp_order_range` | 2.58ms | 1.30ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_distinct_range` | 3.35ms | 1.86ms | 0.6× | 0.8% | PASS |
| ac_reads | `oltp_index_scan` | 5.83ms | 3.17ms | 0.5× | 1.0% | PASS |
| ac_reads | `select_random_points` | 14.86ms | 7.46ms | 0.5× | 3.4% | PASS |
| ac_reads | `select_random_ranges` | 6.14ms | 2.94ms | 0.5× | 0.6% | PASS |
| ac_reads | `covering_index_scan` | 8.65ms | 3.03ms | 0.4× | 1.0% | PASS |
| ac_reads | `groupby_scan` | 26.51ms | 12.79ms | 0.5× | 0.6% | PASS |
| ac_reads | `index_join` | 6.34ms | 3.60ms | 0.6× | 2.5% | PASS |
| ac_reads | `index_join_scan` | 3.12ms | 2.22ms | 0.7× | 3.1% | PASS |
| ac_reads | `types_table_scan` | 869.60ms | 124.45ms | 0.1× | 2.1% | PASS |
| ac_reads | `table_scan` | 1.09s | 145.86ms | 0.1× | 2.4% | PASS |
| ac_reads | `oltp_read_only` | 123.69ms | 63.86ms | 0.5× | 1.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 18.93ms | 24.74ms | 1.3× | 50.0% | PASS |
| ac_writes | `oltp_insert_ac` | 22.30ms | 43.53ms | 2.0× | 33.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 33.67ms | 57.05ms | 1.7× | 27.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 24.20ms | 39.22ms | 1.6× | 35.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.63ms | 52.43ms | 2.1× | 35.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 33.16ms | 45.85ms | 1.4× | 44.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 32.74ms | 45.27ms | 1.4× | 61.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 36.35ms | 63.62ms | 1.8× | 47.5% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 26.00ms | 8.97ms | 0.3× | 1.0% | PASS |
| mem_reads | `oltp_range_select` | 12.82ms | 6.50ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_sum_range` | 13.04ms | 3.66ms | 0.3× | 1.0% | PASS |
| mem_reads | `oltp_order_range` | 2.50ms | 1.25ms | 0.5× | 1.8% | PASS |
| mem_reads | `oltp_distinct_range` | 3.13ms | 1.73ms | 0.6× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 2.91ms | 2.06ms | 0.7× | 1.1% | PASS |
| mem_reads | `select_random_points` | 18.87ms | 9.93ms | 0.5× | 1.3% | PASS |
| mem_reads | `select_random_ranges` | 4.92ms | 1.83ms | 0.4× | 1.1% | PASS |
| mem_reads | `covering_index_scan` | 4.91ms | 1.55ms | 0.3× | 1.5% | PASS |
| mem_reads | `groupby_scan` | 23.68ms | 12.29ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 9.55ms | 3.73ms | 0.4× | 3.3% | PASS |
| mem_reads | `index_join_scan` | 2.74ms | 2.99ms | 1.1× | 2.1% | PASS |
| mem_reads | `types_table_scan` | 782.22ms | 137.40ms | 0.2× | 1.0% | PASS |
| mem_reads | `table_scan` | 906.37ms | 156.06ms | 0.2× | 2.7% | PASS |
| mem_reads | `oltp_read_only` | 95.99ms | 44.30ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 147.66ms | 76.55ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 11.59ms | 8.91ms | 0.8× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 47.05ms | 36.87ms | 0.8× | 0.7% | PASS |
| mem_writes | `oltp_update_non_index` | 34.13ms | 21.59ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_delete_insert` | 39.25ms | 26.25ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_write_only` | 20.12ms | 15.27ms | 0.8× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 27.23ms | 15.47ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 64.52ms | 41.68ms | 0.6× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 45.32ms | 12.22ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 13.77ms | 6.69ms | 0.5× | 2.2% | PASS |
| file_reads | `oltp_sum_range` | 13.53ms | 3.73ms | 0.3× | 2.3% | PASS |
| file_reads | `oltp_order_range` | 2.63ms | 1.23ms | 0.5× | 2.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.34ms | 1.76ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_index_scan` | 4.95ms | 2.29ms | 0.5× | 2.9% | PASS |
| file_reads | `select_random_points` | 20.46ms | 10.22ms | 0.5× | 1.9% | PASS |
| file_reads | `select_random_ranges` | 6.90ms | 2.12ms | 0.3× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 7.08ms | 1.89ms | 0.3× | 2.0% | PASS |
| file_reads | `groupby_scan` | 23.62ms | 12.30ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 10.56ms | 4.00ms | 0.4× | 2.8% | PASS |
| file_reads | `index_join_scan` | 2.91ms | 2.99ms | 1.0× | 2.4% | PASS |
| file_reads | `types_table_scan` | 790.13ms | 137.78ms | 0.2× | 0.6% | PASS |
| file_reads | `table_scan` | 913.90ms | 155.43ms | 0.2× | 1.5% | PASS |
| file_reads | `oltp_read_only` | 125.36ms | 49.53ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 161.46ms | 90.80ms | 0.6× | 1.0% | PASS |
| file_writes | `oltp_insert` | 15.22ms | 11.30ms | 0.7× | 1.0% | PASS |
| file_writes | `oltp_update_index` | 65.97ms | 47.05ms | 0.7× | 2.1% | PASS |
| file_writes | `oltp_update_non_index` | 50.01ms | 28.81ms | 0.6× | 1.3% | PASS |
| file_writes | `oltp_delete_insert` | 57.43ms | 33.50ms | 0.6× | 1.3% | PASS |
| file_writes | `oltp_write_only` | 34.95ms | 21.94ms | 0.6× | 1.8% | PASS |
| file_writes | `types_delete_insert` | 43.56ms | 21.43ms | 0.5× | 2.8% | PASS |
| file_writes | `oltp_read_write` | 83.44ms | 50.20ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_point_select` | 32.48ms | 12.34ms | 0.4× | 1.0% | PASS |
| ac_reads | `oltp_range_select` | 13.30ms | 6.81ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 13.46ms | 3.91ms | 0.3× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 2.59ms | 1.28ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_distinct_range` | 3.27ms | 1.77ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 3.78ms | 2.39ms | 0.6× | 1.8% | PASS |
| ac_reads | `select_random_points` | 20.40ms | 10.40ms | 0.5× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 5.82ms | 2.13ms | 0.4× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 5.70ms | 1.94ms | 0.3× | 0.9% | PASS |
| ac_reads | `groupby_scan` | 23.62ms | 12.39ms | 0.5× | 0.5% | PASS |
| ac_reads | `index_join` | 10.39ms | 4.27ms | 0.4× | 1.2% | PASS |
| ac_reads | `index_join_scan` | 2.93ms | 3.06ms | 1.0× | 2.0% | PASS |
| ac_reads | `types_table_scan` | 790.51ms | 137.16ms | 0.2× | 1.8% | PASS |
| ac_reads | `table_scan` | 939.33ms | 155.69ms | 0.2× | 4.3% | PASS |
| ac_reads | `oltp_read_only` | 108.20ms | 50.21ms | 0.5× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.32ms | 10.77ms | 1.2× | 0.9% | PASS |
| ac_writes | `oltp_insert_ac` | 10.50ms | 13.93ms | 1.3× | 1.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.82ms | 19.62ms | 1.8× | 2.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.14ms | 13.48ms | 1.5× | 4.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.37ms | 17.78ms | 1.7× | 2.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.45ms | 17.22ms | 1.6× | 2.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.41ms | 13.76ms | 1.5× | 1.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.84ms | 19.21ms | 1.4× | 1.9% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 25.06ms | 8.92ms | 0.4× | 1.6% | PASS |
| mem_reads | `oltp_range_select` | 11.63ms | 6.31ms | 0.5× | 1.7% | PASS |
| mem_reads | `oltp_sum_range` | 11.54ms | 3.60ms | 0.3× | 1.7% | PASS |
| mem_reads | `oltp_order_range` | 2.41ms | 1.27ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 3.05ms | 1.74ms | 0.6× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 2.90ms | 2.18ms | 0.8× | 2.0% | PASS |
| mem_reads | `select_random_points` | 17.20ms | 9.49ms | 0.6× | 1.9% | PASS |
| mem_reads | `select_random_ranges` | 4.66ms | 1.80ms | 0.4× | 2.3% | PASS |
| mem_reads | `covering_index_scan` | 4.93ms | 1.63ms | 0.3× | 2.3% | PASS |
| mem_reads | `groupby_scan` | 23.09ms | 12.11ms | 0.5× | 0.9% | PASS |
| mem_reads | `index_join` | 9.47ms | 4.15ms | 0.4× | 3.0% | PASS |
| mem_reads | `index_join_scan` | 2.75ms | 3.32ms | 1.2× | 2.2% | PASS |
| mem_reads | `types_table_scan` | 769.03ms | 135.14ms | 0.2× | 0.3% | PASS |
| mem_reads | `table_scan` | 850.32ms | 152.06ms | 0.2× | 1.0% | PASS |
| mem_reads | `oltp_read_only` | 89.20ms | 42.07ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 144.07ms | 73.41ms | 0.5× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 11.76ms | 8.79ms | 0.7× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 44.85ms | 34.44ms | 0.8× | 1.5% | PASS |
| mem_writes | `oltp_update_non_index` | 31.82ms | 19.37ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 36.10ms | 24.14ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 19.52ms | 14.70ms | 0.8× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 25.81ms | 15.14ms | 0.6× | 0.8% | PASS |
| mem_writes | `oltp_read_write` | 63.85ms | 42.51ms | 0.7× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 45.29ms | 12.20ms | 0.3× | 0.6% | PASS |
| file_reads | `oltp_range_select` | 13.26ms | 6.71ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 13.26ms | 3.89ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 2.63ms | 1.32ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_distinct_range` | 3.27ms | 1.80ms | 0.6× | 1.6% | PASS |
| file_reads | `oltp_index_scan` | 5.05ms | 2.52ms | 0.5× | 1.0% | PASS |
| file_reads | `select_random_points` | 20.52ms | 10.48ms | 0.5× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 6.84ms | 2.25ms | 0.3× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 7.08ms | 2.10ms | 0.3× | 1.2% | PASS |
| file_reads | `groupby_scan` | 23.49ms | 12.35ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 10.72ms | 4.65ms | 0.4× | 1.9% | PASS |
| file_reads | `index_join_scan` | 3.06ms | 3.38ms | 1.1× | 0.9% | PASS |
| file_reads | `types_table_scan` | 775.55ms | 137.20ms | 0.2× | 0.4% | PASS |
| file_reads | `table_scan` | 879.35ms | 154.44ms | 0.2× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 126.07ms | 49.69ms | 0.4× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 158.37ms | 89.36ms | 0.6× | 1.5% | PASS |
| file_writes | `oltp_insert` | 15.42ms | 11.54ms | 0.7× | 1.5% | PASS |
| file_writes | `oltp_update_index` | 63.34ms | 46.81ms | 0.7× | 1.7% | PASS |
| file_writes | `oltp_update_non_index` | 47.60ms | 28.40ms | 0.6× | 1.6% | PASS |
| file_writes | `oltp_delete_insert` | 53.74ms | 33.78ms | 0.6× | 1.1% | PASS |
| file_writes | `oltp_write_only` | 33.52ms | 21.99ms | 0.7× | 1.3% | PASS |
| file_writes | `types_delete_insert` | 38.62ms | 21.30ms | 0.6× | 1.9% | PASS |
| file_writes | `oltp_read_write` | 78.72ms | 48.26ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_point_select` | 31.58ms | 12.22ms | 0.4× | 0.6% | PASS |
| ac_reads | `oltp_range_select` | 12.13ms | 6.70ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 12.07ms | 3.85ms | 0.3× | 1.5% | PASS |
| ac_reads | `oltp_order_range` | 2.46ms | 1.27ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 3.11ms | 1.75ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_index_scan` | 3.54ms | 2.21ms | 0.6× | 3.4% | PASS |
| ac_reads | `select_random_points` | 18.13ms | 9.89ms | 0.5× | 1.8% | PASS |
| ac_reads | `select_random_ranges` | 5.46ms | 2.11ms | 0.4× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 5.67ms | 1.92ms | 0.3× | 2.2% | PASS |
| ac_reads | `groupby_scan` | 23.03ms | 12.14ms | 0.5× | 1.1% | PASS |
| ac_reads | `index_join` | 9.72ms | 3.89ms | 0.4× | 2.7% | PASS |
| ac_reads | `index_join_scan` | 2.96ms | 3.28ms | 1.1× | 1.4% | PASS |
| ac_reads | `types_table_scan` | 769.25ms | 135.78ms | 0.2× | 0.4% | PASS |
| ac_reads | `table_scan` | 868.50ms | 153.26ms | 0.2× | 0.7% | PASS |
| ac_reads | `oltp_read_only` | 106.90ms | 49.94ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.44ms | 10.72ms | 1.1× | 1.2% | PASS |
| ac_writes | `oltp_insert_ac` | 11.09ms | 17.33ms | 1.6× | 4.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 11.59ms | 21.73ms | 1.9× | 4.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.42ms | 13.82ms | 1.5× | 2.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.89ms | 18.71ms | 1.7× | 2.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.61ms | 18.93ms | 1.8× | 5.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 10.71ms | 15.93ms | 1.5× | 5.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 15.08ms | 21.71ms | 1.4× | 4.1% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.28ms | 7.62ms | 0.3× | 2.6% | PASS |
| mem_reads | `oltp_range_select` | 15.19ms | 9.51ms | 0.6× | 2.5% | PASS |
| mem_reads | `oltp_sum_range` | 14.50ms | 2.85ms | 0.2× | 2.1% | PASS |
| mem_reads | `oltp_order_range` | 2.94ms | 1.60ms | 0.5× | 2.9% | PASS |
| mem_reads | `oltp_distinct_range` | 3.79ms | 2.19ms | 0.6× | 3.2% | PASS |
| mem_reads | `oltp_index_scan` | 3.57ms | 1.82ms | 0.5× | 3.3% | PASS |
| mem_reads | `select_random_points` | 22.71ms | 8.98ms | 0.4× | 2.5% | PASS |
| mem_reads | `select_random_ranges` | 5.66ms | 1.69ms | 0.3× | 1.7% | PASS |
| mem_reads | `covering_index_scan` | 5.66ms | 1.41ms | 0.2× | 2.1% | PASS |
| mem_reads | `groupby_scan` | 29.73ms | 16.23ms | 0.5× | 1.3% | PASS |
| mem_reads | `index_join` | 6.27ms | 3.42ms | 0.5× | 2.3% | PASS |
| mem_reads | `index_join_scan` | 3.09ms | 2.72ms | 0.9× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 846.88ms | 142.56ms | 0.2× | 0.9% | PASS |
| mem_reads | `table_scan` | 962.88ms | 157.93ms | 0.2× | 0.4% | PASS |
| mem_reads | `oltp_read_only` | 111.52ms | 56.99ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 170.94ms | 77.66ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 14.06ms | 8.34ms | 0.6× | 2.1% | PASS |
| mem_writes | `oltp_update_index` | 49.80ms | 33.58ms | 0.7× | 1.6% | PASS |
| mem_writes | `oltp_update_non_index` | 36.57ms | 20.02ms | 0.5× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 36.73ms | 24.09ms | 0.7× | 1.5% | PASS |
| mem_writes | `oltp_write_only` | 20.11ms | 13.86ms | 0.7× | 1.9% | PASS |
| mem_writes | `types_delete_insert` | 23.50ms | 16.21ms | 0.7× | 2.2% | PASS |
| mem_writes | `oltp_read_write` | 73.06ms | 47.10ms | 0.6× | 1.7% | PASS |
| file_reads | `oltp_point_select` | 48.13ms | 12.70ms | 0.3× | 1.7% | PASS |
| file_reads | `oltp_range_select` | 17.93ms | 10.21ms | 0.6× | 2.0% | PASS |
| file_reads | `oltp_sum_range` | 17.34ms | 3.53ms | 0.2× | 1.9% | PASS |
| file_reads | `oltp_order_range` | 3.35ms | 1.74ms | 0.5× | 2.2% | PASS |
| file_reads | `oltp_distinct_range` | 4.14ms | 2.29ms | 0.6× | 2.2% | PASS |
| file_reads | `oltp_index_scan` | 6.15ms | 2.44ms | 0.4× | 1.7% | PASS |
| file_reads | `select_random_points` | 25.57ms | 9.62ms | 0.4× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 8.33ms | 2.22ms | 0.3× | 2.4% | PASS |
| file_reads | `covering_index_scan` | 8.22ms | 1.95ms | 0.2× | 2.2% | PASS |
| file_reads | `groupby_scan` | 30.63ms | 16.50ms | 0.5× | 1.8% | PASS |
| file_reads | `index_join` | 7.71ms | 3.96ms | 0.5× | 2.4% | PASS |
| file_reads | `index_join_scan` | 3.39ms | 2.71ms | 0.8× | 2.2% | PASS |
| file_reads | `types_table_scan` | 852.82ms | 143.93ms | 0.2× | 0.9% | PASS |
| file_reads | `table_scan` | 995.21ms | 162.54ms | 0.2× | 1.3% | PASS |
| file_reads | `oltp_read_only` | 151.17ms | 65.97ms | 0.4× | 2.5% | PASS |
| file_writes | `oltp_bulk_insert` | 229.40ms | 137.92ms | 0.6× | 2.5% | PASS |
| file_writes | `oltp_insert` | 28.87ms | 25.50ms | 0.9× | 4.1% | PASS |
| file_writes | `oltp_update_index` | 157.49ms | 100.45ms | 0.6× | 1.7% | PASS |
| file_writes | `oltp_update_non_index` | 130.58ms | 70.49ms | 0.5× | 1.9% | PASS |
| file_writes | `oltp_delete_insert` | 129.78ms | 81.45ms | 0.6× | 1.7% | PASS |
| file_writes | `oltp_write_only` | 93.41ms | 60.89ms | 0.7× | 2.7% | PASS |
| file_writes | `types_delete_insert` | 84.63ms | 51.17ms | 0.6× | 1.7% | PASS |
| file_writes | `oltp_read_write` | 146.43ms | 93.61ms | 0.6× | 2.5% | PASS |
| ac_reads | `oltp_point_select` | 33.06ms | 12.85ms | 0.4× | 3.4% | PASS |
| ac_reads | `oltp_range_select` | 16.77ms | 10.24ms | 0.6× | 2.8% | PASS |
| ac_reads | `oltp_sum_range` | 15.58ms | 3.50ms | 0.2× | 2.2% | PASS |
| ac_reads | `oltp_order_range` | 3.21ms | 1.72ms | 0.5× | 3.5% | PASS |
| ac_reads | `oltp_distinct_range` | 4.06ms | 2.35ms | 0.6× | 4.6% | PASS |
| ac_reads | `oltp_index_scan` | 4.96ms | 2.53ms | 0.5× | 4.5% | PASS |
| ac_reads | `select_random_points` | 25.65ms | 10.19ms | 0.4× | 3.0% | PASS |
| ac_reads | `select_random_ranges` | 7.05ms | 2.40ms | 0.3× | 2.8% | PASS |
| ac_reads | `covering_index_scan` | 7.03ms | 2.07ms | 0.3× | 3.6% | PASS |
| ac_reads | `groupby_scan` | 31.24ms | 16.96ms | 0.5× | 3.1% | PASS |
| ac_reads | `index_join` | 7.32ms | 4.09ms | 0.6× | 3.9% | PASS |
| ac_reads | `index_join_scan` | 3.36ms | 2.78ms | 0.8× | 3.1% | PASS |
| ac_reads | `types_table_scan` | 875.98ms | 149.10ms | 0.2× | 1.2% | PASS |
| ac_reads | `table_scan` | 1.02s | 167.21ms | 0.2× | 1.5% | PASS |
| ac_reads | `oltp_read_only` | 132.94ms | 68.40ms | 0.5× | 1.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 25.42ms | 30.04ms | 1.2× | 2.8% | PASS |
| ac_writes | `oltp_insert_ac` | 27.27ms | 45.32ms | 1.7× | 4.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 28.28ms | 56.91ms | 2.0× | 4.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 26.09ms | 39.88ms | 1.5× | 3.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 27.51ms | 50.45ms | 1.8× | 3.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 26.91ms | 46.30ms | 1.7× | 3.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 25.41ms | 39.75ms | 1.6× | 3.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.95ms | 48.48ms | 1.6× | 4.0% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 3m 8s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,875 | 1,973 | 1.05× | 3,829 | 2,775 | 0.72× |
| `orm` | 80 | 74 | 0.93× | 253 | 120 | 0.47× |
| `cte` | 77 | 67 | 0.87× | 72 | 68 | 0.94× |
| `json` | 375 | 304 | 0.81× | 1,609 | 1,109 | 0.69× |
| `fp` | 34 | 36 | 1.06× | 36 | 47 | 1.31× |
| `parsenumber` | 15 | 1 | 0.07× | 14 | 1 | 0.07× |
| `orindex` | 303 | 296 | 0.98× | 305 | 305 | 1.00× |
| `star` | 20 | 23 | 1.15× | 27 | 37 | 1.37× |
| `app` | 52 | 32 | 0.62× | 160 | 174 | 1.09× |
| **TOTAL** | **2,831** | **2,806** | **0.99×** | **6,305** | **4,636** | **0.74×** |

## Version-control latency

Wall time: 5m 37s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 19.51ms | 30.00ms | 65.0% | 0.6% | PASS |
| `status_dirty_many_tables` | 21.05ms | 29.00ms | 72.6% | 0.5% | PASS |
| `diff_regular_working_one_table` | 20.12ms | 28.00ms | 71.9% | 0.7% | PASS |
| `diff_regular_working_many_tables` | 20.73ms | 29.00ms | 71.5% | 0.8% | PASS |
| `diff_stat_working_many_tables` | 20.69ms | 29.00ms | 71.3% | 0.5% | PASS |
| `diff_schema_working_many_tables` | 21.23ms | 30.00ms | 70.8% | 1.5% | PASS |
| `branch_list_many_branches` | 18.49ms | 21.00ms | 88.0% | 1.1% | PASS |
| `branch_create_delete` | 24.71ms | 26.00ms | 95.0% | 2.3% | PASS |
| `at_literal_deep_history` | 18.26ms | 25.00ms | 73.0% | 1.3% | PASS |
| `diff_literal_deep_history` | 18.53ms | 25.00ms | 74.1% | 1.9% | PASS |
| `history_literal_deep_history` | 19.35ms | 25.00ms | 77.4% | 1.4% | PASS |
| `checkout_branch_clean` | 19.42ms | 27.00ms | 71.9% | 1.6% | PASS |
| `merge_data_no_conflicts` | 21.83ms | 24.00ms | 91.0% | 2.0% | PASS |
| `merge_data_secondary_index` | 272.01ms | 321.00ms | 84.7% | 0.7% | PASS |
| `merge_schema_no_conflicts` | 18.91ms | 24.00ms | 78.8% | 2.7% | PASS |
| `merge_data_conflicts` | 23.29ms | 27.00ms | 86.2% | 1.2% | PASS |
| `merge_data_conflicts_with_resolve` | 25.49ms | 30.00ms | 85.0% | 2.2% | PASS |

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

candidate: 0fdf335.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 413.229 | 412.454–534.742 | 31.439 | 242.00 | 107967242 |
| push_initial | candidate | 578.934 | 575.925–744.947 | 198.828 | 172.73 | 107956976 |
| clone_initial | candidate | 720.916 | 587.214–766.216 | 198.739 | 138.71 | 108474990 |
| push_noop | candidate | 0.527 | 0.497–0.577 | 0.272 | — | 0 |
| fetch_noop | candidate | 0.101 | 0.090–0.125 | 0.102 | — | 0 |
| push_incremental | candidate | 65.180 | 63.510–75.142 | 35.862 | 15.34 | 7909775 |
| fetch_incremental | candidate | 107.132 | 69.077–264.272 | 42.095 | 9.33 | 7910084 |
| pull_fast_forward | candidate | 74.587 | 73.974–75.650 | 43.380 | 13.41 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.77 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.80 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 46.75 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 46.75 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 46.75 | 9.905 | 7.910 | 678 | 124 |
| fetch_incremental | candidate | 46.75 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 46.75 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 0fdf335.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 4104.381 | 4088.996–4190.626 | 554.924 | 243.64 | 1079662637 |
| push_initial | candidate | 4042.572 | 4034.550–4737.007 | 1375.402 | 247.37 | 1079566479 |
| clone_initial | candidate | 3447.624 | 3363.131–4137.297 | 1484.450 | 290.05 | 1102407281 |
| push_noop | candidate | 0.472 | 0.444–0.478 | 0.210 | — | 0 |
| fetch_noop | candidate | 0.062 | 0.058–0.064 | 0.064 | — | 0 |
| push_incremental | candidate | 127.026 | 126.783–128.572 | 123.957 | 7.87 | 15821583 |
| fetch_incremental | candidate | 249.571 | 246.303–260.152 | 246.009 | 4.01 | 15822093 |
| pull_fast_forward | candidate | 258.398 | 252.493–262.970 | 254.709 | 3.87 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.21 | 1102.012 | 1079.567 | 23023 | 16530 |
| clone_initial | candidate | 143.66 | 1102.044 | 1103.453 | 23080 | 16950 |
| push_noop | candidate | 49.26 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.26 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.76 | 30.916 | 15.822 | 4106 | 245 |
| fetch_incremental | candidate | 49.26 | 42.124 | 15.822 | 5998 | 245 |
| pull_fast_forward | candidate | 49.26 | 42.127 | 16.868 | 6014 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
