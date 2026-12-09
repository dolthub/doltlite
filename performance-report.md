# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-09 11:15 UTC
>
> Commit: [`ad08c182fe2bb68c031b0c49b33e0a90bccc9f9e`](https://github.com/dolthub/doltlite/commit/ad08c182fe2bb68c031b0c49b33e0a90bccc9f9e)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/48272483503)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.89× | 1.5% | **PASS** |
| Writes | 1.13× | 1.2% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.72× | 1.3% | **PASS** |
| Writes | 0.96× | 2.0% | **PASS** |
| Autocommit writes | 1.60× | 3.9% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.92× | 1.8% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.84× | 1.8% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.86× | 1.1% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.95× | 1.6% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.17× | 1.8% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.09× | 0.7% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.17× | 1.0% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.08× | 1.6% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.67× | 1.4% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.72× | 1.3% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.67× | 1.3% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.82× | 0.9% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.95× | 1.8% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.96× | 2.3% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.94× | 1.5% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 1.01× | 2.0% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.87× | 1.7% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.80× | 2.1% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.81× | 1.5% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.92× | 1.9% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.62× | 7.0% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.58× | 1.5% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.58× | 5.9% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.61× | 1.8% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.28ms | 25.89ms | 1.1× | 1.5% | PASS |
| mem_reads | `oltp_range_select` | 10.68ms | 10.88ms | 1.0× | 1.7% | PASS |
| mem_reads | `oltp_sum_range` | 9.53ms | 10.09ms | 1.1× | 2.1% | PASS |
| mem_reads | `oltp_order_range` | 2.60ms | 2.66ms | 1.0× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.64ms | 3.71ms | 1.0× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.97ms | 4.53ms | 1.1× | 2.3% | PASS |
| mem_reads | `select_random_points` | 13.75ms | 10.08ms | 0.7× | 3.4% | PASS |
| mem_reads | `select_random_ranges` | 4.63ms | 3.63ms | 0.8× | 1.8% | PASS |
| mem_reads | `covering_index_scan` | 7.66ms | 3.75ms | 0.5× | 1.7% | PASS |
| mem_reads | `groupby_scan` | 30.40ms | 30.94ms | 1.0× | 1.0% | PASS |
| mem_reads | `index_join` | 5.80ms | 6.10ms | 1.1× | 2.4% | PASS |
| mem_reads | `index_join_scan` | 3.22ms | 3.35ms | 1.0× | 3.2% | PASS |
| mem_reads | `types_table_scan` | 1.08s | 713.15ms | 0.7× | 1.6% | PASS |
| mem_reads | `table_scan` | 1.22s | 772.58ms | 0.6× | 2.1% | PASS |
| mem_reads | `oltp_read_only` | 103.71ms | 107.99ms | 1.0× | 1.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 175.22ms | 207.69ms | 1.2× | 1.5% | PASS |
| mem_writes | `oltp_insert` | 15.18ms | 17.75ms | 1.2× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 50.88ms | 65.06ms | 1.3× | 2.3% | PASS |
| mem_writes | `oltp_update_non_index` | 34.87ms | 40.98ms | 1.2× | 2.4% | PASS |
| mem_writes | `oltp_delete_insert` | 45.94ms | 52.02ms | 1.1× | 2.1% | PASS |
| mem_writes | `oltp_write_only` | 22.33ms | 27.53ms | 1.2× | 1.9% | PASS |
| mem_writes | `types_delete_insert` | 24.79ms | 24.50ms | 1.0× | 1.3% | PASS |
| mem_writes | `oltp_read_write` | 69.63ms | 81.02ms | 1.2× | 1.8% | PASS |
| file_reads | `oltp_point_select` | 88.62ms | 40.67ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 17.58ms | 12.19ms | 0.7× | 2.0% | PASS |
| file_reads | `oltp_sum_range` | 16.25ms | 11.50ms | 0.7× | 2.1% | PASS |
| file_reads | `oltp_order_range` | 3.46ms | 2.85ms | 0.8× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 4.47ms | 3.90ms | 0.9× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 10.71ms | 6.01ms | 0.6× | 1.5% | PASS |
| file_reads | `select_random_points` | 21.19ms | 11.43ms | 0.5× | 2.6% | PASS |
| file_reads | `select_random_ranges` | 11.32ms | 5.06ms | 0.4× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 14.65ms | 5.34ms | 0.4× | 1.3% | PASS |
| file_reads | `groupby_scan` | 31.16ms | 30.98ms | 1.0× | 0.9% | PASS |
| file_reads | `index_join` | 9.60ms | 7.18ms | 0.7× | 1.9% | PASS |
| file_reads | `index_join_scan` | 4.11ms | 3.48ms | 0.8× | 2.3% | PASS |
| file_reads | `types_table_scan` | 1.03s | 726.63ms | 0.7× | 1.0% | PASS |
| file_reads | `table_scan` | 1.16s | 769.63ms | 0.7× | 0.7% | PASS |
| file_reads | `oltp_read_only` | 194.82ms | 129.76ms | 0.7× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 190.47ms | 222.04ms | 1.2× | 1.6% | PASS |
| file_writes | `oltp_insert` | 21.95ms | 20.90ms | 1.0× | 1.9% | PASS |
| file_writes | `oltp_update_index` | 77.33ms | 79.34ms | 1.0× | 1.7% | PASS |
| file_writes | `oltp_update_non_index` | 57.26ms | 47.30ms | 0.8× | 1.7% | PASS |
| file_writes | `oltp_delete_insert` | 67.04ms | 64.10ms | 1.0× | 1.3% | PASS |
| file_writes | `oltp_write_only` | 44.82ms | 38.88ms | 0.9× | 2.2% | PASS |
| file_writes | `types_delete_insert` | 39.67ms | 30.39ms | 0.8× | 2.1% | PASS |
| file_writes | `oltp_read_write` | 92.32ms | 92.08ms | 1.0× | 2.3% | PASS |
| ac_reads | `oltp_point_select` | 44.86ms | 40.41ms | 0.9× | 1.2% | PASS |
| ac_reads | `oltp_range_select` | 12.53ms | 12.13ms | 1.0× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 11.86ms | 11.42ms | 1.0× | 1.7% | PASS |
| ac_reads | `oltp_order_range` | 2.87ms | 2.82ms | 1.0× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.88ms | 3.88ms | 1.0× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 6.17ms | 5.92ms | 1.0× | 1.3% | PASS |
| ac_reads | `select_random_points` | 15.66ms | 11.26ms | 0.7× | 2.2% | PASS |
| ac_reads | `select_random_ranges` | 6.87ms | 5.06ms | 0.7× | 1.1% | PASS |
| ac_reads | `covering_index_scan` | 10.13ms | 5.36ms | 0.5× | 1.7% | PASS |
| ac_reads | `groupby_scan` | 30.28ms | 30.91ms | 1.0× | 0.8% | PASS |
| ac_reads | `index_join` | 7.19ms | 7.11ms | 1.0× | 2.3% | PASS |
| ac_reads | `index_join_scan` | 3.62ms | 3.49ms | 1.0× | 2.0% | PASS |
| ac_reads | `types_table_scan` | 1.06s | 725.93ms | 0.7× | 1.8% | PASS |
| ac_reads | `table_scan` | 1.19s | 770.79ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_read_only` | 136.77ms | 130.86ms | 1.0× | 2.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 20.80ms | 29.86ms | 1.4× | 7.8% | PASS |
| ac_writes | `oltp_insert_ac` | 23.69ms | 37.55ms | 1.6× | 7.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.65ms | 46.58ms | 1.8× | 6.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.05ms | 33.08ms | 1.6× | 6.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.12ms | 40.34ms | 1.7× | 6.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.40ms | 40.52ms | 1.7× | 7.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.61ms | 35.50ms | 1.6× | 7.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.37ms | 46.41ms | 1.6× | 6.5% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 22.30ms | 17.83ms | 0.8× | 2.3% | PASS |
| mem_reads | `oltp_range_select` | 10.17ms | 8.44ms | 0.8× | 6.6% | PASS |
| mem_reads | `oltp_sum_range` | 9.50ms | 7.75ms | 0.8× | 7.0% | PASS |
| mem_reads | `oltp_order_range` | 2.06ms | 2.02ms | 1.0× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 2.68ms | 2.69ms | 1.0× | 0.7% | PASS |
| mem_reads | `oltp_index_scan` | 2.54ms | 3.00ms | 1.2× | 3.5% | PASS |
| mem_reads | `select_random_points` | 15.26ms | 10.70ms | 0.7× | 1.8% | PASS |
| mem_reads | `select_random_ranges` | 3.85ms | 2.67ms | 0.7× | 3.7% | PASS |
| mem_reads | `covering_index_scan` | 4.84ms | 2.36ms | 0.5× | 0.7% | PASS |
| mem_reads | `groupby_scan` | 22.85ms | 22.66ms | 1.0× | 1.3% | PASS |
| mem_reads | `index_join` | 9.11ms | 5.64ms | 0.6× | 1.9% | PASS |
| mem_reads | `index_join_scan` | 2.76ms | 3.67ms | 1.3× | 2.1% | PASS |
| mem_reads | `types_table_scan` | 775.01ms | 504.72ms | 0.7× | 0.7% | PASS |
| mem_reads | `table_scan` | 865.43ms | 574.86ms | 0.7× | 1.3% | PASS |
| mem_reads | `oltp_read_only` | 89.91ms | 80.34ms | 0.9× | 0.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 143.54ms | 154.52ms | 1.1× | 0.3% | PASS |
| mem_writes | `oltp_insert` | 11.40ms | 13.79ms | 1.2× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 41.56ms | 50.24ms | 1.2× | 0.7% | PASS |
| mem_writes | `oltp_update_non_index` | 28.07ms | 30.32ms | 1.1× | 0.7% | PASS |
| mem_writes | `oltp_delete_insert` | 32.88ms | 35.88ms | 1.1× | 0.5% | PASS |
| mem_writes | `oltp_write_only` | 16.00ms | 19.62ms | 1.2× | 0.7% | PASS |
| mem_writes | `types_delete_insert` | 23.47ms | 20.71ms | 0.9× | 2.2% | PASS |
| mem_writes | `oltp_read_write` | 61.50ms | 61.47ms | 1.0× | 1.4% | PASS |
| file_reads | `oltp_point_select` | 44.38ms | 23.43ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 13.42ms | 9.33ms | 0.7× | 2.2% | PASS |
| file_reads | `oltp_sum_range` | 13.72ms | 8.90ms | 0.6× | 1.8% | PASS |
| file_reads | `oltp_order_range` | 2.60ms | 2.20ms | 0.8× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 3.29ms | 2.91ms | 0.9× | 1.2% | PASS |
| file_reads | `oltp_index_scan` | 4.93ms | 3.96ms | 0.8× | 1.2% | PASS |
| file_reads | `select_random_points` | 19.95ms | 13.49ms | 0.7× | 1.8% | PASS |
| file_reads | `select_random_ranges` | 6.74ms | 3.34ms | 0.5× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 6.97ms | 3.11ms | 0.4× | 1.3% | PASS |
| file_reads | `groupby_scan` | 23.35ms | 22.68ms | 1.0× | 0.5% | PASS |
| file_reads | `index_join` | 9.53ms | 5.33ms | 0.6× | 3.0% | PASS |
| file_reads | `index_join_scan` | 2.69ms | 3.10ms | 1.1× | 5.5% | PASS |
| file_reads | `types_table_scan` | 775.78ms | 504.82ms | 0.7× | 0.9% | PASS |
| file_reads | `table_scan` | 868.33ms | 575.80ms | 0.7× | 1.4% | PASS |
| file_reads | `oltp_read_only` | 117.47ms | 85.62ms | 0.7× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 157.19ms | 167.63ms | 1.1× | 0.8% | PASS |
| file_writes | `oltp_insert` | 15.13ms | 17.53ms | 1.2× | 2.3% | PASS |
| file_writes | `oltp_update_index` | 60.71ms | 67.95ms | 1.1× | 2.1% | PASS |
| file_writes | `oltp_update_non_index` | 47.89ms | 41.31ms | 0.9× | 2.3% | PASS |
| file_writes | `oltp_delete_insert` | 54.58ms | 50.29ms | 0.9× | 2.3% | PASS |
| file_writes | `oltp_write_only` | 31.56ms | 30.44ms | 1.0× | 2.7% | PASS |
| file_writes | `types_delete_insert` | 40.65ms | 26.05ms | 0.6× | 4.5% | PASS |
| file_writes | `oltp_read_write` | 77.08ms | 70.94ms | 0.9× | 2.1% | PASS |
| ac_reads | `oltp_point_select` | 29.91ms | 22.46ms | 0.8× | 2.7% | PASS |
| ac_reads | `oltp_range_select` | 10.49ms | 8.87ms | 0.8× | 5.3% | PASS |
| ac_reads | `oltp_sum_range` | 11.45ms | 8.40ms | 0.7× | 6.6% | PASS |
| ac_reads | `oltp_order_range` | 2.17ms | 2.04ms | 0.9× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 2.94ms | 2.76ms | 0.9× | 3.8% | PASS |
| ac_reads | `oltp_index_scan` | 3.24ms | 3.43ms | 1.1× | 3.5% | PASS |
| ac_reads | `select_random_points` | 17.12ms | 11.52ms | 0.7× | 2.1% | PASS |
| ac_reads | `select_random_ranges` | 5.41ms | 3.26ms | 0.6× | 2.2% | PASS |
| ac_reads | `covering_index_scan` | 5.57ms | 2.95ms | 0.5× | 3.2% | PASS |
| ac_reads | `groupby_scan` | 23.15ms | 22.63ms | 1.0× | 0.6% | PASS |
| ac_reads | `index_join` | 9.77ms | 5.94ms | 0.6× | 2.1% | PASS |
| ac_reads | `index_join_scan` | 2.96ms | 3.70ms | 1.2× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 775.98ms | 506.16ms | 0.7× | 0.9% | PASS |
| ac_reads | `table_scan` | 903.15ms | 576.40ms | 0.6× | 1.7% | PASS |
| ac_reads | `oltp_read_only` | 103.48ms | 87.89ms | 0.8× | 0.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.26ms | 11.04ms | 1.2× | 0.9% | PASS |
| ac_writes | `oltp_insert_ac` | 10.42ms | 14.76ms | 1.4× | 1.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.75ms | 20.43ms | 1.9× | 1.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.03ms | 13.68ms | 1.5× | 1.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.29ms | 18.25ms | 1.8× | 1.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.06ms | 17.59ms | 1.7× | 1.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.42ms | 14.23ms | 1.5× | 1.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.48ms | 21.34ms | 1.6× | 1.5% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 34.13ms | 31.23ms | 0.9× | 1.6% | PASS |
| mem_reads | `oltp_range_select` | 15.15ms | 12.64ms | 0.8× | 0.8% | PASS |
| mem_reads | `oltp_sum_range` | 14.11ms | 11.95ms | 0.8× | 1.1% | PASS |
| mem_reads | `oltp_order_range` | 3.10ms | 2.85ms | 0.9× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 4.14ms | 3.94ms | 1.0× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 3.95ms | 4.98ms | 1.3× | 1.4% | PASS |
| mem_reads | `select_random_points` | 20.32ms | 16.91ms | 0.8× | 1.5% | PASS |
| mem_reads | `select_random_ranges` | 6.40ms | 4.62ms | 0.7× | 0.9% | PASS |
| mem_reads | `covering_index_scan` | 7.75ms | 3.82ms | 0.5× | 1.3% | PASS |
| mem_reads | `groupby_scan` | 33.69ms | 31.72ms | 0.9× | 0.9% | PASS |
| mem_reads | `index_join` | 9.79ms | 7.45ms | 0.8× | 1.5% | PASS |
| mem_reads | `index_join_scan` | 3.60ms | 4.04ms | 1.1× | 1.3% | PASS |
| mem_reads | `types_table_scan` | 1.04s | 741.51ms | 0.7× | 0.4% | PASS |
| mem_reads | `table_scan` | 1.16s | 821.62ms | 0.7× | 0.5% | PASS |
| mem_reads | `oltp_read_only` | 131.74ms | 121.65ms | 0.9× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 244.08ms | 277.59ms | 1.1× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 18.61ms | 24.11ms | 1.3× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 63.52ms | 84.59ms | 1.3× | 0.8% | PASS |
| mem_writes | `oltp_update_non_index` | 47.19ms | 52.93ms | 1.1× | 1.1% | PASS |
| mem_writes | `oltp_delete_insert` | 52.04ms | 62.42ms | 1.2× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 27.37ms | 35.27ms | 1.3× | 0.8% | PASS |
| mem_writes | `types_delete_insert` | 37.41ms | 33.72ms | 0.9× | 1.4% | PASS |
| mem_writes | `oltp_read_write` | 93.62ms | 101.90ms | 1.1× | 1.8% | PASS |
| file_reads | `oltp_point_select` | 99.93ms | 47.01ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 21.99ms | 14.29ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_sum_range` | 21.25ms | 13.69ms | 0.6× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 4.14ms | 3.12ms | 0.8× | 1.9% | PASS |
| file_reads | `oltp_distinct_range` | 5.11ms | 4.17ms | 0.8× | 1.4% | PASS |
| file_reads | `oltp_index_scan` | 10.68ms | 6.87ms | 0.6× | 1.3% | PASS |
| file_reads | `select_random_points` | 29.02ms | 19.19ms | 0.7× | 2.2% | PASS |
| file_reads | `select_random_ranges` | 13.32ms | 6.20ms | 0.5× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 14.65ms | 5.74ms | 0.4× | 1.0% | PASS |
| file_reads | `groupby_scan` | 34.75ms | 31.93ms | 0.9× | 1.0% | PASS |
| file_reads | `index_join` | 14.04ms | 9.06ms | 0.6× | 1.5% | PASS |
| file_reads | `index_join_scan` | 4.56ms | 4.30ms | 0.9× | 1.5% | PASS |
| file_reads | `types_table_scan` | 1.04s | 748.14ms | 0.7× | 0.6% | PASS |
| file_reads | `table_scan` | 1.16s | 819.71ms | 0.7× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 232.61ms | 145.51ms | 0.6× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 266.19ms | 296.98ms | 1.1× | 0.9% | PASS |
| file_writes | `oltp_insert` | 26.19ms | 29.52ms | 1.1× | 2.0% | PASS |
| file_writes | `oltp_update_index` | 96.57ms | 107.82ms | 1.1× | 1.2% | PASS |
| file_writes | `oltp_update_non_index` | 89.68ms | 62.09ms | 0.7× | 11.9% | PASS |
| file_writes | `oltp_delete_insert` | 86.28ms | 81.64ms | 0.9× | 1.2% | PASS |
| file_writes | `oltp_write_only` | 57.62ms | 51.19ms | 0.9× | 1.7% | PASS |
| file_writes | `types_delete_insert` | 64.09ms | 42.29ms | 0.7× | 2.5% | PASS |
| file_writes | `oltp_read_write` | 126.81ms | 118.23ms | 0.9× | 1.0% | PASS |
| ac_reads | `oltp_point_select` | 57.48ms | 47.06ms | 0.8× | 1.7% | PASS |
| ac_reads | `oltp_range_select` | 18.51ms | 14.41ms | 0.8× | 1.5% | PASS |
| ac_reads | `oltp_sum_range` | 17.32ms | 13.78ms | 0.8× | 1.7% | PASS |
| ac_reads | `oltp_order_range` | 3.78ms | 3.12ms | 0.8× | 2.2% | PASS |
| ac_reads | `oltp_distinct_range` | 4.75ms | 4.18ms | 0.9× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 6.50ms | 6.88ms | 1.1× | 1.5% | PASS |
| ac_reads | `select_random_points` | 24.42ms | 19.18ms | 0.8× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 9.07ms | 6.21ms | 0.7× | 1.5% | PASS |
| ac_reads | `covering_index_scan` | 10.44ms | 5.72ms | 0.5× | 1.3% | PASS |
| ac_reads | `groupby_scan` | 34.55ms | 32.02ms | 0.9× | 0.7% | PASS |
| ac_reads | `index_join` | 12.00ms | 9.05ms | 0.8× | 1.8% | PASS |
| ac_reads | `index_join_scan` | 4.20ms | 4.30ms | 1.0× | 1.2% | PASS |
| ac_reads | `types_table_scan` | 1.04s | 749.11ms | 0.7× | 0.5% | PASS |
| ac_reads | `table_scan` | 1.16s | 820.34ms | 0.7× | 0.5% | PASS |
| ac_reads | `oltp_read_only` | 168.35ms | 145.64ms | 0.9× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.20ms | 28.80ms | 1.2× | 7.3% | PASS |
| ac_writes | `oltp_insert_ac` | 26.20ms | 41.06ms | 1.6× | 5.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.83ms | 47.03ms | 1.8× | 4.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.89ms | 34.01ms | 1.6× | 6.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.24ms | 41.09ms | 1.6× | 5.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.13ms | 40.66ms | 1.7× | 5.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 23.18ms | 34.87ms | 1.5× | 6.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.69ms | 47.49ms | 1.5× | 6.3% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 20.63ms | 20.05ms | 1.0× | 1.2% | PASS |
| mem_reads | `oltp_range_select` | 12.77ms | 12.77ms | 1.0× | 3.7% | PASS |
| mem_reads | `oltp_sum_range` | 12.41ms | 11.82ms | 1.0× | 3.4% | PASS |
| mem_reads | `oltp_order_range` | 2.37ms | 2.48ms | 1.0× | 2.4% | PASS |
| mem_reads | `oltp_distinct_range` | 2.97ms | 3.17ms | 1.1× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.96ms | 3.18ms | 1.1× | 2.5% | PASS |
| mem_reads | `select_random_points` | 19.16ms | 18.64ms | 1.0× | 1.8% | PASS |
| mem_reads | `select_random_ranges` | 4.80ms | 4.74ms | 1.0× | 2.8% | PASS |
| mem_reads | `covering_index_scan` | 4.81ms | 2.40ms | 0.5× | 1.6% | PASS |
| mem_reads | `groupby_scan` | 24.22ms | 26.21ms | 1.1× | 0.7% | PASS |
| mem_reads | `index_join` | 5.61ms | 5.97ms | 1.1× | 1.1% | PASS |
| mem_reads | `index_join_scan` | 2.54ms | 2.97ms | 1.2× | 2.5% | PASS |
| mem_reads | `types_table_scan` | 761.94ms | 500.40ms | 0.7× | 0.3% | PASS |
| mem_reads | `table_scan` | 865.90ms | 574.57ms | 0.7× | 1.6% | PASS |
| mem_reads | `oltp_read_only` | 93.97ms | 99.05ms | 1.1× | 0.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 149.77ms | 159.06ms | 1.1× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 12.27ms | 12.96ms | 1.1× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 43.56ms | 48.48ms | 1.1× | 2.1% | PASS |
| mem_writes | `oltp_update_non_index` | 31.58ms | 30.90ms | 1.0× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 31.70ms | 35.52ms | 1.1× | 2.2% | PASS |
| mem_writes | `oltp_write_only` | 17.00ms | 18.79ms | 1.1× | 2.8% | PASS |
| mem_writes | `types_delete_insert` | 19.83ms | 20.78ms | 1.0× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 62.18ms | 68.98ms | 1.1× | 1.4% | PASS |
| file_reads | `oltp_point_select` | 40.49ms | 24.31ms | 0.6× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 15.16ms | 13.18ms | 0.9× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 14.40ms | 12.22ms | 0.8× | 3.4% | PASS |
| file_reads | `oltp_order_range` | 2.67ms | 2.54ms | 0.9× | 2.6% | PASS |
| file_reads | `oltp_distinct_range` | 3.36ms | 3.24ms | 1.0× | 1.8% | PASS |
| file_reads | `oltp_index_scan` | 5.29ms | 4.00ms | 0.8× | 0.8% | PASS |
| file_reads | `select_random_points` | 22.82ms | 20.30ms | 0.9× | 0.6% | PASS |
| file_reads | `select_random_ranges` | 7.08ms | 5.32ms | 0.8× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 6.95ms | 2.93ms | 0.4× | 0.9% | PASS |
| file_reads | `groupby_scan` | 24.60ms | 26.27ms | 1.1× | 0.8% | PASS |
| file_reads | `index_join` | 6.73ms | 6.18ms | 0.9× | 0.9% | PASS |
| file_reads | `index_join_scan` | 2.79ms | 3.06ms | 1.1× | 2.6% | PASS |
| file_reads | `types_table_scan` | 765.63ms | 500.70ms | 0.7× | 0.3% | PASS |
| file_reads | `table_scan` | 869.80ms | 578.29ms | 0.7× | 2.1% | PASS |
| file_reads | `oltp_read_only` | 123.23ms | 105.00ms | 0.9× | 0.4% | PASS |
| file_writes | `oltp_bulk_insert` | 159.45ms | 169.08ms | 1.1× | 0.6% | PASS |
| file_writes | `oltp_insert` | 15.52ms | 15.71ms | 1.0× | 2.6% | PASS |
| file_writes | `oltp_update_index` | 57.25ms | 62.47ms | 1.1× | 1.8% | PASS |
| file_writes | `oltp_update_non_index` | 42.61ms | 37.20ms | 0.9× | 2.0% | PASS |
| file_writes | `oltp_delete_insert` | 44.49ms | 45.91ms | 1.0× | 2.0% | PASS |
| file_writes | `oltp_write_only` | 27.85ms | 27.64ms | 1.0× | 3.0% | PASS |
| file_writes | `types_delete_insert` | 28.52ms | 25.43ms | 0.9× | 2.9% | PASS |
| file_writes | `oltp_read_write` | 73.55ms | 78.32ms | 1.1× | 1.3% | PASS |
| ac_reads | `oltp_point_select` | 27.30ms | 24.48ms | 0.9× | 1.2% | PASS |
| ac_reads | `oltp_range_select` | 13.58ms | 13.16ms | 1.0× | 2.5% | PASS |
| ac_reads | `oltp_sum_range` | 12.71ms | 12.23ms | 1.0× | 2.3% | PASS |
| ac_reads | `oltp_order_range` | 2.60ms | 2.54ms | 1.0× | 1.9% | PASS |
| ac_reads | `oltp_distinct_range` | 3.25ms | 3.25ms | 1.0× | 2.9% | PASS |
| ac_reads | `oltp_index_scan` | 3.66ms | 3.65ms | 1.0× | 2.7% | PASS |
| ac_reads | `select_random_points` | 20.45ms | 19.40ms | 0.9× | 1.6% | PASS |
| ac_reads | `select_random_ranges` | 5.51ms | 5.25ms | 1.0× | 2.0% | PASS |
| ac_reads | `covering_index_scan` | 5.56ms | 2.94ms | 0.5× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 24.37ms | 26.30ms | 1.1× | 0.7% | PASS |
| ac_reads | `index_join` | 6.05ms | 6.16ms | 1.0× | 1.1% | PASS |
| ac_reads | `index_join_scan` | 2.69ms | 3.09ms | 1.1× | 2.8% | PASS |
| ac_reads | `types_table_scan` | 764.92ms | 501.27ms | 0.7× | 0.4% | PASS |
| ac_reads | `table_scan` | 865.45ms | 578.63ms | 0.7× | 1.9% | PASS |
| ac_reads | `oltp_read_only` | 104.10ms | 104.92ms | 1.0× | 0.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.61ms | 10.66ms | 1.2× | 0.8% | PASS |
| ac_writes | `oltp_insert_ac` | 9.65ms | 15.52ms | 1.6× | 1.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.27ms | 18.87ms | 1.8× | 3.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.82ms | 13.10ms | 1.5× | 1.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.47ms | 16.87ms | 1.8× | 2.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.62ms | 16.17ms | 1.7× | 1.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.53ms | 13.71ms | 1.6× | 1.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.71ms | 20.84ms | 1.6× | 2.0% | PASS |

</details>

</details>

## Version-control latency

Wall time: 4m 13s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 21.55ms | 38.00ms | 56.7% | 0.8% | PASS |
| `status_dirty_many_tables` | 20.80ms | 42.00ms | 49.5% | 1.0% | PASS |
| `diff_regular_working_one_table` | 19.96ms | 33.00ms | 60.5% | 0.8% | PASS |
| `diff_regular_working_many_tables` | 20.46ms | 50.00ms | 40.9% | 0.9% | PASS |
| `diff_stat_working_many_tables` | 20.49ms | 48.00ms | 42.7% | 0.8% | PASS |
| `diff_schema_working_many_tables` | 21.55ms | 48.00ms | 44.9% | 0.9% | PASS |
| `branch_list_many_branches` | 15.08ms | 25.00ms | 60.3% | 0.8% | PASS |
| `branch_create_delete` | 16.93ms | 27.00ms | 62.7% | 0.9% | PASS |
| `at_literal_deep_history` | 18.35ms | 28.00ms | 65.5% | 0.6% | PASS |
| `diff_literal_deep_history` | 18.54ms | 28.00ms | 66.2% | 0.8% | PASS |
| `history_literal_deep_history` | 19.10ms | 30.00ms | 63.7% | 1.0% | PASS |
| `checkout_branch_clean` | 20.28ms | 43.00ms | 47.2% | 1.2% | PASS |
| `merge_data_no_conflicts` | 16.97ms | 33.00ms | 51.4% | 1.2% | PASS |
| `merge_data_secondary_index` | 172.81ms | 944.00ms | 18.3% | 0.6% | PASS |
| `merge_schema_no_conflicts` | 14.75ms | 24.00ms | 61.5% | 1.3% | PASS |
| `merge_data_conflicts` | 19.38ms | 33.00ms | 58.7% | 0.7% | PASS |
| `merge_data_conflicts_with_resolve` | 20.82ms | 34.00ms | 61.2% | 0.6% | PASS |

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

candidate: ad08c18.

Fixture file bytes: base 107,967,242; delta 115,877,973.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 47.165 | 46.361–63.234 | 43.518 | 2120.22 | 107967242 |
| push_initial | candidate | 161.528 | 159.641–165.129 | 159.674 | 619.09 | 107956976 |
| clone_initial | candidate | 185.020 | 166.694–187.478 | 174.843 | 540.48 | 108474990 |
| push_noop | candidate | 0.387 | 0.373–0.404 | 0.200 | — | 0 |
| fetch_noop | candidate | 0.080 | 0.078–0.087 | 0.081 | — | 0 |
| push_incremental | candidate | 30.513 | 30.308–32.458 | 29.443 | 32.77 | 7909775 |
| fetch_incremental | candidate | 40.328 | 40.195–41.089 | 39.575 | 24.80 | 7910084 |
| pull_fast_forward | candidate | 42.358 | 41.742–43.221 | 40.863 | 23.61 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.54 | 110.810 | 108.763 | 2466 | 1676 |
| clone_initial | candidate | 92.50 | 111.405 | 110.833 | 2624 | 1712 |
| push_noop | candidate | 45.51 | 0.073 | 0.000 | 18 | 1 |
| fetch_noop | candidate | 45.51 | 0.068 | 0.000 | 13 | 0 |
| push_incremental | candidate | 45.51 | 11.034 | 7.910 | 938 | 124 |
| fetch_incremental | candidate | 45.51 | 20.043 | 7.910 | 1075 | 123 |
| pull_fast_forward | candidate | 45.51 | 20.046 | 8.959 | 1091 | 140 |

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

candidate: ad08c18.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 3928.532 | 3560.301–4115.192 | 573.458 | 254.55 | 1079662637 |
| push_initial | candidate | 4089.614 | 4037.201–4654.385 | 1368.920 | 244.52 | 1079566479 |
| clone_initial | candidate | 4154.369 | 4125.414–4162.477 | 1634.744 | 240.71 | 1102407281 |
| push_noop | candidate | 0.436 | 0.433–0.436 | 0.196 | — | 0 |
| fetch_noop | candidate | 0.085 | 0.081–0.108 | 0.086 | — | 0 |
| push_incremental | candidate | 131.258 | 126.563–132.393 | 128.215 | 7.62 | 15821583 |
| fetch_incremental | candidate | 254.043 | 248.573–257.378 | 251.540 | 3.94 | 15822093 |
| pull_fast_forward | candidate | 257.683 | 257.498–261.163 | 254.562 | 3.88 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 138.79 | 1110.305 | 1087.622 | 25048 | 16684 |
| clone_initial | candidate | 143.64 | 1132.755 | 1133.867 | 30575 | 17541 |
| push_noop | candidate | 48.29 | 0.078 | 0.000 | 19 | 1 |
| fetch_noop | candidate | 48.29 | 0.069 | 0.000 | 13 | 0 |
| push_incremental | candidate | 54.34 | 38.402 | 15.822 | 4222 | 245 |
| fetch_incremental | candidate | 48.29 | 49.610 | 15.822 | 6114 | 245 |
| pull_fast_forward | candidate | 48.29 | 49.613 | 16.871 | 6130 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
