# DoltLite Performance Report

> Nightly result: **FAIL**
>
> Generated: 2026-12-01 11:37 UTC
>
> Commit: [`887a0bbfc621eb3bfc7610f674dff1fac650a5c5`](https://github.com/dolthub/doltlite/commit/887a0bbfc621eb3bfc7610f674dff1fac650a5c5)
>
> Runner: ubuntu24 20261122.23.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/46618511508)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 1.13× | 1.2% | **PASS** |
| Writes | 1.65× | 1.2% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.90× | 1.2% | **PASS** |
| Writes | 1.23× | 2.2% | **PASS** |
| Autocommit writes | 2.03× | 3.2% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 1.10× | 1.9% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 1.11× | 1.5% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 1.13× | 1.1% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 1.18× | 1.0% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.53× | 1.5% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.77× | 1.6% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.69× | 0.9% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.61× | 1.0% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.79× | 1.7% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.84× | 1.3% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.97× | 1.2% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 1.02× | 0.8% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.99× | 7.4% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 1.14× | 4.8% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 1.42× | 1.6% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 1.36× | 2.0% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 1.03× | 1.2% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 1.04× | 1.6% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 1.07× | 1.2% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 1.14× | 1.2% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.95× | 21.1% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.96× | 5.6% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 2.12× | 2.5% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 2.08× | 1.3% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 19.24ms | 21.71ms | 1.1× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 8.27ms | 9.15ms | 1.1× | 1.4% | PASS |
| mem_reads | `oltp_sum_range` | 7.72ms | 8.47ms | 1.1× | 1.9% | PASS |
| mem_reads | `oltp_order_range` | 2.18ms | 2.34ms | 1.1× | 1.7% | PASS |
| mem_reads | `oltp_distinct_range` | 3.02ms | 3.20ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.19ms | 4.06ms | 1.3× | 2.4% | PASS |
| mem_reads | `select_random_points` | 11.46ms | 9.45ms | 0.8× | 3.5% | PASS |
| mem_reads | `select_random_ranges` | 3.82ms | 3.68ms | 1.0× | 1.1% | PASS |
| mem_reads | `covering_index_scan` | 6.03ms | 8.25ms | 1.4× | 1.1% | PASS |
| mem_reads | `groupby_scan` | 25.82ms | 26.20ms | 1.0× | 0.5% | PASS |
| mem_reads | `index_join` | 4.67ms | 6.44ms | 1.4× | 2.4% | PASS |
| mem_reads | `index_join_scan` | 2.83ms | 4.47ms | 1.6× | 3.1% | PASS |
| mem_reads | `types_table_scan` | 887.85ms | 658.29ms | 0.7× | 2.0% | PASS |
| mem_reads | `table_scan` | 1.08s | 754.75ms | 0.7× | 2.3% | PASS |
| mem_reads | `oltp_read_only` | 81.61ms | 89.64ms | 1.1× | 1.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 141.10ms | 209.52ms | 1.5× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 12.22ms | 20.24ms | 1.7× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 42.02ms | 70.63ms | 1.7× | 2.5% | PASS |
| mem_writes | `oltp_update_non_index` | 29.82ms | 42.98ms | 1.4× | 1.7% | PASS |
| mem_writes | `oltp_delete_insert` | 36.91ms | 56.52ms | 1.5× | 1.6% | PASS |
| mem_writes | `oltp_write_only` | 18.21ms | 33.47ms | 1.8× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 19.42ms | 22.96ms | 1.2× | 0.7% | PASS |
| mem_writes | `oltp_read_write` | 51.33ms | 74.80ms | 1.5× | 1.7% | PASS |
| file_reads | `oltp_point_select` | 81.02ms | 38.24ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_range_select` | 15.26ms | 11.08ms | 0.7× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 14.24ms | 10.23ms | 0.7× | 2.0% | PASS |
| file_reads | `oltp_order_range` | 2.90ms | 2.62ms | 0.9× | 2.0% | PASS |
| file_reads | `oltp_distinct_range` | 3.70ms | 3.45ms | 0.9× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 9.63ms | 5.89ms | 0.6× | 1.2% | PASS |
| file_reads | `select_random_points` | 17.38ms | 11.26ms | 0.6× | 2.2% | PASS |
| file_reads | `select_random_ranges` | 10.09ms | 5.45ms | 0.5× | 1.0% | PASS |
| file_reads | `covering_index_scan` | 12.88ms | 10.39ms | 0.8× | 0.9% | PASS |
| file_reads | `groupby_scan` | 26.66ms | 26.82ms | 1.0× | 0.8% | PASS |
| file_reads | `index_join` | 8.53ms | 8.18ms | 1.0× | 3.0% | PASS |
| file_reads | `index_join_scan` | 3.63ms | 5.06ms | 1.4× | 5.1% | PASS |
| file_reads | `types_table_scan` | 877.61ms | 656.91ms | 0.7× | 1.9% | PASS |
| file_reads | `table_scan` | 1.05s | 749.55ms | 0.7× | 2.5% | PASS |
| file_reads | `oltp_read_only` | 178.60ms | 116.21ms | 0.7× | 1.5% | PASS |
| file_writes | `oltp_bulk_insert` | 189.37ms | 258.50ms | 1.4× | 5.9% | PASS |
| file_writes | `oltp_insert` | 25.06ms | 27.55ms | 1.1× | 19.9% | PASS |
| file_writes | `oltp_update_index` | 133.97ms | 127.30ms | 1.0× | 4.0% | PASS |
| file_writes | `oltp_update_non_index` | 108.42ms | 86.24ms | 0.8× | 9.1% | PASS |
| file_writes | `oltp_delete_insert` | 112.70ms | 98.89ms | 0.9× | 2.4% | PASS |
| file_writes | `oltp_write_only` | 87.47ms | 70.25ms | 0.8× | 10.6% | PASS |
| file_writes | `types_delete_insert` | 66.23ms | 49.17ms | 0.7× | 8.9% | PASS |
| file_writes | `oltp_read_write` | 124.32ms | 113.05ms | 0.9× | 3.4% | PASS |
| ac_reads | `oltp_point_select` | 39.92ms | 38.41ms | 1.0× | 1.2% | PASS |
| ac_reads | `oltp_range_select` | 11.38ms | 11.22ms | 1.0× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 10.57ms | 10.48ms | 1.0× | 1.8% | PASS |
| ac_reads | `oltp_order_range` | 2.54ms | 2.63ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_distinct_range` | 3.31ms | 3.44ms | 1.0× | 1.0% | PASS |
| ac_reads | `oltp_index_scan` | 5.61ms | 5.95ms | 1.1× | 1.7% | PASS |
| ac_reads | `select_random_points` | 14.08ms | 11.70ms | 0.8× | 3.5% | PASS |
| ac_reads | `select_random_ranges` | 5.93ms | 5.44ms | 0.9× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 8.49ms | 10.26ms | 1.2× | 1.0% | PASS |
| ac_reads | `groupby_scan` | 25.85ms | 26.59ms | 1.0× | 0.9% | PASS |
| ac_reads | `index_join` | 6.11ms | 7.77ms | 1.3× | 2.3% | PASS |
| ac_reads | `index_join_scan` | 3.03ms | 4.73ms | 1.6× | 2.1% | PASS |
| ac_reads | `types_table_scan` | 848.47ms | 651.25ms | 0.8× | 1.1% | PASS |
| ac_reads | `table_scan` | 1.08s | 760.58ms | 0.7× | 0.6% | PASS |
| ac_reads | `oltp_read_only` | 116.44ms | 115.23ms | 1.0× | 1.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 18.86ms | 28.65ms | 1.5× | 21.4% | PASS |
| ac_writes | `oltp_insert_ac` | 20.13ms | 37.97ms | 1.9× | 13.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 22.52ms | 55.22ms | 2.5× | 22.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 18.08ms | 32.93ms | 1.8× | 20.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 19.75ms | 42.26ms | 2.1× | 15.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 22.99ms | 45.57ms | 2.0× | 30.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 18.31ms | 36.35ms | 2.0× | 21.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 23.57ms | 48.33ms | 2.1× | 16.6% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 36.22ms | 38.93ms | 1.1× | 1.5% | PASS |
| mem_reads | `oltp_range_select` | 17.37ms | 17.09ms | 1.0× | 2.4% | PASS |
| mem_reads | `oltp_sum_range` | 15.76ms | 16.91ms | 1.1× | 2.1% | PASS |
| mem_reads | `oltp_order_range` | 3.27ms | 3.50ms | 1.1× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 4.31ms | 4.61ms | 1.1× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 4.07ms | 6.50ms | 1.6× | 2.1% | PASS |
| mem_reads | `select_random_points` | 23.70ms | 22.42ms | 0.9× | 3.6% | PASS |
| mem_reads | `select_random_ranges` | 6.92ms | 6.87ms | 1.0× | 2.0% | PASS |
| mem_reads | `covering_index_scan` | 7.83ms | 12.32ms | 1.6× | 1.1% | PASS |
| mem_reads | `groupby_scan` | 34.47ms | 36.08ms | 1.0× | 0.8% | PASS |
| mem_reads | `index_join` | 10.97ms | 10.46ms | 1.0× | 3.8% | PASS |
| mem_reads | `index_join_scan` | 3.80ms | 6.41ms | 1.7× | 3.1% | PASS |
| mem_reads | `types_table_scan` | 1.26s | 997.01ms | 0.8× | 0.7% | PASS |
| mem_reads | `table_scan` | 1.47s | 1.14s | 0.8× | 0.6% | PASS |
| mem_reads | `oltp_read_only` | 146.11ms | 151.89ms | 1.0× | 1.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 242.59ms | 345.74ms | 1.4× | 1.2% | PASS |
| mem_writes | `oltp_insert` | 18.30ms | 39.49ms | 2.2× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 70.07ms | 145.63ms | 2.1× | 2.2% | PASS |
| mem_writes | `oltp_update_non_index` | 50.66ms | 87.62ms | 1.7× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 55.98ms | 104.69ms | 1.9× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 28.96ms | 62.06ms | 2.1× | 1.8% | PASS |
| mem_writes | `types_delete_insert` | 39.44ms | 53.38ms | 1.4× | 1.5% | PASS |
| mem_writes | `oltp_read_write` | 101.17ms | 147.68ms | 1.5× | 1.6% | PASS |
| file_reads | `oltp_point_select` | 103.54ms | 56.23ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 24.22ms | 18.78ms | 0.8× | 1.8% | PASS |
| file_reads | `oltp_sum_range` | 22.88ms | 18.61ms | 0.8× | 1.7% | PASS |
| file_reads | `oltp_order_range` | 4.17ms | 3.78ms | 0.9× | 1.3% | PASS |
| file_reads | `oltp_distinct_range` | 5.17ms | 4.87ms | 0.9× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 11.00ms | 8.44ms | 0.8× | 1.7% | PASS |
| file_reads | `select_random_points` | 32.73ms | 24.72ms | 0.8× | 3.2% | PASS |
| file_reads | `select_random_ranges` | 14.09ms | 8.82ms | 0.6× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 15.14ms | 14.33ms | 0.9× | 1.1% | PASS |
| file_reads | `groupby_scan` | 35.26ms | 36.36ms | 1.0× | 1.0% | PASS |
| file_reads | `index_join` | 15.39ms | 11.65ms | 0.8× | 2.9% | PASS |
| file_reads | `index_join_scan` | 4.88ms | 6.97ms | 1.4× | 2.1% | PASS |
| file_reads | `types_table_scan` | 1.25s | 993.72ms | 0.8× | 0.8% | PASS |
| file_reads | `table_scan` | 1.38s | 1.11s | 0.8× | 1.9% | PASS |
| file_reads | `oltp_read_only` | 243.60ms | 178.01ms | 0.7× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 268.82ms | 363.48ms | 1.4× | 0.8% | PASS |
| file_writes | `oltp_insert` | 26.89ms | 45.26ms | 1.7× | 2.8% | PASS |
| file_writes | `oltp_update_index` | 129.74ms | 162.88ms | 1.3× | 7.0% | PASS |
| file_writes | `oltp_update_non_index` | 115.80ms | 103.94ms | 0.9× | 12.5% | PASS |
| file_writes | `oltp_delete_insert` | 101.31ms | 121.98ms | 1.2× | 2.5% | PASS |
| file_writes | `oltp_write_only` | 84.65ms | 76.37ms | 0.9× | 11.6% | PASS |
| file_writes | `types_delete_insert` | 76.14ms | 66.04ms | 0.9× | 1.9% | PASS |
| file_writes | `oltp_read_write` | 167.94ms | 163.36ms | 1.0× | 6.7% | PASS |
| ac_reads | `oltp_point_select` | 60.70ms | 56.76ms | 0.9× | 1.9% | PASS |
| ac_reads | `oltp_range_select` | 19.92ms | 18.89ms | 0.9× | 2.4% | PASS |
| ac_reads | `oltp_sum_range` | 18.23ms | 18.68ms | 1.0× | 2.0% | PASS |
| ac_reads | `oltp_order_range` | 3.71ms | 3.76ms | 1.0× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 4.75ms | 4.88ms | 1.0× | 1.4% | PASS |
| ac_reads | `oltp_index_scan` | 6.67ms | 8.43ms | 1.3× | 1.6% | PASS |
| ac_reads | `select_random_points` | 27.09ms | 24.69ms | 0.9× | 3.5% | PASS |
| ac_reads | `select_random_ranges` | 9.39ms | 8.69ms | 0.9× | 1.6% | PASS |
| ac_reads | `covering_index_scan` | 10.55ms | 14.26ms | 1.4× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 34.63ms | 36.44ms | 1.1× | 0.8% | PASS |
| ac_reads | `index_join` | 13.13ms | 11.70ms | 0.9× | 1.4% | PASS |
| ac_reads | `index_join_scan` | 4.33ms | 6.83ms | 1.6× | 2.4% | PASS |
| ac_reads | `types_table_scan` | 1.17s | 965.65ms | 0.8× | 1.6% | PASS |
| ac_reads | `table_scan` | 1.44s | 1.12s | 0.8× | 1.9% | PASS |
| ac_reads | `oltp_read_only` | 177.21ms | 178.13ms | 1.0× | 1.5% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.37ms | 34.87ms | 1.5× | 5.1% | PASS |
| ac_writes | `oltp_insert_ac` | 26.65ms | 46.11ms | 1.7× | 6.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.40ms | 68.44ms | 2.6× | 5.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 23.15ms | 42.25ms | 1.8× | 7.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 26.47ms | 57.30ms | 2.2× | 5.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 25.83ms | 54.91ms | 2.1× | 5.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 24.44ms | 42.81ms | 1.8× | 7.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 31.50ms | 62.75ms | 2.0× | 3.4% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.19ms | 23.94ms | 1.0× | 1.1% | PASS |
| mem_reads | `oltp_range_select` | 11.27ms | 11.86ms | 1.1× | 1.1% | PASS |
| mem_reads | `oltp_sum_range` | 11.27ms | 11.40ms | 1.0× | 0.9% | PASS |
| mem_reads | `oltp_order_range` | 2.35ms | 2.52ms | 1.1× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 3.00ms | 3.21ms | 1.1× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.91ms | 4.70ms | 1.6× | 1.6% | PASS |
| mem_reads | `select_random_points` | 17.36ms | 16.56ms | 1.0× | 1.4% | PASS |
| mem_reads | `select_random_ranges` | 4.68ms | 4.50ms | 1.0× | 1.1% | PASS |
| mem_reads | `covering_index_scan` | 4.95ms | 7.61ms | 1.5× | 0.6% | PASS |
| mem_reads | `groupby_scan` | 23.21ms | 25.02ms | 1.1× | 0.5% | PASS |
| mem_reads | `index_join` | 9.44ms | 8.38ms | 0.9× | 0.9% | PASS |
| mem_reads | `index_join_scan` | 2.73ms | 5.53ms | 2.0× | 1.7% | PASS |
| mem_reads | `types_table_scan` | 766.27ms | 628.08ms | 0.8× | 0.4% | PASS |
| mem_reads | `table_scan` | 851.76ms | 691.44ms | 0.8× | 1.2% | PASS |
| mem_reads | `oltp_read_only` | 91.87ms | 97.90ms | 1.1× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 145.39ms | 200.02ms | 1.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 11.88ms | 24.50ms | 2.1× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 46.38ms | 92.70ms | 2.0× | 0.9% | PASS |
| mem_writes | `oltp_update_non_index` | 33.17ms | 54.24ms | 1.6× | 1.1% | PASS |
| mem_writes | `oltp_delete_insert` | 38.04ms | 68.59ms | 1.8× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 19.69ms | 38.76ms | 2.0× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 26.29ms | 32.62ms | 1.2× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 64.47ms | 91.58ms | 1.4× | 0.7% | PASS |
| file_reads | `oltp_point_select` | 46.12ms | 29.27ms | 0.6× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 13.92ms | 12.71ms | 0.9× | 1.3% | PASS |
| file_reads | `oltp_sum_range` | 13.57ms | 12.12ms | 0.9× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 2.58ms | 2.61ms | 1.0× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.22ms | 3.28ms | 1.0× | 0.8% | PASS |
| file_reads | `oltp_index_scan` | 5.03ms | 5.26ms | 1.0× | 1.7% | PASS |
| file_reads | `select_random_points` | 20.19ms | 17.18ms | 0.9× | 1.2% | PASS |
| file_reads | `select_random_ranges` | 6.78ms | 4.94ms | 0.7× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 7.04ms | 8.08ms | 1.1× | 0.7% | PASS |
| file_reads | `groupby_scan` | 23.30ms | 25.14ms | 1.1× | 0.5% | PASS |
| file_reads | `index_join` | 10.71ms | 8.61ms | 0.8× | 2.5% | PASS |
| file_reads | `index_join_scan` | 2.98ms | 5.58ms | 1.9× | 2.7% | PASS |
| file_reads | `types_table_scan` | 766.11ms | 629.35ms | 0.8× | 0.3% | PASS |
| file_reads | `table_scan` | 867.25ms | 691.77ms | 0.8× | 0.5% | PASS |
| file_reads | `oltp_read_only` | 119.06ms | 103.69ms | 0.9× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 156.59ms | 208.90ms | 1.3× | 0.9% | PASS |
| file_writes | `oltp_insert` | 15.16ms | 27.85ms | 1.8× | 2.0% | PASS |
| file_writes | `oltp_update_index` | 60.87ms | 101.88ms | 1.7× | 1.6% | PASS |
| file_writes | `oltp_update_non_index` | 47.18ms | 64.67ms | 1.4× | 2.1% | PASS |
| file_writes | `oltp_delete_insert` | 53.34ms | 77.85ms | 1.5× | 1.3% | PASS |
| file_writes | `oltp_write_only` | 33.26ms | 48.06ms | 1.4× | 1.7% | PASS |
| file_writes | `types_delete_insert` | 38.48ms | 39.17ms | 1.0× | 2.2% | PASS |
| file_writes | `oltp_read_write` | 81.30ms | 103.26ms | 1.3× | 1.2% | PASS |
| ac_reads | `oltp_point_select` | 32.20ms | 29.48ms | 0.9× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 12.71ms | 12.74ms | 1.0× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 12.60ms | 12.16ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_order_range` | 2.52ms | 2.64ms | 1.0× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 3.19ms | 3.35ms | 1.1× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 3.83ms | 5.32ms | 1.4× | 1.5% | PASS |
| ac_reads | `select_random_points` | 19.49ms | 17.50ms | 0.9× | 1.6% | PASS |
| ac_reads | `select_random_ranges` | 5.71ms | 5.10ms | 0.9× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 5.80ms | 8.21ms | 1.4× | 0.7% | PASS |
| ac_reads | `groupby_scan` | 23.38ms | 25.41ms | 1.1× | 0.5% | PASS |
| ac_reads | `index_join` | 10.51ms | 8.79ms | 0.8× | 1.6% | PASS |
| ac_reads | `index_join_scan` | 3.03ms | 5.86ms | 1.9× | 1.8% | PASS |
| ac_reads | `types_table_scan` | 774.26ms | 630.21ms | 0.8× | 0.7% | PASS |
| ac_reads | `table_scan` | 871.00ms | 691.89ms | 0.8× | 0.6% | PASS |
| ac_reads | `oltp_read_only` | 99.76ms | 102.46ms | 1.0× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.05ms | 12.52ms | 1.4× | 1.8% | PASS |
| ac_writes | `oltp_insert_ac` | 10.54ms | 23.23ms | 2.2× | 3.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.58ms | 31.88ms | 3.0× | 2.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.88ms | 16.70ms | 1.9× | 2.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.04ms | 24.12ms | 2.4× | 2.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.15ms | 23.44ms | 2.3× | 2.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.32ms | 17.07ms | 1.8× | 2.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.63ms | 28.16ms | 2.1× | 1.7% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.84ms | 24.66ms | 1.1× | 1.2% | PASS |
| mem_reads | `oltp_range_select` | 14.24ms | 16.49ms | 1.2× | 0.9% | PASS |
| mem_reads | `oltp_sum_range` | 13.91ms | 15.42ms | 1.1× | 0.9% | PASS |
| mem_reads | `oltp_order_range` | 2.69ms | 2.98ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_distinct_range` | 3.35ms | 3.70ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.27ms | 4.51ms | 1.4× | 1.8% | PASS |
| mem_reads | `select_random_points` | 20.92ms | 21.73ms | 1.0× | 1.0% | PASS |
| mem_reads | `select_random_ranges` | 5.18ms | 6.06ms | 1.2× | 1.2% | PASS |
| mem_reads | `covering_index_scan` | 4.91ms | 7.44ms | 1.5× | 0.8% | PASS |
| mem_reads | `groupby_scan` | 24.38ms | 28.35ms | 1.2× | 0.4% | PASS |
| mem_reads | `index_join` | 5.90ms | 8.41ms | 1.4× | 0.8% | PASS |
| mem_reads | `index_join_scan` | 2.94ms | 5.02ms | 1.7× | 2.6% | PASS |
| mem_reads | `types_table_scan` | 774.50ms | 613.67ms | 0.8× | 0.5% | PASS |
| mem_reads | `table_scan` | 906.45ms | 688.06ms | 0.8× | 3.8% | PASS |
| mem_reads | `oltp_read_only` | 101.11ms | 116.71ms | 1.2× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 150.95ms | 194.17ms | 1.3× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 12.43ms | 21.22ms | 1.7× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 45.78ms | 81.40ms | 1.8× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 33.32ms | 51.38ms | 1.5× | 1.2% | PASS |
| mem_writes | `oltp_delete_insert` | 34.61ms | 60.92ms | 1.8× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 18.95ms | 35.35ms | 1.9× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 21.51ms | 31.12ms | 1.4× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 65.79ms | 96.91ms | 1.5× | 0.9% | PASS |
| file_reads | `oltp_point_select` | 41.94ms | 28.96ms | 0.7× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 16.10ms | 16.93ms | 1.1× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 15.54ms | 15.77ms | 1.0× | 0.8% | PASS |
| file_reads | `oltp_order_range` | 2.81ms | 3.00ms | 1.1× | 0.8% | PASS |
| file_reads | `oltp_distinct_range` | 3.47ms | 3.71ms | 1.1× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 5.34ms | 4.95ms | 0.9× | 1.2% | PASS |
| file_reads | `select_random_points` | 22.97ms | 22.15ms | 1.0× | 0.8% | PASS |
| file_reads | `select_random_ranges` | 7.25ms | 6.54ms | 0.9× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 6.99ms | 7.83ms | 1.1× | 0.6% | PASS |
| file_reads | `groupby_scan` | 24.44ms | 28.33ms | 1.2× | 0.4% | PASS |
| file_reads | `index_join` | 6.90ms | 8.18ms | 1.2× | 1.3% | PASS |
| file_reads | `index_join_scan` | 3.10ms | 5.04ms | 1.6× | 1.5% | PASS |
| file_reads | `types_table_scan` | 766.80ms | 608.03ms | 0.8× | 0.3% | PASS |
| file_reads | `table_scan` | 895.62ms | 684.55ms | 0.8× | 1.8% | PASS |
| file_reads | `oltp_read_only` | 123.84ms | 121.63ms | 1.0× | 0.5% | PASS |
| file_writes | `oltp_bulk_insert` | 160.50ms | 199.56ms | 1.2× | 1.0% | PASS |
| file_writes | `oltp_insert` | 15.72ms | 24.14ms | 1.5× | 1.0% | PASS |
| file_writes | `oltp_update_index` | 58.36ms | 85.83ms | 1.5× | 2.0% | PASS |
| file_writes | `oltp_update_non_index` | 44.41ms | 55.38ms | 1.2× | 2.0% | PASS |
| file_writes | `oltp_delete_insert` | 44.91ms | 63.64ms | 1.4× | 2.3% | PASS |
| file_writes | `oltp_write_only` | 27.64ms | 39.28ms | 1.4× | 2.5% | PASS |
| file_writes | `types_delete_insert` | 28.41ms | 34.79ms | 1.2× | 2.0% | PASS |
| file_writes | `oltp_read_write` | 74.57ms | 100.25ms | 1.3× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 27.79ms | 28.29ms | 1.0× | 0.6% | PASS |
| ac_reads | `oltp_range_select` | 14.11ms | 16.65ms | 1.2× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 13.48ms | 15.56ms | 1.2× | 2.2% | PASS |
| ac_reads | `oltp_order_range` | 2.59ms | 2.93ms | 1.1× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 3.25ms | 3.64ms | 1.1× | 1.4% | PASS |
| ac_reads | `oltp_index_scan` | 3.69ms | 4.41ms | 1.2× | 2.3% | PASS |
| ac_reads | `select_random_points` | 20.71ms | 21.45ms | 1.0× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 5.68ms | 6.25ms | 1.1× | 1.0% | PASS |
| ac_reads | `covering_index_scan` | 5.58ms | 7.76ms | 1.4× | 0.4% | PASS |
| ac_reads | `groupby_scan` | 24.31ms | 28.33ms | 1.2× | 0.5% | PASS |
| ac_reads | `index_join` | 6.36ms | 8.29ms | 1.3× | 1.1% | PASS |
| ac_reads | `index_join_scan` | 3.05ms | 5.05ms | 1.7× | 1.5% | PASS |
| ac_reads | `types_table_scan` | 766.41ms | 608.90ms | 0.8× | 0.3% | PASS |
| ac_reads | `table_scan` | 898.26ms | 685.77ms | 0.8× | 1.2% | PASS |
| ac_reads | `oltp_read_only` | 105.30ms | 121.79ms | 1.2× | 0.5% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.56ms | 12.36ms | 1.4× | 1.3% | PASS |
| ac_writes | `oltp_insert_ac` | 9.50ms | 20.19ms | 2.1× | 1.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.15ms | 27.34ms | 2.7× | 1.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.72ms | 15.82ms | 1.8× | 1.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.36ms | 21.67ms | 2.3× | 1.1% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.48ms | 21.06ms | 2.2× | 1.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.32ms | 16.19ms | 1.9× | 0.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.51ms | 26.21ms | 2.1× | 1.6% | PASS |

</details>

</details>

## Version-control latency

Wall time: 19m 11s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 27.93ms | 38.00ms | 73.5% | 2.5% | PASS |
| `status_dirty_many_tables` | 51.38ms | 42.00ms | 122.3% | 2.1% | FAIL |
| `diff_regular_working_one_table` | 26.57ms | 33.00ms | 80.5% | 2.4% | PASS |
| `diff_regular_working_many_tables` | 48.78ms | 50.00ms | 97.6% | 2.8% | PASS |
| `diff_stat_working_many_tables` | 48.18ms | 48.00ms | 100.4% | 1.8% | FAIL |
| `diff_schema_working_many_tables` | 49.49ms | 48.00ms | 103.1% | 2.0% | FAIL |
| `branch_list_many_branches` | 18.84ms | 25.00ms | 75.4% | 2.8% | PASS |
| `branch_create_delete` | 20.93ms | 27.00ms | 77.5% | 2.0% | PASS |
| `at_literal_deep_history` | 20.33ms | 28.00ms | 72.6% | 2.5% | PASS |
| `diff_literal_deep_history` | 20.11ms | 28.00ms | 71.8% | 2.6% | PASS |
| `history_literal_deep_history` | 21.01ms | 30.00ms | 70.0% | 2.9% | PASS |
| `checkout_branch_clean` | 27.67ms | 43.00ms | 64.3% | 2.8% | PASS |
| `merge_data_no_conflicts` | 22.73ms | 33.00ms | 68.9% | 3.1% | PASS |
| `merge_data_secondary_index` | 782.52ms | 944.00ms | 82.9% | 1.5% | PASS |
| `merge_schema_no_conflicts` | 18.52ms | 24.00ms | 77.2% | 2.2% | PASS |
| `merge_data_conflicts` | 25.83ms | 33.00ms | 78.3% | 3.0% | PASS |
| `merge_data_conflicts_with_resolve` | 27.82ms | 34.00ms | 81.8% | 3.0% | PASS |

Version-control ceiling result: **FAIL**.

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

candidate: 887a0bb.

Fixture file bytes: base 107,968,301; delta 115,879,032.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 483.563 | 411.217–542.248 | 37.809 | 206.80 | 107968301 |
| push_initial | candidate | 728.762 | 717.648–753.563 | 343.767 | 137.22 | 107956807 |
| clone_initial | candidate | 655.207 | 648.993–670.219 | 290.875 | 152.62 | 108475105 |
| push_noop | candidate | 0.738 | 0.625–0.847 | 0.228 | — | 0 |
| fetch_noop | candidate | 0.101 | 0.093–0.132 | 0.104 | — | 0 |
| push_incremental | candidate | 69.918 | 62.823–78.210 | 49.764 | 14.30 | 7909775 |
| fetch_incremental | candidate | 76.644 | 74.350–78.359 | 58.768 | 13.05 | 7910084 |
| pull_fast_forward | candidate | 76.378 | 71.723–80.044 | 59.638 | 13.09 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 90.53 | 175.487 | 108.763 | 18329 | 2066 |
| clone_initial | candidate | 92.36 | 110.421 | 110.833 | 3037 | 2353 |
| push_noop | candidate | 42.20 | 0.073 | 0.000 | 27 | 2 |
| fetch_noop | candidate | 42.20 | 0.068 | 0.000 | 22 | 0 |
| push_incremental | candidate | 42.20 | 10.743 | 7.910 | 1375 | 125 |
| fetch_incremental | candidate | 42.20 | 26.494 | 7.910 | 7016 | 124 |
| pull_fast_forward | candidate | 42.20 | 26.497 | 8.959 | 7032 | 142 |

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

candidate: 887a0bb.

Fixture file bytes: base 1,087,718,066; delta 1,103,525,194.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2648.209 | 2621.537–2649.452 | 388.145 | 377.61 | 1087718066 |
| push_initial | candidate | 8081.286 | 8003.378–8100.629 | 5849.294 | 123.74 | 1079566310 |
| clone_initial | candidate | 4938.525 | 4928.399–4967.439 | 4773.050 | 202.49 | 1102407396 |
| push_noop | candidate | 0.699 | 0.686–0.704 | 0.358 | — | 0 |
| fetch_noop | candidate | 0.182 | 0.159–0.189 | 0.184 | — | 0 |
| push_incremental | candidate | 285.145 | 284.104–294.700 | 281.533 | 3.51 | 15806003 |
| fetch_incremental | candidate | 298.253 | 297.434–300.239 | 293.732 | 3.35 | 15806513 |
| pull_fast_forward | candidate | 307.042 | 302.025–309.485 | 302.425 | 3.26 | 15807273 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 134.68 | 2091.396 | 1087.622 | 263380 | 20541 |
| clone_initial | candidate | 141.93 | 1123.346 | 1133.868 | 35294 | 32259 |
| push_noop | candidate | 44.98 | 0.078 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 44.98 | 0.069 | 0.000 | 22 | 0 |
| push_incremental | candidate | 56.27 | 46.452 | 15.928 | 10045 | 313 |
| fetch_incremental | candidate | 50.46 | 62.032 | 15.928 | 13844 | 313 |
| pull_fast_forward | candidate | 50.46 | 62.035 | 16.978 | 13860 | 331 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
