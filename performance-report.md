# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-11 23:29 UTC
>
> Commit: [`bdd43eb68c7a76f0bdd4aad886426719281e96a3`](https://github.com/dolthub/doltlite/commit/bdd43eb68c7a76f0bdd4aad886426719281e96a3)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/48888990645)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.47× | 1.2% | **PASS** |
| Writes | 0.65× | 1.0% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.42× | 1.4% | **PASS** |
| Writes | 0.63× | 2.4% | **PASS** |
| Autocommit writes | 1.53× | 2.0% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.49× | 1.2% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.46× | 1.2% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.47× | 1.9% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.47× | 1.1% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.65× | 1.2% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.68× | 0.9% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.67× | 1.1% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.63× | 1.0% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.42× | 1.4% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.42× | 1.4% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.43× | 1.4% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.42× | 1.1% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.64× | 2.2% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.63× | 1.9% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.65× | 3.4% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.61× | 2.3% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.47× | 1.7% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.45× | 1.6% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.47× | 1.7% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.46× | 1.3% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.55× | 1.5% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.51× | 2.0% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.55× | 2.0% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.51× | 1.8% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 16.25ms | 6.86ms | 0.4× | 1.2% | PASS |
| mem_reads | `oltp_range_select` | 8.24ms | 4.66ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_sum_range` | 7.47ms | 2.60ms | 0.3× | 1.0% | PASS |
| mem_reads | `oltp_order_range` | 2.02ms | 1.05ms | 0.5× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 2.66ms | 1.53ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 2.82ms | 1.72ms | 0.6× | 1.5% | PASS |
| mem_reads | `select_random_points` | 10.90ms | 6.25ms | 0.6× | 1.5% | PASS |
| mem_reads | `select_random_ranges` | 3.19ms | 1.34ms | 0.4× | 1.2% | PASS |
| mem_reads | `covering_index_scan` | 4.88ms | 1.26ms | 0.3× | 0.9% | PASS |
| mem_reads | `groupby_scan` | 20.98ms | 10.76ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 4.26ms | 2.84ms | 0.7× | 1.7% | PASS |
| mem_reads | `index_join_scan` | 2.37ms | 2.32ms | 1.0× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 763.84ms | 128.94ms | 0.2× | 0.7% | PASS |
| mem_reads | `table_scan` | 861.29ms | 142.36ms | 0.2× | 0.7% | PASS |
| mem_reads | `oltp_read_only` | 70.38ms | 36.40ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 107.97ms | 51.11ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 9.74ms | 5.67ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 34.72ms | 26.00ms | 0.7× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 22.38ms | 15.30ms | 0.7× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 31.60ms | 19.87ms | 0.6× | 0.8% | PASS |
| mem_writes | `oltp_write_only` | 15.19ms | 11.05ms | 0.7× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 16.14ms | 10.42ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 42.59ms | 30.21ms | 0.7× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 35.55ms | 10.00ms | 0.3× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 9.99ms | 4.96ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 9.36ms | 2.87ms | 0.3× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 2.21ms | 1.09ms | 0.5× | 2.4% | PASS |
| file_reads | `oltp_distinct_range` | 2.89ms | 1.59ms | 0.5× | 2.3% | PASS |
| file_reads | `oltp_index_scan` | 4.93ms | 2.00ms | 0.4× | 1.6% | PASS |
| file_reads | `select_random_points` | 12.88ms | 6.40ms | 0.5× | 1.7% | PASS |
| file_reads | `select_random_ranges` | 5.18ms | 1.60ms | 0.3× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 6.99ms | 1.64ms | 0.2× | 0.9% | PASS |
| file_reads | `groupby_scan` | 21.18ms | 10.65ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 5.44ms | 3.10ms | 0.6× | 1.1% | PASS |
| file_reads | `index_join_scan` | 2.67ms | 2.31ms | 0.9× | 1.1% | PASS |
| file_reads | `types_table_scan` | 785.37ms | 129.19ms | 0.2× | 1.5% | PASS |
| file_reads | `table_scan` | 918.34ms | 142.92ms | 0.2× | 3.9% | PASS |
| file_reads | `oltp_read_only` | 99.67ms | 43.06ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 116.46ms | 62.89ms | 0.5× | 1.0% | PASS |
| file_writes | `oltp_insert` | 13.12ms | 8.16ms | 0.6× | 1.2% | PASS |
| file_writes | `oltp_update_index` | 50.70ms | 35.58ms | 0.7× | 2.6% | PASS |
| file_writes | `oltp_update_non_index` | 35.65ms | 22.66ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_delete_insert` | 42.57ms | 27.37ms | 0.6× | 2.0% | PASS |
| file_writes | `oltp_write_only` | 26.30ms | 17.06ms | 0.6× | 2.4% | PASS |
| file_writes | `types_delete_insert` | 24.58ms | 16.04ms | 0.7× | 2.8% | PASS |
| file_writes | `oltp_read_write` | 59.06ms | 38.41ms | 0.7× | 0.9% | PASS |
| ac_reads | `oltp_point_select` | 22.84ms | 10.40ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 9.55ms | 5.06ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 8.54ms | 2.99ms | 0.3× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 2.13ms | 1.11ms | 0.5× | 2.5% | PASS |
| ac_reads | `oltp_distinct_range` | 2.86ms | 1.59ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_index_scan` | 3.78ms | 2.04ms | 0.5× | 2.8% | PASS |
| ac_reads | `select_random_points` | 12.30ms | 6.59ms | 0.5× | 1.8% | PASS |
| ac_reads | `select_random_ranges` | 3.97ms | 1.60ms | 0.4× | 2.8% | PASS |
| ac_reads | `covering_index_scan` | 5.77ms | 1.67ms | 0.3× | 1.6% | PASS |
| ac_reads | `groupby_scan` | 21.06ms | 10.73ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 5.00ms | 3.26ms | 0.7× | 1.2% | PASS |
| ac_reads | `index_join_scan` | 2.65ms | 2.35ms | 0.9× | 1.8% | PASS |
| ac_reads | `types_table_scan` | 796.62ms | 129.78ms | 0.2× | 1.7% | PASS |
| ac_reads | `table_scan` | 980.92ms | 143.95ms | 0.1× | 4.6% | PASS |
| ac_reads | `oltp_read_only` | 86.84ms | 43.76ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.52ms | 10.67ms | 1.3× | 1.2% | PASS |
| ac_writes | `oltp_insert_ac` | 9.65ms | 14.43ms | 1.5× | 1.2% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.43ms | 18.64ms | 1.8× | 3.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.64ms | 12.62ms | 1.5× | 1.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.58ms | 16.25ms | 1.7× | 2.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.61ms | 15.65ms | 1.6× | 1.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.54ms | 13.47ms | 1.6× | 2.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.16ms | 17.89ms | 1.5× | 1.0% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 26.05ms | 9.33ms | 0.4× | 0.9% | PASS |
| mem_reads | `oltp_range_select` | 12.72ms | 6.46ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_sum_range` | 12.73ms | 3.59ms | 0.3× | 1.0% | PASS |
| mem_reads | `oltp_order_range` | 2.47ms | 1.24ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_distinct_range` | 3.12ms | 1.72ms | 0.6× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.92ms | 2.06ms | 0.7× | 1.4% | PASS |
| mem_reads | `select_random_points` | 18.89ms | 9.96ms | 0.5× | 1.3% | PASS |
| mem_reads | `select_random_ranges` | 4.92ms | 1.80ms | 0.4× | 2.2% | PASS |
| mem_reads | `covering_index_scan` | 4.95ms | 1.57ms | 0.3× | 1.8% | PASS |
| mem_reads | `groupby_scan` | 23.83ms | 12.13ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 9.82ms | 4.08ms | 0.4× | 1.9% | PASS |
| mem_reads | `index_join_scan` | 2.81ms | 3.08ms | 1.1× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 788.94ms | 136.26ms | 0.2× | 0.8% | PASS |
| mem_reads | `table_scan` | 912.77ms | 154.89ms | 0.2× | 3.7% | PASS |
| mem_reads | `oltp_read_only` | 97.63ms | 45.14ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 146.53ms | 75.75ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 11.59ms | 8.86ms | 0.8× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 48.27ms | 38.34ms | 0.8× | 0.9% | PASS |
| mem_writes | `oltp_update_non_index` | 34.62ms | 22.69ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_delete_insert` | 39.40ms | 26.40ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_write_only` | 20.27ms | 15.72ms | 0.8× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 27.27ms | 15.69ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 66.45ms | 43.28ms | 0.7× | 0.6% | PASS |
| file_reads | `oltp_point_select` | 45.89ms | 12.76ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 14.49ms | 6.86ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 14.39ms | 3.94ms | 0.3× | 1.2% | PASS |
| file_reads | `oltp_order_range` | 2.70ms | 1.30ms | 0.5× | 1.8% | PASS |
| file_reads | `oltp_distinct_range` | 3.38ms | 1.79ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_index_scan` | 5.02ms | 2.42ms | 0.5× | 1.6% | PASS |
| file_reads | `select_random_points` | 21.27ms | 10.35ms | 0.5× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 6.91ms | 2.15ms | 0.3× | 1.6% | PASS |
| file_reads | `covering_index_scan` | 7.07ms | 1.97ms | 0.3× | 0.9% | PASS |
| file_reads | `groupby_scan` | 23.85ms | 12.18ms | 0.5× | 0.6% | PASS |
| file_reads | `index_join` | 10.55ms | 3.98ms | 0.4× | 2.1% | PASS |
| file_reads | `index_join_scan` | 3.12ms | 3.17ms | 1.0× | 1.2% | PASS |
| file_reads | `types_table_scan` | 794.52ms | 137.42ms | 0.2× | 1.2% | PASS |
| file_reads | `table_scan` | 912.08ms | 155.05ms | 0.2× | 3.0% | PASS |
| file_reads | `oltp_read_only` | 132.73ms | 51.15ms | 0.4× | 1.4% | PASS |
| file_writes | `oltp_bulk_insert` | 162.49ms | 92.48ms | 0.6× | 1.3% | PASS |
| file_writes | `oltp_insert` | 15.64ms | 12.80ms | 0.8× | 1.8% | PASS |
| file_writes | `oltp_update_index` | 70.28ms | 50.67ms | 0.7× | 1.5% | PASS |
| file_writes | `oltp_update_non_index` | 50.89ms | 30.18ms | 0.6× | 2.9% | PASS |
| file_writes | `oltp_delete_insert` | 58.94ms | 34.47ms | 0.6× | 2.0% | PASS |
| file_writes | `oltp_write_only` | 35.73ms | 22.99ms | 0.6× | 3.9% | PASS |
| file_writes | `types_delete_insert` | 43.37ms | 21.85ms | 0.5× | 2.3% | PASS |
| file_writes | `oltp_read_write` | 82.21ms | 49.77ms | 0.6× | 1.2% | PASS |
| ac_reads | `oltp_point_select` | 32.65ms | 12.80ms | 0.4× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 13.43ms | 6.83ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 13.61ms | 3.97ms | 0.3× | 0.9% | PASS |
| ac_reads | `oltp_order_range` | 2.66ms | 1.31ms | 0.5× | 2.0% | PASS |
| ac_reads | `oltp_distinct_range` | 3.32ms | 1.79ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_index_scan` | 3.83ms | 2.42ms | 0.6× | 1.7% | PASS |
| ac_reads | `select_random_points` | 20.88ms | 10.48ms | 0.5× | 1.6% | PASS |
| ac_reads | `select_random_ranges` | 5.96ms | 2.19ms | 0.4× | 2.2% | PASS |
| ac_reads | `covering_index_scan` | 5.83ms | 2.01ms | 0.3× | 1.7% | PASS |
| ac_reads | `groupby_scan` | 23.76ms | 12.13ms | 0.5× | 0.5% | PASS |
| ac_reads | `index_join` | 10.64ms | 4.44ms | 0.4× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 3.15ms | 3.24ms | 1.0× | 1.5% | PASS |
| ac_reads | `types_table_scan` | 813.98ms | 137.67ms | 0.2× | 3.2% | PASS |
| ac_reads | `table_scan` | 936.33ms | 155.29ms | 0.2× | 5.1% | PASS |
| ac_reads | `oltp_read_only` | 118.09ms | 52.38ms | 0.4× | 1.3% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.41ms | 10.85ms | 1.2× | 1.0% | PASS |
| ac_writes | `oltp_insert_ac` | 10.99ms | 14.72ms | 1.3× | 2.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 11.44ms | 20.44ms | 1.8× | 3.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.24ms | 13.33ms | 1.4× | 2.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.61ms | 18.74ms | 1.8× | 2.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.43ms | 17.73ms | 1.7× | 2.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.62ms | 14.15ms | 1.5× | 1.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 14.26ms | 20.72ms | 1.5× | 2.6% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.71ms | 9.01ms | 0.4× | 1.7% | PASS |
| mem_reads | `oltp_range_select` | 11.36ms | 6.18ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 11.32ms | 3.49ms | 0.3× | 2.8% | PASS |
| mem_reads | `oltp_order_range` | 2.35ms | 1.20ms | 0.5× | 1.9% | PASS |
| mem_reads | `oltp_distinct_range` | 3.01ms | 1.66ms | 0.5× | 1.7% | PASS |
| mem_reads | `oltp_index_scan` | 2.85ms | 1.85ms | 0.7× | 7.5% | PASS |
| mem_reads | `select_random_points` | 16.89ms | 8.73ms | 0.5× | 4.6% | PASS |
| mem_reads | `select_random_ranges` | 4.65ms | 1.80ms | 0.4× | 3.6% | PASS |
| mem_reads | `covering_index_scan` | 4.93ms | 1.52ms | 0.3× | 4.8% | PASS |
| mem_reads | `groupby_scan` | 22.99ms | 11.63ms | 0.5× | 1.2% | PASS |
| mem_reads | `index_join` | 9.34ms | 3.85ms | 0.4× | 2.3% | PASS |
| mem_reads | `index_join_scan` | 2.66ms | 3.07ms | 1.2× | 4.6% | PASS |
| mem_reads | `types_table_scan` | 772.93ms | 135.17ms | 0.2× | 0.4% | PASS |
| mem_reads | `table_scan` | 875.39ms | 152.74ms | 0.2× | 0.9% | PASS |
| mem_reads | `oltp_read_only` | 90.60ms | 43.30ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 144.42ms | 72.82ms | 0.5× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 11.71ms | 8.58ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 44.67ms | 33.59ms | 0.8× | 1.8% | PASS |
| mem_writes | `oltp_update_non_index` | 30.87ms | 19.09ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 35.43ms | 23.88ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 17.30ms | 13.60ms | 0.8× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 25.27ms | 15.01ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_read_write` | 60.90ms | 39.60ms | 0.7× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 44.47ms | 11.62ms | 0.3× | 2.0% | PASS |
| file_reads | `oltp_range_select` | 12.65ms | 6.41ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 12.96ms | 3.81ms | 0.3× | 1.6% | PASS |
| file_reads | `oltp_order_range` | 2.62ms | 1.28ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.36ms | 1.82ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 5.08ms | 2.57ms | 0.5× | 3.2% | PASS |
| file_reads | `select_random_points` | 20.03ms | 10.01ms | 0.5× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 6.65ms | 2.13ms | 0.3× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 7.07ms | 2.14ms | 0.3× | 2.8% | PASS |
| file_reads | `groupby_scan` | 23.32ms | 11.92ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 10.01ms | 3.90ms | 0.4× | 1.9% | PASS |
| file_reads | `index_join_scan` | 2.73ms | 2.96ms | 1.1× | 3.6% | PASS |
| file_reads | `types_table_scan` | 768.12ms | 136.22ms | 0.2× | 0.5% | PASS |
| file_reads | `table_scan` | 870.11ms | 153.42ms | 0.2× | 1.0% | PASS |
| file_reads | `oltp_read_only` | 118.12ms | 48.46ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 158.23ms | 88.56ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_insert` | 15.39ms | 12.84ms | 0.8× | 3.3% | PASS |
| file_writes | `oltp_update_index` | 59.85ms | 44.72ms | 0.7× | 2.6% | PASS |
| file_writes | `oltp_update_non_index` | 45.28ms | 27.09ms | 0.6× | 4.2% | PASS |
| file_writes | `oltp_delete_insert` | 58.37ms | 36.56ms | 0.6× | 2.7% | PASS |
| file_writes | `oltp_write_only` | 33.18ms | 21.13ms | 0.6× | 4.5% | PASS |
| file_writes | `types_delete_insert` | 39.17ms | 20.56ms | 0.5× | 3.5% | PASS |
| file_writes | `oltp_read_write` | 85.25ms | 51.86ms | 0.6× | 4.1% | PASS |
| ac_reads | `oltp_point_select` | 32.06ms | 12.57ms | 0.4× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 12.60ms | 6.84ms | 0.5× | 2.3% | PASS |
| ac_reads | `oltp_sum_range` | 11.44ms | 3.70ms | 0.3× | 2.2% | PASS |
| ac_reads | `oltp_order_range` | 2.40ms | 1.22ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_distinct_range` | 3.04ms | 1.69ms | 0.6× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 3.88ms | 2.54ms | 0.7× | 2.6% | PASS |
| ac_reads | `select_random_points` | 18.34ms | 9.76ms | 0.5× | 1.7% | PASS |
| ac_reads | `select_random_ranges` | 5.44ms | 2.15ms | 0.4× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 5.64ms | 1.90ms | 0.3× | 1.9% | PASS |
| ac_reads | `groupby_scan` | 22.96ms | 11.77ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 9.77ms | 4.11ms | 0.4× | 1.7% | PASS |
| ac_reads | `index_join_scan` | 2.80ms | 3.13ms | 1.1× | 3.4% | PASS |
| ac_reads | `types_table_scan` | 768.04ms | 136.09ms | 0.2× | 0.4% | PASS |
| ac_reads | `table_scan` | 871.34ms | 154.26ms | 0.2× | 0.6% | PASS |
| ac_reads | `oltp_read_only` | 110.47ms | 50.30ms | 0.5× | 3.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.22ms | 10.50ms | 1.1× | 1.5% | PASS |
| ac_writes | `oltp_insert_ac` | 10.43ms | 16.31ms | 1.6× | 2.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.63ms | 20.29ms | 1.9× | 2.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.76ms | 12.75ms | 1.5× | 1.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.12ms | 17.77ms | 1.8× | 2.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.95ms | 16.64ms | 1.7× | 2.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.27ms | 13.71ms | 1.5× | 2.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.17ms | 18.82ms | 1.4× | 1.9% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 22.22ms | 8.19ms | 0.4× | 1.1% | PASS |
| mem_reads | `oltp_range_select` | 14.51ms | 9.32ms | 0.6× | 0.8% | PASS |
| mem_reads | `oltp_sum_range` | 13.95ms | 3.08ms | 0.2× | 1.3% | PASS |
| mem_reads | `oltp_order_range` | 2.67ms | 1.54ms | 0.6× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.35ms | 2.02ms | 0.6× | 0.8% | PASS |
| mem_reads | `oltp_index_scan` | 3.27ms | 2.02ms | 0.6× | 1.1% | PASS |
| mem_reads | `select_random_points` | 21.31ms | 9.03ms | 0.4× | 0.8% | PASS |
| mem_reads | `select_random_ranges` | 5.22ms | 1.63ms | 0.3× | 1.5% | PASS |
| mem_reads | `covering_index_scan` | 4.90ms | 1.42ms | 0.3× | 1.1% | PASS |
| mem_reads | `groupby_scan` | 24.65ms | 14.53ms | 0.6× | 0.6% | PASS |
| mem_reads | `index_join` | 5.89ms | 3.58ms | 0.6× | 1.6% | PASS |
| mem_reads | `index_join_scan` | 2.92ms | 2.79ms | 1.0× | 1.1% | PASS |
| mem_reads | `types_table_scan` | 774.65ms | 134.12ms | 0.2× | 0.6% | PASS |
| mem_reads | `table_scan` | 913.87ms | 149.36ms | 0.2× | 5.1% | PASS |
| mem_reads | `oltp_read_only` | 102.33ms | 52.73ms | 0.5× | 1.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 151.27ms | 67.04ms | 0.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 12.40ms | 7.40ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_update_index` | 46.46ms | 32.12ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 34.36ms | 20.14ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_delete_insert` | 34.70ms | 22.94ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 18.94ms | 13.47ms | 0.7× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 21.63ms | 14.72ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_read_write` | 66.52ms | 42.29ms | 0.6× | 0.9% | PASS |
| file_reads | `oltp_point_select` | 42.47ms | 11.40ms | 0.3× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 16.37ms | 9.61ms | 0.6× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 15.62ms | 3.37ms | 0.2× | 1.1% | PASS |
| file_reads | `oltp_order_range` | 2.86ms | 1.56ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.57ms | 2.05ms | 0.6× | 1.4% | PASS |
| file_reads | `oltp_index_scan` | 5.36ms | 2.23ms | 0.4× | 1.3% | PASS |
| file_reads | `select_random_points` | 23.27ms | 9.27ms | 0.4× | 1.1% | PASS |
| file_reads | `select_random_ranges` | 7.33ms | 1.93ms | 0.3× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 7.05ms | 1.73ms | 0.2× | 1.1% | PASS |
| file_reads | `groupby_scan` | 24.90ms | 14.54ms | 0.6× | 0.7% | PASS |
| file_reads | `index_join` | 7.10ms | 3.63ms | 0.5× | 1.8% | PASS |
| file_reads | `index_join_scan` | 3.20ms | 2.75ms | 0.9× | 1.4% | PASS |
| file_reads | `types_table_scan` | 774.03ms | 135.28ms | 0.2× | 0.7% | PASS |
| file_reads | `table_scan` | 872.68ms | 150.81ms | 0.2× | 2.0% | PASS |
| file_reads | `oltp_read_only` | 134.06ms | 57.94ms | 0.4× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 161.99ms | 78.11ms | 0.5× | 0.8% | PASS |
| file_writes | `oltp_insert` | 16.05ms | 10.33ms | 0.6× | 4.3% | PASS |
| file_writes | `oltp_update_index` | 60.51ms | 40.22ms | 0.7× | 2.4% | PASS |
| file_writes | `oltp_update_non_index` | 45.40ms | 26.52ms | 0.6× | 4.5% | PASS |
| file_writes | `oltp_delete_insert` | 46.81ms | 29.69ms | 0.6× | 1.8% | PASS |
| file_writes | `oltp_write_only` | 30.01ms | 19.14ms | 0.6× | 2.3% | PASS |
| file_writes | `types_delete_insert` | 29.95ms | 19.53ms | 0.7× | 2.7% | PASS |
| file_writes | `oltp_read_write` | 80.45ms | 48.59ms | 0.6× | 1.7% | PASS |
| ac_reads | `oltp_point_select` | 29.63ms | 11.64ms | 0.4× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 15.68ms | 9.72ms | 0.6× | 0.8% | PASS |
| ac_reads | `oltp_sum_range` | 15.03ms | 3.47ms | 0.2× | 1.6% | PASS |
| ac_reads | `oltp_order_range` | 2.83ms | 1.58ms | 0.6× | 2.0% | PASS |
| ac_reads | `oltp_distinct_range` | 3.52ms | 2.07ms | 0.6× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 4.22ms | 2.28ms | 0.5× | 2.0% | PASS |
| ac_reads | `select_random_points` | 22.26ms | 9.43ms | 0.4× | 0.9% | PASS |
| ac_reads | `select_random_ranges` | 6.02ms | 1.95ms | 0.3× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 5.71ms | 1.76ms | 0.3× | 1.7% | PASS |
| ac_reads | `groupby_scan` | 24.87ms | 14.58ms | 0.6× | 0.6% | PASS |
| ac_reads | `index_join` | 6.44ms | 3.77ms | 0.6× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 3.16ms | 2.77ms | 0.9× | 1.8% | PASS |
| ac_reads | `types_table_scan` | 773.69ms | 135.20ms | 0.2× | 0.6% | PASS |
| ac_reads | `table_scan` | 903.02ms | 150.08ms | 0.2× | 2.2% | PASS |
| ac_reads | `oltp_read_only` | 107.73ms | 56.81ms | 0.5× | 0.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.73ms | 10.49ms | 1.2× | 1.7% | PASS |
| ac_writes | `oltp_insert_ac` | 9.79ms | 14.86ms | 1.5× | 1.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.46ms | 17.85ms | 1.7× | 1.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.91ms | 12.50ms | 1.4× | 1.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.87ms | 17.09ms | 1.7× | 3.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.68ms | 15.37ms | 1.6× | 1.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.56ms | 13.25ms | 1.5× | 2.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.18ms | 18.73ms | 1.4× | 2.8% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 3s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,622 | 1,680 | 1.04× | 2,241 | 1,927 | 0.86× |
| `orm` | 63 | 57 | 0.90× | 98 | 70 | 0.71× |
| `cte` | 66 | 59 | 0.89× | 61 | 59 | 0.97× |
| `json` | 294 | 288 | 0.98× | 574 | 502 | 0.87× |
| `fp` | 31 | 31 | 1.00× | 29 | 34 | 1.17× |
| `parsenumber` | 12 | 1 | 0.08× | 12 | 1 | 0.08× |
| `orindex` | 223 | 209 | 0.94× | 225 | 212 | 0.94× |
| `star` | 18 | 21 | 1.17× | 19 | 28 | 1.47× |
| `app` | 46 | 27 | 0.59× | 140 | 156 | 1.11× |
| **TOTAL** | **2,375** | **2,373** | **1.00×** | **3,399** | **2,989** | **0.88×** |

## Version-control latency

Wall time: 4m 14s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 16.14ms | 30.00ms | 53.8% | 0.8% | PASS |
| `status_dirty_many_tables` | 17.44ms | 29.00ms | 60.1% | 1.0% | PASS |
| `diff_regular_working_one_table` | 16.50ms | 28.00ms | 58.9% | 1.0% | PASS |
| `diff_regular_working_many_tables` | 17.12ms | 29.00ms | 59.0% | 0.7% | PASS |
| `diff_stat_working_many_tables` | 17.18ms | 29.00ms | 59.2% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 17.89ms | 30.00ms | 59.6% | 0.8% | PASS |
| `branch_list_many_branches` | 14.91ms | 21.00ms | 71.0% | 1.1% | PASS |
| `branch_create_delete` | 17.44ms | 26.00ms | 67.1% | 1.6% | PASS |
| `at_literal_deep_history` | 14.93ms | 25.00ms | 59.7% | 1.1% | PASS |
| `diff_literal_deep_history` | 14.97ms | 25.00ms | 59.9% | 0.6% | PASS |
| `history_literal_deep_history` | 15.27ms | 25.00ms | 61.1% | 0.9% | PASS |
| `checkout_branch_clean` | 16.07ms | 27.00ms | 59.5% | 1.4% | PASS |
| `merge_data_no_conflicts` | 17.34ms | 24.00ms | 72.3% | 0.8% | PASS |
| `merge_data_secondary_index` | 171.53ms | 321.00ms | 53.4% | 0.6% | PASS |
| `merge_schema_no_conflicts` | 14.81ms | 24.00ms | 61.7% | 1.2% | PASS |
| `merge_data_conflicts` | 19.25ms | 27.00ms | 71.3% | 0.5% | PASS |
| `merge_data_conflicts_with_resolve` | 20.88ms | 30.00ms | 69.6% | 0.9% | PASS |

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

candidate: bdd43eb.

Fixture file bytes: base 107,967,242; delta 115,939,859.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 48.778 | 47.217–64.222 | 44.171 | 2050.10 | 107967242 |
| push_initial | candidate | 162.533 | 159.190–166.920 | 159.818 | 615.26 | 107956976 |
| clone_initial | candidate | 161.572 | 160.055–170.313 | 158.220 | 618.92 | 108474990 |
| push_noop | candidate | 0.365 | 0.352–0.388 | 0.182 | — | 0 |
| fetch_noop | candidate | 0.066 | 0.063–0.076 | 0.067 | — | 0 |
| push_incremental | candidate | 31.364 | 30.816–33.258 | 29.552 | 31.88 | 7971492 |
| fetch_incremental | candidate | 35.435 | 35.073–36.613 | 33.821 | 28.22 | 7972002 |
| pull_fast_forward | candidate | 36.801 | 35.767–37.648 | 35.082 | 27.17 | 7972762 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.71 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.62 | 110.033 | 109.519 | 2298 | 1685 |
| push_noop | candidate | 46.57 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 46.57 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 46.57 | 9.960 | 7.972 | 691 | 125 |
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

candidate: bdd43eb.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 5716.495 | 5662.978–7352.889 | 305.981 | 174.93 | 1079662637 |
| push_initial | candidate | 5483.562 | 5470.722–5532.317 | 1590.091 | 182.36 | 1079566479 |
| clone_initial | candidate | 6937.876 | 6075.106–7137.902 | 1586.648 | 144.14 | 1102407281 |
| push_noop | candidate | 0.650 | 0.637–1.363 | 0.265 | — | 0 |
| fetch_noop | candidate | 0.101 | 0.093–0.110 | 0.103 | — | 0 |
| push_incremental | candidate | 220.360 | 203.542–250.289 | 147.293 | 4.54 | 15821583 |
| fetch_incremental | candidate | 352.064 | 346.382–359.501 | 276.356 | 2.84 | 15822093 |
| pull_fast_forward | candidate | 363.180 | 358.398–374.968 | 276.729 | 2.75 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 139.11 | 1102.455 | 1079.567 | 23132 | 16530 |
| clone_initial | candidate | 145.00 | 1102.487 | 1103.454 | 23189 | 16950 |
| push_noop | candidate | 49.67 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.67 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.65 | 30.684 | 15.822 | 4050 | 245 |
| fetch_incremental | candidate | 49.67 | 41.892 | 15.822 | 5942 | 245 |
| pull_fast_forward | candidate | 49.67 | 41.896 | 16.869 | 5958 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
