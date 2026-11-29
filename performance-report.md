# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-11-29 11:20 UTC
>
> Commit: [`42b4b678735a9b9abfecd0782daaa6b74612adba`](https://github.com/dolthub/doltlite/commit/42b4b678735a9b9abfecd0782daaa6b74612adba)
>
> Runner: ubuntu24 20261122.23.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/46247881527)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 1.14× | 1.2% | **PASS** |
| Writes | 1.66× | 1.0% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.92× | 1.3% | **PASS** |
| Writes | 1.34× | 1.5% | **PASS** |
| Autocommit writes | 2.04× | 3.8% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 1.16× | 1.5% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 1.09× | 1.4% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 1.12× | 1.1% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 1.20× | 1.1% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.66× | 0.9% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.65× | 1.2% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.69× | 0.8% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.66× | 1.1% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.85× | 1.4% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.94× | 1.3% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.95× | 1.1% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.93× | 1.3% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 1.25× | 1.6% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 1.38× | 1.8% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 1.43× | 1.5% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 1.31× | 1.3% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 1.08× | 1.4% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 1.05× | 1.1% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 1.06× | 1.0% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 1.15× | 1.2% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 2.01× | 6.3% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 2.09× | 1.5% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 2.09× | 2.9% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.97× | 4.2% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 23.56ms | 28.71ms | 1.2× | 1.5% | PASS |
| mem_reads | `oltp_range_select` | 9.95ms | 11.66ms | 1.2× | 2.8% | PASS |
| mem_reads | `oltp_sum_range` | 9.18ms | 10.99ms | 1.2× | 1.2% | PASS |
| mem_reads | `oltp_order_range` | 2.54ms | 2.79ms | 1.1× | 0.9% | PASS |
| mem_reads | `oltp_distinct_range` | 3.66ms | 3.88ms | 1.1× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.85ms | 5.24ms | 1.4× | 1.8% | PASS |
| mem_reads | `select_random_points` | 12.72ms | 11.42ms | 0.9× | 1.9% | PASS |
| mem_reads | `select_random_ranges` | 4.51ms | 5.00ms | 1.1× | 2.3% | PASS |
| mem_reads | `covering_index_scan` | 7.63ms | 11.49ms | 1.5× | 0.7% | PASS |
| mem_reads | `groupby_scan` | 29.81ms | 30.83ms | 1.0× | 1.0% | PASS |
| mem_reads | `index_join` | 5.76ms | 8.33ms | 1.4× | 1.4% | PASS |
| mem_reads | `index_join_scan` | 3.15ms | 5.34ms | 1.7× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 1.04s | 794.38ms | 0.8× | 1.1% | PASS |
| mem_reads | `table_scan` | 1.20s | 896.14ms | 0.7× | 2.2% | PASS |
| mem_reads | `oltp_read_only` | 106.66ms | 117.57ms | 1.1× | 2.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 184.66ms | 274.27ms | 1.5× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 15.34ms | 26.70ms | 1.7× | 1.1% | PASS |
| mem_writes | `oltp_update_index` | 49.27ms | 90.52ms | 1.8× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 33.54ms | 54.59ms | 1.6× | 0.9% | PASS |
| mem_writes | `oltp_delete_insert` | 43.46ms | 72.82ms | 1.7× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 21.15ms | 43.02ms | 2.0× | 0.9% | PASS |
| mem_writes | `types_delete_insert` | 24.56ms | 32.55ms | 1.3× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 66.86ms | 104.26ms | 1.6× | 0.9% | PASS |
| file_reads | `oltp_point_select` | 88.26ms | 46.03ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 16.70ms | 13.60ms | 0.8× | 1.6% | PASS |
| file_reads | `oltp_sum_range` | 15.48ms | 12.95ms | 0.8× | 1.8% | PASS |
| file_reads | `oltp_order_range` | 3.23ms | 3.05ms | 0.9× | 1.6% | PASS |
| file_reads | `oltp_distinct_range` | 4.42ms | 4.15ms | 0.9× | 1.4% | PASS |
| file_reads | `oltp_index_scan` | 10.35ms | 7.22ms | 0.7× | 1.4% | PASS |
| file_reads | `select_random_points` | 18.86ms | 13.26ms | 0.7× | 1.5% | PASS |
| file_reads | `select_random_ranges` | 10.95ms | 6.90ms | 0.6× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 14.43ms | 13.64ms | 0.9× | 1.0% | PASS |
| file_reads | `groupby_scan` | 30.46ms | 31.23ms | 1.0× | 0.8% | PASS |
| file_reads | `index_join` | 9.39ms | 9.65ms | 1.0× | 1.9% | PASS |
| file_reads | `index_join_scan` | 3.98ms | 5.58ms | 1.4× | 1.5% | PASS |
| file_reads | `types_table_scan` | 1.02s | 782.15ms | 0.8× | 0.6% | PASS |
| file_reads | `table_scan` | 1.14s | 886.68ms | 0.8× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 196.28ms | 141.60ms | 0.7× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 199.27ms | 286.22ms | 1.4× | 1.0% | PASS |
| file_writes | `oltp_insert` | 21.94ms | 29.90ms | 1.4× | 1.4% | PASS |
| file_writes | `oltp_update_index` | 73.70ms | 101.75ms | 1.4× | 1.0% | PASS |
| file_writes | `oltp_update_non_index` | 56.09ms | 61.54ms | 1.1× | 1.6% | PASS |
| file_writes | `oltp_delete_insert` | 67.48ms | 81.50ms | 1.2× | 1.9% | PASS |
| file_writes | `oltp_write_only` | 44.73ms | 54.66ms | 1.2× | 2.6% | PASS |
| file_writes | `types_delete_insert` | 39.85ms | 39.25ms | 1.0× | 1.9% | PASS |
| file_writes | `oltp_read_write` | 88.67ms | 115.58ms | 1.3× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 44.61ms | 45.63ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 12.67ms | 13.57ms | 1.1× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 11.76ms | 12.98ms | 1.1× | 1.5% | PASS |
| ac_reads | `oltp_order_range` | 2.93ms | 3.06ms | 1.0× | 2.2% | PASS |
| ac_reads | `oltp_distinct_range` | 4.00ms | 4.15ms | 1.0× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 6.40ms | 7.30ms | 1.1× | 1.4% | PASS |
| ac_reads | `select_random_points` | 15.07ms | 13.31ms | 0.9× | 2.2% | PASS |
| ac_reads | `select_random_ranges` | 6.93ms | 6.89ms | 1.0× | 1.4% | PASS |
| ac_reads | `covering_index_scan` | 10.11ms | 13.64ms | 1.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 30.26ms | 31.24ms | 1.0× | 0.8% | PASS |
| ac_reads | `index_join` | 7.20ms | 9.79ms | 1.4× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 3.62ms | 5.62ms | 1.6× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 1.02s | 781.54ms | 0.8× | 0.4% | PASS |
| ac_reads | `table_scan` | 1.14s | 886.06ms | 0.8× | 0.6% | PASS |
| ac_reads | `oltp_read_only` | 134.47ms | 141.71ms | 1.1× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.59ms | 34.95ms | 1.6× | 7.4% | PASS |
| ac_writes | `oltp_insert_ac` | 23.16ms | 45.38ms | 2.0× | 6.2% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.38ms | 61.92ms | 2.3× | 4.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.74ms | 39.38ms | 1.9× | 8.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 23.91ms | 52.70ms | 2.2× | 6.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.54ms | 49.17ms | 2.1× | 4.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.54ms | 41.37ms | 1.9× | 6.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.02ms | 56.49ms | 1.9× | 5.3% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.37ms | 24.09ms | 1.0× | 1.4% | PASS |
| mem_reads | `oltp_range_select` | 11.84ms | 11.73ms | 1.0× | 3.1% | PASS |
| mem_reads | `oltp_sum_range` | 12.01ms | 11.28ms | 0.9× | 1.8% | PASS |
| mem_reads | `oltp_order_range` | 2.47ms | 2.47ms | 1.0× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 3.11ms | 3.12ms | 1.0× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 2.85ms | 4.42ms | 1.6× | 1.9% | PASS |
| mem_reads | `select_random_points` | 18.00ms | 16.52ms | 0.9× | 1.6% | PASS |
| mem_reads | `select_random_ranges` | 4.80ms | 4.44ms | 0.9× | 1.2% | PASS |
| mem_reads | `covering_index_scan` | 4.82ms | 7.51ms | 1.6× | 1.0% | PASS |
| mem_reads | `groupby_scan` | 23.72ms | 24.27ms | 1.0× | 0.4% | PASS |
| mem_reads | `index_join` | 9.14ms | 7.25ms | 0.8× | 1.9% | PASS |
| mem_reads | `index_join_scan` | 2.74ms | 5.49ms | 2.0× | 2.6% | PASS |
| mem_reads | `types_table_scan` | 784.04ms | 610.82ms | 0.8× | 0.7% | PASS |
| mem_reads | `table_scan` | 895.01ms | 706.09ms | 0.8× | 1.3% | PASS |
| mem_reads | `oltp_read_only` | 91.82ms | 95.72ms | 1.0× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 145.33ms | 195.61ms | 1.3× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 11.40ms | 22.87ms | 2.0× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 44.25ms | 86.04ms | 1.9× | 1.8% | PASS |
| mem_writes | `oltp_update_non_index` | 32.62ms | 53.61ms | 1.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 37.07ms | 63.74ms | 1.7× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 19.62ms | 37.44ms | 1.9× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 27.04ms | 31.99ms | 1.2× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 63.66ms | 88.94ms | 1.4× | 1.4% | PASS |
| file_reads | `oltp_point_select` | 44.28ms | 28.54ms | 0.6× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 13.69ms | 12.36ms | 0.9× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 13.60ms | 11.84ms | 0.9× | 1.5% | PASS |
| file_reads | `oltp_order_range` | 2.66ms | 2.52ms | 0.9× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.34ms | 3.20ms | 1.0× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 4.91ms | 4.98ms | 1.0× | 2.3% | PASS |
| file_reads | `select_random_points` | 20.36ms | 17.09ms | 0.8× | 0.9% | PASS |
| file_reads | `select_random_ranges` | 6.81ms | 4.99ms | 0.7× | 1.2% | PASS |
| file_reads | `covering_index_scan` | 6.93ms | 7.94ms | 1.1× | 0.8% | PASS |
| file_reads | `groupby_scan` | 23.55ms | 24.11ms | 1.0× | 0.6% | PASS |
| file_reads | `index_join` | 9.86ms | 7.33ms | 0.7× | 2.5% | PASS |
| file_reads | `index_join_scan` | 2.80ms | 5.23ms | 1.9× | 4.4% | PASS |
| file_reads | `types_table_scan` | 783.21ms | 610.01ms | 0.8× | 0.9% | PASS |
| file_reads | `table_scan` | 881.84ms | 705.84ms | 0.8× | 1.9% | PASS |
| file_reads | `oltp_read_only` | 124.08ms | 103.59ms | 0.8× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 162.77ms | 215.34ms | 1.3× | 1.1% | PASS |
| file_writes | `oltp_insert` | 15.37ms | 28.67ms | 1.9× | 1.5% | PASS |
| file_writes | `oltp_update_index` | 65.67ms | 108.73ms | 1.7× | 1.8% | PASS |
| file_writes | `oltp_update_non_index` | 50.25ms | 65.93ms | 1.3× | 1.6% | PASS |
| file_writes | `oltp_delete_insert` | 57.91ms | 77.60ms | 1.3× | 1.8% | PASS |
| file_writes | `oltp_write_only` | 34.97ms | 47.62ms | 1.4× | 2.5% | PASS |
| file_writes | `types_delete_insert` | 44.70ms | 41.28ms | 0.9× | 2.8% | PASS |
| file_writes | `oltp_read_write` | 80.68ms | 100.60ms | 1.2× | 1.8% | PASS |
| ac_reads | `oltp_point_select` | 31.61ms | 29.20ms | 0.9× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 12.51ms | 12.44ms | 1.0× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 12.68ms | 11.95ms | 0.9× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 2.61ms | 2.57ms | 1.0× | 1.2% | PASS |
| ac_reads | `oltp_distinct_range` | 3.28ms | 3.23ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 3.60ms | 4.88ms | 1.4× | 1.4% | PASS |
| ac_reads | `select_random_points` | 19.09ms | 17.17ms | 0.9× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 5.64ms | 4.93ms | 0.9× | 1.0% | PASS |
| ac_reads | `covering_index_scan` | 5.57ms | 8.07ms | 1.4× | 0.9% | PASS |
| ac_reads | `groupby_scan` | 23.57ms | 24.21ms | 1.0× | 0.7% | PASS |
| ac_reads | `index_join` | 10.14ms | 7.92ms | 0.8× | 2.0% | PASS |
| ac_reads | `index_join_scan` | 2.99ms | 5.66ms | 1.9× | 1.8% | PASS |
| ac_reads | `types_table_scan` | 781.02ms | 609.52ms | 0.8× | 0.8% | PASS |
| ac_reads | `table_scan` | 871.65ms | 707.33ms | 0.8× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 102.72ms | 102.93ms | 1.0× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.26ms | 12.87ms | 1.4× | 1.2% | PASS |
| ac_writes | `oltp_insert_ac` | 10.37ms | 18.78ms | 1.8× | 1.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.85ms | 32.07ms | 3.0× | 2.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.98ms | 16.69ms | 1.9× | 1.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.37ms | 26.21ms | 2.5× | 4.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.11ms | 23.64ms | 2.3× | 1.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.43ms | 17.27ms | 1.8× | 1.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.74ms | 28.66ms | 2.1× | 0.9% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.65ms | 24.41ms | 1.0× | 0.8% | PASS |
| mem_reads | `oltp_range_select` | 11.53ms | 11.90ms | 1.0× | 1.4% | PASS |
| mem_reads | `oltp_sum_range` | 11.49ms | 11.26ms | 1.0× | 0.9% | PASS |
| mem_reads | `oltp_order_range` | 2.41ms | 2.52ms | 1.0× | 1.1% | PASS |
| mem_reads | `oltp_distinct_range` | 3.09ms | 3.19ms | 1.0× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 2.91ms | 4.74ms | 1.6× | 1.2% | PASS |
| mem_reads | `select_random_points` | 17.86ms | 16.88ms | 0.9× | 1.1% | PASS |
| mem_reads | `select_random_ranges` | 4.69ms | 4.54ms | 1.0× | 1.3% | PASS |
| mem_reads | `covering_index_scan` | 4.81ms | 7.72ms | 1.6× | 0.9% | PASS |
| mem_reads | `groupby_scan` | 23.44ms | 24.33ms | 1.0× | 0.5% | PASS |
| mem_reads | `index_join` | 9.51ms | 8.36ms | 0.9× | 1.2% | PASS |
| mem_reads | `index_join_scan` | 2.73ms | 5.70ms | 2.1× | 1.7% | PASS |
| mem_reads | `types_table_scan` | 793.76ms | 612.35ms | 0.8× | 3.1% | PASS |
| mem_reads | `table_scan` | 863.05ms | 699.60ms | 0.8× | 1.3% | PASS |
| mem_reads | `oltp_read_only` | 95.94ms | 98.59ms | 1.0× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 145.68ms | 200.00ms | 1.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 11.78ms | 24.57ms | 2.1× | 0.5% | PASS |
| mem_writes | `oltp_update_index` | 47.32ms | 94.88ms | 2.0× | 0.7% | PASS |
| mem_writes | `oltp_update_non_index` | 34.58ms | 56.02ms | 1.6× | 0.8% | PASS |
| mem_writes | `oltp_delete_insert` | 38.74ms | 70.43ms | 1.8× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 20.64ms | 40.89ms | 2.0× | 0.8% | PASS |
| mem_writes | `types_delete_insert` | 27.90ms | 34.16ms | 1.2× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 70.76ms | 97.54ms | 1.4× | 1.7% | PASS |
| file_reads | `oltp_point_select` | 47.88ms | 30.11ms | 0.6× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 14.70ms | 12.87ms | 0.9× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 14.45ms | 12.15ms | 0.8× | 0.7% | PASS |
| file_reads | `oltp_order_range` | 2.72ms | 2.65ms | 1.0× | 1.9% | PASS |
| file_reads | `oltp_distinct_range` | 3.38ms | 3.28ms | 1.0× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 5.12ms | 5.35ms | 1.0× | 1.1% | PASS |
| file_reads | `select_random_points` | 22.36ms | 18.19ms | 0.8× | 1.5% | PASS |
| file_reads | `select_random_ranges` | 7.03ms | 5.15ms | 0.7× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 7.01ms | 8.32ms | 1.2× | 0.6% | PASS |
| file_reads | `groupby_scan` | 23.75ms | 24.57ms | 1.0× | 0.4% | PASS |
| file_reads | `index_join` | 11.68ms | 9.17ms | 0.8× | 1.6% | PASS |
| file_reads | `index_join_scan` | 3.07ms | 5.96ms | 1.9× | 3.2% | PASS |
| file_reads | `types_table_scan` | 783.04ms | 655.04ms | 0.8× | 7.4% | PASS |
| file_reads | `table_scan` | 1.03s | 758.42ms | 0.7× | 3.0% | PASS |
| file_reads | `oltp_read_only` | 139.05ms | 112.02ms | 0.8× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 158.46ms | 212.80ms | 1.3× | 0.7% | PASS |
| file_writes | `oltp_insert` | 15.53ms | 29.25ms | 1.9× | 1.1% | PASS |
| file_writes | `oltp_update_index` | 66.52ms | 112.29ms | 1.7× | 1.4% | PASS |
| file_writes | `oltp_update_non_index` | 50.81ms | 67.41ms | 1.3× | 1.5% | PASS |
| file_writes | `oltp_delete_insert` | 56.03ms | 82.03ms | 1.5× | 1.9% | PASS |
| file_writes | `oltp_write_only` | 33.69ms | 48.91ms | 1.5× | 2.2% | PASS |
| file_writes | `types_delete_insert` | 39.00ms | 39.46ms | 1.0× | 2.1% | PASS |
| file_writes | `oltp_read_write` | 80.28ms | 101.43ms | 1.3× | 1.4% | PASS |
| ac_reads | `oltp_point_select` | 31.69ms | 28.84ms | 0.9× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 12.34ms | 12.30ms | 1.0× | 1.0% | PASS |
| ac_reads | `oltp_sum_range` | 12.15ms | 11.62ms | 1.0× | 0.7% | PASS |
| ac_reads | `oltp_order_range` | 2.53ms | 2.55ms | 1.0× | 1.0% | PASS |
| ac_reads | `oltp_distinct_range` | 3.19ms | 3.21ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 3.77ms | 5.14ms | 1.4× | 1.3% | PASS |
| ac_reads | `select_random_points` | 19.57ms | 17.46ms | 0.9× | 1.0% | PASS |
| ac_reads | `select_random_ranges` | 5.69ms | 5.08ms | 0.9× | 2.0% | PASS |
| ac_reads | `covering_index_scan` | 5.67ms | 8.21ms | 1.4× | 0.6% | PASS |
| ac_reads | `groupby_scan` | 23.39ms | 24.30ms | 1.0× | 0.4% | PASS |
| ac_reads | `index_join` | 10.27ms | 8.70ms | 0.8× | 2.1% | PASS |
| ac_reads | `index_join_scan` | 2.96ms | 5.66ms | 1.9× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 777.40ms | 609.78ms | 0.8× | 0.6% | PASS |
| ac_reads | `table_scan` | 878.68ms | 698.81ms | 0.8× | 0.5% | PASS |
| ac_reads | `oltp_read_only` | 102.87ms | 102.36ms | 1.0× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.16ms | 12.69ms | 1.4× | 0.8% | PASS |
| ac_writes | `oltp_insert_ac` | 10.39ms | 22.70ms | 2.2× | 3.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.99ms | 32.39ms | 2.9× | 3.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.00ms | 16.77ms | 1.9× | 2.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.41ms | 24.73ms | 2.4× | 3.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.13ms | 23.23ms | 2.3× | 1.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.46ms | 17.30ms | 1.8× | 1.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 14.41ms | 29.58ms | 2.1× | 6.5% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 32.43ms | 37.89ms | 1.2× | 1.1% | PASS |
| mem_reads | `oltp_range_select` | 19.72ms | 23.18ms | 1.2× | 1.5% | PASS |
| mem_reads | `oltp_sum_range` | 17.42ms | 21.68ms | 1.2× | 1.0% | PASS |
| mem_reads | `oltp_order_range` | 3.42ms | 3.96ms | 1.2× | 0.9% | PASS |
| mem_reads | `oltp_distinct_range` | 4.58ms | 5.12ms | 1.1× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 4.36ms | 5.84ms | 1.3× | 1.5% | PASS |
| mem_reads | `select_random_points` | 27.02ms | 29.70ms | 1.1× | 1.2% | PASS |
| mem_reads | `select_random_ranges` | 7.43ms | 8.65ms | 1.2× | 1.6% | PASS |
| mem_reads | `covering_index_scan` | 7.63ms | 11.64ms | 1.5× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 36.06ms | 39.85ms | 1.1× | 0.7% | PASS |
| mem_reads | `index_join` | 7.84ms | 10.79ms | 1.4× | 1.1% | PASS |
| mem_reads | `index_join_scan` | 3.90ms | 6.27ms | 1.6× | 2.0% | PASS |
| mem_reads | `types_table_scan` | 1.02s | 891.60ms | 0.9× | 0.4% | PASS |
| mem_reads | `table_scan` | 1.15s | 990.23ms | 0.9× | 0.4% | PASS |
| mem_reads | `oltp_read_only` | 149.84ms | 174.25ms | 1.2× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 244.15ms | 322.99ms | 1.3× | 1.1% | PASS |
| mem_writes | `oltp_insert` | 18.76ms | 33.38ms | 1.8× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 65.82ms | 119.38ms | 1.8× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 51.13ms | 79.64ms | 1.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 49.06ms | 90.24ms | 1.8× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 26.67ms | 53.15ms | 2.0× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 32.66ms | 48.16ms | 1.5× | 2.1% | PASS |
| mem_writes | `oltp_read_write` | 99.98ms | 150.86ms | 1.5× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 97.22ms | 55.33ms | 0.6× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 26.45ms | 25.62ms | 1.0× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 24.38ms | 23.90ms | 1.0× | 1.6% | PASS |
| file_reads | `oltp_order_range` | 4.42ms | 4.38ms | 1.0× | 2.6% | PASS |
| file_reads | `oltp_distinct_range` | 5.61ms | 5.51ms | 1.0× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 10.96ms | 8.18ms | 0.7× | 1.1% | PASS |
| file_reads | `select_random_points` | 35.48ms | 33.12ms | 0.9× | 1.3% | PASS |
| file_reads | `select_random_ranges` | 14.36ms | 10.90ms | 0.8× | 1.6% | PASS |
| file_reads | `covering_index_scan` | 14.38ms | 13.98ms | 1.0× | 1.3% | PASS |
| file_reads | `groupby_scan` | 37.06ms | 40.30ms | 1.1× | 0.9% | PASS |
| file_reads | `index_join` | 11.57ms | 12.70ms | 1.1× | 1.8% | PASS |
| file_reads | `index_join_scan` | 4.81ms | 6.59ms | 1.4× | 1.9% | PASS |
| file_reads | `types_table_scan` | 1.03s | 890.79ms | 0.9× | 0.4% | PASS |
| file_reads | `table_scan` | 1.15s | 989.80ms | 0.9× | 0.6% | PASS |
| file_reads | `oltp_read_only` | 243.88ms | 200.03ms | 0.8× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 257.20ms | 339.02ms | 1.3× | 0.9% | PASS |
| file_writes | `oltp_insert` | 25.57ms | 37.92ms | 1.5× | 1.1% | PASS |
| file_writes | `oltp_update_index` | 93.36ms | 130.84ms | 1.4× | 1.1% | PASS |
| file_writes | `oltp_update_non_index` | 74.97ms | 86.71ms | 1.2× | 1.3% | PASS |
| file_writes | `oltp_delete_insert` | 74.96ms | 100.39ms | 1.3× | 1.4% | PASS |
| file_writes | `oltp_write_only` | 49.61ms | 64.34ms | 1.3× | 1.6% | PASS |
| file_writes | `types_delete_insert` | 48.78ms | 57.37ms | 1.2× | 2.1% | PASS |
| file_writes | `oltp_read_write` | 125.18ms | 162.41ms | 1.3× | 1.3% | PASS |
| ac_reads | `oltp_point_select` | 54.30ms | 55.28ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 22.08ms | 25.56ms | 1.2× | 1.7% | PASS |
| ac_reads | `oltp_sum_range` | 19.76ms | 23.91ms | 1.2× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 3.79ms | 4.31ms | 1.1× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 4.94ms | 5.43ms | 1.1× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 6.67ms | 8.10ms | 1.2× | 1.2% | PASS |
| ac_reads | `select_random_points` | 29.96ms | 32.79ms | 1.1× | 1.8% | PASS |
| ac_reads | `select_random_ranges` | 9.79ms | 10.85ms | 1.1× | 1.6% | PASS |
| ac_reads | `covering_index_scan` | 9.89ms | 13.85ms | 1.4× | 1.3% | PASS |
| ac_reads | `groupby_scan` | 36.34ms | 40.18ms | 1.1× | 0.6% | PASS |
| ac_reads | `index_join` | 9.20ms | 12.69ms | 1.4× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 4.32ms | 6.60ms | 1.5× | 1.2% | PASS |
| ac_reads | `types_table_scan` | 1.03s | 891.64ms | 0.9× | 0.6% | PASS |
| ac_reads | `table_scan` | 1.15s | 988.72ms | 0.9× | 0.5% | PASS |
| ac_reads | `oltp_read_only` | 180.41ms | 200.58ms | 1.1× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.28ms | 32.98ms | 1.6× | 4.7% | PASS |
| ac_writes | `oltp_insert_ac` | 22.82ms | 46.18ms | 2.0× | 3.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.00ms | 59.22ms | 2.4× | 4.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.51ms | 39.57ms | 1.8× | 3.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.31ms | 50.32ms | 2.1× | 3.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.89ms | 48.54ms | 2.0× | 4.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.73ms | 40.15ms | 1.8× | 4.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.45ms | 58.13ms | 1.9× | 4.7% | PASS |

</details>

</details>

## Version-control latency

Wall time: 6m 9s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 25.38ms | 38.00ms | 66.8% | 0.9% | PASS |
| `status_dirty_many_tables` | 27.86ms | 42.00ms | 66.3% | 0.9% | PASS |
| `diff_regular_working_one_table` | 23.73ms | 33.00ms | 71.9% | 1.0% | PASS |
| `diff_regular_working_many_tables` | 31.31ms | 50.00ms | 62.6% | 0.7% | PASS |
| `diff_stat_working_many_tables` | 31.32ms | 48.00ms | 65.3% | 0.7% | PASS |
| `diff_schema_working_many_tables` | 31.80ms | 48.00ms | 66.3% | 0.6% | PASS |
| `branch_list_many_branches` | 16.95ms | 25.00ms | 67.8% | 0.8% | PASS |
| `branch_create_delete` | 18.95ms | 27.00ms | 70.2% | 1.3% | PASS |
| `at_literal_deep_history` | 18.12ms | 28.00ms | 64.7% | 1.0% | PASS |
| `diff_literal_deep_history` | 18.10ms | 28.00ms | 64.7% | 0.7% | PASS |
| `history_literal_deep_history` | 18.80ms | 30.00ms | 62.7% | 0.8% | PASS |
| `checkout_branch_clean` | 25.30ms | 43.00ms | 58.8% | 1.0% | PASS |
| `merge_data_no_conflicts` | 20.39ms | 33.00ms | 61.8% | 1.1% | PASS |
| `merge_data_secondary_index` | 726.35ms | 944.00ms | 76.9% | 1.3% | PASS |
| `merge_schema_no_conflicts` | 16.64ms | 24.00ms | 69.3% | 1.0% | PASS |
| `merge_data_conflicts` | 22.78ms | 33.00ms | 69.0% | 1.0% | PASS |
| `merge_data_conflicts_with_resolve` | 23.50ms | 34.00ms | 69.1% | 0.8% | PASS |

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

candidate: 42b4b67.

Fixture file bytes: base 107,968,301; delta 115,879,032.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 451.928 | 402.998–550.511 | 34.021 | 221.27 | 107968301 |
| push_initial | candidate | 685.370 | 680.588–763.585 | 315.677 | 145.91 | 107956807 |
| clone_initial | candidate | 623.100 | 621.761–782.381 | 260.529 | 160.49 | 108475105 |
| push_noop | candidate | 0.567 | 0.552–0.600 | 0.204 | — | 0 |
| fetch_noop | candidate | 0.087 | 0.084–0.109 | 0.088 | — | 0 |
| push_incremental | candidate | 61.731 | 58.215–75.725 | 44.164 | 16.20 | 7909775 |
| fetch_incremental | candidate | 67.135 | 61.963–70.384 | 50.576 | 14.90 | 7910084 |
| pull_fast_forward | candidate | 68.781 | 67.571–70.523 | 52.116 | 14.54 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 90.48 | 175.487 | 108.763 | 18329 | 2066 |
| clone_initial | candidate | 92.34 | 110.421 | 110.833 | 3037 | 2353 |
| push_noop | candidate | 41.88 | 0.073 | 0.000 | 27 | 2 |
| fetch_noop | candidate | 41.88 | 0.068 | 0.000 | 22 | 0 |
| push_incremental | candidate | 41.88 | 10.738 | 7.910 | 1374 | 125 |
| fetch_incremental | candidate | 41.88 | 26.494 | 7.910 | 7016 | 124 |
| pull_fast_forward | candidate | 41.88 | 26.497 | 8.959 | 7032 | 142 |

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

candidate: 42b4b67.

Fixture file bytes: base 1,087,718,066; delta 1,103,525,194.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2649.453 | 2645.622–2675.869 | 389.236 | 377.44 | 1087718066 |
| push_initial | candidate | 7238.726 | 7215.569–7251.262 | 4982.613 | 138.15 | 1079566310 |
| clone_initial | candidate | 4409.487 | 4361.883–4417.335 | 4044.915 | 226.78 | 1102407396 |
| push_noop | candidate | 0.804 | 0.759–1.409 | 0.326 | — | 0 |
| fetch_noop | candidate | 0.156 | 0.156–0.159 | 0.158 | — | 0 |
| push_incremental | candidate | 247.099 | 246.921–250.247 | 241.605 | 4.05 | 15806003 |
| fetch_incremental | candidate | 257.722 | 257.330–262.139 | 251.439 | 3.88 | 15806513 |
| pull_fast_forward | candidate | 257.669 | 256.748–261.442 | 250.053 | 3.88 | 15807273 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 134.68 | 2091.335 | 1087.622 | 263365 | 20541 |
| clone_initial | candidate | 141.88 | 1123.284 | 1133.868 | 35279 | 32259 |
| push_noop | candidate | 44.59 | 0.078 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 44.59 | 0.069 | 0.000 | 22 | 0 |
| push_incremental | candidate | 56.12 | 45.608 | 15.928 | 9839 | 313 |
| fetch_incremental | candidate | 50.39 | 61.188 | 15.928 | 13638 | 313 |
| pull_fast_forward | candidate | 50.45 | 61.191 | 16.978 | 13654 | 331 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
