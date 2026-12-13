# DoltLite Performance Report

> Nightly result: **FAIL**
>
> Generated: 2026-12-13 10:51 UTC
>
> Commit: [`25fd1b86a48b22fece5b69c8a40292b423e84efc`](https://github.com/dolthub/doltlite/commit/25fd1b86a48b22fece5b69c8a40292b423e84efc)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/49093317344)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.45× | 1.6% | **FAIL** |
| Writes | 0.66× | 1.1% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.38× | 1.3% | **PASS** |
| Writes | 0.64× | 3.5% | **FAIL** |
| Autocommit writes | 1.62× | 3.9% | **FAIL** |

The absolute ceiling is 1.25× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.35× and 1.65× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.47× | 1.5% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.44× | 2.8% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.49× | 3.1% | **FAIL** |
| In-memory | Reads | compositepk | 15 | 55 | 0.40× | 1.0% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.65× | 1.2% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.68× | 2.4% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.70× | 1.1% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.60× | 0.8% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.41× | 1.6% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.37× | 2.6% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.38× | 1.2% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.36× | 0.7% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.60× | 2.2% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.67× | 4.3% | **FAIL** |
| File-backed | Writes | blobpk | 8 | 55 | 0.70× | 5.2% | **FAIL** |
| File-backed | Writes | compositepk | 8 | 55 | 0.59× | 5.2% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.46× | 1.6% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.46× | 2.6% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.51× | 1.5% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.45× | 0.7% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.54× | 2.0% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.52× | 4.0% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.53× | 3.7% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.92× | 8.0% | **FAIL** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 15.79ms | 6.48ms | 0.4× | 1.8% | PASS |
| mem_reads | `oltp_range_select` | 8.11ms | 4.65ms | 0.6× | 1.4% | PASS |
| mem_reads | `oltp_sum_range` | 7.48ms | 2.58ms | 0.3× | 1.5% | PASS |
| mem_reads | `oltp_order_range` | 2.00ms | 1.03ms | 0.5× | 1.5% | PASS |
| mem_reads | `oltp_distinct_range` | 2.64ms | 1.51ms | 0.6× | 1.2% | PASS |
| mem_reads | `oltp_index_scan` | 2.76ms | 1.51ms | 0.5× | 3.9% | PASS |
| mem_reads | `select_random_points` | 10.31ms | 5.46ms | 0.5× | 4.0% | PASS |
| mem_reads | `select_random_ranges` | 3.12ms | 1.16ms | 0.4× | 3.3% | PASS |
| mem_reads | `covering_index_scan` | 4.88ms | 1.18ms | 0.2× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 20.86ms | 10.68ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 4.26ms | 2.64ms | 0.6× | 2.0% | PASS |
| mem_reads | `index_join_scan` | 2.34ms | 2.19ms | 0.9× | 1.6% | PASS |
| mem_reads | `types_table_scan` | 758.37ms | 128.48ms | 0.2× | 0.5% | PASS |
| mem_reads | `table_scan` | 855.79ms | 142.80ms | 0.2× | 0.5% | PASS |
| mem_reads | `oltp_read_only` | 70.01ms | 36.17ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 107.24ms | 51.21ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 9.73ms | 5.68ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 34.71ms | 26.09ms | 0.8× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 22.59ms | 15.25ms | 0.7× | 1.5% | PASS |
| mem_writes | `oltp_delete_insert` | 31.14ms | 19.62ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 15.33ms | 11.24ms | 0.7× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 16.28ms | 10.65ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 43.83ms | 30.12ms | 0.7× | 1.2% | PASS |
| file_reads | `oltp_point_select` | 35.77ms | 10.00ms | 0.3× | 1.1% | PASS |
| file_reads | `oltp_range_select` | 10.09ms | 4.90ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_sum_range` | 9.35ms | 2.80ms | 0.3× | 1.9% | PASS |
| file_reads | `oltp_order_range` | 2.17ms | 1.03ms | 0.5× | 2.9% | PASS |
| file_reads | `oltp_distinct_range` | 2.84ms | 1.52ms | 0.5× | 2.2% | PASS |
| file_reads | `oltp_index_scan` | 4.90ms | 1.91ms | 0.4× | 2.6% | PASS |
| file_reads | `select_random_points` | 12.69ms | 6.17ms | 0.5× | 2.2% | PASS |
| file_reads | `select_random_ranges` | 5.18ms | 1.58ms | 0.3× | 2.0% | PASS |
| file_reads | `covering_index_scan` | 7.03ms | 1.57ms | 0.2× | 1.6% | PASS |
| file_reads | `groupby_scan` | 21.43ms | 10.70ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 5.44ms | 2.88ms | 0.5× | 2.3% | PASS |
| file_reads | `index_join_scan` | 2.61ms | 2.13ms | 0.8× | 1.6% | PASS |
| file_reads | `types_table_scan` | 759.71ms | 129.13ms | 0.2× | 0.7% | PASS |
| file_reads | `table_scan` | 852.10ms | 140.33ms | 0.2× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 95.88ms | 40.54ms | 0.4× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 115.74ms | 57.90ms | 0.5× | 1.4% | PASS |
| file_writes | `oltp_insert` | 12.82ms | 7.15ms | 0.6× | 1.9% | PASS |
| file_writes | `oltp_update_index` | 46.12ms | 31.15ms | 0.7× | 2.7% | PASS |
| file_writes | `oltp_update_non_index` | 32.67ms | 19.90ms | 0.6× | 2.5% | PASS |
| file_writes | `oltp_delete_insert` | 39.99ms | 24.77ms | 0.6× | 1.7% | PASS |
| file_writes | `oltp_write_only` | 24.83ms | 15.42ms | 0.6× | 2.7% | PASS |
| file_writes | `types_delete_insert` | 23.37ms | 14.12ms | 0.6× | 3.4% | PASS |
| file_writes | `oltp_read_write` | 54.57ms | 35.24ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 22.36ms | 10.01ms | 0.4× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 9.04ms | 4.97ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 8.36ms | 2.94ms | 0.4× | 1.6% | PASS |
| ac_reads | `oltp_order_range` | 2.15ms | 1.08ms | 0.5× | 2.4% | PASS |
| ac_reads | `oltp_distinct_range` | 2.81ms | 1.56ms | 0.6× | 2.2% | PASS |
| ac_reads | `oltp_index_scan` | 3.63ms | 1.96ms | 0.5× | 2.3% | PASS |
| ac_reads | `select_random_points` | 11.61ms | 6.23ms | 0.5× | 2.1% | PASS |
| ac_reads | `select_random_ranges` | 3.89ms | 1.57ms | 0.4× | 1.9% | PASS |
| ac_reads | `covering_index_scan` | 5.68ms | 1.60ms | 0.3× | 1.4% | PASS |
| ac_reads | `groupby_scan` | 21.25ms | 10.70ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 4.77ms | 2.73ms | 0.6× | 1.9% | PASS |
| ac_reads | `index_join_scan` | 2.49ms | 2.04ms | 0.8× | 4.4% | PASS |
| ac_reads | `types_table_scan` | 757.97ms | 127.87ms | 0.2× | 0.8% | PASS |
| ac_reads | `table_scan` | 853.26ms | 142.62ms | 0.2× | 0.9% | PASS |
| ac_reads | `oltp_read_only` | 77.83ms | 40.81ms | 0.5× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.37ms | 10.34ms | 1.2× | 1.0% | PASS |
| ac_writes | `oltp_insert_ac` | 9.44ms | 14.03ms | 1.5× | 1.2% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.46ms | 18.14ms | 1.7× | 2.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.93ms | 13.41ms | 1.5× | 3.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.33ms | 16.06ms | 1.7× | 2.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.39ms | 14.98ms | 1.6× | 1.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.31ms | 12.94ms | 1.6× | 2.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 11.78ms | 18.14ms | 1.5× | 2.0% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 26.18ms | 9.16ms | 0.3× | 3.7% | PASS |
| mem_reads | `oltp_range_select` | 11.68ms | 5.70ms | 0.5× | 2.6% | PASS |
| mem_reads | `oltp_sum_range` | 11.16ms | 3.38ms | 0.3× | 2.8% | PASS |
| mem_reads | `oltp_order_range` | 2.39ms | 1.10ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 2.90ms | 1.43ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 2.61ms | 1.99ms | 0.8× | 2.0% | PASS |
| mem_reads | `select_random_points` | 18.86ms | 8.95ms | 0.5× | 4.5% | PASS |
| mem_reads | `select_random_ranges` | 4.96ms | 1.86ms | 0.4× | 2.2% | PASS |
| mem_reads | `covering_index_scan` | 4.10ms | 1.56ms | 0.4× | 3.9% | PASS |
| mem_reads | `groupby_scan` | 22.04ms | 9.77ms | 0.4× | 1.5% | PASS |
| mem_reads | `index_join` | 8.76ms | 3.52ms | 0.4× | 3.5% | PASS |
| mem_reads | `index_join_scan` | 2.89ms | 2.78ms | 1.0× | 5.4% | PASS |
| mem_reads | `types_table_scan` | 740.98ms | 103.89ms | 0.1× | 3.8% | PASS |
| mem_reads | `table_scan` | 911.97ms | 131.69ms | 0.1× | 4.6% | PASS |
| mem_reads | `oltp_read_only` | 98.14ms | 38.21ms | 0.4× | 2.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 142.62ms | 77.16ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 10.88ms | 9.51ms | 0.9× | 2.3% | PASS |
| mem_writes | `oltp_update_index` | 50.57ms | 39.14ms | 0.8× | 3.1% | PASS |
| mem_writes | `oltp_update_non_index` | 38.56ms | 23.32ms | 0.6× | 3.3% | PASS |
| mem_writes | `oltp_delete_insert` | 38.90ms | 27.11ms | 0.7× | 2.3% | PASS |
| mem_writes | `oltp_write_only` | 21.32ms | 17.21ms | 0.8× | 2.4% | PASS |
| mem_writes | `types_delete_insert` | 29.57ms | 16.05ms | 0.5× | 2.3% | PASS |
| mem_writes | `oltp_read_write` | 73.30ms | 42.52ms | 0.6× | 3.4% | PASS |
| file_reads | `oltp_point_select` | 78.94ms | 21.00ms | 0.3× | 1.8% | PASS |
| file_reads | `oltp_range_select` | 17.38ms | 6.85ms | 0.4× | 2.6% | PASS |
| file_reads | `oltp_sum_range` | 16.85ms | 4.52ms | 0.3× | 2.4% | PASS |
| file_reads | `oltp_order_range` | 3.04ms | 1.27ms | 0.4× | 1.3% | PASS |
| file_reads | `oltp_distinct_range` | 3.59ms | 1.61ms | 0.4× | 1.7% | PASS |
| file_reads | `oltp_index_scan` | 8.62ms | 3.44ms | 0.4× | 1.8% | PASS |
| file_reads | `select_random_points` | 28.90ms | 11.05ms | 0.4× | 4.1% | PASS |
| file_reads | `select_random_ranges` | 10.35ms | 3.07ms | 0.3× | 2.5% | PASS |
| file_reads | `covering_index_scan` | 9.85ms | 2.85ms | 0.3× | 2.7% | PASS |
| file_reads | `groupby_scan` | 21.55ms | 9.60ms | 0.4× | 2.2% | PASS |
| file_reads | `index_join` | 11.65ms | 4.31ms | 0.4× | 3.5% | PASS |
| file_reads | `index_join_scan` | 3.53ms | 2.85ms | 0.8× | 3.1% | PASS |
| file_reads | `types_table_scan` | 827.54ms | 184.82ms | 0.2× | 9.2% | PASS |
| file_reads | `table_scan` | 1.00s | 241.03ms | 0.2× | 4.7% | PASS |
| file_reads | `oltp_read_only` | 182.10ms | 59.18ms | 0.3× | 2.8% | PASS |
| file_writes | `oltp_bulk_insert` | 220.46ms | 148.47ms | 0.7× | 4.9% | PASS |
| file_writes | `oltp_insert` | 19.91ms | 27.59ms | 1.4× | 3.5% | FAIL |
| file_writes | `oltp_update_index` | 169.00ms | 111.81ms | 0.7× | 3.8% | PASS |
| file_writes | `oltp_update_non_index` | 137.01ms | 77.15ms | 0.6× | 5.9% | PASS |
| file_writes | `oltp_delete_insert` | 171.97ms | 88.62ms | 0.5× | 3.1% | PASS |
| file_writes | `oltp_write_only` | 111.78ms | 67.74ms | 0.6× | 2.4% | PASS |
| file_writes | `types_delete_insert` | 130.80ms | 49.26ms | 0.4× | 6.8% | PASS |
| file_writes | `oltp_read_write` | 161.41ms | 88.66ms | 0.5× | 5.4% | PASS |
| ac_reads | `oltp_point_select` | 40.06ms | 20.29ms | 0.5× | 2.6% | PASS |
| ac_reads | `oltp_range_select` | 13.32ms | 6.70ms | 0.5× | 2.5% | PASS |
| ac_reads | `oltp_sum_range` | 12.56ms | 4.33ms | 0.3× | 3.0% | PASS |
| ac_reads | `oltp_order_range` | 2.67ms | 1.23ms | 0.5× | 2.1% | PASS |
| ac_reads | `oltp_distinct_range` | 3.22ms | 1.60ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 4.83ms | 3.21ms | 0.7× | 1.6% | PASS |
| ac_reads | `select_random_points` | 20.02ms | 9.71ms | 0.5× | 3.3% | PASS |
| ac_reads | `select_random_ranges` | 6.86ms | 3.01ms | 0.4× | 1.6% | PASS |
| ac_reads | `covering_index_scan` | 6.45ms | 2.88ms | 0.4× | 2.1% | PASS |
| ac_reads | `groupby_scan` | 21.88ms | 9.87ms | 0.5× | 1.5% | PASS |
| ac_reads | `index_join` | 10.45ms | 4.43ms | 0.4× | 2.8% | PASS |
| ac_reads | `index_join_scan` | 3.22ms | 2.85ms | 0.9× | 2.7% | PASS |
| ac_reads | `types_table_scan` | 802.86ms | 132.70ms | 0.2× | 10.4% | PASS |
| ac_reads | `table_scan` | 938.09ms | 155.33ms | 0.2× | 7.8% | PASS |
| ac_reads | `oltp_read_only` | 123.22ms | 56.10ms | 0.5× | 3.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.28ms | 22.07ms | 1.0× | 3.9% | PASS |
| ac_writes | `oltp_insert_ac` | 22.64ms | 26.75ms | 1.2× | 4.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 22.51ms | 50.70ms | 2.3× | 4.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.18ms | 25.36ms | 1.3× | 6.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.44ms | 40.55ms | 1.8× | 3.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 21.92ms | 38.66ms | 1.8× | 2.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 20.60ms | 26.10ms | 1.3× | 5.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 25.95ms | 39.45ms | 1.5× | 3.0% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 22.44ms | 8.26ms | 0.4× | 2.3% | PASS |
| mem_reads | `oltp_range_select` | 9.95ms | 5.21ms | 0.5× | 3.1% | PASS |
| mem_reads | `oltp_sum_range` | 7.97ms | 2.84ms | 0.4× | 6.3% | PASS |
| mem_reads | `oltp_order_range` | 1.86ms | 973µs | 0.5× | 4.0% | PASS |
| mem_reads | `oltp_distinct_range` | 2.37ms | 1.30ms | 0.5× | 2.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.20ms | 1.54ms | 0.7× | 4.2% | PASS |
| mem_reads | `select_random_points` | 11.82ms | 7.47ms | 0.6× | 4.6% | PASS |
| mem_reads | `select_random_ranges` | 3.67ms | 1.63ms | 0.4× | 6.3% | PASS |
| mem_reads | `covering_index_scan` | 3.87ms | 1.12ms | 0.3× | 4.3% | PASS |
| mem_reads | `groupby_scan` | 18.59ms | 8.89ms | 0.5× | 1.8% | PASS |
| mem_reads | `index_join` | 6.78ms | 2.78ms | 0.4× | 1.3% | PASS |
| mem_reads | `index_join_scan` | 2.01ms | 2.64ms | 1.3× | 3.1% | FAIL |
| mem_reads | `types_table_scan` | 642.66ms | 90.55ms | 0.1× | 1.2% | PASS |
| mem_reads | `table_scan` | 722.66ms | 103.81ms | 0.1× | 1.2% | PASS |
| mem_reads | `oltp_read_only` | 70.02ms | 32.38ms | 0.5× | 1.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 135.25ms | 71.00ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 10.44ms | 8.27ms | 0.8× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 37.52ms | 30.90ms | 0.8× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 28.62ms | 18.87ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 30.56ms | 22.90ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 16.39ms | 13.92ms | 0.8× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 22.12ms | 12.44ms | 0.6× | 2.4% | PASS |
| mem_writes | `oltp_read_write` | 49.97ms | 34.49ms | 0.7× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 68.80ms | 18.85ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 14.33ms | 6.15ms | 0.4× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 13.91ms | 4.03ms | 0.3× | 1.5% | PASS |
| file_reads | `oltp_order_range` | 2.63ms | 1.14ms | 0.4× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.11ms | 1.45ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_index_scan` | 7.62ms | 2.96ms | 0.4× | 1.1% | PASS |
| file_reads | `select_random_points` | 18.74ms | 8.72ms | 0.5× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 9.20ms | 2.87ms | 0.3× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 9.20ms | 2.66ms | 0.3× | 2.9% | PASS |
| file_reads | `groupby_scan` | 19.72ms | 9.07ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 10.12ms | 3.68ms | 0.4× | 1.2% | PASS |
| file_reads | `index_join_scan` | 3.07ms | 2.79ms | 0.9× | 0.9% | PASS |
| file_reads | `types_table_scan` | 643.03ms | 90.89ms | 0.1× | 1.1% | PASS |
| file_reads | `table_scan` | 723.69ms | 102.85ms | 0.1× | 1.2% | PASS |
| file_reads | `oltp_read_only` | 139.50ms | 47.87ms | 0.3× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 198.65ms | 129.02ms | 0.6× | 3.4% | PASS |
| file_writes | `oltp_insert` | 19.14ms | 27.87ms | 1.5× | 1.5% | FAIL |
| file_writes | `oltp_update_index` | 140.01ms | 103.48ms | 0.7× | 4.4% | PASS |
| file_writes | `oltp_update_non_index` | 119.88ms | 69.03ms | 0.6× | 6.6% | PASS |
| file_writes | `oltp_delete_insert` | 140.71ms | 78.11ms | 0.6× | 3.5% | PASS |
| file_writes | `oltp_write_only` | 96.42ms | 57.60ms | 0.6× | 7.2% | PASS |
| file_writes | `types_delete_insert` | 101.37ms | 45.12ms | 0.4× | 9.8% | PASS |
| file_writes | `oltp_read_write` | 131.00ms | 78.64ms | 0.6× | 6.1% | PASS |
| ac_reads | `oltp_point_select` | 36.15ms | 18.86ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 10.55ms | 6.13ms | 0.6× | 1.7% | PASS |
| ac_reads | `oltp_sum_range` | 10.13ms | 3.97ms | 0.4× | 1.3% | PASS |
| ac_reads | `oltp_order_range` | 2.18ms | 1.12ms | 0.5× | 1.9% | PASS |
| ac_reads | `oltp_distinct_range` | 2.66ms | 1.45ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 4.04ms | 2.94ms | 0.7× | 1.6% | PASS |
| ac_reads | `select_random_points` | 14.61ms | 8.78ms | 0.6× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 5.55ms | 2.88ms | 0.5× | 1.9% | PASS |
| ac_reads | `covering_index_scan` | 5.62ms | 2.66ms | 0.5× | 1.6% | PASS |
| ac_reads | `groupby_scan` | 19.10ms | 9.07ms | 0.5× | 1.7% | PASS |
| ac_reads | `index_join` | 7.96ms | 3.68ms | 0.5× | 1.4% | PASS |
| ac_reads | `index_join_scan` | 2.67ms | 2.77ms | 1.0× | 1.3% | PASS |
| ac_reads | `types_table_scan` | 643.38ms | 90.72ms | 0.1× | 0.8% | PASS |
| ac_reads | `table_scan` | 722.37ms | 102.94ms | 0.1× | 1.3% | PASS |
| ac_reads | `oltp_read_only` | 94.48ms | 48.35ms | 0.5× | 1.5% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.18ms | 21.80ms | 0.9× | 4.0% | PASS |
| ac_writes | `oltp_insert_ac` | 25.83ms | 38.24ms | 1.5× | 2.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.75ms | 52.12ms | 2.0× | 3.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.29ms | 28.31ms | 1.4× | 4.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 26.18ms | 41.83ms | 1.6× | 3.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.80ms | 40.72ms | 1.6× | 5.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 19.66ms | 30.47ms | 1.5× | 3.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 26.47ms | 41.28ms | 1.6× | 1.2% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 26.02ms | 7.72ms | 0.3× | 1.4% | PASS |
| mem_reads | `oltp_range_select` | 15.46ms | 9.37ms | 0.6× | 1.1% | PASS |
| mem_reads | `oltp_sum_range` | 14.04ms | 2.73ms | 0.2× | 1.2% | PASS |
| mem_reads | `oltp_order_range` | 2.93ms | 1.49ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 3.73ms | 2.02ms | 0.5× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.63ms | 1.54ms | 0.4× | 1.5% | PASS |
| mem_reads | `select_random_points` | 21.22ms | 7.82ms | 0.4× | 0.9% | PASS |
| mem_reads | `select_random_ranges` | 5.88ms | 1.62ms | 0.3× | 1.0% | PASS |
| mem_reads | `covering_index_scan` | 6.05ms | 1.29ms | 0.2× | 2.0% | PASS |
| mem_reads | `groupby_scan` | 30.56ms | 15.67ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 6.17ms | 3.04ms | 0.5× | 0.9% | PASS |
| mem_reads | `index_join_scan` | 3.13ms | 2.36ms | 0.8× | 1.2% | PASS |
| mem_reads | `types_table_scan` | 853.57ms | 127.90ms | 0.1× | 0.4% | PASS |
| mem_reads | `table_scan` | 977.07ms | 146.04ms | 0.1× | 0.5% | PASS |
| mem_reads | `oltp_read_only` | 116.01ms | 54.09ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 193.16ms | 87.93ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 15.16ms | 9.22ms | 0.6× | 0.6% | PASS |
| mem_writes | `oltp_update_index` | 52.94ms | 35.64ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_update_non_index` | 40.94ms | 22.03ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_delete_insert` | 39.69ms | 26.09ms | 0.7× | 0.6% | PASS |
| mem_writes | `oltp_write_only` | 22.03ms | 15.26ms | 0.7× | 1.1% | PASS |
| mem_writes | `types_delete_insert` | 25.98ms | 15.59ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 76.16ms | 46.39ms | 0.6× | 0.8% | PASS |
| file_reads | `oltp_point_select` | 87.94ms | 22.61ms | 0.3× | 0.5% | PASS |
| file_reads | `oltp_range_select` | 22.35ms | 10.97ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 20.72ms | 4.42ms | 0.2× | 0.5% | PASS |
| file_reads | `oltp_order_range` | 3.70ms | 1.73ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_distinct_range` | 4.49ms | 2.27ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_index_scan` | 10.17ms | 3.37ms | 0.3× | 1.2% | PASS |
| file_reads | `select_random_points` | 28.14ms | 9.81ms | 0.3× | 1.1% | PASS |
| file_reads | `select_random_ranges` | 12.44ms | 3.24ms | 0.3× | 0.7% | PASS |
| file_reads | `covering_index_scan` | 12.65ms | 3.02ms | 0.2× | 1.0% | PASS |
| file_reads | `groupby_scan` | 31.29ms | 16.01ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 9.80ms | 4.35ms | 0.4× | 0.7% | PASS |
| file_reads | `index_join_scan` | 3.92ms | 2.66ms | 0.7× | 1.2% | PASS |
| file_reads | `types_table_scan` | 855.41ms | 128.34ms | 0.2× | 0.4% | PASS |
| file_reads | `table_scan` | 978.62ms | 146.00ms | 0.1× | 0.3% | PASS |
| file_reads | `oltp_read_only` | 205.18ms | 74.97ms | 0.4× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 243.42ms | 144.02ms | 0.6× | 2.8% | PASS |
| file_writes | `oltp_insert` | 33.53ms | 22.06ms | 0.7× | 5.5% | PASS |
| file_writes | `oltp_update_index` | 160.04ms | 95.10ms | 0.6× | 6.3% | PASS |
| file_writes | `oltp_update_non_index` | 134.74ms | 67.19ms | 0.5× | 4.9% | PASS |
| file_writes | `oltp_delete_insert` | 132.83ms | 77.25ms | 0.6× | 5.6% | PASS |
| file_writes | `oltp_write_only` | 94.74ms | 57.05ms | 0.6× | 3.4% | PASS |
| file_writes | `types_delete_insert` | 86.41ms | 48.02ms | 0.6× | 6.8% | PASS |
| file_writes | `oltp_read_write` | 150.61ms | 88.09ms | 0.6× | 2.1% | PASS |
| ac_reads | `oltp_point_select` | 46.48ms | 22.59ms | 0.5× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 18.24ms | 10.98ms | 0.6× | 1.0% | PASS |
| ac_reads | `oltp_sum_range` | 16.66ms | 4.44ms | 0.3× | 0.7% | PASS |
| ac_reads | `oltp_order_range` | 3.35ms | 1.73ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_distinct_range` | 4.12ms | 2.27ms | 0.6× | 0.6% | PASS |
| ac_reads | `oltp_index_scan` | 6.14ms | 3.37ms | 0.5× | 0.6% | PASS |
| ac_reads | `select_random_points` | 24.10ms | 9.83ms | 0.4× | 0.9% | PASS |
| ac_reads | `select_random_ranges` | 8.35ms | 3.24ms | 0.4× | 0.7% | PASS |
| ac_reads | `covering_index_scan` | 8.52ms | 3.02ms | 0.4× | 0.6% | PASS |
| ac_reads | `groupby_scan` | 30.92ms | 16.07ms | 0.5× | 0.6% | PASS |
| ac_reads | `index_join` | 7.79ms | 4.35ms | 0.6× | 0.8% | PASS |
| ac_reads | `index_join_scan` | 3.61ms | 2.66ms | 0.7× | 0.8% | PASS |
| ac_reads | `types_table_scan` | 853.71ms | 128.44ms | 0.2× | 0.3% | PASS |
| ac_reads | `table_scan` | 979.69ms | 146.35ms | 0.1× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 146.02ms | 75.26ms | 0.5× | 0.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 16.78ms | 21.70ms | 1.3× | 8.2% | PASS |
| ac_writes | `oltp_insert_ac` | 19.15ms | 38.10ms | 2.0× | 7.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 19.78ms | 47.09ms | 2.4× | 10.6% | FAIL |
| ac_writes | `oltp_update_non_index_ac` | 17.02ms | 30.02ms | 1.8× | 6.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 18.78ms | 41.96ms | 2.2× | 8.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 19.11ms | 38.20ms | 2.0× | 7.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 16.86ms | 32.70ms | 1.9× | 12.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 24.21ms | 41.73ms | 1.7× | 5.5% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 10s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,359 | 1,396 | 1.03× | 2,648 | 1,954 | 0.74× |
| `orm` | 55 | 49 | 0.89× | 206 | 90 | 0.44× |
| `cte` | 51 | 45 | 0.88× | 48 | 46 | 0.96× |
| `json` | 258 | 204 | 0.79× | 1,276 | 796 | 0.62× |
| `fp` | 25 | 25 | 1.00× | 24 | 27 | 1.12× |
| `parsenumber` | 11 | 1 | 0.09× | 11 | 1 | 0.09× |
| `orindex` | 192 | 183 | 0.95× | 194 | 191 | 0.98× |
| `star` | 14 | 16 | 1.14× | 18 | 23 | 1.28× |
| `app` | 33 | 19 | 0.58× | 97 | 106 | 1.09× |
| **TOTAL** | **1,998** | **1,938** | **0.97×** | **4,522** | **3,234** | **0.72×** |

## Version-control latency

Wall time: 13m 48s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 15.36ms | 18.00ms | 85.3% | 3.1% | PASS |
| `status_dirty_many_tables` | 17.02ms | 20.00ms | 85.1% | 1.3% | PASS |
| `diff_regular_working_one_table` | 16.48ms | 19.00ms | 86.7% | 0.9% | PASS |
| `diff_regular_working_many_tables` | 16.96ms | 19.00ms | 89.3% | 0.9% | PASS |
| `diff_stat_working_many_tables` | 16.96ms | 20.00ms | 84.8% | 0.8% | PASS |
| `diff_schema_working_many_tables` | 17.61ms | 20.00ms | 88.0% | 1.0% | PASS |
| `branch_list_many_branches` | 15.47ms | 17.00ms | 91.0% | 1.5% | PASS |
| `branch_create_delete` | 18.86ms | 20.00ms | 94.3% | 1.3% | PASS |
| `at_literal_deep_history` | 15.27ms | 17.00ms | 89.8% | 1.1% | PASS |
| `diff_literal_deep_history` | 15.30ms | 17.00ms | 90.0% | 1.2% | PASS |
| `history_literal_deep_history` | 16.12ms | 17.00ms | 94.8% | 1.6% | PASS |
| `checkout_branch_clean` | 16.69ms | 18.00ms | 92.7% | 1.5% | PASS |
| `merge_data_no_conflicts` | 18.20ms | 20.00ms | 91.0% | 1.5% | PASS |
| `merge_data_secondary_index` | 220.53ms | 189.00ms | 116.7% | 0.5% | FAIL |
| `merge_schema_no_conflicts` | 15.78ms | 17.00ms | 92.8% | 1.8% | PASS |
| `merge_data_conflicts` | 20.06ms | 22.00ms | 91.2% | 1.4% | PASS |
| `merge_data_conflicts_with_resolve` | 21.73ms | 23.00ms | 94.5% | 1.4% | PASS |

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

candidate: 25fd1b8.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 530.799 | 521.167–534.974 | 32.068 | 188.40 | 107967242 |
| push_initial | candidate | 549.215 | 513.049–659.537 | 158.392 | 182.08 | 107956976 |
| clone_initial | candidate | 515.685 | 511.002–522.545 | 156.015 | 193.92 | 108474990 |
| push_noop | candidate | 0.522 | 0.508–0.543 | 0.245 | — | 0 |
| fetch_noop | candidate | 0.086 | 0.079–0.100 | 0.087 | — | 0 |
| push_incremental | candidate | 58.149 | 56.195–58.657 | 27.119 | 17.20 | 7909775 |
| fetch_incremental | candidate | 50.448 | 49.305–53.909 | 32.074 | 19.82 | 7910084 |
| pull_fast_forward | candidate | 52.127 | 50.784–81.666 | 33.468 | 19.18 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.79 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.77 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.16 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.16 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.16 | 9.905 | 7.910 | 678 | 124 |
| fetch_incremental | candidate | 47.16 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.16 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 25fd1b8.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 5730.527 | 5592.562–5757.384 | 326.370 | 174.50 | 1079662637 |
| push_initial | candidate | 5052.299 | 5046.646–5057.575 | 1239.484 | 197.93 | 1079566479 |
| clone_initial | candidate | 5497.763 | 5474.054–6737.731 | 1496.097 | 181.89 | 1102407281 |
| push_noop | candidate | 0.875 | 0.783–1.226 | 0.206 | — | 0 |
| fetch_noop | candidate | 0.066 | 0.062–0.068 | 0.067 | — | 0 |
| push_incremental | candidate | 198.128 | 196.093–206.444 | 120.461 | 5.05 | 15821583 |
| fetch_incremental | candidate | 316.495 | 310.617–330.489 | 236.608 | 3.16 | 15822093 |
| pull_fast_forward | candidate | 328.011 | 326.617–358.490 | 238.124 | 3.05 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.00 | 1102.238 | 1079.567 | 23078 | 16530 |
| clone_initial | candidate | 143.75 | 1102.269 | 1103.453 | 23135 | 16950 |
| push_noop | candidate | 49.71 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.71 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.77 | 31.385 | 15.822 | 4221 | 245 |
| fetch_incremental | candidate | 49.71 | 42.593 | 15.822 | 6113 | 245 |
| pull_fast_forward | candidate | 49.71 | 42.596 | 16.868 | 6129 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
