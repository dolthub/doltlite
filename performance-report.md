# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-14 11:03 UTC
>
> Commit: [`792eddeafd4e720cee8aab1c5b8c58539fb94368`](https://github.com/dolthub/doltlite/commit/792eddeafd4e720cee8aab1c5b8c58539fb94368)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/49256322064)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.47× | 1.8% | **PASS** |
| Writes | 0.67× | 1.2% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.40× | 1.5% | **PASS** |
| Writes | 0.61× | 2.5% | **PASS** |
| Autocommit writes | 1.52× | 2.7% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.48× | 2.7% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.46× | 1.4% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.48× | 1.5% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.44× | 3.0% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.68× | 1.9% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.68× | 1.1% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.68× | 0.8% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.64× | 2.6% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.38× | 1.6% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.41× | 1.4% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.43× | 1.3% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.38× | 2.1% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.56× | 4.1% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.61× | 2.0% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.64× | 1.6% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.62× | 4.9% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.52× | 2.0% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.45× | 1.4% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.48× | 1.4% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.47× | 2.2% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.44× | 4.4% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.52× | 1.8% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.52× | 2.1% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.60× | 5.1% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 15.86ms | 6.71ms | 0.4× | 3.9% | PASS |
| mem_reads | `oltp_range_select` | 6.48ms | 4.15ms | 0.6× | 2.7% | PASS |
| mem_reads | `oltp_sum_range` | 5.93ms | 2.27ms | 0.4× | 4.1% | PASS |
| mem_reads | `oltp_order_range` | 1.73ms | 918µs | 0.5× | 1.8% | PASS |
| mem_reads | `oltp_distinct_range` | 2.23ms | 1.24ms | 0.6× | 2.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.58ms | 1.51ms | 0.6× | 5.0% | PASS |
| mem_reads | `select_random_points` | 9.74ms | 6.01ms | 0.6× | 4.1% | PASS |
| mem_reads | `select_random_ranges` | 2.97ms | 1.36ms | 0.5× | 2.7% | PASS |
| mem_reads | `covering_index_scan` | 4.14ms | 1.17ms | 0.3× | 4.3% | PASS |
| mem_reads | `groupby_scan` | 18.11ms | 8.55ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join` | 3.66ms | 2.27ms | 0.6× | 3.2% | PASS |
| mem_reads | `index_join_scan` | 2.41ms | 2.03ms | 0.8× | 2.3% | PASS |
| mem_reads | `types_table_scan` | 704.72ms | 90.74ms | 0.1× | 1.9% | PASS |
| mem_reads | `table_scan` | 877.08ms | 103.28ms | 0.1× | 1.9% | PASS |
| mem_reads | `oltp_read_only` | 72.28ms | 34.84ms | 0.5× | 2.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 109.73ms | 52.70ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_insert` | 9.71ms | 6.24ms | 0.6× | 1.8% | PASS |
| mem_writes | `oltp_update_index` | 34.35ms | 28.08ms | 0.8× | 2.4% | PASS |
| mem_writes | `oltp_update_non_index` | 22.15ms | 15.33ms | 0.7× | 3.5% | PASS |
| mem_writes | `oltp_delete_insert` | 26.48ms | 18.88ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 13.20ms | 10.64ms | 0.8× | 2.0% | PASS |
| mem_writes | `types_delete_insert` | 16.43ms | 10.00ms | 0.6× | 3.2% | PASS |
| mem_writes | `oltp_read_write` | 38.05ms | 27.80ms | 0.7× | 1.2% | PASS |
| file_reads | `oltp_point_select` | 65.98ms | 18.96ms | 0.3× | 1.6% | PASS |
| file_reads | `oltp_range_select` | 11.86ms | 5.36ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 11.47ms | 3.58ms | 0.3× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 2.31ms | 1.09ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 2.83ms | 1.42ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 8.07ms | 2.90ms | 0.4× | 0.9% | PASS |
| file_reads | `select_random_points` | 15.17ms | 7.18ms | 0.5× | 2.7% | PASS |
| file_reads | `select_random_ranges` | 8.15ms | 2.56ms | 0.3× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 9.82ms | 2.64ms | 0.3× | 1.7% | PASS |
| file_reads | `groupby_scan` | 17.91ms | 8.29ms | 0.5× | 1.5% | PASS |
| file_reads | `index_join` | 6.70ms | 3.30ms | 0.5× | 2.9% | PASS |
| file_reads | `index_join_scan` | 2.92ms | 2.12ms | 0.7× | 2.5% | PASS |
| file_reads | `types_table_scan` | 650.80ms | 84.87ms | 0.1× | 1.8% | PASS |
| file_reads | `table_scan` | 737.29ms | 96.11ms | 0.1× | 1.8% | PASS |
| file_reads | `oltp_read_only` | 129.79ms | 45.03ms | 0.3× | 2.3% | PASS |
| file_writes | `oltp_bulk_insert` | 140.63ms | 90.02ms | 0.6× | 2.7% | PASS |
| file_writes | `oltp_insert` | 19.78ms | 11.06ms | 0.6× | 18.5% | PASS |
| file_writes | `oltp_update_index` | 121.18ms | 68.56ms | 0.6× | 6.1% | PASS |
| file_writes | `oltp_update_non_index` | 98.81ms | 55.35ms | 0.6× | 5.2% | PASS |
| file_writes | `oltp_delete_insert` | 100.90ms | 59.66ms | 0.6× | 0.4% | PASS |
| file_writes | `oltp_write_only` | 71.04ms | 39.76ms | 0.6× | 0.5% | PASS |
| file_writes | `types_delete_insert` | 60.59ms | 30.12ms | 0.5× | 3.0% | PASS |
| file_writes | `oltp_read_write` | 91.22ms | 55.79ms | 0.6× | 6.5% | PASS |
| ac_reads | `oltp_point_select` | 29.89ms | 17.68ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_range_select` | 7.91ms | 5.11ms | 0.6× | 2.3% | PASS |
| ac_reads | `oltp_sum_range` | 7.58ms | 3.38ms | 0.4× | 2.2% | PASS |
| ac_reads | `oltp_order_range` | 1.88ms | 1.02ms | 0.5× | 2.5% | PASS |
| ac_reads | `oltp_distinct_range` | 2.38ms | 1.35ms | 0.6× | 2.0% | PASS |
| ac_reads | `oltp_index_scan` | 4.22ms | 2.67ms | 0.6× | 3.2% | PASS |
| ac_reads | `select_random_points` | 10.72ms | 6.61ms | 0.6× | 2.8% | PASS |
| ac_reads | `select_random_ranges` | 4.63ms | 2.48ms | 0.5× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 6.53ms | 2.65ms | 0.4× | 1.6% | PASS |
| ac_reads | `groupby_scan` | 18.23ms | 8.58ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 5.15ms | 3.36ms | 0.7× | 2.6% | PASS |
| ac_reads | `index_join_scan` | 2.68ms | 2.13ms | 0.8× | 3.9% | PASS |
| ac_reads | `types_table_scan` | 685.52ms | 90.03ms | 0.1× | 0.9% | PASS |
| ac_reads | `table_scan` | 737.62ms | 97.11ms | 0.1× | 1.5% | PASS |
| ac_reads | `oltp_read_only` | 80.03ms | 45.19ms | 0.6× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 18.85ms | 21.17ms | 1.1× | 3.1% | PASS |
| ac_writes | `oltp_insert_ac` | 20.68ms | 26.04ms | 1.3× | 5.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 21.73ms | 41.80ms | 1.9× | 4.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 19.43ms | 24.50ms | 1.3× | 4.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 20.81ms | 33.09ms | 1.6× | 2.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 20.39ms | 32.12ms | 1.6× | 1.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 18.85ms | 24.65ms | 1.3× | 4.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 23.01ms | 33.55ms | 1.5× | 4.4% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 26.59ms | 9.40ms | 0.4× | 1.6% | PASS |
| mem_reads | `oltp_range_select` | 12.85ms | 6.52ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_sum_range` | 13.04ms | 3.66ms | 0.3× | 0.9% | PASS |
| mem_reads | `oltp_order_range` | 2.51ms | 1.24ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.15ms | 1.73ms | 0.6× | 0.7% | PASS |
| mem_reads | `oltp_index_scan` | 2.93ms | 2.08ms | 0.7× | 1.6% | PASS |
| mem_reads | `select_random_points` | 19.20ms | 9.90ms | 0.5× | 1.0% | PASS |
| mem_reads | `select_random_ranges` | 4.97ms | 1.86ms | 0.4× | 1.3% | PASS |
| mem_reads | `covering_index_scan` | 4.95ms | 1.57ms | 0.3× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 23.90ms | 12.29ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 9.86ms | 4.07ms | 0.4× | 2.0% | PASS |
| mem_reads | `index_join_scan` | 2.85ms | 3.13ms | 1.1× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 791.22ms | 135.53ms | 0.2× | 1.8% | PASS |
| mem_reads | `table_scan` | 920.41ms | 154.15ms | 0.2× | 4.8% | PASS |
| mem_reads | `oltp_read_only` | 100.62ms | 45.53ms | 0.5× | 1.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 146.87ms | 76.82ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 11.61ms | 9.25ms | 0.8× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 49.85ms | 39.48ms | 0.8× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 35.28ms | 22.94ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_delete_insert` | 39.85ms | 26.77ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 20.78ms | 16.07ms | 0.8× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 28.03ms | 16.27ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 70.91ms | 44.85ms | 0.6× | 1.7% | PASS |
| file_reads | `oltp_point_select` | 47.02ms | 12.86ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 15.16ms | 6.99ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_sum_range` | 15.66ms | 4.09ms | 0.3× | 1.5% | PASS |
| file_reads | `oltp_order_range` | 2.74ms | 1.31ms | 0.5× | 2.1% | PASS |
| file_reads | `oltp_distinct_range` | 3.37ms | 1.78ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 5.09ms | 2.44ms | 0.5× | 1.3% | PASS |
| file_reads | `select_random_points` | 21.78ms | 10.44ms | 0.5× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 7.01ms | 2.19ms | 0.3× | 1.0% | PASS |
| file_reads | `covering_index_scan` | 7.09ms | 1.98ms | 0.3× | 1.3% | PASS |
| file_reads | `groupby_scan` | 24.02ms | 12.28ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 11.26ms | 4.42ms | 0.4× | 1.6% | PASS |
| file_reads | `index_join_scan` | 3.14ms | 3.14ms | 1.0× | 1.6% | PASS |
| file_reads | `types_table_scan` | 786.15ms | 138.22ms | 0.2× | 1.8% | PASS |
| file_reads | `table_scan` | 1.02s | 157.62ms | 0.2× | 10.7% | PASS |
| file_reads | `oltp_read_only` | 140.73ms | 52.41ms | 0.4× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 162.87ms | 91.66ms | 0.6× | 1.1% | PASS |
| file_writes | `oltp_insert` | 15.71ms | 11.88ms | 0.8× | 1.7% | PASS |
| file_writes | `oltp_update_index` | 71.35ms | 49.65ms | 0.7× | 2.2% | PASS |
| file_writes | `oltp_update_non_index` | 54.18ms | 31.06ms | 0.6× | 2.6% | PASS |
| file_writes | `oltp_delete_insert` | 61.62ms | 35.98ms | 0.6× | 1.7% | PASS |
| file_writes | `oltp_write_only` | 37.30ms | 23.28ms | 0.6× | 1.7% | PASS |
| file_writes | `types_delete_insert` | 44.70ms | 22.32ms | 0.5× | 2.4% | PASS |
| file_writes | `oltp_read_write` | 87.61ms | 51.49ms | 0.6× | 2.5% | PASS |
| ac_reads | `oltp_point_select` | 33.35ms | 12.74ms | 0.4× | 1.2% | PASS |
| ac_reads | `oltp_range_select` | 13.55ms | 6.87ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 13.68ms | 3.98ms | 0.3× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 2.63ms | 1.30ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.28ms | 1.77ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 3.89ms | 2.41ms | 0.6× | 2.0% | PASS |
| ac_reads | `select_random_points` | 21.13ms | 10.53ms | 0.5× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 5.93ms | 2.20ms | 0.4× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 5.84ms | 2.00ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 23.87ms | 12.34ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 10.97ms | 4.45ms | 0.4× | 1.4% | PASS |
| ac_reads | `index_join_scan` | 3.11ms | 3.16ms | 1.0× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 804.98ms | 136.76ms | 0.2× | 3.1% | PASS |
| ac_reads | `table_scan` | 1.03s | 155.78ms | 0.2× | 8.8% | PASS |
| ac_reads | `oltp_read_only` | 118.04ms | 52.38ms | 0.4× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.33ms | 10.73ms | 1.1× | 1.4% | PASS |
| ac_writes | `oltp_insert_ac` | 10.63ms | 14.37ms | 1.4× | 1.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 11.20ms | 21.18ms | 1.9× | 2.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.17ms | 13.50ms | 1.5× | 1.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.56ms | 18.56ms | 1.8× | 2.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.33ms | 17.06ms | 1.7× | 2.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.40ms | 14.00ms | 1.5× | 1.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 14.23ms | 19.66ms | 1.4× | 1.8% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.29ms | 8.76ms | 0.4× | 1.7% | PASS |
| mem_reads | `oltp_range_select` | 11.39ms | 6.16ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_sum_range` | 11.34ms | 3.53ms | 0.3× | 1.5% | PASS |
| mem_reads | `oltp_order_range` | 2.36ms | 1.19ms | 0.5× | 1.5% | PASS |
| mem_reads | `oltp_distinct_range` | 2.99ms | 1.65ms | 0.6× | 1.6% | PASS |
| mem_reads | `oltp_index_scan` | 2.88ms | 2.06ms | 0.7× | 2.6% | PASS |
| mem_reads | `select_random_points` | 17.46ms | 9.75ms | 0.6× | 1.5% | PASS |
| mem_reads | `select_random_ranges` | 4.69ms | 1.87ms | 0.4× | 1.2% | PASS |
| mem_reads | `covering_index_scan` | 4.93ms | 1.63ms | 0.3× | 1.1% | PASS |
| mem_reads | `groupby_scan` | 23.09ms | 11.93ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 9.48ms | 4.09ms | 0.4× | 1.5% | PASS |
| mem_reads | `index_join_scan` | 2.74ms | 3.26ms | 1.2× | 1.2% | PASS |
| mem_reads | `types_table_scan` | 768.93ms | 132.27ms | 0.2× | 0.3% | PASS |
| mem_reads | `table_scan` | 870.28ms | 150.36ms | 0.2× | 2.1% | PASS |
| mem_reads | `oltp_read_only` | 91.92ms | 43.90ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 143.94ms | 73.39ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 11.77ms | 9.00ms | 0.8× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 46.36ms | 36.78ms | 0.8× | 0.6% | PASS |
| mem_writes | `oltp_update_non_index` | 33.17ms | 21.14ms | 0.6× | 0.8% | PASS |
| mem_writes | `oltp_delete_insert` | 37.46ms | 25.86ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 19.73ms | 15.14ms | 0.8× | 0.9% | PASS |
| mem_writes | `types_delete_insert` | 25.95ms | 15.41ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_read_write` | 63.92ms | 42.32ms | 0.7× | 0.8% | PASS |
| file_reads | `oltp_point_select` | 45.24ms | 12.33ms | 0.3× | 0.6% | PASS |
| file_reads | `oltp_range_select` | 13.10ms | 6.55ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_sum_range` | 13.07ms | 3.84ms | 0.3× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 2.58ms | 1.24ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 3.24ms | 1.73ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 4.94ms | 2.37ms | 0.5× | 2.5% | PASS |
| file_reads | `select_random_points` | 19.28ms | 9.60ms | 0.5× | 2.2% | PASS |
| file_reads | `select_random_ranges` | 6.75ms | 2.16ms | 0.3× | 1.6% | PASS |
| file_reads | `covering_index_scan` | 7.05ms | 2.05ms | 0.3× | 1.3% | PASS |
| file_reads | `groupby_scan` | 23.28ms | 11.99ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 10.72ms | 4.63ms | 0.4× | 1.4% | PASS |
| file_reads | `index_join_scan` | 3.02ms | 3.30ms | 1.1× | 1.4% | PASS |
| file_reads | `types_table_scan` | 775.87ms | 134.84ms | 0.2× | 0.6% | PASS |
| file_reads | `table_scan` | 864.25ms | 150.56ms | 0.2× | 0.7% | PASS |
| file_reads | `oltp_read_only` | 124.28ms | 49.50ms | 0.4× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 157.78ms | 89.25ms | 0.6× | 1.1% | PASS |
| file_writes | `oltp_insert` | 15.26ms | 11.59ms | 0.8× | 1.8% | PASS |
| file_writes | `oltp_update_index` | 61.26ms | 46.00ms | 0.8× | 1.6% | PASS |
| file_writes | `oltp_update_non_index` | 46.27ms | 27.79ms | 0.6× | 1.7% | PASS |
| file_writes | `oltp_delete_insert` | 52.21ms | 32.52ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_write_only` | 32.17ms | 20.88ms | 0.6× | 1.4% | PASS |
| file_writes | `types_delete_insert` | 37.88ms | 20.78ms | 0.5× | 2.1% | PASS |
| file_writes | `oltp_read_write` | 77.43ms | 48.13ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_point_select` | 31.37ms | 12.22ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 12.25ms | 6.63ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 12.28ms | 3.90ms | 0.3× | 1.8% | PASS |
| ac_reads | `oltp_order_range` | 2.47ms | 1.24ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_distinct_range` | 3.12ms | 1.73ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 3.73ms | 2.47ms | 0.7× | 1.6% | PASS |
| ac_reads | `select_random_points` | 18.86ms | 10.08ms | 0.5× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 5.52ms | 2.15ms | 0.4× | 1.8% | PASS |
| ac_reads | `covering_index_scan` | 5.68ms | 2.02ms | 0.4× | 1.4% | PASS |
| ac_reads | `groupby_scan` | 23.06ms | 11.94ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 10.25ms | 4.55ms | 0.4× | 2.0% | PASS |
| ac_reads | `index_join_scan` | 2.97ms | 3.29ms | 1.1× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 771.43ms | 134.67ms | 0.2× | 0.6% | PASS |
| ac_reads | `table_scan` | 867.76ms | 152.00ms | 0.2× | 0.7% | PASS |
| ac_reads | `oltp_read_only` | 103.65ms | 49.51ms | 0.5× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.23ms | 10.59ms | 1.1× | 0.9% | PASS |
| ac_writes | `oltp_insert_ac` | 10.48ms | 16.10ms | 1.5× | 1.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.93ms | 20.15ms | 1.8× | 2.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.12ms | 13.33ms | 1.5× | 2.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.51ms | 17.63ms | 1.7× | 2.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.09ms | 16.72ms | 1.7× | 1.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.35ms | 13.67ms | 1.5× | 2.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.83ms | 19.76ms | 1.4× | 3.3% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.10ms | 7.39ms | 0.4× | 3.5% | PASS |
| mem_reads | `oltp_range_select` | 11.73ms | 7.09ms | 0.6× | 2.8% | PASS |
| mem_reads | `oltp_sum_range` | 10.67ms | 2.84ms | 0.3× | 2.9% | PASS |
| mem_reads | `oltp_order_range` | 2.25ms | 1.19ms | 0.5× | 3.1% | PASS |
| mem_reads | `oltp_distinct_range` | 2.87ms | 1.56ms | 0.5× | 2.4% | PASS |
| mem_reads | `oltp_index_scan` | 3.16ms | 1.81ms | 0.6× | 6.9% | PASS |
| mem_reads | `select_random_points` | 18.98ms | 8.22ms | 0.4× | 3.0% | PASS |
| mem_reads | `select_random_ranges` | 4.88ms | 1.66ms | 0.3× | 4.5% | PASS |
| mem_reads | `covering_index_scan` | 4.16ms | 1.12ms | 0.3× | 4.7% | PASS |
| mem_reads | `groupby_scan` | 21.57ms | 11.47ms | 0.5× | 1.4% | PASS |
| mem_reads | `index_join` | 5.01ms | 2.67ms | 0.5× | 1.9% | PASS |
| mem_reads | `index_join_scan` | 2.37ms | 2.34ms | 1.0× | 3.4% | PASS |
| mem_reads | `types_table_scan` | 713.77ms | 96.41ms | 0.1× | 1.6% | PASS |
| mem_reads | `table_scan` | 1.02s | 122.38ms | 0.1× | 4.0% | PASS |
| mem_reads | `oltp_read_only` | 101.43ms | 45.47ms | 0.4× | 2.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 148.81ms | 70.81ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 11.53ms | 7.46ms | 0.6× | 3.3% | PASS |
| mem_writes | `oltp_update_index` | 43.85ms | 31.20ms | 0.7× | 3.3% | PASS |
| mem_writes | `oltp_update_non_index` | 32.59ms | 18.41ms | 0.6× | 2.4% | PASS |
| mem_writes | `oltp_delete_insert` | 31.43ms | 21.62ms | 0.7× | 2.8% | PASS |
| mem_writes | `oltp_write_only` | 17.21ms | 12.69ms | 0.7× | 2.1% | PASS |
| mem_writes | `types_delete_insert` | 20.08ms | 12.31ms | 0.6× | 2.8% | PASS |
| mem_writes | `oltp_read_write` | 55.50ms | 36.16ms | 0.7× | 1.8% | PASS |
| file_reads | `oltp_point_select` | 71.14ms | 19.77ms | 0.3× | 1.1% | PASS |
| file_reads | `oltp_range_select` | 16.88ms | 8.24ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 16.02ms | 4.01ms | 0.3× | 2.2% | PASS |
| file_reads | `oltp_order_range` | 3.12ms | 1.47ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_distinct_range` | 3.67ms | 1.82ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 8.90ms | 3.20ms | 0.4× | 2.1% | PASS |
| file_reads | `select_random_points` | 24.58ms | 9.57ms | 0.4× | 3.0% | PASS |
| file_reads | `select_random_ranges` | 10.27ms | 2.92ms | 0.3× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 10.18ms | 2.85ms | 0.3× | 1.3% | PASS |
| file_reads | `groupby_scan` | 22.68ms | 11.84ms | 0.5× | 1.5% | PASS |
| file_reads | `index_join` | 9.03ms | 4.42ms | 0.5× | 3.8% | PASS |
| file_reads | `index_join_scan` | 3.76ms | 2.76ms | 0.7× | 4.5% | PASS |
| file_reads | `types_table_scan` | 781.21ms | 101.57ms | 0.1× | 2.2% | PASS |
| file_reads | `table_scan` | 943.75ms | 116.83ms | 0.1× | 5.3% | PASS |
| file_reads | `oltp_read_only` | 170.46ms | 61.04ms | 0.4× | 2.1% | PASS |
| file_writes | `oltp_bulk_insert` | 204.82ms | 119.05ms | 0.6× | 3.4% | PASS |
| file_writes | `oltp_insert` | 20.88ms | 17.76ms | 0.9× | 13.8% | PASS |
| file_writes | `oltp_update_index` | 148.71ms | 88.77ms | 0.6× | 6.6% | PASS |
| file_writes | `oltp_update_non_index` | 123.19ms | 59.07ms | 0.5× | 2.7% | PASS |
| file_writes | `oltp_delete_insert` | 116.51ms | 68.78ms | 0.6× | 6.3% | PASS |
| file_writes | `oltp_write_only` | 90.49ms | 57.42ms | 0.6× | 4.2% | PASS |
| file_writes | `types_delete_insert` | 78.24ms | 44.61ms | 0.6× | 5.6% | PASS |
| file_writes | `oltp_read_write` | 130.74ms | 78.56ms | 0.6× | 2.7% | PASS |
| ac_reads | `oltp_point_select` | 38.89ms | 20.24ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_range_select` | 13.73ms | 8.25ms | 0.6× | 2.1% | PASS |
| ac_reads | `oltp_sum_range` | 13.05ms | 4.11ms | 0.3× | 2.2% | PASS |
| ac_reads | `oltp_order_range` | 2.70ms | 1.42ms | 0.5× | 1.9% | PASS |
| ac_reads | `oltp_distinct_range` | 3.26ms | 1.77ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 5.45ms | 3.22ms | 0.6× | 2.2% | PASS |
| ac_reads | `select_random_points` | 21.32ms | 9.83ms | 0.5× | 2.1% | PASS |
| ac_reads | `select_random_ranges` | 6.89ms | 2.90ms | 0.4× | 2.3% | PASS |
| ac_reads | `covering_index_scan` | 6.64ms | 2.79ms | 0.4× | 3.4% | PASS |
| ac_reads | `groupby_scan` | 22.39ms | 11.70ms | 0.5× | 2.0% | PASS |
| ac_reads | `index_join` | 6.82ms | 4.13ms | 0.6× | 4.0% | PASS |
| ac_reads | `index_join_scan` | 3.33ms | 2.70ms | 0.8× | 5.2% | PASS |
| ac_reads | `types_table_scan` | 757.42ms | 100.21ms | 0.1× | 2.4% | PASS |
| ac_reads | `table_scan` | 915.54ms | 115.41ms | 0.1× | 4.1% | PASS |
| ac_reads | `oltp_read_only` | 116.11ms | 59.74ms | 0.5× | 2.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.28ms | 28.95ms | 1.4× | 5.9% | PASS |
| ac_writes | `oltp_insert_ac` | 23.98ms | 37.55ms | 1.6× | 2.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.36ms | 50.33ms | 1.9× | 5.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.29ms | 32.50ms | 1.5× | 4.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 23.13ms | 42.10ms | 1.8× | 5.1% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.28ms | 39.87ms | 1.7× | 5.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 24.09ms | 32.82ms | 1.4× | 10.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 27.22ms | 41.25ms | 1.5× | 6.9% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 24s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,483 | 1,586 | 1.07× | 2,882 | 2,223 | 0.77× |
| `orm` | 62 | 62 | 1.00× | 216 | 104 | 0.48× |
| `cte` | 54 | 50 | 0.93× | 51 | 50 | 0.98× |
| `json` | 280 | 216 | 0.77× | 1,369 | 958 | 0.70× |
| `fp` | 26 | 27 | 1.04× | 27 | 30 | 1.11× |
| `parsenumber` | 11 | 1 | 0.09× | 11 | 1 | 0.09× |
| `orindex` | 202 | 196 | 0.97× | 205 | 200 | 0.98× |
| `star` | 16 | 18 | 1.12× | 20 | 26 | 1.30× |
| `app` | 35 | 21 | 0.60× | 103 | 115 | 1.12× |
| **TOTAL** | **2,169** | **2,177** | **1.00×** | **4,884** | **3,707** | **0.76×** |

## Version-control latency

Wall time: 4m 58s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 18.37ms | 22.00ms | 83.5% | 2.4% | PASS |
| `status_dirty_many_tables` | 19.89ms | 24.00ms | 82.9% | 2.4% | PASS |
| `diff_regular_working_one_table` | 18.21ms | 23.00ms | 79.2% | 2.5% | PASS |
| `diff_regular_working_many_tables` | 18.60ms | 23.00ms | 80.9% | 1.4% | PASS |
| `diff_stat_working_many_tables` | 18.56ms | 23.00ms | 80.7% | 2.3% | PASS |
| `diff_schema_working_many_tables` | 19.12ms | 24.00ms | 79.7% | 3.5% | PASS |
| `branch_list_many_branches` | 17.17ms | 21.00ms | 81.8% | 4.1% | PASS |
| `branch_create_delete` | 20.29ms | 28.00ms | 72.4% | 2.9% | PASS |
| `at_literal_deep_history` | 17.19ms | 21.00ms | 81.9% | 2.3% | PASS |
| `diff_literal_deep_history` | 17.50ms | 21.00ms | 83.3% | 2.1% | PASS |
| `history_literal_deep_history` | 18.51ms | 22.00ms | 84.1% | 2.2% | PASS |
| `checkout_branch_clean` | 18.77ms | 22.00ms | 85.3% | 2.8% | PASS |
| `merge_data_no_conflicts` | 20.82ms | 25.00ms | 83.3% | 2.2% | PASS |
| `merge_data_secondary_index` | 238.72ms | 300.00ms | 79.6% | 1.0% | PASS |
| `merge_schema_no_conflicts` | 18.23ms | 21.00ms | 86.8% | 1.9% | PASS |
| `merge_data_conflicts` | 22.28ms | 26.00ms | 85.7% | 2.0% | PASS |
| `merge_data_conflicts_with_resolve` | 23.81ms | 29.00ms | 82.1% | 1.5% | PASS |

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

candidate: 792edde.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 398.727 | 394.709–529.342 | 32.482 | 250.80 | 107967242 |
| push_initial | candidate | 520.784 | 518.386–578.012 | 162.569 | 192.02 | 107956976 |
| clone_initial | candidate | 678.543 | 529.985–685.401 | 165.989 | 147.37 | 108474990 |
| push_noop | candidate | 0.547 | 0.480–2.103 | 0.261 | — | 0 |
| fetch_noop | candidate | 0.101 | 0.087–0.107 | 0.102 | — | 0 |
| push_incremental | candidate | 50.585 | 46.661–61.394 | 30.460 | 19.77 | 7909775 |
| fetch_incremental | candidate | 55.960 | 50.314–63.312 | 35.726 | 17.87 | 7910084 |
| pull_fast_forward | candidate | 53.675 | 49.349–55.974 | 35.632 | 18.63 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.72 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.80 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 46.98 | 0.013 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 46.98 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 46.98 | 9.907 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 46.98 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 46.98 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 792edde.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 34245.687 | 13894.511–43256.504 | 309.334 | 29.20 | 1079662637 |
| push_initial | candidate | 31872.165 | 14221.464–80620.561 | 1530.427 | 31.38 | 1079566479 |
| clone_initial | candidate | 28974.067 | 20782.278–29045.554 | 1522.533 | 34.51 | 1102407281 |
| push_noop | candidate | 0.748 | 0.717–1.985 | 0.279 | — | 0 |
| fetch_noop | candidate | 0.096 | 0.094–0.102 | 0.098 | — | 0 |
| push_incremental | candidate | 219.860 | 214.991–534.571 | 144.363 | 4.55 | 15821583 |
| fetch_incremental | candidate | 463.165 | 350.873–717.780 | 273.771 | 2.16 | 15822093 |
| pull_fast_forward | candidate | 351.577 | 337.852–360.380 | 269.924 | 2.84 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 139.22 | 1102.998 | 1079.567 | 23264 | 16530 |
| clone_initial | candidate | 144.95 | 1103.029 | 1103.453 | 23321 | 16950 |
| push_noop | candidate | 49.78 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.78 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.36 | 31.762 | 15.822 | 4313 | 245 |
| fetch_incremental | candidate | 49.78 | 42.974 | 15.822 | 6206 | 245 |
| pull_fast_forward | candidate | 49.78 | 42.977 | 16.868 | 6222 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
