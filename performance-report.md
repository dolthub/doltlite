# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-17 10:58 UTC
>
> Commit: [`adb59fcc4423e19e10444f5f5253e461dcf37d27`](https://github.com/dolthub/doltlite/commit/adb59fcc4423e19e10444f5f5253e461dcf37d27)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/50021419462)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.41× | 2.0% | **PASS** |
| Writes | 0.63× | 1.5% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.36× | 1.2% | **PASS** |
| Writes | 0.56× | 3.7% | **PASS** |
| Autocommit writes | 1.62× | 8.3% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.44× | 0.41× | -7.7% (-0.03×) | **PASS** |
| In-memory Writes | 0.65× | 0.63× | -3.4% (-0.02×) | **PASS** |
| Worst workload (`groupby_scan`) | 0.52× | 0.53× | +2.9% (+0.01×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.44× | 2.7% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.38× | 2.0% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.41× | 1.9% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.40× | 2.2% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.62× | 1.2% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.66× | 1.7% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.65× | 1.8% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.59× | 1.2% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.41× | 1.4% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.33× | 1.8% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.36× | 1.0% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.36× | 1.0% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.60× | 2.4% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.45× | 6.1% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.62× | 5.9% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.56× | 5.8% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.46× | 1.7% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.41× | 1.6% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.45× | 1.1% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.45× | 1.2% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.57× | 2.0% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.40× | 7.5% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.57× | 18.1% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.92× | 9.4% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 15.54ms | 5.53ms | 0.4× | 5.2% | PASS |
| mem_reads | `oltp_range_select` | 7.09ms | 4.48ms | 0.6× | 5.8% | PASS |
| mem_reads | `oltp_sum_range` | 6.85ms | 1.96ms | 0.3× | 5.9% | PASS |
| mem_reads | `oltp_order_range` | 1.89ms | 937µs | 0.5× | 2.7% | PASS |
| mem_reads | `oltp_distinct_range` | 2.62ms | 1.51ms | 0.6× | 1.6% | PASS |
| mem_reads | `oltp_index_scan` | 2.72ms | 1.29ms | 0.5× | 6.8% | PASS |
| mem_reads | `select_random_points` | 10.32ms | 5.37ms | 0.5× | 4.2% | PASS |
| mem_reads | `select_random_ranges` | 3.18ms | 961µs | 0.3× | 3.3% | PASS |
| mem_reads | `covering_index_scan` | 4.88ms | 988µs | 0.2× | 2.5% | PASS |
| mem_reads | `groupby_scan` | 20.91ms | 11.42ms | 0.5× | 1.1% | PASS |
| mem_reads | `index_join` | 4.25ms | 2.49ms | 0.6× | 2.1% | PASS |
| mem_reads | `index_join_scan` | 2.35ms | 1.69ms | 0.7× | 3.0% | PASS |
| mem_reads | `types_table_scan` | 758.25ms | 127.31ms | 0.2× | 0.5% | PASS |
| mem_reads | `table_scan` | 857.06ms | 142.30ms | 0.2× | 0.5% | PASS |
| mem_reads | `oltp_read_only` | 69.48ms | 36.88ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 107.66ms | 40.69ms | 0.4× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 9.78ms | 5.23ms | 0.5× | 1.4% | PASS |
| mem_writes | `oltp_update_index` | 34.62ms | 25.40ms | 0.7× | 1.8% | PASS |
| mem_writes | `oltp_update_non_index` | 22.73ms | 14.54ms | 0.6× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 32.22ms | 19.73ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 15.39ms | 10.92ms | 0.7× | 1.1% | PASS |
| mem_writes | `types_delete_insert` | 16.52ms | 10.60ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 45.16ms | 31.46ms | 0.7× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 36.18ms | 10.35ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 10.28ms | 5.33ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_sum_range` | 9.49ms | 2.94ms | 0.3× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 2.22ms | 1.13ms | 0.5× | 3.0% | PASS |
| file_reads | `oltp_distinct_range` | 2.92ms | 1.66ms | 0.6× | 2.9% | PASS |
| file_reads | `oltp_index_scan` | 4.97ms | 2.00ms | 0.4× | 1.6% | PASS |
| file_reads | `select_random_points` | 12.85ms | 6.42ms | 0.5× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 5.22ms | 1.38ms | 0.3× | 1.7% | PASS |
| file_reads | `covering_index_scan` | 7.06ms | 1.45ms | 0.2× | 1.3% | PASS |
| file_reads | `groupby_scan` | 21.43ms | 11.44ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 5.50ms | 2.87ms | 0.5× | 1.9% | PASS |
| file_reads | `index_join_scan` | 2.66ms | 1.88ms | 0.7× | 2.6% | PASS |
| file_reads | `types_table_scan` | 762.62ms | 128.86ms | 0.2× | 0.4% | PASS |
| file_reads | `table_scan` | 860.64ms | 143.88ms | 0.2× | 0.5% | PASS |
| file_reads | `oltp_read_only` | 99.27ms | 44.05ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 117.11ms | 51.43ms | 0.4× | 2.1% | PASS |
| file_writes | `oltp_insert` | 13.19ms | 7.26ms | 0.6× | 2.7% | PASS |
| file_writes | `oltp_update_index` | 47.90ms | 33.48ms | 0.7× | 2.8% | PASS |
| file_writes | `oltp_update_non_index` | 34.25ms | 20.59ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_delete_insert` | 41.83ms | 26.00ms | 0.6× | 2.9% | PASS |
| file_writes | `oltp_write_only` | 26.14ms | 16.07ms | 0.6× | 2.4% | PASS |
| file_writes | `types_delete_insert` | 23.80ms | 14.49ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_read_write` | 55.89ms | 37.48ms | 0.7× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 22.38ms | 10.06ms | 0.4× | 1.3% | PASS |
| ac_reads | `oltp_range_select` | 8.88ms | 5.27ms | 0.6× | 1.7% | PASS |
| ac_reads | `oltp_sum_range` | 8.10ms | 2.81ms | 0.3× | 2.2% | PASS |
| ac_reads | `oltp_order_range` | 2.11ms | 1.09ms | 0.5× | 1.9% | PASS |
| ac_reads | `oltp_distinct_range` | 2.77ms | 1.61ms | 0.6× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 3.58ms | 1.89ms | 0.5× | 2.3% | PASS |
| ac_reads | `select_random_points` | 11.33ms | 5.99ms | 0.5× | 2.8% | PASS |
| ac_reads | `select_random_ranges` | 3.88ms | 1.35ms | 0.3× | 3.0% | PASS |
| ac_reads | `covering_index_scan` | 5.68ms | 1.45ms | 0.3× | 1.3% | PASS |
| ac_reads | `groupby_scan` | 21.28ms | 11.46ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 4.80ms | 2.80ms | 0.6× | 1.8% | PASS |
| ac_reads | `index_join_scan` | 2.56ms | 1.82ms | 0.7× | 2.5% | PASS |
| ac_reads | `types_table_scan` | 759.97ms | 128.29ms | 0.2× | 0.6% | PASS |
| ac_reads | `table_scan` | 856.75ms | 143.07ms | 0.2× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 78.67ms | 42.71ms | 0.5× | 0.5% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.44ms | 10.47ms | 1.2× | 1.1% | PASS |
| ac_writes | `oltp_insert_ac` | 9.50ms | 14.19ms | 1.5× | 1.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.25ms | 18.78ms | 1.8× | 2.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.94ms | 12.83ms | 1.4× | 2.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.40ms | 16.45ms | 1.7× | 1.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.43ms | 15.74ms | 1.7× | 1.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.34ms | 13.36ms | 1.6× | 2.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 11.58ms | 17.72ms | 1.5× | 2.5% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 36.62ms | 10.43ms | 0.3× | 2.8% | PASS |
| mem_reads | `oltp_range_select` | 16.95ms | 8.14ms | 0.5× | 2.4% | PASS |
| mem_reads | `oltp_sum_range` | 15.48ms | 3.49ms | 0.2× | 3.3% | PASS |
| mem_reads | `oltp_order_range` | 3.29ms | 1.51ms | 0.5× | 2.0% | PASS |
| mem_reads | `oltp_distinct_range` | 4.35ms | 2.29ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 3.98ms | 1.93ms | 0.5× | 2.6% | PASS |
| mem_reads | `select_random_points` | 22.61ms | 10.62ms | 0.5× | 1.7% | PASS |
| mem_reads | `select_random_ranges` | 6.86ms | 1.71ms | 0.2× | 1.3% | PASS |
| mem_reads | `covering_index_scan` | 7.94ms | 1.65ms | 0.2× | 3.9% | PASS |
| mem_reads | `groupby_scan` | 34.76ms | 18.13ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 10.59ms | 3.77ms | 0.4× | 2.6% | PASS |
| mem_reads | `index_join_scan` | 3.73ms | 2.53ms | 0.7× | 2.0% | PASS |
| mem_reads | `types_table_scan` | 1.12s | 155.05ms | 0.1× | 1.3% | PASS |
| mem_reads | `table_scan` | 1.29s | 183.33ms | 0.1× | 1.6% | PASS |
| mem_reads | `oltp_read_only` | 139.19ms | 59.09ms | 0.4× | 1.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 236.15ms | 102.18ms | 0.4× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 17.91ms | 13.89ms | 0.8× | 1.9% | PASS |
| mem_writes | `oltp_update_index` | 66.08ms | 52.65ms | 0.8× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 49.98ms | 31.03ms | 0.6× | 2.0% | PASS |
| mem_writes | `oltp_delete_insert` | 54.99ms | 37.87ms | 0.7× | 1.5% | PASS |
| mem_writes | `oltp_write_only` | 28.99ms | 23.41ms | 0.8× | 1.8% | PASS |
| mem_writes | `types_delete_insert` | 39.64ms | 21.31ms | 0.5× | 1.8% | PASS |
| mem_writes | `oltp_read_write` | 100.22ms | 59.03ms | 0.6× | 1.7% | PASS |
| file_reads | `oltp_point_select` | 103.04ms | 24.11ms | 0.2× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 23.94ms | 9.69ms | 0.4× | 2.2% | PASS |
| file_reads | `oltp_sum_range` | 22.42ms | 5.01ms | 0.2× | 1.8% | PASS |
| file_reads | `oltp_order_range` | 4.16ms | 1.74ms | 0.4× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 5.21ms | 2.50ms | 0.5× | 2.0% | PASS |
| file_reads | `oltp_index_scan` | 10.89ms | 3.54ms | 0.3× | 1.8% | PASS |
| file_reads | `select_random_points` | 30.40ms | 12.07ms | 0.4× | 3.4% | PASS |
| file_reads | `select_random_ranges` | 13.70ms | 3.16ms | 0.2× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 15.03ms | 3.23ms | 0.2× | 1.5% | PASS |
| file_reads | `groupby_scan` | 35.57ms | 18.35ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 14.82ms | 4.96ms | 0.3× | 1.8% | PASS |
| file_reads | `index_join_scan` | 4.75ms | 2.72ms | 0.6× | 2.0% | PASS |
| file_reads | `types_table_scan` | 1.12s | 156.40ms | 0.1× | 2.0% | PASS |
| file_reads | `table_scan` | 1.28s | 181.63ms | 0.1× | 1.7% | PASS |
| file_reads | `oltp_read_only` | 239.82ms | 79.98ms | 0.3× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 264.18ms | 122.64ms | 0.5× | 1.5% | PASS |
| file_writes | `oltp_insert` | 26.03ms | 16.22ms | 0.6× | 3.3% | PASS |
| file_writes | `oltp_update_index` | 132.11ms | 63.80ms | 0.5× | 9.7% | PASS |
| file_writes | `oltp_update_non_index` | 99.97ms | 39.54ms | 0.4× | 10.6% | PASS |
| file_writes | `oltp_delete_insert` | 96.84ms | 47.17ms | 0.5× | 2.4% | PASS |
| file_writes | `oltp_write_only` | 82.88ms | 31.23ms | 0.4× | 8.9% | PASS |
| file_writes | `types_delete_insert` | 72.55ms | 28.93ms | 0.4× | 2.8% | PASS |
| file_writes | `oltp_read_write` | 165.95ms | 68.11ms | 0.4× | 10.9% | PASS |
| ac_reads | `oltp_point_select` | 58.95ms | 24.43ms | 0.4× | 2.0% | PASS |
| ac_reads | `oltp_range_select` | 19.80ms | 9.72ms | 0.5× | 3.0% | PASS |
| ac_reads | `oltp_sum_range` | 18.43ms | 5.00ms | 0.3× | 2.1% | PASS |
| ac_reads | `oltp_order_range` | 3.76ms | 1.75ms | 0.5× | 2.1% | PASS |
| ac_reads | `oltp_distinct_range` | 4.75ms | 2.50ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 6.58ms | 3.53ms | 0.5× | 1.6% | PASS |
| ac_reads | `select_random_points` | 25.12ms | 12.10ms | 0.5× | 2.9% | PASS |
| ac_reads | `select_random_ranges` | 9.36ms | 3.14ms | 0.3× | 1.4% | PASS |
| ac_reads | `covering_index_scan` | 10.69ms | 3.23ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 35.32ms | 18.45ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 12.84ms | 4.97ms | 0.4× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 4.30ms | 2.73ms | 0.6× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 1.11s | 156.61ms | 0.1× | 1.5% | PASS |
| ac_reads | `table_scan` | 1.27s | 182.98ms | 0.1× | 1.8% | PASS |
| ac_reads | `oltp_read_only` | 173.99ms | 79.71ms | 0.5× | 1.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 25.00ms | 28.81ms | 1.2× | 7.4% | PASS |
| ac_writes | `oltp_insert_ac` | 28.31ms | 35.80ms | 1.3× | 9.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 27.70ms | 44.21ms | 1.6× | 7.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 24.26ms | 33.62ms | 1.4× | 9.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 27.65ms | 42.01ms | 1.5× | 8.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 26.11ms | 39.01ms | 1.5× | 7.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 25.20ms | 35.09ms | 1.4× | 5.6% | PASS |
| ac_writes | `oltp_read_write_ac` | 33.43ms | 43.45ms | 1.3× | 6.0% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 29.63ms | 8.95ms | 0.3× | 2.2% | PASS |
| mem_reads | `oltp_range_select` | 14.66ms | 6.95ms | 0.5× | 3.4% | PASS |
| mem_reads | `oltp_sum_range` | 12.95ms | 3.55ms | 0.3× | 1.9% | PASS |
| mem_reads | `oltp_order_range` | 2.85ms | 1.30ms | 0.5× | 1.8% | PASS |
| mem_reads | `oltp_distinct_range` | 3.62ms | 1.87ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 3.27ms | 1.85ms | 0.6× | 6.8% | PASS |
| mem_reads | `select_random_points` | 17.19ms | 8.82ms | 0.5× | 2.8% | PASS |
| mem_reads | `select_random_ranges` | 5.52ms | 1.55ms | 0.3× | 2.0% | PASS |
| mem_reads | `covering_index_scan` | 6.15ms | 1.53ms | 0.2× | 6.1% | PASS |
| mem_reads | `groupby_scan` | 30.00ms | 14.18ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 9.04ms | 3.77ms | 0.4× | 4.1% | PASS |
| mem_reads | `index_join_scan` | 3.09ms | 2.59ms | 0.8× | 1.3% | PASS |
| mem_reads | `types_table_scan` | 857.87ms | 127.21ms | 0.1× | 0.3% | PASS |
| mem_reads | `table_scan` | 955.12ms | 146.40ms | 0.2× | 0.8% | PASS |
| mem_reads | `oltp_read_only` | 110.60ms | 46.98ms | 0.4× | 1.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 187.25ms | 80.09ms | 0.4× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 14.83ms | 11.04ms | 0.7× | 2.0% | PASS |
| mem_writes | `oltp_update_index` | 54.31ms | 43.15ms | 0.8× | 1.6% | PASS |
| mem_writes | `oltp_update_non_index` | 39.65ms | 24.28ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 43.46ms | 30.53ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 23.77ms | 18.91ms | 0.8× | 2.4% | PASS |
| mem_writes | `types_delete_insert` | 31.22ms | 16.83ms | 0.5× | 2.3% | PASS |
| mem_writes | `oltp_read_write` | 77.89ms | 46.66ms | 0.6× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 90.82ms | 23.21ms | 0.3× | 0.6% | PASS |
| file_reads | `oltp_range_select` | 20.96ms | 8.46ms | 0.4× | 1.2% | PASS |
| file_reads | `oltp_sum_range` | 19.45ms | 5.04ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 3.58ms | 1.49ms | 0.4× | 0.9% | PASS |
| file_reads | `oltp_distinct_range` | 4.37ms | 2.08ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_index_scan` | 9.82ms | 3.62ms | 0.4× | 1.0% | PASS |
| file_reads | `select_random_points` | 24.97ms | 10.79ms | 0.4× | 1.2% | PASS |
| file_reads | `select_random_ranges` | 12.08ms | 3.09ms | 0.3× | 0.6% | PASS |
| file_reads | `covering_index_scan` | 12.70ms | 3.26ms | 0.3× | 0.7% | PASS |
| file_reads | `groupby_scan` | 30.70ms | 14.44ms | 0.5× | 0.5% | PASS |
| file_reads | `index_join` | 12.97ms | 4.97ms | 0.4× | 1.5% | PASS |
| file_reads | `index_join_scan` | 3.92ms | 2.78ms | 0.7× | 1.1% | PASS |
| file_reads | `types_table_scan` | 879.27ms | 130.23ms | 0.1× | 1.0% | PASS |
| file_reads | `table_scan` | 1.05s | 158.58ms | 0.2× | 3.1% | PASS |
| file_reads | `oltp_read_only` | 204.81ms | 69.76ms | 0.3× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 250.11ms | 139.13ms | 0.6× | 0.8% | PASS |
| file_writes | `oltp_insert` | 28.10ms | 27.52ms | 1.0× | 2.7% | PASS |
| file_writes | `oltp_update_index` | 159.90ms | 118.95ms | 0.7× | 7.3% | PASS |
| file_writes | `oltp_update_non_index` | 130.60ms | 78.46ms | 0.6× | 4.1% | PASS |
| file_writes | `oltp_delete_insert` | 159.86ms | 88.06ms | 0.6× | 5.8% | PASS |
| file_writes | `oltp_write_only` | 112.31ms | 59.16ms | 0.5× | 6.2% | PASS |
| file_writes | `types_delete_insert` | 131.73ms | 50.17ms | 0.4× | 13.8% | PASS |
| file_writes | `oltp_read_write` | 179.59ms | 89.17ms | 0.5× | 5.9% | PASS |
| ac_reads | `oltp_point_select` | 49.60ms | 23.36ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_range_select` | 16.68ms | 8.45ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 15.35ms | 5.05ms | 0.3× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 3.23ms | 1.50ms | 0.5× | 0.8% | PASS |
| ac_reads | `oltp_distinct_range` | 3.96ms | 2.09ms | 0.5× | 0.6% | PASS |
| ac_reads | `oltp_index_scan` | 5.74ms | 3.60ms | 0.6× | 1.0% | PASS |
| ac_reads | `select_random_points` | 19.96ms | 10.64ms | 0.5× | 0.9% | PASS |
| ac_reads | `select_random_ranges` | 7.84ms | 3.07ms | 0.4× | 0.6% | PASS |
| ac_reads | `covering_index_scan` | 8.53ms | 3.23ms | 0.4× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 29.91ms | 14.36ms | 0.5× | 0.6% | PASS |
| ac_reads | `index_join` | 10.69ms | 4.90ms | 0.5× | 1.2% | PASS |
| ac_reads | `index_join_scan` | 3.57ms | 2.80ms | 0.8× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 929.00ms | 131.20ms | 0.1× | 2.8% | PASS |
| ac_reads | `table_scan` | 1.12s | 172.62ms | 0.2× | 5.3% | PASS |
| ac_reads | `oltp_read_only` | 155.72ms | 72.79ms | 0.5× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.52ms | 25.11ms | 1.1× | 22.4% | PASS |
| ac_writes | `oltp_insert_ac` | 26.16ms | 38.30ms | 1.5× | 8.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.48ms | 58.70ms | 2.2× | 20.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.57ms | 29.97ms | 1.3× | 16.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.72ms | 44.47ms | 1.7× | 10.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 25.11ms | 40.25ms | 1.6× | 10.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.96ms | 32.94ms | 1.5× | 33.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.13ms | 48.69ms | 1.6× | 20.8% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 28.02ms | 8.41ms | 0.3× | 2.6% | PASS |
| mem_reads | `oltp_range_select` | 16.53ms | 10.38ms | 0.6× | 1.9% | PASS |
| mem_reads | `oltp_sum_range` | 14.65ms | 2.97ms | 0.2× | 2.0% | PASS |
| mem_reads | `oltp_order_range` | 3.00ms | 1.61ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_distinct_range` | 3.79ms | 2.20ms | 0.6× | 1.2% | PASS |
| mem_reads | `oltp_index_scan` | 3.78ms | 1.75ms | 0.5× | 4.7% | PASS |
| mem_reads | `select_random_points` | 22.58ms | 8.59ms | 0.4× | 2.4% | PASS |
| mem_reads | `select_random_ranges` | 6.12ms | 1.26ms | 0.2× | 2.4% | PASS |
| mem_reads | `covering_index_scan` | 6.06ms | 1.24ms | 0.2× | 5.4% | PASS |
| mem_reads | `groupby_scan` | 30.52ms | 17.77ms | 0.6× | 1.0% | PASS |
| mem_reads | `index_join` | 6.25ms | 3.26ms | 0.5× | 2.4% | PASS |
| mem_reads | `index_join_scan` | 3.24ms | 2.24ms | 0.7× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 932.08ms | 130.92ms | 0.1× | 2.2% | PASS |
| mem_reads | `table_scan` | 1.19s | 165.58ms | 0.1× | 4.1% | PASS |
| mem_reads | `oltp_read_only` | 127.86ms | 61.38ms | 0.5× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 193.18ms | 69.60ms | 0.4× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 15.34ms | 8.98ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 56.83ms | 38.54ms | 0.7× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 44.52ms | 23.52ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_delete_insert` | 42.24ms | 27.45ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 23.17ms | 16.49ms | 0.7× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 27.50ms | 16.29ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_read_write` | 84.50ms | 48.98ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 90.11ms | 23.06ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 23.68ms | 11.93ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 21.66ms | 4.60ms | 0.2× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 3.74ms | 1.82ms | 0.5× | 0.6% | PASS |
| file_reads | `oltp_distinct_range` | 4.55ms | 2.42ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_index_scan` | 10.38ms | 3.37ms | 0.3× | 0.8% | PASS |
| file_reads | `select_random_points` | 29.45ms | 10.10ms | 0.3× | 1.9% | PASS |
| file_reads | `select_random_ranges` | 12.55ms | 2.77ms | 0.2× | 0.7% | PASS |
| file_reads | `covering_index_scan` | 12.77ms | 2.88ms | 0.2× | 0.9% | PASS |
| file_reads | `groupby_scan` | 30.99ms | 18.02ms | 0.6× | 1.0% | PASS |
| file_reads | `index_join` | 9.98ms | 4.38ms | 0.4× | 1.1% | PASS |
| file_reads | `index_join_scan` | 3.99ms | 2.40ms | 0.6× | 1.2% | PASS |
| file_reads | `types_table_scan` | 951.03ms | 130.57ms | 0.1× | 2.1% | PASS |
| file_reads | `table_scan` | 1.20s | 159.15ms | 0.1× | 3.8% | PASS |
| file_reads | `oltp_read_only` | 216.41ms | 81.80ms | 0.4× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 246.62ms | 134.06ms | 0.5× | 11.4% | PASS |
| file_writes | `oltp_insert` | 33.61ms | 22.01ms | 0.7× | 9.2% | PASS |
| file_writes | `oltp_update_index` | 167.05ms | 96.02ms | 0.6× | 4.5% | PASS |
| file_writes | `oltp_update_non_index` | 140.88ms | 67.35ms | 0.5× | 5.3% | PASS |
| file_writes | `oltp_delete_insert` | 136.98ms | 78.28ms | 0.6× | 7.0% | PASS |
| file_writes | `oltp_write_only` | 98.80ms | 57.77ms | 0.6× | 3.2% | PASS |
| file_writes | `types_delete_insert` | 88.29ms | 49.13ms | 0.6× | 6.3% | PASS |
| file_writes | `oltp_read_write` | 160.86ms | 90.01ms | 0.6× | 3.4% | PASS |
| ac_reads | `oltp_point_select` | 47.46ms | 22.82ms | 0.5× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 19.06ms | 11.90ms | 0.6× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 17.23ms | 4.60ms | 0.3× | 1.7% | PASS |
| ac_reads | `oltp_order_range` | 3.37ms | 1.82ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_distinct_range` | 4.15ms | 2.42ms | 0.6× | 0.6% | PASS |
| ac_reads | `oltp_index_scan` | 6.24ms | 3.38ms | 0.5× | 1.2% | PASS |
| ac_reads | `select_random_points` | 24.62ms | 10.01ms | 0.4× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 8.31ms | 2.79ms | 0.3× | 0.7% | PASS |
| ac_reads | `covering_index_scan` | 8.56ms | 2.87ms | 0.3× | 0.7% | PASS |
| ac_reads | `groupby_scan` | 30.32ms | 18.00ms | 0.6× | 1.2% | PASS |
| ac_reads | `index_join` | 7.93ms | 4.42ms | 0.6× | 1.2% | PASS |
| ac_reads | `index_join_scan` | 3.66ms | 2.42ms | 0.7× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 944.20ms | 131.11ms | 0.1× | 1.4% | PASS |
| ac_reads | `table_scan` | 1.21s | 157.84ms | 0.1× | 2.9% | PASS |
| ac_reads | `oltp_read_only` | 151.79ms | 80.64ms | 0.5× | 1.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 17.03ms | 21.52ms | 1.3× | 8.4% | PASS |
| ac_writes | `oltp_insert_ac` | 19.59ms | 37.99ms | 1.9× | 8.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 20.69ms | 48.46ms | 2.3× | 9.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 17.00ms | 31.24ms | 1.8× | 17.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 18.73ms | 43.36ms | 2.3× | 12.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 19.28ms | 38.45ms | 2.0× | 15.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 16.95ms | 34.49ms | 2.0× | 9.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 23.98ms | 40.40ms | 1.7× | 8.2% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 50s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,837 | 1,875 | 1.02× | 2,893 | 2,548 | 0.88× |
| `orm` | 78 | 70 | 0.90× | 236 | 114 | 0.48× |
| `cte` | 79 | 69 | 0.87× | 69 | 69 | 1.00× |
| `json` | 371 | 306 | 0.82× | 1,415 | 1,059 | 0.75× |
| `fp` | 34 | 35 | 1.03× | 33 | 38 | 1.15× |
| `parsenumber` | 14 | 2 | 0.14× | 14 | 2 | 0.14× |
| `orindex` | 319 | 306 | 0.96× | 324 | 313 | 0.97× |
| `star` | 21 | 22 | 1.05× | 25 | 34 | 1.36× |
| `app` | 52 | 32 | 0.62× | 158 | 173 | 1.09× |
| **TOTAL** | **2,805** | **2,717** | **0.97×** | **5,167** | **4,350** | **0.84×** |

## Version-control latency

Wall time: 5m 33s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 18.47ms | 22.00ms | 84.0% | 0.6% | PASS |
| `status_dirty_many_tables` | 19.82ms | 24.00ms | 82.6% | 0.7% | PASS |
| `diff_regular_working_one_table` | 18.96ms | 23.00ms | 82.4% | 0.7% | PASS |
| `diff_regular_working_many_tables` | 19.51ms | 23.00ms | 84.8% | 0.5% | PASS |
| `diff_stat_working_many_tables` | 19.50ms | 23.00ms | 84.8% | 0.8% | PASS |
| `diff_schema_working_many_tables` | 20.15ms | 24.00ms | 84.0% | 0.8% | PASS |
| `branch_list_many_branches` | 17.27ms | 21.00ms | 82.2% | 0.8% | PASS |
| `branch_create_delete` | 20.66ms | 28.00ms | 73.8% | 1.8% | PASS |
| `at_literal_deep_history` | 17.43ms | 21.00ms | 83.0% | 1.4% | PASS |
| `diff_literal_deep_history` | 17.79ms | 21.00ms | 84.7% | 2.0% | PASS |
| `history_literal_deep_history` | 18.48ms | 22.00ms | 84.0% | 1.3% | PASS |
| `checkout_branch_clean` | 18.64ms | 22.00ms | 84.7% | 0.8% | PASS |
| `merge_data_no_conflicts` | 20.36ms | 25.00ms | 81.5% | 1.5% | PASS |
| `merge_data_secondary_index` | 260.94ms | 300.00ms | 87.0% | 0.9% | PASS |
| `merge_schema_no_conflicts` | 17.44ms | 21.00ms | 83.1% | 1.0% | PASS |
| `merge_data_conflicts` | 21.89ms | 26.00ms | 84.2% | 0.6% | PASS |
| `merge_data_conflicts_with_resolve` | 23.35ms | 29.00ms | 80.5% | 0.4% | PASS |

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

candidate: adb59fc.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 417.746 | 402.832–640.470 | 31.397 | 239.38 | 107967242 |
| push_initial | candidate | 561.746 | 551.827–653.614 | 192.856 | 178.02 | 107956976 |
| clone_initial | candidate | 556.717 | 555.287–557.149 | 191.822 | 179.62 | 108474990 |
| push_noop | candidate | 0.528 | 0.502–0.536 | 0.246 | — | 0 |
| fetch_noop | candidate | 0.089 | 0.084–0.090 | 0.090 | — | 0 |
| push_incremental | candidate | 54.957 | 50.273–68.783 | 33.949 | 18.20 | 7909775 |
| fetch_incremental | candidate | 61.383 | 57.778–64.010 | 40.823 | 16.29 | 7910084 |
| pull_fast_forward | candidate | 68.660 | 60.271–178.829 | 41.575 | 14.56 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.80 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.70 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.05 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.05 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.05 | 9.907 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 47.05 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.05 | 18.657 | 8.956 | 824 | 140 |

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

candidate: adb59fc.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2643.099 | 2628.408–2661.237 | 385.472 | 378.34 | 1079662637 |
| push_initial | candidate | 3935.205 | 3920.464–3953.011 | 1837.723 | 254.12 | 1079566479 |
| clone_initial | candidate | 2670.477 | 2660.795–2670.680 | 1872.707 | 374.46 | 1102407281 |
| push_noop | candidate | 0.743 | 0.700–0.755 | 0.308 | — | 0 |
| fetch_noop | candidate | 0.107 | 0.106–0.107 | 0.108 | — | 0 |
| push_incremental | candidate | 165.049 | 164.560–165.706 | 159.330 | 6.06 | 15821583 |
| fetch_incremental | candidate | 304.814 | 302.255–318.620 | 298.279 | 3.28 | 15822093 |
| pull_fast_forward | candidate | 273.535 | 272.305–277.300 | 266.065 | 3.66 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 139.38 | 1102.641 | 1079.567 | 23177 | 16530 |
| clone_initial | candidate | 145.64 | 1102.673 | 1103.453 | 23234 | 16950 |
| push_noop | candidate | 50.05 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 50.05 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.50 | 30.846 | 15.822 | 4090 | 245 |
| fetch_incremental | candidate | 50.05 | 42.054 | 15.822 | 5982 | 245 |
| pull_fast_forward | candidate | 50.05 | 42.057 | 16.868 | 5998 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
