# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-25 10:52 UTC
>
> Commit: [`3d5f09284e93f9d852b421d663f925dfc1a920a8`](https://github.com/dolthub/doltlite/commit/3d5f09284e93f9d852b421d663f925dfc1a920a8)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/51763490960)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.41× | 2.1% | **PASS** |
| Writes | 0.63× | 1.3% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.36× | 1.7% | **PASS** |
| Writes | 0.55× | 2.5% | **PASS** |
| Autocommit writes | 1.47× | 3.7% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.41× | 0.41× | +0.1% (+0.00×) | **PASS** |
| In-memory Writes | 0.63× | 0.63× | +0.5% (+0.00×) | **PASS** |
| Worst workload (`index_join_scan`) | 0.73× | 0.79× | +7.7% (+0.06×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.39× | 2.0% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.38× | 1.5% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.46× | 3.9% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.41× | 2.5% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.63× | 1.4% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.66× | 1.3% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.66× | 1.7% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.58× | 1.0% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.34× | 1.5% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.33× | 1.7% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.37× | 1.9% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.40× | 2.0% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.50× | 2.1% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.47× | 3.2% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.69× | 3.2% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.56× | 2.4% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.44× | 1.3% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.41× | 1.6% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.47× | 2.0% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.43× | 2.1% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.44× | 5.2% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.43× | 5.7% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.52× | 2.5% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.49× | 1.6% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.54ms | 8.01ms | 0.3× | 2.4% | PASS |
| mem_reads | `oltp_range_select` | 10.36ms | 6.34ms | 0.6× | 2.4% | PASS |
| mem_reads | `oltp_sum_range` | 9.38ms | 2.28ms | 0.2× | 2.1% | PASS |
| mem_reads | `oltp_order_range` | 2.54ms | 1.30ms | 0.5× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 3.60ms | 2.02ms | 0.6× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 3.88ms | 1.55ms | 0.4× | 2.2% | PASS |
| mem_reads | `select_random_points` | 12.47ms | 5.40ms | 0.4× | 2.1% | PASS |
| mem_reads | `select_random_ranges` | 4.58ms | 1.15ms | 0.3× | 3.2% | PASS |
| mem_reads | `covering_index_scan` | 7.85ms | 1.27ms | 0.2× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 30.00ms | 15.76ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join` | 5.80ms | 2.88ms | 0.5× | 1.5% | PASS |
| mem_reads | `index_join_scan` | 3.13ms | 1.84ms | 0.6× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 1.08s | 146.45ms | 0.1× | 2.0% | PASS |
| mem_reads | `table_scan` | 1.16s | 164.46ms | 0.1× | 1.1% | PASS |
| mem_reads | `oltp_read_only` | 107.62ms | 50.50ms | 0.5× | 2.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 180.22ms | 71.17ms | 0.4× | 1.5% | PASS |
| mem_writes | `oltp_insert` | 15.31ms | 8.65ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 49.83ms | 37.49ms | 0.8× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 34.58ms | 21.61ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 45.48ms | 30.32ms | 0.7× | 1.8% | PASS |
| mem_writes | `oltp_write_only` | 22.59ms | 17.25ms | 0.8× | 1.5% | PASS |
| mem_writes | `types_delete_insert` | 24.43ms | 15.04ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 66.23ms | 43.23ms | 0.7× | 1.4% | PASS |
| file_reads | `oltp_point_select` | 88.46ms | 22.34ms | 0.3× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 17.24ms | 7.88ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 17.31ms | 3.98ms | 0.2× | 1.9% | PASS |
| file_reads | `oltp_order_range` | 3.39ms | 1.52ms | 0.4× | 2.5% | PASS |
| file_reads | `oltp_distinct_range` | 4.50ms | 2.24ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 10.88ms | 3.26ms | 0.3× | 1.1% | PASS |
| file_reads | `select_random_points` | 20.35ms | 7.20ms | 0.4× | 2.1% | PASS |
| file_reads | `select_random_ranges` | 11.46ms | 2.71ms | 0.2× | 1.0% | PASS |
| file_reads | `covering_index_scan` | 15.20ms | 2.96ms | 0.2× | 1.6% | PASS |
| file_reads | `groupby_scan` | 31.18ms | 16.07ms | 0.5× | 0.6% | PASS |
| file_reads | `index_join` | 9.78ms | 3.91ms | 0.4× | 1.6% | PASS |
| file_reads | `index_join_scan` | 4.12ms | 2.06ms | 0.5× | 2.1% | PASS |
| file_reads | `types_table_scan` | 1.05s | 146.86ms | 0.1× | 0.6% | PASS |
| file_reads | `table_scan` | 1.16s | 164.44ms | 0.1× | 0.8% | PASS |
| file_reads | `oltp_read_only` | 199.18ms | 70.53ms | 0.4× | 1.2% | PASS |
| file_writes | `oltp_bulk_insert` | 195.09ms | 83.80ms | 0.4× | 1.4% | PASS |
| file_writes | `oltp_insert` | 21.96ms | 10.34ms | 0.5× | 1.3% | PASS |
| file_writes | `oltp_update_index` | 77.85ms | 45.38ms | 0.6× | 2.5% | PASS |
| file_writes | `oltp_update_non_index` | 59.03ms | 28.16ms | 0.5× | 3.1% | PASS |
| file_writes | `oltp_delete_insert` | 68.10ms | 35.62ms | 0.5× | 2.6% | PASS |
| file_writes | `oltp_write_only` | 45.11ms | 22.12ms | 0.5× | 2.0% | PASS |
| file_writes | `types_delete_insert` | 40.54ms | 20.30ms | 0.5× | 2.0% | PASS |
| file_writes | `oltp_read_write` | 91.26ms | 47.76ms | 0.5× | 2.2% | PASS |
| ac_reads | `oltp_point_select` | 46.06ms | 22.50ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_range_select` | 13.15ms | 7.90ms | 0.6× | 2.6% | PASS |
| ac_reads | `oltp_sum_range` | 11.99ms | 3.89ms | 0.3× | 1.3% | PASS |
| ac_reads | `oltp_order_range` | 2.88ms | 1.51ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 3.97ms | 2.22ms | 0.6× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 6.42ms | 3.26ms | 0.5× | 2.0% | PASS |
| ac_reads | `select_random_points` | 16.06ms | 7.32ms | 0.5× | 2.6% | PASS |
| ac_reads | `select_random_ranges` | 6.94ms | 2.70ms | 0.4× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 10.34ms | 2.90ms | 0.3× | 1.3% | PASS |
| ac_reads | `groupby_scan` | 30.49ms | 16.10ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 7.16ms | 3.86ms | 0.5× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 3.74ms | 2.11ms | 0.6× | 3.3% | PASS |
| ac_reads | `types_table_scan` | 1.05s | 146.90ms | 0.1× | 0.7% | PASS |
| ac_reads | `table_scan` | 1.17s | 164.84ms | 0.1× | 1.1% | PASS |
| ac_reads | `oltp_read_only` | 136.38ms | 70.22ms | 0.5× | 1.5% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 20.04ms | 25.11ms | 1.3× | 7.4% | PASS |
| ac_writes | `oltp_insert_ac` | 22.61ms | 31.90ms | 1.4× | 5.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.54ms | 40.02ms | 1.6× | 4.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.80ms | 28.57ms | 1.3× | 5.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 23.11ms | 35.57ms | 1.5× | 4.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 22.04ms | 33.49ms | 1.5× | 5.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 19.86ms | 29.82ms | 1.5× | 4.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 27.51ms | 38.30ms | 1.4× | 5.3% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 34.50ms | 10.23ms | 0.3× | 1.2% | PASS |
| mem_reads | `oltp_range_select` | 15.74ms | 7.98ms | 0.5× | 2.3% | PASS |
| mem_reads | `oltp_sum_range` | 14.39ms | 3.36ms | 0.2× | 1.4% | PASS |
| mem_reads | `oltp_order_range` | 3.08ms | 1.48ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_distinct_range` | 4.16ms | 2.22ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 3.85ms | 1.80ms | 0.5× | 2.4% | PASS |
| mem_reads | `select_random_points` | 20.57ms | 9.97ms | 0.5× | 2.1% | PASS |
| mem_reads | `select_random_ranges` | 6.28ms | 1.66ms | 0.3× | 2.1% | PASS |
| mem_reads | `covering_index_scan` | 7.93ms | 1.48ms | 0.2× | 1.5% | PASS |
| mem_reads | `groupby_scan` | 33.83ms | 17.02ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 9.89ms | 3.67ms | 0.4× | 1.5% | PASS |
| mem_reads | `index_join_scan` | 3.58ms | 2.49ms | 0.7× | 2.3% | PASS |
| mem_reads | `types_table_scan` | 1.06s | 156.02ms | 0.1× | 0.4% | PASS |
| mem_reads | `table_scan` | 1.22s | 178.30ms | 0.1× | 1.5% | PASS |
| mem_reads | `oltp_read_only` | 134.30ms | 58.02ms | 0.4× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 239.15ms | 105.96ms | 0.4× | 1.2% | PASS |
| mem_writes | `oltp_insert` | 17.96ms | 13.43ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 63.99ms | 51.10ms | 0.8× | 1.0% | PASS |
| mem_writes | `oltp_update_non_index` | 47.08ms | 29.82ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 52.76ms | 36.73ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 26.91ms | 22.12ms | 0.8× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 38.36ms | 21.13ms | 0.6× | 1.9% | PASS |
| mem_writes | `oltp_read_write` | 97.56ms | 59.61ms | 0.6× | 1.9% | PASS |
| file_reads | `oltp_point_select` | 101.55ms | 24.74ms | 0.2× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 23.47ms | 9.53ms | 0.4× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 21.98ms | 4.95ms | 0.2× | 2.2% | PASS |
| file_reads | `oltp_order_range` | 4.08ms | 1.75ms | 0.4× | 2.3% | PASS |
| file_reads | `oltp_distinct_range` | 5.16ms | 2.46ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_index_scan` | 10.66ms | 3.61ms | 0.3× | 1.0% | PASS |
| file_reads | `select_random_points` | 30.58ms | 12.02ms | 0.4× | 2.0% | PASS |
| file_reads | `select_random_ranges` | 13.63ms | 3.23ms | 0.2× | 1.7% | PASS |
| file_reads | `covering_index_scan` | 14.78ms | 3.30ms | 0.2× | 1.3% | PASS |
| file_reads | `groupby_scan` | 35.38ms | 17.42ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 14.64ms | 5.00ms | 0.3× | 2.1% | PASS |
| file_reads | `index_join_scan` | 4.72ms | 2.73ms | 0.6× | 2.0% | PASS |
| file_reads | `types_table_scan` | 1.07s | 157.20ms | 0.1× | 0.6% | PASS |
| file_reads | `table_scan` | 1.23s | 181.45ms | 0.1× | 1.7% | PASS |
| file_reads | `oltp_read_only` | 239.29ms | 79.91ms | 0.3× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 266.98ms | 125.74ms | 0.5× | 1.5% | PASS |
| file_writes | `oltp_insert` | 26.18ms | 15.97ms | 0.6× | 2.2% | PASS |
| file_writes | `oltp_update_index` | 135.73ms | 65.33ms | 0.5× | 5.0% | PASS |
| file_writes | `oltp_update_non_index` | 98.73ms | 40.07ms | 0.4× | 15.0% | PASS |
| file_writes | `oltp_delete_insert` | 99.41ms | 47.51ms | 0.5× | 2.4% | PASS |
| file_writes | `oltp_write_only` | 75.98ms | 30.80ms | 0.4× | 13.2% | PASS |
| file_writes | `types_delete_insert` | 72.11ms | 29.29ms | 0.4× | 2.9% | PASS |
| file_writes | `oltp_read_write` | 142.27ms | 67.46ms | 0.5× | 3.5% | PASS |
| ac_reads | `oltp_point_select` | 58.48ms | 24.74ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 19.95ms | 9.61ms | 0.5× | 1.8% | PASS |
| ac_reads | `oltp_sum_range` | 18.34ms | 5.07ms | 0.3× | 1.6% | PASS |
| ac_reads | `oltp_order_range` | 3.60ms | 1.72ms | 0.5× | 3.0% | PASS |
| ac_reads | `oltp_distinct_range` | 4.71ms | 2.46ms | 0.5× | 2.2% | PASS |
| ac_reads | `oltp_index_scan` | 6.60ms | 3.61ms | 0.5× | 1.9% | PASS |
| ac_reads | `select_random_points` | 25.47ms | 11.96ms | 0.5× | 2.8% | PASS |
| ac_reads | `select_random_ranges` | 9.26ms | 3.23ms | 0.3× | 1.5% | PASS |
| ac_reads | `covering_index_scan` | 10.68ms | 3.30ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 35.00ms | 17.34ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 12.49ms | 5.03ms | 0.4× | 2.1% | PASS |
| ac_reads | `index_join_scan` | 4.30ms | 2.70ms | 0.6× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 1.11s | 159.99ms | 0.1× | 1.1% | PASS |
| ac_reads | `table_scan` | 1.27s | 182.23ms | 0.1× | 1.6% | PASS |
| ac_reads | `oltp_read_only` | 169.94ms | 79.23ms | 0.5× | 1.5% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.04ms | 26.11ms | 1.2× | 6.1% | PASS |
| ac_writes | `oltp_insert_ac` | 23.10ms | 31.41ms | 1.4× | 5.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 24.78ms | 41.67ms | 1.7× | 5.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.20ms | 30.09ms | 1.4× | 8.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.14ms | 38.40ms | 1.6× | 5.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.67ms | 35.82ms | 1.5× | 7.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.05ms | 30.59ms | 1.5× | 5.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.10ms | 39.44ms | 1.4× | 5.1% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 22.07ms | 7.95ms | 0.4× | 3.0% | PASS |
| mem_reads | `oltp_range_select` | 9.12ms | 4.98ms | 0.5× | 5.2% | PASS |
| mem_reads | `oltp_sum_range` | 8.38ms | 2.75ms | 0.3× | 6.3% | PASS |
| mem_reads | `oltp_order_range` | 1.99ms | 959µs | 0.5× | 3.2% | PASS |
| mem_reads | `oltp_distinct_range` | 2.33ms | 1.28ms | 0.6× | 2.4% | PASS |
| mem_reads | `oltp_index_scan` | 2.29ms | 1.50ms | 0.7× | 4.4% | PASS |
| mem_reads | `select_random_points` | 12.69ms | 7.42ms | 0.6× | 5.5% | PASS |
| mem_reads | `select_random_ranges` | 3.86ms | 1.22ms | 0.3× | 5.6% | PASS |
| mem_reads | `covering_index_scan` | 3.87ms | 1.11ms | 0.3× | 5.1% | PASS |
| mem_reads | `groupby_scan` | 19.37ms | 9.11ms | 0.5× | 1.9% | PASS |
| mem_reads | `index_join` | 7.08ms | 2.77ms | 0.4× | 5.6% | PASS |
| mem_reads | `index_join_scan` | 2.06ms | 2.43ms | 1.2× | 3.9% | PASS |
| mem_reads | `types_table_scan` | 648.85ms | 93.22ms | 0.1× | 1.1% | PASS |
| mem_reads | `table_scan` | 768.08ms | 109.55ms | 0.1× | 1.0% | PASS |
| mem_reads | `oltp_read_only` | 80.09ms | 34.13ms | 0.4× | 1.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 136.34ms | 59.34ms | 0.4× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 10.95ms | 8.17ms | 0.7× | 1.7% | PASS |
| mem_writes | `oltp_update_index` | 40.56ms | 32.96ms | 0.8× | 1.9% | PASS |
| mem_writes | `oltp_update_non_index` | 32.28ms | 19.64ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_delete_insert` | 33.66ms | 24.39ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 18.22ms | 14.61ms | 0.8× | 2.2% | PASS |
| mem_writes | `types_delete_insert` | 24.70ms | 13.34ms | 0.5× | 1.8% | PASS |
| mem_writes | `oltp_read_write` | 57.22ms | 36.55ms | 0.6× | 2.7% | PASS |
| file_reads | `oltp_point_select` | 73.19ms | 19.60ms | 0.3× | 2.1% | PASS |
| file_reads | `oltp_range_select` | 15.46ms | 6.41ms | 0.4× | 2.6% | PASS |
| file_reads | `oltp_sum_range` | 15.14ms | 4.12ms | 0.3× | 2.4% | PASS |
| file_reads | `oltp_order_range` | 2.69ms | 1.19ms | 0.4× | 1.9% | PASS |
| file_reads | `oltp_distinct_range` | 3.11ms | 1.49ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_index_scan` | 7.67ms | 3.02ms | 0.4× | 2.4% | PASS |
| file_reads | `select_random_points` | 19.40ms | 8.80ms | 0.5× | 2.9% | PASS |
| file_reads | `select_random_ranges` | 9.13ms | 2.47ms | 0.3× | 1.9% | PASS |
| file_reads | `covering_index_scan` | 9.20ms | 2.56ms | 0.3× | 2.9% | PASS |
| file_reads | `groupby_scan` | 19.87ms | 9.22ms | 0.5× | 1.3% | PASS |
| file_reads | `index_join` | 10.33ms | 3.83ms | 0.4× | 4.2% | PASS |
| file_reads | `index_join_scan` | 3.18ms | 2.56ms | 0.8× | 1.6% | PASS |
| file_reads | `types_table_scan` | 651.19ms | 93.15ms | 0.1× | 1.1% | PASS |
| file_reads | `table_scan` | 743.16ms | 107.06ms | 0.1× | 1.4% | PASS |
| file_reads | `oltp_read_only` | 146.78ms | 49.56ms | 0.3× | 1.4% | PASS |
| file_writes | `oltp_bulk_insert` | 199.60ms | 118.78ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_insert` | 19.08ms | 27.72ms | 1.5× | 1.6% | PASS |
| file_writes | `oltp_update_index` | 140.88ms | 107.84ms | 0.8× | 0.6% | PASS |
| file_writes | `oltp_update_non_index` | 120.63ms | 68.72ms | 0.6× | 3.2% | PASS |
| file_writes | `oltp_delete_insert` | 144.69ms | 79.02ms | 0.5× | 3.1% | PASS |
| file_writes | `oltp_write_only` | 97.15ms | 58.83ms | 0.6× | 3.8% | PASS |
| file_writes | `types_delete_insert` | 101.49ms | 44.35ms | 0.4× | 5.9% | PASS |
| file_writes | `oltp_read_write` | 136.58ms | 78.80ms | 0.6× | 3.5% | PASS |
| ac_reads | `oltp_point_select` | 38.95ms | 19.24ms | 0.5× | 2.5% | PASS |
| ac_reads | `oltp_range_select` | 12.32ms | 6.46ms | 0.5× | 2.6% | PASS |
| ac_reads | `oltp_sum_range` | 11.84ms | 4.16ms | 0.4× | 2.0% | PASS |
| ac_reads | `oltp_order_range` | 2.46ms | 1.21ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_distinct_range` | 2.94ms | 1.54ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_index_scan` | 4.65ms | 3.21ms | 0.7× | 2.0% | PASS |
| ac_reads | `select_random_points` | 17.32ms | 9.20ms | 0.5× | 3.8% | PASS |
| ac_reads | `select_random_ranges` | 6.34ms | 2.62ms | 0.4× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 6.29ms | 2.81ms | 0.4× | 2.3% | PASS |
| ac_reads | `groupby_scan` | 20.22ms | 9.45ms | 0.5× | 1.6% | PASS |
| ac_reads | `index_join` | 9.30ms | 4.38ms | 0.5× | 4.8% | PASS |
| ac_reads | `index_join_scan` | 3.05ms | 2.64ms | 0.9× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 669.86ms | 96.83ms | 0.1× | 1.2% | PASS |
| ac_reads | `table_scan` | 758.38ms | 108.24ms | 0.1× | 1.0% | PASS |
| ac_reads | `oltp_read_only` | 100.58ms | 50.56ms | 0.5× | 1.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.19ms | 21.81ms | 0.9× | 2.3% | PASS |
| ac_writes | `oltp_insert_ac` | 26.09ms | 38.25ms | 1.5× | 2.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.75ms | 51.80ms | 2.0× | 2.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 19.99ms | 28.09ms | 1.4× | 2.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.57ms | 41.83ms | 1.6× | 2.1% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.42ms | 40.33ms | 1.7× | 1.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 19.95ms | 30.68ms | 1.5× | 3.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 27.45ms | 41.20ms | 1.5× | 2.7% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.27ms | 7.03ms | 0.3× | 4.0% | PASS |
| mem_reads | `oltp_range_select` | 13.78ms | 8.88ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 12.68ms | 2.39ms | 0.2× | 4.9% | PASS |
| mem_reads | `oltp_order_range` | 2.47ms | 1.38ms | 0.6× | 2.3% | PASS |
| mem_reads | `oltp_distinct_range` | 3.23ms | 1.85ms | 0.6× | 1.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.10ms | 1.32ms | 0.4× | 3.6% | PASS |
| mem_reads | `select_random_points` | 20.15ms | 7.15ms | 0.4× | 4.8% | PASS |
| mem_reads | `select_random_ranges` | 5.06ms | 960µs | 0.2× | 5.0% | PASS |
| mem_reads | `covering_index_scan` | 4.89ms | 1.04ms | 0.2× | 4.7% | PASS |
| mem_reads | `groupby_scan` | 24.40ms | 14.28ms | 0.6× | 0.7% | PASS |
| mem_reads | `index_join` | 5.81ms | 2.98ms | 0.5× | 2.5% | PASS |
| mem_reads | `index_join_scan` | 2.80ms | 1.95ms | 0.7× | 6.2% | PASS |
| mem_reads | `types_table_scan` | 771.68ms | 136.29ms | 0.2× | 0.3% | PASS |
| mem_reads | `table_scan` | 879.87ms | 150.25ms | 0.2× | 1.7% | PASS |
| mem_reads | `oltp_read_only` | 97.36ms | 50.71ms | 0.5× | 0.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 150.01ms | 52.02ms | 0.3× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 12.35ms | 6.59ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 45.50ms | 29.55ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 33.21ms | 17.65ms | 0.5× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 34.06ms | 21.09ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 18.66ms | 12.35ms | 0.7× | 1.1% | PASS |
| mem_writes | `types_delete_insert` | 21.25ms | 13.86ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 65.70ms | 40.76ms | 0.6× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 42.07ms | 11.09ms | 0.3× | 1.3% | PASS |
| file_reads | `oltp_range_select` | 15.89ms | 9.45ms | 0.6× | 1.0% | PASS |
| file_reads | `oltp_sum_range` | 15.28ms | 3.17ms | 0.2× | 2.5% | PASS |
| file_reads | `oltp_order_range` | 2.81ms | 1.50ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_distinct_range` | 3.44ms | 1.97ms | 0.6× | 2.7% | PASS |
| file_reads | `oltp_index_scan` | 5.29ms | 2.03ms | 0.4× | 4.1% | PASS |
| file_reads | `select_random_points` | 22.87ms | 8.91ms | 0.4× | 2.1% | PASS |
| file_reads | `select_random_ranges` | 7.25ms | 1.47ms | 0.2× | 1.9% | PASS |
| file_reads | `covering_index_scan` | 7.01ms | 1.50ms | 0.2× | 3.5% | PASS |
| file_reads | `groupby_scan` | 24.67ms | 14.42ms | 0.6× | 0.9% | PASS |
| file_reads | `index_join` | 7.06ms | 3.39ms | 0.5× | 2.6% | PASS |
| file_reads | `index_join_scan` | 3.16ms | 2.27ms | 0.7× | 2.9% | PASS |
| file_reads | `types_table_scan` | 769.84ms | 137.01ms | 0.2× | 0.4% | PASS |
| file_reads | `table_scan` | 874.29ms | 151.35ms | 0.2× | 2.0% | PASS |
| file_reads | `oltp_read_only` | 125.11ms | 56.26ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 159.73ms | 61.48ms | 0.4× | 1.3% | PASS |
| file_writes | `oltp_insert` | 15.66ms | 8.46ms | 0.5× | 2.2% | PASS |
| file_writes | `oltp_update_index` | 57.58ms | 35.67ms | 0.6× | 1.9% | PASS |
| file_writes | `oltp_update_non_index` | 43.87ms | 22.22ms | 0.5× | 2.6% | PASS |
| file_writes | `oltp_delete_insert` | 45.33ms | 26.06ms | 0.6× | 2.5% | PASS |
| file_writes | `oltp_write_only` | 28.64ms | 17.38ms | 0.6× | 2.5% | PASS |
| file_writes | `types_delete_insert` | 29.69ms | 18.46ms | 0.6× | 3.1% | PASS |
| file_writes | `oltp_read_write` | 76.12ms | 45.42ms | 0.6× | 1.0% | PASS |
| ac_reads | `oltp_point_select` | 28.40ms | 10.81ms | 0.4× | 1.8% | PASS |
| ac_reads | `oltp_range_select` | 14.73ms | 9.48ms | 0.6× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 14.06ms | 3.23ms | 0.2× | 2.9% | PASS |
| ac_reads | `oltp_order_range` | 2.71ms | 1.50ms | 0.6× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.39ms | 1.96ms | 0.6× | 0.8% | PASS |
| ac_reads | `oltp_index_scan` | 3.95ms | 2.02ms | 0.5× | 3.3% | PASS |
| ac_reads | `select_random_points` | 20.73ms | 8.32ms | 0.4× | 4.1% | PASS |
| ac_reads | `select_random_ranges` | 5.71ms | 1.37ms | 0.2× | 3.5% | PASS |
| ac_reads | `covering_index_scan` | 5.63ms | 1.48ms | 0.3× | 4.2% | PASS |
| ac_reads | `groupby_scan` | 24.48ms | 14.40ms | 0.6× | 0.7% | PASS |
| ac_reads | `index_join` | 6.37ms | 3.37ms | 0.5× | 2.1% | PASS |
| ac_reads | `index_join_scan` | 3.05ms | 2.18ms | 0.7× | 4.8% | PASS |
| ac_reads | `types_table_scan` | 768.51ms | 136.23ms | 0.2× | 0.4% | PASS |
| ac_reads | `table_scan` | 883.96ms | 151.04ms | 0.2× | 2.4% | PASS |
| ac_reads | `oltp_read_only` | 105.49ms | 56.00ms | 0.5× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.41ms | 9.94ms | 1.2× | 0.6% | PASS |
| ac_writes | `oltp_insert_ac` | 9.46ms | 14.18ms | 1.5× | 2.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.14ms | 17.39ms | 1.7× | 1.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.62ms | 12.01ms | 1.4× | 1.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.25ms | 15.53ms | 1.7× | 1.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.40ms | 14.82ms | 1.6× | 1.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.27ms | 12.69ms | 1.5× | 2.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.55ms | 16.77ms | 1.3× | 2.0% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 1m 58s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,641 | 1,627 | 0.99× | 1,851 | 1,863 | 1.01× |
| `orm` | 64 | 56 | 0.88× | 102 | 68 | 0.67× |
| `cte` | 69 | 60 | 0.87× | 59 | 61 | 1.03× |
| `json` | 304 | 291 | 0.96× | 525 | 493 | 0.94× |
| `fp` | 31 | 30 | 0.97× | 30 | 33 | 1.10× |
| `parsenumber` | 12 | 2 | 0.17× | 12 | 1 | 0.08× |
| `orindex` | 241 | 223 | 0.93× | 243 | 226 | 0.93× |
| `star` | 19 | 20 | 1.05× | 19 | 26 | 1.37× |
| `app` | 46 | 27 | 0.59× | 140 | 153 | 1.09× |
| **TOTAL** | **2,427** | **2,336** | **0.96×** | **2,981** | **2,924** | **0.98×** |

## Version-control latency

Wall time: 4m 14s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 16.35ms | 22.00ms | 74.3% | 1.0% | PASS |
| `status_dirty_many_tables` | 18.10ms | 24.00ms | 75.4% | 0.9% | PASS |
| `diff_regular_working_one_table` | 16.94ms | 23.00ms | 73.6% | 0.8% | PASS |
| `diff_regular_working_many_tables` | 17.45ms | 23.00ms | 75.9% | 0.8% | PASS |
| `diff_stat_working_many_tables` | 17.57ms | 23.00ms | 76.4% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 18.29ms | 24.00ms | 76.2% | 0.8% | PASS |
| `branch_list_many_branches` | 14.91ms | 21.00ms | 71.0% | 0.7% | PASS |
| `branch_create_delete` | 16.81ms | 28.00ms | 60.0% | 0.9% | PASS |
| `at_literal_deep_history` | 14.72ms | 21.00ms | 70.1% | 0.6% | PASS |
| `diff_literal_deep_history` | 15.08ms | 21.00ms | 71.8% | 0.7% | PASS |
| `history_literal_deep_history` | 15.75ms | 22.00ms | 71.6% | 1.4% | PASS |
| `checkout_branch_clean` | 16.88ms | 22.00ms | 76.7% | 1.2% | PASS |
| `merge_data_no_conflicts` | 18.15ms | 25.00ms | 72.6% | 0.7% | PASS |
| `merge_data_secondary_index` | 174.63ms | 300.00ms | 58.2% | 0.5% | PASS |
| `merge_schema_no_conflicts` | 15.55ms | 21.00ms | 74.0% | 1.6% | PASS |
| `merge_data_conflicts` | 20.01ms | 26.00ms | 77.0% | 0.7% | PASS |
| `merge_data_conflicts_with_resolve` | 21.56ms | 29.00ms | 74.3% | 0.9% | PASS |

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

candidate: 3d5f092.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 46.266 | 45.852–60.974 | 44.820 | 2161.41 | 107967242 |
| push_initial | candidate | 160.713 | 159.989–170.261 | 158.289 | 622.23 | 107956976 |
| clone_initial | candidate | 179.047 | 175.055–184.489 | 172.827 | 558.51 | 108474990 |
| push_noop | candidate | 0.341 | 0.290–0.405 | 0.166 | — | 0 |
| fetch_noop | candidate | 0.061 | 0.053–0.077 | 0.062 | — | 0 |
| push_incremental | candidate | 29.880 | 28.938–32.081 | 28.642 | 33.47 | 7909775 |
| fetch_incremental | candidate | 35.898 | 35.026–36.254 | 34.730 | 27.86 | 7910084 |
| pull_fast_forward | candidate | 36.693 | 35.987–37.316 | 35.153 | 27.25 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.75 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.70 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 46.87 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 46.87 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 46.87 | 9.907 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 46.87 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 46.87 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 3d5f092.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 4107.716 | 3963.834–4171.974 | 545.045 | 243.44 | 1079662637 |
| push_initial | candidate | 4011.022 | 3999.141–4018.638 | 1378.604 | 249.31 | 1079566479 |
| clone_initial | candidate | 3950.770 | 3760.242–3967.785 | 1448.554 | 253.12 | 1102407281 |
| push_noop | candidate | 0.411 | 0.373–0.462 | 0.174 | — | 0 |
| fetch_noop | candidate | 0.057 | 0.057–0.058 | 0.058 | — | 0 |
| push_incremental | candidate | 129.274 | 129.179–133.666 | 127.552 | 7.74 | 15821583 |
| fetch_incremental | candidate | 250.118 | 241.965–251.530 | 248.172 | 4.00 | 15822093 |
| pull_fast_forward | candidate | 250.858 | 249.548–253.458 | 247.754 | 3.99 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 139.00 | 1102.903 | 1079.567 | 23241 | 16530 |
| clone_initial | candidate | 143.84 | 1102.935 | 1103.453 | 23298 | 16950 |
| push_noop | candidate | 49.77 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.77 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.44 | 31.473 | 15.822 | 4243 | 245 |
| fetch_incremental | candidate | 49.77 | 42.681 | 15.822 | 6135 | 245 |
| pull_fast_forward | candidate | 49.77 | 42.684 | 16.868 | 6151 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
