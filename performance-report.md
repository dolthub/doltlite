# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-29 10:55 UTC
>
> Commit: [`219f3ebf55a486a356a60128a7b21c2d231b4b9b`](https://github.com/dolthub/doltlite/commit/219f3ebf55a486a356a60128a7b21c2d231b4b9b)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/52491861729)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.40× | 1.6% | **PASS** |
| Writes | 0.63× | 1.4% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.35× | 1.4% | **PASS** |
| Writes | 0.55× | 2.4% | **PASS** |
| Autocommit writes | 1.61× | 8.2% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.41× | 0.40× | -3.4% (-0.01×) | **PASS** |
| In-memory Writes | 0.63× | 0.63× | +0.0% (+0.00×) | **PASS** |
| Worst workload (`oltp_order_range`) | 0.49× | 0.51× | +3.4% (+0.02×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.39× | 1.4% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.38× | 2.5% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.43× | 1.3% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.39× | 2.3% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.63× | 1.2% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.65× | 1.7% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.67× | 1.2% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.57× | 1.7% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.34× | 1.4% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.33× | 1.7% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.39× | 1.3% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.35× | 1.5% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.51× | 2.3% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.46× | 3.4% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.68× | 1.1% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.56× | 11.3% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.44× | 1.1% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.41× | 2.2% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.44× | 1.2% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.44× | 1.2% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.41× | 8.5% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.38× | 6.8% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.74× | 5.2% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.90× | 38.9% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.40ms | 7.99ms | 0.3× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 10.48ms | 6.38ms | 0.6× | 1.6% | PASS |
| mem_reads | `oltp_sum_range` | 9.66ms | 2.41ms | 0.2× | 1.6% | PASS |
| mem_reads | `oltp_order_range` | 2.56ms | 1.31ms | 0.5× | 1.9% | PASS |
| mem_reads | `oltp_distinct_range` | 3.61ms | 2.05ms | 0.6× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.88ms | 1.62ms | 0.4× | 1.9% | PASS |
| mem_reads | `select_random_points` | 13.09ms | 5.78ms | 0.4× | 2.1% | PASS |
| mem_reads | `select_random_ranges` | 4.67ms | 1.20ms | 0.3× | 2.1% | PASS |
| mem_reads | `covering_index_scan` | 7.88ms | 1.30ms | 0.2× | 1.3% | PASS |
| mem_reads | `groupby_scan` | 30.11ms | 15.83ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 5.76ms | 2.90ms | 0.5× | 1.2% | PASS |
| mem_reads | `index_join_scan` | 3.18ms | 1.86ms | 0.6× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 1.05s | 146.27ms | 0.1× | 0.5% | PASS |
| mem_reads | `table_scan` | 1.18s | 164.79ms | 0.1× | 1.2% | PASS |
| mem_reads | `oltp_read_only` | 103.20ms | 49.62ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 180.17ms | 70.77ms | 0.4× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 15.29ms | 8.71ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 50.15ms | 37.98ms | 0.8× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 34.71ms | 21.97ms | 0.6× | 1.8% | PASS |
| mem_writes | `oltp_delete_insert` | 44.67ms | 29.64ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 21.91ms | 16.91ms | 0.8× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 24.78ms | 15.18ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_read_write` | 66.90ms | 43.64ms | 0.7× | 1.2% | PASS |
| file_reads | `oltp_point_select` | 88.28ms | 22.32ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 16.62ms | 7.84ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_sum_range` | 16.45ms | 3.89ms | 0.2× | 1.6% | PASS |
| file_reads | `oltp_order_range` | 3.29ms | 1.56ms | 0.5× | 2.7% | PASS |
| file_reads | `oltp_distinct_range` | 4.36ms | 2.24ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 10.88ms | 3.22ms | 0.3× | 1.4% | PASS |
| file_reads | `select_random_points` | 19.76ms | 7.18ms | 0.4× | 1.8% | PASS |
| file_reads | `select_random_ranges` | 11.31ms | 2.68ms | 0.2× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 14.82ms | 2.90ms | 0.2× | 1.3% | PASS |
| file_reads | `groupby_scan` | 30.88ms | 15.99ms | 0.5× | 0.6% | PASS |
| file_reads | `index_join` | 9.60ms | 3.91ms | 0.4× | 1.0% | PASS |
| file_reads | `index_join_scan` | 4.08ms | 2.05ms | 0.5× | 1.7% | PASS |
| file_reads | `types_table_scan` | 1.05s | 146.90ms | 0.1× | 0.7% | PASS |
| file_reads | `table_scan` | 1.18s | 164.96ms | 0.1× | 1.6% | PASS |
| file_reads | `oltp_read_only` | 198.31ms | 70.37ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 195.72ms | 85.00ms | 0.4× | 1.3% | PASS |
| file_writes | `oltp_insert` | 22.36ms | 10.55ms | 0.5× | 2.7% | PASS |
| file_writes | `oltp_update_index` | 77.97ms | 45.29ms | 0.6× | 2.9% | PASS |
| file_writes | `oltp_update_non_index` | 58.69ms | 28.12ms | 0.5× | 2.3% | PASS |
| file_writes | `oltp_delete_insert` | 68.77ms | 36.41ms | 0.5× | 2.3% | PASS |
| file_writes | `oltp_write_only` | 44.29ms | 22.24ms | 0.5× | 3.1% | PASS |
| file_writes | `types_delete_insert` | 39.74ms | 20.56ms | 0.5× | 1.7% | PASS |
| file_writes | `oltp_read_write` | 91.72ms | 48.84ms | 0.5× | 2.3% | PASS |
| ac_reads | `oltp_point_select` | 45.29ms | 22.23ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 12.91ms | 7.87ms | 0.6× | 2.1% | PASS |
| ac_reads | `oltp_sum_range` | 12.22ms | 3.89ms | 0.3× | 0.8% | PASS |
| ac_reads | `oltp_order_range` | 2.96ms | 1.55ms | 0.5× | 2.5% | PASS |
| ac_reads | `oltp_distinct_range` | 3.98ms | 2.27ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 6.38ms | 3.20ms | 0.5× | 1.5% | PASS |
| ac_reads | `select_random_points` | 15.46ms | 7.18ms | 0.5× | 1.4% | PASS |
| ac_reads | `select_random_ranges` | 7.03ms | 2.70ms | 0.4× | 1.0% | PASS |
| ac_reads | `covering_index_scan` | 10.54ms | 2.91ms | 0.3× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 30.38ms | 16.07ms | 0.5× | 0.5% | PASS |
| ac_reads | `index_join` | 7.37ms | 3.89ms | 0.5× | 1.1% | PASS |
| ac_reads | `index_join_scan` | 3.60ms | 2.04ms | 0.6× | 0.9% | PASS |
| ac_reads | `types_table_scan` | 1.05s | 147.10ms | 0.1× | 0.5% | PASS |
| ac_reads | `table_scan` | 1.18s | 165.03ms | 0.1× | 1.1% | PASS |
| ac_reads | `oltp_read_only` | 134.66ms | 70.20ms | 0.5× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 24.42ms | 29.00ms | 1.2× | 16.2% | PASS |
| ac_writes | `oltp_insert_ac` | 25.30ms | 35.27ms | 1.4× | 10.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 28.28ms | 43.54ms | 1.5× | 8.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.25ms | 30.56ms | 1.4× | 8.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.43ms | 37.21ms | 1.5× | 7.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.72ms | 35.54ms | 1.4× | 9.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.73ms | 30.90ms | 1.4× | 8.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.74ms | 39.96ms | 1.3× | 7.9% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 37.69ms | 10.62ms | 0.3× | 2.9% | PASS |
| mem_reads | `oltp_range_select` | 16.52ms | 7.97ms | 0.5× | 2.2% | PASS |
| mem_reads | `oltp_sum_range` | 15.28ms | 3.51ms | 0.2× | 2.7% | PASS |
| mem_reads | `oltp_order_range` | 3.36ms | 1.72ms | 0.5× | 3.6% | PASS |
| mem_reads | `oltp_distinct_range` | 4.39ms | 2.33ms | 0.5× | 2.2% | PASS |
| mem_reads | `oltp_index_scan` | 3.94ms | 1.87ms | 0.5× | 2.3% | PASS |
| mem_reads | `select_random_points` | 22.37ms | 10.51ms | 0.5× | 3.6% | PASS |
| mem_reads | `select_random_ranges` | 7.08ms | 1.78ms | 0.3× | 1.7% | PASS |
| mem_reads | `covering_index_scan` | 7.93ms | 1.59ms | 0.2× | 3.8% | PASS |
| mem_reads | `groupby_scan` | 34.48ms | 17.10ms | 0.5× | 0.9% | PASS |
| mem_reads | `index_join` | 11.36ms | 3.99ms | 0.4× | 3.6% | PASS |
| mem_reads | `index_join_scan` | 3.80ms | 2.52ms | 0.7× | 2.4% | PASS |
| mem_reads | `types_table_scan` | 1.12s | 158.47ms | 0.1× | 2.3% | PASS |
| mem_reads | `table_scan` | 1.32s | 187.14ms | 0.1× | 2.5% | PASS |
| mem_reads | `oltp_read_only` | 142.11ms | 59.44ms | 0.4× | 2.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 236.97ms | 103.77ms | 0.4× | 1.5% | PASS |
| mem_writes | `oltp_insert` | 17.77ms | 13.58ms | 0.8× | 1.6% | PASS |
| mem_writes | `oltp_update_index` | 69.72ms | 54.62ms | 0.8× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 51.47ms | 31.63ms | 0.6× | 2.1% | PASS |
| mem_writes | `oltp_delete_insert` | 54.64ms | 37.25ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 28.45ms | 22.89ms | 0.8× | 1.7% | PASS |
| mem_writes | `types_delete_insert` | 40.64ms | 21.76ms | 0.5× | 2.6% | PASS |
| mem_writes | `oltp_read_write` | 97.85ms | 58.75ms | 0.6× | 1.8% | PASS |
| file_reads | `oltp_point_select` | 103.24ms | 24.66ms | 0.2× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 25.09ms | 9.80ms | 0.4× | 2.3% | PASS |
| file_reads | `oltp_sum_range` | 22.32ms | 4.97ms | 0.2× | 1.6% | PASS |
| file_reads | `oltp_order_range` | 4.30ms | 1.81ms | 0.4× | 3.1% | PASS |
| file_reads | `oltp_distinct_range` | 5.56ms | 2.66ms | 0.5× | 2.4% | PASS |
| file_reads | `oltp_index_scan` | 10.89ms | 3.58ms | 0.3× | 1.3% | PASS |
| file_reads | `select_random_points` | 30.58ms | 12.10ms | 0.4× | 2.6% | PASS |
| file_reads | `select_random_ranges` | 14.23ms | 3.24ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 15.19ms | 3.28ms | 0.2× | 1.5% | PASS |
| file_reads | `groupby_scan` | 35.52ms | 17.36ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 15.83ms | 5.14ms | 0.3× | 2.5% | PASS |
| file_reads | `index_join_scan` | 4.80ms | 2.72ms | 0.6× | 1.9% | PASS |
| file_reads | `types_table_scan` | 1.16s | 160.46ms | 0.1× | 4.6% | PASS |
| file_reads | `table_scan` | 1.28s | 184.66ms | 0.1× | 1.7% | PASS |
| file_reads | `oltp_read_only` | 242.81ms | 80.51ms | 0.3× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 262.81ms | 124.11ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_insert` | 26.67ms | 16.61ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_update_index` | 130.56ms | 63.98ms | 0.5× | 10.5% | PASS |
| file_writes | `oltp_update_non_index` | 102.50ms | 40.40ms | 0.4× | 14.7% | PASS |
| file_writes | `oltp_delete_insert` | 99.32ms | 48.17ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_write_only` | 85.60ms | 31.12ms | 0.4× | 9.7% | PASS |
| file_writes | `types_delete_insert` | 75.93ms | 30.35ms | 0.4× | 2.2% | PASS |
| file_writes | `oltp_read_write` | 148.18ms | 67.06ms | 0.5× | 4.4% | PASS |
| ac_reads | `oltp_point_select` | 60.89ms | 24.91ms | 0.4× | 1.8% | PASS |
| ac_reads | `oltp_range_select` | 20.68ms | 9.84ms | 0.5× | 2.2% | PASS |
| ac_reads | `oltp_sum_range` | 18.15ms | 5.01ms | 0.3× | 1.9% | PASS |
| ac_reads | `oltp_order_range` | 4.02ms | 1.93ms | 0.5× | 3.4% | PASS |
| ac_reads | `oltp_distinct_range` | 5.06ms | 2.67ms | 0.5× | 3.5% | PASS |
| ac_reads | `oltp_index_scan` | 6.54ms | 3.57ms | 0.5× | 1.4% | PASS |
| ac_reads | `select_random_points` | 26.71ms | 12.41ms | 0.5× | 3.5% | PASS |
| ac_reads | `select_random_ranges` | 9.70ms | 3.25ms | 0.3× | 1.8% | PASS |
| ac_reads | `covering_index_scan` | 10.61ms | 3.25ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 35.63ms | 17.79ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 13.37ms | 5.18ms | 0.4× | 3.9% | PASS |
| ac_reads | `index_join_scan` | 4.40ms | 2.82ms | 0.6× | 3.1% | PASS |
| ac_reads | `types_table_scan` | 1.15s | 162.52ms | 0.1× | 3.9% | PASS |
| ac_reads | `table_scan` | 1.35s | 188.12ms | 0.1× | 2.7% | PASS |
| ac_reads | `oltp_read_only` | 170.51ms | 78.64ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 24.89ms | 28.61ms | 1.1× | 6.3% | PASS |
| ac_writes | `oltp_insert_ac` | 27.68ms | 35.57ms | 1.3× | 6.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 28.00ms | 44.31ms | 1.6× | 6.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 25.34ms | 34.91ms | 1.4× | 8.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 28.23ms | 41.31ms | 1.5× | 7.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 27.64ms | 40.44ms | 1.5× | 6.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 25.38ms | 34.87ms | 1.4× | 8.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 33.29ms | 43.46ms | 1.3× | 6.8% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 32.05ms | 9.91ms | 0.3× | 1.4% | PASS |
| mem_reads | `oltp_range_select` | 13.78ms | 7.28ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_sum_range` | 13.38ms | 3.77ms | 0.3× | 0.8% | PASS |
| mem_reads | `oltp_order_range` | 2.94ms | 1.41ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.85ms | 2.08ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_index_scan` | 3.64ms | 2.19ms | 0.6× | 1.3% | PASS |
| mem_reads | `select_random_points` | 20.59ms | 11.10ms | 0.5× | 1.0% | PASS |
| mem_reads | `select_random_ranges` | 5.63ms | 1.68ms | 0.3× | 1.3% | PASS |
| mem_reads | `covering_index_scan` | 6.78ms | 1.72ms | 0.3× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 32.63ms | 15.32ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 10.69ms | 4.68ms | 0.4× | 1.3% | PASS |
| mem_reads | `index_join_scan` | 3.22ms | 2.97ms | 0.9× | 1.0% | PASS |
| mem_reads | `types_table_scan` | 1.07s | 168.76ms | 0.2× | 1.3% | PASS |
| mem_reads | `table_scan` | 1.27s | 192.08ms | 0.2× | 1.2% | PASS |
| mem_reads | `oltp_read_only` | 125.71ms | 56.37ms | 0.4× | 0.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 194.69ms | 81.92ms | 0.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 15.75ms | 11.16ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 58.94ms | 47.80ms | 0.8× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 42.73ms | 26.80ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 46.95ms | 32.68ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 24.31ms | 19.51ms | 0.8× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 33.23ms | 20.23ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 83.88ms | 54.89ms | 0.7× | 1.6% | PASS |
| file_reads | `oltp_point_select` | 59.59ms | 15.58ms | 0.3× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 16.78ms | 8.03ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 16.35ms | 4.49ms | 0.3× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 3.33ms | 1.54ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_distinct_range` | 4.24ms | 2.21ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_index_scan` | 6.68ms | 2.93ms | 0.4× | 1.3% | PASS |
| file_reads | `select_random_points` | 24.24ms | 11.87ms | 0.5× | 1.0% | PASS |
| file_reads | `select_random_ranges` | 8.69ms | 2.31ms | 0.3× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 9.78ms | 2.40ms | 0.2× | 1.3% | PASS |
| file_reads | `groupby_scan` | 32.95ms | 15.52ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 12.55ms | 5.21ms | 0.4× | 1.3% | PASS |
| file_reads | `index_join_scan` | 3.66ms | 3.09ms | 0.8× | 1.3% | PASS |
| file_reads | `types_table_scan` | 1.05s | 169.09ms | 0.2× | 1.0% | PASS |
| file_reads | `table_scan` | 1.25s | 191.26ms | 0.2× | 1.4% | PASS |
| file_reads | `oltp_read_only` | 166.42ms | 64.62ms | 0.4× | 1.0% | PASS |
| file_writes | `oltp_bulk_insert` | 270.88ms | 161.09ms | 0.6× | 1.6% | PASS |
| file_writes | `oltp_insert` | 32.33ms | 36.78ms | 1.1× | 1.8% | PASS |
| file_writes | `oltp_update_index` | 176.65ms | 134.78ms | 0.8× | 1.1% | PASS |
| file_writes | `oltp_update_non_index` | 148.45ms | 91.53ms | 0.6× | 0.8% | PASS |
| file_writes | `oltp_delete_insert` | 177.15ms | 106.91ms | 0.6× | 0.9% | PASS |
| file_writes | `oltp_write_only` | 126.39ms | 80.79ms | 0.6× | 1.0% | PASS |
| file_writes | `types_delete_insert` | 134.61ms | 67.17ms | 0.5× | 1.7% | PASS |
| file_writes | `oltp_read_write` | 189.40ms | 115.93ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_point_select` | 42.07ms | 15.88ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 15.13ms | 8.13ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_sum_range` | 14.79ms | 4.56ms | 0.3× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 3.15ms | 1.55ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 4.08ms | 2.21ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 4.97ms | 2.97ms | 0.6× | 1.2% | PASS |
| ac_reads | `select_random_points` | 23.03ms | 12.14ms | 0.5× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 7.03ms | 2.34ms | 0.3× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 7.92ms | 2.42ms | 0.3× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 33.10ms | 15.61ms | 0.5× | 0.6% | PASS |
| ac_reads | `index_join` | 11.89ms | 5.27ms | 0.4× | 1.2% | PASS |
| ac_reads | `index_join_scan` | 3.56ms | 3.12ms | 0.9× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 1.07s | 169.94ms | 0.2× | 1.5% | PASS |
| ac_reads | `table_scan` | 1.25s | 191.16ms | 0.2× | 1.7% | PASS |
| ac_reads | `oltp_read_only` | 138.44ms | 64.44ms | 0.5× | 1.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 30.37ms | 35.99ms | 1.2× | 3.2% | PASS |
| ac_writes | `oltp_insert_ac` | 32.40ms | 59.63ms | 1.8× | 6.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 32.98ms | 73.13ms | 2.2× | 5.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 30.01ms | 46.90ms | 1.6× | 4.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 32.35ms | 61.53ms | 1.9× | 5.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 31.93ms | 60.81ms | 1.9× | 8.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 31.29ms | 49.80ms | 1.6× | 6.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 37.05ms | 63.55ms | 1.7× | 4.6% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 28.78ms | 8.33ms | 0.3× | 1.7% | PASS |
| mem_reads | `oltp_range_select` | 16.69ms | 9.76ms | 0.6× | 2.7% | PASS |
| mem_reads | `oltp_sum_range` | 14.59ms | 2.95ms | 0.2× | 2.8% | PASS |
| mem_reads | `oltp_order_range` | 3.03ms | 1.55ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_distinct_range` | 3.85ms | 2.11ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 3.92ms | 1.82ms | 0.5× | 2.1% | PASS |
| mem_reads | `select_random_points` | 23.25ms | 8.44ms | 0.4× | 4.5% | PASS |
| mem_reads | `select_random_ranges` | 5.98ms | 1.20ms | 0.2× | 2.3% | PASS |
| mem_reads | `covering_index_scan` | 6.05ms | 1.18ms | 0.2× | 4.4% | PASS |
| mem_reads | `groupby_scan` | 31.16ms | 16.55ms | 0.5× | 1.5% | PASS |
| mem_reads | `index_join` | 6.26ms | 3.10ms | 0.5× | 2.3% | PASS |
| mem_reads | `index_join_scan` | 3.38ms | 2.19ms | 0.6× | 2.4% | PASS |
| mem_reads | `types_table_scan` | 888.95ms | 130.28ms | 0.1× | 2.6% | PASS |
| mem_reads | `table_scan` | 1.13s | 150.41ms | 0.1× | 3.2% | PASS |
| mem_reads | `oltp_read_only` | 124.03ms | 56.66ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 193.54ms | 67.28ms | 0.3× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 15.20ms | 8.29ms | 0.5× | 1.5% | PASS |
| mem_writes | `oltp_update_index` | 55.79ms | 37.26ms | 0.7× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 42.93ms | 22.05ms | 0.5× | 1.8% | PASS |
| mem_writes | `oltp_delete_insert` | 41.78ms | 26.68ms | 0.6× | 1.8% | PASS |
| mem_writes | `oltp_write_only` | 22.84ms | 15.61ms | 0.7× | 1.4% | PASS |
| mem_writes | `types_delete_insert` | 27.32ms | 15.60ms | 0.6× | 2.1% | PASS |
| mem_writes | `oltp_read_write` | 80.12ms | 46.80ms | 0.6× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 88.42ms | 22.58ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 23.21ms | 11.37ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 21.54ms | 4.62ms | 0.2× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 3.77ms | 1.77ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_distinct_range` | 4.56ms | 2.31ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 10.21ms | 3.39ms | 0.3× | 1.1% | PASS |
| file_reads | `select_random_points` | 28.78ms | 10.03ms | 0.3× | 1.8% | PASS |
| file_reads | `select_random_ranges` | 12.41ms | 2.78ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 12.65ms | 2.92ms | 0.2× | 1.4% | PASS |
| file_reads | `groupby_scan` | 31.67ms | 16.57ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 9.86ms | 4.40ms | 0.4× | 1.7% | PASS |
| file_reads | `index_join_scan` | 4.05ms | 2.41ms | 0.6× | 2.4% | PASS |
| file_reads | `types_table_scan` | 884.86ms | 130.71ms | 0.1× | 1.6% | PASS |
| file_reads | `table_scan` | 1.13s | 150.35ms | 0.1× | 2.9% | PASS |
| file_reads | `oltp_read_only` | 213.24ms | 77.86ms | 0.4× | 1.6% | PASS |
| file_writes | `oltp_bulk_insert` | 247.01ms | 123.78ms | 0.5× | 8.0% | PASS |
| file_writes | `oltp_insert` | 36.63ms | 21.94ms | 0.6× | 20.0% | PASS |
| file_writes | `oltp_update_index` | 169.16ms | 103.90ms | 0.6× | 9.0% | PASS |
| file_writes | `oltp_update_non_index` | 138.81ms | 69.93ms | 0.5× | 10.6% | PASS |
| file_writes | `oltp_delete_insert` | 136.60ms | 78.03ms | 0.6× | 12.6% | PASS |
| file_writes | `oltp_write_only` | 102.58ms | 58.93ms | 0.6× | 9.2% | PASS |
| file_writes | `types_delete_insert` | 90.21ms | 59.08ms | 0.7× | 33.1% | PASS |
| file_writes | `oltp_read_write` | 168.25ms | 90.02ms | 0.5× | 12.0% | PASS |
| ac_reads | `oltp_point_select` | 47.64ms | 22.84ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_range_select` | 19.22ms | 11.42ms | 0.6× | 2.5% | PASS |
| ac_reads | `oltp_sum_range` | 17.29ms | 4.64ms | 0.3× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 3.38ms | 1.77ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_distinct_range` | 4.16ms | 2.31ms | 0.6× | 0.6% | PASS |
| ac_reads | `oltp_index_scan` | 6.28ms | 3.40ms | 0.5× | 1.1% | PASS |
| ac_reads | `select_random_points` | 25.11ms | 10.24ms | 0.4× | 2.6% | PASS |
| ac_reads | `select_random_ranges` | 8.41ms | 2.80ms | 0.3× | 0.7% | PASS |
| ac_reads | `covering_index_scan` | 8.66ms | 2.92ms | 0.3× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 31.32ms | 16.62ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 8.02ms | 4.53ms | 0.6× | 2.1% | PASS |
| ac_reads | `index_join_scan` | 3.75ms | 2.50ms | 0.7× | 1.8% | PASS |
| ac_reads | `types_table_scan` | 989.30ms | 138.55ms | 0.1× | 1.7% | PASS |
| ac_reads | `table_scan` | 1.25s | 179.62ms | 0.1× | 4.5% | PASS |
| ac_reads | `oltp_read_only` | 158.29ms | 79.97ms | 0.5× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 22.73ms | 24.84ms | 1.1× | 37.0% | PASS |
| ac_writes | `oltp_insert_ac` | 29.01ms | 51.79ms | 1.8× | 46.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 27.04ms | 64.49ms | 2.4× | 31.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 24.12ms | 40.89ms | 1.7× | 36.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 21.75ms | 47.90ms | 2.2× | 39.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.22ms | 49.25ms | 2.0× | 40.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.37ms | 38.77ms | 1.7× | 38.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 43.24ms | 72.09ms | 1.7× | 43.9% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 9s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,402 | 1,399 | 1.00× | 2,276 | 1,981 | 0.87× |
| `orm` | 56 | 50 | 0.89× | 210 | 91 | 0.43× |
| `cte` | 53 | 48 | 0.91× | 48 | 48 | 1.00× |
| `json` | 275 | 214 | 0.78× | 1,225 | 946 | 0.77× |
| `fp` | 26 | 26 | 1.00× | 26 | 29 | 1.12× |
| `parsenumber` | 11 | 1 | 0.09× | 11 | 1 | 0.09× |
| `orindex` | 200 | 196 | 0.98× | 206 | 198 | 0.96× |
| `star` | 15 | 16 | 1.07× | 19 | 25 | 1.32× |
| `app` | 34 | 20 | 0.59× | 101 | 112 | 1.11× |
| **TOTAL** | **2,072** | **1,970** | **0.95×** | **4,122** | **3,431** | **0.83×** |

## Version-control latency

Wall time: 5m 10s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 16.84ms | 22.00ms | 76.6% | 1.0% | PASS |
| `status_dirty_many_tables` | 18.47ms | 24.00ms | 76.9% | 1.7% | PASS |
| `diff_regular_working_one_table` | 17.41ms | 23.00ms | 75.7% | 2.1% | PASS |
| `diff_regular_working_many_tables` | 18.54ms | 23.00ms | 80.6% | 1.8% | PASS |
| `diff_stat_working_many_tables` | 20.32ms | 23.00ms | 88.3% | 1.3% | PASS |
| `diff_schema_working_many_tables` | 21.15ms | 24.00ms | 88.1% | 1.6% | PASS |
| `branch_list_many_branches` | 18.69ms | 21.00ms | 89.0% | 1.0% | PASS |
| `branch_create_delete` | 22.62ms | 28.00ms | 80.8% | 1.3% | PASS |
| `at_literal_deep_history` | 18.70ms | 21.00ms | 89.0% | 1.1% | PASS |
| `diff_literal_deep_history` | 18.66ms | 21.00ms | 88.9% | 1.6% | PASS |
| `history_literal_deep_history` | 19.51ms | 22.00ms | 88.7% | 1.3% | PASS |
| `checkout_branch_clean` | 20.25ms | 22.00ms | 92.0% | 1.3% | PASS |
| `merge_data_no_conflicts` | 22.13ms | 25.00ms | 88.5% | 1.0% | PASS |
| `merge_data_secondary_index` | 245.84ms | 300.00ms | 81.9% | 1.4% | PASS |
| `merge_schema_no_conflicts` | 19.70ms | 21.00ms | 93.8% | 1.5% | PASS |
| `merge_data_conflicts` | 24.09ms | 26.00ms | 92.6% | 1.0% | PASS |
| `merge_data_conflicts_with_resolve` | 25.99ms | 29.00ms | 89.6% | 1.7% | PASS |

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

candidate: 219f3eb.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 396.243 | 393.350–467.293 | 34.843 | 252.37 | 107967242 |
| push_initial | candidate | 540.545 | 529.630–699.973 | 177.283 | 185.00 | 107956976 |
| clone_initial | candidate | 581.431 | 543.347–616.638 | 176.203 | 171.99 | 108474990 |
| push_noop | candidate | 0.613 | 0.570–0.688 | 0.282 | — | 0 |
| fetch_noop | candidate | 0.107 | 0.083–0.111 | 0.109 | — | 0 |
| push_incremental | candidate | 45.055 | 42.531–64.220 | 28.231 | 22.20 | 7909775 |
| fetch_incremental | candidate | 49.838 | 46.684–54.165 | 32.725 | 20.07 | 7910084 |
| pull_fast_forward | candidate | 51.993 | 47.911–52.692 | 32.975 | 19.23 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.77 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.68 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.00 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.00 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.00 | 9.905 | 7.910 | 678 | 124 |
| fetch_incremental | candidate | 47.00 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.00 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 219f3eb.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 5473.718 | 5299.845–5570.459 | 306.927 | 182.69 | 1079662637 |
| push_initial | candidate | 4995.917 | 4975.002–4998.619 | 1258.993 | 200.16 | 1079566479 |
| clone_initial | candidate | 5514.709 | 5017.966–6478.650 | 1224.695 | 181.33 | 1102407281 |
| push_noop | candidate | 0.621 | 0.590–0.654 | 0.243 | — | 0 |
| fetch_noop | candidate | 0.097 | 0.088–0.104 | 0.099 | — | 0 |
| push_incremental | candidate | 189.339 | 176.441–197.682 | 112.520 | 5.28 | 15821583 |
| fetch_incremental | candidate | 283.401 | 281.057–287.904 | 213.134 | 3.53 | 15822093 |
| pull_fast_forward | candidate | 286.141 | 263.934–304.566 | 207.501 | 3.49 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 141.19 | 1102.475 | 1079.567 | 23136 | 16530 |
| clone_initial | candidate | 143.98 | 1102.507 | 1103.453 | 23193 | 16950 |
| push_noop | candidate | 49.89 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.89 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.71 | 30.766 | 15.822 | 4070 | 245 |
| fetch_incremental | candidate | 49.89 | 41.974 | 15.822 | 5962 | 245 |
| pull_fast_forward | candidate | 49.89 | 41.977 | 16.868 | 5978 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
