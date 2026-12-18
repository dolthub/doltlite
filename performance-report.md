# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-18 10:52 UTC
>
> Commit: [`5c695c692fdcd5bcfd0e9c5f4c94999410fb4278`](https://github.com/dolthub/doltlite/commit/5c695c692fdcd5bcfd0e9c5f4c94999410fb4278)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/50267062438)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.41× | 1.2% | **PASS** |
| Writes | 0.63× | 1.1% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.37× | 1.1% | **PASS** |
| Writes | 0.57× | 2.1% | **PASS** |
| Autocommit writes | 1.51× | 3.2% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.43× | 0.41× | -5.5% (-0.02×) | **PASS** |
| In-memory Writes | 0.65× | 0.63× | -2.8% (-0.02×) | **PASS** |
| Worst workload (`types_table_scan`) | 0.15× | 0.16× | +2.7% (+0.00×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.39× | 1.2% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.43× | 1.3% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.38× | 1.1% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.42× | 1.2% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.60× | 1.1% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.63× | 1.2% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.69× | 0.8% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.61× | 1.3% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.35× | 1.1% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.39× | 1.7% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.35× | 0.8% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.39× | 1.3% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.53× | 6.7% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.59× | 2.2% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.54× | 1.7% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.60× | 2.8% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.46× | 0.9% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.43× | 2.1% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.45× | 1.0% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.43× | 1.1% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.58× | 5.7% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.57× | 2.1% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.46× | 3.4% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.43× | 2.8% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 19.04ms | 6.07ms | 0.3× | 2.3% | PASS |
| mem_reads | `oltp_range_select` | 8.33ms | 5.13ms | 0.6× | 1.8% | PASS |
| mem_reads | `oltp_sum_range` | 7.51ms | 2.15ms | 0.3× | 3.5% | PASS |
| mem_reads | `oltp_order_range` | 2.12ms | 1.04ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_distinct_range` | 2.94ms | 1.59ms | 0.5× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.09ms | 1.25ms | 0.4× | 3.3% | PASS |
| mem_reads | `select_random_points` | 10.12ms | 4.54ms | 0.4× | 4.8% | PASS |
| mem_reads | `select_random_ranges` | 3.63ms | 965µs | 0.3× | 2.7% | PASS |
| mem_reads | `covering_index_scan` | 6.05ms | 1.01ms | 0.2× | 1.1% | PASS |
| mem_reads | `groupby_scan` | 25.45ms | 11.91ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 4.53ms | 2.35ms | 0.5× | 1.6% | PASS |
| mem_reads | `index_join_scan` | 2.56ms | 1.61ms | 0.6× | 1.2% | PASS |
| mem_reads | `types_table_scan` | 840.26ms | 121.13ms | 0.1× | 0.4% | PASS |
| mem_reads | `table_scan` | 943.27ms | 136.54ms | 0.1× | 0.3% | PASS |
| mem_reads | `oltp_read_only` | 80.36ms | 38.69ms | 0.5× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 141.30ms | 50.35ms | 0.4× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 12.19ms | 6.32ms | 0.5× | 1.1% | PASS |
| mem_writes | `oltp_update_index` | 39.86ms | 29.53ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 28.07ms | 17.16ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_delete_insert` | 35.34ms | 22.71ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 17.85ms | 12.83ms | 0.7× | 0.7% | PASS |
| mem_writes | `types_delete_insert` | 19.57ms | 11.21ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 50.59ms | 33.26ms | 0.7× | 1.4% | PASS |
| file_reads | `oltp_point_select` | 79.86ms | 20.69ms | 0.3× | 0.5% | PASS |
| file_reads | `oltp_range_select` | 14.48ms | 6.77ms | 0.5× | 2.1% | PASS |
| file_reads | `oltp_sum_range` | 13.81ms | 3.82ms | 0.3× | 1.8% | PASS |
| file_reads | `oltp_order_range` | 2.79ms | 1.30ms | 0.5× | 2.3% | PASS |
| file_reads | `oltp_distinct_range` | 3.59ms | 1.82ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 9.31ms | 3.02ms | 0.3× | 1.5% | PASS |
| file_reads | `select_random_points` | 16.16ms | 6.76ms | 0.4× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 9.72ms | 2.52ms | 0.3× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 12.43ms | 2.68ms | 0.2× | 0.9% | PASS |
| file_reads | `groupby_scan` | 26.09ms | 12.23ms | 0.5× | 0.4% | PASS |
| file_reads | `index_join` | 7.95ms | 3.42ms | 0.4× | 0.8% | PASS |
| file_reads | `index_join_scan` | 3.31ms | 1.87ms | 0.6× | 1.1% | PASS |
| file_reads | `types_table_scan` | 840.64ms | 121.46ms | 0.1× | 0.4% | PASS |
| file_reads | `table_scan` | 945.32ms | 136.40ms | 0.1× | 0.3% | PASS |
| file_reads | `oltp_read_only` | 168.12ms | 59.74ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 180.75ms | 99.67ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_insert` | 19.66ms | 9.08ms | 0.5× | 8.5% | PASS |
| file_writes | `oltp_update_index` | 131.36ms | 78.52ms | 0.6× | 1.1% | PASS |
| file_writes | `oltp_update_non_index` | 100.85ms | 59.50ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_delete_insert` | 111.05ms | 62.22ms | 0.6× | 6.8% | PASS |
| file_writes | `oltp_write_only` | 81.06ms | 43.68ms | 0.5× | 8.5% | PASS |
| file_writes | `types_delete_insert` | 64.78ms | 30.14ms | 0.5× | 7.5% | PASS |
| file_writes | `oltp_read_write` | 120.54ms | 63.91ms | 0.5× | 6.7% | PASS |
| ac_reads | `oltp_point_select` | 38.87ms | 20.68ms | 0.5× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 11.58ms | 6.91ms | 0.6× | 3.0% | PASS |
| ac_reads | `oltp_sum_range` | 10.63ms | 4.06ms | 0.4× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 2.56ms | 1.33ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_distinct_range` | 3.35ms | 1.85ms | 0.6× | 0.7% | PASS |
| ac_reads | `oltp_index_scan` | 5.72ms | 3.14ms | 0.5× | 1.0% | PASS |
| ac_reads | `select_random_points` | 14.44ms | 7.33ms | 0.5× | 3.3% | PASS |
| ac_reads | `select_random_ranges` | 6.04ms | 2.56ms | 0.4× | 0.7% | PASS |
| ac_reads | `covering_index_scan` | 8.49ms | 2.70ms | 0.3× | 1.0% | PASS |
| ac_reads | `groupby_scan` | 25.84ms | 12.22ms | 0.5× | 0.5% | PASS |
| ac_reads | `index_join` | 6.04ms | 3.44ms | 0.6× | 0.9% | PASS |
| ac_reads | `index_join_scan` | 2.96ms | 1.88ms | 0.6× | 1.1% | PASS |
| ac_reads | `types_table_scan` | 841.02ms | 121.57ms | 0.1× | 0.5% | PASS |
| ac_reads | `table_scan` | 947.18ms | 136.54ms | 0.1× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 109.21ms | 59.67ms | 0.5× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 16.43ms | 19.48ms | 1.2× | 8.1% | PASS |
| ac_writes | `oltp_insert_ac` | 18.67ms | 24.95ms | 1.3× | 14.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 19.95ms | 43.31ms | 2.2× | 7.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 17.09ms | 21.82ms | 1.3× | 6.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 17.89ms | 32.97ms | 1.8× | 3.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 18.17ms | 32.53ms | 1.8× | 5.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 16.20ms | 22.91ms | 1.4× | 5.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 21.91ms | 33.21ms | 1.5× | 3.6% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 25.21ms | 8.47ms | 0.3× | 1.6% | PASS |
| mem_reads | `oltp_range_select` | 12.51ms | 6.01ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_sum_range` | 12.50ms | 3.30ms | 0.3× | 2.1% | PASS |
| mem_reads | `oltp_order_range` | 2.49ms | 1.18ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.13ms | 1.64ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 2.89ms | 1.83ms | 0.6× | 5.1% | PASS |
| mem_reads | `select_random_points` | 18.48ms | 9.84ms | 0.5× | 1.4% | PASS |
| mem_reads | `select_random_ranges` | 4.94ms | 1.37ms | 0.3× | 1.5% | PASS |
| mem_reads | `covering_index_scan` | 4.95ms | 1.44ms | 0.3× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 23.83ms | 12.01ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 9.95ms | 4.03ms | 0.4× | 1.2% | PASS |
| mem_reads | `index_join_scan` | 2.87ms | 2.69ms | 0.9× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 781.87ms | 138.19ms | 0.2× | 0.8% | PASS |
| mem_reads | `table_scan` | 884.40ms | 156.49ms | 0.2× | 2.3% | PASS |
| mem_reads | `oltp_read_only` | 98.28ms | 43.36ms | 0.4× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 147.35ms | 60.77ms | 0.4× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 11.68ms | 8.28ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 47.98ms | 36.93ms | 0.8× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 34.86ms | 21.35ms | 0.6× | 1.7% | PASS |
| mem_writes | `oltp_delete_insert` | 39.09ms | 24.98ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 20.19ms | 14.79ms | 0.7× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 27.63ms | 15.05ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 66.80ms | 42.46ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_point_select` | 45.65ms | 12.35ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 14.40ms | 6.54ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_sum_range` | 14.86ms | 3.95ms | 0.3× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 2.75ms | 1.28ms | 0.5× | 1.8% | PASS |
| file_reads | `oltp_distinct_range` | 3.43ms | 1.75ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_index_scan` | 5.03ms | 2.36ms | 0.5× | 1.7% | PASS |
| file_reads | `select_random_points` | 20.77ms | 10.22ms | 0.5× | 2.2% | PASS |
| file_reads | `select_random_ranges` | 6.81ms | 1.71ms | 0.3× | 2.0% | PASS |
| file_reads | `covering_index_scan` | 7.03ms | 1.67ms | 0.2× | 3.1% | PASS |
| file_reads | `groupby_scan` | 23.57ms | 11.90ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 10.65ms | 3.78ms | 0.4× | 3.4% | PASS |
| file_reads | `index_join_scan` | 2.95ms | 2.51ms | 0.9× | 5.4% | PASS |
| file_reads | `types_table_scan` | 783.09ms | 138.22ms | 0.2× | 0.8% | PASS |
| file_reads | `table_scan` | 894.71ms | 157.10ms | 0.2× | 1.9% | PASS |
| file_reads | `oltp_read_only` | 125.19ms | 48.26ms | 0.4× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 162.54ms | 75.72ms | 0.5× | 1.0% | PASS |
| file_writes | `oltp_insert` | 15.54ms | 11.51ms | 0.7× | 2.3% | PASS |
| file_writes | `oltp_update_index` | 66.95ms | 47.07ms | 0.7× | 1.8% | PASS |
| file_writes | `oltp_update_non_index` | 49.86ms | 28.32ms | 0.6× | 3.0% | PASS |
| file_writes | `oltp_delete_insert` | 58.00ms | 32.57ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_write_only` | 34.98ms | 21.65ms | 0.6× | 3.6% | PASS |
| file_writes | `types_delete_insert` | 43.55ms | 19.95ms | 0.5× | 2.9% | PASS |
| file_writes | `oltp_read_write` | 81.16ms | 47.38ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 31.89ms | 12.17ms | 0.4× | 2.4% | PASS |
| ac_reads | `oltp_range_select` | 12.65ms | 6.40ms | 0.5× | 2.6% | PASS |
| ac_reads | `oltp_sum_range` | 12.52ms | 3.60ms | 0.3× | 2.3% | PASS |
| ac_reads | `oltp_order_range` | 2.55ms | 1.21ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.18ms | 1.66ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 3.65ms | 2.17ms | 0.6× | 3.4% | PASS |
| ac_reads | `select_random_points` | 19.64ms | 10.41ms | 0.5× | 2.2% | PASS |
| ac_reads | `select_random_ranges` | 5.76ms | 1.74ms | 0.3× | 2.1% | PASS |
| ac_reads | `covering_index_scan` | 5.66ms | 1.63ms | 0.3× | 4.5% | PASS |
| ac_reads | `groupby_scan` | 23.42ms | 11.88ms | 0.5× | 1.0% | PASS |
| ac_reads | `index_join` | 10.20ms | 3.90ms | 0.4× | 2.2% | PASS |
| ac_reads | `index_join_scan` | 3.03ms | 2.70ms | 0.9× | 2.1% | PASS |
| ac_reads | `types_table_scan` | 782.01ms | 138.31ms | 0.2× | 0.7% | PASS |
| ac_reads | `table_scan` | 901.80ms | 156.18ms | 0.2× | 1.5% | PASS |
| ac_reads | `oltp_read_only` | 103.11ms | 47.66ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.44ms | 10.87ms | 1.2× | 1.8% | PASS |
| ac_writes | `oltp_insert_ac` | 10.61ms | 14.81ms | 1.4× | 2.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 11.03ms | 22.24ms | 2.0× | 3.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.18ms | 13.67ms | 1.5× | 2.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.37ms | 19.25ms | 1.9× | 1.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.25ms | 18.05ms | 1.8× | 2.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.58ms | 14.31ms | 1.5× | 1.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.50ms | 20.03ms | 1.5× | 2.2% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 34.83ms | 10.16ms | 0.3× | 1.3% | PASS |
| mem_reads | `oltp_range_select` | 16.81ms | 8.36ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_sum_range` | 15.17ms | 3.78ms | 0.2× | 0.9% | PASS |
| mem_reads | `oltp_order_range` | 3.45ms | 1.53ms | 0.4× | 1.0% | PASS |
| mem_reads | `oltp_distinct_range` | 4.50ms | 2.23ms | 0.5× | 0.8% | PASS |
| mem_reads | `oltp_index_scan` | 4.04ms | 1.96ms | 0.5× | 1.7% | PASS |
| mem_reads | `select_random_points` | 20.77ms | 10.28ms | 0.5× | 1.3% | PASS |
| mem_reads | `select_random_ranges` | 6.53ms | 1.74ms | 0.3× | 1.6% | PASS |
| mem_reads | `covering_index_scan` | 7.90ms | 1.64ms | 0.2× | 1.7% | PASS |
| mem_reads | `groupby_scan` | 36.93ms | 16.74ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 10.40ms | 4.05ms | 0.4× | 1.1% | PASS |
| mem_reads | `index_join_scan` | 3.81ms | 2.95ms | 0.8× | 1.2% | PASS |
| mem_reads | `types_table_scan` | 1.12s | 165.87ms | 0.1× | 0.3% | PASS |
| mem_reads | `table_scan` | 1.24s | 189.53ms | 0.2× | 0.4% | PASS |
| mem_reads | `oltp_read_only` | 137.04ms | 58.07ms | 0.4× | 0.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 244.69ms | 105.33ms | 0.4× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 18.95ms | 14.90ms | 0.8× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 65.42ms | 55.47ms | 0.8× | 0.9% | PASS |
| mem_writes | `oltp_update_non_index` | 49.23ms | 31.84ms | 0.6× | 0.6% | PASS |
| mem_writes | `oltp_delete_insert` | 53.69ms | 40.31ms | 0.8× | 0.5% | PASS |
| mem_writes | `oltp_write_only` | 28.58ms | 24.41ms | 0.9× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 38.52ms | 21.60ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 93.94ms | 59.15ms | 0.6× | 0.7% | PASS |
| file_reads | `oltp_point_select` | 114.36ms | 28.83ms | 0.3× | 0.5% | PASS |
| file_reads | `oltp_range_select` | 25.34ms | 10.52ms | 0.4× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 23.63ms | 5.96ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 4.43ms | 1.83ms | 0.4× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 5.44ms | 2.53ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_index_scan` | 12.21ms | 4.26ms | 0.3× | 0.7% | PASS |
| file_reads | `select_random_points` | 30.15ms | 12.68ms | 0.4× | 0.6% | PASS |
| file_reads | `select_random_ranges` | 14.77ms | 3.79ms | 0.3× | 1.0% | PASS |
| file_reads | `covering_index_scan` | 16.17ms | 3.89ms | 0.2× | 0.8% | PASS |
| file_reads | `groupby_scan` | 38.01ms | 17.18ms | 0.5× | 0.6% | PASS |
| file_reads | `index_join` | 15.44ms | 5.73ms | 0.4× | 1.8% | PASS |
| file_reads | `index_join_scan` | 4.82ms | 3.31ms | 0.7× | 2.8% | PASS |
| file_reads | `types_table_scan` | 1.12s | 167.79ms | 0.2× | 0.4% | PASS |
| file_reads | `table_scan` | 1.24s | 190.21ms | 0.2× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 252.43ms | 85.56ms | 0.3× | 0.5% | PASS |
| file_writes | `oltp_bulk_insert` | 267.92ms | 123.79ms | 0.5× | 1.1% | PASS |
| file_writes | `oltp_insert` | 25.62ms | 16.37ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_update_index` | 97.40ms | 65.13ms | 0.7× | 1.4% | PASS |
| file_writes | `oltp_update_non_index` | 85.05ms | 38.55ms | 0.5× | 5.4% | PASS |
| file_writes | `oltp_delete_insert` | 86.50ms | 48.56ms | 0.6× | 1.6% | PASS |
| file_writes | `oltp_write_only` | 55.30ms | 31.50ms | 0.6× | 2.1% | PASS |
| file_writes | `types_delete_insert` | 62.17ms | 28.51ms | 0.5× | 1.7% | PASS |
| file_writes | `oltp_read_write` | 122.85ms | 65.33ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_point_select` | 61.00ms | 28.78ms | 0.5× | 0.6% | PASS |
| ac_reads | `oltp_range_select` | 19.70ms | 10.48ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_sum_range` | 18.12ms | 5.94ms | 0.3× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 3.82ms | 1.81ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 4.79ms | 2.52ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_index_scan` | 6.86ms | 4.22ms | 0.6× | 0.7% | PASS |
| ac_reads | `select_random_points` | 24.30ms | 12.70ms | 0.5× | 1.1% | PASS |
| ac_reads | `select_random_ranges` | 9.38ms | 3.79ms | 0.4× | 1.4% | PASS |
| ac_reads | `covering_index_scan` | 10.72ms | 3.88ms | 0.4× | 0.9% | PASS |
| ac_reads | `groupby_scan` | 37.42ms | 17.08ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 12.39ms | 5.66ms | 0.5× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 4.24ms | 3.23ms | 0.8× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 1.11s | 167.86ms | 0.2× | 0.3% | PASS |
| ac_reads | `table_scan` | 1.24s | 190.10ms | 0.2× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 175.09ms | 85.45ms | 0.5× | 0.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 17.52ms | 20.21ms | 1.2× | 3.1% | PASS |
| ac_writes | `oltp_insert_ac` | 19.52ms | 28.80ms | 1.5× | 3.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 20.91ms | 36.25ms | 1.7× | 3.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 17.72ms | 24.27ms | 1.4× | 3.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 19.65ms | 30.88ms | 1.6× | 4.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 19.48ms | 30.42ms | 1.6× | 4.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 18.18ms | 26.61ms | 1.5× | 3.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 25.53ms | 34.34ms | 1.3× | 2.2% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 29.54ms | 9.10ms | 0.3× | 0.9% | PASS |
| mem_reads | `oltp_range_select` | 18.16ms | 12.00ms | 0.7× | 0.7% | PASS |
| mem_reads | `oltp_sum_range` | 17.08ms | 3.30ms | 0.2× | 1.0% | PASS |
| mem_reads | `oltp_order_range` | 3.42ms | 1.88ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 4.34ms | 2.52ms | 0.6× | 1.2% | PASS |
| mem_reads | `oltp_index_scan` | 4.12ms | 2.01ms | 0.5× | 1.4% | PASS |
| mem_reads | `select_random_points` | 26.68ms | 10.06ms | 0.4× | 1.0% | PASS |
| mem_reads | `select_random_ranges` | 6.60ms | 1.42ms | 0.2× | 1.2% | PASS |
| mem_reads | `covering_index_scan` | 6.71ms | 1.38ms | 0.2× | 1.7% | PASS |
| mem_reads | `groupby_scan` | 34.99ms | 19.67ms | 0.6× | 1.1% | PASS |
| mem_reads | `index_join` | 7.29ms | 4.15ms | 0.6× | 1.4% | PASS |
| mem_reads | `index_join_scan` | 3.52ms | 2.58ms | 0.7× | 1.3% | PASS |
| mem_reads | `types_table_scan` | 1.05s | 166.26ms | 0.2× | 1.6% | PASS |
| mem_reads | `table_scan` | 1.34s | 186.83ms | 0.1× | 1.1% | PASS |
| mem_reads | `oltp_read_only` | 138.92ms | 70.37ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 203.87ms | 73.71ms | 0.4× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 16.54ms | 9.14ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 59.36ms | 41.54ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 42.93ms | 23.46ms | 0.5× | 2.0% | PASS |
| mem_writes | `oltp_delete_insert` | 42.37ms | 27.47ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_write_only` | 22.67ms | 16.20ms | 0.7× | 2.3% | PASS |
| mem_writes | `types_delete_insert` | 26.93ms | 18.56ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 86.40ms | 55.19ms | 0.6× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 55.66ms | 14.54ms | 0.3× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 20.86ms | 12.70ms | 0.6× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 19.84ms | 3.94ms | 0.2× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 3.76ms | 1.99ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 4.72ms | 2.61ms | 0.6× | 1.7% | PASS |
| file_reads | `oltp_index_scan` | 7.11ms | 2.70ms | 0.4× | 1.1% | PASS |
| file_reads | `select_random_points` | 29.91ms | 10.87ms | 0.4× | 1.3% | PASS |
| file_reads | `select_random_ranges` | 9.66ms | 2.03ms | 0.2× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 9.82ms | 2.06ms | 0.2× | 1.0% | PASS |
| file_reads | `groupby_scan` | 35.87ms | 20.12ms | 0.6× | 0.7% | PASS |
| file_reads | `index_join` | 9.30ms | 4.73ms | 0.5× | 1.0% | PASS |
| file_reads | `index_join_scan` | 3.95ms | 2.68ms | 0.7× | 1.4% | PASS |
| file_reads | `types_table_scan` | 1.03s | 166.95ms | 0.2× | 1.9% | PASS |
| file_reads | `table_scan` | 1.23s | 185.40ms | 0.2× | 4.3% | PASS |
| file_reads | `oltp_read_only` | 170.58ms | 76.13ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 250.52ms | 133.43ms | 0.5× | 2.4% | PASS |
| file_writes | `oltp_insert` | 30.21ms | 17.95ms | 0.6× | 1.7% | PASS |
| file_writes | `oltp_update_index` | 166.94ms | 109.08ms | 0.7× | 3.2% | PASS |
| file_writes | `oltp_update_non_index` | 138.90ms | 78.03ms | 0.6× | 5.2% | PASS |
| file_writes | `oltp_delete_insert` | 131.04ms | 79.80ms | 0.6× | 1.3% | PASS |
| file_writes | `oltp_write_only` | 91.36ms | 59.42ms | 0.7× | 0.4% | PASS |
| file_writes | `types_delete_insert` | 91.11ms | 51.66ms | 0.6× | 3.2% | PASS |
| file_writes | `oltp_read_write` | 160.72ms | 99.66ms | 0.6× | 4.0% | PASS |
| ac_reads | `oltp_point_select` | 36.97ms | 14.39ms | 0.4× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 18.67ms | 12.63ms | 0.7× | 0.8% | PASS |
| ac_reads | `oltp_sum_range` | 17.53ms | 3.90ms | 0.2× | 0.9% | PASS |
| ac_reads | `oltp_order_range` | 3.55ms | 1.96ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_distinct_range` | 4.53ms | 2.64ms | 0.6× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 5.37ms | 2.71ms | 0.5× | 1.3% | PASS |
| ac_reads | `select_random_points` | 27.87ms | 10.84ms | 0.4× | 1.0% | PASS |
| ac_reads | `select_random_ranges` | 7.71ms | 2.01ms | 0.3× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 7.76ms | 2.04ms | 0.3× | 1.9% | PASS |
| ac_reads | `groupby_scan` | 34.89ms | 19.79ms | 0.6× | 1.1% | PASS |
| ac_reads | `index_join` | 8.14ms | 4.61ms | 0.6× | 1.2% | PASS |
| ac_reads | `index_join_scan` | 3.73ms | 2.65ms | 0.7× | 1.5% | PASS |
| ac_reads | `types_table_scan` | 975.33ms | 163.43ms | 0.2× | 0.6% | PASS |
| ac_reads | `table_scan` | 1.33s | 184.44ms | 0.1× | 1.6% | PASS |
| ac_reads | `oltp_read_only` | 150.24ms | 78.40ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 29.16ms | 36.97ms | 1.3× | 2.6% | PASS |
| ac_writes | `oltp_insert_ac` | 31.35ms | 44.38ms | 1.4× | 3.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 32.47ms | 58.34ms | 1.8× | 3.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 29.35ms | 40.44ms | 1.4× | 2.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 31.32ms | 47.36ms | 1.5× | 2.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 31.48ms | 45.69ms | 1.5× | 3.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 29.06ms | 37.01ms | 1.3× | 3.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 35.83ms | 48.26ms | 1.3× | 2.6% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 45s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,826 | 1,839 | 1.01× | 2,821 | 2,522 | 0.89× |
| `orm` | 75 | 69 | 0.92× | 235 | 114 | 0.49× |
| `cte` | 79 | 66 | 0.84× | 68 | 67 | 0.99× |
| `json` | 363 | 305 | 0.84× | 1,395 | 1,080 | 0.77× |
| `fp` | 34 | 34 | 1.00× | 33 | 43 | 1.30× |
| `parsenumber` | 14 | 2 | 0.14× | 14 | 2 | 0.14× |
| `orindex` | 321 | 300 | 0.93× | 318 | 313 | 0.98× |
| `star` | 21 | 22 | 1.05× | 24 | 34 | 1.42× |
| `app` | 52 | 32 | 0.62× | 160 | 173 | 1.08× |
| **TOTAL** | **2,785** | **2,669** | **0.96×** | **5,068** | **4,348** | **0.86×** |

## Version-control latency

Wall time: 5m 12s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 18.43ms | 22.00ms | 83.8% | 0.9% | PASS |
| `status_dirty_many_tables` | 19.95ms | 24.00ms | 83.1% | 0.8% | PASS |
| `diff_regular_working_one_table` | 19.00ms | 23.00ms | 82.6% | 0.5% | PASS |
| `diff_regular_working_many_tables` | 19.43ms | 23.00ms | 84.5% | 0.6% | PASS |
| `diff_stat_working_many_tables` | 19.41ms | 23.00ms | 84.4% | 0.6% | PASS |
| `diff_schema_working_many_tables` | 20.11ms | 24.00ms | 83.8% | 0.5% | PASS |
| `branch_list_many_branches` | 17.33ms | 21.00ms | 82.5% | 0.7% | PASS |
| `branch_create_delete` | 22.09ms | 28.00ms | 78.9% | 0.7% | PASS |
| `at_literal_deep_history` | 17.07ms | 21.00ms | 81.3% | 0.8% | PASS |
| `diff_literal_deep_history` | 17.13ms | 21.00ms | 81.6% | 0.9% | PASS |
| `history_literal_deep_history` | 18.18ms | 22.00ms | 82.7% | 1.0% | PASS |
| `checkout_branch_clean` | 18.61ms | 22.00ms | 84.6% | 0.7% | PASS |
| `merge_data_no_conflicts` | 20.31ms | 25.00ms | 81.2% | 1.0% | PASS |
| `merge_data_secondary_index` | 270.50ms | 300.00ms | 90.2% | 1.0% | PASS |
| `merge_schema_no_conflicts` | 17.52ms | 21.00ms | 83.4% | 0.8% | PASS |
| `merge_data_conflicts` | 21.95ms | 26.00ms | 84.4% | 0.6% | PASS |
| `merge_data_conflicts_with_resolve` | 23.45ms | 29.00ms | 80.9% | 0.6% | PASS |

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

candidate: 5c695c6.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 411.779 | 411.588–487.590 | 31.488 | 242.85 | 107967242 |
| push_initial | candidate | 621.905 | 560.006–675.446 | 191.322 | 160.80 | 107956976 |
| clone_initial | candidate | 622.642 | 617.285–701.363 | 193.265 | 160.61 | 108474990 |
| push_noop | candidate | 0.514 | 0.473–0.560 | 0.256 | — | 0 |
| fetch_noop | candidate | 0.101 | 0.088–0.103 | 0.103 | — | 0 |
| push_incremental | candidate | 71.020 | 61.287–153.672 | 34.012 | 14.08 | 7909775 |
| fetch_incremental | candidate | 69.512 | 67.893–82.879 | 40.464 | 14.39 | 7910084 |
| pull_fast_forward | candidate | 70.351 | 68.596–71.770 | 40.707 | 14.21 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.74 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.78 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.21 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.21 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.21 | 9.905 | 7.910 | 678 | 124 |
| fetch_incremental | candidate | 47.21 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.21 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 5c695c6.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 5294.336 | 5217.397–5366.778 | 302.674 | 188.88 | 1079662637 |
| push_initial | candidate | 5000.691 | 4922.375–6321.005 | 1247.957 | 199.97 | 1079566479 |
| clone_initial | candidate | 5189.882 | 4959.964–6322.583 | 1265.434 | 192.68 | 1102407281 |
| push_noop | candidate | 0.645 | 0.623–0.676 | 0.247 | — | 0 |
| fetch_noop | candidate | 0.085 | 0.084–0.098 | 0.087 | — | 0 |
| push_incremental | candidate | 194.029 | 192.919–195.051 | 121.598 | 5.15 | 15821583 |
| fetch_incremental | candidate | 289.025 | 285.819–389.071 | 229.097 | 3.46 | 15822093 |
| pull_fast_forward | candidate | 302.242 | 301.797–314.704 | 236.932 | 3.31 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.05 | 1102.469 | 1079.567 | 23135 | 16530 |
| clone_initial | candidate | 144.12 | 1102.501 | 1103.453 | 23192 | 16950 |
| push_noop | candidate | 49.96 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.96 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.80 | 31.674 | 15.822 | 4292 | 245 |
| fetch_incremental | candidate | 49.96 | 42.882 | 15.822 | 6184 | 245 |
| pull_fast_forward | candidate | 49.96 | 42.885 | 16.868 | 6200 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
