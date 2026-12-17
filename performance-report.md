# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-16 10:51 UTC
>
> Commit: [`0df099123363fae37209d57a8dea0cbbcf363b9d`](https://github.com/dolthub/doltlite/commit/0df099123363fae37209d57a8dea0cbbcf363b9d)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/49764828567)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.43× | 1.3% | **PASS** |
| Writes | 0.62× | 1.2% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.40× | 1.2% | **PASS** |
| Writes | 0.60× | 2.2% | **PASS** |
| Autocommit writes | 1.59× | 2.8% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.45× | 0.43× | -3.9% (-0.02×) | **PASS** |
| In-memory Writes | 0.66× | 0.62× | -5.5% (-0.04×) | **PASS** |
| Worst workload (`groupby_scan`) | 0.52× | 0.54× | +5.0% (+0.03×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.43× | 1.1% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.44× | 1.4% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.46× | 1.3% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.40× | 2.3% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.63× | 1.0% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.64× | 1.5% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.65× | 1.1% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.58× | 1.5% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.39× | 1.1% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.40× | 1.5% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.42× | 1.1% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.36× | 1.0% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.63× | 1.6% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.59× | 2.0% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.61× | 2.2% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.56× | 5.1% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.45× | 1.0% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.44× | 2.0% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.47× | 1.1% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.45× | 0.9% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.46× | 2.4% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.52× | 3.0% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.54× | 2.1% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.83× | 16.5% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.59ms | 7.67ms | 0.4× | 0.8% | PASS |
| mem_reads | `oltp_range_select` | 10.00ms | 6.02ms | 0.6× | 0.7% | PASS |
| mem_reads | `oltp_sum_range` | 9.00ms | 2.78ms | 0.3× | 1.2% | PASS |
| mem_reads | `oltp_order_range` | 2.50ms | 1.26ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_distinct_range` | 3.36ms | 1.97ms | 0.6× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 3.51ms | 1.72ms | 0.5× | 1.1% | PASS |
| mem_reads | `select_random_points` | 12.61ms | 6.33ms | 0.5× | 1.3% | PASS |
| mem_reads | `select_random_ranges` | 3.98ms | 1.21ms | 0.3× | 1.3% | PASS |
| mem_reads | `covering_index_scan` | 6.50ms | 1.27ms | 0.2× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 29.24ms | 15.09ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 5.16ms | 3.14ms | 0.6× | 0.8% | PASS |
| mem_reads | `index_join_scan` | 2.80ms | 2.02ms | 0.7× | 0.8% | PASS |
| mem_reads | `types_table_scan` | 988.11ms | 150.98ms | 0.2× | 1.6% | PASS |
| mem_reads | `table_scan` | 1.18s | 171.54ms | 0.1× | 0.8% | PASS |
| mem_reads | `oltp_read_only` | 96.01ms | 49.32ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 141.54ms | 55.58ms | 0.4× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 12.71ms | 6.78ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 45.24ms | 34.09ms | 0.8× | 1.0% | PASS |
| mem_writes | `oltp_update_non_index` | 30.22ms | 19.50ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_delete_insert` | 40.10ms | 25.54ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 19.09ms | 14.27ms | 0.7× | 2.0% | PASS |
| mem_writes | `types_delete_insert` | 21.16ms | 14.04ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 57.89ms | 40.27ms | 0.7× | 1.2% | PASS |
| file_reads | `oltp_point_select` | 47.87ms | 13.02ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 12.96ms | 6.79ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_sum_range` | 11.81ms | 3.40ms | 0.3× | 1.6% | PASS |
| file_reads | `oltp_order_range` | 2.87ms | 1.38ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.74ms | 2.08ms | 0.6× | 0.9% | PASS |
| file_reads | `oltp_index_scan` | 6.40ms | 2.35ms | 0.4× | 1.0% | PASS |
| file_reads | `select_random_points` | 15.85ms | 7.17ms | 0.5× | 1.1% | PASS |
| file_reads | `select_random_ranges` | 6.76ms | 1.77ms | 0.3× | 1.0% | PASS |
| file_reads | `covering_index_scan` | 9.47ms | 1.89ms | 0.2× | 1.3% | PASS |
| file_reads | `groupby_scan` | 29.58ms | 15.32ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 6.87ms | 3.63ms | 0.5× | 1.4% | PASS |
| file_reads | `index_join_scan` | 3.19ms | 2.13ms | 0.7× | 1.2% | PASS |
| file_reads | `types_table_scan` | 961.85ms | 151.23ms | 0.2× | 0.5% | PASS |
| file_reads | `table_scan` | 1.11s | 171.70ms | 0.2× | 1.7% | PASS |
| file_reads | `oltp_read_only` | 130.54ms | 56.88ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 189.91ms | 105.73ms | 0.6× | 1.5% | PASS |
| file_writes | `oltp_insert` | 25.23ms | 17.92ms | 0.7× | 1.6% | PASS |
| file_writes | `oltp_update_index` | 140.84ms | 89.73ms | 0.6× | 0.3% | PASS |
| file_writes | `oltp_update_non_index` | 110.28ms | 59.62ms | 0.5× | 0.4% | PASS |
| file_writes | `oltp_delete_insert` | 120.67ms | 77.53ms | 0.6× | 5.8% | PASS |
| file_writes | `oltp_write_only` | 90.31ms | 59.37ms | 0.7× | 5.6% | PASS |
| file_writes | `types_delete_insert` | 69.93ms | 46.37ms | 0.7× | 7.6% | PASS |
| file_writes | `oltp_read_write` | 121.39ms | 79.48ms | 0.7× | 0.5% | PASS |
| ac_reads | `oltp_point_select` | 29.55ms | 12.86ms | 0.4× | 0.6% | PASS |
| ac_reads | `oltp_range_select` | 11.01ms | 6.73ms | 0.6× | 0.9% | PASS |
| ac_reads | `oltp_sum_range` | 10.33ms | 3.38ms | 0.3× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 2.67ms | 1.37ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 3.55ms | 2.06ms | 0.6× | 1.0% | PASS |
| ac_reads | `oltp_index_scan` | 4.75ms | 2.38ms | 0.5× | 1.2% | PASS |
| ac_reads | `select_random_points` | 14.06ms | 7.10ms | 0.5× | 1.1% | PASS |
| ac_reads | `select_random_ranges` | 5.03ms | 1.76ms | 0.4× | 1.0% | PASS |
| ac_reads | `covering_index_scan` | 7.58ms | 1.88ms | 0.2× | 1.3% | PASS |
| ac_reads | `groupby_scan` | 29.37ms | 15.32ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 6.06ms | 3.61ms | 0.6× | 1.2% | PASS |
| ac_reads | `index_join_scan` | 3.05ms | 2.12ms | 0.7× | 0.9% | PASS |
| ac_reads | `types_table_scan` | 955.74ms | 151.15ms | 0.2× | 0.3% | PASS |
| ac_reads | `table_scan` | 1.09s | 171.97ms | 0.2× | 1.1% | PASS |
| ac_reads | `oltp_read_only` | 104.54ms | 56.67ms | 0.5× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 27.40ms | 35.91ms | 1.3× | 2.8% | PASS |
| ac_writes | `oltp_insert_ac` | 29.91ms | 42.42ms | 1.4× | 1.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 32.65ms | 57.35ms | 1.8× | 2.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 27.07ms | 39.05ms | 1.4× | 2.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 29.22ms | 44.70ms | 1.5× | 1.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 29.14ms | 43.52ms | 1.5× | 2.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 30.31ms | 38.51ms | 1.3× | 4.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 32.10ms | 46.52ms | 1.4× | 2.5% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 25.99ms | 8.64ms | 0.3× | 2.0% | PASS |
| mem_reads | `oltp_range_select` | 12.68ms | 6.51ms | 0.5× | 0.9% | PASS |
| mem_reads | `oltp_sum_range` | 12.73ms | 3.41ms | 0.3× | 1.4% | PASS |
| mem_reads | `oltp_order_range` | 2.49ms | 1.21ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_distinct_range` | 3.12ms | 1.74ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 2.92ms | 1.94ms | 0.7× | 1.5% | PASS |
| mem_reads | `select_random_points` | 18.72ms | 9.47ms | 0.5× | 1.3% | PASS |
| mem_reads | `select_random_ranges` | 4.91ms | 1.38ms | 0.3× | 2.5% | PASS |
| mem_reads | `covering_index_scan` | 4.95ms | 1.46ms | 0.3× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 23.79ms | 12.79ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 9.69ms | 3.94ms | 0.4× | 1.7% | PASS |
| mem_reads | `index_join_scan` | 2.83ms | 2.60ms | 0.9× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 780.15ms | 133.79ms | 0.2× | 1.0% | PASS |
| mem_reads | `table_scan` | 875.65ms | 153.99ms | 0.2× | 2.5% | PASS |
| mem_reads | `oltp_read_only` | 100.21ms | 45.23ms | 0.5× | 1.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 147.08ms | 60.60ms | 0.4× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 11.66ms | 8.44ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 48.82ms | 37.86ms | 0.8× | 1.5% | PASS |
| mem_writes | `oltp_update_non_index` | 34.75ms | 21.64ms | 0.6× | 1.7% | PASS |
| mem_writes | `oltp_delete_insert` | 39.63ms | 25.78ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 20.81ms | 15.63ms | 0.8× | 1.5% | PASS |
| mem_writes | `types_delete_insert` | 28.19ms | 15.57ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_read_write` | 69.31ms | 43.05ms | 0.6× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 45.74ms | 12.15ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 14.29ms | 7.06ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 14.57ms | 3.87ms | 0.3× | 1.8% | PASS |
| file_reads | `oltp_order_range` | 2.64ms | 1.28ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_distinct_range` | 3.31ms | 1.79ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 5.03ms | 2.33ms | 0.5× | 1.3% | PASS |
| file_reads | `select_random_points` | 21.20ms | 10.30ms | 0.5× | 1.3% | PASS |
| file_reads | `select_random_ranges` | 6.91ms | 1.80ms | 0.3× | 1.8% | PASS |
| file_reads | `covering_index_scan` | 7.08ms | 1.88ms | 0.3× | 1.2% | PASS |
| file_reads | `groupby_scan` | 23.80ms | 13.04ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 10.77ms | 4.18ms | 0.4× | 2.4% | PASS |
| file_reads | `index_join_scan` | 3.03ms | 2.63ms | 0.9× | 2.8% | PASS |
| file_reads | `types_table_scan` | 784.18ms | 137.88ms | 0.2× | 1.5% | PASS |
| file_reads | `table_scan` | 880.30ms | 155.96ms | 0.2× | 2.2% | PASS |
| file_reads | `oltp_read_only` | 129.43ms | 50.70ms | 0.4× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 162.00ms | 75.41ms | 0.5× | 1.3% | PASS |
| file_writes | `oltp_insert` | 15.44ms | 11.09ms | 0.7× | 1.5% | PASS |
| file_writes | `oltp_update_index` | 68.86ms | 48.72ms | 0.7× | 1.9% | PASS |
| file_writes | `oltp_update_non_index` | 52.19ms | 30.11ms | 0.6× | 2.2% | PASS |
| file_writes | `oltp_delete_insert` | 60.66ms | 34.52ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_write_only` | 35.59ms | 21.85ms | 0.6× | 2.2% | PASS |
| file_writes | `types_delete_insert` | 44.33ms | 20.82ms | 0.5× | 2.2% | PASS |
| file_writes | `oltp_read_write` | 81.84ms | 48.13ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_point_select` | 30.93ms | 11.27ms | 0.4× | 2.1% | PASS |
| ac_reads | `oltp_range_select` | 12.34ms | 6.65ms | 0.5× | 2.4% | PASS |
| ac_reads | `oltp_sum_range` | 12.64ms | 3.64ms | 0.3× | 2.0% | PASS |
| ac_reads | `oltp_order_range` | 2.50ms | 1.22ms | 0.5× | 2.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.17ms | 1.76ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_index_scan` | 3.66ms | 2.24ms | 0.6× | 2.5% | PASS |
| ac_reads | `select_random_points` | 19.66ms | 10.08ms | 0.5× | 1.7% | PASS |
| ac_reads | `select_random_ranges` | 5.73ms | 1.74ms | 0.3× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 5.68ms | 1.77ms | 0.3× | 2.8% | PASS |
| ac_reads | `groupby_scan` | 23.33ms | 12.78ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 9.84ms | 3.64ms | 0.4× | 2.2% | PASS |
| ac_reads | `index_join_scan` | 2.88ms | 2.50ms | 0.9× | 4.1% | PASS |
| ac_reads | `types_table_scan` | 780.60ms | 135.74ms | 0.2× | 1.1% | PASS |
| ac_reads | `table_scan` | 895.71ms | 151.73ms | 0.2× | 1.8% | PASS |
| ac_reads | `oltp_read_only` | 103.47ms | 49.59ms | 0.5× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.34ms | 10.75ms | 1.2× | 2.0% | PASS |
| ac_writes | `oltp_insert_ac` | 10.33ms | 14.12ms | 1.4× | 2.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.52ms | 19.98ms | 1.9× | 3.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.75ms | 12.72ms | 1.5× | 1.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.43ms | 18.27ms | 1.8× | 4.1% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.22ms | 17.85ms | 1.7× | 4.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.35ms | 13.83ms | 1.5× | 2.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 14.16ms | 20.51ms | 1.4× | 4.3% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.77ms | 8.46ms | 0.3× | 0.8% | PASS |
| mem_reads | `oltp_range_select` | 11.52ms | 6.23ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 11.45ms | 3.38ms | 0.3× | 1.3% | PASS |
| mem_reads | `oltp_order_range` | 2.38ms | 1.21ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 3.02ms | 1.74ms | 0.6× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 2.91ms | 2.05ms | 0.7× | 2.3% | PASS |
| mem_reads | `select_random_points` | 17.86ms | 9.59ms | 0.5× | 0.8% | PASS |
| mem_reads | `select_random_ranges` | 4.74ms | 1.45ms | 0.3× | 1.4% | PASS |
| mem_reads | `covering_index_scan` | 4.95ms | 1.54ms | 0.3× | 1.1% | PASS |
| mem_reads | `groupby_scan` | 23.34ms | 12.59ms | 0.5× | 0.5% | PASS |
| mem_reads | `index_join` | 9.59ms | 4.16ms | 0.4× | 1.7% | PASS |
| mem_reads | `index_join_scan` | 2.78ms | 2.92ms | 1.1× | 1.6% | PASS |
| mem_reads | `types_table_scan` | 780.83ms | 135.03ms | 0.2× | 1.3% | PASS |
| mem_reads | `table_scan` | 884.02ms | 151.39ms | 0.2× | 3.3% | PASS |
| mem_reads | `oltp_read_only` | 100.17ms | 45.68ms | 0.5× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 145.94ms | 60.16ms | 0.4× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 11.86ms | 8.60ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 48.29ms | 37.81ms | 0.8× | 0.9% | PASS |
| mem_writes | `oltp_update_non_index` | 34.62ms | 21.31ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_delete_insert` | 38.78ms | 26.12ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 20.25ms | 15.45ms | 0.8× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 26.81ms | 15.51ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 66.45ms | 42.76ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_point_select` | 45.80ms | 12.25ms | 0.3× | 1.1% | PASS |
| file_reads | `oltp_range_select` | 13.67ms | 6.96ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 13.62ms | 3.92ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 2.62ms | 1.30ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 3.29ms | 1.84ms | 0.6× | 1.8% | PASS |
| file_reads | `oltp_index_scan` | 5.07ms | 2.48ms | 0.5× | 1.7% | PASS |
| file_reads | `select_random_points` | 20.28ms | 10.17ms | 0.5× | 1.6% | PASS |
| file_reads | `select_random_ranges` | 6.85ms | 1.81ms | 0.3× | 1.7% | PASS |
| file_reads | `covering_index_scan` | 7.09ms | 2.01ms | 0.3× | 1.1% | PASS |
| file_reads | `groupby_scan` | 23.44ms | 12.91ms | 0.6× | 0.6% | PASS |
| file_reads | `index_join` | 10.77ms | 4.44ms | 0.4× | 2.2% | PASS |
| file_reads | `index_join_scan` | 3.02ms | 2.95ms | 1.0× | 1.6% | PASS |
| file_reads | `types_table_scan` | 772.55ms | 135.19ms | 0.2× | 0.5% | PASS |
| file_reads | `table_scan` | 869.91ms | 151.44ms | 0.2× | 0.6% | PASS |
| file_reads | `oltp_read_only` | 120.39ms | 49.25ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 157.03ms | 71.15ms | 0.5× | 1.7% | PASS |
| file_writes | `oltp_insert` | 15.42ms | 10.59ms | 0.7× | 2.1% | PASS |
| file_writes | `oltp_update_index` | 63.34ms | 47.10ms | 0.7× | 1.5% | PASS |
| file_writes | `oltp_update_non_index` | 49.34ms | 28.20ms | 0.6× | 2.6% | PASS |
| file_writes | `oltp_delete_insert` | 55.18ms | 33.74ms | 0.6× | 2.8% | PASS |
| file_writes | `oltp_write_only` | 34.51ms | 22.15ms | 0.6× | 2.6% | PASS |
| file_writes | `types_delete_insert` | 39.04ms | 20.81ms | 0.5× | 2.4% | PASS |
| file_writes | `oltp_read_write` | 81.69ms | 50.07ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_point_select` | 31.79ms | 12.20ms | 0.4× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 12.44ms | 6.90ms | 0.6× | 1.0% | PASS |
| ac_reads | `oltp_sum_range` | 12.37ms | 3.89ms | 0.3× | 1.2% | PASS |
| ac_reads | `oltp_order_range` | 2.52ms | 1.29ms | 0.5× | 1.8% | PASS |
| ac_reads | `oltp_distinct_range` | 3.17ms | 1.83ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 3.77ms | 2.46ms | 0.7× | 2.1% | PASS |
| ac_reads | `select_random_points` | 19.09ms | 10.14ms | 0.5× | 0.9% | PASS |
| ac_reads | `select_random_ranges` | 5.64ms | 1.82ms | 0.3× | 2.2% | PASS |
| ac_reads | `covering_index_scan` | 5.72ms | 1.97ms | 0.3× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 23.23ms | 12.79ms | 0.6× | 0.8% | PASS |
| ac_reads | `index_join` | 10.35ms | 4.59ms | 0.4× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 3.00ms | 2.98ms | 1.0× | 1.5% | PASS |
| ac_reads | `types_table_scan` | 770.56ms | 135.04ms | 0.2× | 0.5% | PASS |
| ac_reads | `table_scan` | 869.73ms | 151.88ms | 0.2× | 0.7% | PASS |
| ac_reads | `oltp_read_only` | 101.23ms | 49.27ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.34ms | 10.63ms | 1.1× | 1.9% | PASS |
| ac_writes | `oltp_insert_ac` | 10.33ms | 15.68ms | 1.5× | 2.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.63ms | 21.03ms | 2.0× | 4.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.91ms | 12.97ms | 1.5× | 2.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.35ms | 17.41ms | 1.7× | 1.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.97ms | 16.62ms | 1.7× | 3.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.28ms | 13.54ms | 1.5× | 2.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.69ms | 20.96ms | 1.5× | 1.7% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 26.94ms | 7.98ms | 0.3× | 2.4% | PASS |
| mem_reads | `oltp_range_select` | 16.19ms | 10.28ms | 0.6× | 2.3% | PASS |
| mem_reads | `oltp_sum_range` | 14.53ms | 2.83ms | 0.2× | 2.9% | PASS |
| mem_reads | `oltp_order_range` | 2.96ms | 1.58ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 3.76ms | 2.18ms | 0.6× | 0.8% | PASS |
| mem_reads | `oltp_index_scan` | 3.71ms | 1.55ms | 0.4× | 3.3% | PASS |
| mem_reads | `select_random_points` | 21.97ms | 8.27ms | 0.4× | 2.2% | PASS |
| mem_reads | `select_random_ranges` | 6.00ms | 1.17ms | 0.2× | 2.9% | PASS |
| mem_reads | `covering_index_scan` | 6.06ms | 1.18ms | 0.2× | 3.8% | PASS |
| mem_reads | `groupby_scan` | 30.97ms | 17.74ms | 0.6× | 0.8% | PASS |
| mem_reads | `index_join` | 6.28ms | 3.14ms | 0.5× | 3.4% | PASS |
| mem_reads | `index_join_scan` | 3.23ms | 2.19ms | 0.7× | 2.3% | PASS |
| mem_reads | `types_table_scan` | 856.98ms | 127.88ms | 0.1× | 0.5% | PASS |
| mem_reads | `table_scan` | 1.03s | 146.67ms | 0.1× | 2.4% | PASS |
| mem_reads | `oltp_read_only` | 121.21ms | 58.35ms | 0.5× | 1.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 192.65ms | 68.70ms | 0.4× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 15.12ms | 8.34ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_update_index` | 53.81ms | 35.94ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 41.99ms | 21.53ms | 0.5× | 1.5% | PASS |
| mem_writes | `oltp_delete_insert` | 39.82ms | 25.95ms | 0.7× | 1.7% | PASS |
| mem_writes | `oltp_write_only` | 22.45ms | 15.68ms | 0.7× | 1.7% | PASS |
| mem_writes | `types_delete_insert` | 26.36ms | 15.17ms | 0.6× | 1.8% | PASS |
| mem_writes | `oltp_read_write` | 76.24ms | 46.11ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_point_select` | 87.31ms | 22.43ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 22.37ms | 11.80ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_sum_range` | 20.92ms | 4.50ms | 0.2× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 3.72ms | 1.82ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_distinct_range` | 4.51ms | 2.41ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 10.34ms | 3.38ms | 0.3× | 0.8% | PASS |
| file_reads | `select_random_points` | 29.91ms | 10.42ms | 0.3× | 2.3% | PASS |
| file_reads | `select_random_ranges` | 12.60ms | 2.80ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 12.74ms | 2.90ms | 0.2× | 0.9% | PASS |
| file_reads | `groupby_scan` | 31.63ms | 18.02ms | 0.6× | 0.8% | PASS |
| file_reads | `index_join` | 9.82ms | 4.39ms | 0.4× | 1.4% | PASS |
| file_reads | `index_join_scan` | 3.98ms | 2.42ms | 0.6× | 2.1% | PASS |
| file_reads | `types_table_scan` | 861.12ms | 128.95ms | 0.1× | 0.7% | PASS |
| file_reads | `table_scan` | 1.19s | 150.80ms | 0.1× | 3.8% | PASS |
| file_reads | `oltp_read_only` | 213.09ms | 80.60ms | 0.4× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 246.59ms | 126.48ms | 0.5× | 4.8% | PASS |
| file_writes | `oltp_insert` | 33.63ms | 22.58ms | 0.7× | 14.2% | PASS |
| file_writes | `oltp_update_index` | 169.92ms | 98.07ms | 0.6× | 7.1% | PASS |
| file_writes | `oltp_update_non_index` | 141.58ms | 67.71ms | 0.5× | 18.0% | PASS |
| file_writes | `oltp_delete_insert` | 135.37ms | 76.90ms | 0.6× | 4.0% | PASS |
| file_writes | `oltp_write_only` | 97.05ms | 57.83ms | 0.6× | 3.3% | PASS |
| file_writes | `types_delete_insert` | 86.67ms | 48.05ms | 0.6× | 5.4% | PASS |
| file_writes | `oltp_read_write` | 160.23ms | 88.78ms | 0.6× | 4.3% | PASS |
| ac_reads | `oltp_point_select` | 46.71ms | 22.65ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 18.50ms | 11.86ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_sum_range` | 17.04ms | 4.53ms | 0.3× | 1.5% | PASS |
| ac_reads | `oltp_order_range` | 3.36ms | 1.82ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_distinct_range` | 4.16ms | 2.42ms | 0.6× | 0.9% | PASS |
| ac_reads | `oltp_index_scan` | 6.22ms | 3.37ms | 0.5× | 0.8% | PASS |
| ac_reads | `select_random_points` | 24.68ms | 10.15ms | 0.4× | 1.1% | PASS |
| ac_reads | `select_random_ranges` | 8.39ms | 2.79ms | 0.3× | 1.0% | PASS |
| ac_reads | `covering_index_scan` | 8.54ms | 2.87ms | 0.3× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 30.91ms | 17.96ms | 0.6× | 0.6% | PASS |
| ac_reads | `index_join` | 7.75ms | 4.32ms | 0.6× | 0.7% | PASS |
| ac_reads | `index_join_scan` | 3.60ms | 2.40ms | 0.7× | 1.3% | PASS |
| ac_reads | `types_table_scan` | 857.56ms | 128.68ms | 0.2× | 0.8% | PASS |
| ac_reads | `table_scan` | 1.03s | 148.05ms | 0.1× | 3.6% | PASS |
| ac_reads | `oltp_read_only` | 152.48ms | 80.72ms | 0.5× | 1.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 19.95ms | 24.81ms | 1.2× | 25.0% | PASS |
| ac_writes | `oltp_insert_ac` | 22.58ms | 38.74ms | 1.7× | 14.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 21.75ms | 49.08ms | 2.3× | 13.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.85ms | 37.90ms | 1.7× | 28.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.24ms | 49.62ms | 2.0× | 44.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 21.60ms | 42.01ms | 1.9× | 19.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 18.51ms | 34.13ms | 1.8× | 11.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 25.25ms | 42.32ms | 1.7× | 10.1% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 26s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,585 | 1,631 | 1.03× | 2,451 | 2,206 | 0.90× |
| `orm` | 64 | 55 | 0.86× | 221 | 100 | 0.45× |
| `cte` | 64 | 58 | 0.91× | 56 | 60 | 1.07× |
| `json` | 310 | 295 | 0.95× | 1,289 | 1,148 | 0.89× |
| `fp` | 30 | 30 | 1.00× | 31 | 44 | 1.42× |
| `parsenumber` | 11 | 1 | 0.09× | 11 | 1 | 0.09× |
| `orindex` | 224 | 207 | 0.92× | 228 | 218 | 0.96× |
| `star` | 17 | 20 | 1.18× | 23 | 37 | 1.61× |
| `app` | 42 | 25 | 0.60× | 129 | 145 | 1.12× |
| **TOTAL** | **2,347** | **2,322** | **0.99×** | **4,439** | **3,959** | **0.89×** |

## Version-control latency

Wall time: 5m 17s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 16.61ms | 22.00ms | 75.5% | 1.9% | PASS |
| `status_dirty_many_tables` | 17.96ms | 24.00ms | 74.8% | 2.0% | PASS |
| `diff_regular_working_one_table` | 17.29ms | 23.00ms | 75.2% | 1.3% | PASS |
| `diff_regular_working_many_tables` | 17.58ms | 23.00ms | 76.5% | 1.5% | PASS |
| `diff_stat_working_many_tables` | 17.56ms | 23.00ms | 76.4% | 1.6% | PASS |
| `diff_schema_working_many_tables` | 18.37ms | 24.00ms | 76.5% | 1.3% | PASS |
| `branch_list_many_branches` | 14.94ms | 21.00ms | 71.1% | 1.3% | PASS |
| `branch_create_delete` | 22.56ms | 28.00ms | 80.6% | 5.2% | PASS |
| `at_literal_deep_history` | 15.37ms | 21.00ms | 73.2% | 3.3% | PASS |
| `diff_literal_deep_history` | 15.42ms | 21.00ms | 73.4% | 3.3% | PASS |
| `history_literal_deep_history` | 16.17ms | 22.00ms | 73.5% | 2.2% | PASS |
| `checkout_branch_clean` | 17.55ms | 22.00ms | 79.8% | 2.8% | PASS |
| `merge_data_no_conflicts` | 17.72ms | 25.00ms | 70.9% | 1.8% | PASS |
| `merge_data_secondary_index` | 241.61ms | 300.00ms | 80.5% | 2.9% | PASS |
| `merge_schema_no_conflicts` | 15.40ms | 21.00ms | 73.3% | 3.6% | PASS |
| `merge_data_conflicts` | 18.91ms | 26.00ms | 72.7% | 1.7% | PASS |
| `merge_data_conflicts_with_resolve` | 20.60ms | 29.00ms | 71.0% | 1.4% | PASS |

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

candidate: 0df0991.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 418.399 | 416.265–550.863 | 34.559 | 239.01 | 107967242 |
| push_initial | candidate | 550.791 | 548.492–591.382 | 169.071 | 181.56 | 107956976 |
| clone_initial | candidate | 559.431 | 554.788–571.141 | 168.881 | 178.75 | 108474990 |
| push_noop | candidate | 0.646 | 0.599–0.958 | 0.210 | — | 0 |
| fetch_noop | candidate | 0.062 | 0.057–0.081 | 0.063 | — | 0 |
| push_incremental | candidate | 58.253 | 57.357–69.704 | 29.268 | 17.17 | 7909775 |
| fetch_incremental | candidate | 64.501 | 63.355–67.108 | 35.920 | 15.50 | 7910084 |
| pull_fast_forward | candidate | 68.507 | 68.442–73.451 | 36.664 | 14.60 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.75 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.70 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.11 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.11 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.11 | 9.907 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 47.11 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.11 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 0df0991.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 3377.808 | 3172.869–4108.917 | 498.667 | 296.05 | 1079662637 |
| push_initial | candidate | 4154.660 | 4116.095–4781.036 | 1550.781 | 240.69 | 1079566479 |
| clone_initial | candidate | 4100.955 | 4094.736–4134.122 | 1491.931 | 243.85 | 1102407281 |
| push_noop | candidate | 0.417 | 0.402–0.456 | 0.178 | — | 0 |
| fetch_noop | candidate | 0.057 | 0.057–0.059 | 0.059 | — | 0 |
| push_incremental | candidate | 131.657 | 129.839–134.582 | 129.025 | 7.60 | 15821583 |
| fetch_incremental | candidate | 254.444 | 254.084–254.663 | 250.691 | 3.93 | 15822093 |
| pull_fast_forward | candidate | 253.975 | 253.743–255.334 | 250.082 | 3.94 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.14 | 1102.129 | 1079.567 | 23052 | 16530 |
| clone_initial | candidate | 144.11 | 1102.161 | 1103.453 | 23109 | 16950 |
| push_noop | candidate | 49.82 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.82 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.75 | 30.990 | 15.822 | 4125 | 245 |
| fetch_incremental | candidate | 49.82 | 42.198 | 15.822 | 6017 | 245 |
| pull_fast_forward | candidate | 49.82 | 42.201 | 16.868 | 6033 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
