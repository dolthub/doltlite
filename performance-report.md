# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-30 10:53 UTC
>
> Commit: [`f240e16a182a270870702bba9b6f6753e1937f4f`](https://github.com/dolthub/doltlite/commit/f240e16a182a270870702bba9b6f6753e1937f4f)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/52721870445)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.39× | 1.8% | **PASS** |
| Writes | 0.62× | 1.3% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.34× | 1.4% | **PASS** |
| Writes | 0.51× | 3.3% | **PASS** |
| Autocommit writes | 1.52× | 7.8% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.41× | 0.39× | -5.3% (-0.02×) | **PASS** |
| In-memory Writes | 0.63× | 0.62× | -1.8% (-0.01×) | **PASS** |
| Worst workload (`groupby_scan`) | 0.50× | 0.55× | +10.2% (+0.05×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.40× | 1.9% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.37× | 2.5% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.39× | 1.7% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.39× | 1.6% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.60× | 1.1% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.64× | 1.5% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.65× | 1.4% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.58× | 1.1% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.35× | 1.2% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.33× | 1.7% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.34× | 1.4% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.36× | 1.1% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.58× | 13.7% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.46× | 5.7% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.51× | 2.7% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.49× | 2.3% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.46× | 0.8% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.40× | 2.2% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.42× | 1.4% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.43× | 1.5% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.83× | 26.6% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.42× | 4.8% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.42× | 5.9% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.40× | 8.5% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 18.99ms | 6.13ms | 0.3× | 2.8% | PASS |
| mem_reads | `oltp_range_select` | 8.82ms | 5.22ms | 0.6× | 2.3% | PASS |
| mem_reads | `oltp_sum_range` | 7.81ms | 2.18ms | 0.3× | 3.0% | PASS |
| mem_reads | `oltp_order_range` | 2.15ms | 1.07ms | 0.5× | 1.9% | PASS |
| mem_reads | `oltp_distinct_range` | 3.00ms | 1.65ms | 0.6× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 3.11ms | 1.32ms | 0.4× | 5.2% | PASS |
| mem_reads | `select_random_points` | 10.20ms | 4.86ms | 0.5× | 4.1% | PASS |
| mem_reads | `select_random_ranges` | 3.66ms | 924µs | 0.3× | 3.9% | PASS |
| mem_reads | `covering_index_scan` | 6.05ms | 972µs | 0.2× | 1.5% | PASS |
| mem_reads | `groupby_scan` | 25.78ms | 12.75ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 4.62ms | 2.44ms | 0.5× | 1.2% | PASS |
| mem_reads | `index_join_scan` | 2.61ms | 1.65ms | 0.6× | 2.1% | PASS |
| mem_reads | `types_table_scan` | 839.39ms | 119.31ms | 0.1× | 0.4% | PASS |
| mem_reads | `table_scan` | 944.80ms | 134.33ms | 0.1× | 0.4% | PASS |
| mem_reads | `oltp_read_only` | 80.78ms | 39.03ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 141.03ms | 49.21ms | 0.3× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 12.20ms | 6.21ms | 0.5× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 40.33ms | 30.10ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 28.44ms | 17.29ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 35.64ms | 22.88ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 17.75ms | 12.65ms | 0.7× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 19.58ms | 11.17ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_read_write` | 51.17ms | 33.49ms | 0.7× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 79.97ms | 20.56ms | 0.3× | 0.4% | PASS |
| file_reads | `oltp_range_select` | 15.22ms | 6.83ms | 0.4× | 2.0% | PASS |
| file_reads | `oltp_sum_range` | 14.15ms | 3.83ms | 0.3× | 2.2% | PASS |
| file_reads | `oltp_order_range` | 2.94ms | 1.30ms | 0.4× | 2.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.69ms | 1.87ms | 0.5× | 2.1% | PASS |
| file_reads | `oltp_index_scan` | 9.40ms | 3.08ms | 0.3× | 1.2% | PASS |
| file_reads | `select_random_points` | 16.60ms | 7.02ms | 0.4× | 2.0% | PASS |
| file_reads | `select_random_ranges` | 9.85ms | 2.53ms | 0.3× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 12.47ms | 2.65ms | 0.2× | 1.1% | PASS |
| file_reads | `groupby_scan` | 26.29ms | 13.03ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 8.07ms | 3.53ms | 0.4× | 1.4% | PASS |
| file_reads | `index_join_scan` | 3.38ms | 1.91ms | 0.6× | 1.1% | PASS |
| file_reads | `types_table_scan` | 840.12ms | 119.77ms | 0.1× | 0.4% | PASS |
| file_reads | `table_scan` | 948.90ms | 134.40ms | 0.1× | 0.5% | PASS |
| file_reads | `oltp_read_only` | 167.22ms | 59.73ms | 0.4× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 196.54ms | 103.28ms | 0.5× | 11.4% | PASS |
| file_writes | `oltp_insert` | 26.73ms | 18.52ms | 0.7× | 10.2% | PASS |
| file_writes | `oltp_update_index` | 152.19ms | 84.12ms | 0.6× | 16.3% | PASS |
| file_writes | `oltp_update_non_index` | 119.60ms | 60.56ms | 0.5× | 15.9% | PASS |
| file_writes | `oltp_delete_insert` | 128.33ms | 69.49ms | 0.5× | 7.8% | PASS |
| file_writes | `oltp_write_only` | 97.15ms | 51.87ms | 0.5× | 11.1% | PASS |
| file_writes | `types_delete_insert` | 77.02ms | 49.77ms | 0.6× | 22.7% | PASS |
| file_writes | `oltp_read_write` | 136.62ms | 78.43ms | 0.6× | 20.4% | PASS |
| ac_reads | `oltp_point_select` | 39.04ms | 20.61ms | 0.5× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 11.29ms | 6.81ms | 0.6× | 0.9% | PASS |
| ac_reads | `oltp_sum_range` | 10.15ms | 3.83ms | 0.4× | 1.2% | PASS |
| ac_reads | `oltp_order_range` | 2.55ms | 1.30ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_distinct_range` | 3.33ms | 1.86ms | 0.6× | 0.8% | PASS |
| ac_reads | `oltp_index_scan` | 5.57ms | 3.08ms | 0.6× | 0.8% | PASS |
| ac_reads | `select_random_points` | 13.01ms | 6.97ms | 0.5× | 1.5% | PASS |
| ac_reads | `select_random_ranges` | 5.96ms | 2.53ms | 0.4× | 0.8% | PASS |
| ac_reads | `covering_index_scan` | 8.50ms | 2.66ms | 0.3× | 0.7% | PASS |
| ac_reads | `groupby_scan` | 26.05ms | 13.05ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 6.16ms | 3.54ms | 0.6× | 1.0% | PASS |
| ac_reads | `index_join_scan` | 3.02ms | 1.91ms | 0.6× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 838.61ms | 119.82ms | 0.1× | 0.4% | PASS |
| ac_reads | `table_scan` | 947.27ms | 134.27ms | 0.1× | 0.4% | PASS |
| ac_reads | `oltp_read_only` | 109.58ms | 60.01ms | 0.5× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 25.32ms | 28.39ms | 1.1× | 46.7% | PASS |
| ac_writes | `oltp_insert_ac` | 25.55ms | 40.99ms | 1.6× | 41.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.66ms | 60.76ms | 2.3× | 28.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 27.08ms | 37.21ms | 1.4× | 41.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.45ms | 47.90ms | 2.1× | 24.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 21.02ms | 45.43ms | 2.2× | 16.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 19.82ms | 37.84ms | 1.9× | 19.6% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.64ms | 48.02ms | 1.6× | 18.6% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 36.92ms | 10.08ms | 0.3× | 2.4% | PASS |
| mem_reads | `oltp_range_select` | 17.40ms | 8.25ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_sum_range` | 15.90ms | 3.60ms | 0.2× | 2.5% | PASS |
| mem_reads | `oltp_order_range` | 3.31ms | 1.59ms | 0.5× | 3.4% | PASS |
| mem_reads | `oltp_distinct_range` | 4.34ms | 2.29ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.99ms | 1.95ms | 0.5× | 2.9% | PASS |
| mem_reads | `select_random_points` | 23.88ms | 10.51ms | 0.4× | 2.9% | PASS |
| mem_reads | `select_random_ranges` | 6.89ms | 1.67ms | 0.2× | 1.3% | PASS |
| mem_reads | `covering_index_scan` | 7.90ms | 1.55ms | 0.2× | 5.2% | PASS |
| mem_reads | `groupby_scan` | 34.89ms | 18.16ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 11.09ms | 3.93ms | 0.4× | 3.4% | PASS |
| mem_reads | `index_join_scan` | 3.85ms | 2.50ms | 0.6× | 2.2% | PASS |
| mem_reads | `types_table_scan` | 1.12s | 156.13ms | 0.1× | 2.1% | PASS |
| mem_reads | `table_scan` | 1.31s | 188.08ms | 0.1× | 2.7% | PASS |
| mem_reads | `oltp_read_only` | 143.79ms | 59.58ms | 0.4× | 2.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 236.00ms | 102.11ms | 0.4× | 1.1% | PASS |
| mem_writes | `oltp_insert` | 17.96ms | 13.79ms | 0.8× | 1.4% | PASS |
| mem_writes | `oltp_update_index` | 69.50ms | 53.43ms | 0.8× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 51.08ms | 30.57ms | 0.6× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 56.20ms | 37.84ms | 0.7× | 1.5% | PASS |
| mem_writes | `oltp_write_only` | 29.04ms | 23.32ms | 0.8× | 1.4% | PASS |
| mem_writes | `types_delete_insert` | 40.90ms | 21.21ms | 0.5× | 2.4% | PASS |
| mem_writes | `oltp_read_write` | 104.35ms | 59.24ms | 0.6× | 1.6% | PASS |
| file_reads | `oltp_point_select` | 102.87ms | 24.06ms | 0.2× | 1.6% | PASS |
| file_reads | `oltp_range_select` | 24.93ms | 9.93ms | 0.4× | 2.1% | PASS |
| file_reads | `oltp_sum_range` | 23.11ms | 5.04ms | 0.2× | 1.7% | PASS |
| file_reads | `oltp_order_range` | 4.18ms | 1.81ms | 0.4× | 4.0% | PASS |
| file_reads | `oltp_distinct_range` | 5.22ms | 2.52ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 10.74ms | 3.59ms | 0.3× | 1.7% | PASS |
| file_reads | `select_random_points` | 31.63ms | 12.11ms | 0.4× | 2.3% | PASS |
| file_reads | `select_random_ranges` | 13.83ms | 3.17ms | 0.2× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 14.91ms | 3.24ms | 0.2× | 1.4% | PASS |
| file_reads | `groupby_scan` | 35.76ms | 18.45ms | 0.5× | 1.0% | PASS |
| file_reads | `index_join` | 14.94ms | 5.04ms | 0.3× | 2.0% | PASS |
| file_reads | `index_join_scan` | 4.86ms | 2.74ms | 0.6× | 1.9% | PASS |
| file_reads | `types_table_scan` | 1.13s | 156.95ms | 0.1× | 1.5% | PASS |
| file_reads | `table_scan` | 1.31s | 189.09ms | 0.1× | 3.0% | PASS |
| file_reads | `oltp_read_only` | 239.90ms | 79.68ms | 0.3× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 263.79ms | 123.10ms | 0.5× | 0.9% | PASS |
| file_writes | `oltp_insert` | 25.95ms | 16.15ms | 0.6× | 3.0% | PASS |
| file_writes | `oltp_update_index` | 128.63ms | 64.28ms | 0.5× | 9.2% | PASS |
| file_writes | `oltp_update_non_index` | 102.65ms | 39.03ms | 0.4× | 13.3% | PASS |
| file_writes | `oltp_delete_insert` | 98.90ms | 48.16ms | 0.5× | 2.0% | PASS |
| file_writes | `oltp_write_only` | 80.62ms | 31.38ms | 0.4× | 11.7% | PASS |
| file_writes | `types_delete_insert` | 75.03ms | 29.45ms | 0.4× | 3.1% | PASS |
| file_writes | `oltp_read_write` | 159.94ms | 67.26ms | 0.4× | 8.4% | PASS |
| ac_reads | `oltp_point_select` | 59.37ms | 24.09ms | 0.4× | 1.7% | PASS |
| ac_reads | `oltp_range_select` | 20.59ms | 9.84ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_sum_range` | 18.79ms | 5.05ms | 0.3× | 2.3% | PASS |
| ac_reads | `oltp_order_range` | 3.91ms | 1.82ms | 0.5× | 3.4% | PASS |
| ac_reads | `oltp_distinct_range` | 4.87ms | 2.56ms | 0.5× | 2.1% | PASS |
| ac_reads | `oltp_index_scan` | 6.76ms | 3.63ms | 0.5× | 1.7% | PASS |
| ac_reads | `select_random_points` | 27.51ms | 12.24ms | 0.4× | 2.5% | PASS |
| ac_reads | `select_random_ranges` | 9.62ms | 3.19ms | 0.3× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 10.78ms | 3.23ms | 0.3× | 1.5% | PASS |
| ac_reads | `groupby_scan` | 35.66ms | 18.52ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 13.16ms | 5.11ms | 0.4× | 2.4% | PASS |
| ac_reads | `index_join_scan` | 4.42ms | 2.74ms | 0.6× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 1.14s | 160.39ms | 0.1× | 2.6% | PASS |
| ac_reads | `table_scan` | 1.30s | 184.85ms | 0.1× | 2.7% | PASS |
| ac_reads | `oltp_read_only` | 180.27ms | 80.44ms | 0.4× | 2.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.04ms | 26.82ms | 1.2× | 4.5% | PASS |
| ac_writes | `oltp_insert_ac` | 25.16ms | 33.77ms | 1.3× | 4.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 27.24ms | 44.02ms | 1.6× | 5.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.94ms | 31.45ms | 1.4× | 3.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.31ms | 39.34ms | 1.6× | 4.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 25.26ms | 38.41ms | 1.5× | 4.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 23.76ms | 33.96ms | 1.4× | 8.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 31.64ms | 42.51ms | 1.3× | 5.3% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 35.85ms | 10.23ms | 0.3× | 2.5% | PASS |
| mem_reads | `oltp_range_select` | 16.61ms | 8.31ms | 0.5× | 2.6% | PASS |
| mem_reads | `oltp_sum_range` | 14.82ms | 3.44ms | 0.2× | 2.4% | PASS |
| mem_reads | `oltp_order_range` | 3.20ms | 1.51ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 4.32ms | 2.27ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 4.03ms | 2.07ms | 0.5× | 1.5% | PASS |
| mem_reads | `select_random_points` | 21.53ms | 10.45ms | 0.5× | 2.7% | PASS |
| mem_reads | `select_random_ranges` | 6.70ms | 1.73ms | 0.3× | 1.7% | PASS |
| mem_reads | `covering_index_scan` | 7.97ms | 1.60ms | 0.2× | 4.5% | PASS |
| mem_reads | `groupby_scan` | 34.26ms | 18.02ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 10.12ms | 4.06ms | 0.4× | 2.2% | PASS |
| mem_reads | `index_join_scan` | 3.69ms | 2.69ms | 0.7× | 2.1% | PASS |
| mem_reads | `types_table_scan` | 1.06s | 150.34ms | 0.1× | 0.3% | PASS |
| mem_reads | `table_scan` | 1.18s | 173.62ms | 0.1× | 1.0% | PASS |
| mem_reads | `oltp_read_only` | 137.37ms | 58.75ms | 0.4× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 243.37ms | 102.89ms | 0.4× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 18.66ms | 13.81ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_update_index` | 64.44ms | 50.88ms | 0.8× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 48.73ms | 29.10ms | 0.6× | 2.6% | PASS |
| mem_writes | `oltp_delete_insert` | 53.25ms | 37.13ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 28.23ms | 22.67ms | 0.8× | 1.4% | PASS |
| mem_writes | `types_delete_insert` | 38.04ms | 20.76ms | 0.5× | 1.9% | PASS |
| mem_writes | `oltp_read_write` | 96.97ms | 58.44ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 101.65ms | 24.36ms | 0.2× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 22.75ms | 9.75ms | 0.4× | 2.0% | PASS |
| file_reads | `oltp_sum_range` | 22.12ms | 4.97ms | 0.2× | 2.1% | PASS |
| file_reads | `oltp_order_range` | 4.22ms | 1.71ms | 0.4× | 2.5% | PASS |
| file_reads | `oltp_distinct_range` | 5.28ms | 2.48ms | 0.5× | 1.9% | PASS |
| file_reads | `oltp_index_scan` | 10.87ms | 3.68ms | 0.3× | 1.3% | PASS |
| file_reads | `select_random_points` | 30.40ms | 12.15ms | 0.4× | 2.2% | PASS |
| file_reads | `select_random_ranges` | 13.77ms | 3.22ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 15.14ms | 3.36ms | 0.2× | 1.3% | PASS |
| file_reads | `groupby_scan` | 35.55ms | 18.29ms | 0.5× | 0.8% | PASS |
| file_reads | `index_join` | 14.82ms | 5.50ms | 0.4× | 1.4% | PASS |
| file_reads | `index_join_scan` | 4.81ms | 2.91ms | 0.6× | 2.2% | PASS |
| file_reads | `types_table_scan` | 1.09s | 153.32ms | 0.1× | 1.9% | PASS |
| file_reads | `table_scan` | 1.18s | 173.71ms | 0.1× | 1.2% | PASS |
| file_reads | `oltp_read_only` | 237.82ms | 79.30ms | 0.3× | 1.0% | PASS |
| file_writes | `oltp_bulk_insert` | 265.52ms | 121.50ms | 0.5× | 1.0% | PASS |
| file_writes | `oltp_insert` | 26.10ms | 15.80ms | 0.6× | 3.2% | PASS |
| file_writes | `oltp_update_index` | 99.60ms | 62.52ms | 0.6× | 1.9% | PASS |
| file_writes | `oltp_update_non_index` | 88.03ms | 37.34ms | 0.4× | 7.8% | PASS |
| file_writes | `oltp_delete_insert` | 91.68ms | 47.60ms | 0.5× | 2.0% | PASS |
| file_writes | `oltp_write_only` | 59.31ms | 31.21ms | 0.5× | 3.4% | PASS |
| file_writes | `types_delete_insert` | 64.94ms | 28.86ms | 0.4× | 2.5% | PASS |
| file_writes | `oltp_read_write` | 135.70ms | 66.24ms | 0.5× | 2.9% | PASS |
| ac_reads | `oltp_point_select` | 58.25ms | 24.43ms | 0.4× | 1.8% | PASS |
| ac_reads | `oltp_range_select` | 19.26ms | 9.82ms | 0.5× | 2.3% | PASS |
| ac_reads | `oltp_sum_range` | 17.94ms | 4.97ms | 0.3× | 2.1% | PASS |
| ac_reads | `oltp_order_range` | 3.82ms | 1.72ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 4.90ms | 2.48ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 6.70ms | 3.75ms | 0.6× | 1.4% | PASS |
| ac_reads | `select_random_points` | 26.02ms | 12.21ms | 0.5× | 2.8% | PASS |
| ac_reads | `select_random_ranges` | 9.28ms | 3.22ms | 0.3× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 10.66ms | 3.35ms | 0.3× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 34.87ms | 18.25ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 12.27ms | 5.42ms | 0.4× | 1.3% | PASS |
| ac_reads | `index_join_scan` | 4.27ms | 2.89ms | 0.7× | 2.1% | PASS |
| ac_reads | `types_table_scan` | 1.06s | 151.85ms | 0.1× | 0.5% | PASS |
| ac_reads | `table_scan` | 1.18s | 173.30ms | 0.1× | 0.8% | PASS |
| ac_reads | `oltp_read_only` | 173.46ms | 79.27ms | 0.5× | 1.3% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.21ms | 24.77ms | 1.2× | 6.3% | PASS |
| ac_writes | `oltp_insert_ac` | 24.08ms | 35.15ms | 1.5× | 5.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.70ms | 42.12ms | 1.6× | 7.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.89ms | 29.88ms | 1.4× | 5.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.30ms | 38.08ms | 1.5× | 8.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.38ms | 37.36ms | 1.5× | 5.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.28ms | 31.31ms | 1.4× | 4.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.76ms | 40.89ms | 1.3× | 7.7% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 35.15ms | 9.65ms | 0.3× | 1.8% | PASS |
| mem_reads | `oltp_range_select` | 20.77ms | 14.30ms | 0.7× | 1.1% | PASS |
| mem_reads | `oltp_sum_range` | 18.56ms | 3.02ms | 0.2× | 1.7% | PASS |
| mem_reads | `oltp_order_range` | 3.59ms | 2.07ms | 0.6× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 4.74ms | 2.86ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 4.61ms | 1.89ms | 0.4× | 3.4% | PASS |
| mem_reads | `select_random_points` | 28.61ms | 9.84ms | 0.3× | 1.9% | PASS |
| mem_reads | `select_random_ranges` | 7.89ms | 1.42ms | 0.2× | 1.7% | PASS |
| mem_reads | `covering_index_scan` | 7.93ms | 1.40ms | 0.2× | 2.5% | PASS |
| mem_reads | `groupby_scan` | 37.06ms | 24.01ms | 0.6× | 0.6% | PASS |
| mem_reads | `index_join` | 8.04ms | 3.95ms | 0.5× | 1.4% | PASS |
| mem_reads | `index_join_scan` | 4.14ms | 2.48ms | 0.6× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 1.10s | 149.84ms | 0.1× | 1.6% | PASS |
| mem_reads | `table_scan` | 1.25s | 171.84ms | 0.1× | 1.6% | PASS |
| mem_reads | `oltp_read_only` | 154.23ms | 76.71ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 250.84ms | 91.17ms | 0.4× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 19.09ms | 11.14ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 67.43ms | 45.06ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 52.24ms | 26.43ms | 0.5× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 50.42ms | 32.62ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 27.54ms | 19.57ms | 0.7× | 1.1% | PASS |
| mem_writes | `types_delete_insert` | 33.65ms | 19.79ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_read_write` | 103.70ms | 61.80ms | 0.6× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 99.67ms | 23.82ms | 0.2× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 27.24ms | 15.75ms | 0.6× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 25.38ms | 4.56ms | 0.2× | 1.1% | PASS |
| file_reads | `oltp_order_range` | 4.44ms | 2.29ms | 0.5× | 1.9% | PASS |
| file_reads | `oltp_distinct_range` | 5.63ms | 3.07ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 11.47ms | 3.52ms | 0.3× | 1.0% | PASS |
| file_reads | `select_random_points` | 37.30ms | 11.52ms | 0.3× | 1.6% | PASS |
| file_reads | `select_random_ranges` | 14.78ms | 2.90ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 14.79ms | 3.01ms | 0.2× | 1.4% | PASS |
| file_reads | `groupby_scan` | 37.74ms | 24.33ms | 0.6× | 0.9% | PASS |
| file_reads | `index_join` | 12.05ms | 5.02ms | 0.4× | 1.9% | PASS |
| file_reads | `index_join_scan` | 4.99ms | 2.70ms | 0.5× | 2.4% | PASS |
| file_reads | `types_table_scan` | 1.07s | 150.65ms | 0.1× | 1.0% | PASS |
| file_reads | `table_scan` | 1.24s | 171.48ms | 0.1× | 1.5% | PASS |
| file_reads | `oltp_read_only` | 254.06ms | 97.89ms | 0.4× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 267.50ms | 106.51ms | 0.4× | 1.2% | PASS |
| file_writes | `oltp_insert` | 26.80ms | 13.60ms | 0.5× | 3.8% | PASS |
| file_writes | `oltp_update_index` | 98.63ms | 54.28ms | 0.6× | 1.8% | PASS |
| file_writes | `oltp_update_non_index` | 78.39ms | 32.99ms | 0.4× | 3.4% | PASS |
| file_writes | `oltp_delete_insert` | 77.97ms | 40.60ms | 0.5× | 1.9% | PASS |
| file_writes | `oltp_write_only` | 52.22ms | 26.22ms | 0.5× | 3.2% | PASS |
| file_writes | `types_delete_insert` | 51.61ms | 26.92ms | 0.5× | 2.4% | PASS |
| file_writes | `oltp_read_write` | 133.35ms | 68.60ms | 0.5× | 2.3% | PASS |
| ac_reads | `oltp_point_select` | 56.69ms | 23.92ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 23.26ms | 15.86ms | 0.7× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 21.00ms | 4.58ms | 0.2× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 4.02ms | 2.29ms | 0.6× | 2.1% | PASS |
| ac_reads | `oltp_distinct_range` | 5.16ms | 3.13ms | 0.6× | 2.3% | PASS |
| ac_reads | `oltp_index_scan` | 7.14ms | 3.53ms | 0.5× | 1.7% | PASS |
| ac_reads | `select_random_points` | 31.86ms | 11.56ms | 0.4× | 1.9% | PASS |
| ac_reads | `select_random_ranges` | 10.32ms | 2.92ms | 0.3× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 10.63ms | 3.02ms | 0.3× | 1.5% | PASS |
| ac_reads | `groupby_scan` | 37.29ms | 24.32ms | 0.7× | 0.6% | PASS |
| ac_reads | `index_join` | 9.77ms | 5.00ms | 0.5× | 1.2% | PASS |
| ac_reads | `index_join_scan` | 4.51ms | 2.70ms | 0.6× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 1.06s | 150.62ms | 0.1× | 0.9% | PASS |
| ac_reads | `table_scan` | 1.23s | 171.79ms | 0.1× | 1.8% | PASS |
| ac_reads | `oltp_read_only` | 189.76ms | 98.16ms | 0.5× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.97ms | 28.59ms | 1.2× | 9.9% | PASS |
| ac_writes | `oltp_insert_ac` | 26.34ms | 38.17ms | 1.4× | 7.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 27.58ms | 41.62ms | 1.5× | 5.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 23.98ms | 31.41ms | 1.3× | 9.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.36ms | 39.29ms | 1.6× | 7.1% | PASS |
| ac_writes | `oltp_write_only_ac` | 26.92ms | 39.27ms | 1.5× | 8.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.45ms | 33.92ms | 1.5× | 11.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 35.22ms | 44.52ms | 1.3× | 8.3% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 53s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,836 | 1,865 | 1.02× | 2,966 | 2,691 | 0.91× |
| `orm` | 77 | 70 | 0.91× | 236 | 117 | 0.50× |
| `cte` | 80 | 69 | 0.86× | 69 | 68 | 0.99× |
| `json` | 366 | 300 | 0.82× | 1,416 | 1,095 | 0.77× |
| `fp` | 34 | 34 | 1.00× | 33 | 43 | 1.30× |
| `parsenumber` | 14 | 2 | 0.14× | 14 | 2 | 0.14× |
| `orindex` | 320 | 308 | 0.96× | 321 | 314 | 0.98× |
| `star` | 21 | 22 | 1.05× | 24 | 35 | 1.46× |
| `app` | 52 | 31 | 0.60× | 160 | 174 | 1.09× |
| **TOTAL** | **2,800** | **2,701** | **0.96×** | **5,239** | **4,539** | **0.87×** |

## Version-control latency

Wall time: 5m 22s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 18.63ms | 22.00ms | 84.7% | 1.5% | PASS |
| `status_dirty_many_tables` | 20.06ms | 24.00ms | 83.6% | 0.9% | PASS |
| `diff_regular_working_one_table` | 19.05ms | 23.00ms | 82.8% | 0.9% | PASS |
| `diff_regular_working_many_tables` | 19.57ms | 23.00ms | 85.1% | 0.7% | PASS |
| `diff_stat_working_many_tables` | 19.60ms | 23.00ms | 85.2% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 20.09ms | 24.00ms | 83.7% | 0.6% | PASS |
| `branch_list_many_branches` | 17.52ms | 21.00ms | 83.4% | 1.5% | PASS |
| `branch_create_delete` | 22.23ms | 28.00ms | 79.4% | 1.1% | PASS |
| `at_literal_deep_history` | 17.38ms | 21.00ms | 82.8% | 1.3% | PASS |
| `diff_literal_deep_history` | 17.22ms | 21.00ms | 82.0% | 0.8% | PASS |
| `history_literal_deep_history` | 18.05ms | 22.00ms | 82.1% | 0.6% | PASS |
| `checkout_branch_clean` | 18.73ms | 22.00ms | 85.1% | 1.1% | PASS |
| `merge_data_no_conflicts` | 20.25ms | 25.00ms | 81.0% | 0.8% | PASS |
| `merge_data_secondary_index` | 272.06ms | 300.00ms | 90.7% | 1.7% | PASS |
| `merge_schema_no_conflicts` | 17.62ms | 21.00ms | 83.9% | 1.2% | PASS |
| `merge_data_conflicts` | 22.11ms | 26.00ms | 85.0% | 1.0% | PASS |
| `merge_data_conflicts_with_resolve` | 23.62ms | 29.00ms | 81.5% | 1.1% | PASS |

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

candidate: f240e16.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 413.100 | 411.882–524.413 | 31.676 | 242.07 | 107967242 |
| push_initial | candidate | 645.278 | 568.418–684.125 | 193.605 | 154.97 | 107956976 |
| clone_initial | candidate | 642.703 | 613.811–688.304 | 193.996 | 155.59 | 108474990 |
| push_noop | candidate | 0.535 | 0.498–0.629 | 0.248 | — | 0 |
| fetch_noop | candidate | 0.094 | 0.088–0.099 | 0.095 | — | 0 |
| push_incremental | candidate | 62.253 | 61.184–74.683 | 34.146 | 16.06 | 7909775 |
| fetch_incremental | candidate | 69.891 | 68.873–224.649 | 40.532 | 14.31 | 7910084 |
| pull_fast_forward | candidate | 72.518 | 70.230–138.839 | 41.774 | 13.79 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.74 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.78 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.27 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.27 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.27 | 9.905 | 7.910 | 678 | 124 |
| fetch_incremental | candidate | 47.27 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.27 | 18.657 | 8.956 | 824 | 140 |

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

candidate: f240e16.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 3325.655 | 3173.764–4102.295 | 491.581 | 300.69 | 1079662637 |
| push_initial | candidate | 3882.426 | 3880.081–3934.188 | 1202.851 | 257.57 | 1079566479 |
| clone_initial | candidate | 3992.159 | 3373.268–4080.573 | 1289.645 | 250.49 | 1102407281 |
| push_noop | candidate | 0.871 | 0.865–0.875 | 0.180 | — | 0 |
| fetch_noop | candidate | 0.055 | 0.054–0.064 | 0.055 | — | 0 |
| push_incremental | candidate | 123.420 | 120.900–124.801 | 120.133 | 8.10 | 15821583 |
| fetch_incremental | candidate | 238.561 | 234.975–239.813 | 235.208 | 4.19 | 15822093 |
| pull_fast_forward | candidate | 241.199 | 238.898–241.674 | 237.715 | 4.15 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 141.06 | 1102.629 | 1079.567 | 23174 | 16530 |
| clone_initial | candidate | 145.67 | 1102.661 | 1103.453 | 23231 | 16950 |
| push_noop | candidate | 49.92 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.92 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.70 | 31.235 | 15.822 | 4184 | 245 |
| fetch_incremental | candidate | 49.92 | 42.443 | 15.822 | 6076 | 245 |
| pull_fast_forward | candidate | 49.92 | 42.446 | 16.868 | 6092 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
