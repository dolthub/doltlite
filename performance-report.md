# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-22 11:02 UTC
>
> Commit: [`a7b49686752777009614dc90c2c4d59af1826a1d`](https://github.com/dolthub/doltlite/commit/a7b49686752777009614dc90c2c4d59af1826a1d)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/51023052333)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.41× | 1.9% | **PASS** |
| Writes | 0.63× | 1.6% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.36× | 1.3% | **PASS** |
| Writes | 0.57× | 3.7% | **PASS** |
| Autocommit writes | 1.49× | 5.9% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.41× | 0.41× | -0.5% (-0.00×) | **PASS** |
| In-memory Writes | 0.63× | 0.63× | +0.3% (+0.00×) | **PASS** |
| Worst workload (`oltp_index_scan`) | 0.50× | 0.53× | +5.4% (+0.03×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.45× | 2.2% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.37× | 2.6% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.39× | 2.2% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.42× | 0.9% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.65× | 2.1% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.63× | 1.8% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.66× | 1.6% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.60× | 1.0% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.37× | 2.1% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.34× | 1.4% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.34× | 2.0% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.39× | 0.9% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.58× | 5.0% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.60× | 6.7% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.53× | 1.9% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.59× | 2.1% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.50× | 2.3% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.43× | 1.2% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.42× | 1.6% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.43× | 1.0% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.40× | 4.2% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.70× | 11.1% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.39× | 6.6% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.46× | 2.9% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 16.22ms | 7.18ms | 0.4× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 6.10ms | 3.94ms | 0.6× | 4.1% | PASS |
| mem_reads | `oltp_sum_range` | 5.73ms | 2.02ms | 0.4× | 4.6% | PASS |
| mem_reads | `oltp_order_range` | 1.73ms | 920µs | 0.5× | 2.2% | PASS |
| mem_reads | `oltp_distinct_range` | 2.22ms | 1.26ms | 0.6× | 1.5% | PASS |
| mem_reads | `oltp_index_scan` | 2.58ms | 1.59ms | 0.6× | 1.7% | PASS |
| mem_reads | `select_random_points` | 10.32ms | 6.37ms | 0.6× | 1.7% | PASS |
| mem_reads | `select_random_ranges` | 2.93ms | 963µs | 0.3× | 6.2% | PASS |
| mem_reads | `covering_index_scan` | 4.09ms | 872µs | 0.2× | 4.9% | PASS |
| mem_reads | `groupby_scan` | 17.46ms | 8.45ms | 0.5× | 1.5% | PASS |
| mem_reads | `index_join` | 3.57ms | 2.03ms | 0.6× | 2.0% | PASS |
| mem_reads | `index_join_scan` | 2.27ms | 1.56ms | 0.7× | 7.1% | PASS |
| mem_reads | `types_table_scan` | 700.87ms | 92.89ms | 0.1× | 1.9% | PASS |
| mem_reads | `table_scan` | 854.93ms | 104.69ms | 0.1× | 2.5% | PASS |
| mem_reads | `oltp_read_only` | 66.33ms | 31.47ms | 0.5× | 2.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 107.45ms | 38.71ms | 0.4× | 1.2% | PASS |
| mem_writes | `oltp_insert` | 9.27ms | 5.29ms | 0.6× | 1.9% | PASS |
| mem_writes | `oltp_update_index` | 37.11ms | 29.70ms | 0.8× | 2.3% | PASS |
| mem_writes | `oltp_update_non_index` | 24.84ms | 16.90ms | 0.7× | 2.6% | PASS |
| mem_writes | `oltp_delete_insert` | 30.87ms | 21.22ms | 0.7× | 2.0% | PASS |
| mem_writes | `oltp_write_only` | 15.73ms | 12.61ms | 0.8× | 2.1% | PASS |
| mem_writes | `types_delete_insert` | 17.25ms | 10.15ms | 0.6× | 2.1% | PASS |
| mem_writes | `oltp_read_write` | 45.39ms | 31.02ms | 0.7× | 3.2% | PASS |
| file_reads | `oltp_point_select` | 65.35ms | 18.98ms | 0.3× | 2.0% | PASS |
| file_reads | `oltp_range_select` | 12.01ms | 5.42ms | 0.5× | 2.9% | PASS |
| file_reads | `oltp_sum_range` | 11.32ms | 3.50ms | 0.3× | 2.1% | PASS |
| file_reads | `oltp_order_range` | 2.31ms | 1.09ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 2.84ms | 1.43ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 7.95ms | 2.85ms | 0.4× | 2.5% | PASS |
| file_reads | `select_random_points` | 15.49ms | 7.39ms | 0.5× | 3.2% | PASS |
| file_reads | `select_random_ranges` | 8.16ms | 2.27ms | 0.3× | 0.8% | PASS |
| file_reads | `covering_index_scan` | 10.20ms | 2.51ms | 0.2× | 1.5% | PASS |
| file_reads | `groupby_scan` | 18.81ms | 8.97ms | 0.5× | 1.2% | PASS |
| file_reads | `index_join` | 6.99ms | 3.47ms | 0.5× | 3.3% | PASS |
| file_reads | `index_join_scan` | 3.09ms | 1.96ms | 0.6× | 3.6% | PASS |
| file_reads | `types_table_scan` | 752.31ms | 97.26ms | 0.1× | 2.5% | PASS |
| file_reads | `table_scan` | 895.41ms | 106.81ms | 0.1× | 3.1% | PASS |
| file_reads | `oltp_read_only` | 145.70ms | 51.30ms | 0.4× | 2.0% | PASS |
| file_writes | `oltp_bulk_insert` | 152.41ms | 88.99ms | 0.6× | 3.7% | PASS |
| file_writes | `oltp_insert` | 19.81ms | 13.80ms | 0.7× | 22.3% | PASS |
| file_writes | `oltp_update_index` | 123.69ms | 70.39ms | 0.6× | 2.6% | PASS |
| file_writes | `oltp_update_non_index` | 101.89ms | 58.43ms | 0.6× | 2.0% | PASS |
| file_writes | `oltp_delete_insert` | 107.72ms | 60.03ms | 0.6× | 4.8% | PASS |
| file_writes | `oltp_write_only` | 74.21ms | 40.43ms | 0.5× | 10.1% | PASS |
| file_writes | `types_delete_insert` | 60.88ms | 30.69ms | 0.5× | 7.8% | PASS |
| file_writes | `oltp_read_write` | 102.22ms | 60.05ms | 0.6× | 5.2% | PASS |
| ac_reads | `oltp_point_select` | 33.83ms | 19.40ms | 0.6× | 2.5% | PASS |
| ac_reads | `oltp_range_select` | 8.89ms | 5.57ms | 0.6× | 2.3% | PASS |
| ac_reads | `oltp_sum_range` | 8.46ms | 3.65ms | 0.4× | 1.7% | PASS |
| ac_reads | `oltp_order_range` | 2.08ms | 1.14ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 2.58ms | 1.47ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 4.59ms | 2.79ms | 0.6× | 2.8% | PASS |
| ac_reads | `select_random_points` | 11.87ms | 7.23ms | 0.6× | 3.0% | PASS |
| ac_reads | `select_random_ranges` | 4.86ms | 2.28ms | 0.5× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 6.56ms | 2.43ms | 0.4× | 3.1% | PASS |
| ac_reads | `groupby_scan` | 18.35ms | 8.96ms | 0.5× | 1.4% | PASS |
| ac_reads | `index_join` | 5.31ms | 3.36ms | 0.6× | 3.6% | PASS |
| ac_reads | `index_join_scan` | 2.78ms | 1.93ms | 0.7× | 2.9% | PASS |
| ac_reads | `types_table_scan` | 724.96ms | 96.03ms | 0.1× | 2.0% | PASS |
| ac_reads | `table_scan` | 873.43ms | 106.62ms | 0.1× | 2.7% | PASS |
| ac_reads | `oltp_read_only` | 91.72ms | 50.01ms | 0.5× | 1.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 20.27ms | 22.72ms | 1.1× | 3.8% | PASS |
| ac_writes | `oltp_insert_ac` | 22.61ms | 27.29ms | 1.2× | 6.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 22.96ms | 41.79ms | 1.8× | 4.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.40ms | 26.61ms | 1.3× | 5.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 21.78ms | 33.56ms | 1.5× | 4.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 21.88ms | 32.75ms | 1.5× | 3.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 19.98ms | 26.32ms | 1.3× | 4.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 24.88ms | 33.73ms | 1.4× | 2.6% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 32.07ms | 8.95ms | 0.3× | 4.0% | PASS |
| mem_reads | `oltp_range_select` | 15.62ms | 6.96ms | 0.4× | 2.5% | PASS |
| mem_reads | `oltp_sum_range` | 13.79ms | 3.59ms | 0.3× | 1.7% | PASS |
| mem_reads | `oltp_order_range` | 2.96ms | 1.30ms | 0.4× | 2.1% | PASS |
| mem_reads | `oltp_distinct_range` | 3.74ms | 1.83ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 3.32ms | 1.82ms | 0.5× | 3.8% | PASS |
| mem_reads | `select_random_points` | 20.35ms | 8.88ms | 0.4× | 5.6% | PASS |
| mem_reads | `select_random_ranges` | 5.76ms | 1.53ms | 0.3× | 2.1% | PASS |
| mem_reads | `covering_index_scan` | 6.43ms | 1.31ms | 0.2× | 5.3% | PASS |
| mem_reads | `groupby_scan` | 29.67ms | 13.29ms | 0.4× | 1.0% | PASS |
| mem_reads | `index_join` | 9.56ms | 3.30ms | 0.3× | 3.7% | PASS |
| mem_reads | `index_join_scan` | 3.36ms | 2.42ms | 0.7× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 972.58ms | 139.54ms | 0.1× | 3.6% | PASS |
| mem_reads | `table_scan` | 1.19s | 165.76ms | 0.1× | 6.8% | PASS |
| mem_reads | `oltp_read_only` | 119.61ms | 46.92ms | 0.4× | 2.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 188.98ms | 80.30ms | 0.4× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 14.55ms | 10.95ms | 0.8× | 1.4% | PASS |
| mem_writes | `oltp_update_index` | 57.91ms | 44.27ms | 0.8× | 2.1% | PASS |
| mem_writes | `oltp_update_non_index` | 44.98ms | 26.55ms | 0.6× | 2.8% | PASS |
| mem_writes | `oltp_delete_insert` | 48.96ms | 31.95ms | 0.7× | 1.5% | PASS |
| mem_writes | `oltp_write_only` | 25.53ms | 19.47ms | 0.8× | 1.6% | PASS |
| mem_writes | `types_delete_insert` | 35.45ms | 17.70ms | 0.5× | 2.8% | PASS |
| mem_writes | `oltp_read_write` | 85.89ms | 48.67ms | 0.6× | 3.3% | PASS |
| file_reads | `oltp_point_select` | 91.90ms | 22.95ms | 0.2× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 22.14ms | 8.58ms | 0.4× | 1.8% | PASS |
| file_reads | `oltp_sum_range` | 19.58ms | 5.06ms | 0.3× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 3.69ms | 1.49ms | 0.4× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 4.45ms | 2.04ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 9.82ms | 3.48ms | 0.4× | 1.4% | PASS |
| file_reads | `select_random_points` | 26.27ms | 10.56ms | 0.4× | 2.7% | PASS |
| file_reads | `select_random_ranges` | 12.26ms | 3.03ms | 0.2× | 0.8% | PASS |
| file_reads | `covering_index_scan` | 13.03ms | 3.13ms | 0.2× | 0.7% | PASS |
| file_reads | `groupby_scan` | 30.84ms | 13.71ms | 0.4× | 1.1% | PASS |
| file_reads | `index_join` | 13.38ms | 4.61ms | 0.3× | 1.7% | PASS |
| file_reads | `index_join_scan` | 4.01ms | 2.58ms | 0.6× | 1.8% | PASS |
| file_reads | `types_table_scan` | 992.88ms | 143.64ms | 0.1× | 2.1% | PASS |
| file_reads | `table_scan` | 1.16s | 177.80ms | 0.2× | 3.7% | PASS |
| file_reads | `oltp_read_only` | 207.00ms | 68.29ms | 0.3× | 1.0% | PASS |
| file_writes | `oltp_bulk_insert` | 269.07ms | 152.19ms | 0.6× | 3.7% | PASS |
| file_writes | `oltp_insert` | 28.51ms | 27.20ms | 1.0× | 10.3% | PASS |
| file_writes | `oltp_update_index` | 178.97ms | 118.03ms | 0.7× | 6.2% | PASS |
| file_writes | `oltp_update_non_index` | 156.08ms | 78.35ms | 0.5× | 7.1% | PASS |
| file_writes | `oltp_delete_insert` | 180.97ms | 94.40ms | 0.5× | 7.9% | PASS |
| file_writes | `oltp_write_only` | 118.68ms | 68.11ms | 0.6× | 2.9% | PASS |
| file_writes | `types_delete_insert` | 147.74ms | 58.74ms | 0.4× | 11.7% | PASS |
| file_writes | `oltp_read_write` | 187.65ms | 100.17ms | 0.5× | 4.8% | PASS |
| ac_reads | `oltp_point_select` | 50.21ms | 22.94ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_range_select` | 17.56ms | 8.54ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_sum_range` | 15.33ms | 5.02ms | 0.3× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 3.30ms | 1.49ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_distinct_range` | 4.06ms | 2.03ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 5.73ms | 3.48ms | 0.6× | 0.9% | PASS |
| ac_reads | `select_random_points` | 21.97ms | 10.53ms | 0.5× | 1.7% | PASS |
| ac_reads | `select_random_ranges` | 8.11ms | 3.03ms | 0.4× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 8.86ms | 3.13ms | 0.4× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 30.39ms | 13.66ms | 0.4× | 1.0% | PASS |
| ac_reads | `index_join` | 11.21ms | 4.61ms | 0.4× | 1.4% | PASS |
| ac_reads | `index_join_scan` | 3.61ms | 2.57ms | 0.7× | 1.1% | PASS |
| ac_reads | `types_table_scan` | 956.88ms | 141.86ms | 0.1× | 3.4% | PASS |
| ac_reads | `table_scan` | 1.05s | 156.90ms | 0.1× | 2.2% | PASS |
| ac_reads | `oltp_read_only` | 143.17ms | 68.20ms | 0.5× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 18.71ms | 20.68ms | 1.1× | 9.1% | PASS |
| ac_writes | `oltp_insert_ac` | 23.04ms | 29.76ms | 1.3× | 14.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 20.93ms | 53.57ms | 2.6× | 11.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 17.70ms | 26.46ms | 1.5× | 9.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 20.84ms | 42.66ms | 2.0× | 9.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.14ms | 40.95ms | 1.8× | 15.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 18.98ms | 28.59ms | 1.5× | 11.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 26.46ms | 41.56ms | 1.6× | 11.0% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 34.51ms | 10.30ms | 0.3× | 1.6% | PASS |
| mem_reads | `oltp_range_select` | 16.15ms | 8.09ms | 0.5× | 2.7% | PASS |
| mem_reads | `oltp_sum_range` | 14.60ms | 3.49ms | 0.2× | 2.7% | PASS |
| mem_reads | `oltp_order_range` | 3.20ms | 1.52ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 4.25ms | 2.24ms | 0.5× | 1.5% | PASS |
| mem_reads | `oltp_index_scan` | 3.95ms | 1.94ms | 0.5× | 2.8% | PASS |
| mem_reads | `select_random_points` | 21.18ms | 10.41ms | 0.5× | 3.1% | PASS |
| mem_reads | `select_random_ranges` | 6.58ms | 1.73ms | 0.3× | 2.2% | PASS |
| mem_reads | `covering_index_scan` | 7.88ms | 1.56ms | 0.2× | 2.7% | PASS |
| mem_reads | `groupby_scan` | 34.00ms | 17.01ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 10.04ms | 4.06ms | 0.4× | 2.9% | PASS |
| mem_reads | `index_join_scan` | 3.68ms | 2.69ms | 0.7× | 2.3% | PASS |
| mem_reads | `types_table_scan` | 1.06s | 154.29ms | 0.1× | 0.5% | PASS |
| mem_reads | `table_scan` | 1.18s | 175.98ms | 0.1× | 0.8% | PASS |
| mem_reads | `oltp_read_only` | 135.28ms | 57.84ms | 0.4× | 1.4% | PASS |
| mem_writes | `oltp_bulk_insert` | 238.79ms | 101.57ms | 0.4× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 18.35ms | 13.62ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 64.34ms | 50.62ms | 0.8× | 1.6% | PASS |
| mem_writes | `oltp_update_non_index` | 48.06ms | 28.95ms | 0.6× | 2.3% | PASS |
| mem_writes | `oltp_delete_insert` | 52.43ms | 36.92ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 27.83ms | 22.67ms | 0.8× | 1.6% | PASS |
| mem_writes | `types_delete_insert` | 37.53ms | 20.75ms | 0.6× | 1.8% | PASS |
| mem_writes | `oltp_read_write` | 96.12ms | 58.58ms | 0.6× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 99.82ms | 24.19ms | 0.2× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 23.13ms | 9.62ms | 0.4× | 2.6% | PASS |
| file_reads | `oltp_sum_range` | 21.71ms | 5.02ms | 0.2× | 2.1% | PASS |
| file_reads | `oltp_order_range` | 4.22ms | 1.78ms | 0.4× | 2.6% | PASS |
| file_reads | `oltp_distinct_range` | 5.26ms | 2.46ms | 0.5× | 2.5% | PASS |
| file_reads | `oltp_index_scan` | 10.59ms | 3.67ms | 0.3× | 1.2% | PASS |
| file_reads | `select_random_points` | 29.72ms | 12.12ms | 0.4× | 2.3% | PASS |
| file_reads | `select_random_ranges` | 13.34ms | 3.24ms | 0.2× | 2.1% | PASS |
| file_reads | `covering_index_scan` | 14.68ms | 3.35ms | 0.2× | 1.3% | PASS |
| file_reads | `groupby_scan` | 35.08ms | 17.35ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 14.13ms | 5.46ms | 0.4× | 2.0% | PASS |
| file_reads | `index_join_scan` | 4.66ms | 2.91ms | 0.6× | 2.1% | PASS |
| file_reads | `types_table_scan` | 1.06s | 155.82ms | 0.1× | 0.6% | PASS |
| file_reads | `table_scan` | 1.18s | 175.44ms | 0.1× | 0.5% | PASS |
| file_reads | `oltp_read_only` | 236.46ms | 78.41ms | 0.3× | 1.0% | PASS |
| file_writes | `oltp_bulk_insert` | 262.78ms | 120.83ms | 0.5× | 1.6% | PASS |
| file_writes | `oltp_insert` | 25.68ms | 15.98ms | 0.6× | 3.2% | PASS |
| file_writes | `oltp_update_index` | 98.76ms | 63.68ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_update_non_index` | 82.05ms | 37.79ms | 0.5× | 5.9% | PASS |
| file_writes | `oltp_delete_insert` | 87.62ms | 47.66ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_write_only` | 57.73ms | 31.07ms | 0.5× | 1.7% | PASS |
| file_writes | `types_delete_insert` | 63.71ms | 28.87ms | 0.5× | 1.7% | PASS |
| file_writes | `oltp_read_write` | 129.84ms | 66.33ms | 0.5× | 2.0% | PASS |
| ac_reads | `oltp_point_select` | 57.26ms | 24.34ms | 0.4× | 1.6% | PASS |
| ac_reads | `oltp_range_select` | 19.18ms | 9.73ms | 0.5× | 2.3% | PASS |
| ac_reads | `oltp_sum_range` | 17.72ms | 5.03ms | 0.3× | 1.6% | PASS |
| ac_reads | `oltp_order_range` | 3.86ms | 1.86ms | 0.5× | 3.1% | PASS |
| ac_reads | `oltp_distinct_range` | 4.88ms | 2.49ms | 0.5× | 2.6% | PASS |
| ac_reads | `oltp_index_scan` | 6.41ms | 3.66ms | 0.6× | 1.5% | PASS |
| ac_reads | `select_random_points` | 25.09ms | 12.14ms | 0.5× | 2.0% | PASS |
| ac_reads | `select_random_ranges` | 8.99ms | 3.24ms | 0.4× | 1.4% | PASS |
| ac_reads | `covering_index_scan` | 10.49ms | 3.38ms | 0.3× | 1.8% | PASS |
| ac_reads | `groupby_scan` | 34.68ms | 17.36ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 12.15ms | 5.49ms | 0.5× | 2.0% | PASS |
| ac_reads | `index_join_scan` | 4.27ms | 2.96ms | 0.7× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 1.06s | 155.99ms | 0.1× | 0.5% | PASS |
| ac_reads | `table_scan` | 1.18s | 176.02ms | 0.1× | 1.0% | PASS |
| ac_reads | `oltp_read_only` | 171.38ms | 78.71ms | 0.5× | 1.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.85ms | 27.96ms | 1.2× | 9.3% | PASS |
| ac_writes | `oltp_insert_ac` | 25.99ms | 36.63ms | 1.4× | 8.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 27.71ms | 43.56ms | 1.6× | 8.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 23.78ms | 31.60ms | 1.3× | 6.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.64ms | 37.87ms | 1.5× | 5.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 25.46ms | 37.42ms | 1.5× | 6.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.98ms | 32.39ms | 1.4× | 5.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 31.98ms | 42.39ms | 1.3× | 5.8% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 28.04ms | 8.60ms | 0.3× | 0.9% | PASS |
| mem_reads | `oltp_range_select` | 17.31ms | 11.54ms | 0.7× | 0.5% | PASS |
| mem_reads | `oltp_sum_range` | 16.32ms | 3.17ms | 0.2× | 0.8% | PASS |
| mem_reads | `oltp_order_range` | 3.31ms | 1.82ms | 0.6× | 0.8% | PASS |
| mem_reads | `oltp_distinct_range` | 4.19ms | 2.45ms | 0.6× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 4.00ms | 1.94ms | 0.5× | 1.3% | PASS |
| mem_reads | `select_random_points` | 25.71ms | 9.69ms | 0.4× | 0.9% | PASS |
| mem_reads | `select_random_ranges` | 6.40ms | 1.35ms | 0.2× | 1.0% | PASS |
| mem_reads | `covering_index_scan` | 6.51ms | 1.34ms | 0.2× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 34.36ms | 19.24ms | 0.6× | 0.8% | PASS |
| mem_reads | `index_join` | 7.07ms | 3.97ms | 0.6× | 1.3% | PASS |
| mem_reads | `index_join_scan` | 3.39ms | 2.43ms | 0.7× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 969.10ms | 162.07ms | 0.2× | 0.5% | PASS |
| mem_reads | `table_scan` | 1.13s | 181.42ms | 0.2× | 0.8% | PASS |
| mem_reads | `oltp_read_only` | 129.97ms | 66.88ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 198.06ms | 70.41ms | 0.4× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 15.99ms | 8.50ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 56.72ms | 38.67ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 41.62ms | 22.34ms | 0.5× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 41.81ms | 27.27ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 22.48ms | 15.92ms | 0.7× | 1.1% | PASS |
| mem_writes | `types_delete_insert` | 26.57ms | 18.30ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_read_write` | 84.95ms | 54.22ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_point_select` | 54.75ms | 14.25ms | 0.3× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 20.42ms | 12.40ms | 0.6× | 0.7% | PASS |
| file_reads | `oltp_sum_range` | 19.54ms | 3.88ms | 0.2× | 0.9% | PASS |
| file_reads | `oltp_order_range` | 3.71ms | 1.95ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_distinct_range` | 4.65ms | 2.58ms | 0.6× | 1.2% | PASS |
| file_reads | `oltp_index_scan` | 7.01ms | 2.67ms | 0.4× | 1.3% | PASS |
| file_reads | `select_random_points` | 29.43ms | 10.72ms | 0.4× | 0.8% | PASS |
| file_reads | `select_random_ranges` | 9.43ms | 2.00ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 9.52ms | 2.00ms | 0.2× | 1.0% | PASS |
| file_reads | `groupby_scan` | 34.69ms | 19.41ms | 0.6× | 0.5% | PASS |
| file_reads | `index_join` | 8.95ms | 4.57ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join_scan` | 3.84ms | 2.63ms | 0.7× | 1.1% | PASS |
| file_reads | `types_table_scan` | 984.70ms | 163.13ms | 0.2× | 0.9% | PASS |
| file_reads | `table_scan` | 1.24s | 183.51ms | 0.1× | 3.2% | PASS |
| file_reads | `oltp_read_only` | 172.55ms | 76.51ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 250.46ms | 130.60ms | 0.5× | 2.2% | PASS |
| file_writes | `oltp_insert` | 30.25ms | 18.10ms | 0.6× | 2.0% | PASS |
| file_writes | `oltp_update_index` | 161.92ms | 101.42ms | 0.6× | 4.9% | PASS |
| file_writes | `oltp_update_non_index` | 130.71ms | 69.02ms | 0.5× | 2.0% | PASS |
| file_writes | `oltp_delete_insert` | 130.86ms | 82.14ms | 0.6× | 3.6% | PASS |
| file_writes | `oltp_write_only` | 91.24ms | 59.44ms | 0.7× | 0.8% | PASS |
| file_writes | `types_delete_insert` | 90.10ms | 51.48ms | 0.6× | 0.6% | PASS |
| file_writes | `oltp_read_write` | 151.94ms | 99.09ms | 0.7× | 5.9% | PASS |
| ac_reads | `oltp_point_select` | 36.58ms | 14.22ms | 0.4× | 0.6% | PASS |
| ac_reads | `oltp_range_select` | 18.56ms | 12.41ms | 0.7× | 0.7% | PASS |
| ac_reads | `oltp_sum_range` | 17.75ms | 3.93ms | 0.2× | 1.3% | PASS |
| ac_reads | `oltp_order_range` | 3.53ms | 1.96ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_distinct_range` | 4.44ms | 2.59ms | 0.6× | 0.8% | PASS |
| ac_reads | `oltp_index_scan` | 5.31ms | 2.67ms | 0.5× | 1.0% | PASS |
| ac_reads | `select_random_points` | 27.81ms | 10.79ms | 0.4× | 0.7% | PASS |
| ac_reads | `select_random_ranges` | 7.60ms | 1.99ms | 0.3× | 0.9% | PASS |
| ac_reads | `covering_index_scan` | 7.67ms | 2.01ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 34.49ms | 19.41ms | 0.6× | 0.6% | PASS |
| ac_reads | `index_join` | 8.04ms | 4.59ms | 0.6× | 1.0% | PASS |
| ac_reads | `index_join_scan` | 3.70ms | 2.63ms | 0.7× | 1.1% | PASS |
| ac_reads | `types_table_scan` | 1.02s | 163.89ms | 0.2× | 1.7% | PASS |
| ac_reads | `table_scan` | 1.32s | 184.50ms | 0.1× | 2.0% | PASS |
| ac_reads | `oltp_read_only` | 147.83ms | 77.10ms | 0.5× | 0.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 28.72ms | 36.45ms | 1.3× | 2.9% | PASS |
| ac_writes | `oltp_insert_ac` | 30.87ms | 44.15ms | 1.4× | 2.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 31.59ms | 58.32ms | 1.8× | 2.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 29.09ms | 40.34ms | 1.4× | 4.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 30.51ms | 47.59ms | 1.6× | 2.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 30.72ms | 45.49ms | 1.5× | 2.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 28.73ms | 39.54ms | 1.4× | 9.0% | PASS |
| ac_writes | `oltp_read_write_ac` | 34.74ms | 48.25ms | 1.4× | 3.9% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 5s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,354 | 1,364 | 1.01× | 2,205 | 1,874 | 0.85× |
| `orm` | 54 | 47 | 0.87× | 206 | 89 | 0.43× |
| `cte` | 51 | 45 | 0.88× | 46 | 46 | 1.00× |
| `json` | 267 | 202 | 0.76× | 1,243 | 939 | 0.76× |
| `fp` | 25 | 25 | 1.00× | 25 | 29 | 1.16× |
| `parsenumber` | 10 | 1 | 0.10× | 11 | 1 | 0.09× |
| `orindex` | 191 | 185 | 0.97× | 198 | 190 | 0.96× |
| `star` | 15 | 16 | 1.07× | 18 | 24 | 1.33× |
| `app` | 33 | 19 | 0.58× | 97 | 109 | 1.12× |
| **TOTAL** | **2,000** | **1,904** | **0.95×** | **4,049** | **3,301** | **0.82×** |

## Version-control latency

Wall time: 5m 2s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 16.05ms | 22.00ms | 72.9% | 1.6% | PASS |
| `status_dirty_many_tables` | 17.34ms | 24.00ms | 72.2% | 1.5% | PASS |
| `diff_regular_working_one_table` | 16.85ms | 23.00ms | 73.3% | 2.0% | PASS |
| `diff_regular_working_many_tables` | 17.11ms | 23.00ms | 74.4% | 1.3% | PASS |
| `diff_stat_working_many_tables` | 17.32ms | 23.00ms | 75.3% | 1.5% | PASS |
| `diff_schema_working_many_tables` | 17.96ms | 24.00ms | 74.8% | 2.1% | PASS |
| `branch_list_many_branches` | 16.13ms | 21.00ms | 76.8% | 3.0% | PASS |
| `branch_create_delete` | 19.24ms | 28.00ms | 68.7% | 1.8% | PASS |
| `at_literal_deep_history` | 15.55ms | 21.00ms | 74.1% | 1.5% | PASS |
| `diff_literal_deep_history` | 15.47ms | 21.00ms | 73.7% | 1.2% | PASS |
| `history_literal_deep_history` | 16.47ms | 22.00ms | 74.8% | 2.3% | PASS |
| `checkout_branch_clean` | 17.10ms | 22.00ms | 77.7% | 2.0% | PASS |
| `merge_data_no_conflicts` | 18.92ms | 25.00ms | 75.7% | 1.5% | PASS |
| `merge_data_secondary_index` | 221.42ms | 300.00ms | 73.8% | 1.5% | PASS |
| `merge_schema_no_conflicts` | 15.86ms | 21.00ms | 75.5% | 1.4% | PASS |
| `merge_data_conflicts` | 19.96ms | 26.00ms | 76.8% | 1.1% | PASS |
| `merge_data_conflicts_with_resolve` | 21.61ms | 29.00ms | 74.5% | 0.9% | PASS |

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

candidate: a7b4968.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 405.292 | 397.929–532.068 | 31.097 | 246.74 | 107967242 |
| push_initial | candidate | 513.898 | 511.247–518.095 | 156.561 | 194.59 | 107956976 |
| clone_initial | candidate | 613.269 | 563.114–670.171 | 153.160 | 163.06 | 108474990 |
| push_noop | candidate | 0.533 | 0.502–0.961 | 0.250 | — | 0 |
| fetch_noop | candidate | 0.087 | 0.077–0.097 | 0.089 | — | 0 |
| push_incremental | candidate | 48.319 | 44.075–66.425 | 27.357 | 20.70 | 7909775 |
| fetch_incremental | candidate | 47.955 | 47.010–51.395 | 32.359 | 20.85 | 7910084 |
| pull_fast_forward | candidate | 51.856 | 50.253–53.425 | 33.378 | 19.28 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.76 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.68 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.14 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.14 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.14 | 9.907 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 47.14 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.14 | 18.657 | 8.956 | 824 | 140 |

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

candidate: a7b4968.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 6197.863 | 6060.640–6331.882 | 382.603 | 161.35 | 1079662637 |
| push_initial | candidate | 7415.535 | 7320.277–7429.889 | 1769.526 | 134.85 | 1079566479 |
| clone_initial | candidate | 6067.363 | 6030.990–6088.282 | 1836.624 | 164.82 | 1102407281 |
| push_noop | candidate | 1.042 | 0.885–1.071 | 0.361 | — | 0 |
| fetch_noop | candidate | 0.077 | 0.076–0.095 | 0.079 | — | 0 |
| push_incremental | candidate | 225.426 | 220.405–241.341 | 163.641 | 4.44 | 15821583 |
| fetch_incremental | candidate | 411.684 | 410.011–414.694 | 331.773 | 2.43 | 15822093 |
| pull_fast_forward | candidate | 411.096 | 396.662–415.543 | 336.054 | 2.43 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 139.64 | 1102.066 | 1079.567 | 23036 | 16530 |
| clone_initial | candidate | 144.05 | 1102.097 | 1103.453 | 23093 | 16950 |
| push_noop | candidate | 49.73 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.73 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.64 | 30.883 | 15.822 | 4098 | 245 |
| fetch_incremental | candidate | 49.73 | 42.091 | 15.822 | 5990 | 245 |
| pull_fast_forward | candidate | 49.73 | 42.094 | 16.868 | 6006 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
