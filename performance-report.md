# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-23 10:57 UTC
>
> Commit: [`e7508120100d2c7d00fd99a01f5f3093a3a2fc61`](https://github.com/dolthub/doltlite/commit/e7508120100d2c7d00fd99a01f5f3093a3a2fc61)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/51298747258)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.41× | 2.9% | **PASS** |
| Writes | 0.63× | 1.9% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.36× | 1.9% | **PASS** |
| Writes | 0.59× | 2.5% | **PASS** |
| Autocommit writes | 1.52× | 3.7% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.41× | 0.41× | +0.8% (+0.00×) | **PASS** |
| In-memory Writes | 0.63× | 0.63× | +0.1% (+0.00×) | **PASS** |
| Worst workload (`covering_index_scan`) | 0.22× | 0.24× | +9.3% (+0.02×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.42× | 2.4% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.43× | 3.1% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.39× | 2.3% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.42× | 3.0% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.61× | 1.6% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.66× | 1.6% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.65× | 1.8% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.60× | 2.3% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.39× | 2.1% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.35× | 1.4% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.33× | 1.4% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.38× | 2.8% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.58× | 2.2% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.66× | 4.0% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.52× | 2.3% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.61× | 5.7% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.45× | 2.6% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.46× | 2.4% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.41× | 1.6% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.47× | 2.5% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.53× | 2.9% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.50× | 3.2% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.41× | 5.2% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.65× | 3.7% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 15.84ms | 6.42ms | 0.4× | 2.5% | PASS |
| mem_reads | `oltp_range_select` | 8.15ms | 4.61ms | 0.6× | 1.5% | PASS |
| mem_reads | `oltp_sum_range` | 7.28ms | 2.26ms | 0.3× | 4.2% | PASS |
| mem_reads | `oltp_order_range` | 1.89ms | 897µs | 0.5× | 2.0% | PASS |
| mem_reads | `oltp_distinct_range` | 2.42ms | 1.34ms | 0.6× | 1.6% | PASS |
| mem_reads | `oltp_index_scan` | 2.62ms | 1.13ms | 0.4× | 5.2% | PASS |
| mem_reads | `select_random_points` | 9.91ms | 4.61ms | 0.5× | 6.9% | PASS |
| mem_reads | `select_random_ranges` | 3.03ms | 818µs | 0.3× | 5.5% | PASS |
| mem_reads | `covering_index_scan` | 4.86ms | 898µs | 0.2× | 3.0% | PASS |
| mem_reads | `groupby_scan` | 21.08ms | 10.17ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join` | 4.03ms | 2.25ms | 0.6× | 2.4% | PASS |
| mem_reads | `index_join_scan` | 2.17ms | 1.51ms | 0.7× | 4.4% | PASS |
| mem_reads | `types_table_scan` | 756.26ms | 127.39ms | 0.2× | 0.3% | PASS |
| mem_reads | `table_scan` | 855.78ms | 142.96ms | 0.2× | 0.3% | PASS |
| mem_reads | `oltp_read_only` | 67.32ms | 34.66ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 106.98ms | 39.51ms | 0.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 9.56ms | 4.96ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 32.89ms | 23.04ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 20.56ms | 12.61ms | 0.6× | 3.9% | PASS |
| mem_writes | `oltp_delete_insert` | 29.13ms | 17.54ms | 0.6× | 1.9% | PASS |
| mem_writes | `oltp_write_only` | 13.83ms | 9.87ms | 0.7× | 2.5% | PASS |
| mem_writes | `types_delete_insert` | 14.94ms | 9.82ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 41.82ms | 28.77ms | 0.7× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 34.85ms | 9.29ms | 0.3× | 2.7% | PASS |
| file_reads | `oltp_range_select` | 9.65ms | 4.82ms | 0.5× | 2.1% | PASS |
| file_reads | `oltp_sum_range` | 9.11ms | 2.71ms | 0.3× | 2.9% | PASS |
| file_reads | `oltp_order_range` | 2.13ms | 991µs | 0.5× | 2.6% | PASS |
| file_reads | `oltp_distinct_range` | 2.79ms | 1.44ms | 0.5× | 2.2% | PASS |
| file_reads | `oltp_index_scan` | 4.74ms | 1.69ms | 0.4× | 3.9% | PASS |
| file_reads | `select_random_points` | 12.05ms | 5.53ms | 0.5× | 5.4% | PASS |
| file_reads | `select_random_ranges` | 5.08ms | 1.27ms | 0.2× | 3.0% | PASS |
| file_reads | `covering_index_scan` | 7.00ms | 1.41ms | 0.2× | 1.9% | PASS |
| file_reads | `groupby_scan` | 21.42ms | 10.39ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 5.45ms | 2.93ms | 0.5× | 1.8% | PASS |
| file_reads | `index_join_scan` | 2.62ms | 1.84ms | 0.7× | 1.8% | PASS |
| file_reads | `types_table_scan` | 759.56ms | 128.79ms | 0.2× | 0.4% | PASS |
| file_reads | `table_scan` | 855.67ms | 143.76ms | 0.2× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 96.80ms | 40.92ms | 0.4× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 116.18ms | 49.80ms | 0.4× | 2.0% | PASS |
| file_writes | `oltp_insert` | 12.84ms | 6.49ms | 0.5× | 2.5% | PASS |
| file_writes | `oltp_update_index` | 46.06ms | 30.80ms | 0.7× | 3.8% | PASS |
| file_writes | `oltp_update_non_index` | 33.31ms | 19.62ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_delete_insert` | 41.11ms | 25.05ms | 0.6× | 2.0% | PASS |
| file_writes | `oltp_write_only` | 24.98ms | 15.19ms | 0.6× | 2.2% | PASS |
| file_writes | `types_delete_insert` | 24.37ms | 14.28ms | 0.6× | 2.8% | PASS |
| file_writes | `oltp_read_write` | 54.02ms | 34.86ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_point_select` | 22.10ms | 9.70ms | 0.4× | 2.6% | PASS |
| ac_reads | `oltp_range_select` | 7.99ms | 4.80ms | 0.6× | 4.1% | PASS |
| ac_reads | `oltp_sum_range` | 7.54ms | 2.56ms | 0.3× | 3.2% | PASS |
| ac_reads | `oltp_order_range` | 2.01ms | 989µs | 0.5× | 2.4% | PASS |
| ac_reads | `oltp_distinct_range` | 2.66ms | 1.45ms | 0.5× | 2.1% | PASS |
| ac_reads | `oltp_index_scan` | 3.46ms | 1.68ms | 0.5× | 3.8% | PASS |
| ac_reads | `select_random_points` | 10.87ms | 5.63ms | 0.5× | 4.9% | PASS |
| ac_reads | `select_random_ranges` | 3.82ms | 1.28ms | 0.3× | 2.9% | PASS |
| ac_reads | `covering_index_scan` | 5.68ms | 1.41ms | 0.2× | 3.6% | PASS |
| ac_reads | `groupby_scan` | 21.38ms | 10.48ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 4.80ms | 2.86ms | 0.6× | 3.4% | PASS |
| ac_reads | `index_join_scan` | 2.62ms | 1.92ms | 0.7× | 1.4% | PASS |
| ac_reads | `types_table_scan` | 762.24ms | 129.55ms | 0.2× | 0.5% | PASS |
| ac_reads | `table_scan` | 861.67ms | 144.73ms | 0.2× | 0.5% | PASS |
| ac_reads | `oltp_read_only` | 80.62ms | 41.63ms | 0.5× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.60ms | 10.70ms | 1.2× | 1.2% | PASS |
| ac_writes | `oltp_insert_ac` | 9.78ms | 14.61ms | 1.5× | 2.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.48ms | 18.61ms | 1.8× | 3.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.70ms | 12.51ms | 1.4× | 1.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.64ms | 16.69ms | 1.7× | 3.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 12.48ms | 20.18ms | 1.6× | 15.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.96ms | 15.93ms | 1.6× | 13.6% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.29ms | 18.17ms | 1.5× | 2.5% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 20.69ms | 7.30ms | 0.4× | 5.0% | PASS |
| mem_reads | `oltp_range_select` | 9.23ms | 5.01ms | 0.5× | 3.9% | PASS |
| mem_reads | `oltp_sum_range` | 9.01ms | 2.82ms | 0.3× | 5.6% | PASS |
| mem_reads | `oltp_order_range` | 2.02ms | 992µs | 0.5× | 3.3% | PASS |
| mem_reads | `oltp_distinct_range` | 2.68ms | 1.33ms | 0.5× | 3.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.42ms | 1.46ms | 0.6× | 3.1% | PASS |
| mem_reads | `select_random_points` | 13.43ms | 7.34ms | 0.5× | 5.4% | PASS |
| mem_reads | `select_random_ranges` | 4.12ms | 1.21ms | 0.3× | 3.9% | PASS |
| mem_reads | `covering_index_scan` | 4.03ms | 1.07ms | 0.3× | 2.8% | PASS |
| mem_reads | `groupby_scan` | 20.13ms | 9.43ms | 0.5× | 1.7% | PASS |
| mem_reads | `index_join` | 7.24ms | 2.60ms | 0.4× | 3.0% | PASS |
| mem_reads | `index_join_scan` | 2.09ms | 2.13ms | 1.0× | 3.1% | PASS |
| mem_reads | `types_table_scan` | 651.38ms | 95.05ms | 0.1× | 0.9% | PASS |
| mem_reads | `table_scan` | 754.28ms | 108.20ms | 0.1× | 1.0% | PASS |
| mem_reads | `oltp_read_only` | 77.25ms | 34.03ms | 0.4× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 137.81ms | 57.65ms | 0.4× | 1.6% | PASS |
| mem_writes | `oltp_insert` | 10.15ms | 7.50ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_update_index` | 39.86ms | 32.34ms | 0.8× | 2.1% | PASS |
| mem_writes | `oltp_update_non_index` | 30.20ms | 19.27ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 32.67ms | 23.18ms | 0.7× | 1.6% | PASS |
| mem_writes | `oltp_write_only` | 17.47ms | 14.25ms | 0.8× | 1.9% | PASS |
| mem_writes | `types_delete_insert` | 24.93ms | 13.14ms | 0.5× | 3.0% | PASS |
| mem_writes | `oltp_read_write` | 55.70ms | 36.84ms | 0.7× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 74.75ms | 20.09ms | 0.3× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 15.87ms | 6.67ms | 0.4× | 1.2% | PASS |
| file_reads | `oltp_sum_range` | 15.64ms | 4.27ms | 0.3× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 2.98ms | 1.21ms | 0.4× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.45ms | 1.55ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_index_scan` | 8.11ms | 2.98ms | 0.4× | 1.4% | PASS |
| file_reads | `select_random_points` | 21.00ms | 9.25ms | 0.4× | 1.5% | PASS |
| file_reads | `select_random_ranges` | 9.83ms | 2.58ms | 0.3× | 2.3% | PASS |
| file_reads | `covering_index_scan` | 9.50ms | 2.56ms | 0.3× | 3.2% | PASS |
| file_reads | `groupby_scan` | 21.18ms | 9.50ms | 0.4× | 1.9% | PASS |
| file_reads | `index_join` | 11.17ms | 4.07ms | 0.4× | 1.4% | PASS |
| file_reads | `index_join_scan` | 3.27ms | 2.36ms | 0.7× | 1.2% | PASS |
| file_reads | `types_table_scan` | 687.98ms | 99.62ms | 0.1× | 1.7% | PASS |
| file_reads | `table_scan` | 813.59ms | 118.55ms | 0.1× | 2.0% | PASS |
| file_reads | `oltp_read_only` | 154.21ms | 50.10ms | 0.3× | 2.3% | PASS |
| file_writes | `oltp_bulk_insert` | 210.47ms | 128.82ms | 0.6× | 1.5% | PASS |
| file_writes | `oltp_insert` | 19.88ms | 27.59ms | 1.4× | 1.0% | PASS |
| file_writes | `oltp_update_index` | 157.88ms | 108.62ms | 0.7× | 4.1% | PASS |
| file_writes | `oltp_update_non_index` | 131.99ms | 68.92ms | 0.5× | 6.6% | PASS |
| file_writes | `oltp_delete_insert` | 163.76ms | 88.63ms | 0.5× | 3.8% | PASS |
| file_writes | `oltp_write_only` | 111.36ms | 67.76ms | 0.6× | 0.9% | PASS |
| file_writes | `types_delete_insert` | 130.39ms | 47.21ms | 0.4× | 9.9% | PASS |
| file_writes | `oltp_read_write` | 146.05ms | 87.68ms | 0.6× | 5.6% | PASS |
| ac_reads | `oltp_point_select` | 37.37ms | 18.76ms | 0.5× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 11.44ms | 6.27ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 11.16ms | 4.00ms | 0.4× | 1.8% | PASS |
| ac_reads | `oltp_order_range` | 2.44ms | 1.17ms | 0.5× | 2.0% | PASS |
| ac_reads | `oltp_distinct_range` | 2.90ms | 1.49ms | 0.5× | 1.9% | PASS |
| ac_reads | `oltp_index_scan` | 4.50ms | 2.96ms | 0.7× | 2.7% | PASS |
| ac_reads | `select_random_points` | 17.00ms | 9.05ms | 0.5× | 3.1% | PASS |
| ac_reads | `select_random_ranges` | 6.66ms | 2.63ms | 0.4× | 1.6% | PASS |
| ac_reads | `covering_index_scan` | 6.14ms | 2.68ms | 0.4× | 2.9% | PASS |
| ac_reads | `groupby_scan` | 21.45ms | 9.79ms | 0.5× | 1.8% | PASS |
| ac_reads | `index_join` | 9.62ms | 4.03ms | 0.4× | 3.9% | PASS |
| ac_reads | `index_join_scan` | 3.13ms | 2.42ms | 0.8× | 2.7% | PASS |
| ac_reads | `types_table_scan` | 699.82ms | 101.68ms | 0.1× | 2.4% | PASS |
| ac_reads | `table_scan` | 796.93ms | 115.35ms | 0.1× | 3.1% | PASS |
| ac_reads | `oltp_read_only` | 104.41ms | 50.26ms | 0.5× | 3.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.45ms | 22.74ms | 1.1× | 3.1% | PASS |
| ac_writes | `oltp_insert_ac` | 22.88ms | 26.94ms | 1.2× | 2.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 23.35ms | 50.54ms | 2.2× | 3.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 19.99ms | 25.41ms | 1.3× | 2.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.59ms | 40.72ms | 1.8× | 3.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 22.41ms | 38.87ms | 1.7× | 4.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 20.87ms | 26.26ms | 1.3× | 3.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 26.25ms | 39.67ms | 1.5× | 3.7% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 34.92ms | 10.38ms | 0.3× | 1.7% | PASS |
| mem_reads | `oltp_range_select` | 16.17ms | 8.03ms | 0.5× | 2.9% | PASS |
| mem_reads | `oltp_sum_range` | 14.87ms | 3.49ms | 0.2× | 2.3% | PASS |
| mem_reads | `oltp_order_range` | 3.21ms | 1.52ms | 0.5× | 1.5% | PASS |
| mem_reads | `oltp_distinct_range` | 4.29ms | 2.26ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 4.00ms | 1.99ms | 0.5× | 4.2% | PASS |
| mem_reads | `select_random_points` | 21.34ms | 10.47ms | 0.5× | 3.0% | PASS |
| mem_reads | `select_random_ranges` | 6.62ms | 1.77ms | 0.3× | 1.9% | PASS |
| mem_reads | `covering_index_scan` | 7.98ms | 1.71ms | 0.2× | 2.9% | PASS |
| mem_reads | `groupby_scan` | 34.28ms | 17.03ms | 0.5× | 0.6% | PASS |
| mem_reads | `index_join` | 10.42ms | 4.33ms | 0.4× | 2.4% | PASS |
| mem_reads | `index_join_scan` | 3.75ms | 2.69ms | 0.7× | 3.4% | PASS |
| mem_reads | `types_table_scan` | 1.11s | 156.55ms | 0.1× | 2.0% | PASS |
| mem_reads | `table_scan` | 1.30s | 192.98ms | 0.1× | 2.9% | PASS |
| mem_reads | `oltp_read_only` | 148.39ms | 61.32ms | 0.4× | 1.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 244.50ms | 105.33ms | 0.4× | 1.6% | PASS |
| mem_writes | `oltp_insert` | 18.69ms | 14.13ms | 0.8× | 1.5% | PASS |
| mem_writes | `oltp_update_index` | 66.33ms | 52.05ms | 0.8× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 49.25ms | 29.71ms | 0.6× | 2.4% | PASS |
| mem_writes | `oltp_delete_insert` | 54.36ms | 37.90ms | 0.7× | 2.0% | PASS |
| mem_writes | `oltp_write_only` | 28.51ms | 23.18ms | 0.8× | 1.8% | PASS |
| mem_writes | `types_delete_insert` | 39.45ms | 21.44ms | 0.5× | 2.7% | PASS |
| mem_writes | `oltp_read_write` | 105.02ms | 60.29ms | 0.6× | 1.8% | PASS |
| file_reads | `oltp_point_select` | 103.32ms | 25.08ms | 0.2× | 1.1% | PASS |
| file_reads | `oltp_range_select` | 24.02ms | 9.59ms | 0.4× | 1.6% | PASS |
| file_reads | `oltp_sum_range` | 22.59ms | 5.00ms | 0.2× | 1.5% | PASS |
| file_reads | `oltp_order_range` | 4.20ms | 1.71ms | 0.4× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 5.28ms | 2.46ms | 0.5× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 10.99ms | 3.71ms | 0.3× | 1.3% | PASS |
| file_reads | `select_random_points` | 31.20ms | 12.33ms | 0.4× | 2.2% | PASS |
| file_reads | `select_random_ranges` | 13.74ms | 3.26ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 15.19ms | 3.42ms | 0.2× | 1.1% | PASS |
| file_reads | `groupby_scan` | 35.75ms | 17.34ms | 0.5× | 0.6% | PASS |
| file_reads | `index_join` | 15.23ms | 5.47ms | 0.4× | 1.8% | PASS |
| file_reads | `index_join_scan` | 4.83ms | 2.92ms | 0.6× | 2.2% | PASS |
| file_reads | `types_table_scan` | 1.11s | 158.07ms | 0.1× | 1.9% | PASS |
| file_reads | `table_scan` | 1.25s | 181.33ms | 0.1× | 2.0% | PASS |
| file_reads | `oltp_read_only` | 236.57ms | 79.57ms | 0.3× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 266.78ms | 121.79ms | 0.5× | 1.5% | PASS |
| file_writes | `oltp_insert` | 26.20ms | 15.99ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_update_index` | 104.76ms | 63.78ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_update_non_index` | 85.55ms | 38.58ms | 0.5× | 3.7% | PASS |
| file_writes | `oltp_delete_insert` | 88.75ms | 47.07ms | 0.5× | 1.7% | PASS |
| file_writes | `oltp_write_only` | 56.34ms | 29.97ms | 0.5× | 2.6% | PASS |
| file_writes | `types_delete_insert` | 64.92ms | 29.16ms | 0.4× | 2.4% | PASS |
| file_writes | `oltp_read_write` | 129.74ms | 65.81ms | 0.5× | 2.0% | PASS |
| ac_reads | `oltp_point_select` | 58.08ms | 24.97ms | 0.4× | 2.1% | PASS |
| ac_reads | `oltp_range_select` | 19.51ms | 9.57ms | 0.5× | 2.1% | PASS |
| ac_reads | `oltp_sum_range` | 17.89ms | 4.97ms | 0.3× | 1.6% | PASS |
| ac_reads | `oltp_order_range` | 3.77ms | 1.71ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 4.77ms | 2.45ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 6.49ms | 3.69ms | 0.6× | 1.6% | PASS |
| ac_reads | `select_random_points` | 25.98ms | 12.24ms | 0.5× | 1.7% | PASS |
| ac_reads | `select_random_ranges` | 9.21ms | 3.27ms | 0.4× | 1.1% | PASS |
| ac_reads | `covering_index_scan` | 10.77ms | 3.42ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 35.01ms | 17.28ms | 0.5× | 0.6% | PASS |
| ac_reads | `index_join` | 12.50ms | 5.41ms | 0.4× | 2.4% | PASS |
| ac_reads | `index_join_scan` | 4.29ms | 2.86ms | 0.7× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 1.14s | 158.50ms | 0.1× | 2.2% | PASS |
| ac_reads | `table_scan` | 1.25s | 182.48ms | 0.1× | 2.0% | PASS |
| ac_reads | `oltp_read_only` | 170.31ms | 78.95ms | 0.5× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.55ms | 24.67ms | 1.1× | 5.7% | PASS |
| ac_writes | `oltp_insert_ac` | 24.48ms | 35.24ms | 1.4× | 4.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.31ms | 41.36ms | 1.6× | 5.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.68ms | 29.42ms | 1.4× | 6.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.71ms | 37.65ms | 1.5× | 4.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.73ms | 37.41ms | 1.5× | 4.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 23.51ms | 32.97ms | 1.4× | 5.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 31.81ms | 41.50ms | 1.3× | 5.9% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 22.28ms | 7.79ms | 0.3× | 3.4% | PASS |
| mem_reads | `oltp_range_select` | 11.71ms | 7.15ms | 0.6× | 2.9% | PASS |
| mem_reads | `oltp_sum_range` | 11.12ms | 2.66ms | 0.2× | 3.6% | PASS |
| mem_reads | `oltp_order_range` | 2.29ms | 1.19ms | 0.5× | 2.1% | PASS |
| mem_reads | `oltp_distinct_range` | 2.80ms | 1.53ms | 0.5× | 1.5% | PASS |
| mem_reads | `oltp_index_scan` | 3.08ms | 1.59ms | 0.5× | 3.0% | PASS |
| mem_reads | `select_random_points` | 18.73ms | 7.70ms | 0.4× | 3.3% | PASS |
| mem_reads | `select_random_ranges` | 4.97ms | 1.20ms | 0.2× | 2.8% | PASS |
| mem_reads | `covering_index_scan` | 4.31ms | 1.24ms | 0.3× | 4.9% | PASS |
| mem_reads | `groupby_scan` | 22.52ms | 12.01ms | 0.5× | 2.5% | PASS |
| mem_reads | `index_join` | 5.20ms | 3.05ms | 0.6× | 4.3% | PASS |
| mem_reads | `index_join_scan` | 3.23ms | 2.22ms | 0.7× | 5.2% | PASS |
| mem_reads | `types_table_scan` | 804.57ms | 106.10ms | 0.1× | 2.2% | PASS |
| mem_reads | `table_scan` | 1.03s | 125.84ms | 0.1× | 9.3% | PASS |
| mem_reads | `oltp_read_only` | 94.82ms | 43.33ms | 0.5× | 2.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 147.98ms | 54.51ms | 0.4× | 1.3% | PASS |
| mem_writes | `oltp_insert` | 11.82ms | 7.01ms | 0.6× | 2.3% | PASS |
| mem_writes | `oltp_update_index` | 44.65ms | 30.50ms | 0.7× | 2.1% | PASS |
| mem_writes | `oltp_update_non_index` | 35.52ms | 18.70ms | 0.5× | 4.2% | PASS |
| mem_writes | `oltp_delete_insert` | 32.54ms | 22.18ms | 0.7× | 2.4% | PASS |
| mem_writes | `oltp_write_only` | 18.42ms | 13.23ms | 0.7× | 2.5% | PASS |
| mem_writes | `types_delete_insert` | 22.30ms | 13.42ms | 0.6× | 2.2% | PASS |
| mem_writes | `oltp_read_write` | 61.63ms | 38.84ms | 0.6× | 2.8% | PASS |
| file_reads | `oltp_point_select` | 72.70ms | 19.99ms | 0.3× | 2.0% | PASS |
| file_reads | `oltp_range_select` | 16.25ms | 8.33ms | 0.5× | 2.5% | PASS |
| file_reads | `oltp_sum_range` | 16.03ms | 4.13ms | 0.3× | 2.8% | PASS |
| file_reads | `oltp_order_range` | 2.96ms | 1.42ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.59ms | 1.80ms | 0.5× | 2.8% | PASS |
| file_reads | `oltp_index_scan` | 8.70ms | 3.17ms | 0.4× | 2.6% | PASS |
| file_reads | `select_random_points` | 24.70ms | 9.84ms | 0.4× | 3.5% | PASS |
| file_reads | `select_random_ranges` | 10.15ms | 2.52ms | 0.2× | 2.0% | PASS |
| file_reads | `covering_index_scan` | 9.83ms | 2.62ms | 0.3× | 3.8% | PASS |
| file_reads | `groupby_scan` | 22.32ms | 11.95ms | 0.5× | 1.3% | PASS |
| file_reads | `index_join` | 8.74ms | 4.41ms | 0.5× | 5.2% | PASS |
| file_reads | `index_join_scan` | 3.89ms | 2.61ms | 0.7× | 4.2% | PASS |
| file_reads | `types_table_scan` | 748.96ms | 103.04ms | 0.1× | 2.6% | PASS |
| file_reads | `table_scan` | 985.36ms | 118.77ms | 0.1× | 3.4% | PASS |
| file_reads | `oltp_read_only` | 167.81ms | 60.81ms | 0.4× | 2.9% | PASS |
| file_writes | `oltp_bulk_insert` | 199.97ms | 100.85ms | 0.5× | 3.5% | PASS |
| file_writes | `oltp_insert` | 19.43ms | 17.72ms | 0.9× | 3.2% | PASS |
| file_writes | `oltp_update_index` | 146.15ms | 87.49ms | 0.6× | 5.4% | PASS |
| file_writes | `oltp_update_non_index` | 120.98ms | 58.94ms | 0.5× | 1.3% | PASS |
| file_writes | `oltp_delete_insert` | 112.49ms | 67.36ms | 0.6× | 6.1% | PASS |
| file_writes | `oltp_write_only` | 90.31ms | 55.19ms | 0.6× | 9.2% | PASS |
| file_writes | `types_delete_insert` | 77.39ms | 45.56ms | 0.6× | 6.3% | PASS |
| file_writes | `oltp_read_write` | 138.67ms | 82.32ms | 0.6× | 6.7% | PASS |
| ac_reads | `oltp_point_select` | 40.72ms | 20.58ms | 0.5× | 2.9% | PASS |
| ac_reads | `oltp_range_select` | 14.10ms | 8.73ms | 0.6× | 2.2% | PASS |
| ac_reads | `oltp_sum_range` | 13.36ms | 4.27ms | 0.3× | 3.6% | PASS |
| ac_reads | `oltp_order_range` | 2.75ms | 1.47ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.28ms | 1.82ms | 0.6× | 2.5% | PASS |
| ac_reads | `oltp_index_scan` | 5.34ms | 3.09ms | 0.6× | 2.5% | PASS |
| ac_reads | `select_random_points` | 21.48ms | 9.82ms | 0.5× | 2.7% | PASS |
| ac_reads | `select_random_ranges` | 6.97ms | 2.56ms | 0.4× | 2.1% | PASS |
| ac_reads | `covering_index_scan` | 7.03ms | 2.76ms | 0.4× | 2.2% | PASS |
| ac_reads | `groupby_scan` | 23.13ms | 12.39ms | 0.5× | 2.1% | PASS |
| ac_reads | `index_join` | 7.01ms | 4.31ms | 0.6× | 4.2% | PASS |
| ac_reads | `index_join_scan` | 3.37ms | 2.47ms | 0.7× | 4.6% | PASS |
| ac_reads | `types_table_scan` | 715.16ms | 100.92ms | 0.1× | 1.3% | PASS |
| ac_reads | `table_scan` | 888.92ms | 117.22ms | 0.1× | 4.4% | PASS |
| ac_reads | `oltp_read_only` | 124.87ms | 64.40ms | 0.5× | 2.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 20.49ms | 28.02ms | 1.4× | 4.4% | PASS |
| ac_writes | `oltp_insert_ac` | 23.57ms | 37.55ms | 1.6× | 3.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.58ms | 50.94ms | 2.0× | 4.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.40ms | 31.43ms | 1.5× | 3.2% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.06ms | 41.15ms | 1.9× | 3.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 22.27ms | 39.66ms | 1.8× | 1.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 22.66ms | 31.43ms | 1.4× | 8.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 25.55ms | 41.27ms | 1.6× | 3.4% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 50s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,847 | 1,877 | 1.02× | 2,867 | 2,586 | 0.90× |
| `orm` | 76 | 70 | 0.92× | 234 | 118 | 0.50× |
| `cte` | 80 | 68 | 0.85× | 69 | 68 | 0.99× |
| `json` | 370 | 306 | 0.83× | 1,424 | 1,091 | 0.77× |
| `fp` | 34 | 34 | 1.00× | 34 | 43 | 1.26× |
| `parsenumber` | 14 | 2 | 0.14× | 14 | 2 | 0.14× |
| `orindex` | 329 | 301 | 0.91× | 329 | 313 | 0.95× |
| `star` | 21 | 22 | 1.05× | 24 | 35 | 1.46× |
| `app` | 53 | 32 | 0.60× | 161 | 174 | 1.08× |
| **TOTAL** | **2,824** | **2,712** | **0.96×** | **5,156** | **4,430** | **0.86×** |

## Version-control latency

Wall time: 5m 35s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 18.61ms | 22.00ms | 84.6% | 1.5% | PASS |
| `status_dirty_many_tables` | 19.84ms | 24.00ms | 82.7% | 1.1% | PASS |
| `diff_regular_working_one_table` | 18.92ms | 23.00ms | 82.2% | 0.7% | PASS |
| `diff_regular_working_many_tables` | 20.01ms | 23.00ms | 87.0% | 1.6% | PASS |
| `diff_stat_working_many_tables` | 19.47ms | 23.00ms | 84.6% | 0.6% | PASS |
| `diff_schema_working_many_tables` | 20.08ms | 24.00ms | 83.7% | 0.5% | PASS |
| `branch_list_many_branches` | 17.28ms | 21.00ms | 82.3% | 1.1% | PASS |
| `branch_create_delete` | 22.22ms | 28.00ms | 79.4% | 1.3% | PASS |
| `at_literal_deep_history` | 18.10ms | 21.00ms | 86.2% | 1.3% | PASS |
| `diff_literal_deep_history` | 18.52ms | 21.00ms | 88.2% | 2.0% | PASS |
| `history_literal_deep_history` | 18.85ms | 22.00ms | 85.7% | 1.4% | PASS |
| `checkout_branch_clean` | 18.99ms | 22.00ms | 86.3% | 0.8% | PASS |
| `merge_data_no_conflicts` | 20.73ms | 25.00ms | 82.9% | 1.2% | PASS |
| `merge_data_secondary_index` | 270.70ms | 300.00ms | 90.2% | 1.5% | PASS |
| `merge_schema_no_conflicts` | 17.65ms | 21.00ms | 84.1% | 2.2% | PASS |
| `merge_data_conflicts` | 22.39ms | 26.00ms | 86.1% | 1.8% | PASS |
| `merge_data_conflicts_with_resolve` | 23.44ms | 29.00ms | 80.8% | 1.0% | PASS |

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

candidate: e750812.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 412.778 | 410.799–529.060 | 31.913 | 242.26 | 107967242 |
| push_initial | candidate | 571.522 | 566.370–578.834 | 197.792 | 174.97 | 107956976 |
| clone_initial | candidate | 650.186 | 610.310–696.822 | 191.302 | 153.80 | 108474990 |
| push_noop | candidate | 0.532 | 0.480–0.582 | 0.246 | — | 0 |
| fetch_noop | candidate | 0.101 | 0.088–0.118 | 0.103 | — | 0 |
| push_incremental | candidate | 63.280 | 61.643–74.617 | 33.548 | 15.80 | 7909775 |
| fetch_incremental | candidate | 68.515 | 65.525–69.533 | 41.042 | 14.60 | 7910084 |
| pull_fast_forward | candidate | 72.542 | 68.913–82.874 | 41.572 | 13.79 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.68 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.85 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.27 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.27 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.27 | 9.907 | 7.910 | 679 | 124 |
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

candidate: e750812.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2637.542 | 2621.805–2661.896 | 384.202 | 379.14 | 1079662637 |
| push_initial | candidate | 3936.535 | 3915.675–3936.737 | 1829.415 | 254.03 | 1079566479 |
| clone_initial | candidate | 2666.178 | 2643.776–2667.935 | 1862.449 | 375.07 | 1102407281 |
| push_noop | candidate | 0.786 | 0.645–0.828 | 0.304 | — | 0 |
| fetch_noop | candidate | 0.115 | 0.106–0.143 | 0.118 | — | 0 |
| push_incremental | candidate | 164.676 | 163.270–169.044 | 159.971 | 6.07 | 15821583 |
| fetch_incremental | candidate | 306.057 | 303.358–306.867 | 300.728 | 3.27 | 15822093 |
| pull_fast_forward | candidate | 271.673 | 270.046–286.774 | 266.256 | 3.68 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.88 | 1102.604 | 1079.567 | 23168 | 16530 |
| clone_initial | candidate | 145.01 | 1102.636 | 1103.453 | 23225 | 16950 |
| push_noop | candidate | 49.81 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.81 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.54 | 31.350 | 15.822 | 4212 | 245 |
| fetch_incremental | candidate | 49.81 | 42.562 | 15.822 | 6105 | 245 |
| pull_fast_forward | candidate | 49.81 | 42.565 | 16.868 | 6121 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
