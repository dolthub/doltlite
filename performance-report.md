# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-15 11:01 UTC
>
> Commit: [`b61e1764f2b05bdfffd6739b74e7157068cfd890`](https://github.com/dolthub/doltlite/commit/b61e1764f2b05bdfffd6739b74e7157068cfd890)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/49509525885)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.43× | 1.9% | **PASS** |
| Writes | 0.63× | 1.4% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.39× | 1.6% | **PASS** |
| Writes | 0.57× | 1.9% | **PASS** |
| Autocommit writes | 1.48× | 2.7% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.45× | 0.43× | -4.2% (-0.02×) | **PASS** |
| In-memory Writes | 0.66× | 0.63× | -4.9% (-0.03×) | **PASS** |
| Worst workload (`oltp_distinct_range`) | 0.55× | 0.57× | +3.1% (+0.02×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.44× | 3.2% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.43× | 1.6% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.46× | 1.1% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.39× | 1.9% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.64× | 2.1% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.62× | 1.7% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.64× | 1.2% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.61× | 1.2% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.37× | 2.1% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.40× | 1.9% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.42× | 1.5% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.36× | 1.0% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.57× | 3.6% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.59× | 2.0% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.61× | 1.8% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.51× | 1.7% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.49× | 1.9% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.44× | 1.9% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.47× | 1.4% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.45× | 0.8% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.39× | 4.1% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.51× | 2.3% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.52× | 2.1% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.50× | 2.5% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 13.69ms | 5.59ms | 0.4× | 4.5% | PASS |
| mem_reads | `oltp_range_select` | 6.56ms | 4.13ms | 0.6× | 3.3% | PASS |
| mem_reads | `oltp_sum_range` | 5.87ms | 2.13ms | 0.4× | 3.0% | PASS |
| mem_reads | `oltp_order_range` | 1.67ms | 882µs | 0.5× | 2.0% | PASS |
| mem_reads | `oltp_distinct_range` | 2.17ms | 1.21ms | 0.6× | 2.4% | PASS |
| mem_reads | `oltp_index_scan` | 2.43ms | 1.22ms | 0.5× | 7.1% | PASS |
| mem_reads | `select_random_points` | 9.04ms | 5.27ms | 0.6× | 4.1% | PASS |
| mem_reads | `select_random_ranges` | 2.83ms | 904µs | 0.3× | 5.5% | PASS |
| mem_reads | `covering_index_scan` | 4.04ms | 891µs | 0.2× | 8.4% | PASS |
| mem_reads | `groupby_scan` | 17.64ms | 8.45ms | 0.5× | 1.3% | PASS |
| mem_reads | `index_join` | 3.55ms | 2.04ms | 0.6× | 3.0% | PASS |
| mem_reads | `index_join_scan` | 2.25ms | 1.60ms | 0.7× | 3.8% | PASS |
| mem_reads | `types_table_scan` | 694.62ms | 92.11ms | 0.1× | 1.5% | PASS |
| mem_reads | `table_scan` | 885.54ms | 106.03ms | 0.1× | 3.2% | PASS |
| mem_reads | `oltp_read_only` | 67.12ms | 31.66ms | 0.5× | 2.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 108.01ms | 37.08ms | 0.3× | 1.3% | PASS |
| mem_writes | `oltp_insert` | 9.38ms | 5.33ms | 0.6× | 1.7% | PASS |
| mem_writes | `oltp_update_index` | 35.11ms | 28.04ms | 0.8× | 2.2% | PASS |
| mem_writes | `oltp_update_non_index` | 24.99ms | 16.14ms | 0.6× | 3.9% | PASS |
| mem_writes | `oltp_delete_insert` | 30.39ms | 20.81ms | 0.7× | 2.0% | PASS |
| mem_writes | `oltp_write_only` | 15.09ms | 12.02ms | 0.8× | 2.2% | PASS |
| mem_writes | `types_delete_insert` | 17.50ms | 10.27ms | 0.6× | 1.9% | PASS |
| mem_writes | `oltp_read_write` | 44.49ms | 30.57ms | 0.7× | 2.8% | PASS |
| file_reads | `oltp_point_select` | 67.58ms | 19.12ms | 0.3× | 2.1% | PASS |
| file_reads | `oltp_range_select` | 11.96ms | 5.48ms | 0.5× | 2.4% | PASS |
| file_reads | `oltp_sum_range` | 11.23ms | 3.49ms | 0.3× | 2.6% | PASS |
| file_reads | `oltp_order_range` | 2.30ms | 1.10ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_distinct_range` | 2.84ms | 1.45ms | 0.5× | 1.8% | PASS |
| file_reads | `oltp_index_scan` | 8.04ms | 2.88ms | 0.4× | 1.4% | PASS |
| file_reads | `select_random_points` | 14.64ms | 6.84ms | 0.5× | 3.3% | PASS |
| file_reads | `select_random_ranges` | 8.05ms | 2.26ms | 0.3× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 9.67ms | 2.38ms | 0.2× | 2.4% | PASS |
| file_reads | `groupby_scan` | 18.14ms | 8.66ms | 0.5× | 2.1% | PASS |
| file_reads | `index_join` | 6.66ms | 3.05ms | 0.5× | 4.4% | PASS |
| file_reads | `index_join_scan` | 2.90ms | 1.87ms | 0.6× | 3.1% | PASS |
| file_reads | `types_table_scan` | 688.84ms | 92.44ms | 0.1× | 1.5% | PASS |
| file_reads | `table_scan` | 804.08ms | 101.95ms | 0.1× | 2.4% | PASS |
| file_reads | `oltp_read_only` | 136.57ms | 48.60ms | 0.4× | 1.5% | PASS |
| file_writes | `oltp_bulk_insert` | 149.75ms | 82.40ms | 0.6× | 4.1% | PASS |
| file_writes | `oltp_insert` | 19.71ms | 14.46ms | 0.7× | 10.3% | PASS |
| file_writes | `oltp_update_index` | 129.22ms | 78.48ms | 0.6× | 2.6% | PASS |
| file_writes | `oltp_update_non_index` | 101.01ms | 58.55ms | 0.6× | 4.2% | PASS |
| file_writes | `oltp_delete_insert` | 105.06ms | 59.74ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_write_only` | 80.88ms | 39.76ms | 0.5× | 1.3% | PASS |
| file_writes | `types_delete_insert` | 60.81ms | 30.12ms | 0.5× | 3.1% | PASS |
| file_writes | `oltp_read_write` | 110.86ms | 59.79ms | 0.5× | 5.6% | PASS |
| ac_reads | `oltp_point_select` | 33.45ms | 19.25ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_range_select` | 8.80ms | 5.51ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 8.19ms | 3.60ms | 0.4× | 2.0% | PASS |
| ac_reads | `oltp_order_range` | 1.98ms | 1.10ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_distinct_range` | 2.54ms | 1.44ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 4.87ms | 2.89ms | 0.6× | 1.9% | PASS |
| ac_reads | `select_random_points` | 12.36ms | 7.38ms | 0.6× | 5.1% | PASS |
| ac_reads | `select_random_ranges` | 4.94ms | 2.32ms | 0.5× | 1.6% | PASS |
| ac_reads | `covering_index_scan` | 6.65ms | 2.49ms | 0.4× | 1.8% | PASS |
| ac_reads | `groupby_scan` | 18.50ms | 9.06ms | 0.5× | 1.5% | PASS |
| ac_reads | `index_join` | 5.25ms | 3.41ms | 0.6× | 3.7% | PASS |
| ac_reads | `index_join_scan` | 2.74ms | 1.91ms | 0.7× | 5.4% | PASS |
| ac_reads | `types_table_scan` | 717.65ms | 94.48ms | 0.1× | 2.3% | PASS |
| ac_reads | `table_scan` | 872.32ms | 104.78ms | 0.1× | 3.0% | PASS |
| ac_reads | `oltp_read_only` | 95.17ms | 51.58ms | 0.5× | 2.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 20.71ms | 23.40ms | 1.1× | 4.3% | PASS |
| ac_writes | `oltp_insert_ac` | 22.83ms | 27.74ms | 1.2× | 3.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 23.44ms | 43.40ms | 1.9× | 4.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.39ms | 25.87ms | 1.3× | 3.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.33ms | 33.50ms | 1.5× | 2.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 22.55ms | 33.06ms | 1.5× | 7.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 20.51ms | 26.86ms | 1.3× | 4.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 24.90ms | 33.76ms | 1.4× | 4.0% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 25.28ms | 8.51ms | 0.3× | 1.2% | PASS |
| mem_reads | `oltp_range_select` | 12.52ms | 6.31ms | 0.5× | 0.9% | PASS |
| mem_reads | `oltp_sum_range` | 12.55ms | 3.31ms | 0.3× | 1.9% | PASS |
| mem_reads | `oltp_order_range` | 2.48ms | 1.22ms | 0.5× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 3.10ms | 1.73ms | 0.6× | 1.5% | PASS |
| mem_reads | `oltp_index_scan` | 2.86ms | 1.78ms | 0.6× | 4.7% | PASS |
| mem_reads | `select_random_points` | 18.33ms | 9.37ms | 0.5× | 3.2% | PASS |
| mem_reads | `select_random_ranges` | 4.83ms | 1.30ms | 0.3× | 4.1% | PASS |
| mem_reads | `covering_index_scan` | 4.93ms | 1.29ms | 0.3× | 7.2% | PASS |
| mem_reads | `groupby_scan` | 23.67ms | 12.52ms | 0.5× | 1.3% | PASS |
| mem_reads | `index_join` | 9.52ms | 3.58ms | 0.4× | 3.1% | PASS |
| mem_reads | `index_join_scan` | 2.72ms | 2.37ms | 0.9× | 5.5% | PASS |
| mem_reads | `types_table_scan` | 786.17ms | 139.02ms | 0.2× | 1.1% | PASS |
| mem_reads | `table_scan` | 869.88ms | 155.78ms | 0.2× | 1.3% | PASS |
| mem_reads | `oltp_read_only` | 92.92ms | 43.62ms | 0.5× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 146.03ms | 59.62ms | 0.4× | 0.6% | PASS |
| mem_writes | `oltp_insert` | 11.52ms | 7.95ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 46.96ms | 35.30ms | 0.8× | 1.9% | PASS |
| mem_writes | `oltp_update_non_index` | 33.17ms | 20.00ms | 0.6× | 3.1% | PASS |
| mem_writes | `oltp_delete_insert` | 37.45ms | 22.79ms | 0.6× | 2.6% | PASS |
| mem_writes | `oltp_write_only` | 19.12ms | 13.55ms | 0.7× | 2.2% | PASS |
| mem_writes | `types_delete_insert` | 26.24ms | 14.49ms | 0.6× | 1.4% | PASS |
| mem_writes | `oltp_read_write` | 64.72ms | 40.12ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 45.04ms | 12.10ms | 0.3× | 1.1% | PASS |
| file_reads | `oltp_range_select` | 13.82ms | 6.62ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_sum_range` | 13.82ms | 3.60ms | 0.3× | 3.1% | PASS |
| file_reads | `oltp_order_range` | 2.65ms | 1.25ms | 0.5× | 1.8% | PASS |
| file_reads | `oltp_distinct_range` | 3.25ms | 1.78ms | 0.5× | 2.0% | PASS |
| file_reads | `oltp_index_scan` | 4.92ms | 2.16ms | 0.4× | 2.8% | PASS |
| file_reads | `select_random_points` | 20.45ms | 9.99ms | 0.5× | 2.2% | PASS |
| file_reads | `select_random_ranges` | 6.84ms | 1.74ms | 0.3× | 1.9% | PASS |
| file_reads | `covering_index_scan` | 7.05ms | 1.82ms | 0.3× | 1.9% | PASS |
| file_reads | `groupby_scan` | 23.52ms | 12.81ms | 0.5× | 1.1% | PASS |
| file_reads | `index_join` | 10.46ms | 3.85ms | 0.4× | 3.6% | PASS |
| file_reads | `index_join_scan` | 3.07ms | 2.72ms | 0.9× | 2.3% | PASS |
| file_reads | `types_table_scan` | 776.43ms | 139.51ms | 0.2× | 0.7% | PASS |
| file_reads | `table_scan` | 870.18ms | 156.21ms | 0.2× | 2.0% | PASS |
| file_reads | `oltp_read_only` | 122.06ms | 49.41ms | 0.4× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 160.37ms | 74.06ms | 0.5× | 2.1% | PASS |
| file_writes | `oltp_insert` | 15.40ms | 10.98ms | 0.7× | 1.6% | PASS |
| file_writes | `oltp_update_index` | 65.05ms | 46.01ms | 0.7× | 1.9% | PASS |
| file_writes | `oltp_update_non_index` | 49.04ms | 27.94ms | 0.6× | 1.7% | PASS |
| file_writes | `oltp_delete_insert` | 58.05ms | 32.72ms | 0.6× | 2.0% | PASS |
| file_writes | `oltp_write_only` | 34.67ms | 21.18ms | 0.6× | 2.3% | PASS |
| file_writes | `types_delete_insert` | 43.95ms | 21.04ms | 0.5× | 3.2% | PASS |
| file_writes | `oltp_read_write` | 82.34ms | 48.60ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_point_select` | 32.10ms | 12.23ms | 0.4× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 12.99ms | 6.79ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_sum_range` | 12.79ms | 3.71ms | 0.3× | 2.5% | PASS |
| ac_reads | `oltp_order_range` | 2.54ms | 1.25ms | 0.5× | 2.0% | PASS |
| ac_reads | `oltp_distinct_range` | 3.17ms | 1.78ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 3.52ms | 2.01ms | 0.6× | 4.1% | PASS |
| ac_reads | `select_random_points` | 18.93ms | 9.70ms | 0.5× | 3.2% | PASS |
| ac_reads | `select_random_ranges` | 5.72ms | 1.72ms | 0.3× | 1.4% | PASS |
| ac_reads | `covering_index_scan` | 5.69ms | 1.80ms | 0.3× | 2.5% | PASS |
| ac_reads | `groupby_scan` | 23.54ms | 12.92ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 10.21ms | 3.90ms | 0.4× | 3.2% | PASS |
| ac_reads | `index_join_scan` | 2.99ms | 2.67ms | 0.9× | 3.0% | PASS |
| ac_reads | `types_table_scan` | 777.94ms | 139.09ms | 0.2× | 0.8% | PASS |
| ac_reads | `table_scan` | 880.38ms | 156.71ms | 0.2× | 1.9% | PASS |
| ac_reads | `oltp_read_only` | 105.35ms | 50.37ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.22ms | 10.53ms | 1.1× | 0.8% | PASS |
| ac_writes | `oltp_insert_ac` | 10.31ms | 13.88ms | 1.3× | 1.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.90ms | 20.05ms | 1.8× | 3.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.01ms | 12.96ms | 1.4× | 2.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.52ms | 18.88ms | 1.8× | 3.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.42ms | 17.64ms | 1.7× | 3.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.51ms | 13.85ms | 1.5× | 2.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.94ms | 19.43ms | 1.4× | 2.1% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.64ms | 8.50ms | 0.3× | 1.2% | PASS |
| mem_reads | `oltp_range_select` | 11.50ms | 6.29ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 11.48ms | 3.41ms | 0.3× | 0.9% | PASS |
| mem_reads | `oltp_order_range` | 2.39ms | 1.23ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.05ms | 1.76ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 2.93ms | 2.06ms | 0.7× | 1.4% | PASS |
| mem_reads | `select_random_points` | 17.48ms | 9.67ms | 0.6× | 1.1% | PASS |
| mem_reads | `select_random_ranges` | 4.68ms | 1.39ms | 0.3× | 2.0% | PASS |
| mem_reads | `covering_index_scan` | 4.96ms | 1.50ms | 0.3× | 1.8% | PASS |
| mem_reads | `groupby_scan` | 23.25ms | 12.55ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 9.43ms | 3.96ms | 0.4× | 1.7% | PASS |
| mem_reads | `index_join_scan` | 2.71ms | 2.78ms | 1.0× | 3.9% | PASS |
| mem_reads | `types_table_scan` | 769.05ms | 134.09ms | 0.2× | 0.4% | PASS |
| mem_reads | `table_scan` | 867.81ms | 151.37ms | 0.2× | 0.8% | PASS |
| mem_reads | `oltp_read_only` | 92.44ms | 44.37ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 145.23ms | 59.45ms | 0.4× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 11.87ms | 8.22ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 46.54ms | 36.42ms | 0.8× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 33.48ms | 20.32ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 38.18ms | 25.53ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 20.13ms | 15.27ms | 0.8× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 26.46ms | 15.17ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_read_write` | 67.74ms | 43.34ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 45.87ms | 12.21ms | 0.3× | 0.6% | PASS |
| file_reads | `oltp_range_select` | 13.27ms | 6.87ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 12.98ms | 3.72ms | 0.3× | 1.5% | PASS |
| file_reads | `oltp_order_range` | 2.57ms | 1.26ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 3.23ms | 1.82ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 4.97ms | 2.43ms | 0.5× | 1.9% | PASS |
| file_reads | `select_random_points` | 19.92ms | 10.17ms | 0.5× | 1.7% | PASS |
| file_reads | `select_random_ranges` | 6.78ms | 1.78ms | 0.3× | 1.6% | PASS |
| file_reads | `covering_index_scan` | 7.04ms | 1.88ms | 0.3× | 2.1% | PASS |
| file_reads | `groupby_scan` | 23.13ms | 12.63ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 10.43ms | 4.18ms | 0.4× | 3.9% | PASS |
| file_reads | `index_join_scan` | 2.96ms | 2.91ms | 1.0× | 2.1% | PASS |
| file_reads | `types_table_scan` | 767.51ms | 134.53ms | 0.2× | 0.5% | PASS |
| file_reads | `table_scan` | 865.51ms | 150.82ms | 0.2× | 0.7% | PASS |
| file_reads | `oltp_read_only` | 119.23ms | 49.34ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 156.34ms | 71.33ms | 0.5× | 1.7% | PASS |
| file_writes | `oltp_insert` | 15.20ms | 10.58ms | 0.7× | 2.0% | PASS |
| file_writes | `oltp_update_index` | 60.85ms | 45.94ms | 0.8× | 1.4% | PASS |
| file_writes | `oltp_update_non_index` | 46.50ms | 27.38ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_delete_insert` | 52.86ms | 32.33ms | 0.6× | 1.4% | PASS |
| file_writes | `oltp_write_only` | 33.05ms | 21.24ms | 0.6× | 2.1% | PASS |
| file_writes | `types_delete_insert` | 37.89ms | 20.03ms | 0.5× | 4.1% | PASS |
| file_writes | `oltp_read_write` | 75.72ms | 46.11ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_point_select` | 31.37ms | 11.98ms | 0.4× | 1.2% | PASS |
| ac_reads | `oltp_range_select` | 12.22ms | 6.86ms | 0.6× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 12.09ms | 3.82ms | 0.3× | 2.0% | PASS |
| ac_reads | `oltp_order_range` | 2.49ms | 1.28ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_distinct_range` | 3.14ms | 1.82ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 3.77ms | 2.46ms | 0.7× | 2.2% | PASS |
| ac_reads | `select_random_points` | 19.10ms | 10.26ms | 0.5× | 1.8% | PASS |
| ac_reads | `select_random_ranges` | 5.62ms | 1.84ms | 0.3× | 1.4% | PASS |
| ac_reads | `covering_index_scan` | 5.79ms | 1.98ms | 0.3× | 1.3% | PASS |
| ac_reads | `groupby_scan` | 23.29ms | 12.83ms | 0.6× | 1.0% | PASS |
| ac_reads | `index_join` | 10.37ms | 4.68ms | 0.5× | 1.6% | PASS |
| ac_reads | `index_join_scan` | 3.00ms | 3.02ms | 1.0× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 773.46ms | 135.39ms | 0.2× | 0.5% | PASS |
| ac_reads | `table_scan` | 907.37ms | 152.55ms | 0.2× | 3.8% | PASS |
| ac_reads | `oltp_read_only` | 100.75ms | 49.52ms | 0.5× | 1.2% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.02ms | 10.27ms | 1.1× | 0.8% | PASS |
| ac_writes | `oltp_insert_ac` | 10.38ms | 15.51ms | 1.5× | 2.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.56ms | 19.07ms | 1.8× | 2.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.85ms | 12.79ms | 1.4× | 2.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.03ms | 16.69ms | 1.7× | 1.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.95ms | 16.40ms | 1.6× | 1.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.26ms | 13.82ms | 1.5× | 2.6% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.43ms | 19.82ms | 1.5× | 1.5% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 35.62ms | 10.34ms | 0.3× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 21.79ms | 13.30ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 19.31ms | 3.85ms | 0.2× | 3.1% | PASS |
| mem_reads | `oltp_order_range` | 3.84ms | 2.06ms | 0.5× | 0.9% | PASS |
| mem_reads | `oltp_distinct_range` | 4.84ms | 2.81ms | 0.6× | 0.7% | PASS |
| mem_reads | `oltp_index_scan` | 4.76ms | 2.08ms | 0.4× | 3.2% | PASS |
| mem_reads | `select_random_points` | 28.48ms | 10.21ms | 0.4× | 2.3% | PASS |
| mem_reads | `select_random_ranges` | 7.68ms | 1.54ms | 0.2× | 1.5% | PASS |
| mem_reads | `covering_index_scan` | 7.88ms | 1.53ms | 0.2× | 2.8% | PASS |
| mem_reads | `groupby_scan` | 39.53ms | 22.66ms | 0.6× | 0.5% | PASS |
| mem_reads | `index_join` | 7.93ms | 3.93ms | 0.5× | 2.0% | PASS |
| mem_reads | `index_join_scan` | 4.04ms | 2.62ms | 0.6× | 2.6% | PASS |
| mem_reads | `types_table_scan` | 1.12s | 167.40ms | 0.1× | 1.0% | PASS |
| mem_reads | `table_scan` | 1.34s | 190.34ms | 0.1× | 3.3% | PASS |
| mem_reads | `oltp_read_only` | 152.18ms | 73.97ms | 0.5× | 1.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 248.49ms | 89.58ms | 0.4× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 19.58ms | 11.87ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 68.72ms | 48.77ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_update_non_index` | 52.82ms | 28.43ms | 0.5× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 51.76ms | 35.47ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 28.69ms | 21.72ms | 0.8× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 34.41ms | 21.22ms | 0.6× | 1.9% | PASS |
| mem_writes | `oltp_read_write` | 100.50ms | 61.46ms | 0.6× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 113.32ms | 28.52ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 28.67ms | 14.99ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_sum_range` | 26.69ms | 5.43ms | 0.2× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 4.61ms | 2.26ms | 0.5× | 0.9% | PASS |
| file_reads | `oltp_distinct_range` | 5.63ms | 3.02ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 12.83ms | 3.96ms | 0.3× | 1.1% | PASS |
| file_reads | `select_random_points` | 35.56ms | 12.07ms | 0.3× | 0.8% | PASS |
| file_reads | `select_random_ranges` | 15.61ms | 3.42ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 16.10ms | 3.47ms | 0.2× | 1.0% | PASS |
| file_reads | `groupby_scan` | 40.04ms | 22.95ms | 0.6× | 0.6% | PASS |
| file_reads | `index_join` | 12.46ms | 5.35ms | 0.4× | 1.6% | PASS |
| file_reads | `index_join_scan` | 5.02ms | 2.92ms | 0.6× | 1.9% | PASS |
| file_reads | `types_table_scan` | 1.12s | 167.51ms | 0.2× | 0.6% | PASS |
| file_reads | `table_scan` | 1.28s | 189.31ms | 0.1× | 0.7% | PASS |
| file_reads | `oltp_read_only` | 266.28ms | 101.00ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 264.53ms | 104.72ms | 0.4× | 1.0% | PASS |
| file_writes | `oltp_insert` | 26.25ms | 13.53ms | 0.5× | 1.1% | PASS |
| file_writes | `oltp_update_index` | 97.75ms | 56.02ms | 0.6× | 1.6% | PASS |
| file_writes | `oltp_update_non_index` | 76.84ms | 34.05ms | 0.4× | 1.7% | PASS |
| file_writes | `oltp_delete_insert` | 76.55ms | 41.60ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_write_only` | 49.64ms | 26.42ms | 0.5× | 1.8% | PASS |
| file_writes | `types_delete_insert` | 49.95ms | 26.46ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_read_write` | 122.91ms | 66.27ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_point_select` | 59.61ms | 28.68ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_range_select` | 23.43ms | 15.05ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_sum_range` | 21.36ms | 5.47ms | 0.3× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 4.11ms | 2.27ms | 0.6× | 0.7% | PASS |
| ac_reads | `oltp_distinct_range` | 5.14ms | 3.04ms | 0.6× | 0.7% | PASS |
| ac_reads | `oltp_index_scan` | 7.58ms | 4.03ms | 0.5× | 1.5% | PASS |
| ac_reads | `select_random_points` | 31.41ms | 12.23ms | 0.4× | 1.7% | PASS |
| ac_reads | `select_random_ranges` | 10.39ms | 3.48ms | 0.3× | 1.1% | PASS |
| ac_reads | `covering_index_scan` | 10.75ms | 3.55ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 39.19ms | 22.91ms | 0.6× | 0.5% | PASS |
| ac_reads | `index_join` | 9.49ms | 5.20ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join_scan` | 4.38ms | 2.88ms | 0.7× | 0.7% | PASS |
| ac_reads | `types_table_scan` | 1.10s | 166.76ms | 0.2× | 0.4% | PASS |
| ac_reads | `table_scan` | 1.27s | 188.27ms | 0.1× | 0.3% | PASS |
| ac_reads | `oltp_read_only` | 186.39ms | 100.62ms | 0.5× | 0.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 14.35ms | 17.62ms | 1.2× | 2.2% | PASS |
| ac_writes | `oltp_insert_ac` | 17.22ms | 26.45ms | 1.5× | 3.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 18.34ms | 30.05ms | 1.6× | 2.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 15.72ms | 21.92ms | 1.4× | 2.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 17.24ms | 28.55ms | 1.7× | 2.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 16.77ms | 26.22ms | 1.6× | 2.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 14.34ms | 22.59ms | 1.6× | 2.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 22.87ms | 30.96ms | 1.4× | 1.9% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 1m 58s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,641 | 1,655 | 1.01× | 1,815 | 1,860 | 1.02× |
| `orm` | 64 | 56 | 0.88× | 94 | 68 | 0.72× |
| `cte` | 68 | 62 | 0.91× | 59 | 63 | 1.07× |
| `json` | 298 | 286 | 0.96× | 495 | 501 | 1.01× |
| `fp` | 31 | 31 | 1.00× | 29 | 34 | 1.17× |
| `parsenumber` | 12 | 2 | 0.17× | 12 | 1 | 0.08× |
| `orindex` | 241 | 223 | 0.93× | 242 | 225 | 0.93× |
| `star` | 18 | 21 | 1.17× | 19 | 26 | 1.37× |
| `app` | 46 | 27 | 0.59× | 139 | 152 | 1.09× |
| **TOTAL** | **2,419** | **2,363** | **0.98×** | **2,904** | **2,930** | **1.01×** |

## Version-control latency

Wall time: 4m 12s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 16.33ms | 22.00ms | 74.2% | 0.9% | PASS |
| `status_dirty_many_tables` | 18.05ms | 24.00ms | 75.2% | 1.0% | PASS |
| `diff_regular_working_one_table` | 17.15ms | 23.00ms | 74.6% | 0.9% | PASS |
| `diff_regular_working_many_tables` | 17.63ms | 23.00ms | 76.7% | 0.8% | PASS |
| `diff_stat_working_many_tables` | 17.64ms | 23.00ms | 76.7% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 18.33ms | 24.00ms | 76.4% | 0.8% | PASS |
| `branch_list_many_branches` | 15.07ms | 21.00ms | 71.8% | 0.9% | PASS |
| `branch_create_delete` | 16.86ms | 28.00ms | 60.2% | 1.3% | PASS |
| `at_literal_deep_history` | 14.60ms | 21.00ms | 69.5% | 0.7% | PASS |
| `diff_literal_deep_history` | 14.66ms | 21.00ms | 69.8% | 0.7% | PASS |
| `history_literal_deep_history` | 15.34ms | 22.00ms | 69.7% | 0.9% | PASS |
| `checkout_branch_clean` | 15.96ms | 22.00ms | 72.5% | 1.4% | PASS |
| `merge_data_no_conflicts` | 17.13ms | 25.00ms | 68.5% | 2.0% | PASS |
| `merge_data_secondary_index` | 172.23ms | 300.00ms | 57.4% | 0.5% | PASS |
| `merge_schema_no_conflicts` | 14.90ms | 21.00ms | 71.0% | 1.3% | PASS |
| `merge_data_conflicts` | 19.31ms | 26.00ms | 74.3% | 0.7% | PASS |
| `merge_data_conflicts_with_resolve` | 20.59ms | 29.00ms | 71.0% | 0.7% | PASS |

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

candidate: b61e176.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 49.183 | 45.421–62.501 | 46.382 | 2033.22 | 107967242 |
| push_initial | candidate | 154.616 | 151.139–157.824 | 152.879 | 646.76 | 107956976 |
| clone_initial | candidate | 176.831 | 176.532–178.518 | 167.160 | 565.51 | 108474990 |
| push_noop | candidate | 0.352 | 0.324–0.383 | 0.170 | — | 0 |
| fetch_noop | candidate | 0.062 | 0.057–0.065 | 0.063 | — | 0 |
| push_incremental | candidate | 29.643 | 29.259–31.375 | 28.674 | 33.73 | 7909775 |
| fetch_incremental | candidate | 35.848 | 35.583–36.179 | 34.865 | 27.90 | 7910084 |
| pull_fast_forward | candidate | 36.908 | 35.961–37.149 | 35.707 | 27.09 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.74 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.76 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.02 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.02 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.02 | 9.909 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 47.02 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.02 | 18.657 | 8.956 | 824 | 140 |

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

candidate: b61e176.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2646.485 | 2645.320–2676.229 | 377.979 | 377.86 | 1079662637 |
| push_initial | candidate | 3899.618 | 3895.704–3933.704 | 1814.297 | 256.44 | 1079566479 |
| clone_initial | candidate | 2670.824 | 2647.816–2671.192 | 1892.370 | 374.42 | 1102407281 |
| push_noop | candidate | 0.714 | 0.713–0.868 | 0.327 | — | 0 |
| fetch_noop | candidate | 0.109 | 0.104–0.136 | 0.112 | — | 0 |
| push_incremental | candidate | 162.294 | 161.665–168.713 | 157.710 | 6.16 | 15821583 |
| fetch_incremental | candidate | 303.361 | 296.369–321.033 | 297.635 | 3.30 | 15822093 |
| pull_fast_forward | candidate | 298.367 | 296.551–299.944 | 292.310 | 3.35 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 139.06 | 1102.074 | 1079.567 | 23038 | 16530 |
| clone_initial | candidate | 144.36 | 1102.105 | 1103.453 | 23095 | 16950 |
| push_noop | candidate | 49.71 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.71 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.05 | 30.953 | 15.822 | 4116 | 245 |
| fetch_incremental | candidate | 49.71 | 42.161 | 15.822 | 6008 | 245 |
| pull_fast_forward | candidate | 49.71 | 42.164 | 16.868 | 6024 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
