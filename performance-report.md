# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-27 11:03 UTC
>
> Commit: [`18c43a7897194d78dd88dc59b1d323028d32efb6`](https://github.com/dolthub/doltlite/commit/18c43a7897194d78dd88dc59b1d323028d32efb6)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/52088573169)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.40× | 1.7% | **PASS** |
| Writes | 0.63× | 1.2% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.35× | 1.6% | **PASS** |
| Writes | 0.53× | 2.7% | **PASS** |
| Autocommit writes | 1.43× | 7.1% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.41× | 0.40× | -2.4% (-0.01×) | **PASS** |
| In-memory Writes | 0.63× | 0.63× | +0.3% (+0.00×) | **PASS** |
| Worst workload (`oltp_insert`) | 0.64× | 0.67× | +4.9% (+0.03×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.39× | 2.0% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.38× | 2.0% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.40× | 1.9% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.43× | 1.4% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.62× | 1.3% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.66× | 1.1% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.64× | 3.3% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.60× | 1.2% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.34× | 1.9% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.33× | 1.9% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.35× | 1.7% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.39× | 1.3% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.50× | 2.7% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.45× | 4.2% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.61× | 19.7% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.57× | 1.5% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.44× | 2.2% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.41× | 1.8% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.44× | 1.5% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.44× | 1.2% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.43× | 6.5% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.42× | 6.1% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.40× | 46.6% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.48× | 5.9% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.98ms | 8.03ms | 0.3× | 2.3% | PASS |
| mem_reads | `oltp_range_select` | 11.03ms | 6.53ms | 0.6× | 2.1% | PASS |
| mem_reads | `oltp_sum_range` | 10.01ms | 2.46ms | 0.2× | 2.5% | PASS |
| mem_reads | `oltp_order_range` | 2.58ms | 1.32ms | 0.5× | 2.0% | PASS |
| mem_reads | `oltp_distinct_range` | 3.62ms | 2.03ms | 0.6× | 1.5% | PASS |
| mem_reads | `oltp_index_scan` | 3.75ms | 1.47ms | 0.4× | 2.4% | PASS |
| mem_reads | `select_random_points` | 12.94ms | 5.55ms | 0.4× | 3.2% | PASS |
| mem_reads | `select_random_ranges` | 4.50ms | 1.15ms | 0.3× | 2.7% | PASS |
| mem_reads | `covering_index_scan` | 7.79ms | 1.24ms | 0.2× | 1.8% | PASS |
| mem_reads | `groupby_scan` | 29.90ms | 15.74ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 5.72ms | 2.90ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join_scan` | 3.12ms | 1.84ms | 0.6× | 3.5% | PASS |
| mem_reads | `types_table_scan` | 1.04s | 146.68ms | 0.1× | 0.5% | PASS |
| mem_reads | `table_scan` | 1.15s | 164.55ms | 0.1× | 0.5% | PASS |
| mem_reads | `oltp_read_only` | 99.69ms | 48.59ms | 0.5× | 1.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 175.00ms | 69.08ms | 0.4× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 15.06ms | 8.45ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 49.19ms | 36.54ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 33.68ms | 21.06ms | 0.6× | 2.0% | PASS |
| mem_writes | `oltp_delete_insert` | 44.02ms | 28.40ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 21.67ms | 16.28ms | 0.8× | 1.9% | PASS |
| mem_writes | `types_delete_insert` | 24.77ms | 14.89ms | 0.6× | 1.3% | PASS |
| mem_writes | `oltp_read_write` | 68.07ms | 43.52ms | 0.6× | 2.0% | PASS |
| file_reads | `oltp_point_select` | 88.62ms | 21.96ms | 0.2× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 17.15ms | 8.01ms | 0.5× | 3.0% | PASS |
| file_reads | `oltp_sum_range` | 16.16ms | 3.84ms | 0.2× | 2.1% | PASS |
| file_reads | `oltp_order_range` | 3.42ms | 1.62ms | 0.5× | 4.1% | PASS |
| file_reads | `oltp_distinct_range` | 4.45ms | 2.29ms | 0.5× | 2.5% | PASS |
| file_reads | `oltp_index_scan` | 10.59ms | 3.20ms | 0.3× | 1.9% | PASS |
| file_reads | `select_random_points` | 20.58ms | 7.34ms | 0.4× | 2.4% | PASS |
| file_reads | `select_random_ranges` | 10.92ms | 2.64ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 14.59ms | 2.81ms | 0.2× | 1.6% | PASS |
| file_reads | `groupby_scan` | 31.11ms | 16.18ms | 0.5× | 1.0% | PASS |
| file_reads | `index_join` | 9.46ms | 3.90ms | 0.4× | 2.0% | PASS |
| file_reads | `index_join_scan` | 4.13ms | 2.08ms | 0.5× | 1.8% | PASS |
| file_reads | `types_table_scan` | 1.09s | 147.75ms | 0.1× | 2.1% | PASS |
| file_reads | `table_scan` | 1.18s | 165.05ms | 0.1× | 1.1% | PASS |
| file_reads | `oltp_read_only` | 197.61ms | 69.35ms | 0.4× | 1.8% | PASS |
| file_writes | `oltp_bulk_insert` | 191.56ms | 83.34ms | 0.4× | 1.6% | PASS |
| file_writes | `oltp_insert` | 22.52ms | 10.40ms | 0.5× | 2.6% | PASS |
| file_writes | `oltp_update_index` | 78.10ms | 46.14ms | 0.6× | 2.2% | PASS |
| file_writes | `oltp_update_non_index` | 58.45ms | 28.81ms | 0.5× | 2.9% | PASS |
| file_writes | `oltp_delete_insert` | 69.79ms | 36.42ms | 0.5× | 3.4% | PASS |
| file_writes | `oltp_write_only` | 46.13ms | 22.88ms | 0.5× | 2.7% | PASS |
| file_writes | `types_delete_insert` | 41.09ms | 20.63ms | 0.5× | 2.2% | PASS |
| file_writes | `oltp_read_write` | 94.77ms | 48.99ms | 0.5× | 2.8% | PASS |
| ac_reads | `oltp_point_select` | 45.41ms | 21.77ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_range_select` | 12.79ms | 7.92ms | 0.6× | 2.8% | PASS |
| ac_reads | `oltp_sum_range` | 12.38ms | 3.87ms | 0.3× | 3.5% | PASS |
| ac_reads | `oltp_order_range` | 3.01ms | 1.66ms | 0.6× | 3.7% | PASS |
| ac_reads | `oltp_distinct_range` | 4.08ms | 2.38ms | 0.6× | 3.2% | PASS |
| ac_reads | `oltp_index_scan` | 6.51ms | 3.21ms | 0.5× | 2.2% | PASS |
| ac_reads | `select_random_points` | 16.05ms | 7.29ms | 0.5× | 4.6% | PASS |
| ac_reads | `select_random_ranges` | 6.88ms | 2.66ms | 0.4× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 10.36ms | 2.85ms | 0.3× | 1.2% | PASS |
| ac_reads | `groupby_scan` | 30.75ms | 16.28ms | 0.5× | 1.1% | PASS |
| ac_reads | `index_join` | 7.48ms | 3.96ms | 0.5× | 2.5% | PASS |
| ac_reads | `index_join_scan` | 3.72ms | 2.11ms | 0.6× | 2.5% | PASS |
| ac_reads | `types_table_scan` | 1.09s | 148.23ms | 0.1× | 1.5% | PASS |
| ac_reads | `table_scan` | 1.27s | 168.31ms | 0.1× | 0.8% | PASS |
| ac_reads | `oltp_read_only` | 137.77ms | 70.47ms | 0.5× | 2.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 22.02ms | 28.22ms | 1.3× | 6.1% | PASS |
| ac_writes | `oltp_insert_ac` | 24.32ms | 34.52ms | 1.4× | 8.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.90ms | 42.29ms | 1.6× | 6.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.99ms | 32.20ms | 1.4× | 6.6% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 25.25ms | 39.00ms | 1.5× | 7.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 25.95ms | 37.84ms | 1.5× | 6.5% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.53ms | 34.02ms | 1.6× | 5.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 31.48ms | 42.44ms | 1.3× | 9.8% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 37.88ms | 11.04ms | 0.3× | 2.5% | PASS |
| mem_reads | `oltp_range_select` | 17.16ms | 8.23ms | 0.5× | 1.6% | PASS |
| mem_reads | `oltp_sum_range` | 15.69ms | 3.72ms | 0.2× | 1.4% | PASS |
| mem_reads | `oltp_order_range` | 3.34ms | 1.59ms | 0.5× | 2.8% | PASS |
| mem_reads | `oltp_distinct_range` | 4.44ms | 2.31ms | 0.5× | 1.5% | PASS |
| mem_reads | `oltp_index_scan` | 4.10ms | 2.13ms | 0.5× | 2.0% | PASS |
| mem_reads | `select_random_points` | 23.75ms | 10.97ms | 0.5× | 2.7% | PASS |
| mem_reads | `select_random_ranges` | 6.96ms | 1.79ms | 0.3× | 1.1% | PASS |
| mem_reads | `covering_index_scan` | 7.97ms | 1.72ms | 0.2× | 3.5% | PASS |
| mem_reads | `groupby_scan` | 35.12ms | 17.25ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 10.62ms | 3.94ms | 0.4× | 3.0% | PASS |
| mem_reads | `index_join_scan` | 3.79ms | 2.55ms | 0.7× | 1.2% | PASS |
| mem_reads | `types_table_scan` | 1.23s | 163.93ms | 0.1× | 1.4% | PASS |
| mem_reads | `table_scan` | 1.39s | 188.44ms | 0.1× | 2.6% | PASS |
| mem_reads | `oltp_read_only` | 147.57ms | 60.54ms | 0.4× | 2.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 240.93ms | 106.53ms | 0.4× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 18.26ms | 14.36ms | 0.8× | 1.1% | PASS |
| mem_writes | `oltp_update_index` | 69.67ms | 55.34ms | 0.8× | 1.6% | PASS |
| mem_writes | `oltp_update_non_index` | 51.25ms | 32.61ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_delete_insert` | 56.74ms | 39.28ms | 0.7× | 1.1% | PASS |
| mem_writes | `oltp_write_only` | 29.53ms | 24.37ms | 0.8× | 0.9% | PASS |
| mem_writes | `types_delete_insert` | 41.04ms | 22.41ms | 0.5× | 1.7% | PASS |
| mem_writes | `oltp_read_write` | 105.58ms | 61.48ms | 0.6× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 105.20ms | 25.22ms | 0.2× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 24.71ms | 9.71ms | 0.4× | 1.9% | PASS |
| file_reads | `oltp_sum_range` | 23.33ms | 5.22ms | 0.2× | 1.9% | PASS |
| file_reads | `oltp_order_range` | 4.27ms | 1.74ms | 0.4× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 5.44ms | 2.52ms | 0.5× | 2.1% | PASS |
| file_reads | `oltp_index_scan` | 11.18ms | 3.67ms | 0.3× | 1.1% | PASS |
| file_reads | `select_random_points` | 32.28ms | 12.49ms | 0.4× | 2.7% | PASS |
| file_reads | `select_random_ranges` | 14.12ms | 3.28ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 15.34ms | 3.34ms | 0.2× | 1.3% | PASS |
| file_reads | `groupby_scan` | 36.51ms | 17.57ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 15.40ms | 5.14ms | 0.3× | 2.1% | PASS |
| file_reads | `index_join_scan` | 4.80ms | 2.75ms | 0.6× | 1.9% | PASS |
| file_reads | `types_table_scan` | 1.22s | 165.73ms | 0.1× | 2.2% | PASS |
| file_reads | `table_scan` | 1.39s | 204.50ms | 0.1× | 3.6% | PASS |
| file_reads | `oltp_read_only` | 243.21ms | 80.27ms | 0.3× | 1.4% | PASS |
| file_writes | `oltp_bulk_insert` | 268.49ms | 126.67ms | 0.5× | 1.4% | PASS |
| file_writes | `oltp_insert` | 26.14ms | 16.14ms | 0.6× | 2.5% | PASS |
| file_writes | `oltp_update_index` | 129.62ms | 65.79ms | 0.5× | 5.8% | PASS |
| file_writes | `oltp_update_non_index` | 117.81ms | 40.22ms | 0.3× | 10.1% | PASS |
| file_writes | `oltp_delete_insert` | 97.96ms | 47.80ms | 0.5× | 1.9% | PASS |
| file_writes | `oltp_write_only` | 86.02ms | 31.41ms | 0.4× | 13.3% | PASS |
| file_writes | `types_delete_insert` | 74.76ms | 30.21ms | 0.4× | 2.6% | PASS |
| file_writes | `oltp_read_write` | 172.78ms | 69.65ms | 0.4× | 6.3% | PASS |
| ac_reads | `oltp_point_select` | 60.10ms | 25.26ms | 0.4× | 2.1% | PASS |
| ac_reads | `oltp_range_select` | 20.26ms | 9.70ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 18.71ms | 5.17ms | 0.3× | 1.7% | PASS |
| ac_reads | `oltp_order_range` | 3.92ms | 1.85ms | 0.5× | 2.9% | PASS |
| ac_reads | `oltp_distinct_range` | 4.88ms | 2.47ms | 0.5× | 2.4% | PASS |
| ac_reads | `oltp_index_scan` | 6.82ms | 3.67ms | 0.5× | 1.6% | PASS |
| ac_reads | `select_random_points` | 26.41ms | 12.40ms | 0.5× | 1.8% | PASS |
| ac_reads | `select_random_ranges` | 9.60ms | 3.27ms | 0.3× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 10.86ms | 3.36ms | 0.3× | 1.4% | PASS |
| ac_reads | `groupby_scan` | 35.91ms | 17.59ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 12.99ms | 5.11ms | 0.4× | 2.8% | PASS |
| ac_reads | `index_join_scan` | 4.39ms | 2.77ms | 0.6× | 1.9% | PASS |
| ac_reads | `types_table_scan` | 1.10s | 160.66ms | 0.1× | 2.4% | PASS |
| ac_reads | `table_scan` | 1.28s | 186.43ms | 0.1× | 2.0% | PASS |
| ac_reads | `oltp_read_only` | 175.82ms | 80.17ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 22.45ms | 25.90ms | 1.2× | 7.3% | PASS |
| ac_writes | `oltp_insert_ac` | 26.54ms | 34.27ms | 1.3× | 7.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.04ms | 42.65ms | 1.6× | 3.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.59ms | 31.03ms | 1.4× | 7.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 27.10ms | 41.52ms | 1.5× | 7.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 25.91ms | 39.61ms | 1.5× | 5.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 23.08ms | 33.99ms | 1.5× | 4.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 31.61ms | 42.82ms | 1.4× | 4.7% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 31.09ms | 9.45ms | 0.3× | 1.9% | PASS |
| mem_reads | `oltp_range_select` | 15.24ms | 7.12ms | 0.5× | 1.6% | PASS |
| mem_reads | `oltp_sum_range` | 13.37ms | 3.57ms | 0.3× | 1.8% | PASS |
| mem_reads | `oltp_order_range` | 3.02ms | 1.31ms | 0.4× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.78ms | 1.85ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 3.37ms | 2.08ms | 0.6× | 2.2% | PASS |
| mem_reads | `select_random_points` | 18.61ms | 9.29ms | 0.5× | 2.4% | PASS |
| mem_reads | `select_random_ranges` | 5.68ms | 1.60ms | 0.3× | 1.2% | PASS |
| mem_reads | `covering_index_scan` | 6.16ms | 1.67ms | 0.3× | 2.7% | PASS |
| mem_reads | `groupby_scan` | 30.06ms | 13.38ms | 0.4× | 0.8% | PASS |
| mem_reads | `index_join` | 9.13ms | 3.82ms | 0.4× | 3.9% | PASS |
| mem_reads | `index_join_scan` | 3.17ms | 2.72ms | 0.9× | 2.0% | PASS |
| mem_reads | `types_table_scan` | 947.85ms | 133.49ms | 0.1× | 1.0% | PASS |
| mem_reads | `table_scan` | 1.12s | 176.32ms | 0.2× | 6.2% | PASS |
| mem_reads | `oltp_read_only` | 127.73ms | 50.02ms | 0.4× | 2.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 187.78ms | 80.28ms | 0.4× | 0.8% | PASS |
| mem_writes | `oltp_insert` | 14.98ms | 11.41ms | 0.8× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 57.51ms | 45.04ms | 0.8× | 3.5% | PASS |
| mem_writes | `oltp_update_non_index` | 44.67ms | 26.41ms | 0.6× | 3.4% | PASS |
| mem_writes | `oltp_delete_insert` | 47.64ms | 32.21ms | 0.7× | 3.0% | PASS |
| mem_writes | `oltp_write_only` | 25.42ms | 19.97ms | 0.8× | 3.3% | PASS |
| mem_writes | `types_delete_insert` | 32.83ms | 17.83ms | 0.5× | 3.4% | PASS |
| mem_writes | `oltp_read_write` | 87.68ms | 49.33ms | 0.6× | 3.3% | PASS |
| file_reads | `oltp_point_select` | 94.48ms | 23.43ms | 0.2× | 1.3% | PASS |
| file_reads | `oltp_range_select` | 21.99ms | 8.56ms | 0.4× | 2.5% | PASS |
| file_reads | `oltp_sum_range` | 19.75ms | 5.08ms | 0.3× | 2.5% | PASS |
| file_reads | `oltp_order_range` | 3.69ms | 1.49ms | 0.4× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 4.47ms | 2.05ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_index_scan` | 9.85ms | 3.67ms | 0.4× | 1.6% | PASS |
| file_reads | `select_random_points` | 25.03ms | 10.80ms | 0.4× | 4.2% | PASS |
| file_reads | `select_random_ranges` | 12.01ms | 3.08ms | 0.3× | 1.2% | PASS |
| file_reads | `covering_index_scan` | 12.82ms | 3.29ms | 0.3× | 1.2% | PASS |
| file_reads | `groupby_scan` | 31.00ms | 13.71ms | 0.4× | 1.2% | PASS |
| file_reads | `index_join` | 13.38ms | 5.11ms | 0.4× | 1.8% | PASS |
| file_reads | `index_join_scan` | 4.04ms | 2.95ms | 0.7× | 2.4% | PASS |
| file_reads | `types_table_scan` | 971.00ms | 137.04ms | 0.1× | 3.6% | PASS |
| file_reads | `table_scan` | 1.02s | 157.23ms | 0.2× | 3.3% | PASS |
| file_reads | `oltp_read_only` | 206.57ms | 69.34ms | 0.3× | 1.4% | PASS |
| file_writes | `oltp_bulk_insert` | 276.36ms | 145.98ms | 0.5× | 11.6% | PASS |
| file_writes | `oltp_insert` | 29.85ms | 31.45ms | 1.1× | 36.6% | PASS |
| file_writes | `oltp_update_index` | 179.10ms | 123.19ms | 0.7× | 9.3% | PASS |
| file_writes | `oltp_update_non_index` | 158.95ms | 94.45ms | 0.6× | 28.6% | PASS |
| file_writes | `oltp_delete_insert` | 185.83ms | 97.41ms | 0.5× | 17.5% | PASS |
| file_writes | `oltp_write_only` | 120.27ms | 67.62ms | 0.6× | 19.0% | PASS |
| file_writes | `types_delete_insert` | 132.01ms | 59.09ms | 0.4× | 20.5% | PASS |
| file_writes | `oltp_read_write` | 190.88ms | 105.88ms | 0.6× | 20.7% | PASS |
| ac_reads | `oltp_point_select` | 52.47ms | 23.66ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_range_select` | 17.81ms | 8.61ms | 0.5× | 1.9% | PASS |
| ac_reads | `oltp_sum_range` | 16.11ms | 5.26ms | 0.3× | 2.0% | PASS |
| ac_reads | `oltp_order_range` | 3.34ms | 1.50ms | 0.4× | 1.0% | PASS |
| ac_reads | `oltp_distinct_range` | 4.07ms | 2.04ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_index_scan` | 5.74ms | 3.61ms | 0.6× | 0.9% | PASS |
| ac_reads | `select_random_points` | 20.05ms | 10.47ms | 0.5× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 7.94ms | 3.08ms | 0.4× | 1.0% | PASS |
| ac_reads | `covering_index_scan` | 8.65ms | 3.30ms | 0.4× | 1.0% | PASS |
| ac_reads | `groupby_scan` | 30.21ms | 13.59ms | 0.4× | 0.6% | PASS |
| ac_reads | `index_join` | 10.81ms | 4.93ms | 0.5× | 1.8% | PASS |
| ac_reads | `index_join_scan` | 3.56ms | 2.81ms | 0.8× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 873.91ms | 132.58ms | 0.2× | 1.8% | PASS |
| ac_reads | `table_scan` | 1.09s | 166.50ms | 0.2× | 3.6% | PASS |
| ac_reads | `oltp_read_only` | 141.80ms | 67.50ms | 0.5× | 2.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 36.57ms | 57.83ms | 1.6× | 50.4% | PASS |
| ac_writes | `oltp_insert_ac` | 44.96ms | 67.74ms | 1.5× | 51.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 42.00ms | 88.51ms | 2.1× | 38.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 41.85ms | 63.92ms | 1.5× | 42.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 38.71ms | 57.44ms | 1.5× | 39.7% | PASS |
| ac_writes | `oltp_write_only_ac` | 75.56ms | 80.77ms | 1.1× | 61.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 57.01ms | 62.30ms | 1.1× | 50.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 60.43ms | 75.01ms | 1.2× | 41.9% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 29.49ms | 9.64ms | 0.3× | 1.5% | PASS |
| mem_reads | `oltp_range_select` | 16.62ms | 11.27ms | 0.7× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 15.79ms | 3.15ms | 0.2× | 1.3% | PASS |
| mem_reads | `oltp_order_range` | 3.21ms | 1.85ms | 0.6× | 2.0% | PASS |
| mem_reads | `oltp_distinct_range` | 3.93ms | 2.48ms | 0.6× | 3.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.96ms | 1.92ms | 0.5× | 2.4% | PASS |
| mem_reads | `select_random_points` | 25.31ms | 9.86ms | 0.4× | 2.0% | PASS |
| mem_reads | `select_random_ranges` | 6.55ms | 1.39ms | 0.2× | 1.7% | PASS |
| mem_reads | `covering_index_scan` | 6.49ms | 1.38ms | 0.2× | 1.5% | PASS |
| mem_reads | `groupby_scan` | 32.20ms | 18.56ms | 0.6× | 0.6% | PASS |
| mem_reads | `index_join` | 6.86ms | 3.97ms | 0.6× | 1.4% | PASS |
| mem_reads | `index_join_scan` | 3.29ms | 2.37ms | 0.7× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 986.55ms | 168.51ms | 0.2× | 0.8% | PASS |
| mem_reads | `table_scan` | 1.17s | 188.09ms | 0.2× | 1.0% | PASS |
| mem_reads | `oltp_read_only` | 132.63ms | 65.46ms | 0.5× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 213.28ms | 76.45ms | 0.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 16.58ms | 9.52ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 59.19ms | 40.17ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 43.31ms | 22.69ms | 0.5× | 1.3% | PASS |
| mem_writes | `oltp_delete_insert` | 43.40ms | 28.49ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 22.84ms | 16.41ms | 0.7× | 1.9% | PASS |
| mem_writes | `types_delete_insert` | 27.71ms | 18.79ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_read_write` | 86.44ms | 53.56ms | 0.6× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 55.99ms | 14.82ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 19.33ms | 11.92ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_sum_range` | 18.56ms | 3.76ms | 0.2× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 3.54ms | 1.91ms | 0.5× | 2.7% | PASS |
| file_reads | `oltp_distinct_range` | 4.32ms | 2.60ms | 0.6× | 3.7% | PASS |
| file_reads | `oltp_index_scan` | 6.71ms | 2.56ms | 0.4× | 1.6% | PASS |
| file_reads | `select_random_points` | 28.41ms | 10.54ms | 0.4× | 1.7% | PASS |
| file_reads | `select_random_ranges` | 9.51ms | 1.99ms | 0.2× | 1.2% | PASS |
| file_reads | `covering_index_scan` | 9.39ms | 2.01ms | 0.2× | 1.6% | PASS |
| file_reads | `groupby_scan` | 32.55ms | 18.67ms | 0.6× | 0.5% | PASS |
| file_reads | `index_join` | 8.62ms | 4.41ms | 0.5× | 1.2% | PASS |
| file_reads | `index_join_scan` | 3.71ms | 2.48ms | 0.7× | 1.4% | PASS |
| file_reads | `types_table_scan` | 968.21ms | 169.37ms | 0.2× | 1.0% | PASS |
| file_reads | `table_scan` | 1.16s | 188.40ms | 0.2× | 1.8% | PASS |
| file_reads | `oltp_read_only` | 171.87ms | 73.10ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 226.90ms | 89.89ms | 0.4× | 1.0% | PASS |
| file_writes | `oltp_insert` | 21.37ms | 11.74ms | 0.5× | 2.3% | PASS |
| file_writes | `oltp_update_index` | 77.24ms | 48.85ms | 0.6× | 1.4% | PASS |
| file_writes | `oltp_update_non_index` | 59.39ms | 29.68ms | 0.5× | 1.4% | PASS |
| file_writes | `oltp_delete_insert` | 59.21ms | 36.11ms | 0.6× | 1.4% | PASS |
| file_writes | `oltp_write_only` | 36.78ms | 23.08ms | 0.6× | 2.4% | PASS |
| file_writes | `types_delete_insert` | 37.86ms | 24.75ms | 0.7× | 1.7% | PASS |
| file_writes | `oltp_read_write` | 101.03ms | 59.82ms | 0.6× | 1.5% | PASS |
| ac_reads | `oltp_point_select` | 38.29ms | 14.87ms | 0.4× | 1.6% | PASS |
| ac_reads | `oltp_range_select` | 17.62ms | 11.88ms | 0.7× | 1.0% | PASS |
| ac_reads | `oltp_sum_range` | 16.76ms | 3.76ms | 0.2× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 3.38ms | 1.91ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_distinct_range` | 4.13ms | 2.58ms | 0.6× | 3.2% | PASS |
| ac_reads | `oltp_index_scan` | 5.12ms | 2.57ms | 0.5× | 1.4% | PASS |
| ac_reads | `select_random_points` | 26.41ms | 10.53ms | 0.4× | 1.1% | PASS |
| ac_reads | `select_random_ranges` | 7.67ms | 1.99ms | 0.3× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 7.68ms | 2.02ms | 0.3× | 1.5% | PASS |
| ac_reads | `groupby_scan` | 32.47ms | 18.69ms | 0.6× | 0.7% | PASS |
| ac_reads | `index_join` | 7.76ms | 4.41ms | 0.6× | 1.1% | PASS |
| ac_reads | `index_join_scan` | 3.56ms | 2.48ms | 0.7× | 1.5% | PASS |
| ac_reads | `types_table_scan` | 963.38ms | 169.03ms | 0.2× | 0.7% | PASS |
| ac_reads | `table_scan` | 1.15s | 188.15ms | 0.2× | 1.2% | PASS |
| ac_reads | `oltp_read_only` | 145.81ms | 72.93ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 16.83ms | 19.82ms | 1.2× | 6.5% | PASS |
| ac_writes | `oltp_insert_ac` | 17.61ms | 25.99ms | 1.5× | 7.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 18.98ms | 32.15ms | 1.7× | 5.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 16.06ms | 21.85ms | 1.4× | 4.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 16.98ms | 27.87ms | 1.6× | 6.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 16.79ms | 26.76ms | 1.6× | 5.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 15.98ms | 24.15ms | 1.5× | 8.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 21.61ms | 30.09ms | 1.4× | 3.9% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 15s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,514 | 1,571 | 1.04× | 2,355 | 2,119 | 0.90× |
| `orm` | 64 | 54 | 0.84× | 214 | 95 | 0.44× |
| `cte` | 56 | 49 | 0.88× | 49 | 49 | 1.00× |
| `json` | 297 | 221 | 0.74× | 1,272 | 950 | 0.75× |
| `fp` | 27 | 27 | 1.00× | 26 | 29 | 1.12× |
| `parsenumber` | 11 | 1 | 0.09× | 11 | 1 | 0.09× |
| `orindex` | 208 | 201 | 0.97× | 209 | 199 | 0.95× |
| `star` | 16 | 18 | 1.12× | 19 | 26 | 1.37× |
| `app` | 36 | 20 | 0.56× | 101 | 115 | 1.14× |
| **TOTAL** | **2,229** | **2,162** | **0.97×** | **4,256** | **3,583** | **0.84×** |

## Version-control latency

Wall time: 5m 1s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 16.89ms | 22.00ms | 76.8% | 2.2% | PASS |
| `status_dirty_many_tables` | 17.89ms | 24.00ms | 74.5% | 1.4% | PASS |
| `diff_regular_working_one_table` | 17.86ms | 23.00ms | 77.7% | 2.8% | PASS |
| `diff_regular_working_many_tables` | 19.11ms | 23.00ms | 83.1% | 4.9% | PASS |
| `diff_stat_working_many_tables` | 18.69ms | 23.00ms | 81.3% | 4.2% | PASS |
| `diff_schema_working_many_tables` | 19.70ms | 24.00ms | 82.1% | 3.4% | PASS |
| `branch_list_many_branches` | 17.28ms | 21.00ms | 82.3% | 2.2% | PASS |
| `branch_create_delete` | 21.59ms | 28.00ms | 77.1% | 2.8% | PASS |
| `at_literal_deep_history` | 17.38ms | 21.00ms | 82.8% | 1.3% | PASS |
| `diff_literal_deep_history` | 17.55ms | 21.00ms | 83.6% | 2.0% | PASS |
| `history_literal_deep_history` | 18.52ms | 22.00ms | 84.2% | 1.6% | PASS |
| `checkout_branch_clean` | 19.33ms | 22.00ms | 87.9% | 3.1% | PASS |
| `merge_data_no_conflicts` | 19.68ms | 25.00ms | 78.7% | 2.0% | PASS |
| `merge_data_secondary_index` | 228.52ms | 300.00ms | 76.2% | 0.7% | PASS |
| `merge_schema_no_conflicts` | 16.29ms | 21.00ms | 77.6% | 2.2% | PASS |
| `merge_data_conflicts` | 21.05ms | 26.00ms | 80.9% | 1.7% | PASS |
| `merge_data_conflicts_with_resolve` | 22.33ms | 29.00ms | 77.0% | 1.3% | PASS |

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

candidate: 18c43a7.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 397.385 | 391.120–532.178 | 32.398 | 251.65 | 107967242 |
| push_initial | candidate | 520.776 | 512.632–575.533 | 162.125 | 192.02 | 107956976 |
| clone_initial | candidate | 679.229 | 664.931–684.308 | 162.433 | 147.23 | 108474990 |
| push_noop | candidate | 0.542 | 0.532–0.583 | 0.242 | — | 0 |
| fetch_noop | candidate | 0.086 | 0.081–0.105 | 0.088 | — | 0 |
| push_incremental | candidate | 50.755 | 45.281–59.712 | 30.050 | 19.70 | 7909775 |
| fetch_incremental | candidate | 54.293 | 46.512–56.883 | 35.389 | 18.42 | 7910084 |
| pull_fast_forward | candidate | 56.032 | 53.459–58.718 | 36.928 | 17.85 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.76 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.77 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.00 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.00 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.00 | 9.909 | 7.910 | 679 | 124 |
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

candidate: 18c43a7.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2655.842 | 2635.678–2658.278 | 365.701 | 376.53 | 1079662637 |
| push_initial | candidate | 3660.147 | 3648.773–3707.955 | 1548.800 | 273.21 | 1079566479 |
| clone_initial | candidate | 2626.078 | 2617.049–2640.290 | 1624.612 | 380.80 | 1102407281 |
| push_noop | candidate | 0.618 | 0.602–0.766 | 0.219 | — | 0 |
| fetch_noop | candidate | 0.075 | 0.073–0.105 | 0.076 | — | 0 |
| push_incremental | candidate | 154.670 | 152.690–155.374 | 150.537 | 6.47 | 15821583 |
| fetch_incremental | candidate | 301.562 | 290.571–329.848 | 296.124 | 3.32 | 15822093 |
| pull_fast_forward | candidate | 326.575 | 324.302–358.635 | 321.442 | 3.06 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 139.19 | 1102.748 | 1079.567 | 23203 | 16530 |
| clone_initial | candidate | 143.89 | 1102.779 | 1103.453 | 23260 | 16950 |
| push_noop | candidate | 49.84 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.84 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.66 | 31.094 | 15.822 | 4150 | 245 |
| fetch_incremental | candidate | 49.84 | 42.302 | 15.822 | 6042 | 245 |
| pull_fast_forward | candidate | 49.84 | 42.305 | 16.868 | 6058 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
