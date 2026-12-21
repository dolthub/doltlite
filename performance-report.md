# DoltLite Performance Report

> Nightly result: **FAIL**
>
> Generated: 2026-12-21 10:55 UTC
>
> Commit: [`a7b49686752777009614dc90c2c4d59af1826a1d`](https://github.com/dolthub/doltlite/commit/a7b49686752777009614dc90c2c4d59af1826a1d)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/50770773789)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.41× | 1.6% | **PASS** |
| Writes | 0.64× | 1.4% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.36× | 1.4% | **PASS** |
| Writes | 0.53× | 2.5% | **PASS** |
| Autocommit writes | 1.48× | 4.4% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.41× | 0.41× | +0.6% (+0.00×) | **PASS** |
| In-memory Writes | 0.63× | 0.64× | +2.1% (+0.01×) | **PASS** |
| Worst workload (`oltp_write_only`) | 0.75× | 0.79× | +6.2% (+0.05×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.45× | 2.0% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.37× | 2.7% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.43× | 1.3% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.40× | 1.3% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.65× | 1.8% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.66× | 1.6% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.68× | 1.1% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.59× | 1.2% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.37× | 1.7% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.33× | 1.5% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.39× | 1.1% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.35× | 1.5% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.54× | 4.1% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.46× | 4.1% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.63× | 2.6% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.50× | 1.4% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.50× | 2.2% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.40× | 1.9% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.44× | 1.2% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.44× | 1.1% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.38× | 3.4% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.41× | 5.1% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.67× | 4.5% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.44× | 4.5% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 16.01ms | 6.91ms | 0.4× | 1.7% | PASS |
| mem_reads | `oltp_range_select` | 6.79ms | 4.18ms | 0.6× | 2.2% | PASS |
| mem_reads | `oltp_sum_range` | 6.50ms | 2.45ms | 0.4× | 2.2% | PASS |
| mem_reads | `oltp_order_range` | 1.77ms | 931µs | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 2.29ms | 1.27ms | 0.6× | 1.5% | PASS |
| mem_reads | `oltp_index_scan` | 2.59ms | 1.49ms | 0.6× | 4.6% | PASS |
| mem_reads | `select_random_points` | 9.82ms | 5.64ms | 0.6× | 4.0% | PASS |
| mem_reads | `select_random_ranges` | 3.02ms | 1.04ms | 0.3× | 1.8% | PASS |
| mem_reads | `covering_index_scan` | 4.18ms | 950µs | 0.2× | 6.3% | PASS |
| mem_reads | `groupby_scan` | 18.03ms | 8.62ms | 0.5× | 1.6% | PASS |
| mem_reads | `index_join` | 3.68ms | 2.34ms | 0.6× | 3.0% | PASS |
| mem_reads | `index_join_scan` | 2.44ms | 1.71ms | 0.7× | 3.1% | PASS |
| mem_reads | `types_table_scan` | 690.72ms | 92.17ms | 0.1× | 1.2% | PASS |
| mem_reads | `table_scan` | 771.15ms | 102.06ms | 0.1× | 1.4% | PASS |
| mem_reads | `oltp_read_only` | 60.05ms | 29.29ms | 0.5× | 2.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 112.22ms | 40.32ms | 0.4× | 1.2% | PASS |
| mem_writes | `oltp_insert` | 9.78ms | 5.58ms | 0.6× | 1.7% | PASS |
| mem_writes | `oltp_update_index` | 36.93ms | 29.18ms | 0.8× | 2.6% | PASS |
| mem_writes | `oltp_update_non_index` | 26.40ms | 17.64ms | 0.7× | 2.7% | PASS |
| mem_writes | `oltp_delete_insert` | 32.00ms | 21.76ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 16.05ms | 12.79ms | 0.8× | 1.9% | PASS |
| mem_writes | `types_delete_insert` | 17.95ms | 10.73ms | 0.6× | 1.8% | PASS |
| mem_writes | `oltp_read_write` | 37.90ms | 27.32ms | 0.7× | 1.8% | PASS |
| file_reads | `oltp_point_select` | 66.82ms | 18.98ms | 0.3× | 1.7% | PASS |
| file_reads | `oltp_range_select` | 11.98ms | 5.47ms | 0.5× | 2.5% | PASS |
| file_reads | `oltp_sum_range` | 11.25ms | 3.49ms | 0.3× | 1.6% | PASS |
| file_reads | `oltp_order_range` | 2.27ms | 1.08ms | 0.5× | 2.1% | PASS |
| file_reads | `oltp_distinct_range` | 2.81ms | 1.42ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 7.99ms | 2.76ms | 0.3× | 1.9% | PASS |
| file_reads | `select_random_points` | 14.81ms | 7.08ms | 0.5× | 3.2% | PASS |
| file_reads | `select_random_ranges` | 8.30ms | 2.32ms | 0.3× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 10.05ms | 2.46ms | 0.2× | 2.8% | PASS |
| file_reads | `groupby_scan` | 19.21ms | 9.25ms | 0.5× | 1.1% | PASS |
| file_reads | `index_join` | 7.34ms | 3.56ms | 0.5× | 4.6% | PASS |
| file_reads | `index_join_scan` | 3.11ms | 1.92ms | 0.6× | 4.5% | PASS |
| file_reads | `types_table_scan` | 698.10ms | 93.91ms | 0.1× | 1.1% | PASS |
| file_reads | `table_scan` | 785.69ms | 102.67ms | 0.1× | 1.2% | PASS |
| file_reads | `oltp_read_only` | 134.53ms | 47.14ms | 0.4× | 1.4% | PASS |
| file_writes | `oltp_bulk_insert` | 150.14ms | 81.66ms | 0.5× | 5.3% | PASS |
| file_writes | `oltp_insert` | 19.75ms | 8.84ms | 0.4× | 10.6% | PASS |
| file_writes | `oltp_update_index` | 121.36ms | 78.43ms | 0.6× | 3.6% | PASS |
| file_writes | `oltp_update_non_index` | 100.81ms | 56.40ms | 0.6× | 5.9% | PASS |
| file_writes | `oltp_delete_insert` | 100.98ms | 59.51ms | 0.6× | 0.7% | PASS |
| file_writes | `oltp_write_only` | 80.74ms | 39.72ms | 0.5× | 1.2% | PASS |
| file_writes | `types_delete_insert` | 63.34ms | 30.09ms | 0.5× | 3.8% | PASS |
| file_writes | `oltp_read_write` | 105.90ms | 59.90ms | 0.6× | 4.3% | PASS |
| ac_reads | `oltp_point_select` | 31.99ms | 18.64ms | 0.6× | 1.7% | PASS |
| ac_reads | `oltp_range_select` | 8.08ms | 5.33ms | 0.7× | 2.3% | PASS |
| ac_reads | `oltp_sum_range` | 8.06ms | 3.58ms | 0.4× | 2.8% | PASS |
| ac_reads | `oltp_order_range` | 2.03ms | 1.11ms | 0.5× | 1.8% | PASS |
| ac_reads | `oltp_distinct_range` | 2.54ms | 1.43ms | 0.6× | 2.4% | PASS |
| ac_reads | `oltp_index_scan` | 4.51ms | 2.85ms | 0.6× | 2.7% | PASS |
| ac_reads | `select_random_points` | 10.73ms | 6.79ms | 0.6× | 3.3% | PASS |
| ac_reads | `select_random_ranges` | 4.76ms | 2.26ms | 0.5× | 2.2% | PASS |
| ac_reads | `covering_index_scan` | 6.02ms | 2.30ms | 0.4× | 1.8% | PASS |
| ac_reads | `groupby_scan` | 17.60ms | 8.69ms | 0.5× | 1.3% | PASS |
| ac_reads | `index_join` | 4.88ms | 3.07ms | 0.6× | 2.3% | PASS |
| ac_reads | `index_join_scan` | 2.75ms | 1.93ms | 0.7× | 2.5% | PASS |
| ac_reads | `types_table_scan` | 696.12ms | 94.15ms | 0.1× | 1.4% | PASS |
| ac_reads | `table_scan` | 809.84ms | 105.28ms | 0.1× | 1.6% | PASS |
| ac_reads | `oltp_read_only` | 86.09ms | 47.41ms | 0.6× | 2.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.11ms | 23.83ms | 1.1× | 3.4% | PASS |
| ac_writes | `oltp_insert_ac` | 22.44ms | 27.32ms | 1.2× | 5.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 23.52ms | 43.67ms | 1.9× | 4.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.94ms | 26.11ms | 1.2× | 3.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.86ms | 33.73ms | 1.5× | 3.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 22.71ms | 33.11ms | 1.5× | 2.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 20.96ms | 26.33ms | 1.3× | 4.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 25.34ms | 33.83ms | 1.3× | 2.6% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 37.15ms | 10.61ms | 0.3× | 3.5% | PASS |
| mem_reads | `oltp_range_select` | 17.15ms | 8.12ms | 0.5× | 2.7% | PASS |
| mem_reads | `oltp_sum_range` | 15.48ms | 3.55ms | 0.2× | 2.8% | PASS |
| mem_reads | `oltp_order_range` | 3.27ms | 1.53ms | 0.5× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 4.33ms | 2.23ms | 0.5× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.97ms | 1.96ms | 0.5× | 3.1% | PASS |
| mem_reads | `select_random_points` | 23.00ms | 10.56ms | 0.5× | 2.9% | PASS |
| mem_reads | `select_random_ranges` | 6.87ms | 1.74ms | 0.3× | 2.3% | PASS |
| mem_reads | `covering_index_scan` | 7.93ms | 1.66ms | 0.2× | 4.8% | PASS |
| mem_reads | `groupby_scan` | 34.71ms | 17.18ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join` | 10.75ms | 3.92ms | 0.4× | 2.5% | PASS |
| mem_reads | `index_join_scan` | 3.78ms | 2.50ms | 0.7× | 3.0% | PASS |
| mem_reads | `types_table_scan` | 1.17s | 158.93ms | 0.1× | 2.7% | PASS |
| mem_reads | `table_scan` | 1.33s | 186.52ms | 0.1× | 2.5% | PASS |
| mem_reads | `oltp_read_only` | 138.94ms | 58.78ms | 0.4× | 1.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 236.17ms | 102.55ms | 0.4× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 17.93ms | 13.87ms | 0.8× | 1.6% | PASS |
| mem_writes | `oltp_update_index` | 67.23ms | 53.15ms | 0.8× | 1.6% | PASS |
| mem_writes | `oltp_update_non_index` | 49.42ms | 31.10ms | 0.6× | 2.7% | PASS |
| mem_writes | `oltp_delete_insert` | 54.40ms | 37.62ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 28.04ms | 23.01ms | 0.8× | 1.3% | PASS |
| mem_writes | `types_delete_insert` | 39.76ms | 21.01ms | 0.5× | 1.7% | PASS |
| mem_writes | `oltp_read_write` | 99.68ms | 59.99ms | 0.6× | 2.3% | PASS |
| file_reads | `oltp_point_select` | 102.81ms | 24.32ms | 0.2× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 23.62ms | 9.54ms | 0.4× | 1.8% | PASS |
| file_reads | `oltp_sum_range` | 22.32ms | 4.92ms | 0.2× | 1.1% | PASS |
| file_reads | `oltp_order_range` | 4.10ms | 1.73ms | 0.4× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 5.16ms | 2.44ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 10.68ms | 3.57ms | 0.3× | 1.2% | PASS |
| file_reads | `select_random_points` | 30.85ms | 12.15ms | 0.4× | 1.8% | PASS |
| file_reads | `select_random_ranges` | 13.79ms | 3.17ms | 0.2× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 14.75ms | 3.24ms | 0.2× | 0.9% | PASS |
| file_reads | `groupby_scan` | 35.66ms | 17.35ms | 0.5× | 0.9% | PASS |
| file_reads | `index_join` | 14.89ms | 5.01ms | 0.3× | 2.5% | PASS |
| file_reads | `index_join_scan` | 4.78ms | 2.69ms | 0.6× | 2.0% | PASS |
| file_reads | `types_table_scan` | 1.13s | 160.18ms | 0.1× | 2.0% | PASS |
| file_reads | `table_scan` | 1.29s | 182.81ms | 0.1× | 2.6% | PASS |
| file_reads | `oltp_read_only` | 240.07ms | 79.37ms | 0.3× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 261.79ms | 121.88ms | 0.5× | 1.2% | PASS |
| file_writes | `oltp_insert` | 25.99ms | 16.00ms | 0.6× | 2.5% | PASS |
| file_writes | `oltp_update_index` | 126.04ms | 63.44ms | 0.5× | 9.9% | PASS |
| file_writes | `oltp_update_non_index` | 101.48ms | 39.20ms | 0.4× | 10.6% | PASS |
| file_writes | `oltp_delete_insert` | 97.68ms | 47.40ms | 0.5× | 2.5% | PASS |
| file_writes | `oltp_write_only` | 87.12ms | 31.42ms | 0.4× | 9.4% | PASS |
| file_writes | `types_delete_insert` | 72.97ms | 29.28ms | 0.4× | 2.0% | PASS |
| file_writes | `oltp_read_write` | 144.14ms | 67.28ms | 0.5× | 5.7% | PASS |
| ac_reads | `oltp_point_select` | 58.47ms | 24.37ms | 0.4× | 1.6% | PASS |
| ac_reads | `oltp_range_select` | 20.10ms | 9.57ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 18.16ms | 4.94ms | 0.3× | 1.5% | PASS |
| ac_reads | `oltp_order_range` | 3.71ms | 1.72ms | 0.5× | 2.3% | PASS |
| ac_reads | `oltp_distinct_range` | 4.73ms | 2.45ms | 0.5× | 2.3% | PASS |
| ac_reads | `oltp_index_scan` | 6.49ms | 3.59ms | 0.6× | 1.5% | PASS |
| ac_reads | `select_random_points` | 26.01ms | 12.05ms | 0.5× | 2.0% | PASS |
| ac_reads | `select_random_ranges` | 9.30ms | 3.18ms | 0.3× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 10.63ms | 3.25ms | 0.3× | 1.4% | PASS |
| ac_reads | `groupby_scan` | 35.33ms | 17.37ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 12.85ms | 5.08ms | 0.4× | 2.3% | PASS |
| ac_reads | `index_join_scan` | 4.35ms | 2.71ms | 0.6× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 1.21s | 166.49ms | 0.1× | 3.1% | PASS |
| ac_reads | `table_scan` | 1.42s | 205.37ms | 0.1× | 4.0% | PASS |
| ac_reads | `oltp_read_only` | 179.45ms | 79.95ms | 0.4× | 1.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 23.85ms | 27.50ms | 1.2× | 6.9% | PASS |
| ac_writes | `oltp_insert_ac` | 27.61ms | 36.05ms | 1.3× | 6.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 28.47ms | 44.75ms | 1.6× | 4.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.87ms | 31.30ms | 1.4× | 7.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 26.22ms | 41.16ms | 1.6× | 4.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 25.43ms | 38.56ms | 1.5× | 4.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 24.59ms | 34.20ms | 1.4× | 5.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 32.59ms | 44.78ms | 1.4× | 3.7% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 34.11ms | 10.32ms | 0.3× | 0.8% | PASS |
| mem_reads | `oltp_range_select` | 14.40ms | 7.43ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_sum_range` | 14.03ms | 3.92ms | 0.3× | 1.3% | PASS |
| mem_reads | `oltp_order_range` | 3.00ms | 1.44ms | 0.5× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 3.91ms | 2.10ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_index_scan` | 3.73ms | 2.33ms | 0.6× | 2.1% | PASS |
| mem_reads | `select_random_points` | 21.69ms | 11.55ms | 0.5× | 1.3% | PASS |
| mem_reads | `select_random_ranges` | 5.80ms | 1.73ms | 0.3× | 2.3% | PASS |
| mem_reads | `covering_index_scan` | 6.81ms | 1.78ms | 0.3× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 32.85ms | 15.33ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 10.89ms | 4.81ms | 0.4× | 1.1% | PASS |
| mem_reads | `index_join_scan` | 3.25ms | 3.02ms | 0.9× | 1.3% | PASS |
| mem_reads | `types_table_scan` | 1.11s | 171.25ms | 0.2× | 0.7% | PASS |
| mem_reads | `table_scan` | 1.29s | 195.43ms | 0.2× | 0.8% | PASS |
| mem_reads | `oltp_read_only` | 130.09ms | 57.38ms | 0.4× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 197.34ms | 83.20ms | 0.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 15.91ms | 11.48ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 60.77ms | 50.71ms | 0.8× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 44.00ms | 28.14ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 48.87ms | 34.43ms | 0.7× | 0.6% | PASS |
| mem_writes | `oltp_write_only` | 25.39ms | 21.00ms | 0.8× | 1.0% | PASS |
| mem_writes | `types_delete_insert` | 34.28ms | 20.80ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 87.59ms | 56.69ms | 0.6× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 61.13ms | 15.93ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 17.26ms | 8.19ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 16.94ms | 4.62ms | 0.3× | 1.2% | PASS |
| file_reads | `oltp_order_range` | 3.39ms | 1.56ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_distinct_range` | 4.30ms | 2.23ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 6.79ms | 3.01ms | 0.4× | 1.0% | PASS |
| file_reads | `select_random_points` | 25.71ms | 12.34ms | 0.5× | 1.3% | PASS |
| file_reads | `select_random_ranges` | 8.94ms | 2.35ms | 0.3× | 1.4% | PASS |
| file_reads | `covering_index_scan` | 9.89ms | 2.43ms | 0.2× | 1.1% | PASS |
| file_reads | `groupby_scan` | 33.43ms | 15.64ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 13.36ms | 5.37ms | 0.4× | 1.3% | PASS |
| file_reads | `index_join_scan` | 3.77ms | 3.18ms | 0.8× | 2.1% | PASS |
| file_reads | `types_table_scan` | 1.11s | 172.97ms | 0.2× | 0.7% | PASS |
| file_reads | `table_scan` | 1.29s | 197.76ms | 0.2× | 0.7% | PASS |
| file_reads | `oltp_read_only` | 170.41ms | 65.83ms | 0.4× | 0.7% | PASS |
| file_writes | `oltp_bulk_insert` | 269.74ms | 160.87ms | 0.6× | 2.5% | PASS |
| file_writes | `oltp_insert` | 41.32ms | 33.80ms | 0.8× | 4.4% | PASS |
| file_writes | `oltp_update_index` | 178.44ms | 135.70ms | 0.8× | 1.1% | PASS |
| file_writes | `oltp_update_non_index` | 157.98ms | 89.73ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_delete_insert` | 175.22ms | 106.05ms | 0.6× | 2.3% | PASS |
| file_writes | `oltp_write_only` | 130.71ms | 79.20ms | 0.6× | 2.8% | PASS |
| file_writes | `types_delete_insert` | 132.92ms | 65.86ms | 0.5× | 3.6% | PASS |
| file_writes | `oltp_read_write` | 196.65ms | 114.47ms | 0.6× | 2.7% | PASS |
| ac_reads | `oltp_point_select` | 42.38ms | 15.98ms | 0.4× | 1.4% | PASS |
| ac_reads | `oltp_range_select` | 15.40ms | 8.19ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_sum_range` | 14.99ms | 4.65ms | 0.3× | 1.2% | PASS |
| ac_reads | `oltp_order_range` | 3.19ms | 1.56ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 4.10ms | 2.21ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_index_scan` | 4.95ms | 2.99ms | 0.6× | 1.6% | PASS |
| ac_reads | `select_random_points` | 23.62ms | 12.25ms | 0.5× | 1.3% | PASS |
| ac_reads | `select_random_ranges` | 7.20ms | 2.35ms | 0.3× | 1.5% | PASS |
| ac_reads | `covering_index_scan` | 7.96ms | 2.43ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 33.15ms | 15.66ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 12.08ms | 5.31ms | 0.4× | 0.9% | PASS |
| ac_reads | `index_join_scan` | 3.60ms | 3.17ms | 0.9× | 1.8% | PASS |
| ac_reads | `types_table_scan` | 1.08s | 171.35ms | 0.2× | 1.0% | PASS |
| ac_reads | `table_scan` | 1.27s | 194.60ms | 0.2× | 0.7% | PASS |
| ac_reads | `oltp_read_only` | 141.34ms | 65.25ms | 0.5× | 1.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 30.55ms | 35.27ms | 1.2× | 2.9% | PASS |
| ac_writes | `oltp_insert_ac` | 32.55ms | 54.32ms | 1.7× | 4.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 32.94ms | 67.65ms | 2.1× | 6.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 29.22ms | 45.59ms | 1.6× | 3.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 32.01ms | 60.11ms | 1.9× | 4.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 32.21ms | 57.84ms | 1.8× | 4.4% | PASS |
| ac_writes | `types_delete_insert_ac` | 30.72ms | 47.73ms | 1.6× | 4.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 37.48ms | 61.00ms | 1.6× | 5.4% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 32.95ms | 9.47ms | 0.3× | 1.5% | PASS |
| mem_reads | `oltp_range_select` | 19.11ms | 13.12ms | 0.7× | 1.8% | PASS |
| mem_reads | `oltp_sum_range` | 17.68ms | 2.87ms | 0.2× | 1.3% | PASS |
| mem_reads | `oltp_order_range` | 3.43ms | 1.98ms | 0.6× | 0.7% | PASS |
| mem_reads | `oltp_distinct_range` | 4.54ms | 2.73ms | 0.6× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 4.35ms | 1.75ms | 0.4× | 1.4% | PASS |
| mem_reads | `select_random_points` | 27.30ms | 9.49ms | 0.3× | 1.4% | PASS |
| mem_reads | `select_random_ranges` | 7.56ms | 1.40ms | 0.2× | 2.6% | PASS |
| mem_reads | `covering_index_scan` | 7.89ms | 1.36ms | 0.2× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 36.36ms | 22.26ms | 0.6× | 0.7% | PASS |
| mem_reads | `index_join` | 7.92ms | 3.84ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join_scan` | 3.88ms | 2.41ms | 0.6× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 1.05s | 155.49ms | 0.1× | 0.4% | PASS |
| mem_reads | `table_scan` | 1.17s | 174.07ms | 0.1× | 0.4% | PASS |
| mem_reads | `oltp_read_only` | 149.10ms | 73.83ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 249.53ms | 94.10ms | 0.4× | 1.2% | PASS |
| mem_writes | `oltp_insert` | 19.16ms | 11.01ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 65.67ms | 44.08ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_update_non_index` | 50.52ms | 26.29ms | 0.5× | 1.5% | PASS |
| mem_writes | `oltp_delete_insert` | 49.12ms | 32.21ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 26.71ms | 19.08ms | 0.7× | 1.5% | PASS |
| mem_writes | `types_delete_insert` | 33.43ms | 19.79ms | 0.6× | 0.9% | PASS |
| mem_writes | `oltp_read_write` | 100.07ms | 61.05ms | 0.6× | 1.4% | PASS |
| file_reads | `oltp_point_select` | 99.41ms | 24.10ms | 0.2× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 27.10ms | 14.91ms | 0.6× | 1.6% | PASS |
| file_reads | `oltp_sum_range` | 25.45ms | 4.55ms | 0.2× | 1.6% | PASS |
| file_reads | `oltp_order_range` | 4.41ms | 2.23ms | 0.5× | 2.1% | PASS |
| file_reads | `oltp_distinct_range` | 5.57ms | 2.96ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 11.54ms | 3.52ms | 0.3× | 1.8% | PASS |
| file_reads | `select_random_points` | 36.52ms | 11.62ms | 0.3× | 1.6% | PASS |
| file_reads | `select_random_ranges` | 14.85ms | 2.93ms | 0.2× | 1.2% | PASS |
| file_reads | `covering_index_scan` | 15.07ms | 3.03ms | 0.2× | 1.7% | PASS |
| file_reads | `groupby_scan` | 37.71ms | 22.53ms | 0.6× | 0.9% | PASS |
| file_reads | `index_join` | 12.13ms | 4.98ms | 0.4× | 1.8% | PASS |
| file_reads | `index_join_scan` | 4.97ms | 2.69ms | 0.5× | 1.5% | PASS |
| file_reads | `types_table_scan` | 1.05s | 155.95ms | 0.1× | 0.3% | PASS |
| file_reads | `table_scan` | 1.17s | 174.07ms | 0.1× | 0.5% | PASS |
| file_reads | `oltp_read_only` | 246.63ms | 95.38ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 265.64ms | 108.53ms | 0.4× | 1.0% | PASS |
| file_writes | `oltp_insert` | 26.40ms | 13.59ms | 0.5× | 1.9% | PASS |
| file_writes | `oltp_update_index` | 96.56ms | 53.93ms | 0.6× | 1.4% | PASS |
| file_writes | `oltp_update_non_index` | 77.77ms | 33.98ms | 0.4× | 1.3% | PASS |
| file_writes | `oltp_delete_insert` | 77.59ms | 40.79ms | 0.5× | 1.4% | PASS |
| file_writes | `oltp_write_only` | 51.55ms | 26.36ms | 0.5× | 2.5% | PASS |
| file_writes | `types_delete_insert` | 50.96ms | 26.94ms | 0.5× | 1.5% | PASS |
| file_writes | `oltp_read_write` | 128.88ms | 68.45ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_point_select` | 55.26ms | 24.24ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 21.80ms | 14.93ms | 0.7× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 20.40ms | 4.55ms | 0.2× | 1.3% | PASS |
| ac_reads | `oltp_order_range` | 3.82ms | 2.23ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_distinct_range` | 4.94ms | 2.95ms | 0.6× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 6.84ms | 3.49ms | 0.5× | 1.1% | PASS |
| ac_reads | `select_random_points` | 30.52ms | 11.63ms | 0.4× | 1.1% | PASS |
| ac_reads | `select_random_ranges` | 10.08ms | 2.94ms | 0.3× | 1.0% | PASS |
| ac_reads | `covering_index_scan` | 10.25ms | 3.02ms | 0.3× | 1.0% | PASS |
| ac_reads | `groupby_scan` | 36.84ms | 22.52ms | 0.6× | 0.7% | PASS |
| ac_reads | `index_join` | 9.40ms | 5.01ms | 0.5× | 1.0% | PASS |
| ac_reads | `index_join_scan` | 4.36ms | 2.69ms | 0.6× | 1.4% | PASS |
| ac_reads | `types_table_scan` | 1.05s | 155.96ms | 0.1× | 0.3% | PASS |
| ac_reads | `table_scan` | 1.17s | 173.99ms | 0.1× | 0.6% | PASS |
| ac_reads | `oltp_read_only` | 182.41ms | 95.08ms | 0.5× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 20.43ms | 24.57ms | 1.2× | 4.1% | PASS |
| ac_writes | `oltp_insert_ac` | 22.96ms | 33.77ms | 1.5× | 3.2% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.23ms | 40.91ms | 1.6× | 4.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 22.43ms | 30.03ms | 1.3× | 4.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 23.12ms | 36.36ms | 1.6× | 4.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.84ms | 35.22ms | 1.5× | 5.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 20.29ms | 31.21ms | 1.5× | 5.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.69ms | 39.86ms | 1.3× | 3.4% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 56s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 2,112 | 2,153 | 1.02× | 2,925 | 2,674 | 0.91× |
| `orm` | 89 | 77 | 0.87× | 236 | 116 | 0.49× |
| `cte` | 92 | 81 | 0.88× | 80 | 83 | 1.04× |
| `json` | 379 | 359 | 0.95× | 1,391 | 1,050 | 0.75× |
| `fp` | 41 | 41 | 1.00× | 40 | 45 | 1.12× |
| `parsenumber` | 16 | 2 | 0.12× | 16 | 2 | 0.12× |
| `orindex` | 317 | 295 | 0.93× | 320 | 301 | 0.94× |
| `star` | 25 | 27 | 1.08× | 30 | 39 | 1.30× |
| `app` | 61 | 36 | 0.59× | 194 | 211 | 1.09× |
| **TOTAL** | **3,132** | **3,071** | **0.98×** | **5,232** | **4,521** | **0.86×** |

## Version-control latency

Wall time: 16m 55s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 21.34ms | 22.00ms | 97.0% | 1.1% | PASS |
| `status_dirty_many_tables` | 23.11ms | 24.00ms | 96.3% | 0.8% | PASS |
| `diff_regular_working_one_table` | 22.03ms | 23.00ms | 95.8% | 0.7% | PASS |
| `diff_regular_working_many_tables` | 22.69ms | 23.00ms | 98.6% | 0.8% | PASS |
| `diff_stat_working_many_tables` | 22.97ms | 23.00ms | 99.9% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 24.04ms | 24.00ms | 100.2% | 0.9% | FAIL |
| `branch_list_many_branches` | 19.54ms | 21.00ms | 93.0% | 1.3% | PASS |
| `branch_create_delete` | 23.70ms | 28.00ms | 84.7% | 1.8% | PASS |
| `at_literal_deep_history` | 19.95ms | 21.00ms | 95.0% | 1.2% | PASS |
| `diff_literal_deep_history` | 19.88ms | 21.00ms | 94.7% | 1.1% | PASS |
| `history_literal_deep_history` | 20.61ms | 22.00ms | 93.7% | 1.5% | PASS |
| `checkout_branch_clean` | 22.08ms | 22.00ms | 100.4% | 1.0% | FAIL |
| `merge_data_no_conflicts` | 23.28ms | 25.00ms | 93.1% | 1.3% | PASS |
| `merge_data_secondary_index` | 288.09ms | 300.00ms | 96.0% | 0.2% | PASS |
| `merge_schema_no_conflicts` | 20.35ms | 21.00ms | 96.9% | 1.9% | PASS |
| `merge_data_conflicts` | 25.79ms | 26.00ms | 99.2% | 1.0% | PASS |
| `merge_data_conflicts_with_resolve` | 28.07ms | 29.00ms | 96.8% | 1.0% | PASS |

Version-control ceiling result: **FAIL**.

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
| copy_fsync | candidate | 569.104 | 446.639–574.740 | 37.751 | 175.71 | 107967242 |
| push_initial | candidate | 603.552 | 597.904–605.561 | 196.510 | 165.69 | 107956976 |
| clone_initial | candidate | 605.415 | 604.720–610.573 | 195.912 | 165.18 | 108474990 |
| push_noop | candidate | 0.788 | 0.758–0.829 | 0.283 | — | 0 |
| fetch_noop | candidate | 0.067 | 0.064–0.071 | 0.068 | — | 0 |
| push_incremental | candidate | 72.256 | 66.931–77.280 | 36.200 | 13.84 | 7909775 |
| fetch_incremental | candidate | 73.192 | 69.826–74.338 | 43.905 | 13.66 | 7910084 |
| pull_fast_forward | candidate | 73.408 | 69.684–76.857 | 45.296 | 13.62 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.87 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.76 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.08 | 0.013 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 47.08 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.08 | 9.905 | 7.910 | 678 | 124 |
| fetch_incremental | candidate | 47.08 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.08 | 18.657 | 8.956 | 824 | 140 |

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
| copy_fsync | candidate | 5453.969 | 5294.386–5471.859 | 312.516 | 183.35 | 1079662637 |
| push_initial | candidate | 5020.823 | 5019.439–5045.137 | 1286.472 | 199.17 | 1079566479 |
| clone_initial | candidate | 5207.910 | 5085.276–6500.020 | 1282.952 | 192.02 | 1102407281 |
| push_noop | candidate | 0.614 | 0.590–0.622 | 0.258 | — | 0 |
| fetch_noop | candidate | 0.088 | 0.085–0.094 | 0.090 | — | 0 |
| push_incremental | candidate | 195.083 | 179.551–201.595 | 126.478 | 5.13 | 15821583 |
| fetch_incremental | candidate | 303.810 | 297.340–306.441 | 232.222 | 3.29 | 15822093 |
| pull_fast_forward | candidate | 278.289 | 270.673–289.212 | 204.197 | 3.59 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 138.95 | 1102.176 | 1079.567 | 23063 | 16530 |
| clone_initial | candidate | 143.12 | 1102.208 | 1103.453 | 23120 | 16950 |
| push_noop | candidate | 49.68 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.68 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.65 | 31.166 | 15.822 | 4168 | 245 |
| fetch_incremental | candidate | 49.68 | 42.374 | 15.822 | 6060 | 245 |
| pull_fast_forward | candidate | 49.68 | 42.377 | 16.868 | 6076 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
