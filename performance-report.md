# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-26 10:55 UTC
>
> Commit: [`a508aebbb9859c7085d211714358fb4365d39e12`](https://github.com/dolthub/doltlite/commit/a508aebbb9859c7085d211714358fb4365d39e12)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/51928632196)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.42× | 1.8% | **PASS** |
| Writes | 0.63× | 1.4% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.37× | 1.5% | **PASS** |
| Writes | 0.53× | 2.4% | **PASS** |
| Autocommit writes | 1.45× | 4.3% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.41× | 0.42× | +1.3% (+0.01×) | **PASS** |
| In-memory Writes | 0.63× | 0.63× | +0.4% (+0.00×) | **PASS** |
| Worst workload (`groupby_scan`) | 0.50× | 0.52× | +5.5% (+0.03×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.46× | 2.0% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.38× | 1.8% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.43× | 2.3% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.39× | 1.4% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.64× | 1.8% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.67× | 1.5% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.63× | 1.2% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.59× | 1.4% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.37× | 2.4% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.33× | 1.4% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.42× | 1.3% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.36× | 1.1% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.55× | 5.1% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.45× | 4.2% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.61× | 1.9% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.50× | 2.0% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.50× | 2.1% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.41× | 1.5% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.46× | 1.1% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.43× | 1.1% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.44× | 3.9% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.43× | 4.7% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.50× | 1.6% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.43× | 5.1% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 17.22ms | 7.40ms | 0.4× | 4.3% | PASS |
| mem_reads | `oltp_range_select` | 6.94ms | 4.32ms | 0.6× | 2.3% | PASS |
| mem_reads | `oltp_sum_range` | 6.46ms | 2.37ms | 0.4× | 2.0% | PASS |
| mem_reads | `oltp_order_range` | 1.77ms | 956µs | 0.5× | 1.9% | PASS |
| mem_reads | `oltp_distinct_range` | 2.28ms | 1.32ms | 0.6× | 2.2% | PASS |
| mem_reads | `oltp_index_scan` | 2.63ms | 1.62ms | 0.6× | 2.4% | PASS |
| mem_reads | `select_random_points` | 10.28ms | 6.13ms | 0.6× | 1.8% | PASS |
| mem_reads | `select_random_ranges` | 2.99ms | 1.03ms | 0.3× | 1.4% | PASS |
| mem_reads | `covering_index_scan` | 4.17ms | 1.10ms | 0.3× | 2.1% | PASS |
| mem_reads | `groupby_scan` | 17.88ms | 8.64ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join` | 3.67ms | 2.41ms | 0.7× | 2.5% | PASS |
| mem_reads | `index_join_scan` | 2.56ms | 1.77ms | 0.7× | 5.1% | PASS |
| mem_reads | `types_table_scan` | 699.39ms | 92.70ms | 0.1× | 1.1% | PASS |
| mem_reads | `table_scan` | 834.04ms | 103.97ms | 0.1× | 1.4% | PASS |
| mem_reads | `oltp_read_only` | 64.13ms | 30.74ms | 0.5× | 1.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 108.16ms | 38.71ms | 0.4× | 1.2% | PASS |
| mem_writes | `oltp_insert` | 9.41ms | 5.25ms | 0.6× | 2.1% | PASS |
| mem_writes | `oltp_update_index` | 33.47ms | 27.00ms | 0.8× | 1.6% | PASS |
| mem_writes | `oltp_update_non_index` | 22.87ms | 14.97ms | 0.7× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 28.61ms | 19.49ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 14.04ms | 11.04ms | 0.8× | 1.4% | PASS |
| mem_writes | `types_delete_insert` | 16.54ms | 9.54ms | 0.6× | 2.0% | PASS |
| mem_writes | `oltp_read_write` | 41.20ms | 29.32ms | 0.7× | 2.6% | PASS |
| file_reads | `oltp_point_select` | 64.79ms | 18.42ms | 0.3× | 1.9% | PASS |
| file_reads | `oltp_range_select` | 11.70ms | 5.38ms | 0.5× | 2.3% | PASS |
| file_reads | `oltp_sum_range` | 11.24ms | 3.43ms | 0.3× | 2.3% | PASS |
| file_reads | `oltp_order_range` | 2.28ms | 1.09ms | 0.5× | 2.8% | PASS |
| file_reads | `oltp_distinct_range` | 2.78ms | 1.41ms | 0.5× | 2.9% | PASS |
| file_reads | `oltp_index_scan` | 7.98ms | 2.85ms | 0.4× | 2.3% | PASS |
| file_reads | `select_random_points` | 15.12ms | 7.06ms | 0.5× | 2.6% | PASS |
| file_reads | `select_random_ranges` | 8.34ms | 2.32ms | 0.3× | 2.8% | PASS |
| file_reads | `covering_index_scan` | 10.08ms | 2.49ms | 0.2× | 2.4% | PASS |
| file_reads | `groupby_scan` | 17.27ms | 8.29ms | 0.5× | 1.7% | PASS |
| file_reads | `index_join` | 6.78ms | 3.24ms | 0.5× | 4.1% | PASS |
| file_reads | `index_join_scan` | 2.98ms | 1.85ms | 0.6× | 5.5% | PASS |
| file_reads | `types_table_scan` | 702.57ms | 92.42ms | 0.1× | 1.4% | PASS |
| file_reads | `table_scan` | 852.19ms | 103.33ms | 0.1× | 3.3% | PASS |
| file_reads | `oltp_read_only` | 139.62ms | 48.91ms | 0.4× | 2.3% | PASS |
| file_writes | `oltp_bulk_insert` | 146.31ms | 83.29ms | 0.6× | 2.5% | PASS |
| file_writes | `oltp_insert` | 19.76ms | 10.13ms | 0.5× | 15.0% | PASS |
| file_writes | `oltp_update_index` | 121.24ms | 78.27ms | 0.6× | 1.6% | PASS |
| file_writes | `oltp_update_non_index` | 100.85ms | 59.09ms | 0.6× | 5.3% | PASS |
| file_writes | `oltp_delete_insert` | 105.02ms | 59.87ms | 0.6× | 5.1% | PASS |
| file_writes | `oltp_write_only` | 80.73ms | 39.78ms | 0.5× | 0.7% | PASS |
| file_writes | `types_delete_insert` | 60.59ms | 31.41ms | 0.5× | 5.0% | PASS |
| file_writes | `oltp_read_write` | 104.21ms | 59.64ms | 0.6× | 5.6% | PASS |
| ac_reads | `oltp_point_select` | 32.33ms | 18.68ms | 0.6× | 2.1% | PASS |
| ac_reads | `oltp_range_select` | 8.28ms | 5.25ms | 0.6× | 2.8% | PASS |
| ac_reads | `oltp_sum_range` | 8.03ms | 3.46ms | 0.4× | 2.2% | PASS |
| ac_reads | `oltp_order_range` | 1.95ms | 1.07ms | 0.6× | 2.1% | PASS |
| ac_reads | `oltp_distinct_range` | 2.41ms | 1.38ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_index_scan` | 4.63ms | 2.82ms | 0.6× | 2.2% | PASS |
| ac_reads | `select_random_points` | 11.11ms | 6.80ms | 0.6× | 4.2% | PASS |
| ac_reads | `select_random_ranges` | 4.68ms | 2.22ms | 0.5× | 2.1% | PASS |
| ac_reads | `covering_index_scan` | 6.25ms | 2.35ms | 0.4× | 1.6% | PASS |
| ac_reads | `groupby_scan` | 17.13ms | 8.33ms | 0.5× | 2.0% | PASS |
| ac_reads | `index_join` | 4.99ms | 3.08ms | 0.6× | 3.2% | PASS |
| ac_reads | `index_join_scan` | 2.59ms | 1.86ms | 0.7× | 2.7% | PASS |
| ac_reads | `types_table_scan` | 655.57ms | 87.75ms | 0.1× | 1.4% | PASS |
| ac_reads | `table_scan` | 742.07ms | 96.65ms | 0.1× | 1.8% | PASS |
| ac_reads | `oltp_read_only` | 80.50ms | 44.52ms | 0.6× | 1.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 19.53ms | 21.76ms | 1.1× | 4.3% | PASS |
| ac_writes | `oltp_insert_ac` | 20.98ms | 25.81ms | 1.2× | 3.5% | PASS |
| ac_writes | `oltp_update_index_ac` | 22.38ms | 44.11ms | 2.0× | 6.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 19.51ms | 24.35ms | 1.2× | 3.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 21.14ms | 33.27ms | 1.6× | 4.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 20.58ms | 32.69ms | 1.6× | 3.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 19.26ms | 24.78ms | 1.3× | 5.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 23.52ms | 33.59ms | 1.4× | 2.5% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 34.94ms | 10.29ms | 0.3× | 1.6% | PASS |
| mem_reads | `oltp_range_select` | 16.57ms | 8.10ms | 0.5× | 1.8% | PASS |
| mem_reads | `oltp_sum_range` | 15.29ms | 3.51ms | 0.2× | 2.2% | PASS |
| mem_reads | `oltp_order_range` | 3.26ms | 1.52ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 4.38ms | 2.24ms | 0.5× | 0.8% | PASS |
| mem_reads | `oltp_index_scan` | 3.92ms | 1.91ms | 0.5× | 2.9% | PASS |
| mem_reads | `select_random_points` | 21.54ms | 10.26ms | 0.5× | 1.2% | PASS |
| mem_reads | `select_random_ranges` | 6.54ms | 1.68ms | 0.3× | 1.9% | PASS |
| mem_reads | `covering_index_scan` | 7.96ms | 1.58ms | 0.2× | 3.9% | PASS |
| mem_reads | `groupby_scan` | 34.31ms | 17.04ms | 0.5× | 0.7% | PASS |
| mem_reads | `index_join` | 10.19ms | 3.75ms | 0.4× | 3.0% | PASS |
| mem_reads | `index_join_scan` | 3.69ms | 2.46ms | 0.7× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 1.17s | 162.53ms | 0.1× | 3.1% | PASS |
| mem_reads | `table_scan` | 1.32s | 185.75ms | 0.1× | 2.7% | PASS |
| mem_reads | `oltp_read_only` | 143.82ms | 59.22ms | 0.4× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 240.92ms | 106.32ms | 0.4× | 1.3% | PASS |
| mem_writes | `oltp_insert` | 18.17ms | 14.25ms | 0.8× | 1.3% | PASS |
| mem_writes | `oltp_update_index` | 66.27ms | 53.63ms | 0.8× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 49.93ms | 31.62ms | 0.6× | 1.9% | PASS |
| mem_writes | `oltp_delete_insert` | 55.00ms | 38.63ms | 0.7× | 1.6% | PASS |
| mem_writes | `oltp_write_only` | 28.34ms | 23.63ms | 0.8× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 39.16ms | 21.84ms | 0.6× | 2.1% | PASS |
| mem_writes | `oltp_read_write` | 97.34ms | 59.77ms | 0.6× | 1.9% | PASS |
| file_reads | `oltp_point_select` | 100.38ms | 24.63ms | 0.2× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 24.16ms | 9.60ms | 0.4× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 22.27ms | 4.94ms | 0.2× | 2.0% | PASS |
| file_reads | `oltp_order_range` | 4.13ms | 1.72ms | 0.4× | 1.6% | PASS |
| file_reads | `oltp_distinct_range` | 5.21ms | 2.43ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 10.74ms | 3.56ms | 0.3× | 1.4% | PASS |
| file_reads | `select_random_points` | 29.88ms | 11.95ms | 0.4× | 2.1% | PASS |
| file_reads | `select_random_ranges` | 13.69ms | 3.20ms | 0.2× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 15.00ms | 3.28ms | 0.2× | 0.9% | PASS |
| file_reads | `groupby_scan` | 35.30ms | 17.32ms | 0.5× | 1.0% | PASS |
| file_reads | `index_join` | 14.41ms | 4.93ms | 0.3× | 2.1% | PASS |
| file_reads | `index_join_scan` | 4.67ms | 2.63ms | 0.6× | 1.1% | PASS |
| file_reads | `types_table_scan` | 1.10s | 160.99ms | 0.1× | 1.4% | PASS |
| file_reads | `table_scan` | 1.31s | 185.84ms | 0.1× | 3.2% | PASS |
| file_reads | `oltp_read_only` | 250.43ms | 82.04ms | 0.3× | 1.2% | PASS |
| file_writes | `oltp_bulk_insert` | 265.89ms | 125.77ms | 0.5× | 1.2% | PASS |
| file_writes | `oltp_insert` | 26.27ms | 16.20ms | 0.6× | 2.6% | PASS |
| file_writes | `oltp_update_index` | 138.52ms | 64.43ms | 0.5× | 6.7% | PASS |
| file_writes | `oltp_update_non_index` | 108.21ms | 40.38ms | 0.4× | 16.3% | PASS |
| file_writes | `oltp_delete_insert` | 99.54ms | 48.62ms | 0.5× | 2.4% | PASS |
| file_writes | `oltp_write_only` | 84.39ms | 31.69ms | 0.4× | 12.7% | PASS |
| file_writes | `types_delete_insert` | 74.43ms | 29.91ms | 0.4× | 2.5% | PASS |
| file_writes | `oltp_read_write` | 176.19ms | 70.36ms | 0.4× | 5.8% | PASS |
| ac_reads | `oltp_point_select` | 59.61ms | 25.22ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 20.02ms | 9.61ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 18.17ms | 4.99ms | 0.3× | 1.9% | PASS |
| ac_reads | `oltp_order_range` | 3.72ms | 1.73ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 4.78ms | 2.44ms | 0.5× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 6.58ms | 3.60ms | 0.5× | 0.8% | PASS |
| ac_reads | `select_random_points` | 25.19ms | 12.01ms | 0.5× | 1.8% | PASS |
| ac_reads | `select_random_ranges` | 9.30ms | 3.23ms | 0.3× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 10.61ms | 3.28ms | 0.3× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 35.38ms | 17.37ms | 0.5× | 0.7% | PASS |
| ac_reads | `index_join` | 12.47ms | 4.97ms | 0.4× | 1.9% | PASS |
| ac_reads | `index_join_scan` | 4.29ms | 2.69ms | 0.6× | 1.7% | PASS |
| ac_reads | `types_table_scan` | 1.12s | 161.45ms | 0.1× | 1.9% | PASS |
| ac_reads | `table_scan` | 1.26s | 181.82ms | 0.1× | 1.8% | PASS |
| ac_reads | `oltp_read_only` | 175.35ms | 79.47ms | 0.5× | 1.6% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 22.67ms | 26.17ms | 1.2× | 7.6% | PASS |
| ac_writes | `oltp_insert_ac` | 25.86ms | 34.04ms | 1.3× | 5.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.84ms | 43.32ms | 1.7× | 4.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.63ms | 29.31ms | 1.4× | 4.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.09ms | 38.72ms | 1.6× | 5.1% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.57ms | 37.82ms | 1.6× | 3.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 23.11ms | 31.71ms | 1.4× | 6.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 31.72ms | 41.60ms | 1.3× | 4.5% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.53ms | 8.49ms | 0.3× | 0.8% | PASS |
| mem_reads | `oltp_range_select` | 11.28ms | 5.90ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_sum_range` | 11.03ms | 3.14ms | 0.3× | 2.9% | PASS |
| mem_reads | `oltp_order_range` | 2.33ms | 1.11ms | 0.5× | 2.3% | PASS |
| mem_reads | `oltp_distinct_range` | 2.97ms | 1.58ms | 0.5× | 2.1% | PASS |
| mem_reads | `oltp_index_scan` | 2.81ms | 1.75ms | 0.6× | 4.1% | PASS |
| mem_reads | `select_random_points` | 16.87ms | 9.24ms | 0.5× | 2.8% | PASS |
| mem_reads | `select_random_ranges` | 4.55ms | 1.25ms | 0.3× | 4.4% | PASS |
| mem_reads | `covering_index_scan` | 4.91ms | 1.37ms | 0.3× | 3.6% | PASS |
| mem_reads | `groupby_scan` | 22.89ms | 11.46ms | 0.5× | 0.9% | PASS |
| mem_reads | `index_join` | 9.07ms | 3.52ms | 0.4× | 2.4% | PASS |
| mem_reads | `index_join_scan` | 2.42ms | 2.15ms | 0.9× | 4.3% | PASS |
| mem_reads | `types_table_scan` | 763.83ms | 132.56ms | 0.2× | 0.4% | PASS |
| mem_reads | `table_scan` | 849.32ms | 148.81ms | 0.2× | 1.3% | PASS |
| mem_reads | `oltp_read_only` | 90.36ms | 41.41ms | 0.5× | 0.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 143.43ms | 56.31ms | 0.4× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 11.54ms | 7.61ms | 0.7× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 42.57ms | 31.28ms | 0.7× | 2.3% | PASS |
| mem_writes | `oltp_update_non_index` | 32.55ms | 19.11ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_delete_insert` | 37.11ms | 24.54ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 19.50ms | 14.45ms | 0.7× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 26.03ms | 14.96ms | 0.6× | 1.0% | PASS |
| mem_writes | `oltp_read_write` | 65.32ms | 42.29ms | 0.6× | 1.2% | PASS |
| file_reads | `oltp_point_select` | 45.69ms | 12.36ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 13.71ms | 6.72ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 13.62ms | 3.95ms | 0.3× | 1.3% | PASS |
| file_reads | `oltp_order_range` | 2.64ms | 1.26ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_distinct_range` | 3.23ms | 1.70ms | 0.5× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 4.95ms | 2.40ms | 0.5× | 1.9% | PASS |
| file_reads | `select_random_points` | 19.91ms | 10.26ms | 0.5× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 6.73ms | 1.77ms | 0.3× | 1.6% | PASS |
| file_reads | `covering_index_scan` | 7.04ms | 1.93ms | 0.3× | 1.8% | PASS |
| file_reads | `groupby_scan` | 23.30ms | 11.92ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 10.53ms | 4.39ms | 0.4× | 3.3% | PASS |
| file_reads | `index_join_scan` | 2.96ms | 2.86ms | 1.0× | 1.9% | PASS |
| file_reads | `types_table_scan` | 767.63ms | 134.69ms | 0.2× | 0.3% | PASS |
| file_reads | `table_scan` | 865.33ms | 151.65ms | 0.2× | 0.5% | PASS |
| file_reads | `oltp_read_only` | 119.89ms | 47.55ms | 0.4× | 1.4% | PASS |
| file_writes | `oltp_bulk_insert` | 156.63ms | 71.69ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_insert` | 15.12ms | 10.51ms | 0.7× | 1.9% | PASS |
| file_writes | `oltp_update_index` | 62.59ms | 47.25ms | 0.8× | 2.3% | PASS |
| file_writes | `oltp_update_non_index` | 46.25ms | 27.14ms | 0.6× | 2.1% | PASS |
| file_writes | `oltp_delete_insert` | 53.64ms | 33.02ms | 0.6× | 1.4% | PASS |
| file_writes | `oltp_write_only` | 33.36ms | 21.74ms | 0.7× | 2.0% | PASS |
| file_writes | `types_delete_insert` | 38.96ms | 21.05ms | 0.5× | 3.1% | PASS |
| file_writes | `oltp_read_write` | 83.47ms | 49.97ms | 0.6× | 1.7% | PASS |
| ac_reads | `oltp_point_select` | 32.47ms | 12.46ms | 0.4× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 12.62ms | 6.72ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_sum_range` | 12.28ms | 3.85ms | 0.3× | 1.2% | PASS |
| ac_reads | `oltp_order_range` | 2.49ms | 1.24ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_distinct_range` | 3.17ms | 1.72ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 3.78ms | 2.46ms | 0.7× | 1.7% | PASS |
| ac_reads | `select_random_points` | 19.02ms | 10.33ms | 0.5× | 1.0% | PASS |
| ac_reads | `select_random_ranges` | 5.62ms | 1.82ms | 0.3× | 1.8% | PASS |
| ac_reads | `covering_index_scan` | 5.72ms | 1.97ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 23.06ms | 11.84ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 10.12ms | 4.40ms | 0.4× | 2.1% | PASS |
| ac_reads | `index_join_scan` | 2.90ms | 2.81ms | 1.0× | 2.6% | PASS |
| ac_reads | `types_table_scan` | 765.05ms | 134.62ms | 0.2× | 0.5% | PASS |
| ac_reads | `table_scan` | 863.19ms | 151.33ms | 0.2× | 0.7% | PASS |
| ac_reads | `oltp_read_only` | 101.33ms | 47.50ms | 0.5× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.20ms | 10.42ms | 1.1× | 0.7% | PASS |
| ac_writes | `oltp_insert_ac` | 10.18ms | 15.40ms | 1.5× | 1.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.54ms | 19.12ms | 1.8× | 1.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.89ms | 12.58ms | 1.4× | 1.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.07ms | 16.57ms | 1.6× | 2.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.84ms | 15.84ms | 1.6× | 1.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.19ms | 13.40ms | 1.5× | 2.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.95ms | 18.02ms | 1.4× | 2.2% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 33.27ms | 9.40ms | 0.3× | 2.6% | PASS |
| mem_reads | `oltp_range_select` | 19.46ms | 13.11ms | 0.7× | 1.5% | PASS |
| mem_reads | `oltp_sum_range` | 17.79ms | 2.85ms | 0.2× | 1.7% | PASS |
| mem_reads | `oltp_order_range` | 3.48ms | 1.98ms | 0.6× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 4.59ms | 2.74ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 4.45ms | 1.75ms | 0.4× | 1.9% | PASS |
| mem_reads | `select_random_points` | 27.91ms | 9.53ms | 0.3× | 1.2% | PASS |
| mem_reads | `select_random_ranges` | 7.59ms | 1.37ms | 0.2× | 2.6% | PASS |
| mem_reads | `covering_index_scan` | 7.88ms | 1.35ms | 0.2× | 1.6% | PASS |
| mem_reads | `groupby_scan` | 36.44ms | 22.23ms | 0.6× | 0.8% | PASS |
| mem_reads | `index_join` | 7.90ms | 3.79ms | 0.5× | 0.9% | PASS |
| mem_reads | `index_join_scan` | 3.85ms | 2.35ms | 0.6× | 1.9% | PASS |
| mem_reads | `types_table_scan` | 1.05s | 155.29ms | 0.1× | 0.6% | PASS |
| mem_reads | `table_scan` | 1.19s | 173.65ms | 0.1× | 0.9% | PASS |
| mem_reads | `oltp_read_only` | 148.26ms | 74.00ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 248.82ms | 93.38ms | 0.4× | 1.3% | PASS |
| mem_writes | `oltp_insert` | 19.09ms | 11.09ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_update_index` | 66.27ms | 44.31ms | 0.7× | 1.5% | PASS |
| mem_writes | `oltp_update_non_index` | 50.47ms | 26.04ms | 0.5× | 1.4% | PASS |
| mem_writes | `oltp_delete_insert` | 49.07ms | 32.06ms | 0.7× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 26.69ms | 19.10ms | 0.7× | 1.5% | PASS |
| mem_writes | `types_delete_insert` | 33.04ms | 19.85ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_read_write` | 99.90ms | 60.98ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 98.77ms | 23.97ms | 0.2× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 26.10ms | 14.89ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_sum_range` | 25.06ms | 4.46ms | 0.2× | 1.7% | PASS |
| file_reads | `oltp_order_range` | 4.28ms | 2.20ms | 0.5× | 1.9% | PASS |
| file_reads | `oltp_distinct_range` | 5.46ms | 2.96ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 11.10ms | 3.47ms | 0.3× | 1.3% | PASS |
| file_reads | `select_random_points` | 36.31ms | 11.44ms | 0.3× | 1.1% | PASS |
| file_reads | `select_random_ranges` | 14.67ms | 2.92ms | 0.2× | 1.0% | PASS |
| file_reads | `covering_index_scan` | 14.67ms | 3.02ms | 0.2× | 1.2% | PASS |
| file_reads | `groupby_scan` | 37.29ms | 22.54ms | 0.6× | 0.7% | PASS |
| file_reads | `index_join` | 11.77ms | 4.97ms | 0.4× | 1.2% | PASS |
| file_reads | `index_join_scan` | 4.86ms | 2.63ms | 0.5× | 1.7% | PASS |
| file_reads | `types_table_scan` | 1.05s | 156.15ms | 0.1× | 0.4% | PASS |
| file_reads | `table_scan` | 1.18s | 174.76ms | 0.1× | 0.6% | PASS |
| file_reads | `oltp_read_only` | 246.90ms | 95.45ms | 0.4× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 265.75ms | 108.30ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_insert` | 26.60ms | 13.59ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_update_index` | 96.07ms | 53.93ms | 0.6× | 2.0% | PASS |
| file_writes | `oltp_update_non_index` | 77.84ms | 33.35ms | 0.4× | 2.4% | PASS |
| file_writes | `oltp_delete_insert` | 76.48ms | 40.26ms | 0.5× | 1.4% | PASS |
| file_writes | `oltp_write_only` | 51.09ms | 26.45ms | 0.5× | 2.4% | PASS |
| file_writes | `types_delete_insert` | 50.05ms | 26.66ms | 0.5× | 2.3% | PASS |
| file_writes | `oltp_read_write` | 126.25ms | 67.98ms | 0.5× | 1.9% | PASS |
| ac_reads | `oltp_point_select` | 55.46ms | 24.01ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 21.87ms | 14.88ms | 0.7× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 20.41ms | 4.47ms | 0.2× | 0.9% | PASS |
| ac_reads | `oltp_order_range` | 3.85ms | 2.22ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_distinct_range` | 4.96ms | 2.96ms | 0.6× | 0.9% | PASS |
| ac_reads | `oltp_index_scan` | 6.93ms | 3.50ms | 0.5× | 1.3% | PASS |
| ac_reads | `select_random_points` | 31.13ms | 11.43ms | 0.4× | 1.3% | PASS |
| ac_reads | `select_random_ranges` | 10.10ms | 2.93ms | 0.3× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 10.34ms | 3.03ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 36.90ms | 22.57ms | 0.6× | 0.9% | PASS |
| ac_reads | `index_join` | 9.44ms | 4.98ms | 0.5× | 1.1% | PASS |
| ac_reads | `index_join_scan` | 4.34ms | 2.63ms | 0.6× | 1.9% | PASS |
| ac_reads | `types_table_scan` | 1.05s | 156.26ms | 0.1× | 0.6% | PASS |
| ac_reads | `table_scan` | 1.18s | 174.74ms | 0.1× | 0.5% | PASS |
| ac_reads | `oltp_read_only` | 182.88ms | 95.67ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.34ms | 25.19ms | 1.2× | 6.3% | PASS |
| ac_writes | `oltp_insert_ac` | 23.54ms | 35.21ms | 1.5× | 5.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.53ms | 40.77ms | 1.5× | 4.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.32ms | 29.54ms | 1.4× | 5.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 23.92ms | 37.33ms | 1.6× | 5.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.49ms | 35.88ms | 1.5× | 5.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.32ms | 32.47ms | 1.5× | 4.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.22ms | 39.92ms | 1.3× | 4.1% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 30s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,784 | 1,786 | 1.00× | 2,491 | 2,236 | 0.90× |
| `orm` | 71 | 66 | 0.93× | 213 | 102 | 0.48× |
| `cte` | 77 | 68 | 0.88× | 68 | 70 | 1.03× |
| `json` | 302 | 293 | 0.97× | 1,202 | 1,077 | 0.90× |
| `fp` | 35 | 34 | 0.97× | 33 | 38 | 1.15× |
| `parsenumber` | 14 | 2 | 0.14× | 14 | 2 | 0.14× |
| `orindex` | 266 | 249 | 0.94× | 269 | 253 | 0.94× |
| `star` | 21 | 23 | 1.10× | 25 | 32 | 1.28× |
| `app` | 51 | 30 | 0.59× | 163 | 178 | 1.09× |
| **TOTAL** | **2,621** | **2,551** | **0.97×** | **4,478** | **3,988** | **0.89×** |

## Version-control latency

Wall time: 5m 15s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 18.30ms | 22.00ms | 83.2% | 0.8% | PASS |
| `status_dirty_many_tables` | 19.98ms | 24.00ms | 83.3% | 0.7% | PASS |
| `diff_regular_working_one_table` | 19.02ms | 23.00ms | 82.7% | 1.0% | PASS |
| `diff_regular_working_many_tables` | 19.64ms | 23.00ms | 85.4% | 0.6% | PASS |
| `diff_stat_working_many_tables` | 19.58ms | 23.00ms | 85.1% | 0.7% | PASS |
| `diff_schema_working_many_tables` | 20.27ms | 24.00ms | 84.4% | 0.8% | PASS |
| `branch_list_many_branches` | 16.43ms | 21.00ms | 78.3% | 0.5% | PASS |
| `branch_create_delete` | 19.28ms | 28.00ms | 68.9% | 1.2% | PASS |
| `at_literal_deep_history` | 16.66ms | 21.00ms | 79.3% | 1.0% | PASS |
| `diff_literal_deep_history` | 16.72ms | 21.00ms | 79.6% | 1.0% | PASS |
| `history_literal_deep_history` | 17.54ms | 22.00ms | 79.7% | 0.9% | PASS |
| `checkout_branch_clean` | 18.60ms | 22.00ms | 84.5% | 1.2% | PASS |
| `merge_data_no_conflicts` | 19.69ms | 25.00ms | 78.8% | 1.5% | PASS |
| `merge_data_secondary_index` | 247.66ms | 300.00ms | 82.6% | 0.7% | PASS |
| `merge_schema_no_conflicts` | 16.72ms | 21.00ms | 79.6% | 1.1% | PASS |
| `merge_data_conflicts` | 21.49ms | 26.00ms | 82.7% | 0.9% | PASS |
| `merge_data_conflicts_with_resolve` | 23.32ms | 29.00ms | 80.4% | 0.8% | PASS |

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

candidate: a508aeb.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 410.285 | 402.995–542.754 | 33.861 | 243.73 | 107967242 |
| push_initial | candidate | 532.400 | 531.288–574.705 | 172.474 | 187.83 | 107956976 |
| clone_initial | candidate | 542.521 | 536.743–546.228 | 171.755 | 184.32 | 108474990 |
| push_noop | candidate | 0.540 | 0.496–0.589 | 0.191 | — | 0 |
| fetch_noop | candidate | 0.074 | 0.061–0.081 | 0.074 | — | 0 |
| push_incremental | candidate | 51.587 | 46.815–64.354 | 31.653 | 19.38 | 7909775 |
| fetch_incremental | candidate | 57.434 | 55.574–59.741 | 38.317 | 17.41 | 7910084 |
| pull_fast_forward | candidate | 57.465 | 55.990–58.708 | 38.845 | 17.40 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.69 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.66 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.01 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.01 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.01 | 9.909 | 7.910 | 679 | 124 |
| fetch_incremental | candidate | 47.01 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.01 | 18.657 | 8.956 | 824 | 140 |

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

candidate: a508aeb.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 5678.061 | 5653.760–5848.764 | 364.719 | 176.12 | 1079662637 |
| push_initial | candidate | 5233.789 | 5226.723–5736.543 | 1502.225 | 191.07 | 1079566479 |
| clone_initial | candidate | 5513.234 | 5328.048–6832.491 | 1521.899 | 181.38 | 1102407281 |
| push_noop | candidate | 0.723 | 0.621–0.829 | 0.300 | — | 0 |
| fetch_noop | candidate | 0.108 | 0.107–0.128 | 0.110 | — | 0 |
| push_incremental | candidate | 221.763 | 215.351–230.996 | 152.586 | 4.51 | 15821583 |
| fetch_incremental | candidate | 341.132 | 334.820–372.268 | 285.167 | 2.93 | 15822093 |
| pull_fast_forward | candidate | 368.451 | 337.802–374.165 | 297.278 | 2.71 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 140.12 | 1102.191 | 1079.567 | 23067 | 16530 |
| clone_initial | candidate | 143.13 | 1102.222 | 1103.453 | 23124 | 16950 |
| push_noop | candidate | 49.92 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.92 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.63 | 31.217 | 15.822 | 4180 | 245 |
| fetch_incremental | candidate | 49.92 | 42.425 | 15.822 | 6072 | 245 |
| pull_fast_forward | candidate | 49.92 | 42.428 | 16.868 | 6088 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
