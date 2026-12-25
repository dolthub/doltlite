# DoltLite Performance Report

> Nightly result: **FAIL**
>
> Generated: 2026-12-24 11:04 UTC
>
> Commit: [`53dab78a205f91787f11f6606f02b37f8d64b290`](https://github.com/dolthub/doltlite/commit/53dab78a205f91787f11f6606f02b37f8d64b290)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/51556255879)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.42× | 1.7% | **PASS** |
| Writes | 0.63× | 1.5% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.37× | 1.6% | **PASS** |
| Writes | 0.62× | 4.5% | **PASS** |
| Autocommit writes | 1.53× | 3.6% | **FAIL** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.41× | 0.42× | +1.8% (+0.01×) | **PASS** |
| In-memory Writes | 0.63× | 0.63× | +0.6% (+0.00×) | **PASS** |
| Worst workload (`covering_index_scan`) | 0.22× | 0.24× | +11.6% (+0.03×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.41× | 1.0% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.39× | 1.6% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.44× | 3.5% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.43× | 1.4% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.62× | 0.9% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.64× | 1.7% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.67× | 1.9% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.61× | 1.4% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.38× | 1.0% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.34× | 1.3% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.37× | 2.1% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.40× | 2.2% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.62× | 3.5% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.57× | 10.8% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.64× | 3.8% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.65× | 4.5% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.44× | 1.2% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.43× | 1.5% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.47× | 2.3% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.45× | 1.7% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.47× | 2.0% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.90× | 22.2% | **FAIL** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.37× | 2.8% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.38× | 4.2% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 20.70ms | 7.03ms | 0.3× | 1.5% | PASS |
| mem_reads | `oltp_range_select` | 9.39ms | 5.37ms | 0.6× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 8.47ms | 2.49ms | 0.3× | 2.4% | PASS |
| mem_reads | `oltp_order_range` | 2.43ms | 1.16ms | 0.5× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.30ms | 1.79ms | 0.5× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.41ms | 1.53ms | 0.4× | 1.9% | PASS |
| mem_reads | `select_random_points` | 11.78ms | 5.46ms | 0.5× | 2.5% | PASS |
| mem_reads | `select_random_ranges` | 3.85ms | 1.08ms | 0.3× | 1.7% | PASS |
| mem_reads | `covering_index_scan` | 6.48ms | 1.18ms | 0.2× | 1.3% | PASS |
| mem_reads | `groupby_scan` | 28.55ms | 13.45ms | 0.5× | 1.0% | PASS |
| mem_reads | `index_join` | 5.07ms | 2.94ms | 0.6× | 1.0% | PASS |
| mem_reads | `index_join_scan` | 2.72ms | 1.88ms | 0.7× | 1.0% | PASS |
| mem_reads | `types_table_scan` | 946.62ms | 152.83ms | 0.2× | 0.2% | PASS |
| mem_reads | `table_scan` | 1.06s | 172.76ms | 0.2× | 0.2% | PASS |
| mem_reads | `oltp_read_only` | 90.36ms | 44.88ms | 0.5× | 0.5% | PASS |
| mem_writes | `oltp_bulk_insert` | 140.80ms | 53.48ms | 0.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 12.59ms | 6.55ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 42.90ms | 31.12ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 28.77ms | 17.93ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_delete_insert` | 38.43ms | 23.88ms | 0.6× | 0.8% | PASS |
| mem_writes | `oltp_write_only` | 18.31ms | 13.11ms | 0.7× | 0.9% | PASS |
| mem_writes | `types_delete_insert` | 20.13ms | 13.06ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 54.72ms | 37.66ms | 0.7× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 46.30ms | 12.59ms | 0.3× | 0.6% | PASS |
| file_reads | `oltp_range_select` | 12.17ms | 6.23ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 11.26ms | 3.27ms | 0.3× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 2.80ms | 1.29ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.66ms | 1.92ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_index_scan` | 6.20ms | 2.24ms | 0.4× | 1.5% | PASS |
| file_reads | `select_random_points` | 15.08ms | 6.77ms | 0.4× | 1.0% | PASS |
| file_reads | `select_random_ranges` | 6.59ms | 1.73ms | 0.3× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 9.33ms | 1.83ms | 0.2× | 1.0% | PASS |
| file_reads | `groupby_scan` | 28.85ms | 13.77ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 6.71ms | 3.52ms | 0.5× | 1.0% | PASS |
| file_reads | `index_join_scan` | 3.11ms | 2.07ms | 0.7× | 1.4% | PASS |
| file_reads | `types_table_scan` | 949.12ms | 153.40ms | 0.2× | 0.2% | PASS |
| file_reads | `table_scan` | 1.06s | 173.48ms | 0.2× | 0.2% | PASS |
| file_reads | `oltp_read_only` | 127.14ms | 53.12ms | 0.4× | 0.5% | PASS |
| file_writes | `oltp_bulk_insert` | 189.90ms | 99.91ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_insert` | 26.73ms | 18.07ms | 0.7× | 3.2% | PASS |
| file_writes | `oltp_update_index` | 138.95ms | 89.07ms | 0.6× | 3.7% | PASS |
| file_writes | `oltp_update_non_index` | 110.56ms | 60.00ms | 0.5× | 2.1% | PASS |
| file_writes | `oltp_delete_insert` | 120.83ms | 77.55ms | 0.6× | 1.9% | PASS |
| file_writes | `oltp_write_only` | 90.27ms | 57.72ms | 0.6× | 9.8% | PASS |
| file_writes | `types_delete_insert` | 69.92ms | 46.69ms | 0.7× | 4.6% | PASS |
| file_writes | `oltp_read_write` | 120.64ms | 81.59ms | 0.7× | 4.0% | PASS |
| ac_reads | `oltp_point_select` | 28.83ms | 12.50ms | 0.4× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 10.62ms | 6.22ms | 0.6× | 0.8% | PASS |
| ac_reads | `oltp_sum_range` | 10.03ms | 3.27ms | 0.3× | 1.6% | PASS |
| ac_reads | `oltp_order_range` | 2.60ms | 1.29ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_distinct_range` | 3.49ms | 1.93ms | 0.6× | 1.0% | PASS |
| ac_reads | `oltp_index_scan` | 4.51ms | 2.22ms | 0.5× | 1.2% | PASS |
| ac_reads | `select_random_points` | 13.31ms | 6.70ms | 0.5× | 1.6% | PASS |
| ac_reads | `select_random_ranges` | 4.88ms | 1.70ms | 0.3× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 7.47ms | 1.82ms | 0.2× | 1.5% | PASS |
| ac_reads | `groupby_scan` | 28.72ms | 13.78ms | 0.5× | 0.5% | PASS |
| ac_reads | `index_join` | 5.90ms | 3.52ms | 0.6× | 1.6% | PASS |
| ac_reads | `index_join_scan` | 2.98ms | 2.05ms | 0.7× | 1.4% | PASS |
| ac_reads | `types_table_scan` | 948.15ms | 153.24ms | 0.2× | 0.2% | PASS |
| ac_reads | `table_scan` | 1.06s | 173.58ms | 0.2× | 0.3% | PASS |
| ac_reads | `oltp_read_only` | 102.42ms | 53.20ms | 0.5× | 0.5% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 25.91ms | 34.85ms | 1.3× | 1.7% | PASS |
| ac_writes | `oltp_insert_ac` | 28.80ms | 40.01ms | 1.4× | 2.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 31.48ms | 55.90ms | 1.8× | 3.1% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 26.02ms | 37.66ms | 1.4× | 1.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 28.25ms | 44.40ms | 1.6× | 1.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 28.34ms | 43.45ms | 1.5× | 1.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 29.32ms | 36.99ms | 1.3× | 3.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 30.86ms | 45.28ms | 1.5× | 2.7% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 29.70ms | 8.88ms | 0.3× | 1.5% | PASS |
| mem_reads | `oltp_range_select` | 14.42ms | 6.95ms | 0.5× | 2.6% | PASS |
| mem_reads | `oltp_sum_range` | 12.86ms | 3.51ms | 0.3× | 1.9% | PASS |
| mem_reads | `oltp_order_range` | 2.85ms | 1.28ms | 0.5× | 1.6% | PASS |
| mem_reads | `oltp_distinct_range` | 3.64ms | 1.81ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 3.29ms | 1.74ms | 0.5× | 3.5% | PASS |
| mem_reads | `select_random_points` | 17.98ms | 8.71ms | 0.5× | 1.6% | PASS |
| mem_reads | `select_random_ranges` | 5.62ms | 1.53ms | 0.3× | 1.6% | PASS |
| mem_reads | `covering_index_scan` | 6.20ms | 1.51ms | 0.2× | 5.4% | PASS |
| mem_reads | `groupby_scan` | 30.18ms | 13.41ms | 0.4× | 0.8% | PASS |
| mem_reads | `index_join` | 9.23ms | 3.48ms | 0.4× | 2.8% | PASS |
| mem_reads | `index_join_scan` | 3.19ms | 2.44ms | 0.8× | 1.0% | PASS |
| mem_reads | `types_table_scan` | 1.05s | 148.06ms | 0.1× | 2.6% | PASS |
| mem_reads | `table_scan` | 1.10s | 165.43ms | 0.2× | 2.7% | PASS |
| mem_reads | `oltp_read_only` | 112.48ms | 46.40ms | 0.4× | 1.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 189.36ms | 80.20ms | 0.4× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 14.37ms | 10.79ms | 0.8× | 2.4% | PASS |
| mem_writes | `oltp_update_index` | 55.48ms | 44.12ms | 0.8× | 1.9% | PASS |
| mem_writes | `oltp_update_non_index` | 41.79ms | 25.97ms | 0.6× | 1.7% | PASS |
| mem_writes | `oltp_delete_insert` | 45.64ms | 31.08ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 23.89ms | 19.16ms | 0.8× | 1.6% | PASS |
| mem_writes | `types_delete_insert` | 33.28ms | 17.01ms | 0.5× | 1.8% | PASS |
| mem_writes | `oltp_read_write` | 88.41ms | 49.47ms | 0.6× | 2.2% | PASS |
| file_reads | `oltp_point_select` | 93.88ms | 23.11ms | 0.2× | 1.0% | PASS |
| file_reads | `oltp_range_select` | 21.81ms | 8.50ms | 0.4× | 1.3% | PASS |
| file_reads | `oltp_sum_range` | 19.84ms | 5.14ms | 0.3× | 1.5% | PASS |
| file_reads | `oltp_order_range` | 3.61ms | 1.49ms | 0.4× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 4.40ms | 2.03ms | 0.5× | 0.8% | PASS |
| file_reads | `oltp_index_scan` | 9.87ms | 3.56ms | 0.4× | 1.1% | PASS |
| file_reads | `select_random_points` | 26.35ms | 10.74ms | 0.4× | 2.0% | PASS |
| file_reads | `select_random_ranges` | 12.29ms | 3.06ms | 0.2× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 12.73ms | 3.17ms | 0.2× | 1.2% | PASS |
| file_reads | `groupby_scan` | 30.94ms | 13.66ms | 0.4× | 1.2% | PASS |
| file_reads | `index_join` | 13.25ms | 4.59ms | 0.3× | 1.3% | PASS |
| file_reads | `index_join_scan` | 4.05ms | 2.67ms | 0.7× | 2.2% | PASS |
| file_reads | `types_table_scan` | 932.52ms | 138.82ms | 0.1× | 3.5% | PASS |
| file_reads | `table_scan` | 1.07s | 162.82ms | 0.2× | 3.3% | PASS |
| file_reads | `oltp_read_only` | 205.70ms | 68.74ms | 0.3× | 1.6% | PASS |
| file_writes | `oltp_bulk_insert` | 296.84ms | 170.31ms | 0.6× | 9.9% | PASS |
| file_writes | `oltp_insert` | 35.78ms | 31.31ms | 0.9× | 6.8% | PASS |
| file_writes | `oltp_update_index` | 183.93ms | 126.25ms | 0.7× | 4.5% | PASS |
| file_writes | `oltp_update_non_index` | 167.33ms | 86.37ms | 0.5× | 14.7% | PASS |
| file_writes | `oltp_delete_insert` | 199.47ms | 97.48ms | 0.5× | 9.7% | PASS |
| file_writes | `oltp_write_only` | 137.01ms | 71.72ms | 0.5× | 12.8% | PASS |
| file_writes | `types_delete_insert` | 169.01ms | 61.11ms | 0.4× | 11.7% | PASS |
| file_writes | `oltp_read_write` | 277.35ms | 106.64ms | 0.4× | 32.7% | PASS |
| ac_reads | `oltp_point_select` | 51.49ms | 23.33ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_range_select` | 17.80ms | 8.64ms | 0.5× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 15.91ms | 5.35ms | 0.3× | 1.4% | PASS |
| ac_reads | `oltp_order_range` | 3.33ms | 1.51ms | 0.5× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 4.07ms | 2.05ms | 0.5× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 5.85ms | 3.56ms | 0.6× | 1.1% | PASS |
| ac_reads | `select_random_points` | 22.82ms | 10.90ms | 0.5× | 2.9% | PASS |
| ac_reads | `select_random_ranges` | 8.21ms | 3.08ms | 0.4× | 1.5% | PASS |
| ac_reads | `covering_index_scan` | 8.69ms | 3.20ms | 0.4× | 1.4% | PASS |
| ac_reads | `groupby_scan` | 30.68ms | 13.79ms | 0.4× | 0.8% | PASS |
| ac_reads | `index_join` | 11.54ms | 4.74ms | 0.4× | 1.5% | PASS |
| ac_reads | `index_join_scan` | 3.71ms | 2.73ms | 0.7× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 949.34ms | 148.38ms | 0.2× | 3.4% | PASS |
| ac_reads | `table_scan` | 1.14s | 189.80ms | 0.2× | 4.1% | PASS |
| ac_reads | `oltp_read_only` | 149.76ms | 70.22ms | 0.5× | 1.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 25.07ms | 25.12ms | 1.0× | 47.2% | PASS |
| ac_writes | `oltp_insert_ac` | 22.37ms | 38.26ms | 1.7× | 20.8% | PASS |
| ac_writes | `oltp_update_index_ac` | 22.41ms | 61.91ms | 2.8× | 20.1% | FAIL |
| ac_writes | `oltp_update_non_index_ac` | 19.61ms | 35.43ms | 1.8× | 18.5% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 22.34ms | 50.20ms | 2.2× | 23.6% | PASS |
| ac_writes | `oltp_write_only_ac` | 23.31ms | 44.23ms | 1.9× | 18.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 21.31ms | 42.21ms | 2.0× | 26.2% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.43ms | 53.78ms | 1.8× | 25.8% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 28.82ms | 9.64ms | 0.3× | 4.2% | PASS |
| mem_reads | `oltp_range_select` | 11.99ms | 6.37ms | 0.5× | 2.9% | PASS |
| mem_reads | `oltp_sum_range` | 11.52ms | 3.39ms | 0.3× | 3.5% | PASS |
| mem_reads | `oltp_order_range` | 2.58ms | 1.21ms | 0.5× | 3.3% | PASS |
| mem_reads | `oltp_distinct_range` | 3.18ms | 1.64ms | 0.5× | 2.3% | PASS |
| mem_reads | `oltp_index_scan` | 3.20ms | 2.20ms | 0.7× | 4.5% | PASS |
| mem_reads | `select_random_points` | 19.93ms | 10.18ms | 0.5× | 4.4% | PASS |
| mem_reads | `select_random_ranges` | 5.33ms | 1.66ms | 0.3× | 3.3% | PASS |
| mem_reads | `covering_index_scan` | 5.17ms | 1.56ms | 0.3× | 10.2% | PASS |
| mem_reads | `groupby_scan` | 25.51ms | 11.84ms | 0.5× | 1.6% | PASS |
| mem_reads | `index_join` | 8.95ms | 3.56ms | 0.4× | 6.0% | PASS |
| mem_reads | `index_join_scan` | 2.96ms | 2.81ms | 0.9× | 9.5% | PASS |
| mem_reads | `types_table_scan` | 847.21ms | 120.76ms | 0.1× | 1.8% | PASS |
| mem_reads | `table_scan` | 958.17ms | 136.09ms | 0.1× | 1.2% | PASS |
| mem_reads | `oltp_read_only` | 100.01ms | 42.46ms | 0.4× | 4.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 177.48ms | 77.81ms | 0.4× | 1.1% | PASS |
| mem_writes | `oltp_insert` | 13.81ms | 10.24ms | 0.7× | 2.0% | PASS |
| mem_writes | `oltp_update_index` | 53.52ms | 43.07ms | 0.8× | 2.1% | PASS |
| mem_writes | `oltp_update_non_index` | 42.56ms | 25.69ms | 0.6× | 1.8% | PASS |
| mem_writes | `oltp_delete_insert` | 43.95ms | 31.82ms | 0.7× | 1.7% | PASS |
| mem_writes | `oltp_write_only` | 23.69ms | 19.69ms | 0.8× | 1.9% | PASS |
| mem_writes | `types_delete_insert` | 32.20ms | 17.27ms | 0.5× | 2.4% | PASS |
| mem_writes | `oltp_read_write` | 68.56ms | 45.79ms | 0.7× | 2.8% | PASS |
| file_reads | `oltp_point_select` | 97.34ms | 25.95ms | 0.3× | 2.4% | PASS |
| file_reads | `oltp_range_select` | 20.67ms | 8.78ms | 0.4× | 3.5% | PASS |
| file_reads | `oltp_sum_range` | 19.81ms | 5.50ms | 0.3× | 2.4% | PASS |
| file_reads | `oltp_order_range` | 3.59ms | 1.55ms | 0.4× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 4.15ms | 1.96ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_index_scan` | 10.22ms | 4.05ms | 0.4× | 2.0% | PASS |
| file_reads | `select_random_points` | 28.87ms | 12.36ms | 0.4× | 4.1% | PASS |
| file_reads | `select_random_ranges` | 12.56ms | 3.44ms | 0.3× | 2.1% | PASS |
| file_reads | `covering_index_scan` | 12.86ms | 3.70ms | 0.3× | 1.5% | PASS |
| file_reads | `groupby_scan` | 27.46ms | 12.73ms | 0.5× | 2.1% | PASS |
| file_reads | `index_join` | 13.94ms | 5.48ms | 0.4× | 2.7% | PASS |
| file_reads | `index_join_scan` | 4.18ms | 3.24ms | 0.8× | 3.3% | PASS |
| file_reads | `types_table_scan` | 876.86ms | 124.40ms | 0.1× | 2.1% | PASS |
| file_reads | `table_scan` | 1.04s | 151.09ms | 0.1× | 7.3% | PASS |
| file_reads | `oltp_read_only` | 188.25ms | 64.46ms | 0.3× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 238.70ms | 137.92ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_insert` | 23.83ms | 27.25ms | 1.1× | 10.7% | PASS |
| file_writes | `oltp_update_index` | 150.63ms | 109.06ms | 0.7× | 2.7% | PASS |
| file_writes | `oltp_update_non_index` | 129.80ms | 75.97ms | 0.6× | 6.3% | PASS |
| file_writes | `oltp_delete_insert` | 156.69ms | 87.41ms | 0.6× | 2.9% | PASS |
| file_writes | `oltp_write_only` | 110.33ms | 58.57ms | 0.5× | 2.5% | PASS |
| file_writes | `types_delete_insert` | 117.83ms | 49.80ms | 0.4× | 5.3% | PASS |
| file_writes | `oltp_read_write` | 169.91ms | 88.37ms | 0.5× | 4.7% | PASS |
| ac_reads | `oltp_point_select` | 54.07ms | 26.37ms | 0.5× | 2.6% | PASS |
| ac_reads | `oltp_range_select` | 14.95ms | 8.07ms | 0.5× | 2.5% | PASS |
| ac_reads | `oltp_sum_range` | 14.53ms | 5.28ms | 0.4× | 2.3% | PASS |
| ac_reads | `oltp_order_range` | 3.05ms | 1.48ms | 0.5× | 2.2% | PASS |
| ac_reads | `oltp_distinct_range` | 3.59ms | 1.89ms | 0.5× | 1.7% | PASS |
| ac_reads | `oltp_index_scan` | 5.68ms | 3.85ms | 0.7× | 1.1% | PASS |
| ac_reads | `select_random_points` | 20.96ms | 11.38ms | 0.5× | 3.4% | PASS |
| ac_reads | `select_random_ranges` | 7.67ms | 3.22ms | 0.4× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 7.82ms | 3.41ms | 0.4× | 2.4% | PASS |
| ac_reads | `groupby_scan` | 25.53ms | 11.96ms | 0.5× | 1.3% | PASS |
| ac_reads | `index_join` | 10.95ms | 5.26ms | 0.5× | 2.1% | PASS |
| ac_reads | `index_join_scan` | 4.14ms | 3.69ms | 0.9× | 3.4% | PASS |
| ac_reads | `types_table_scan` | 924.09ms | 134.69ms | 0.1× | 2.4% | PASS |
| ac_reads | `table_scan` | 1.10s | 194.60ms | 0.2× | 10.8% | PASS |
| ac_reads | `oltp_read_only` | 145.98ms | 71.25ms | 0.5× | 1.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 28.26ms | 30.11ms | 1.1× | 4.4% | PASS |
| ac_writes | `oltp_insert_ac` | 31.37ms | 41.59ms | 1.3× | 7.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 31.79ms | 57.10ms | 1.8× | 1.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 26.45ms | 33.94ms | 1.3× | 2.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 30.98ms | 41.57ms | 1.3× | 2.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 30.35ms | 39.98ms | 1.3× | 3.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 24.26ms | 36.72ms | 1.5× | 2.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 34.76ms | 45.69ms | 1.3× | 2.9% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.72ms | 8.74ms | 0.4× | 1.3% | PASS |
| mem_reads | `oltp_range_select` | 16.33ms | 10.02ms | 0.6× | 0.8% | PASS |
| mem_reads | `oltp_sum_range` | 15.76ms | 3.32ms | 0.2× | 1.1% | PASS |
| mem_reads | `oltp_order_range` | 2.95ms | 1.62ms | 0.5× | 2.1% | PASS |
| mem_reads | `oltp_distinct_range` | 3.68ms | 2.12ms | 0.6× | 1.5% | PASS |
| mem_reads | `oltp_index_scan` | 3.64ms | 2.04ms | 0.6× | 1.8% | PASS |
| mem_reads | `select_random_points` | 23.51ms | 9.67ms | 0.4× | 1.7% | PASS |
| mem_reads | `select_random_ranges` | 5.78ms | 1.34ms | 0.2× | 1.9% | PASS |
| mem_reads | `covering_index_scan` | 5.34ms | 1.31ms | 0.2× | 1.2% | PASS |
| mem_reads | `groupby_scan` | 27.06ms | 15.72ms | 0.6× | 0.5% | PASS |
| mem_reads | `index_join` | 6.43ms | 3.90ms | 0.6× | 1.4% | PASS |
| mem_reads | `index_join_scan` | 3.25ms | 2.54ms | 0.8× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 886.74ms | 147.44ms | 0.2× | 3.0% | PASS |
| mem_reads | `table_scan` | 1.32s | 163.03ms | 0.1× | 1.4% | PASS |
| mem_reads | `oltp_read_only` | 116.91ms | 57.43ms | 0.5× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 164.97ms | 60.49ms | 0.4× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 13.59ms | 7.62ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_update_index` | 53.05ms | 37.34ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 38.49ms | 22.03ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 38.83ms | 25.66ms | 0.7× | 1.5% | PASS |
| mem_writes | `oltp_write_only` | 21.48ms | 15.28ms | 0.7× | 1.2% | PASS |
| mem_writes | `types_delete_insert` | 24.31ms | 16.52ms | 0.7× | 1.3% | PASS |
| mem_writes | `oltp_read_write` | 76.89ms | 48.09ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 47.70ms | 12.80ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 18.90ms | 10.57ms | 0.6× | 1.4% | PASS |
| file_reads | `oltp_sum_range` | 18.26ms | 3.87ms | 0.2× | 1.7% | PASS |
| file_reads | `oltp_order_range` | 3.26ms | 1.76ms | 0.5× | 2.2% | PASS |
| file_reads | `oltp_distinct_range` | 4.04ms | 2.25ms | 0.6× | 2.0% | PASS |
| file_reads | `oltp_index_scan` | 6.35ms | 2.63ms | 0.4× | 2.6% | PASS |
| file_reads | `select_random_points` | 26.66ms | 10.55ms | 0.4× | 3.2% | PASS |
| file_reads | `select_random_ranges` | 8.35ms | 1.85ms | 0.2× | 2.3% | PASS |
| file_reads | `covering_index_scan` | 8.02ms | 1.85ms | 0.2× | 1.7% | PASS |
| file_reads | `groupby_scan` | 27.59ms | 15.95ms | 0.6× | 2.2% | PASS |
| file_reads | `index_join` | 8.13ms | 4.45ms | 0.5× | 5.5% | PASS |
| file_reads | `index_join_scan` | 3.70ms | 2.73ms | 0.7× | 5.7% | PASS |
| file_reads | `types_table_scan` | 870.61ms | 147.53ms | 0.2× | 2.4% | PASS |
| file_reads | `table_scan` | 1.14s | 163.31ms | 0.1× | 4.8% | PASS |
| file_reads | `oltp_read_only` | 145.54ms | 64.08ms | 0.4× | 1.7% | PASS |
| file_writes | `oltp_bulk_insert` | 212.04ms | 109.32ms | 0.5× | 4.3% | PASS |
| file_writes | `oltp_insert` | 21.07ms | 17.76ms | 0.8× | 10.1% | PASS |
| file_writes | `oltp_update_index` | 149.57ms | 90.72ms | 0.6× | 4.5% | PASS |
| file_writes | `oltp_update_non_index` | 124.40ms | 66.80ms | 0.5× | 5.9% | PASS |
| file_writes | `oltp_delete_insert` | 115.30ms | 69.36ms | 0.6× | 4.5% | PASS |
| file_writes | `oltp_write_only` | 84.08ms | 59.11ms | 0.7× | 4.3% | PASS |
| file_writes | `types_delete_insert` | 74.77ms | 48.89ms | 0.7× | 4.6% | PASS |
| file_writes | `oltp_read_write` | 142.13ms | 89.83ms | 0.6× | 2.7% | PASS |
| ac_reads | `oltp_point_select` | 31.93ms | 12.87ms | 0.4× | 1.3% | PASS |
| ac_reads | `oltp_range_select` | 17.14ms | 10.54ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_sum_range` | 16.32ms | 3.81ms | 0.2× | 1.5% | PASS |
| ac_reads | `oltp_order_range` | 3.04ms | 1.71ms | 0.6× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.83ms | 2.22ms | 0.6× | 1.7% | PASS |
| ac_reads | `oltp_index_scan` | 4.81ms | 2.60ms | 0.5× | 2.4% | PASS |
| ac_reads | `select_random_points` | 24.34ms | 10.35ms | 0.4× | 2.9% | PASS |
| ac_reads | `select_random_ranges` | 6.66ms | 1.83ms | 0.3× | 1.7% | PASS |
| ac_reads | `covering_index_scan` | 6.43ms | 1.86ms | 0.3× | 1.9% | PASS |
| ac_reads | `groupby_scan` | 27.16ms | 15.83ms | 0.6× | 0.8% | PASS |
| ac_reads | `index_join` | 7.22ms | 4.40ms | 0.6× | 2.1% | PASS |
| ac_reads | `index_join_scan` | 3.52ms | 2.67ms | 0.8× | 4.7% | PASS |
| ac_reads | `types_table_scan` | 857.31ms | 147.60ms | 0.2× | 1.2% | PASS |
| ac_reads | `table_scan` | 1.08s | 162.33ms | 0.2× | 2.5% | PASS |
| ac_reads | `oltp_read_only` | 126.09ms | 63.39ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 32.38ms | 39.94ms | 1.2× | 3.5% | PASS |
| ac_writes | `oltp_insert_ac` | 34.27ms | 47.09ms | 1.4× | 3.6% | PASS |
| ac_writes | `oltp_update_index_ac` | 35.80ms | 55.99ms | 1.6× | 4.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 33.06ms | 43.49ms | 1.3× | 3.9% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 35.02ms | 50.12ms | 1.4× | 5.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 34.49ms | 47.82ms | 1.4× | 5.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 31.82ms | 42.82ms | 1.3× | 4.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 38.99ms | 52.14ms | 1.3× | 3.7% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 35s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 1,802 | 1,839 | 1.02× | 2,531 | 2,321 | 0.92× |
| `orm` | 73 | 63 | 0.86× | 221 | 101 | 0.46× |
| `cte` | 75 | 66 | 0.88× | 64 | 68 | 1.06× |
| `json` | 358 | 338 | 0.94× | 1,284 | 1,111 | 0.87× |
| `fp` | 34 | 34 | 1.00× | 33 | 38 | 1.15× |
| `parsenumber` | 13 | 2 | 0.15× | 13 | 2 | 0.15× |
| `orindex` | 262 | 243 | 0.93× | 266 | 247 | 0.93× |
| `star` | 20 | 23 | 1.15× | 25 | 33 | 1.32× |
| `app` | 50 | 30 | 0.60× | 152 | 167 | 1.10× |
| **TOTAL** | **2,687** | **2,638** | **0.98×** | **4,589** | **4,088** | **0.89×** |

## Version-control latency

Wall time: 4m 55s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 18.11ms | 22.00ms | 82.3% | 1.9% | PASS |
| `status_dirty_many_tables` | 19.91ms | 24.00ms | 83.0% | 0.9% | PASS |
| `diff_regular_working_one_table` | 19.06ms | 23.00ms | 82.9% | 1.2% | PASS |
| `diff_regular_working_many_tables` | 19.86ms | 23.00ms | 86.4% | 1.2% | PASS |
| `diff_stat_working_many_tables` | 19.69ms | 23.00ms | 85.6% | 1.0% | PASS |
| `diff_schema_working_many_tables` | 20.52ms | 24.00ms | 85.5% | 1.2% | PASS |
| `branch_list_many_branches` | 16.92ms | 21.00ms | 80.6% | 1.3% | PASS |
| `branch_create_delete` | 20.14ms | 28.00ms | 71.9% | 1.4% | PASS |
| `at_literal_deep_history` | 17.07ms | 21.00ms | 81.3% | 1.0% | PASS |
| `diff_literal_deep_history` | 17.02ms | 21.00ms | 81.0% | 1.5% | PASS |
| `history_literal_deep_history` | 17.55ms | 22.00ms | 79.8% | 1.4% | PASS |
| `checkout_branch_clean` | 19.38ms | 22.00ms | 88.1% | 2.2% | PASS |
| `merge_data_no_conflicts` | 20.33ms | 25.00ms | 81.3% | 1.4% | PASS |
| `merge_data_secondary_index` | 248.67ms | 300.00ms | 82.9% | 0.3% | PASS |
| `merge_schema_no_conflicts` | 17.21ms | 21.00ms | 82.0% | 2.0% | PASS |
| `merge_data_conflicts` | 22.80ms | 26.00ms | 87.7% | 1.6% | PASS |
| `merge_data_conflicts_with_resolve` | 24.39ms | 29.00ms | 84.1% | 0.8% | PASS |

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

candidate: 53dab78.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 402.053 | 400.497–497.067 | 36.677 | 248.72 | 107967242 |
| push_initial | candidate | 544.856 | 542.738–549.441 | 184.834 | 183.53 | 107956976 |
| clone_initial | candidate | 674.587 | 653.343–683.960 | 183.833 | 148.24 | 108474990 |
| push_noop | candidate | 0.597 | 0.527–0.689 | 0.192 | — | 0 |
| fetch_noop | candidate | 0.066 | 0.064–0.078 | 0.068 | — | 0 |
| push_incremental | candidate | 52.687 | 49.679–65.124 | 33.377 | 18.98 | 7909775 |
| fetch_incremental | candidate | 60.704 | 59.486–62.439 | 40.249 | 16.47 | 7910084 |
| pull_fast_forward | candidate | 59.207 | 55.673–62.378 | 41.245 | 16.89 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.85 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.73 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 46.98 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 46.98 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 46.98 | 9.905 | 7.910 | 678 | 124 |
| fetch_incremental | candidate | 46.98 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 46.98 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 53dab78.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 2653.479 | 2635.751–2667.687 | 388.103 | 376.86 | 1079662637 |
| push_initial | candidate | 4007.723 | 4004.743–4023.240 | 1927.582 | 249.52 | 1079566479 |
| clone_initial | candidate | 2664.081 | 2652.096–2666.592 | 1910.316 | 375.36 | 1102407281 |
| push_noop | candidate | 0.692 | 0.641–0.743 | 0.300 | — | 0 |
| fetch_noop | candidate | 0.110 | 0.109–0.126 | 0.112 | — | 0 |
| push_incremental | candidate | 170.547 | 165.509–171.642 | 163.824 | 5.86 | 15821583 |
| fetch_incremental | candidate | 331.117 | 329.919–334.558 | 325.587 | 3.02 | 15822093 |
| pull_fast_forward | candidate | 282.434 | 277.468–291.581 | 275.838 | 3.54 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 139.71 | 1102.152 | 1079.567 | 23058 | 16530 |
| clone_initial | candidate | 144.10 | 1102.183 | 1103.453 | 23115 | 16950 |
| push_noop | candidate | 49.89 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.89 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.54 | 30.918 | 15.822 | 4107 | 245 |
| fetch_incremental | candidate | 49.89 | 42.126 | 15.822 | 5999 | 245 |
| pull_fast_forward | candidate | 49.89 | 42.129 | 16.868 | 6015 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
