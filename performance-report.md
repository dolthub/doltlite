# DoltLite Performance Report

> Nightly result: **FAIL**
>
> Generated: 2026-12-28 11:01 UTC
>
> Commit: [`167407058ce4fe008ac7d7d17110575fe309aecf`](https://github.com/dolthub/doltlite/commit/167407058ce4fe008ac7d7d17110575fe309aecf)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/52267099028)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.42× | 1.8% | **PASS** |
| Writes | 0.64× | 1.5% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.36× | 1.2% | **PASS** |
| Writes | 0.60× | 2.4% | **PASS** |
| Autocommit writes | 1.50× | 3.3% | **PASS** |

The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average. Durable autocommit writes use 2.65× and 2.15× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

### Rolling 14-day in-memory drift

Compares today's in-memory paired ratios against the lower quartile (25th percentile) of the last 14 nightly reports. Section averages fail above +8% (and +0.03×); 4-suite workload averages fail above +15% (and +0.08×).

| Scope | Baseline (p25) | Current | Drift | Result |
|---|---:|---:|---:|---|
| In-memory Reads | 0.41× | 0.42× | +1.9% (+0.01×) | **PASS** |
| In-memory Writes | 0.63× | 0.64× | +1.2% (+0.01×) | **PASS** |
| Worst workload (`index_join_scan`) | 0.73× | 0.82× | +13.3% (+0.10×) | **PASS** |

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 0.38× | 1.4% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 0.41× | 1.4% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 0.47× | 2.8% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 0.41× | 2.6% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 0.62× | 1.3% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 0.65× | 1.6% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 0.67× | 1.0% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 0.61× | 2.0% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.34× | 1.1% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.38× | 1.2% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.37× | 1.1% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 0.37× | 1.6% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.50× | 1.8% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 0.66× | 1.7% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 0.69× | 3.4% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 0.56× | 4.6% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 0.43× | 1.6% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 0.42× | 1.2% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 0.50× | 1.0% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 0.48× | 1.8% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.46× | 3.8% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 1.71× | 4.2% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 1.51× | 2.5% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 1.32× | 3.1% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 25.23ms | 7.97ms | 0.3× | 1.7% | PASS |
| mem_reads | `oltp_range_select` | 10.83ms | 6.40ms | 0.6× | 1.3% | PASS |
| mem_reads | `oltp_sum_range` | 9.98ms | 2.40ms | 0.2× | 1.4% | PASS |
| mem_reads | `oltp_order_range` | 2.57ms | 1.29ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.64ms | 2.03ms | 0.6× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 3.88ms | 1.53ms | 0.4× | 2.0% | PASS |
| mem_reads | `select_random_points` | 13.31ms | 5.59ms | 0.4× | 2.3% | PASS |
| mem_reads | `select_random_ranges` | 4.62ms | 1.17ms | 0.3× | 2.8% | PASS |
| mem_reads | `covering_index_scan` | 7.88ms | 1.29ms | 0.2× | 1.6% | PASS |
| mem_reads | `groupby_scan` | 30.15ms | 15.78ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 5.81ms | 2.87ms | 0.5× | 0.9% | PASS |
| mem_reads | `index_join_scan` | 3.25ms | 1.82ms | 0.6× | 0.9% | PASS |
| mem_reads | `types_table_scan` | 1.06s | 146.81ms | 0.1× | 0.9% | PASS |
| mem_reads | `table_scan` | 1.23s | 165.72ms | 0.1× | 1.6% | PASS |
| mem_reads | `oltp_read_only` | 107.21ms | 50.20ms | 0.5× | 1.7% | PASS |
| mem_writes | `oltp_bulk_insert` | 179.99ms | 71.30ms | 0.4× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 15.39ms | 8.83ms | 0.6× | 1.1% | PASS |
| mem_writes | `oltp_update_index` | 51.95ms | 38.59ms | 0.7× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 36.66ms | 22.58ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 46.21ms | 29.91ms | 0.6× | 1.2% | PASS |
| mem_writes | `oltp_write_only` | 22.48ms | 16.72ms | 0.7× | 1.4% | PASS |
| mem_writes | `types_delete_insert` | 25.18ms | 15.03ms | 0.6× | 1.7% | PASS |
| mem_writes | `oltp_read_write` | 67.78ms | 43.38ms | 0.6× | 1.3% | PASS |
| file_reads | `oltp_point_select` | 88.82ms | 22.23ms | 0.3× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 17.00ms | 7.83ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_sum_range` | 16.50ms | 3.83ms | 0.2× | 0.9% | PASS |
| file_reads | `oltp_order_range` | 3.33ms | 1.51ms | 0.5× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 4.44ms | 2.23ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 10.48ms | 3.19ms | 0.3× | 1.1% | PASS |
| file_reads | `select_random_points` | 20.27ms | 7.16ms | 0.4× | 1.7% | PASS |
| file_reads | `select_random_ranges` | 11.27ms | 2.69ms | 0.2× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 14.58ms | 2.87ms | 0.2× | 1.6% | PASS |
| file_reads | `groupby_scan` | 30.88ms | 16.00ms | 0.5× | 1.0% | PASS |
| file_reads | `index_join` | 9.48ms | 3.85ms | 0.4× | 1.2% | PASS |
| file_reads | `index_join_scan` | 4.15ms | 2.04ms | 0.5× | 1.5% | PASS |
| file_reads | `types_table_scan` | 1.04s | 147.02ms | 0.1× | 0.5% | PASS |
| file_reads | `table_scan` | 1.16s | 165.17ms | 0.1× | 0.6% | PASS |
| file_reads | `oltp_read_only` | 197.91ms | 69.84ms | 0.4× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 195.91ms | 84.13ms | 0.4× | 1.3% | PASS |
| file_writes | `oltp_insert` | 21.89ms | 10.30ms | 0.5× | 1.9% | PASS |
| file_writes | `oltp_update_index` | 79.03ms | 45.54ms | 0.6× | 1.7% | PASS |
| file_writes | `oltp_update_non_index` | 60.03ms | 28.32ms | 0.5× | 3.0% | PASS |
| file_writes | `oltp_delete_insert` | 68.92ms | 35.98ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_write_only` | 44.16ms | 22.09ms | 0.5× | 2.2% | PASS |
| file_writes | `types_delete_insert` | 40.57ms | 20.28ms | 0.5× | 1.8% | PASS |
| file_writes | `oltp_read_write` | 92.51ms | 48.61ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_point_select` | 46.25ms | 22.40ms | 0.5× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 13.26ms | 7.87ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_sum_range` | 12.61ms | 3.90ms | 0.3× | 1.6% | PASS |
| ac_reads | `oltp_order_range` | 2.97ms | 1.52ms | 0.5× | 2.0% | PASS |
| ac_reads | `oltp_distinct_range` | 3.99ms | 2.22ms | 0.6× | 1.1% | PASS |
| ac_reads | `oltp_index_scan` | 6.22ms | 3.20ms | 0.5× | 1.8% | PASS |
| ac_reads | `select_random_points` | 16.02ms | 7.20ms | 0.4× | 2.2% | PASS |
| ac_reads | `select_random_ranges` | 6.97ms | 2.70ms | 0.4× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 10.51ms | 2.90ms | 0.3× | 2.2% | PASS |
| ac_reads | `groupby_scan` | 30.51ms | 15.97ms | 0.5× | 1.0% | PASS |
| ac_reads | `index_join` | 7.20ms | 3.89ms | 0.5× | 1.9% | PASS |
| ac_reads | `index_join_scan` | 3.69ms | 2.05ms | 0.6× | 1.8% | PASS |
| ac_reads | `types_table_scan` | 1.06s | 147.45ms | 0.1× | 1.1% | PASS |
| ac_reads | `table_scan` | 1.18s | 165.36ms | 0.1× | 1.0% | PASS |
| ac_reads | `oltp_read_only` | 135.95ms | 70.24ms | 0.5× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.51ms | 26.54ms | 1.2× | 2.9% | PASS |
| ac_writes | `oltp_insert_ac` | 21.84ms | 32.61ms | 1.5× | 5.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 24.66ms | 39.22ms | 1.6× | 3.6% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.40ms | 28.38ms | 1.3× | 5.0% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 21.82ms | 34.50ms | 1.6× | 3.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 22.40ms | 34.01ms | 1.5× | 3.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 19.32ms | 29.52ms | 1.5× | 3.3% | PASS |
| ac_writes | `oltp_read_write_ac` | 26.20ms | 37.09ms | 1.4× | 2.1% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 33.43ms | 10.02ms | 0.3× | 1.6% | PASS |
| mem_reads | `oltp_range_select` | 14.50ms | 7.23ms | 0.5× | 1.1% | PASS |
| mem_reads | `oltp_sum_range` | 14.20ms | 3.71ms | 0.3× | 1.3% | PASS |
| mem_reads | `oltp_order_range` | 3.04ms | 1.42ms | 0.5× | 1.3% | PASS |
| mem_reads | `oltp_distinct_range` | 3.95ms | 2.06ms | 0.5× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 3.67ms | 2.07ms | 0.6× | 2.0% | PASS |
| mem_reads | `select_random_points` | 21.32ms | 11.01ms | 0.5× | 1.6% | PASS |
| mem_reads | `select_random_ranges` | 5.80ms | 1.64ms | 0.3× | 1.4% | PASS |
| mem_reads | `covering_index_scan` | 6.78ms | 1.62ms | 0.2× | 1.5% | PASS |
| mem_reads | `groupby_scan` | 33.27ms | 15.33ms | 0.5× | 0.8% | PASS |
| mem_reads | `index_join` | 10.74ms | 4.34ms | 0.4× | 1.4% | PASS |
| mem_reads | `index_join_scan` | 3.27ms | 2.75ms | 0.8× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 1.03s | 170.65ms | 0.2× | 1.5% | PASS |
| mem_reads | `table_scan` | 1.22s | 192.62ms | 0.2× | 2.8% | PASS |
| mem_reads | `oltp_read_only` | 119.54ms | 53.50ms | 0.4× | 1.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 193.81ms | 82.32ms | 0.4× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 15.47ms | 11.01ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_update_index` | 58.79ms | 46.78ms | 0.8× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 41.91ms | 25.85ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_delete_insert` | 47.80ms | 31.45ms | 0.7× | 2.3% | PASS |
| mem_writes | `oltp_write_only` | 24.44ms | 19.04ms | 0.8× | 1.7% | PASS |
| mem_writes | `types_delete_insert` | 33.88ms | 20.02ms | 0.6× | 1.6% | PASS |
| mem_writes | `oltp_read_write` | 83.07ms | 53.83ms | 0.6× | 1.5% | PASS |
| file_reads | `oltp_point_select` | 59.75ms | 15.59ms | 0.3× | 1.1% | PASS |
| file_reads | `oltp_range_select` | 17.53ms | 8.08ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_sum_range` | 17.21ms | 4.47ms | 0.3× | 1.7% | PASS |
| file_reads | `oltp_order_range` | 3.40ms | 1.52ms | 0.4× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 4.35ms | 2.18ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 6.70ms | 2.85ms | 0.4× | 1.2% | PASS |
| file_reads | `select_random_points` | 25.04ms | 11.99ms | 0.5× | 1.0% | PASS |
| file_reads | `select_random_ranges` | 8.96ms | 2.28ms | 0.3× | 1.0% | PASS |
| file_reads | `covering_index_scan` | 9.85ms | 2.33ms | 0.2× | 1.2% | PASS |
| file_reads | `groupby_scan` | 34.11ms | 15.67ms | 0.5× | 1.0% | PASS |
| file_reads | `index_join` | 12.82ms | 4.88ms | 0.4× | 0.9% | PASS |
| file_reads | `index_join_scan` | 3.74ms | 2.90ms | 0.8× | 1.7% | PASS |
| file_reads | `types_table_scan` | 1.07s | 172.65ms | 0.2× | 3.2% | PASS |
| file_reads | `table_scan` | 1.22s | 193.89ms | 0.2× | 2.3% | PASS |
| file_reads | `oltp_read_only` | 165.29ms | 63.28ms | 0.4× | 1.2% | PASS |
| file_writes | `oltp_bulk_insert` | 287.12ms | 171.03ms | 0.6× | 1.3% | PASS |
| file_writes | `oltp_insert` | 33.45ms | 38.01ms | 1.1× | 2.5% | PASS |
| file_writes | `oltp_update_index` | 193.44ms | 143.11ms | 0.7× | 1.5% | PASS |
| file_writes | `oltp_update_non_index` | 170.66ms | 97.90ms | 0.6× | 4.2% | PASS |
| file_writes | `oltp_delete_insert` | 202.55ms | 110.88ms | 0.5× | 1.2% | PASS |
| file_writes | `oltp_write_only` | 136.00ms | 82.84ms | 0.6× | 0.9% | PASS |
| file_writes | `types_delete_insert` | 159.74ms | 69.91ms | 0.4× | 4.9% | PASS |
| file_writes | `oltp_read_write` | 195.90ms | 116.14ms | 0.6× | 1.9% | PASS |
| ac_reads | `oltp_point_select` | 40.69ms | 15.34ms | 0.4× | 1.1% | PASS |
| ac_reads | `oltp_range_select` | 15.54ms | 7.92ms | 0.5× | 1.0% | PASS |
| ac_reads | `oltp_sum_range` | 15.20ms | 4.38ms | 0.3× | 1.3% | PASS |
| ac_reads | `oltp_order_range` | 3.18ms | 1.50ms | 0.5× | 1.4% | PASS |
| ac_reads | `oltp_distinct_range` | 4.07ms | 2.14ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_index_scan` | 4.83ms | 2.78ms | 0.6× | 1.2% | PASS |
| ac_reads | `select_random_points` | 22.71ms | 11.79ms | 0.5× | 1.2% | PASS |
| ac_reads | `select_random_ranges` | 6.97ms | 2.25ms | 0.3× | 1.2% | PASS |
| ac_reads | `covering_index_scan` | 7.68ms | 2.27ms | 0.3× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 32.99ms | 15.29ms | 0.5× | 0.9% | PASS |
| ac_reads | `index_join` | 11.59ms | 4.78ms | 0.4× | 1.1% | PASS |
| ac_reads | `index_join_scan` | 3.53ms | 2.87ms | 0.8× | 1.6% | PASS |
| ac_reads | `types_table_scan` | 991.07ms | 168.35ms | 0.2× | 0.6% | PASS |
| ac_reads | `table_scan` | 1.18s | 190.15ms | 0.2× | 2.6% | PASS |
| ac_reads | `oltp_read_only` | 139.61ms | 63.88ms | 0.5× | 1.4% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 30.18ms | 34.99ms | 1.2× | 3.9% | PASS |
| ac_writes | `oltp_insert_ac` | 31.96ms | 48.20ms | 1.5× | 3.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 32.41ms | 72.96ms | 2.3× | 5.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 29.36ms | 46.49ms | 1.6× | 3.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 32.22ms | 61.85ms | 1.9× | 3.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 31.99ms | 60.14ms | 1.9× | 4.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 30.97ms | 48.34ms | 1.6× | 4.8% | PASS |
| ac_writes | `oltp_read_write_ac` | 36.72ms | 64.08ms | 1.7× | 4.4% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 18.95ms | 7.16ms | 0.4× | 4.1% | PASS |
| mem_reads | `oltp_range_select` | 8.12ms | 4.87ms | 0.6× | 3.6% | PASS |
| mem_reads | `oltp_sum_range` | 7.66ms | 2.64ms | 0.3× | 2.9% | PASS |
| mem_reads | `oltp_order_range` | 1.80ms | 939µs | 0.5× | 2.8% | PASS |
| mem_reads | `oltp_distinct_range` | 2.32ms | 1.27ms | 0.5× | 2.7% | PASS |
| mem_reads | `oltp_index_scan` | 2.24ms | 1.44ms | 0.6× | 4.0% | PASS |
| mem_reads | `select_random_points` | 12.22ms | 7.22ms | 0.6× | 7.2% | PASS |
| mem_reads | `select_random_ranges` | 3.46ms | 1.18ms | 0.3× | 5.2% | PASS |
| mem_reads | `covering_index_scan` | 3.87ms | 1.02ms | 0.3× | 3.0% | PASS |
| mem_reads | `groupby_scan` | 18.60ms | 8.91ms | 0.5× | 1.5% | PASS |
| mem_reads | `index_join` | 6.66ms | 2.70ms | 0.4× | 1.2% | PASS |
| mem_reads | `index_join_scan` | 1.99ms | 2.29ms | 1.1× | 2.4% | PASS |
| mem_reads | `types_table_scan` | 644.79ms | 92.96ms | 0.1× | 0.7% | PASS |
| mem_reads | `table_scan` | 729.16ms | 104.52ms | 0.1× | 0.7% | PASS |
| mem_reads | `oltp_read_only` | 69.75ms | 32.19ms | 0.5× | 1.2% | PASS |
| mem_writes | `oltp_bulk_insert` | 136.37ms | 58.40ms | 0.4× | 0.9% | PASS |
| mem_writes | `oltp_insert` | 10.51ms | 7.52ms | 0.7× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 37.66ms | 30.84ms | 0.8× | 1.4% | PASS |
| mem_writes | `oltp_update_non_index` | 28.24ms | 18.01ms | 0.6× | 1.5% | PASS |
| mem_writes | `oltp_delete_insert` | 30.55ms | 22.34ms | 0.7× | 0.9% | PASS |
| mem_writes | `oltp_write_only` | 16.29ms | 13.45ms | 0.8× | 1.1% | PASS |
| mem_writes | `types_delete_insert` | 22.04ms | 12.01ms | 0.5× | 2.6% | PASS |
| mem_writes | `oltp_read_write` | 49.25ms | 33.71ms | 0.7× | 0.9% | PASS |
| file_reads | `oltp_point_select` | 68.47ms | 18.84ms | 0.3× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 14.07ms | 6.09ms | 0.4× | 1.1% | PASS |
| file_reads | `oltp_sum_range` | 13.71ms | 3.91ms | 0.3× | 1.1% | PASS |
| file_reads | `oltp_order_range` | 2.56ms | 1.12ms | 0.4× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.05ms | 1.45ms | 0.5× | 1.1% | PASS |
| file_reads | `oltp_index_scan` | 7.51ms | 2.86ms | 0.4× | 1.1% | PASS |
| file_reads | `select_random_points` | 18.71ms | 8.54ms | 0.5× | 1.0% | PASS |
| file_reads | `select_random_ranges` | 9.07ms | 2.48ms | 0.3× | 0.9% | PASS |
| file_reads | `covering_index_scan` | 9.17ms | 2.51ms | 0.3× | 1.3% | PASS |
| file_reads | `groupby_scan` | 19.68ms | 9.20ms | 0.5× | 0.7% | PASS |
| file_reads | `index_join` | 10.04ms | 3.65ms | 0.4× | 1.1% | PASS |
| file_reads | `index_join_scan` | 3.05ms | 2.51ms | 0.8× | 1.4% | PASS |
| file_reads | `types_table_scan` | 646.47ms | 92.57ms | 0.1× | 0.9% | PASS |
| file_reads | `table_scan` | 732.64ms | 105.04ms | 0.1× | 1.1% | PASS |
| file_reads | `oltp_read_only` | 139.03ms | 48.48ms | 0.3× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 198.92ms | 118.43ms | 0.6× | 1.2% | PASS |
| file_writes | `oltp_insert` | 19.00ms | 27.75ms | 1.5× | 2.3% | PASS |
| file_writes | `oltp_update_index` | 139.96ms | 104.97ms | 0.8× | 5.5% | PASS |
| file_writes | `oltp_update_non_index` | 119.36ms | 68.31ms | 0.6× | 3.5% | PASS |
| file_writes | `oltp_delete_insert` | 143.83ms | 83.52ms | 0.6× | 3.0% | PASS |
| file_writes | `oltp_write_only` | 105.70ms | 55.14ms | 0.5× | 4.0% | PASS |
| file_writes | `types_delete_insert` | 103.59ms | 46.56ms | 0.4× | 5.2% | PASS |
| file_writes | `oltp_read_write` | 139.66ms | 78.28ms | 0.6× | 3.3% | PASS |
| ac_reads | `oltp_point_select` | 36.08ms | 18.97ms | 0.5× | 0.8% | PASS |
| ac_reads | `oltp_range_select` | 10.52ms | 6.19ms | 0.6× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 10.16ms | 3.98ms | 0.4× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 2.16ms | 1.13ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_distinct_range` | 2.65ms | 1.46ms | 0.6× | 1.6% | PASS |
| ac_reads | `oltp_index_scan` | 4.03ms | 2.87ms | 0.7× | 1.0% | PASS |
| ac_reads | `select_random_points` | 14.72ms | 8.61ms | 0.6× | 2.1% | PASS |
| ac_reads | `select_random_ranges` | 5.56ms | 2.48ms | 0.4× | 1.0% | PASS |
| ac_reads | `covering_index_scan` | 5.59ms | 2.53ms | 0.5× | 1.6% | PASS |
| ac_reads | `groupby_scan` | 19.00ms | 9.15ms | 0.5× | 0.8% | PASS |
| ac_reads | `index_join` | 7.92ms | 3.66ms | 0.5× | 1.4% | PASS |
| ac_reads | `index_join_scan` | 2.65ms | 2.56ms | 1.0× | 1.9% | PASS |
| ac_reads | `types_table_scan` | 645.25ms | 93.03ms | 0.1× | 0.6% | PASS |
| ac_reads | `table_scan` | 727.63ms | 103.83ms | 0.1× | 0.9% | PASS |
| ac_reads | `oltp_read_only` | 94.41ms | 48.46ms | 0.5× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 25.25ms | 26.88ms | 1.1× | 2.6% | PASS |
| ac_writes | `oltp_insert_ac` | 27.35ms | 38.12ms | 1.4× | 2.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 27.52ms | 57.80ms | 2.1× | 2.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 23.53ms | 30.15ms | 1.3× | 2.7% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 27.04ms | 41.57ms | 1.5× | 2.8% | PASS |
| ac_writes | `oltp_write_only_ac` | 26.43ms | 40.34ms | 1.5× | 2.8% | PASS |
| ac_writes | `types_delete_insert_ac` | 19.48ms | 31.71ms | 1.6× | 1.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 29.18ms | 44.43ms | 1.5× | 1.8% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.12ms | 7.37ms | 0.3× | 3.1% | PASS |
| mem_reads | `oltp_range_select` | 12.32ms | 7.03ms | 0.6× | 2.6% | PASS |
| mem_reads | `oltp_sum_range` | 10.78ms | 2.74ms | 0.3× | 2.5% | PASS |
| mem_reads | `oltp_order_range` | 2.32ms | 1.22ms | 0.5× | 2.4% | PASS |
| mem_reads | `oltp_distinct_range` | 2.82ms | 1.53ms | 0.5× | 1.9% | PASS |
| mem_reads | `oltp_index_scan` | 2.92ms | 1.52ms | 0.5× | 4.7% | PASS |
| mem_reads | `select_random_points` | 17.27ms | 7.31ms | 0.4× | 3.4% | PASS |
| mem_reads | `select_random_ranges` | 4.02ms | 969µs | 0.2× | 3.6% | PASS |
| mem_reads | `covering_index_scan` | 3.93ms | 915µs | 0.2× | 7.1% | PASS |
| mem_reads | `groupby_scan` | 20.32ms | 11.10ms | 0.5× | 1.9% | PASS |
| mem_reads | `index_join` | 4.72ms | 2.46ms | 0.5× | 2.6% | PASS |
| mem_reads | `index_join_scan` | 2.74ms | 1.94ms | 0.7× | 9.1% | PASS |
| mem_reads | `types_table_scan` | 670.81ms | 93.45ms | 0.1× | 2.4% | PASS |
| mem_reads | `table_scan` | 839.36ms | 105.21ms | 0.1× | 3.3% | PASS |
| mem_reads | `oltp_read_only` | 84.73ms | 39.11ms | 0.5× | 2.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 142.30ms | 52.31ms | 0.4× | 1.4% | PASS |
| mem_writes | `oltp_insert` | 11.36ms | 6.72ms | 0.6× | 2.7% | PASS |
| mem_writes | `oltp_update_index` | 43.80ms | 30.20ms | 0.7× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 33.01ms | 18.05ms | 0.5× | 2.3% | PASS |
| mem_writes | `oltp_delete_insert` | 31.11ms | 21.25ms | 0.7× | 1.4% | PASS |
| mem_writes | `oltp_write_only` | 17.64ms | 13.02ms | 0.7× | 1.8% | PASS |
| mem_writes | `types_delete_insert` | 21.36ms | 12.89ms | 0.6× | 2.6% | PASS |
| mem_writes | `oltp_read_write` | 62.21ms | 38.02ms | 0.6× | 2.5% | PASS |
| file_reads | `oltp_point_select` | 73.68ms | 20.13ms | 0.3× | 1.6% | PASS |
| file_reads | `oltp_range_select` | 17.80ms | 8.42ms | 0.5× | 1.6% | PASS |
| file_reads | `oltp_sum_range` | 15.77ms | 3.92ms | 0.2× | 1.5% | PASS |
| file_reads | `oltp_order_range` | 2.87ms | 1.36ms | 0.5× | 1.7% | PASS |
| file_reads | `oltp_distinct_range` | 3.41ms | 1.72ms | 0.5× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 8.56ms | 3.05ms | 0.4× | 1.6% | PASS |
| file_reads | `select_random_points` | 24.58ms | 9.69ms | 0.4× | 1.6% | PASS |
| file_reads | `select_random_ranges` | 9.80ms | 2.38ms | 0.2× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 9.99ms | 2.54ms | 0.3× | 2.4% | PASS |
| file_reads | `groupby_scan` | 22.41ms | 11.87ms | 0.5× | 2.2% | PASS |
| file_reads | `index_join` | 8.26ms | 4.06ms | 0.5× | 4.1% | PASS |
| file_reads | `index_join_scan` | 3.63ms | 2.49ms | 0.7× | 4.7% | PASS |
| file_reads | `types_table_scan` | 776.37ms | 104.29ms | 0.1× | 1.9% | PASS |
| file_reads | `table_scan` | 904.34ms | 113.22ms | 0.1× | 2.6% | PASS |
| file_reads | `oltp_read_only` | 167.01ms | 60.04ms | 0.4× | 1.3% | PASS |
| file_writes | `oltp_bulk_insert` | 195.36ms | 101.36ms | 0.5× | 5.7% | PASS |
| file_writes | `oltp_insert` | 19.40ms | 10.33ms | 0.5× | 6.5% | PASS |
| file_writes | `oltp_update_index` | 148.42ms | 86.29ms | 0.6× | 3.9% | PASS |
| file_writes | `oltp_update_non_index` | 129.27ms | 61.09ms | 0.5× | 3.4% | PASS |
| file_writes | `oltp_delete_insert` | 120.77ms | 70.14ms | 0.6× | 2.4% | PASS |
| file_writes | `oltp_write_only` | 81.12ms | 50.69ms | 0.6× | 1.9% | PASS |
| file_writes | `types_delete_insert` | 77.09ms | 42.88ms | 0.6× | 8.2% | PASS |
| file_writes | `oltp_read_write` | 123.21ms | 76.89ms | 0.6× | 5.2% | PASS |
| ac_reads | `oltp_point_select` | 36.70ms | 19.04ms | 0.5× | 1.6% | PASS |
| ac_reads | `oltp_range_select` | 13.03ms | 8.16ms | 0.6× | 2.4% | PASS |
| ac_reads | `oltp_sum_range` | 11.67ms | 3.81ms | 0.3× | 1.6% | PASS |
| ac_reads | `oltp_order_range` | 2.44ms | 1.36ms | 0.6× | 1.8% | PASS |
| ac_reads | `oltp_distinct_range` | 2.94ms | 1.66ms | 0.6× | 1.4% | PASS |
| ac_reads | `oltp_index_scan` | 4.66ms | 2.81ms | 0.6× | 1.3% | PASS |
| ac_reads | `select_random_points` | 19.00ms | 8.96ms | 0.5× | 2.9% | PASS |
| ac_reads | `select_random_ranges` | 6.60ms | 2.42ms | 0.4× | 1.5% | PASS |
| ac_reads | `covering_index_scan` | 6.46ms | 2.57ms | 0.4× | 1.8% | PASS |
| ac_reads | `groupby_scan` | 21.48ms | 11.48ms | 0.5× | 2.4% | PASS |
| ac_reads | `index_join` | 6.06ms | 3.54ms | 0.6× | 3.1% | PASS |
| ac_reads | `index_join_scan` | 2.95ms | 2.28ms | 0.8× | 2.8% | PASS |
| ac_reads | `types_table_scan` | 687.37ms | 97.69ms | 0.1× | 1.7% | PASS |
| ac_reads | `table_scan` | 774.36ms | 105.49ms | 0.1× | 1.4% | PASS |
| ac_reads | `oltp_read_only` | 115.96ms | 59.73ms | 0.5× | 2.1% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 21.54ms | 22.28ms | 1.0× | 3.1% | PASS |
| ac_writes | `oltp_insert_ac` | 25.74ms | 32.17ms | 1.3× | 3.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 26.86ms | 44.11ms | 1.6× | 2.4% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 21.46ms | 25.03ms | 1.2× | 3.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 24.61ms | 35.80ms | 1.5× | 3.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 24.78ms | 34.41ms | 1.4× | 2.7% | PASS |
| ac_writes | `types_delete_insert_ac` | 25.39ms | 33.08ms | 1.3× | 8.7% | PASS |
| ac_writes | `oltp_read_write_ac` | 27.28ms | 35.41ms | 1.3× | 2.4% | PASS |

</details>

</details>

## SQLite speedtest1

Compares optimized DoltLite against stock SQLite on SQLite's `speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). Wall time: 2m 53s. Samples per workload: 11. Timings are observational.

| Testset | `--memdb` SQLite (ms) | `--memdb` DoltLite (ms) | `--memdb` Ratio | `--journal wal` SQLite (ms) | `--journal wal` DoltLite (ms) | `--journal wal` Ratio |
|---|---:|---:|---:|---:|---:|---:|
| `main` | 2,262 | 2,359 | 1.04× | 2,753 | 2,803 | 1.02× |
| `orm` | 95 | 87 | 0.92× | 151 | 106 | 0.70× |
| `cte` | 104 | 92 | 0.88× | 90 | 93 | 1.03× |
| `json` | 413 | 386 | 0.93× | 792 | 573 | 0.72× |
| `fp` | 44 | 47 | 1.07× | 43 | 50 | 1.16× |
| `parsenumber` | 19 | 2 | 0.11× | 18 | 2 | 0.11× |
| `orindex` | 390 | 361 | 0.93× | 390 | 364 | 0.93× |
| `star` | 27 | 32 | 1.19× | 31 | 41 | 1.32× |
| `app` | 77 | 53 | 0.69× | 220 | 241 | 1.10× |
| **TOTAL** | **3,431** | **3,419** | **1.00×** | **4,488** | **4,273** | **0.95×** |

## Version-control latency

Wall time: 9m 56s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 22.30ms | 22.00ms | 101.4% | 0.8% | FAIL |
| `status_dirty_many_tables` | 24.28ms | 24.00ms | 101.2% | 0.9% | FAIL |
| `diff_regular_working_one_table` | 23.09ms | 23.00ms | 100.4% | 0.8% | FAIL |
| `diff_regular_working_many_tables` | 23.70ms | 23.00ms | 103.0% | 1.4% | FAIL |
| `diff_stat_working_many_tables` | 23.33ms | 23.00ms | 101.4% | 0.8% | FAIL |
| `diff_schema_working_many_tables` | 24.15ms | 24.00ms | 100.6% | 0.8% | FAIL |
| `branch_list_many_branches` | 21.33ms | 21.00ms | 101.6% | 2.2% | FAIL |
| `branch_create_delete` | 25.42ms | 28.00ms | 90.8% | 1.7% | PASS |
| `at_literal_deep_history` | 20.78ms | 21.00ms | 98.9% | 1.2% | PASS |
| `diff_literal_deep_history` | 20.69ms | 21.00ms | 98.5% | 1.1% | PASS |
| `history_literal_deep_history` | 21.55ms | 22.00ms | 98.0% | 1.1% | PASS |
| `checkout_branch_clean` | 22.25ms | 22.00ms | 101.1% | 1.2% | FAIL |
| `merge_data_no_conflicts` | 24.46ms | 25.00ms | 97.8% | 0.6% | PASS |
| `merge_data_secondary_index` | 258.74ms | 300.00ms | 86.2% | 0.6% | PASS |
| `merge_schema_no_conflicts` | 21.59ms | 21.00ms | 102.8% | 1.3% | FAIL |
| `merge_data_conflicts` | 27.24ms | 26.00ms | 104.8% | 1.2% | FAIL |
| `merge_data_conflicts_with_resolve` | 28.76ms | 29.00ms | 99.2% | 0.5% | PASS |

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

candidate: 1674070.

Fixture file bytes: base 107,967,242; delta 115,877,973.

<details>
<summary>Detailed file-remote measurements</summary>

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 62.507 | 57.198–63.757 | 38.925 | 1599.82 | 107967242 |
| push_initial | candidate | 250.226 | 247.701–253.082 | 229.119 | 399.64 | 107956976 |
| clone_initial | candidate | 252.619 | 250.874–257.593 | 227.382 | 395.85 | 108474990 |
| push_noop | candidate | 0.565 | 0.515–0.607 | 0.290 | — | 0 |
| fetch_noop | candidate | 0.108 | 0.103–0.116 | 0.109 | — | 0 |
| push_incremental | candidate | 43.440 | 42.901–45.942 | 40.037 | 23.02 | 7909775 |
| fetch_incremental | candidate | 50.987 | 50.438–51.235 | 47.443 | 19.61 | 7910084 |
| pull_fast_forward | candidate | 48.741 | 47.697–51.325 | 45.886 | 20.52 | 7910844 |

</details>

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 92.66 | 110.005 | 107.957 | 2269 | 1659 |
| clone_initial | candidate | 92.65 | 110.033 | 109.522 | 2298 | 1685 |
| push_noop | candidate | 47.09 | 0.011 | 0.000 | 15 | 1 |
| fetch_noop | candidate | 47.09 | 0.006 | 0.000 | 10 | 0 |
| push_incremental | candidate | 47.09 | 9.905 | 7.910 | 678 | 124 |
| fetch_incremental | candidate | 47.09 | 18.654 | 7.910 | 808 | 123 |
| pull_fast_forward | candidate | 47.09 | 18.657 | 8.956 | 824 | 140 |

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

candidate: 1674070.

Fixture file bytes: base 1,079,662,637; delta 1,095,485,345.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 5479.215 | 5434.929–6060.712 | 309.646 | 182.51 | 1079662637 |
| push_initial | candidate | 6762.892 | 6532.414–6790.672 | 1605.942 | 147.87 | 1079566479 |
| clone_initial | candidate | 6849.444 | 6778.814–7356.092 | 1532.466 | 146.00 | 1102407281 |
| push_noop | candidate | 0.662 | 0.660–0.936 | 0.270 | — | 0 |
| fetch_noop | candidate | 0.106 | 0.093–0.107 | 0.108 | — | 0 |
| push_incremental | candidate | 308.499 | 205.227–340.146 | 155.084 | 3.24 | 15821583 |
| fetch_incremental | candidate | 375.473 | 357.725–401.932 | 307.146 | 2.66 | 15822093 |
| pull_fast_forward | candidate | 380.431 | 378.161–481.457 | 278.418 | 2.63 | 15822853 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 138.16 | 1102.332 | 1079.567 | 23101 | 16530 |
| clone_initial | candidate | 145.15 | 1102.363 | 1103.453 | 23158 | 16950 |
| push_noop | candidate | 49.96 | 0.016 | 0.000 | 16 | 1 |
| fetch_noop | candidate | 49.96 | 0.007 | 0.000 | 10 | 0 |
| push_incremental | candidate | 54.67 | 31.473 | 15.822 | 4242 | 245 |
| fetch_incremental | candidate | 49.96 | 42.681 | 15.822 | 6134 | 245 |
| pull_fast_forward | candidate | 49.96 | 42.684 | 16.868 | 6150 | 262 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
