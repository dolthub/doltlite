# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-06 11:08 UTC
>
> Commit: [`7d3e877cdedba8e03841e648c48eae12525f5b65`](https://github.com/dolthub/doltlite/commit/7d3e877cdedba8e03841e648c48eae12525f5b65)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/47633623837)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 1.15× | 1.2% | **PASS** |
| Writes | 1.65× | 1.0% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.95× | 1.3% | **PASS** |
| Writes | 1.37× | 1.7% | **PASS** |
| Autocommit writes | 2.07× | 1.9% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 1.19× | 1.7% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 1.11× | 0.9% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 1.13× | 1.2% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 1.18× | 0.8% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.62× | 2.2% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.69× | 1.3% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.68× | 0.7% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.62× | 0.8% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.86× | 1.6% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.95× | 2.2% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.97× | 0.9% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 1.02× | 1.0% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 1.26× | 1.4% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 1.40× | 2.2% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 1.43× | 2.0% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 1.38× | 1.2% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 1.13× | 1.2% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 1.08× | 2.2% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 1.07× | 1.3% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 1.14× | 1.3% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 1.98× | 3.3% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 2.12× | 1.5% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 2.10× | 2.0% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 2.07× | 1.4% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 25.19ms | 29.98ms | 1.2× | 2.2% | PASS |
| mem_reads | `oltp_range_select` | 10.82ms | 13.67ms | 1.3× | 2.8% | PASS |
| mem_reads | `oltp_sum_range` | 10.03ms | 11.48ms | 1.1× | 1.6% | PASS |
| mem_reads | `oltp_order_range` | 2.57ms | 2.89ms | 1.1× | 1.1% | PASS |
| mem_reads | `oltp_distinct_range` | 3.59ms | 4.01ms | 1.1× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 3.93ms | 5.51ms | 1.4× | 2.5% | PASS |
| mem_reads | `select_random_points` | 13.41ms | 11.66ms | 0.9× | 4.1% | PASS |
| mem_reads | `select_random_ranges` | 4.70ms | 5.19ms | 1.1× | 2.1% | PASS |
| mem_reads | `covering_index_scan` | 7.76ms | 12.20ms | 1.6× | 1.4% | PASS |
| mem_reads | `groupby_scan` | 29.85ms | 32.85ms | 1.1× | 1.1% | PASS |
| mem_reads | `index_join` | 5.79ms | 8.81ms | 1.5× | 2.2% | PASS |
| mem_reads | `index_join_scan` | 3.22ms | 5.64ms | 1.8× | 2.7% | PASS |
| mem_reads | `types_table_scan` | 1.06s | 776.01ms | 0.7× | 1.4% | PASS |
| mem_reads | `table_scan` | 1.17s | 972.70ms | 0.8× | 1.7% | PASS |
| mem_reads | `oltp_read_only` | 101.87ms | 120.55ms | 1.2× | 1.3% | PASS |
| mem_writes | `oltp_bulk_insert` | 181.22ms | 280.69ms | 1.5× | 1.0% | PASS |
| mem_writes | `oltp_insert` | 15.38ms | 26.23ms | 1.7× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 51.62ms | 93.14ms | 1.8× | 1.7% | PASS |
| mem_writes | `oltp_update_non_index` | 36.03ms | 56.12ms | 1.6× | 2.3% | PASS |
| mem_writes | `oltp_delete_insert` | 50.61ms | 81.54ms | 1.6× | 3.0% | PASS |
| mem_writes | `oltp_write_only` | 23.84ms | 46.85ms | 2.0× | 2.8% | PASS |
| mem_writes | `types_delete_insert` | 26.79ms | 34.94ms | 1.3× | 2.1% | PASS |
| mem_writes | `oltp_read_write` | 75.06ms | 110.35ms | 1.5× | 2.4% | PASS |
| file_reads | `oltp_point_select` | 89.34ms | 46.48ms | 0.5× | 1.2% | PASS |
| file_reads | `oltp_range_select` | 17.08ms | 15.41ms | 0.9× | 2.3% | PASS |
| file_reads | `oltp_sum_range` | 16.15ms | 13.28ms | 0.8× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 3.31ms | 3.15ms | 1.0× | 1.1% | PASS |
| file_reads | `oltp_distinct_range` | 4.37ms | 4.31ms | 1.0× | 1.5% | PASS |
| file_reads | `oltp_index_scan` | 11.24ms | 7.86ms | 0.7× | 1.7% | PASS |
| file_reads | `select_random_points` | 23.65ms | 14.80ms | 0.6× | 2.2% | PASS |
| file_reads | `select_random_ranges` | 11.73ms | 7.24ms | 0.6× | 1.3% | PASS |
| file_reads | `covering_index_scan` | 15.29ms | 14.48ms | 0.9× | 1.8% | PASS |
| file_reads | `groupby_scan` | 31.22ms | 33.65ms | 1.1× | 1.1% | PASS |
| file_reads | `index_join` | 10.37ms | 10.87ms | 1.0× | 2.5% | PASS |
| file_reads | `index_join_scan` | 4.51ms | 6.26ms | 1.4× | 3.2% | PASS |
| file_reads | `types_table_scan` | 1.10s | 782.76ms | 0.7× | 1.6% | PASS |
| file_reads | `table_scan` | 1.17s | 971.44ms | 0.8× | 2.1% | PASS |
| file_reads | `oltp_read_only` | 195.69ms | 146.36ms | 0.7× | 1.2% | PASS |
| file_writes | `oltp_bulk_insert` | 196.20ms | 293.64ms | 1.5× | 1.2% | PASS |
| file_writes | `oltp_insert` | 21.93ms | 29.64ms | 1.4× | 1.4% | PASS |
| file_writes | `oltp_update_index` | 77.22ms | 104.03ms | 1.3× | 1.4% | PASS |
| file_writes | `oltp_update_non_index` | 56.49ms | 61.90ms | 1.1× | 1.6% | PASS |
| file_writes | `oltp_delete_insert` | 66.00ms | 81.63ms | 1.2× | 1.0% | PASS |
| file_writes | `oltp_write_only` | 42.85ms | 53.25ms | 1.2× | 1.5% | PASS |
| file_writes | `types_delete_insert` | 39.55ms | 41.48ms | 1.0× | 1.4% | PASS |
| file_writes | `oltp_read_write` | 94.59ms | 116.34ms | 1.2× | 1.7% | PASS |
| ac_reads | `oltp_point_select` | 44.97ms | 46.24ms | 1.0× | 1.3% | PASS |
| ac_reads | `oltp_range_select` | 12.40ms | 15.34ms | 1.2× | 1.2% | PASS |
| ac_reads | `oltp_sum_range` | 11.70ms | 13.26ms | 1.1× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 2.81ms | 3.14ms | 1.1× | 1.2% | PASS |
| ac_reads | `oltp_distinct_range` | 3.86ms | 4.27ms | 1.1× | 1.2% | PASS |
| ac_reads | `oltp_index_scan` | 6.05ms | 7.52ms | 1.2× | 1.7% | PASS |
| ac_reads | `select_random_points` | 14.96ms | 13.48ms | 0.9× | 1.4% | PASS |
| ac_reads | `select_random_ranges` | 6.73ms | 7.05ms | 1.0× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 10.10ms | 14.03ms | 1.4× | 1.1% | PASS |
| ac_reads | `groupby_scan` | 29.82ms | 33.08ms | 1.1× | 0.7% | PASS |
| ac_reads | `index_join` | 7.25ms | 10.11ms | 1.4× | 1.7% | PASS |
| ac_reads | `index_join_scan` | 3.57ms | 5.92ms | 1.7× | 1.4% | PASS |
| ac_reads | `types_table_scan` | 1.05s | 770.44ms | 0.7× | 0.4% | PASS |
| ac_reads | `table_scan` | 1.15s | 967.41ms | 0.8× | 0.6% | PASS |
| ac_reads | `oltp_read_only` | 136.53ms | 147.80ms | 1.1× | 1.3% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 20.30ms | 32.40ms | 1.6× | 3.6% | PASS |
| ac_writes | `oltp_insert_ac` | 22.77ms | 43.80ms | 1.9× | 3.0% | PASS |
| ac_writes | `oltp_update_index_ac` | 25.39ms | 58.56ms | 2.3× | 3.3% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 20.90ms | 38.98ms | 1.9× | 3.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 23.59ms | 48.79ms | 2.1× | 4.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 22.38ms | 47.74ms | 2.1× | 4.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 19.68ms | 37.80ms | 1.9× | 2.1% | PASS |
| ac_writes | `oltp_read_write_ac` | 26.53ms | 53.62ms | 2.0× | 2.5% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 27.24ms | 26.28ms | 1.0× | 0.8% | PASS |
| mem_reads | `oltp_range_select` | 13.14ms | 12.79ms | 1.0× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 13.04ms | 11.99ms | 0.9× | 0.7% | PASS |
| mem_reads | `oltp_order_range` | 2.48ms | 2.60ms | 1.0× | 0.8% | PASS |
| mem_reads | `oltp_distinct_range` | 3.14ms | 3.31ms | 1.1× | 0.8% | PASS |
| mem_reads | `oltp_index_scan` | 2.91ms | 4.88ms | 1.7× | 1.3% | PASS |
| mem_reads | `select_random_points` | 19.90ms | 17.98ms | 0.9× | 1.2% | PASS |
| mem_reads | `select_random_ranges` | 4.94ms | 4.66ms | 0.9× | 1.4% | PASS |
| mem_reads | `covering_index_scan` | 4.92ms | 7.87ms | 1.6× | 0.5% | PASS |
| mem_reads | `groupby_scan` | 23.71ms | 25.21ms | 1.1× | 0.3% | PASS |
| mem_reads | `index_join` | 9.80ms | 8.44ms | 0.9× | 1.2% | PASS |
| mem_reads | `index_join_scan` | 2.80ms | 5.77ms | 2.1× | 1.4% | PASS |
| mem_reads | `types_table_scan` | 781.16ms | 599.46ms | 0.8× | 0.9% | PASS |
| mem_reads | `table_scan` | 906.30ms | 681.57ms | 0.8× | 3.9% | PASS |
| mem_reads | `oltp_read_only` | 92.72ms | 99.13ms | 1.1× | 0.9% | PASS |
| mem_writes | `oltp_bulk_insert` | 144.50ms | 198.41ms | 1.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 11.54ms | 23.53ms | 2.0× | 1.0% | PASS |
| mem_writes | `oltp_update_index` | 45.75ms | 90.72ms | 2.0× | 1.6% | PASS |
| mem_writes | `oltp_update_non_index` | 32.45ms | 55.43ms | 1.7× | 1.8% | PASS |
| mem_writes | `oltp_delete_insert` | 38.31ms | 66.26ms | 1.7× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 20.16ms | 38.97ms | 1.9× | 1.5% | PASS |
| mem_writes | `types_delete_insert` | 26.64ms | 32.56ms | 1.2× | 1.2% | PASS |
| mem_writes | `oltp_read_write` | 61.09ms | 89.40ms | 1.5× | 1.3% | PASS |
| file_reads | `oltp_point_select` | 44.34ms | 29.40ms | 0.7× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 12.59ms | 12.52ms | 1.0× | 4.2% | PASS |
| file_reads | `oltp_sum_range` | 12.39ms | 11.65ms | 0.9× | 5.2% | PASS |
| file_reads | `oltp_order_range` | 2.45ms | 2.48ms | 1.0× | 3.8% | PASS |
| file_reads | `oltp_distinct_range` | 3.04ms | 3.15ms | 1.0× | 2.2% | PASS |
| file_reads | `oltp_index_scan` | 4.79ms | 4.57ms | 1.0× | 1.7% | PASS |
| file_reads | `select_random_points` | 18.14ms | 16.13ms | 0.9× | 3.2% | PASS |
| file_reads | `select_random_ranges` | 6.53ms | 4.72ms | 0.7× | 2.2% | PASS |
| file_reads | `covering_index_scan` | 6.98ms | 7.92ms | 1.1× | 0.5% | PASS |
| file_reads | `groupby_scan` | 23.12ms | 24.68ms | 1.1× | 0.8% | PASS |
| file_reads | `index_join` | 9.29ms | 7.20ms | 0.8× | 2.3% | PASS |
| file_reads | `index_join_scan` | 2.66ms | 4.58ms | 1.7× | 2.4% | PASS |
| file_reads | `types_table_scan` | 768.06ms | 588.67ms | 0.8× | 0.7% | PASS |
| file_reads | `table_scan` | 871.50ms | 666.99ms | 0.8× | 1.5% | PASS |
| file_reads | `oltp_read_only` | 115.72ms | 103.56ms | 0.9× | 1.2% | PASS |
| file_writes | `oltp_bulk_insert` | 158.17ms | 206.78ms | 1.3× | 1.0% | PASS |
| file_writes | `oltp_insert` | 14.89ms | 26.50ms | 1.8× | 1.8% | PASS |
| file_writes | `oltp_update_index` | 59.38ms | 95.39ms | 1.6× | 3.0% | PASS |
| file_writes | `oltp_update_non_index` | 43.94ms | 61.31ms | 1.4× | 1.9% | PASS |
| file_writes | `oltp_delete_insert` | 51.48ms | 70.28ms | 1.4× | 2.3% | PASS |
| file_writes | `oltp_write_only` | 30.84ms | 43.86ms | 1.4× | 2.6% | PASS |
| file_writes | `types_delete_insert` | 39.24ms | 37.57ms | 1.0× | 3.6% | PASS |
| file_writes | `oltp_read_write` | 72.13ms | 94.70ms | 1.3× | 2.0% | PASS |
| ac_reads | `oltp_point_select` | 28.84ms | 27.86ms | 1.0× | 2.2% | PASS |
| ac_reads | `oltp_range_select` | 10.95ms | 12.09ms | 1.1× | 6.3% | PASS |
| ac_reads | `oltp_sum_range` | 11.19ms | 11.13ms | 1.0× | 5.9% | PASS |
| ac_reads | `oltp_order_range` | 2.17ms | 2.40ms | 1.1× | 3.3% | PASS |
| ac_reads | `oltp_distinct_range` | 2.77ms | 3.06ms | 1.1× | 1.7% | PASS |
| ac_reads | `oltp_index_scan` | 3.22ms | 4.35ms | 1.4× | 3.5% | PASS |
| ac_reads | `select_random_points` | 16.75ms | 15.53ms | 0.9× | 3.8% | PASS |
| ac_reads | `select_random_ranges` | 4.77ms | 4.61ms | 1.0× | 3.2% | PASS |
| ac_reads | `covering_index_scan` | 5.57ms | 7.90ms | 1.4× | 0.5% | PASS |
| ac_reads | `groupby_scan` | 22.78ms | 24.50ms | 1.1× | 0.5% | PASS |
| ac_reads | `index_join` | 7.89ms | 7.03ms | 0.9× | 2.9% | PASS |
| ac_reads | `index_join_scan` | 2.41ms | 4.32ms | 1.8× | 2.2% | PASS |
| ac_reads | `types_table_scan` | 768.67ms | 588.33ms | 0.8× | 0.7% | PASS |
| ac_reads | `table_scan` | 896.69ms | 665.64ms | 0.7× | 1.8% | PASS |
| ac_reads | `oltp_read_only` | 97.48ms | 102.38ms | 1.1× | 0.8% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.93ms | 12.46ms | 1.4× | 0.6% | PASS |
| ac_writes | `oltp_insert_ac` | 9.99ms | 18.15ms | 1.8× | 1.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.23ms | 30.19ms | 2.9× | 2.0% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.62ms | 16.16ms | 1.9× | 1.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.80ms | 24.64ms | 2.5× | 2.0% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.59ms | 22.55ms | 2.4× | 1.3% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.93ms | 16.58ms | 1.9× | 1.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 12.67ms | 27.57ms | 2.2× | 2.6% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.25ms | 24.68ms | 1.0× | 1.2% | PASS |
| mem_reads | `oltp_range_select` | 11.19ms | 12.04ms | 1.1× | 0.7% | PASS |
| mem_reads | `oltp_sum_range` | 11.31ms | 11.32ms | 1.0× | 1.0% | PASS |
| mem_reads | `oltp_order_range` | 2.34ms | 2.54ms | 1.1× | 1.5% | PASS |
| mem_reads | `oltp_distinct_range` | 2.98ms | 3.20ms | 1.1× | 0.9% | PASS |
| mem_reads | `oltp_index_scan` | 2.81ms | 4.53ms | 1.6× | 1.3% | PASS |
| mem_reads | `select_random_points` | 16.18ms | 16.05ms | 1.0× | 2.0% | PASS |
| mem_reads | `select_random_ranges` | 4.54ms | 4.43ms | 1.0× | 1.4% | PASS |
| mem_reads | `covering_index_scan` | 4.92ms | 7.67ms | 1.6× | 1.1% | PASS |
| mem_reads | `groupby_scan` | 23.03ms | 24.92ms | 1.1× | 0.4% | PASS |
| mem_reads | `index_join` | 8.94ms | 7.64ms | 0.9× | 1.5% | PASS |
| mem_reads | `index_join_scan` | 2.43ms | 4.96ms | 2.0× | 2.2% | PASS |
| mem_reads | `types_table_scan` | 766.60ms | 590.68ms | 0.8× | 0.3% | PASS |
| mem_reads | `table_scan` | 871.77ms | 662.45ms | 0.8× | 1.7% | PASS |
| mem_reads | `oltp_read_only` | 91.56ms | 99.16ms | 1.1× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 145.07ms | 200.58ms | 1.4× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 11.84ms | 23.90ms | 2.0× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 45.40ms | 89.55ms | 2.0× | 0.7% | PASS |
| mem_writes | `oltp_update_non_index` | 32.65ms | 54.65ms | 1.7× | 0.8% | PASS |
| mem_writes | `oltp_delete_insert` | 36.43ms | 64.27ms | 1.8× | 1.3% | PASS |
| mem_writes | `oltp_write_only` | 19.10ms | 37.25ms | 2.0× | 1.7% | PASS |
| mem_writes | `types_delete_insert` | 25.42ms | 31.48ms | 1.2× | 0.7% | PASS |
| mem_writes | `oltp_read_write` | 62.74ms | 89.99ms | 1.4× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 45.15ms | 29.62ms | 0.7× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 13.31ms | 12.61ms | 0.9× | 0.9% | PASS |
| file_reads | `oltp_sum_range` | 13.26ms | 11.79ms | 0.9× | 0.8% | PASS |
| file_reads | `oltp_order_range` | 2.58ms | 2.60ms | 1.0× | 1.5% | PASS |
| file_reads | `oltp_distinct_range` | 3.22ms | 3.30ms | 1.0× | 1.0% | PASS |
| file_reads | `oltp_index_scan` | 5.01ms | 5.28ms | 1.1× | 1.1% | PASS |
| file_reads | `select_random_points` | 20.25ms | 17.27ms | 0.9× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 6.85ms | 5.07ms | 0.7× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 6.99ms | 8.26ms | 1.2× | 0.5% | PASS |
| file_reads | `groupby_scan` | 23.19ms | 25.04ms | 1.1× | 0.4% | PASS |
| file_reads | `index_join` | 10.45ms | 8.58ms | 0.8× | 1.5% | PASS |
| file_reads | `index_join_scan` | 2.98ms | 5.54ms | 1.9× | 2.5% | PASS |
| file_reads | `types_table_scan` | 776.30ms | 594.95ms | 0.8× | 0.9% | PASS |
| file_reads | `table_scan` | 866.56ms | 660.88ms | 0.8× | 0.6% | PASS |
| file_reads | `oltp_read_only` | 118.20ms | 103.88ms | 0.9× | 0.9% | PASS |
| file_writes | `oltp_bulk_insert` | 156.68ms | 209.46ms | 1.3× | 0.9% | PASS |
| file_writes | `oltp_insert` | 15.30ms | 27.80ms | 1.8× | 1.9% | PASS |
| file_writes | `oltp_update_index` | 61.05ms | 103.31ms | 1.7× | 1.7% | PASS |
| file_writes | `oltp_update_non_index` | 46.09ms | 64.38ms | 1.4× | 2.2% | PASS |
| file_writes | `oltp_delete_insert` | 53.16ms | 77.35ms | 1.5× | 2.0% | PASS |
| file_writes | `oltp_write_only` | 32.41ms | 46.65ms | 1.4× | 2.2% | PASS |
| file_writes | `types_delete_insert` | 37.71ms | 38.29ms | 1.0× | 4.2% | PASS |
| file_writes | `oltp_read_write` | 78.35ms | 100.77ms | 1.3× | 1.2% | PASS |
| ac_reads | `oltp_point_select` | 31.33ms | 29.54ms | 0.9× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 12.39ms | 12.68ms | 1.0× | 0.7% | PASS |
| ac_reads | `oltp_sum_range` | 12.35ms | 11.84ms | 1.0× | 1.0% | PASS |
| ac_reads | `oltp_order_range` | 2.48ms | 2.63ms | 1.1× | 1.5% | PASS |
| ac_reads | `oltp_distinct_range` | 3.13ms | 3.30ms | 1.1× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 3.77ms | 5.25ms | 1.4× | 1.6% | PASS |
| ac_reads | `select_random_points` | 18.65ms | 17.15ms | 0.9× | 2.2% | PASS |
| ac_reads | `select_random_ranges` | 5.49ms | 4.92ms | 0.9× | 1.3% | PASS |
| ac_reads | `covering_index_scan` | 5.63ms | 8.09ms | 1.4× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 23.06ms | 25.03ms | 1.1× | 0.5% | PASS |
| ac_reads | `index_join` | 10.21ms | 8.76ms | 0.9× | 1.7% | PASS |
| ac_reads | `index_join_scan` | 2.98ms | 5.72ms | 1.9× | 2.1% | PASS |
| ac_reads | `types_table_scan` | 775.30ms | 593.17ms | 0.8× | 0.8% | PASS |
| ac_reads | `table_scan` | 882.96ms | 664.37ms | 0.8× | 1.5% | PASS |
| ac_reads | `oltp_read_only` | 105.98ms | 108.58ms | 1.0× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.11ms | 12.73ms | 1.4× | 0.8% | PASS |
| ac_writes | `oltp_insert_ac` | 10.50ms | 22.29ms | 2.1× | 1.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.76ms | 31.75ms | 2.9× | 2.5% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.91ms | 16.74ms | 1.9× | 2.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.11ms | 23.82ms | 2.4× | 2.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.16ms | 23.44ms | 2.3× | 2.9% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.31ms | 17.00ms | 1.8× | 1.6% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.58ms | 27.60ms | 2.0× | 1.4% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 21.84ms | 25.43ms | 1.2× | 0.7% | PASS |
| mem_reads | `oltp_range_select` | 14.23ms | 16.11ms | 1.1× | 0.8% | PASS |
| mem_reads | `oltp_sum_range` | 13.82ms | 14.89ms | 1.1× | 0.8% | PASS |
| mem_reads | `oltp_order_range` | 2.60ms | 2.88ms | 1.1× | 1.9% | PASS |
| mem_reads | `oltp_distinct_range` | 3.23ms | 3.54ms | 1.1× | 1.4% | PASS |
| mem_reads | `oltp_index_scan` | 3.23ms | 4.46ms | 1.4× | 2.4% | PASS |
| mem_reads | `select_random_points` | 20.62ms | 21.74ms | 1.1× | 0.8% | PASS |
| mem_reads | `select_random_ranges` | 5.16ms | 5.95ms | 1.2× | 0.5% | PASS |
| mem_reads | `covering_index_scan` | 4.91ms | 7.70ms | 1.6× | 0.8% | PASS |
| mem_reads | `groupby_scan` | 24.49ms | 27.91ms | 1.1× | 0.4% | PASS |
| mem_reads | `index_join` | 5.87ms | 8.36ms | 1.4× | 1.9% | PASS |
| mem_reads | `index_join_scan` | 2.74ms | 4.85ms | 1.8× | 3.6% | PASS |
| mem_reads | `types_table_scan` | 771.93ms | 568.04ms | 0.7× | 0.4% | PASS |
| mem_reads | `table_scan` | 869.81ms | 657.74ms | 0.8× | 1.5% | PASS |
| mem_reads | `oltp_read_only` | 97.86ms | 114.97ms | 1.2× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 151.75ms | 195.17ms | 1.3× | 0.4% | PASS |
| mem_writes | `oltp_insert` | 12.48ms | 20.75ms | 1.7× | 0.8% | PASS |
| mem_writes | `oltp_update_index` | 46.77ms | 84.73ms | 1.8× | 1.3% | PASS |
| mem_writes | `oltp_update_non_index` | 33.96ms | 54.41ms | 1.6× | 0.8% | PASS |
| mem_writes | `oltp_delete_insert` | 34.41ms | 60.96ms | 1.8× | 0.8% | PASS |
| mem_writes | `oltp_write_only` | 18.81ms | 35.16ms | 1.9× | 0.7% | PASS |
| mem_writes | `types_delete_insert` | 21.43ms | 31.55ms | 1.5× | 0.8% | PASS |
| mem_writes | `oltp_read_write` | 66.72ms | 98.04ms | 1.5× | 0.6% | PASS |
| file_reads | `oltp_point_select` | 42.31ms | 29.90ms | 0.7× | 0.5% | PASS |
| file_reads | `oltp_range_select` | 16.00ms | 16.58ms | 1.0× | 0.8% | PASS |
| file_reads | `oltp_sum_range` | 15.29ms | 15.27ms | 1.0× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 2.79ms | 2.92ms | 1.0× | 1.3% | PASS |
| file_reads | `oltp_distinct_range` | 3.44ms | 3.62ms | 1.0× | 2.0% | PASS |
| file_reads | `oltp_index_scan` | 5.28ms | 4.93ms | 0.9× | 1.5% | PASS |
| file_reads | `select_random_points` | 23.04ms | 22.55ms | 1.0× | 0.6% | PASS |
| file_reads | `select_random_ranges` | 7.27ms | 6.48ms | 0.9× | 0.7% | PASS |
| file_reads | `covering_index_scan` | 7.00ms | 8.10ms | 1.2× | 0.4% | PASS |
| file_reads | `groupby_scan` | 24.50ms | 27.83ms | 1.1× | 0.4% | PASS |
| file_reads | `index_join` | 7.10ms | 8.85ms | 1.2× | 1.3% | PASS |
| file_reads | `index_join_scan` | 3.21ms | 5.29ms | 1.7× | 2.1% | PASS |
| file_reads | `types_table_scan` | 771.77ms | 565.96ms | 0.7× | 0.5% | PASS |
| file_reads | `table_scan` | 911.43ms | 659.86ms | 0.7× | 1.3% | PASS |
| file_reads | `oltp_read_only` | 129.65ms | 122.33ms | 0.9× | 1.5% | PASS |
| file_writes | `oltp_bulk_insert` | 162.12ms | 204.07ms | 1.3× | 0.9% | PASS |
| file_writes | `oltp_insert` | 15.80ms | 24.05ms | 1.5× | 1.5% | PASS |
| file_writes | `oltp_update_index` | 59.33ms | 89.36ms | 1.5× | 1.2% | PASS |
| file_writes | `oltp_update_non_index` | 45.56ms | 57.97ms | 1.3× | 1.0% | PASS |
| file_writes | `oltp_delete_insert` | 46.62ms | 66.81ms | 1.4× | 1.2% | PASS |
| file_writes | `oltp_write_only` | 29.55ms | 42.25ms | 1.4× | 2.6% | PASS |
| file_writes | `types_delete_insert` | 29.33ms | 37.89ms | 1.3× | 2.8% | PASS |
| file_writes | `oltp_read_write` | 75.80ms | 101.67ms | 1.3× | 1.1% | PASS |
| ac_reads | `oltp_point_select` | 28.27ms | 29.39ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 14.26ms | 16.54ms | 1.2× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 13.88ms | 15.33ms | 1.1× | 1.3% | PASS |
| ac_reads | `oltp_order_range` | 2.72ms | 2.94ms | 1.1× | 1.3% | PASS |
| ac_reads | `oltp_distinct_range` | 3.39ms | 3.66ms | 1.1× | 1.4% | PASS |
| ac_reads | `oltp_index_scan` | 4.06ms | 5.01ms | 1.2× | 1.4% | PASS |
| ac_reads | `select_random_points` | 21.96ms | 22.84ms | 1.0× | 0.6% | PASS |
| ac_reads | `select_random_ranges` | 5.95ms | 6.57ms | 1.1× | 1.1% | PASS |
| ac_reads | `covering_index_scan` | 5.69ms | 8.20ms | 1.4× | 0.8% | PASS |
| ac_reads | `groupby_scan` | 24.56ms | 28.06ms | 1.1× | 0.7% | PASS |
| ac_reads | `index_join` | 6.33ms | 8.58ms | 1.4× | 1.8% | PASS |
| ac_reads | `index_join_scan` | 3.10ms | 5.15ms | 1.7× | 2.1% | PASS |
| ac_reads | `types_table_scan` | 774.30ms | 570.36ms | 0.7× | 0.3% | PASS |
| ac_reads | `table_scan` | 880.55ms | 661.52ms | 0.8× | 2.2% | PASS |
| ac_reads | `oltp_read_only` | 110.94ms | 123.01ms | 1.1× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.76ms | 12.79ms | 1.5× | 0.9% | PASS |
| ac_writes | `oltp_insert_ac` | 9.85ms | 20.51ms | 2.1× | 1.9% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.64ms | 28.48ms | 2.7× | 1.9% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.97ms | 16.36ms | 1.8× | 1.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.66ms | 22.37ms | 2.3× | 1.4% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.87ms | 21.74ms | 2.2× | 1.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.62ms | 16.80ms | 1.9× | 1.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.20ms | 27.21ms | 2.1× | 1.5% | PASS |

</details>

</details>

## Version-control latency

Wall time: 7m 9s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 30.06ms | 38.00ms | 79.1% | 0.8% | PASS |
| `status_dirty_many_tables` | 32.91ms | 42.00ms | 78.3% | 1.0% | PASS |
| `diff_regular_working_one_table` | 28.45ms | 33.00ms | 86.2% | 0.9% | PASS |
| `diff_regular_working_many_tables` | 37.28ms | 50.00ms | 74.6% | 0.6% | PASS |
| `diff_stat_working_many_tables` | 37.76ms | 48.00ms | 78.7% | 0.7% | PASS |
| `diff_schema_working_many_tables` | 38.08ms | 48.00ms | 79.3% | 0.7% | PASS |
| `branch_list_many_branches` | 20.96ms | 25.00ms | 83.9% | 1.2% | PASS |
| `branch_create_delete` | 23.83ms | 27.00ms | 88.3% | 1.4% | PASS |
| `at_literal_deep_history` | 22.28ms | 28.00ms | 79.6% | 0.9% | PASS |
| `diff_literal_deep_history` | 22.32ms | 28.00ms | 79.7% | 1.3% | PASS |
| `history_literal_deep_history` | 23.21ms | 30.00ms | 77.4% | 1.1% | PASS |
| `checkout_branch_clean` | 31.88ms | 43.00ms | 74.1% | 1.1% | PASS |
| `merge_data_no_conflicts` | 25.14ms | 33.00ms | 76.2% | 1.1% | PASS |
| `merge_data_secondary_index` | 916.30ms | 944.00ms | 97.1% | 0.5% | PASS |
| `merge_schema_no_conflicts` | 20.37ms | 24.00ms | 84.9% | 1.4% | PASS |
| `merge_data_conflicts` | 28.74ms | 33.00ms | 87.1% | 0.8% | PASS |
| `merge_data_conflicts_with_resolve` | 30.55ms | 34.00ms | 89.8% | 0.7% | PASS |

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

candidate: 7d3e877.

Fixture file bytes: base 107,968,301; delta 115,879,032.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 564.018 | 547.483–604.180 | 37.644 | 177.30 | 107968301 |
| push_initial | candidate | 829.930 | 799.807–965.372 | 392.223 | 120.49 | 107956807 |
| clone_initial | candidate | 722.822 | 711.420–824.347 | 302.647 | 138.35 | 108474990 |
| push_noop | candidate | 0.846 | 0.794–0.908 | 0.350 | — | 0 |
| fetch_noop | candidate | 0.103 | 0.098–0.116 | 0.103 | — | 0 |
| push_incremental | candidate | 97.134 | 83.681–102.521 | 60.574 | 10.30 | 7909775 |
| fetch_incremental | candidate | 90.908 | 87.903–99.317 | 63.463 | 11.00 | 7910084 |
| pull_fast_forward | candidate | 96.350 | 90.102–98.148 | 64.232 | 10.38 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 90.57 | 242.599 | 175.875 | 19354 | 3091 |
| clone_initial | candidate | 92.38 | 110.421 | 110.833 | 3038 | 2353 |
| push_noop | candidate | 42.07 | 0.073 | 0.000 | 27 | 2 |
| fetch_noop | candidate | 42.07 | 0.068 | 0.000 | 22 | 0 |
| push_incremental | candidate | 42.07 | 10.738 | 7.910 | 1374 | 125 |
| fetch_incremental | candidate | 42.07 | 26.495 | 7.910 | 7019 | 124 |
| pull_fast_forward | candidate | 42.07 | 26.498 | 8.959 | 7035 | 142 |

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

candidate: 7d3e877.

Fixture file bytes: base 1,087,718,066; delta 1,103,525,194.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 5610.758 | 5395.468–6375.621 | 308.612 | 178.23 | 1087718066 |
| push_initial | candidate | 10126.556 | 10089.275–10554.894 | 4335.806 | 98.75 | 1079566310 |
| clone_initial | candidate | 8458.268 | 8306.879–10082.628 | 3298.171 | 118.23 | 1102407281 |
| push_noop | candidate | 0.723 | 0.706–0.777 | 0.310 | — | 0 |
| fetch_noop | candidate | 0.126 | 0.126–0.131 | 0.127 | — | 0 |
| push_incremental | candidate | 458.970 | 458.084–471.496 | 382.857 | 2.18 | 15806003 |
| fetch_incremental | candidate | 356.086 | 340.462–380.204 | 291.805 | 2.81 | 15806513 |
| pull_fast_forward | candidate | 342.495 | 324.475–369.091 | 273.671 | 2.92 | 15807273 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 134.89 | 3098.352 | 2094.295 | 278810 | 35902 |
| clone_initial | candidate | 142.18 | 1123.630 | 1133.867 | 35378 | 32259 |
| push_noop | candidate | 44.81 | 0.078 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 44.81 | 0.069 | 0.000 | 22 | 0 |
| push_incremental | candidate | 56.47 | 46.481 | 15.928 | 10052 | 313 |
| fetch_incremental | candidate | 50.55 | 62.066 | 15.928 | 13855 | 313 |
| pull_fast_forward | candidate | 50.55 | 62.069 | 16.978 | 13871 | 331 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
