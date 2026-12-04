# DoltLite Performance Report

> Nightly result: **PASS**
>
> Generated: 2026-12-04 10:59 UTC
>
> Commit: [`ed46739768499277d8a93be6bb1c0b89b85666bb`](https://github.com/dolthub/doltlite/commit/ed46739768499277d8a93be6bb1c0b89b85666bb)
>
> Runner: ubuntu24 20261129.29.1
>
> [GitHub Actions run](https://github.com/dolthub/doltlite/actions/runs/47307357198)

The SQL workloads compare optimized DoltLite against stock SQLite on the same GitHub-hosted runner, alternating execution order on each repetition. Version-control sections measure DoltLite latency. Reported timings are medians. Paired-ratio noise is the median absolute deviation of the paired DoltLite/SQLite ratios, expressed as a percentage.

## SQL workload summary

The primary view aggregates all key shapes and compares DoltLite with SQLite by storage mode and operation class. Mean multiple is the average over workloads of each workload's paired DoltLite/SQLite ratio, so every workload counts equally whatever its run time.

### In-memory

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 1.15× | 1.0% | **PASS** |
| Writes | 1.63× | 0.9% | **PASS** |

### File-backed

| Operation | Mean multiple | Paired-ratio noise | Result |
|---|---:|---:|---|
| Reads | 0.94× | 1.0% | **PASS** |
| Writes | 1.28× | 1.9% | **PASS** |
| Autocommit writes | 2.20× | 2.4% | **PASS** |

The absolute ceiling is 2.3× per ordinary workload and 1.8× for a section average. Durable autocommit writes use 3.6× and 2.6× ceilings respectively. A breach counts only when the median of the paired ratios exceeds the same ceiling.

<details>
<summary>Key-shape and individual-workload breakdown</summary>

The integer, text, blob, and composite primary-key runs verify that performance holds across key shapes.

| Storage | Operation | Key shape | Workloads | Samples/workload | Mean multiple | Paired-ratio noise | Result |
|---|---|---|---:|---:|---:|---:|---|
| In-memory | Reads | int | 15 | 55 | 1.13× | 0.9% | **PASS** |
| In-memory | Reads | textpk | 15 | 55 | 1.12× | 1.2% | **PASS** |
| In-memory | Reads | blobpk | 15 | 55 | 1.15× | 1.0% | **PASS** |
| In-memory | Reads | compositepk | 15 | 55 | 1.20× | 0.9% | **PASS** |
| In-memory | Writes | int | 8 | 55 | 1.56× | 0.8% | **PASS** |
| In-memory | Writes | textpk | 8 | 55 | 1.69× | 1.0% | **PASS** |
| In-memory | Writes | blobpk | 8 | 55 | 1.70× | 0.9% | **PASS** |
| In-memory | Writes | compositepk | 8 | 55 | 1.59× | 1.1% | **PASS** |
| File-backed | Reads | int | 15 | 55 | 0.81× | 0.8% | **PASS** |
| File-backed | Reads | textpk | 15 | 55 | 0.96× | 1.3% | **PASS** |
| File-backed | Reads | blobpk | 15 | 55 | 0.97× | 1.0% | **PASS** |
| File-backed | Reads | compositepk | 15 | 55 | 1.03× | 1.0% | **PASS** |
| File-backed | Writes | int | 8 | 55 | 0.95× | 4.4% | **PASS** |
| File-backed | Writes | textpk | 8 | 55 | 1.38× | 1.8% | **PASS** |
| File-backed | Writes | blobpk | 8 | 55 | 1.44× | 1.4% | **PASS** |
| File-backed | Writes | compositepk | 8 | 55 | 1.36× | 1.8% | **PASS** |
| File-backed | Autocommit reads | int | 15 | 55 | 1.05× | 0.8% | **PASS** |
| File-backed | Autocommit reads | textpk | 15 | 55 | 1.06× | 1.0% | **PASS** |
| File-backed | Autocommit reads | blobpk | 15 | 55 | 1.09× | 1.1% | **PASS** |
| File-backed | Autocommit reads | compositepk | 15 | 55 | 1.15× | 0.9% | **PASS** |
| File-backed | Autocommit writes | int | 8 | 55 | 2.43× | 9.0% | **PASS** |
| File-backed | Autocommit writes | textpk | 8 | 55 | 2.15× | 1.5% | **PASS** |
| File-backed | Autocommit writes | blobpk | 8 | 55 | 2.09× | 2.5% | **PASS** |
| File-backed | Autocommit writes | compositepk | 8 | 55 | 2.13× | 2.2% | **PASS** |

<details>
<summary>int workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 19.12ms | 22.25ms | 1.2× | 0.8% | PASS |
| mem_reads | `oltp_range_select` | 8.44ms | 9.38ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 7.61ms | 8.66ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_order_range` | 2.11ms | 2.32ms | 1.1× | 0.7% | PASS |
| mem_reads | `oltp_distinct_range` | 2.95ms | 3.15ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_index_scan` | 3.08ms | 3.81ms | 1.2× | 1.7% | PASS |
| mem_reads | `select_random_points` | 10.19ms | 9.03ms | 0.9× | 0.9% | PASS |
| mem_reads | `select_random_ranges` | 3.68ms | 3.67ms | 1.0× | 1.4% | PASS |
| mem_reads | `covering_index_scan` | 6.00ms | 8.38ms | 1.4× | 1.0% | PASS |
| mem_reads | `groupby_scan` | 25.29ms | 27.40ms | 1.1× | 0.6% | PASS |
| mem_reads | `index_join` | 4.55ms | 6.26ms | 1.4× | 0.9% | PASS |
| mem_reads | `index_join_scan` | 2.63ms | 4.44ms | 1.7× | 1.0% | PASS |
| mem_reads | `types_table_scan` | 841.22ms | 640.47ms | 0.8× | 0.4% | PASS |
| mem_reads | `table_scan` | 949.65ms | 722.69ms | 0.8× | 0.4% | PASS |
| mem_reads | `oltp_read_only` | 80.47ms | 91.31ms | 1.1× | 0.6% | PASS |
| mem_writes | `oltp_bulk_insert` | 141.49ms | 209.05ms | 1.5× | 0.7% | PASS |
| mem_writes | `oltp_insert` | 12.22ms | 20.24ms | 1.7× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 40.14ms | 69.34ms | 1.7× | 0.9% | PASS |
| mem_writes | `oltp_update_non_index` | 27.93ms | 42.24ms | 1.5× | 0.9% | PASS |
| mem_writes | `oltp_delete_insert` | 35.52ms | 55.44ms | 1.6× | 0.8% | PASS |
| mem_writes | `oltp_write_only` | 17.73ms | 33.01ms | 1.9× | 0.6% | PASS |
| mem_writes | `types_delete_insert` | 19.46ms | 23.06ms | 1.2× | 0.8% | PASS |
| mem_writes | `oltp_read_write` | 50.68ms | 75.29ms | 1.5× | 0.7% | PASS |
| file_reads | `oltp_point_select` | 80.13ms | 38.86ms | 0.5× | 0.6% | PASS |
| file_reads | `oltp_range_select` | 14.91ms | 11.27ms | 0.8× | 0.9% | PASS |
| file_reads | `oltp_sum_range` | 14.01ms | 10.56ms | 0.8× | 0.9% | PASS |
| file_reads | `oltp_order_range` | 2.88ms | 2.59ms | 0.9× | 0.7% | PASS |
| file_reads | `oltp_distinct_range` | 3.67ms | 3.44ms | 0.9× | 0.8% | PASS |
| file_reads | `oltp_index_scan` | 9.59ms | 5.96ms | 0.6× | 0.8% | PASS |
| file_reads | `select_random_points` | 17.07ms | 11.17ms | 0.7× | 1.1% | PASS |
| file_reads | `select_random_ranges` | 9.96ms | 5.53ms | 0.6× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 12.57ms | 10.37ms | 0.8× | 0.8% | PASS |
| file_reads | `groupby_scan` | 25.99ms | 27.68ms | 1.1× | 0.6% | PASS |
| file_reads | `index_join` | 8.12ms | 7.80ms | 1.0× | 1.0% | PASS |
| file_reads | `index_join_scan` | 3.39ms | 4.75ms | 1.4× | 1.5% | PASS |
| file_reads | `types_table_scan` | 841.21ms | 640.01ms | 0.8× | 0.3% | PASS |
| file_reads | `table_scan` | 951.47ms | 722.66ms | 0.8× | 0.4% | PASS |
| file_reads | `oltp_read_only` | 167.45ms | 114.27ms | 0.7× | 0.8% | PASS |
| file_writes | `oltp_bulk_insert` | 187.95ms | 260.16ms | 1.4× | 2.1% | PASS |
| file_writes | `oltp_insert` | 27.78ms | 31.64ms | 1.1× | 6.1% | PASS |
| file_writes | `oltp_update_index` | 137.30ms | 127.57ms | 0.9× | 4.5% | PASS |
| file_writes | `oltp_update_non_index` | 110.74ms | 84.62ms | 0.8× | 8.0% | PASS |
| file_writes | `oltp_delete_insert` | 117.13ms | 102.51ms | 0.9× | 2.8% | PASS |
| file_writes | `oltp_write_only` | 86.73ms | 73.15ms | 0.8× | 4.4% | PASS |
| file_writes | `types_delete_insert` | 71.98ms | 52.62ms | 0.7× | 4.3% | PASS |
| file_writes | `oltp_read_write` | 129.69ms | 117.58ms | 0.9× | 6.7% | PASS |
| ac_reads | `oltp_point_select` | 38.91ms | 38.70ms | 1.0× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 10.88ms | 11.28ms | 1.0× | 0.8% | PASS |
| ac_reads | `oltp_sum_range` | 10.03ms | 10.58ms | 1.1× | 0.9% | PASS |
| ac_reads | `oltp_order_range` | 2.52ms | 2.60ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_distinct_range` | 3.27ms | 3.44ms | 1.1× | 0.5% | PASS |
| ac_reads | `oltp_index_scan` | 5.52ms | 5.96ms | 1.1× | 1.2% | PASS |
| ac_reads | `select_random_points` | 12.91ms | 11.15ms | 0.9× | 0.6% | PASS |
| ac_reads | `select_random_ranges` | 5.91ms | 5.52ms | 0.9× | 0.9% | PASS |
| ac_reads | `covering_index_scan` | 8.49ms | 10.39ms | 1.2× | 1.0% | PASS |
| ac_reads | `groupby_scan` | 25.62ms | 27.66ms | 1.1× | 0.8% | PASS |
| ac_reads | `index_join` | 6.10ms | 7.82ms | 1.3× | 0.8% | PASS |
| ac_reads | `index_join_scan` | 3.01ms | 4.75ms | 1.6× | 0.9% | PASS |
| ac_reads | `types_table_scan` | 840.28ms | 640.68ms | 0.8× | 0.4% | PASS |
| ac_reads | `table_scan` | 949.75ms | 723.14ms | 0.8× | 0.2% | PASS |
| ac_reads | `oltp_read_only` | 109.07ms | 114.29ms | 1.0× | 0.7% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 16.08ms | 27.20ms | 1.7× | 7.8% | PASS |
| ac_writes | `oltp_insert_ac` | 17.63ms | 40.67ms | 2.3× | 9.7% | PASS |
| ac_writes | `oltp_update_index_ac` | 19.95ms | 66.12ms | 3.3× | 16.8% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 18.11ms | 38.74ms | 2.1× | 27.1% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 17.35ms | 47.08ms | 2.7× | 5.2% | PASS |
| ac_writes | `oltp_write_only_ac` | 17.75ms | 47.03ms | 2.7× | 8.1% | PASS |
| ac_writes | `types_delete_insert_ac` | 16.08ms | 36.28ms | 2.3× | 8.4% | PASS |
| ac_writes | `oltp_read_write_ac` | 22.71ms | 53.43ms | 2.4× | 23.8% | PASS |

</details>

<details>
<summary>textpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 26.15ms | 25.83ms | 1.0× | 1.0% | PASS |
| mem_reads | `oltp_range_select` | 12.67ms | 12.63ms | 1.0× | 1.2% | PASS |
| mem_reads | `oltp_sum_range` | 12.76ms | 11.94ms | 0.9× | 1.0% | PASS |
| mem_reads | `oltp_order_range` | 2.50ms | 2.64ms | 1.1× | 1.2% | PASS |
| mem_reads | `oltp_distinct_range` | 3.15ms | 3.35ms | 1.1× | 1.2% | PASS |
| mem_reads | `oltp_index_scan` | 2.94ms | 4.81ms | 1.6× | 1.3% | PASS |
| mem_reads | `select_random_points` | 19.13ms | 18.23ms | 1.0× | 1.4% | PASS |
| mem_reads | `select_random_ranges` | 4.97ms | 4.65ms | 0.9× | 1.0% | PASS |
| mem_reads | `covering_index_scan` | 4.93ms | 7.69ms | 1.6× | 0.7% | PASS |
| mem_reads | `groupby_scan` | 23.84ms | 26.45ms | 1.1× | 0.5% | PASS |
| mem_reads | `index_join` | 9.96ms | 8.48ms | 0.9× | 1.2% | PASS |
| mem_reads | `index_join_scan` | 2.84ms | 5.94ms | 2.1× | 1.8% | PASS |
| mem_reads | `types_table_scan` | 782.63ms | 608.66ms | 0.8× | 1.8% | PASS |
| mem_reads | `table_scan` | 882.15ms | 686.42ms | 0.8× | 2.6% | PASS |
| mem_reads | `oltp_read_only` | 95.45ms | 101.91ms | 1.1× | 1.1% | PASS |
| mem_writes | `oltp_bulk_insert` | 147.35ms | 200.24ms | 1.4× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 11.63ms | 24.03ms | 2.1× | 0.7% | PASS |
| mem_writes | `oltp_update_index` | 48.31ms | 97.44ms | 2.0× | 0.9% | PASS |
| mem_writes | `oltp_update_non_index` | 34.49ms | 56.98ms | 1.7× | 1.1% | PASS |
| mem_writes | `oltp_delete_insert` | 39.94ms | 70.57ms | 1.8× | 0.8% | PASS |
| mem_writes | `oltp_write_only` | 20.39ms | 40.79ms | 2.0× | 1.7% | PASS |
| mem_writes | `types_delete_insert` | 27.83ms | 34.16ms | 1.2× | 1.1% | PASS |
| mem_writes | `oltp_read_write` | 69.07ms | 97.93ms | 1.4× | 1.4% | PASS |
| file_reads | `oltp_point_select` | 46.16ms | 30.57ms | 0.7× | 0.8% | PASS |
| file_reads | `oltp_range_select` | 14.61ms | 13.17ms | 0.9× | 1.4% | PASS |
| file_reads | `oltp_sum_range` | 14.72ms | 12.39ms | 0.8× | 1.4% | PASS |
| file_reads | `oltp_order_range` | 2.66ms | 2.68ms | 1.0× | 1.9% | PASS |
| file_reads | `oltp_distinct_range` | 3.31ms | 3.37ms | 1.0× | 1.6% | PASS |
| file_reads | `oltp_index_scan` | 4.99ms | 5.16ms | 1.0× | 1.2% | PASS |
| file_reads | `select_random_points` | 20.83ms | 18.13ms | 0.9× | 1.4% | PASS |
| file_reads | `select_random_ranges` | 6.80ms | 4.95ms | 0.7× | 1.1% | PASS |
| file_reads | `covering_index_scan` | 7.01ms | 8.08ms | 1.2× | 0.7% | PASS |
| file_reads | `groupby_scan` | 23.51ms | 26.22ms | 1.1× | 0.6% | PASS |
| file_reads | `index_join` | 10.65ms | 8.08ms | 0.8× | 2.4% | PASS |
| file_reads | `index_join_scan` | 3.01ms | 5.55ms | 1.8× | 3.3% | PASS |
| file_reads | `types_table_scan` | 766.96ms | 604.36ms | 0.8× | 0.5% | PASS |
| file_reads | `table_scan` | 871.46ms | 682.70ms | 0.8× | 1.3% | PASS |
| file_reads | `oltp_read_only` | 123.36ms | 107.44ms | 0.9× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 161.55ms | 211.26ms | 1.3× | 1.1% | PASS |
| file_writes | `oltp_insert` | 15.56ms | 28.41ms | 1.8× | 1.8% | PASS |
| file_writes | `oltp_update_index` | 67.51ms | 111.69ms | 1.7× | 2.1% | PASS |
| file_writes | `oltp_update_non_index` | 52.60ms | 68.13ms | 1.3× | 2.6% | PASS |
| file_writes | `oltp_delete_insert` | 59.64ms | 81.17ms | 1.4× | 1.0% | PASS |
| file_writes | `oltp_write_only` | 35.77ms | 49.17ms | 1.4× | 1.7% | PASS |
| file_writes | `types_delete_insert` | 44.84ms | 42.05ms | 0.9× | 2.9% | PASS |
| file_writes | `oltp_read_write` | 85.38ms | 107.30ms | 1.3× | 1.3% | PASS |
| ac_reads | `oltp_point_select` | 32.46ms | 30.34ms | 0.9× | 1.0% | PASS |
| ac_reads | `oltp_range_select` | 13.16ms | 12.94ms | 1.0× | 1.3% | PASS |
| ac_reads | `oltp_sum_range` | 13.44ms | 12.23ms | 0.9× | 0.9% | PASS |
| ac_reads | `oltp_order_range` | 2.59ms | 2.67ms | 1.0× | 0.8% | PASS |
| ac_reads | `oltp_distinct_range` | 3.22ms | 3.37ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_index_scan` | 3.68ms | 5.10ms | 1.4× | 1.4% | PASS |
| ac_reads | `select_random_points` | 19.30ms | 17.91ms | 0.9× | 1.9% | PASS |
| ac_reads | `select_random_ranges` | 5.67ms | 4.96ms | 0.9× | 2.2% | PASS |
| ac_reads | `covering_index_scan` | 5.64ms | 7.96ms | 1.4× | 0.7% | PASS |
| ac_reads | `groupby_scan` | 23.31ms | 26.12ms | 1.1× | 0.7% | PASS |
| ac_reads | `index_join` | 10.28ms | 8.15ms | 0.8× | 2.1% | PASS |
| ac_reads | `index_join_scan` | 2.94ms | 5.55ms | 1.9× | 3.5% | PASS |
| ac_reads | `types_table_scan` | 775.33ms | 604.79ms | 0.8× | 0.6% | PASS |
| ac_reads | `table_scan` | 872.67ms | 680.45ms | 0.8× | 2.4% | PASS |
| ac_reads | `oltp_read_only` | 101.36ms | 105.73ms | 1.0× | 1.0% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.20ms | 12.80ms | 1.4× | 1.1% | PASS |
| ac_writes | `oltp_insert_ac` | 10.34ms | 18.95ms | 1.8× | 1.4% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.59ms | 32.12ms | 3.0× | 1.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 8.84ms | 16.55ms | 1.9× | 1.3% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.01ms | 25.79ms | 2.6× | 2.5% | PASS |
| ac_writes | `oltp_write_only_ac` | 9.79ms | 23.62ms | 2.4× | 1.6% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.25ms | 17.29ms | 1.9× | 1.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.15ms | 29.00ms | 2.2× | 2.8% | PASS |

</details>

<details>
<summary>blobpk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 24.17ms | 24.60ms | 1.0× | 0.8% | PASS |
| mem_reads | `oltp_range_select` | 11.19ms | 12.06ms | 1.1× | 1.0% | PASS |
| mem_reads | `oltp_sum_range` | 11.30ms | 11.39ms | 1.0× | 0.8% | PASS |
| mem_reads | `oltp_order_range` | 2.34ms | 2.56ms | 1.1× | 1.4% | PASS |
| mem_reads | `oltp_distinct_range` | 3.00ms | 3.27ms | 1.1× | 0.6% | PASS |
| mem_reads | `oltp_index_scan` | 2.88ms | 4.71ms | 1.6× | 1.4% | PASS |
| mem_reads | `select_random_points` | 17.45ms | 17.29ms | 1.0× | 1.0% | PASS |
| mem_reads | `select_random_ranges` | 4.66ms | 4.54ms | 1.0× | 1.4% | PASS |
| mem_reads | `covering_index_scan` | 4.92ms | 7.66ms | 1.6× | 0.6% | PASS |
| mem_reads | `groupby_scan` | 23.02ms | 25.98ms | 1.1× | 0.4% | PASS |
| mem_reads | `index_join` | 9.46ms | 8.55ms | 0.9× | 1.0% | PASS |
| mem_reads | `index_join_scan` | 2.73ms | 5.71ms | 2.1× | 2.1% | PASS |
| mem_reads | `types_table_scan` | 769.79ms | 606.43ms | 0.8× | 0.6% | PASS |
| mem_reads | `table_scan` | 856.59ms | 676.85ms | 0.8× | 1.6% | PASS |
| mem_reads | `oltp_read_only` | 94.78ms | 103.91ms | 1.1× | 2.0% | PASS |
| mem_writes | `oltp_bulk_insert` | 145.26ms | 199.64ms | 1.4× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 11.90ms | 24.69ms | 2.1× | 0.9% | PASS |
| mem_writes | `oltp_update_index` | 46.87ms | 94.87ms | 2.0× | 1.1% | PASS |
| mem_writes | `oltp_update_non_index` | 33.16ms | 55.03ms | 1.7× | 0.9% | PASS |
| mem_writes | `oltp_delete_insert` | 37.64ms | 67.98ms | 1.8× | 1.0% | PASS |
| mem_writes | `oltp_write_only` | 19.54ms | 38.24ms | 2.0× | 0.9% | PASS |
| mem_writes | `types_delete_insert` | 25.79ms | 32.23ms | 1.2× | 0.8% | PASS |
| mem_writes | `oltp_read_write` | 63.24ms | 91.73ms | 1.5× | 1.0% | PASS |
| file_reads | `oltp_point_select` | 45.02ms | 29.34ms | 0.7× | 0.9% | PASS |
| file_reads | `oltp_range_select` | 13.04ms | 12.53ms | 1.0× | 0.7% | PASS |
| file_reads | `oltp_sum_range` | 13.14ms | 11.85ms | 0.9× | 1.0% | PASS |
| file_reads | `oltp_order_range` | 2.55ms | 2.62ms | 1.0× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.19ms | 3.34ms | 1.0× | 1.3% | PASS |
| file_reads | `oltp_index_scan` | 4.94ms | 5.08ms | 1.0× | 1.5% | PASS |
| file_reads | `select_random_points` | 19.82ms | 17.36ms | 0.9× | 1.0% | PASS |
| file_reads | `select_random_ranges` | 6.74ms | 4.93ms | 0.7× | 1.5% | PASS |
| file_reads | `covering_index_scan` | 7.02ms | 8.08ms | 1.2× | 0.6% | PASS |
| file_reads | `groupby_scan` | 23.15ms | 26.06ms | 1.1× | 0.5% | PASS |
| file_reads | `index_join` | 10.46ms | 8.63ms | 0.8× | 2.1% | PASS |
| file_reads | `index_join_scan` | 2.99ms | 5.64ms | 1.9× | 2.4% | PASS |
| file_reads | `types_table_scan` | 767.86ms | 604.89ms | 0.8× | 0.3% | PASS |
| file_reads | `table_scan` | 880.82ms | 678.84ms | 0.8× | 0.6% | PASS |
| file_reads | `oltp_read_only` | 128.24ms | 111.34ms | 0.9× | 1.1% | PASS |
| file_writes | `oltp_bulk_insert` | 156.84ms | 209.54ms | 1.3× | 0.7% | PASS |
| file_writes | `oltp_insert` | 15.25ms | 28.26ms | 1.9× | 1.5% | PASS |
| file_writes | `oltp_update_index` | 61.20ms | 104.29ms | 1.7× | 1.7% | PASS |
| file_writes | `oltp_update_non_index` | 46.05ms | 63.62ms | 1.4× | 1.2% | PASS |
| file_writes | `oltp_delete_insert` | 52.84ms | 77.07ms | 1.5× | 1.3% | PASS |
| file_writes | `oltp_write_only` | 32.83ms | 48.29ms | 1.5× | 1.8% | PASS |
| file_writes | `types_delete_insert` | 38.49ms | 39.86ms | 1.0× | 2.3% | PASS |
| file_writes | `oltp_read_write` | 77.45ms | 100.56ms | 1.3× | 1.4% | PASS |
| ac_reads | `oltp_point_select` | 31.30ms | 29.39ms | 0.9× | 0.7% | PASS |
| ac_reads | `oltp_range_select` | 12.19ms | 12.67ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_sum_range` | 12.25ms | 11.93ms | 1.0× | 1.1% | PASS |
| ac_reads | `oltp_order_range` | 2.49ms | 2.67ms | 1.1× | 1.7% | PASS |
| ac_reads | `oltp_distinct_range` | 3.15ms | 3.39ms | 1.1× | 1.4% | PASS |
| ac_reads | `oltp_index_scan` | 3.77ms | 5.25ms | 1.4× | 2.0% | PASS |
| ac_reads | `select_random_points` | 19.07ms | 17.78ms | 0.9× | 1.1% | PASS |
| ac_reads | `select_random_ranges` | 5.58ms | 5.05ms | 0.9× | 1.5% | PASS |
| ac_reads | `covering_index_scan` | 5.69ms | 8.23ms | 1.4× | 0.9% | PASS |
| ac_reads | `groupby_scan` | 23.07ms | 26.10ms | 1.1× | 0.4% | PASS |
| ac_reads | `index_join` | 10.15ms | 8.57ms | 0.8× | 2.0% | PASS |
| ac_reads | `index_join_scan` | 2.91ms | 5.63ms | 1.9× | 1.8% | PASS |
| ac_reads | `types_table_scan` | 766.02ms | 603.61ms | 0.8× | 0.4% | PASS |
| ac_reads | `table_scan` | 867.64ms | 674.18ms | 0.8× | 0.7% | PASS |
| ac_reads | `oltp_read_only` | 105.10ms | 108.93ms | 1.0× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 9.26ms | 12.79ms | 1.4× | 0.6% | PASS |
| ac_writes | `oltp_insert_ac` | 10.48ms | 22.30ms | 2.1× | 2.3% | PASS |
| ac_writes | `oltp_update_index_ac` | 10.84ms | 31.65ms | 2.9× | 2.7% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.03ms | 16.79ms | 1.9× | 1.8% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 10.64ms | 24.58ms | 2.3× | 3.9% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.18ms | 23.21ms | 2.3× | 1.2% | PASS |
| ac_writes | `types_delete_insert_ac` | 9.53ms | 17.72ms | 1.9× | 2.9% | PASS |
| ac_writes | `oltp_read_write_ac` | 14.63ms | 29.92ms | 2.0× | 4.0% | PASS |

</details>

<details>
<summary>compositepk workload details</summary>

| Section | Workload | SQLite median | DoltLite median | Ratio | Paired-ratio noise | Result |
|---|---|---:|---:|---:|---:|---|
| mem_reads | `oltp_point_select` | 22.15ms | 25.60ms | 1.2× | 0.9% | PASS |
| mem_reads | `oltp_range_select` | 14.45ms | 16.85ms | 1.2× | 0.7% | PASS |
| mem_reads | `oltp_sum_range` | 13.77ms | 15.32ms | 1.1× | 0.9% | PASS |
| mem_reads | `oltp_order_range` | 2.65ms | 2.96ms | 1.1× | 1.1% | PASS |
| mem_reads | `oltp_distinct_range` | 3.32ms | 3.71ms | 1.1× | 1.1% | PASS |
| mem_reads | `oltp_index_scan` | 3.27ms | 4.54ms | 1.4× | 1.4% | PASS |
| mem_reads | `select_random_points` | 21.12ms | 22.25ms | 1.1× | 1.1% | PASS |
| mem_reads | `select_random_ranges` | 5.23ms | 6.06ms | 1.2× | 0.9% | PASS |
| mem_reads | `covering_index_scan` | 4.91ms | 7.60ms | 1.5× | 0.6% | PASS |
| mem_reads | `groupby_scan` | 24.55ms | 29.63ms | 1.2× | 0.5% | PASS |
| mem_reads | `index_join` | 5.91ms | 8.70ms | 1.5× | 1.3% | PASS |
| mem_reads | `index_join_scan` | 2.89ms | 5.04ms | 1.7× | 2.6% | PASS |
| mem_reads | `types_table_scan` | 768.51ms | 584.87ms | 0.8× | 0.5% | PASS |
| mem_reads | `table_scan` | 868.19ms | 666.06ms | 0.8× | 1.5% | PASS |
| mem_reads | `oltp_read_only` | 98.26ms | 117.67ms | 1.2× | 0.8% | PASS |
| mem_writes | `oltp_bulk_insert` | 151.14ms | 191.27ms | 1.3× | 0.5% | PASS |
| mem_writes | `oltp_insert` | 12.43ms | 20.54ms | 1.7× | 0.4% | PASS |
| mem_writes | `oltp_update_index` | 45.75ms | 81.68ms | 1.8× | 1.2% | PASS |
| mem_writes | `oltp_update_non_index` | 33.24ms | 51.68ms | 1.6× | 1.1% | PASS |
| mem_writes | `oltp_delete_insert` | 33.85ms | 58.77ms | 1.7× | 1.6% | PASS |
| mem_writes | `oltp_write_only` | 18.10ms | 33.24ms | 1.8× | 1.4% | PASS |
| mem_writes | `types_delete_insert` | 20.93ms | 29.76ms | 1.4× | 1.0% | PASS |
| mem_writes | `oltp_read_write` | 64.42ms | 95.11ms | 1.5× | 1.1% | PASS |
| file_reads | `oltp_point_select` | 41.99ms | 29.49ms | 0.7× | 0.7% | PASS |
| file_reads | `oltp_range_select` | 15.90ms | 17.08ms | 1.1× | 0.6% | PASS |
| file_reads | `oltp_sum_range` | 15.56ms | 15.75ms | 1.0× | 1.2% | PASS |
| file_reads | `oltp_order_range` | 2.83ms | 3.01ms | 1.1× | 1.4% | PASS |
| file_reads | `oltp_distinct_range` | 3.48ms | 3.74ms | 1.1× | 2.0% | PASS |
| file_reads | `oltp_index_scan` | 5.29ms | 4.79ms | 0.9× | 1.8% | PASS |
| file_reads | `select_random_points` | 22.97ms | 22.57ms | 1.0× | 0.6% | PASS |
| file_reads | `select_random_ranges` | 7.31ms | 6.52ms | 0.9× | 1.0% | PASS |
| file_reads | `covering_index_scan` | 7.01ms | 7.98ms | 1.1× | 0.6% | PASS |
| file_reads | `groupby_scan` | 24.65ms | 29.57ms | 1.2× | 0.6% | PASS |
| file_reads | `index_join` | 7.10ms | 8.89ms | 1.3× | 2.2% | PASS |
| file_reads | `index_join_scan` | 3.14ms | 5.09ms | 1.6× | 2.3% | PASS |
| file_reads | `types_table_scan` | 771.03ms | 587.12ms | 0.8× | 0.4% | PASS |
| file_reads | `table_scan` | 902.12ms | 670.55ms | 0.7× | 2.4% | PASS |
| file_reads | `oltp_read_only` | 126.66ms | 124.12ms | 1.0× | 0.6% | PASS |
| file_writes | `oltp_bulk_insert` | 161.93ms | 200.63ms | 1.2× | 0.6% | PASS |
| file_writes | `oltp_insert` | 16.23ms | 24.40ms | 1.5× | 1.7% | PASS |
| file_writes | `oltp_update_index` | 60.36ms | 91.39ms | 1.5× | 1.9% | PASS |
| file_writes | `oltp_update_non_index` | 45.30ms | 56.34ms | 1.2× | 2.5% | PASS |
| file_writes | `oltp_delete_insert` | 47.28ms | 66.63ms | 1.4× | 1.3% | PASS |
| file_writes | `oltp_write_only` | 29.79ms | 41.92ms | 1.4× | 2.7% | PASS |
| file_writes | `types_delete_insert` | 29.56ms | 36.40ms | 1.2× | 2.2% | PASS |
| file_writes | `oltp_read_write` | 76.52ms | 104.12ms | 1.4× | 1.2% | PASS |
| ac_reads | `oltp_point_select` | 28.39ms | 29.49ms | 1.0× | 0.9% | PASS |
| ac_reads | `oltp_range_select` | 14.67ms | 17.08ms | 1.2× | 0.9% | PASS |
| ac_reads | `oltp_sum_range` | 14.21ms | 15.77ms | 1.1× | 1.2% | PASS |
| ac_reads | `oltp_order_range` | 2.72ms | 3.01ms | 1.1× | 1.9% | PASS |
| ac_reads | `oltp_distinct_range` | 3.33ms | 3.71ms | 1.1× | 1.3% | PASS |
| ac_reads | `oltp_index_scan` | 3.94ms | 4.70ms | 1.2× | 2.2% | PASS |
| ac_reads | `select_random_points` | 21.29ms | 22.33ms | 1.0× | 0.9% | PASS |
| ac_reads | `select_random_ranges` | 5.81ms | 6.36ms | 1.1× | 0.8% | PASS |
| ac_reads | `covering_index_scan` | 5.63ms | 7.89ms | 1.4× | 0.7% | PASS |
| ac_reads | `groupby_scan` | 24.42ms | 29.57ms | 1.2× | 0.5% | PASS |
| ac_reads | `index_join` | 6.44ms | 8.76ms | 1.4× | 1.1% | PASS |
| ac_reads | `index_join_scan` | 3.12ms | 5.18ms | 1.7× | 3.2% | PASS |
| ac_reads | `types_table_scan` | 768.92ms | 584.99ms | 0.8× | 0.4% | PASS |
| ac_reads | `table_scan` | 870.31ms | 666.30ms | 0.8× | 2.0% | PASS |
| ac_reads | `oltp_read_only` | 108.29ms | 124.38ms | 1.1× | 0.9% | PASS |
| ac_writes | `oltp_bulk_insert_ac` | 8.81ms | 12.79ms | 1.5× | 1.1% | PASS |
| ac_writes | `oltp_insert_ac` | 9.94ms | 21.55ms | 2.2× | 2.1% | PASS |
| ac_writes | `oltp_update_index_ac` | 11.15ms | 31.37ms | 2.8× | 4.2% | PASS |
| ac_writes | `oltp_update_non_index_ac` | 9.10ms | 17.10ms | 1.9× | 2.4% | PASS |
| ac_writes | `oltp_delete_insert_ac` | 9.87ms | 24.18ms | 2.4× | 2.3% | PASS |
| ac_writes | `oltp_write_only_ac` | 10.12ms | 23.75ms | 2.3× | 2.0% | PASS |
| ac_writes | `types_delete_insert_ac` | 8.76ms | 17.55ms | 2.0× | 2.5% | PASS |
| ac_writes | `oltp_read_write_ac` | 13.41ms | 28.69ms | 2.1× | 1.6% | PASS |

</details>

</details>

## Version-control latency

Wall time: 4m 52s. Samples per benchmark: 101.

| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |
|---|---:|---:|---:|---:|---|
| `status_clean_many_tables` | 23.71ms | 38.00ms | 62.4% | 1.1% | PASS |
| `status_dirty_many_tables` | 26.04ms | 42.00ms | 62.0% | 0.8% | PASS |
| `diff_regular_working_one_table` | 22.23ms | 33.00ms | 67.4% | 0.7% | PASS |
| `diff_regular_working_many_tables` | 29.08ms | 50.00ms | 58.2% | 0.7% | PASS |
| `diff_stat_working_many_tables` | 29.02ms | 48.00ms | 60.5% | 0.9% | PASS |
| `diff_schema_working_many_tables` | 29.64ms | 48.00ms | 61.7% | 0.8% | PASS |
| `branch_list_many_branches` | 16.08ms | 25.00ms | 64.3% | 0.8% | PASS |
| `branch_create_delete` | 17.49ms | 27.00ms | 64.8% | 1.0% | PASS |
| `at_literal_deep_history` | 17.26ms | 28.00ms | 61.6% | 1.0% | PASS |
| `diff_literal_deep_history` | 17.52ms | 28.00ms | 62.6% | 0.9% | PASS |
| `history_literal_deep_history` | 18.07ms | 30.00ms | 60.2% | 1.0% | PASS |
| `checkout_branch_clean` | 24.12ms | 43.00ms | 56.1% | 0.8% | PASS |
| `merge_data_no_conflicts` | 19.07ms | 33.00ms | 57.8% | 0.8% | PASS |
| `merge_data_secondary_index` | 633.88ms | 944.00ms | 67.1% | 1.6% | PASS |
| `merge_schema_no_conflicts` | 14.61ms | 24.00ms | 60.9% | 0.8% | PASS |
| `merge_data_conflicts` | 21.15ms | 33.00ms | 64.1% | 0.6% | PASS |
| `merge_data_conflicts_with_resolve` | 22.53ms | 34.00ms | 66.3% | 0.7% | PASS |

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

candidate: ed46739.

Fixture file bytes: base 107,968,301; delta 115,879,032.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 52.816 | 49.406–63.102 | 48.690 | 1893.37 | 107968301 |
| push_initial | candidate | 320.768 | 318.504–322.097 | 319.035 | 311.75 | 107956807 |
| clone_initial | candidate | 273.015 | 268.741–275.308 | 260.078 | 366.28 | 108475105 |
| push_noop | candidate | 0.356 | 0.312–0.395 | 0.192 | — | 0 |
| fetch_noop | candidate | 0.078 | 0.075–0.081 | 0.079 | — | 0 |
| push_incremental | candidate | 49.612 | 48.856–51.759 | 48.605 | 20.16 | 7909775 |
| fetch_incremental | candidate | 50.670 | 50.465–50.963 | 49.343 | 19.74 | 7910084 |
| pull_fast_forward | candidate | 52.280 | 51.959–52.736 | 50.521 | 19.13 | 7910844 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 90.66 | 242.599 | 175.875 | 19354 | 3091 |
| clone_initial | candidate | 92.35 | 110.421 | 110.833 | 3038 | 2353 |
| push_noop | candidate | 42.46 | 0.075 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 42.46 | 0.068 | 0.000 | 22 | 0 |
| push_incremental | candidate | 42.46 | 10.738 | 7.910 | 1374 | 125 |
| fetch_incremental | candidate | 42.46 | 26.495 | 7.910 | 7019 | 124 |
| pull_fast_forward | candidate | 42.46 | 26.498 | 8.959 | 7035 | 142 |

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

candidate: ed46739.

Fixture file bytes: base 1,087,718,066; delta 1,103,525,194.

| Operation | Binary | Median ms | Min–max ms | CPU ms | Payload MB/s | Destination growth bytes |
|---|---|---:|---:|---:|---:|---:|
| copy_fsync | candidate | 4141.186 | 3911.750–4143.886 | 519.565 | 241.48 | 1087718066 |
| push_initial | candidate | 7459.022 | 7240.174–7778.714 | 3390.717 | 134.07 | 1079566310 |
| clone_initial | candidate | 4218.376 | 4215.772–4228.267 | 2697.386 | 237.06 | 1102407396 |
| push_noop | candidate | 0.425 | 0.360–0.431 | 0.195 | — | 0 |
| fetch_noop | candidate | 0.079 | 0.074–0.083 | 0.082 | — | 0 |
| push_incremental | candidate | 286.944 | 285.574–293.427 | 285.513 | 3.49 | 15806003 |
| fetch_incremental | candidate | 231.927 | 228.783–232.824 | 227.929 | 4.31 | 15806513 |
| pull_fast_forward | candidate | 237.646 | 230.846–237.725 | 233.748 | 4.21 | 15807273 |

<details>
<summary>Memory and file I/O</summary>

Successful VFS bytes and VFS requests cover local and remote files during the operation; they include OS-cache hits and are not physical disk traffic. Peak RSS covers the fresh SQL process, including database open. The Python copy control is not instrumented.

| Operation | Binary | Peak RSS MiB | Read MB | Written MB | Read requests | Write requests |
|---|---|---:|---:|---:|---:|---:|
| push_initial | candidate | 134.80 | 3098.306 | 2094.295 | 278799 | 35902 |
| clone_initial | candidate | 142.14 | 1123.583 | 1133.868 | 35367 | 32259 |
| push_noop | candidate | 44.97 | 0.078 | 0.000 | 28 | 2 |
| fetch_noop | candidate | 44.97 | 0.069 | 0.000 | 22 | 0 |
| push_incremental | candidate | 56.48 | 46.837 | 15.928 | 10139 | 313 |
| fetch_incremental | candidate | 50.63 | 62.418 | 15.928 | 13941 | 313 |
| pull_fast_forward | candidate | 50.62 | 62.421 | 16.978 | 13957 | 331 |

</details>


</details>

## Reproducing

The workload definitions live in `test/sysbench_compare*.sh`, `test/vc_perf_ceiling.sh`, and `test/remote_perf.py`. The nightly workflow retains the complete raw samples and generated reports as Actions artifacts for 30 days.
