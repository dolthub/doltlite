# PRAGMA support

Every SQLite pragma parses and runs on a DoltLite-format database. None
errors. The question is which ones mean what they mean in SQLite. This page
covers the main database; attached stock SQLite files and the `temp` schema
run on SQLite's own engine and behave exactly as stock.

Verified by running each pragma against `build/doltlite` and a stock
`sqlite3` of the same version on the same schema and diffing the output.
`test/oracle_pragma_matrix_test.sh` repeats that in CI and fails when a pragma
is missing from this page or a classification stops being true.

## Same as SQLite

Behaviour and output match stock:

`analysis_limit`, `application_id`, `automatic_index`, `busy_timeout`,
`case_sensitive_like`, `collation_list`, `compile_options`, `count_changes`,
`data_version`, `database_list`, `default_cache_size`, `defer_foreign_keys`,
`empty_result_callbacks`, `foreign_key_check`, `foreign_key_list`,
`foreign_keys`, `full_column_names`, `fullfsync`, `function_list`, `hard_heap_limit`,
`ignore_check_constraints`, `index_info`, `index_list`, `legacy_alter_table`,
`module_list`, `optimize`, `pragma_list`, `query_only`, `read_uncommitted`,
`recursive_triggers`, `reverse_unordered_selects`, `short_column_names`,
`shrink_memory`, `soft_heap_limit`, `temp_store`,
`temp_store_directory`, `threads`, `trusted_schema`, `user_version`.

Two of these deserve a note. `query_only` also blocks every `dolt_*` function
that would write. `optimize` may run `ANALYZE`, and `sqlite_stat1` is a
versioned table like any other. On a clustered primary key, `foreign_key_check`
reports the same synthetic rowid as `SELECT rowid`.

On macOS, DoltLite defaults to `fullfsync=OFF`, as SQLite does. By default,
acknowledged commits survive an application crash. A power failure can
still cause data loss because `fsync()` may leave committed writes in the
drive's cache. For stronger protection against power loss, set
`PRAGMA fullfsync=ON;` on each writing connection and keep `synchronous`
enabled. This requests `F_FULLFSYNC` to flush the drive's cache and falls
back to `fsync()` if the request fails.

## Same intent, DoltLite mechanics

| Pragma | Behaviour |
|---|---|
| `cache_size` | Sets one byte budget for the chunk cache, shared by the chunk-index cache and the node cache. A positive value is that many pages of `page_size` bytes (4096 by default, so roughly that many 4 KB chunks); a negative value is KiB, as in SQLite. The default is 64 MiB and reads back as `-65536`; requests below 4 KiB are raised to 4 KiB. Every chunk read from the file is verified against its BLAKE3 content address, so a working set larger than the budget is re-read and re-verified on each pass: size it to the working set. |
| `synchronous` | `OFF` skips fsync on commit; every other level syncs. |
| `integrity_check`, `quick_check` | Run SQLite's row and index checks, then walk the chunk graph of the named tables and of every branch, tag, and working set. Missing or corrupt chunks count as errors. |
| `table_info`, `table_xinfo` | Non-integer primary key columns report `notnull=1`, because clustered keys are `NOT NULL`. |
| `table_list` | A table with a non-integer primary key reports `wr=1`; it is stored like a `WITHOUT ROWID` table. |
| `index_xinfo` | The automatic index of a non-integer primary key lists every table column. Secondary indexes trail the PK columns as non-key entries instead of `rowid`. |
| `writable_schema` | Accepted, but `sqlite_master` still refuses writes. The catalog is a projection, not a table. |
| `schema_version` | Derived from the schema itself: every connection that sees the same schema reads the same value, on any branch and however the schema was reached, and the value changes whenever the schema does. It does not count changes, so it is not monotonic and a schema change does not add 1. Assigning a value is ignored. |
| `data_version` | Changes when another connection commits, as in SQLite. |

## Accepted and inert

These read back a fixed value and ignore assignment. There are no pages,
journal, WAL, or freelist for them to act on.

| Pragma | Reads back |
|---|---|
| `journal_mode` | `wal`, whatever you set |
| `wal_checkpoint` | `0\|0\|0`. Every mode runs DoltLite garbage collection instead. |
| `wal_autocheckpoint` | the value you set; nothing to checkpoint |
| `auto_vacuum` | `0`. `VACUUM` runs garbage collection. |
| `incremental_vacuum` | nothing; there is no freelist to trim |
| `encoding` | `UTF-8`, including on an empty database |
| `page_size` | **the value you set**, even though no pages exist. Do not read it as confirmation. |
| `page_count`, `max_page_count` | chunk counts, not pages |
| `freelist_count` | `0` |
| `cache_spill` | `0` |
| `mmap_size` | `0` |
| `journal_size_limit` | `-1` |
| `secure_delete` | `0`. Content-addressed chunks are reclaimed by garbage collection, not overwritten. |
| `locking_mode` | the value you set; the writer lock is the graph lock and does not change |
| `cell_size_check`, `checkpoint_fullfsync` | the value you set |

Debug-build pragmas (`vdbe_trace`, `lock_status`, `stats`, and friends) are
unchanged from SQLite and absent from release builds.

## Related

`VACUUM INTO` writes a compacted DoltLite-format copy; `:memory:` as the
destination is refused. `dbstat` is a virtual table, not a pragma, and is
unsupported on DoltLite-format databases. The compatibility contract that
pins the tested rows is [sqlite-compatibility.md](sqlite-compatibility.md).
