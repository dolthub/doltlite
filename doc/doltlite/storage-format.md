# Storage format

DoltLite does **not** use the SQLite page format. Primary databases are a
single content-addressed chunk-store file (magic `DLTC` / `0x444C5443`) with
prolly-tree chunks, a WAL of chunk/root records, and refs for branches and
tags. Stock SQLite files are still detected and opened for ordinary SQL (see
[Using Existing SQLite Databases](sqlite-files.md)); version
control requires a DoltLite-format file.

## Format version 13

Chunk-store version **13** is the current on-disk format. It is not frozen
yet: until a release ships it, a version-13 file written by one build is not
promised to open in a later one. Version 13 includes every nested format
written into the store, including:

| Layer | Constant | Value |
|---|---|---|
| Chunk-store header | `CHUNK_STORE_VERSION` | **13** |
| Working set | `WS_FORMAT_VERSION` | **v6** (`DWS` magic) |
| Catalog entries | `CATALOG_FORMAT_V6` | **0x47** |
| Refs record | `CS_REFS_FORMAT` | **v9** |
| Commit record | `DOLTLITE_COMMIT_V3` | **v3** |

What version 13 changes from version 12:

- Refs, the catalog, conflicts and constraint violations are stored as prolly
  maps, so a change writes the nodes on one path instead of the whole record.
- A row or other leaf value longer than 2048 bytes is stored out of line, as a
  reference to a tree of fixed-size chunks.
- A row ends before trailing columns that hold their default, so
  `ALTER TABLE ... ADD COLUMN ... DEFAULT` rewrites no rows.
- Each table has an identity that survives a rename.
- Commits record a millisecond timestamp, an optional signature, and a closure
  of their ancestors that answers merge-base and ancestry questions without
  walking history. Commit records end in tagged extensions.
- Integers too large for a double sort exactly in every key position.
- Chunk boundaries are computed in integer arithmetic, so every platform
  splits the same data the same way.
- A table's or index's number, and the row id of its `sqlite_schema` row,
  come from its name, so creating or dropping one changes no other row.
- Tree nodes use two-byte offset tables, four-byte only for a node over
  64 KiB, and store no table a reader can derive from the node itself.
- The manifest carries a store id and a flags word, and is always sealed
  with its own hash.
- A compacted file indexes its chunks with the same verified page tree a
  checkpoint writes, so opening it reads a few pages rather than every index
  entry. The manifest's index size is reserved and zero.

Rules:

- **Writers** stamp version 13 and emit the nested formats above.
- **Readers** require an exact `CHUNK_STORE_VERSION` match. A different version
  returns `SQLITE_NOTADB`; there is no silent reinterpretation or automatic
  rewrite on open.
- **Version 12 files are refused.** Rebuild one in version 13 with
  `doltlite-migrate` ([`tool/doltlite_migrate.c`](../../tool/doltlite_migrate.c)),
  which dynamically loads the frozen version-12 reader library alongside the
  current library and replays commits, branches, tags, remotes, and working
  sets (or clones and migrates directly from a version-12 remote with
  `--from-remote`).
- HTTP remotes state their format in an `X-Doltlite-Format-Version` header, and
  a client and server that state different formats refuse each other.
- An incompatible change to any nested format requires a `CHUNK_STORE_VERSION`
  bump even when that format has its own marker.
- Bumping `CHUNK_STORE_VERSION` requires updating this section, adding a corpus
  entry under [`test/format-corpus/`](../../test/format-corpus/), updating
  [`test/storage_format_contract.tsv`](../../test/storage_format_contract.tsv), and
  documenting whether the previous version is open-only, migrated, or refused.

The version-13 corpus file and its generation recipe live in
[`test/format-corpus/v13/`](../../test/format-corpus/v13/); the version-12 file
that the migration test reads lives in
[`test/format-corpus/v12/`](../../test/format-corpus/v12/). The machine-readable
contract is
[`test/storage_format_contract.tsv`](../../test/storage_format_contract.tsv); CI runs
[`test/storage_format_contract_test.sh`](../../test/storage_format_contract_test.sh)
to verify the fixture, read and extend it, run GC, reject other header versions,
and keep evidence needles live.
