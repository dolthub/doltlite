# Transactions and version control

Version-control functions run inside SQLite transactions like any other
statement, with two rules that are easy to miss.

## What `ROLLBACK` undoes

| Inside `BEGIN` | On `ROLLBACK` |
|---|---|
| Row writes, `dolt_add` | Undone, staging included |
| `dolt_reset` (`--soft`, `--hard`, or no args) | Kept. The SQL transaction is committed, then a new one begun, as in Dolt. |
| `dolt_branch` (create, `-c`, `-m`, `-f`, `-d`, `-D`) | Kept. The SQL transaction is committed, then a new one begun, as in Dolt. |
| `dolt_tag`, `dolt_tag('-d')` | Kept. The SQL transaction is committed, then a new one begun, as in Dolt. |
| `dolt_checkout -b` | Kept. The SQL transaction is committed, then a new one begun. |
| `dolt_checkout` of an existing branch | Kept. The connection stays on the new branch. |
| `dolt_commit`, `dolt_commit_all`, and any merge, cherry-pick, revert, or rebase that completes | Kept. The SQL transaction is committed, then a new one begun, as in Dolt. |
| `dolt_pull` that completes | Kept, and the SQL transaction is already over |

A Dolt commit is durable when it returns, so a successful `dolt_commit`
inside `BEGIN` also commits the SQL transaction, and a new one carries on,
as in Dolt. Statements after it belong to that new transaction: `ROLLBACK`
undoes them and `COMMIT` keeps them. A `SAVEPOINT` opened before the commit
is gone. A `BEGIN` issued in the new transaction commits it and starts
another, as MySQL's `BEGIN` does. The same holds for an operation that
creates a commit or fast-forwards a branch. A `dolt_commit` that finds
nothing to commit has also already committed the transaction, as in Dolt;
only option and author errors are raised before that point.

Rows written before a `dolt_checkout` in the same transaction stay with the
branch they were written on. If the transaction writes to several branches
of the same database, a successful `dolt_commit` saves all their working
sets together. Only the target branch gets a new commit. Use
[`dolt_commit_all`](dolt_commit.md#dolt_commit_all) to create a commit on
each branch the transaction wrote to.

## Conflicts live only inside a transaction

A merge, cherry-pick, revert, or pull that produces conflicts behaves
differently in the two modes:

| Mode | Outcome |
|---|---|
| Autocommit | The whole operation is rolled back. Error: `cannot merge: conflicts detected, autocommit transaction rolled back. Run the merge inside BEGIN/COMMIT ...` |
| Inside `BEGIN` | The transaction stays open with `dolt_conflicts`, `dolt_conflicts_<table>`, and `dolt_schema_conflicts` populated. Error: `Merge has N conflict(s). Resolve and then commit with dolt_commit.` |

While conflicts remain, `dolt_commit` fails with `cannot commit: unresolved
merge conflicts` and `COMMIT` fails with `constraint failed`. Resolve with
`dolt_conflicts_resolve('--ours' | '--theirs', table, ...)` or by editing
`dolt_conflicts_<table>`, then `dolt_commit` records the merge commit from
what is staged. A resolution stays unstaged until `dolt_add` or
`dolt_commit('-A', ...)`. See [dolt_merge.md](dolt_merge.md).
Nothing conflicted is ever written to disk, so no other connection can see
or inherit a half-finished merge. Dolt can commit a conflicted working set;
DoltLite deliberately cannot.

Constraint violations are the exception. A merge that leaves violations in
autocommit mode is rolled back with `Committing this transaction resulted in a
working set with constraint violations, transaction rolled back.` Inside
`BEGIN` they persist in `dolt_constraint_violations_<table>` and block
`dolt_commit` until cleared or forced. See
[sqlite-compatibility.md](sqlite-compatibility.md) and
[concurrency.md](concurrency.md) for the contracts behind this.

## Busy outcomes

One durable writer at a time per database file. What a second connection sees:

| Situation | Result |
|---|---|
| A peer holds an open write transaction | `database is locked` (`SQLITE_BUSY`). `busy_timeout` applies. |
| A read transaction tries to write after a peer committed | `database is locked` (`SQLITE_BUSY_SNAPSHOT`). The read snapshot is stale; roll back and retry. |
| `dolt_commit` while the graph lock is busy or a peer advanced the branch first | `cannot commit: database is busy or branch HEAD changed. Please retry your transaction.` |
| Merge, cherry-pick, revert, pull racing a peer commit | `SQLITE_BUSY`; nothing is lost, retry the operation |
| A read starts while a peer is publishing a commit or running `dolt_gc` | `database is locked` (`SQLITE_BUSY`) until the publish finishes. `busy_timeout` applies. |

Readers never see uncommitted rows or staging, and a peer's open write
transaction does not block them. Only the publish itself does, briefly, so
set `busy_timeout` on connections that only read as well.

## Refusals

| Statement | Error |
|---|---|
| Writing two different file-backed databases in one transaction | `atomic commit across multiple file-backed databases is not supported`; the transaction is rolled back. Two branches of one file attached in the connection are one database and commit together; see [concurrency.md](concurrency.md#several-branches-in-one-transaction). |
| `dolt_checkout`, or deleting, renaming, or force-updating, a branch attached in the connection | `branch '<branch>' is attached in this connection` |
| Any `dolt_*` write under `PRAGMA query_only=1` or `immutable=1` | `attempt to write a readonly database` |
| A `dolt_*` command inside a view, trigger, generated column, or index | `unsafe use of <function>()` at parse time; command functions are direct-only |
| `VACUUM` inside a transaction | `cannot VACUUM from within a transaction`, as in SQLite |
