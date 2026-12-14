#!/usr/bin/env python3
"""Rebuild a DoltLite database in the current storage format.

The engine reads one format version. This tool asks a build that reads the old
file for each commit as a row-level patch, and replays the patches into a new
file with the current build:

    doltlite-migrate.py --old-binary OLD --new-binary NEW old.db new.db

The old file is only read. The result is a pure function of the old history:
commits keep their parents, author, time and message, so two clones migrated
separately get the same commit hashes. NEW.commit-map.tsv lists old and new
hashes.

Migrated: commits, branches, the default branch, tags, remotes, and each
branch's staged and working changes. Not migrated, and reported: an in-progress
merge or rebase, recorded constraint violations, and remote-tracking branches
(fetch again).
"""

import argparse
import hashlib
import json
import os
import subprocess
import sys

SCRATCH = "dolt_migrate_scratch"


class MigrateError(Exception):
    pass


def sql_str(value):
    # The shell reads a script by line and drops a carriage return before a
    # line feed, so a value with control or non-UTF-8 bytes goes as hex.
    text = str(value)
    if any(ch < " " or "\udc80" <= ch <= "\udcff" for ch in text):
        return "CAST(x'" + text.encode("utf-8", "surrogateescape").hex() + "' AS TEXT)"
    return "'" + text.replace("'", "''") + "'"


class Engine:
    def __init__(self, binary, path):
        self.binary = binary
        self.path = path

    def _run(self, args, stdin=None):
        # Bytes both ways: TEXT need not be UTF-8, and a text pipe rewrites
        # line endings. surrogateescape carries any byte through a str.
        proc = subprocess.run(
            [self.binary] + args,
            input=None if stdin is None else stdin.encode("utf-8", "surrogateescape"),
            capture_output=True,
        )
        stderr = proc.stderr.decode("utf-8", "replace")
        stdout = proc.stdout.decode("utf-8", "surrogateescape")
        if proc.returncode != 0 or "rror" in stderr:
            raise MigrateError(
                f"{self.binary} {' '.join(args[:2])}: "
                f"{(stderr or stdout).strip()[:2000]}"
            )
        return stdout

    def rows(self, sql, ref=None):
        path = self.path if ref is None else f"{self.path}/{ref}"
        out = self._run(["-json", path, sql]).strip()
        return json.loads(out) if out else []

    def script(self, statements, ref=None):
        """Run statements from standard input, stopping at the first error."""
        path = self.path if ref is None else f"{self.path}/{ref}"
        return self._run(["-bail", path], stdin="\n".join(statements) + "\n")

    def text(self, sql, ref=None):
        path = self.path if ref is None else f"{self.path}/{ref}"
        return self._run(["-quote", path, sql])


def topological(parents):
    order, seen = [], set()
    for start in sorted(parents):
        stack = [(start, False)]
        while stack:
            commit, expanded = stack.pop()
            if expanded:
                order.append(commit)
                continue
            if commit in seen:
                continue
            seen.add(commit)
            stack.append((commit, True))
            for parent in reversed(parents[commit]):
                if parent not in seen:
                    stack.append((parent, False))
    return order


def read_graph(old, tips):
    parents = {}
    for row in old.rows(
        "SELECT commit_hash, parent_hash, parent_index FROM dolt_commit_ancestors"
        " ORDER BY commit_hash, parent_index"
    ):
        entry = parents.setdefault(row["commit_hash"], [])
        if row["parent_hash"]:
            entry.append(row["parent_hash"])
    for tip in tips:
        parents.setdefault(tip, [])
    # dolt_commit_ancestors covers what the refs reach; a parent it names but
    # does not list would be a hole in the history.
    for commit, plist in list(parents.items()):
        for parent in plist:
            if parent not in parents:
                raise MigrateError(f"commit {commit} names missing parent {parent}")
    return parents


def commit_meta(old, commit):
    rows = old.rows(
        "SELECT committer, email, CAST(strftime('%s', date) AS INTEGER) AS ts,"
        f" message FROM dolt_log({sql_str(commit)}) LIMIT 1"
    )
    if not rows:
        raise MigrateError(f"no log entry for commit {commit}")
    return rows[0]


def patch(old, source, target, ref=None):
    # dolt_rebase is the plan of a rebase in progress, which is not carried
    # over; older writers kept it in the working set as a table.
    rows = old.rows(
        f"SELECT statement FROM dolt_patch({sql_str(source)}, {sql_str(target)})"
        " WHERE table_name <> 'dolt_rebase' ORDER BY statement_order",
        ref,
    )
    return [row["statement"] for row in rows]


def replay(statements):
    """A patch as one transaction, with triggers off: the patch already holds
    the rows the old triggers wrote."""
    if not statements:
        return []
    return [".dbconfig enable_trigger off", "BEGIN;"] + statements + ["COMMIT;"]


def content_digest(engine, ref):
    """A format-independent digest of the schema and of every table's rows.

    A virtual table is compared through its own rows. Its shadow tables hold
    an index whose layout depends on how the rows arrived, so they are left
    out along with the schema entries that name them.
    """
    digest = hashlib.sha256()
    shadow = {
        row["name"]
        for row in engine.rows("SELECT name FROM pragma_table_list WHERE type='shadow'", ref)
    }
    schema = [
        entry
        for entry in engine.rows(
            "SELECT type, name, tbl_name, sql FROM sqlite_schema"
            " WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name",
            ref,
        )
        if entry["tbl_name"] not in shadow
    ]
    digest.update(json.dumps(schema, sort_keys=True).encode())
    for entry in schema:
        if entry["type"] != "table":
            continue
        name = '"' + entry["name"].replace('"', '""') + '"'
        ncol = len(engine.rows(f"SELECT 1 FROM pragma_table_info({sql_str(entry['name'])})", ref))
        order = ", ".join(str(i + 1) for i in range(ncol))
        digest.update(entry["name"].encode())
        rows = engine.text(f"SELECT * FROM {name} ORDER BY {order}", ref)
        digest.update(rows.encode("utf-8", "surrogateescape"))
    return digest.hexdigest()


def migrate(args):
    old = Engine(args.old_binary, args.old)
    new = Engine(args.new_binary, args.new)
    if os.path.exists(args.new):
        raise MigrateError(f"{args.new} already exists")

    branches = {r["name"]: r["hash"] for r in old.rows("SELECT name, hash FROM dolt_branches")}
    tags = old.rows("SELECT * FROM dolt_tags")
    default = old.rows("SELECT dolt_default_branch() AS b")[0]["b"]
    remotes = old.rows("SELECT name, url FROM dolt_remotes")
    skipped = []

    # A rebase in progress works on its own branch; neither it nor the plan
    # is carried over.
    rebase_branches = sorted(b for b in branches if b.startswith("dolt_rebase_"))
    for name in rebase_branches:
        skipped.append(f"rebase in progress on {name[len('dolt_rebase_'):]}")
        del branches[name]

    # A branch with no commits has nothing to rebuild.
    for name in sorted(b for b, tip in branches.items() if not tip.strip("0")):
        skipped.append(f"branch {name} has no commits")
        del branches[name]

    parents = read_graph(old, list(branches.values()) + [t["tag_hash"] for t in tags])
    order = topological(parents)

    new.script(["SELECT dolt_version();", f"SELECT dolt_checkout('-b', {sql_str(SCRATCH)});"])
    empty = new.rows("SELECT commit_hash AS h FROM dolt_log LIMIT 1")[0]["h"]

    mapping = {}
    for index, commit in enumerate(order):
        plist = parents[commit]
        meta = commit_meta(old, commit)
        if plist:
            statements = patch(old, plist[0], commit)
            base = mapping[plist[0]]
        else:
            if old.rows("SELECT count(*) AS n FROM sqlite_schema", commit)[0]["n"]:
                raise MigrateError(f"root commit {commit} is not empty")
            statements = []
            base = empty
        new_parents = ",".join(mapping[p] for p in plist)
        out = new.script(
            [f"SELECT dolt_reset('--hard', {sql_str(base)});"]
            + replay(statements)
            + [
                "SELECT 'MIGRATED ' || dolt_migrate_commit("
                f"{sql_str(new_parents)}, {sql_str(meta['committer'])},"
                f" {sql_str(meta['email'])}, {int(meta['ts'])},"
                f" {sql_str(meta['message'])});"
            ]
        )
        made = [line for line in out.splitlines() if line.startswith("MIGRATED ")]
        if len(made) != 1:
            raise MigrateError(f"commit {commit} was not created: {out[-500:]}")
        mapping[commit] = made[0].split()[1]
        new.script([f"SELECT dolt_reset('--hard', {sql_str(mapping[commit])});"])
        if args.verify == "all" and content_digest(old, commit) != content_digest(new, None):
            raise MigrateError(f"content of commit {commit} differs after migration")
        if not args.quiet:
            print(f"[{index + 1}/{len(order)}] {commit} -> {mapping[commit]}")

    # Each run is a new connection on the default branch, which cannot be
    # force-moved while it is checked out.
    statements = [f"SELECT dolt_checkout({sql_str(SCRATCH)});"]
    for name, tip in sorted(branches.items()):
        statements.append(
            f"SELECT dolt_branch('-f', {sql_str(name)}, {sql_str(mapping[tip])});"
        )
    statements.append(f"SELECT dolt_checkout({sql_str(default)});")
    statements.append(f"SELECT dolt_branch('-D', {sql_str(SCRATCH)});")
    if default != "main":
        statements.append(f"SELECT dolt_default_branch({sql_str(default)});")
        if "main" not in branches:
            statements.append("SELECT dolt_branch('-D', 'main');")
    for tag in tags:
        statements.append(
            f"SELECT dolt_tag({sql_str(tag['tag_name'])}, {sql_str(mapping[tag['tag_hash']])},"
            f" '-m', {sql_str(tag['message'] or '')},"
            f" '--author', {sql_str((tag['tagger'] or '') + ' <' + (tag['email'] or '') + '>')});"
        )
    for remote in remotes:
        statements.append(
            f"SELECT dolt_remote('add', {sql_str(remote['name'])}, {sql_str(remote['url'])});"
        )
    new.script(statements)

    for name in sorted(branches):
        if old.rows("SELECT is_merging AS m FROM dolt_merge_status", name)[0]["m"]:
            skipped.append(f"merge in progress on {name}")
            continue
        if old.rows("SELECT count(*) AS n FROM dolt_constraint_violations", name)[0]["n"]:
            skipped.append(f"constraint violations recorded on {name}")
        staged = patch(old, "HEAD", "STAGED", name)
        working = patch(old, "STAGED", "WORKING", name)
        if staged:
            new.script(replay(staged) + ["SELECT dolt_add('-A');"], name)
        if working:
            new.script(replay(working), name)

    if args.verify != "none":
        for name, tip in sorted(branches.items()):
            if content_digest(old, tip) != content_digest(new, mapping[tip]):
                raise MigrateError(f"branch {name} differs after migration")

    with open(args.new + ".commit-map.tsv", "w") as out:
        for commit in order:
            out.write(f"{commit}\t{mapping[commit]}\n")

    for item in skipped:
        print(f"not migrated: {item}", file=sys.stderr)
    if not args.quiet:
        print(f"migrated {len(order)} commits, {len(branches)} branches, {len(tags)} tags")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--old-binary", required=True, help="doltlite build that reads OLD")
    parser.add_argument("--new-binary", required=True, help="doltlite build that writes NEW")
    parser.add_argument(
        "--verify",
        choices=("none", "tips", "all"),
        default="tips",
        help="compare table contents at branch tips (default) or at every commit",
    )
    parser.add_argument("--quiet", action="store_true")
    parser.add_argument("old")
    parser.add_argument("new")
    args = parser.parse_args(argv)
    try:
        return migrate(args)
    except MigrateError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
