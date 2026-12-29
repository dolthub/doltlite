import os
import struct
import subprocess
import sys

# Autocommit merge refusals roll back whole; dolt_pull's merge half is the same.
# Rebase and cherry-pick replay through that merge and say "cannot apply:"
# for the same kind of refusal (a rename that reuses another column's old
# name, or a drop that would discard a changed value). Those restore the
# branch. UNIQUE/CHECK/FK on the extra shape tables also land here.
MERGE_ROLLED_BACK = (
    "cannot merge:",
    "cannot apply:",
    "conflict",
    "constraint violation",
    "transaction rolled back",
)


def sql_quote(s):
    return "'" + s.replace("'", "''") + "'"


def sql_ident(s):
    return '"' + s.replace('"', '""') + '"'


def vec4_literal(rng):
    """4-dim float32 vector hex literal for vec1."""
    vals = [rng.uniform(-2.0, 2.0) for _ in range(4)]
    if all(abs(v) < 0.05 for v in vals):
        vals[0] = 1.0
    return "x'" + struct.pack("<4f", *vals).hex() + "'"


def maybe_comment_ddl(sql, rng, step):
    """Occasionally inject SQL line or block comments into DDL."""
    roll = rng.randrange(3)
    if roll == 0:
        return sql
    if roll == 1:
        return "-- ddl %d\n%s" % (step, sql)
    if sql.startswith("CREATE "):
        return "CREATE /* ddl %d */ " % step + sql[len("CREATE "):]
    return "/* ddl %d */ %s" % (step, sql)


def resolve_engine(path):
    """Windows CI wraps the engine in a bash script Python cannot CreateProcess.

    platform-test.yml sets DOLTLITE to doltlite-no-msys-conv and the PE path in
    DOLTLITE_SYSTEM. Prefer that, then a sibling doltlite.exe, then `path`.
    """
    system = os.environ.get("DOLTLITE_SYSTEM")
    if system:
        return system
    if not path:
        return path
    if path.lower().endswith(".exe"):
        return path
    sibling = os.path.join(os.path.dirname(os.path.abspath(path)) or ".", "doltlite.exe")
    if os.path.isfile(sibling):
        return sibling
    return path


def db_for_branch(db_path, branch):
    return db_path if branch == "main" else db_path + "/" + branch


def branch_base(branch):
    return (0 if branch == "main" else int(branch[1:])) * 10000


def run_sql(doltlite, db_path, sql, label, timeout=20, allowed_errors=()):
    if os.environ.get("DOLTLITE_VC_STATEFUL_TRACE") == "1":
        print("TRACE %s db=%s sql=%r" % (label, db_path, sql), file=sys.stderr, flush=True)
    p = subprocess.run(
        [doltlite, db_path],
        input=sql,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )
    out = p.stdout.strip()
    err = p.stderr.strip()
    combined = out + "\n" + err
    if p.returncode != 0:
        if any(needle in combined for needle in allowed_errors):
            return None
        raise RuntimeError(
            "%s failed rc=%d\nSQL:\n%s\nstdout:\n%s\nstderr:\n%s"
            % (label, p.returncode, sql, out, err)
        )
    if "ERROR:" in out or "ERROR:" in err:
        if any(needle in combined for needle in allowed_errors):
            return None
        raise RuntimeError(
            "%s returned error\nSQL:\n%s\nstdout:\n%s\nstderr:\n%s"
            % (label, sql, out, err)
        )
    return out


def run_script(doltlite, db_path, sql, label, timeout=30):
    """Run without raising: multi-statement VC scripts keep going after an
    error, so the end state, not the exit code, says what happened."""
    if os.environ.get("DOLTLITE_VC_STATEFUL_TRACE") == "1":
        print("TRACE %s db=%s sql=%r" % (label, db_path, sql), file=sys.stderr, flush=True)
    p = subprocess.run(
        [doltlite, db_path],
        input=sql,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )
    return p.returncode, p.stdout.strip() + "\n" + p.stderr.strip()


def refused(output, needles):
    return any(needle in output for needle in needles)


def _parse_kv_rows(out, context):
    rows = {}
    if not out:
        return rows
    for line in out.splitlines():
        parts = line.split("|")
        if len(parts) != 3:
            raise RuntimeError("unexpected %s: %r" % (context, line))
        rows[int(parts[0])] = (parts[1], int(parts[2]))
    return rows


def query_rows(doltlite, db_path, branch):
    sql = (
        ".mode list\n"
        ".separator |\n"
        "SELECT id, v, n FROM kv ORDER BY id;\n"
    )
    out = run_sql(doltlite, db_for_branch(db_path, branch), sql, "query_rows")
    return _parse_kv_rows(out, "row output for %s" % branch)


def query_revision_rows(doltlite, db_path, revision):
    sql = (
        ".mode list\n"
        ".separator |\n"
        "SELECT id, v, n FROM dolt_at_kv(%s) ORDER BY id;\n"
        % sql_quote(revision)
    )
    out = run_sql(doltlite, db_path, sql, "query_revision_rows")
    return _parse_kv_rows(out, "revision row output")


def query_committed_rows(doltlite, db_path, branch):
    sql = (
        ".mode list\n"
        ".separator |\n"
        "SELECT id, v, n FROM dolt_at_kv('HEAD') ORDER BY id;\n"
    )
    out = run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        sql,
        "query_committed_rows",
    )
    return _parse_kv_rows(out, "committed row output")


def query_staged_rows(doltlite, db_path, branch):
    sql = (
        ".mode list\n"
        ".separator |\n"
        "SELECT id, v, n FROM dolt_at_kv('STAGED') ORDER BY id;\n"
    )
    out = run_sql(doltlite, db_for_branch(db_path, branch), sql, "query_staged_rows")
    return _parse_kv_rows(out, "staged row output")


def query_scalar(doltlite, db_path, branch, sql, label):
    out = run_sql(doltlite, db_for_branch(db_path, branch), sql, label)
    lines = [x for x in out.splitlines() if x.strip()]
    return lines[-1].strip() if lines else ""


def query_list(doltlite, db_path, branch, sql, label):
    out = run_sql(doltlite, db_for_branch(db_path, branch), sql, label)
    return [line.strip() for line in out.splitlines() if line.strip()]


def query_schema(doltlite, db_path, branch):
    return query_list(
        doltlite,
        db_path,
        branch,
        (
            ".mode list\n"
            ".separator |\n"
            "SELECT type, name, coalesce(sql, '') FROM sqlite_schema "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name;\n"
        ),
        "query_schema",
    )


def status_counts(doltlite, db_path, branch):
    out = query_scalar(
        doltlite,
        db_path,
        branch,
        "SELECT coalesce(sum(staged),0) || '|' || count(*) FROM dolt_status;",
        "status_counts",
    )
    staged, total = out.split("|")
    return int(staged), int(total)


def schema_objects(doltlite, db_path, branch):
    """Sorted (type, name) pairs of the views and triggers in the working schema."""
    rows = query_list(
        doltlite,
        db_path,
        branch,
        ".mode list\n.separator |\nSELECT type || '|' || name FROM sqlite_schema "
        "WHERE type IN ('view','trigger') ORDER BY type, name;\n",
        "schema_objects",
    )
    return sorted(tuple(r.split("|", 1)) for r in rows)


def branch_hash(doltlite, db_path, branch, ref="HEAD"):
    return query_scalar(
        doltlite, db_path, branch, "SELECT dolt_hashof(%s);" % sql_quote(ref),
        "hashof_%s" % ref,
    )


def commit_rows(doltlite, db_path, commit):
    """kv rows at a commit; the repository's seed commit predates kv."""
    parents = query_scalar(
        doltlite, db_path, "main",
        "SELECT count(*) FROM dolt_commit_ancestors "
        "WHERE commit_hash=%s AND parent_hash IS NOT NULL;"
        % sql_quote(commit),
        "commit_rows_parents",
    )
    if parents == "0":
        return {}
    return query_revision_rows(doltlite, db_path, commit)
