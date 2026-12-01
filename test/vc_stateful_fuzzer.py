#!/usr/bin/env python3
import os
import random
import shutil
import struct
import subprocess
import sys
import tempfile
import time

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


def query_rows(doltlite, db_path, branch):
    sql = (
        ".mode list\n"
        ".separator |\n"
        "SELECT id, v, n FROM kv ORDER BY id;\n"
    )
    out = run_sql(doltlite, db_for_branch(db_path, branch), sql, "query_rows")
    rows = {}
    if not out:
        return rows
    for line in out.splitlines():
        parts = line.split("|")
        if len(parts) != 3:
            raise RuntimeError("unexpected row output for %s: %r" % (branch, line))
        rows[int(parts[0])] = (parts[1], int(parts[2]))
    return rows


def query_revision_rows(doltlite, db_path, revision):
    sql = (
        ".mode list\n"
        ".separator |\n"
        "SELECT id, v, n FROM dolt_at_kv(%s) ORDER BY id;\n"
        % sql_quote(revision)
    )
    out = run_sql(doltlite, db_path, sql, "query_revision_rows")
    rows = {}
    if not out:
        return rows
    for line in out.splitlines():
        parts = line.split("|")
        if len(parts) != 3:
            raise RuntimeError("unexpected revision row output: %r" % line)
        rows[int(parts[0])] = (parts[1], int(parts[2]))
    return rows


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
    rows = {}
    if not out:
        return rows
    for line in out.splitlines():
        parts = line.split("|")
        if len(parts) != 3:
            raise RuntimeError("unexpected committed row output: %r" % line)
        rows[int(parts[0])] = (parts[1], int(parts[2]))
    return rows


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


def new_branch_state(rows):
    return {
        "working": dict(rows),
        "staged": dict(rows),
        "committed": dict(rows),
    }


def sync_vc_result(doltlite, db_path, branch, model):
    working = query_rows(doltlite, db_path, branch)
    committed = query_committed_rows(doltlite, db_path, branch)
    model[branch] = {
        "working": dict(working),
        "staged": dict(working),
        "committed": dict(committed),
    }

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


def three_way(base, ours, theirs):
    """Dolt's cell-wise three-way merge of kv rows. Returns (rows, conflict)."""
    merged = {}
    conflict = False
    for key in set(base) | set(ours) | set(theirs):
        b, o, t = base.get(key), ours.get(key), theirs.get(key)
        if o == t:
            r = o
        elif o == b:
            r = t
        elif t == b:
            r = o
        elif b is None or o is None or t is None:
            conflict = True
            r = o
        else:
            cells = []
            for i in range(len(o)):
                if o[i] == t[i] or t[i] == b[i]:
                    cells.append(o[i])
                elif o[i] == b[i]:
                    cells.append(t[i])
                else:
                    conflict = True
                    cells.append(o[i])
            r = tuple(cells)
        if r is not None:
            merged[key] = r
    return merged, conflict


def query_staged_rows(doltlite, db_path, branch):
    sql = (
        ".mode list\n"
        ".separator |\n"
        "SELECT id, v, n FROM dolt_at_kv('STAGED') ORDER BY id;\n"
    )
    out = run_sql(doltlite, db_for_branch(db_path, branch), sql, "query_staged_rows")
    rows = {}
    if not out:
        return rows
    for line in out.splitlines():
        parts = line.split("|")
        if len(parts) != 3:
            raise RuntimeError("unexpected staged row output: %r" % line)
        rows[int(parts[0])] = (parts[1], int(parts[2]))
    return rows


def kv_state(doltlite, db_path, branch):
    return {
        "working": query_rows(doltlite, db_path, branch),
        "staged": query_staged_rows(doltlite, db_path, branch),
        "committed": query_committed_rows(doltlite, db_path, branch),
    }


def state_of(working, staged, committed):
    return {
        "working": dict(working),
        "staged": dict(staged),
        "committed": dict(committed),
    }


def clean_state(rows):
    return state_of(rows, rows, rows)


def refused(output, needles):
    return any(needle in output for needle in needles)


def expect_one_of(doltlite, db_path, branch, model, outcomes, label, output):
    """The engine's kv state must be exactly one predicted outcome. A VC op
    that silently did nothing, or did something else, matches none."""
    actual = kv_state(doltlite, db_path, branch)
    for name, state in outcomes:
        if actual == state:
            model[branch] = state
            return name
    raise AssertionError(
        "%s on %s matched no predicted outcome\npredicted=%r\nactual=%r\noutput:\n%s"
        % (label, branch, outcomes, actual, output)
    )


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


class VirtualBaseConflict(Exception):
    pass


class MergeBaseModel:
    def __init__(self, parents, load_snapshot, load_date):
        self.parents = dict(parents)
        self.load_snapshot = load_snapshot
        self.load_date = load_date
        self.snapshots = {}
        self.dates = {}
        self.reachable = {}
        self.bases = {}

    def ancestors(self, commit):
        if commit not in self.reachable:
            seen = set()
            pending = [commit]
            while pending:
                node = pending.pop()
                if node not in seen:
                    seen.add(node)
                    pending.extend(self.parents[node])
            self.reachable[commit] = seen
        return self.reachable[commit]

    def snapshot(self, commit):
        if commit not in self.snapshots:
            self.snapshots[commit] = self.load_snapshot(commit)
        return self.snapshots[commit]

    def date(self, commit):
        if commit not in self.dates:
            self.dates[commit] = self.load_date(commit)
        return self.dates[commit]

    def base(self, left, right):
        pair = frozenset((left, right))
        if pair in self.bases:
            return self.bases[pair]
        common = self.ancestors(left) & self.ancestors(right)
        best = common - {p for node in common for p in self.parents[node]}
        if not best:
            raise AssertionError("merge model found no common ancestor")
        if len(best) == 1:
            result = next(iter(best))
        else:
            ordered = sorted(best, key=lambda h: (self.date(h), h))
            result = ordered[0]
            for other in ordered[1:]:
                ancestor = self.base(result, other)
                base_rows, base_objects = self.snapshot(ancestor)
                our_rows, our_objects = self.snapshot(result)
                their_rows, their_objects = self.snapshot(other)
                rows, conflict = three_way(base_rows, our_rows, their_rows)
                if conflict:
                    raise VirtualBaseConflict()
                objects = ((our_objects & their_objects)
                           | ((our_objects ^ their_objects) - base_objects))
                node = (result, other)
                self.parents[node] = (result, other)
                self.snapshots[node] = (rows, objects)
                self.dates[node] = max(self.date(result), self.date(other))
                result = node
        self.bases[pair] = result
        return result


def read_merge_model(doltlite, db_path, left, right):
    edges = query_list(
        doltlite, db_path, "main",
        ".mode list\n.separator |\n"
        "WITH RECURSIVE ancestry(h) AS ("
        " VALUES(%s),(%s) UNION"
        " SELECT c.parent_hash FROM ancestry a CROSS JOIN dolt_commit_ancestors c"
        " WHERE c.commit_hash=a.h AND c.parent_hash IS NOT NULL"
        ") SELECT c.commit_hash, coalesce(c.parent_hash,'')"
        " FROM ancestry a CROSS JOIN dolt_commit_ancestors c"
        " WHERE c.commit_hash=a.h ORDER BY c.commit_hash,c.parent_index;"
        % (sql_quote(left), sql_quote(right)),
        "merge_model_parents",
    )
    parents = {}
    for edge in edges:
        commit, parent = edge.split("|")
        parents.setdefault(commit, [])
        if parent:
            parents[commit].append(parent)

    def snapshot(commit):
        rows = query_revision_rows(doltlite, db_path, commit) if parents[commit] else {}
        return rows, set(schema_objects(doltlite, db_path, commit))

    def date(commit):
        value = query_scalar(doltlite, db_path, "main",
                             "SELECT date FROM dolt_log(%s) WHERE commit_hash=%s;"
                             % (sql_quote(commit), sql_quote(commit)), "merge_model_date")
        if not value:
            raise AssertionError("merge model found no date for %s" % commit)
        return value

    return MergeBaseModel(parents, snapshot, date)


def merge_prediction_state(doltlite, db_path, ours_branch, ours_rows, theirs_ref,
                           theirs_rows):
    ours_hash = branch_hash(doltlite, db_path, ours_branch)
    theirs_hash = branch_hash(doltlite, db_path, ours_branch, theirs_ref)
    model = read_merge_model(doltlite, db_path, ours_hash, theirs_hash)
    try:
        base_rows, base_objects = model.snapshot(model.base(ours_hash, theirs_hash))
    except VirtualBaseConflict:
        return dict(ours_rows), True, False, None
    if theirs_hash in model.ancestors(ours_hash):
        return dict(ours_rows), False, False, base_objects
    if ours_hash in model.ancestors(theirs_hash):
        return dict(theirs_rows), False, True, base_objects
    merged, conflict = three_way(base_rows, ours_rows, theirs_rows)
    return merged, conflict, False, base_objects


def merge_prediction(doltlite, db_path, ours_branch, ours_rows, theirs_ref,
                     theirs_rows):
    return merge_prediction_state(doltlite, db_path, ours_branch, ours_rows,
                                  theirs_ref, theirs_rows)[:3]


def assert_rows(doltlite, db_path, branch, model):
    actual = query_rows(doltlite, db_path, branch)
    expected = model[branch]["working"]
    if actual != expected:
        raise AssertionError(
            "row model mismatch on %s\nexpected=%r\nactual=%r"
            % (branch, expected, actual)
        )
    committed = query_committed_rows(doltlite, db_path, branch)
    expected_committed = model[branch]["committed"]
    if committed != expected_committed:
        raise AssertionError(
            "HEAD model mismatch on %s\nexpected=%r\nactual=%r"
            % (branch, expected_committed, committed)
        )
    staged = query_staged_rows(doltlite, db_path, branch)
    if staged != model[branch]["staged"]:
        raise AssertionError(
            "staged model mismatch on %s\nexpected=%r\nactual=%r"
            % (branch, model[branch]["staged"], staged)
        )


def assert_hash_shape(doltlite, db_path, branch):
    for table in ("kv", "t_flex") + SHAPE_TABLES:
        h = query_scalar(
            doltlite,
            db_path,
            branch,
            "SELECT dolt_hashof_table(%s);" % sql_quote(table),
            "hash_shape_%s" % table,
        )
        if len(h) != 40 or any(c not in "0123456789abcdef" for c in h):
            raise AssertionError("bad table hash for %s %s: %r" % (branch, table, h))


def assert_clean_commit_stable(doltlite, db_path, branch):
    h1 = query_scalar(doltlite, db_path, branch, "SELECT dolt_hashof_db();", "hash_before")
    h2 = query_scalar(doltlite, db_path, branch, "SELECT dolt_hashof_db();", "hash_after")
    if h1 != h2:
        raise AssertionError("db hash changed across reopen on %s: %s != %s" % (branch, h1, h2))


def assert_refs(doltlite, db_path, branches, tags):
    actual_branches = query_list(
        doltlite,
        db_path,
        "main",
        "SELECT name FROM dolt_branches ORDER BY name;",
        "branch_refs",
    )
    if actual_branches != sorted(branches):
        raise AssertionError(
            "branch refs mismatch\nexpected=%r\nactual=%r"
            % (sorted(branches), actual_branches)
        )
    actual_tags = query_list(
        doltlite,
        db_path,
        "main",
        "SELECT tag_name FROM dolt_tags ORDER BY tag_name;",
        "tag_refs",
    )
    if actual_tags != sorted(tags):
        raise AssertionError(
            "tag refs mismatch\nexpected=%r\nactual=%r"
            % (sorted(tags), actual_tags)
        )


def assert_generated_indexes(doltlite, db_path, branch):
    """VIRTUAL/STORED generated indexes must contain every table row."""
    for table, index in (("t_gen", "t_gen_g"), ("t_int", "t_int_g")):
        via_scan = query_scalar(
            doltlite, db_path, branch,
            "SELECT count(*) FROM %s NOT INDEXED;" % table,
            "gen_scan_%s" % table,
        )
        via_idx = query_scalar(
            doltlite, db_path, branch,
            "SELECT count(*) FROM %s INDEXED BY %s;" % (table, index),
            "gen_idx_%s" % table,
        )
        if via_scan != via_idx:
            raise AssertionError(
                "generated index %s on %s disagrees with the table: "
                "index=%s scan=%s" % (index, branch, via_idx, via_scan)
            )


def check_invariants(doltlite, db_path, branches, tags, model, rng):
    for branch in branches:
        assert_rows(doltlite, db_path, branch, model)
        assert_generated_indexes(doltlite, db_path, branch)
    branch = rng.choice(branches)
    assert_hash_shape(doltlite, db_path, branch)
    assert_clean_commit_stable(doltlite, db_path, branch)
    schema = query_schema(doltlite, db_path, branch)
    if schema != query_schema(doltlite, db_path, branch):
        raise AssertionError("schema changed across reopen on %s" % branch)

    if rng.randrange(4) == 0:
        for each in branches:
            out = query_scalar(doltlite, db_path, each, "PRAGMA integrity_check;", "integrity")
            if out != "ok":
                raise AssertionError("integrity_check on %s returned %r" % (each, out))
    if rng.randrange(4) == 0:
        assert_refs(doltlite, db_path, branches, tags)
    assert_related_consistent(doltlite, db_path, branch)
    assert_generated_columns(doltlite, db_path, branch)
    assert_views_query(doltlite, db_path, branch)
    if rng.randrange(6) == 0:
        assert_triggers_fire(doltlite, db_path, branch)
    if rng.randrange(4) == 0:
        assert_shadow_tables_consistent(doltlite, db_path, branch)
        assert_vtabs_consistent(doltlite, db_path, branch)
    if rng.randrange(3) == 0:
        assert_wor_row_value_seeks(doltlite, db_path, branch, rng)
    if rng.randrange(8) == 0:
        assert_reindex_preserves_answers(doltlite, db_path, branch)


def branch_base(branch):
    return (0 if branch == "main" else int(branch[1:])) * 10000


def mutate_related(doltlite, db_path, branch, rng, step):
    """Write the foreign key, index and shadow-table shapes on one branch."""
    base = branch_base(branch)
    grp = base + rng.randrange(4)
    key = base + 100 + rng.randrange(60)
    action = rng.choice(
        ("insert_null", "insert_parent", "flip_to_parent", "flip_to_null",
         "delete_child", "duplicate", "doc_insert", "doc_delete")
    )
    parent = rng.randrange(1, SEED_PARENTS + 1)
    text = "row %s %05d doc" % (branch, step)

    if action == "insert_null":
        sql = (
            "INSERT INTO child(id, parent_id, grp, name, body) "
            "VALUES(%d, NULL, %d, 'n%d', %s) "
            "ON CONFLICT(id) DO UPDATE SET parent_id=NULL, grp=excluded.grp, "
            "name=excluded.name, body=excluded.body;"
            % (key, grp, key, sql_quote(text))
        )
    elif action == "insert_parent":
        sql = (
            "INSERT INTO child(id, parent_id, grp, name, body) "
            "VALUES(%d, %d, %d, 'n%d', %s) "
            "ON CONFLICT(id) DO UPDATE SET parent_id=excluded.parent_id, "
            "grp=excluded.grp, name=excluded.name, body=excluded.body;"
            % (key, parent, grp, key, sql_quote(text))
        )
    elif action == "flip_to_parent":
        sql = "UPDATE child SET parent_id=%d WHERE id=%d;" % (parent, key)
    elif action == "flip_to_null":
        sql = "UPDATE child SET parent_id=NULL WHERE id=%d;" % key
    elif action == "delete_child":
        sql = "DELETE FROM child WHERE id=%d;" % key
    elif action == "doc_insert":
        # fts5 has no UPSERT; replace the row instead.
        rowid = base + 200 + rng.randrange(40)
        sql = (
            "DELETE FROM docs WHERE rowid=%d;\n"
            "INSERT INTO docs(rowid, body) VALUES(%d, %s);"
            % (rowid, rowid, sql_quote(text))
        )
    elif action == "doc_delete":
        sql = "DELETE FROM docs WHERE rowid=%d;" % (base + 200 + rng.randrange(40))
    else:
        # A second row with the same partial-index key must still be refused,
        # whatever merges and rebases did to the index in between.
        # One row per (branch, grp) owns the duplicate probe name, so seeding
        # it is idempotent however many times this action runs.
        seed_id = base + 900 + (grp - base)
        run_sql(
            doltlite,
            db_for_branch(db_path, branch),
            "INSERT INTO child(id, parent_id, grp, name, body) "
            "VALUES(%d, NULL, %d, 'dup%d', 'seed') "
            "ON CONFLICT(id) DO UPDATE SET parent_id=NULL, grp=excluded.grp, "
            "name=excluded.name;" % (seed_id, grp, grp),
            "dup_seed_%s" % branch,
        )
        out = run_sql(
            doltlite,
            db_for_branch(db_path, branch),
            "INSERT INTO child(id, parent_id, grp, name, body) "
            "VALUES(%d, NULL, %d, 'dup%d', 'clash');" % (seed_id + 50, grp, grp),
            "dup_clash_%s" % branch,
            allowed_errors=("UNIQUE constraint failed",),
        )
        if out is not None:
            raise AssertionError(
                "duplicate partial-index key accepted on %s (grp=%d)" % (branch, grp)
            )
        return

    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        sql,
        "mutate_related_%s" % branch,
        allowed_errors=("UNIQUE constraint failed",),
    )


def assert_related_consistent(doltlite, db_path, branch):
    """Indexes must answer what a scan answers, and no constraint may fire.

    A row the partial predicate excludes has no business in the index, and a
    stale entry only shows up when something walks the whole index, which is
    what the foreign-key and constraint checks do.
    """
    pairs = (
        ("SELECT coalesce(group_concat(id),'') FROM "
         "(SELECT id FROM child WHERE parent_id IS NOT NULL ORDER BY id);",
         "SELECT coalesce(group_concat(id),'') FROM "
         "(SELECT id FROM child NOT INDEXED WHERE parent_id IS NOT NULL ORDER BY id);"),
        ("SELECT coalesce(group_concat(id),'') FROM "
         "(SELECT id FROM child WHERE parent_id IS NULL ORDER BY id);",
         "SELECT coalesce(group_concat(id),'') FROM "
         "(SELECT id FROM child NOT INDEXED WHERE parent_id IS NULL ORDER BY id);"),
        ("SELECT count(*) FROM child WHERE grp >= 0;",
         "SELECT count(*) FROM child NOT INDEXED WHERE grp >= 0;"),
    )
    for indexed_sql, scan_sql in pairs:
        via_index = query_scalar(doltlite, db_path, branch, indexed_sql, "idx_read")
        via_scan = query_scalar(doltlite, db_path, branch, scan_sql, "scan_read")
        if via_index != via_scan:
            raise AssertionError(
                "index and scan disagree on %s\nsql=%s\nindex=%r scan=%r"
                % (branch, indexed_sql, via_index, via_scan)
            )

    fk = query_scalar(
        doltlite,
        db_path,
        branch,
        "SELECT count(*) FROM pragma_foreign_key_check;",
        "foreign_key_check",
    )
    if fk != "0":
        raise AssertionError("foreign_key_check reported %s rows on %s" % (fk, branch))

    violations = query_scalar(
        doltlite,
        db_path,
        branch,
        "SELECT count(*) FROM dolt_constraint_violations;",
        "constraint_violations",
    )
    if violations != "0":
        raise AssertionError(
            "%s constraint violations recorded on %s" % (violations, branch)
        )


def assert_shadow_tables_consistent(doltlite, db_path, branch):
    """fts5 keeps its content, index and docsize shadow tables in step; its own
    integrity command is the check for all three at once."""
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "INSERT INTO docs(docs) VALUES('integrity-check');",
        "fts_integrity_%s" % branch,
    )
    matched = query_scalar(
        doltlite,
        db_path,
        branch,
        "SELECT count(*) FROM docs WHERE docs MATCH 'doc';",
        "fts_match",
    )
    stored = query_scalar(
        doltlite,
        db_path,
        branch,
        "SELECT count(*) FROM docs WHERE body LIKE '%doc%';",
        "fts_scan",
    )
    if matched != stored:
        raise AssertionError(
            "fts5 index and content disagree on %s: match=%s content=%s"
            % (branch, matched, stored)
        )


def mutate_vtabs(doltlite, db_path, branch, rng, step):
    """Mutate RTree (boxes) and vec1 (vecs) virtual tables on one branch."""
    base = branch_base(branch)
    action = rng.choice((
        "box_insert", "box_insert", "box_delete",
        "vec_insert", "vec_insert", "vec_delete",
        "vec_rebuild_flat", "vec_train_rebuild", "vec_knn",
    ))
    if action == "box_insert":
        bid = base + 300 + rng.randrange(40)
        x0 = float(rng.randrange(0, 80))
        x1 = x0 + float(rng.randrange(1, 20))
        y0 = float(rng.randrange(0, 80))
        y1 = y0 + float(rng.randrange(1, 20))
        sql = (
            "DELETE FROM boxes WHERE id=%d;\n"
            "INSERT INTO boxes(id, x0, x1, y0, y1) VALUES(%d, %.1f, %.1f, %.1f, %.1f);"
            % (bid, bid, x0, x1, y0, y1)
        )
    elif action == "box_delete":
        bid = base + 300 + rng.randrange(40)
        sql = "DELETE FROM boxes WHERE id=%d;" % bid
    elif action == "vec_insert":
        vid = base + 400 + rng.randrange(40)
        sql = (
            "DELETE FROM vecs WHERE rowid=%d;\n"
            "INSERT INTO vecs(rowid, vector) VALUES(%d, %s);"
            % (vid, vid, vec4_literal(rng))
        )
    elif action == "vec_delete":
        vid = base + 400 + rng.randrange(40)
        sql = "DELETE FROM vecs WHERE rowid=%d;" % vid
    elif action == "vec_rebuild_flat":
        sql = "INSERT INTO vecs(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');"
    elif action == "vec_train_rebuild":
        raw_count = query_scalar(
            doltlite, db_path, branch,
            "SELECT count(*) FROM vecs_base WHERE length(vector)=16;",
            "vec_raw_count_%s" % branch,
        )
        if not raw_count.isdigit() or int(raw_count) < 8:
            sql = "INSERT INTO vecs(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');"
        else:
            sql = (
                "INSERT INTO vecs(cmd, arg) VALUES ('rebuild', "
                "(SELECT vec1_train(vector, '{nbucket: 2, distance: \"l2\"}') "
                "FROM vecs_base WHERE length(vector)=16));"
            )
    else:
        sql = "SELECT rowid FROM vecs(%s, '{k: 3, nprobe: 2}');" % vec4_literal(rng)

    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        sql,
        "mutate_vtabs_%s_%s" % (action, branch),
        allowed_errors=("too few training vectors",),
    )


def assert_vtabs_consistent(doltlite, db_path, branch):
    """Verify RTree (boxes) integrity/range consistency and vec1 (vecs) queryability."""
    sql = (
        ".mode list\n"
        ".separator |\n"
        "SELECT 'RTREE_CHK|' || rtreecheck('boxes');\n"
        "SELECT 'BOX_CNT|' || (SELECT count(*) FROM boxes) || '|' || "
        "(SELECT count(*) FROM boxes_rowid);\n"
        "SELECT 'BOX_IDX|' || coalesce(group_concat(id), '') FROM "
        "(SELECT id FROM boxes WHERE x1 >= 10.0 AND x0 <= 60.0 "
        "AND y1 >= 10.0 AND y0 <= 60.0 ORDER BY id);\n"
        "SELECT 'BOX_SCAN|' || coalesce(group_concat(id), '') FROM "
        "(SELECT id FROM boxes WHERE +x1 >= 10.0 AND +x0 <= 60.0 "
        "AND +y1 >= 10.0 AND +y0 <= 60.0 ORDER BY id);\n"
        "SELECT 'VEC_BASE|' || count(*) FROM vecs_base;\n"
        "SELECT 'VEC_KNN|' || count(*) FROM "
        "vecs(x'0000803f000000000000000000000000', '{k: 3, nprobe: 2}');\n"
    )
    out = run_sql(doltlite, db_for_branch(db_path, branch), sql, "vtab_check_%s" % branch)
    vals = {}
    for line in out.splitlines():
        tag, _, rest = line.partition("|")
        vals[tag] = rest
    if vals.get("RTREE_CHK") != "ok":
        raise AssertionError("rtreecheck('boxes') on %s returned %r" % (branch, vals.get("RTREE_CHK")))
    box_cnt, rowid_cnt = vals.get("BOX_CNT", "|").split("|", 1)
    if box_cnt != rowid_cnt:
        raise AssertionError(
            "boxes count mismatch on %s: boxes=%s boxes_rowid=%s"
            % (branch, box_cnt, rowid_cnt)
        )
    if vals.get("BOX_IDX") != vals.get("BOX_SCAN"):
        raise AssertionError(
            "boxes range query disagrees with scan on %s: idx=%r scan=%r"
            % (branch, vals.get("BOX_IDX"), vals.get("BOX_SCAN"))
        )
    vec_base = int(vals["VEC_BASE"])
    vec_knn = int(vals["VEC_KNN"])
    if vec_knn < 0 or vec_knn > 3 or (vec_base > 0 and vec_knn == 0):
        raise AssertionError(
            "vecs KNN count invalid on %s: base=%d knn=%d"
            % (branch, vec_base, vec_knn)
        )


def assert_wor_row_value_seeks(doltlite, db_path, branch, rng):
    """Composite-PK WITHOUT ROWID row-value seeks must match full-table scans."""
    sample = query_list(
        doltlite, db_path, branch,
        ".mode list\n.separator |\n"
        "SELECT a, b FROM t_wor_comp ORDER BY a, b LIMIT 20;\n",
        "wor_sample_%s" % branch,
    )
    if sample:
        pa, pb_s = rng.choice(sample).split("|", 1)
        pb = int(pb_s)
        pa2, pb2_s = rng.choice(sample).split("|", 1)
        pb2 = int(pb2_s)
    else:
        pa, pb = "a0", 0
        pa2, pb2 = "a1", 5
    qa, qa2 = sql_quote(pa), sql_quote(pa2)
    sql = (
        ".mode list\n"
        ".separator |\n"
        "SELECT 'GE_IDX|' || coalesce(group_concat(a || ':' || b || ':' || coalesce(v,'')), '') "
        "FROM (SELECT a, b, v FROM t_wor_comp WHERE (a, b) >= (%s, %d) ORDER BY a, b);\n"
        "SELECT 'GE_SCAN|' || coalesce(group_concat(a || ':' || b || ':' || coalesce(v,'')), '') "
        "FROM (SELECT a, b, v FROM t_wor_comp NOT INDEXED WHERE (+a, +b) >= (%s, %d) ORDER BY a, b);\n"
        "SELECT 'GT_IDX|' || coalesce(group_concat(a || ':' || b || ':' || coalesce(v,'')), '') "
        "FROM (SELECT a, b, v FROM t_wor_comp WHERE (a, b) > (%s, %d) ORDER BY a, b);\n"
        "SELECT 'GT_SCAN|' || coalesce(group_concat(a || ':' || b || ':' || coalesce(v,'')), '') "
        "FROM (SELECT a, b, v FROM t_wor_comp NOT INDEXED WHERE (+a, +b) > (%s, %d) ORDER BY a, b);\n"
        "SELECT 'IN_IDX|' || coalesce(group_concat(a || ':' || b || ':' || coalesce(v,'')), '') "
        "FROM (SELECT a, b, v FROM t_wor_comp WHERE (a, b) IN ((%s, %d), (%s, %d)) ORDER BY a, b);\n"
        "SELECT 'IN_SCAN|' || coalesce(group_concat(a || ':' || b || ':' || coalesce(v,'')), '') "
        "FROM (SELECT a, b, v FROM t_wor_comp NOT INDEXED WHERE (+a, +b) IN ((%s, %d), (%s, %d)) ORDER BY a, b);\n"
        % (qa, pb, qa, pb, qa, pb, qa, pb, qa, pb, qa2, pb2, qa, pb, qa2, pb2)
    )
    out = run_sql(doltlite, db_for_branch(db_path, branch), sql, "wor_seek_%s" % branch)
    vals = {}
    for line in out.splitlines():
        tag, _, rest = line.partition("|")
        vals[tag] = rest
    for op in ("GE", "GT", "IN"):
        if vals.get(op + "_IDX") != vals.get(op + "_SCAN"):
            raise AssertionError(
                "WITHOUT ROWID row-value %s seek disagrees with scan on %s "
                "(pivot=(%r,%d),(%r,%d))\nidx=%r\nscan=%r"
                % (op, branch, pa, pb, pa2, pb2, vals.get(op + "_IDX"), vals.get(op + "_SCAN"))
            )


def secondary_index_hashes(doltlite, db_path, branch):
    """Hash of every CREATE INDEX / UNIQUE INDEX, labeled by name.

    Clustered PK tables (TEXT / composite / WITHOUT ROWID) are the table
    itself. ADD COLUMN without a default leaves omitted-NULL encoding in those
    trees; REINDEX rewrites the NULLs and dolt_hashof_table / dolt_hashof_db
    move even though SELECT * does not. Secondary indexes have no such
    rewrite, so a hash that moves is a stale entry.
    """
    sql = (
        ".mode list\n"
        ".separator |\n"
        "SELECT name, dolt_hashof_index(name) FROM sqlite_schema\n"
        " WHERE type='index' AND sql IS NOT NULL ORDER BY name;\n"
    )
    out = run_sql(
        doltlite, db_for_branch(db_path, branch), sql, "secondary_index_hashes"
    )
    hashes = {}
    for line in (out or "").splitlines():
        parts = line.split("|", 1)
        if len(parts) != 2:
            continue
        hashes[parts[0]] = parts[1]
    return hashes


def logical_table_dumps(doltlite, db_path, branch):
    """SELECT * of every fuzzed table, so a clustered PK rewrite cannot hide."""
    dumps = {}
    for table in ("kv", "child") + SHAPE_TABLES:
        sql = (
            ".headers off\n"
            ".mode list\n"
            ".separator |\n"
            "SELECT * FROM %s ORDER BY 1, 2, 3;\n" % table
        )
        dumps[table] = run_sql(
            doltlite, db_for_branch(db_path, branch), sql, "dump_%s" % table
        ) or ""
    return dumps


def format_hash_diff(before, after):
    keys = sorted(set(before) | set(after))
    lines = []
    for key in keys:
        b = before.get(key)
        a = after.get(key)
        if b == a:
            continue
        lines.append("%s before=%s after=%s" % (key, b, a))
    return "\n".join(lines) if lines else "(no labeled object changed)"


def assert_reindex_preserves_answers(doltlite, db_path, branch):
    """Rebuilding an index that is already right must change nothing.

    REINDEX writes the index the engine believes the rows imply, so a hash that
    moves means what was stored did not match the rows: an entry missing, or an
    entry a partial predicate excludes. The answers a query returns are the
    weaker half of this check, because a stale entry can hide behind a range
    scan that never visits it.
    """
    probe = (
        "SELECT coalesce(group_concat(id),'') FROM "
        "(SELECT id FROM child WHERE parent_id IS NOT NULL ORDER BY id);"
    )
    before_rows = query_scalar(doltlite, db_path, branch, probe, "reindex_before")
    before_hash = secondary_index_hashes(doltlite, db_path, branch)
    before_dump = logical_table_dumps(doltlite, db_path, branch)
    run_sql(doltlite, db_for_branch(db_path, branch), "REINDEX;", "reindex_%s" % branch)
    after_rows = query_scalar(doltlite, db_path, branch, probe, "reindex_after")
    after_hash = secondary_index_hashes(doltlite, db_path, branch)
    after_dump = logical_table_dumps(doltlite, db_path, branch)
    if before_rows != after_rows:
        raise AssertionError(
            "REINDEX changed answers on %s\nbefore=%r after=%r"
            % (branch, before_rows, after_rows)
        )
    if before_hash != after_hash:
        raise AssertionError(
            "REINDEX changed an index hash on %s, so the stored index did not "
            "match its rows\n%s"
            % (branch, format_hash_diff(before_hash, after_hash))
        )
    if before_dump != after_dump:
        raise AssertionError(
            "REINDEX changed table rows on %s\n%s"
            % (branch, format_hash_diff(before_dump, after_dump))
        )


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


def mutate_schema_objects(doltlite, db_path, branch, rng, step):
    """Create, replace or drop a view or trigger on one branch."""
    objects = schema_objects(doltlite, db_path, branch)
    prefix = "_%s_" % branch
    views = [n for t, n in objects if t == "view" and prefix in n]
    triggers = [n for t, n in objects if t == "trigger" and prefix in n]
    actions = ["create_view", "create_trigger"]
    if views:
        actions.extend(("drop_view", "replace_view"))
    if triggers:
        actions.extend(("drop_trigger", "replace_trigger"))
    action = rng.choice(actions)
    vname = "v%s%d" % (prefix, step)
    tname = "tr%s%d" % (prefix, step)
    selects = (
        "SELECT id, v FROM kv WHERE id > %d" % rng.randrange(1000),
        "SELECT id FROM child WHERE parent_id IS NULL",
        "SELECT c.id, p.id AS pid FROM child c JOIN parent p ON p.id = c.parent_id",
        "SELECT count(*) AS n FROM kv",
    )
    events = ("AFTER INSERT ON child", "AFTER UPDATE ON child",
              "AFTER DELETE ON child", "AFTER INSERT ON parent")

    if action == "create_view":
        comment = "-- view %d\n" % step if rng.randrange(3) == 0 else ""
        sql = maybe_comment_ddl(
            "CREATE VIEW %s AS %s%s;" % (vname, comment, rng.choice(selects)),
            rng, step,
        )
        expect = ("view", vname, True)
    elif action == "replace_view":
        vname = rng.choice(views)
        comment = "/* view %d */ " % step if rng.randrange(3) == 0 else ""
        sql = "DROP VIEW %s; %s" % (
            vname,
            maybe_comment_ddl(
                "CREATE VIEW %s AS %s%s;" % (vname, comment, rng.choice(selects)),
                rng, step,
            ),
        )
        expect = ("view", vname, True)
    elif action == "drop_view":
        vname = rng.choice(views)
        sql = "DROP VIEW %s;" % vname
        expect = ("view", vname, False)
    elif action == "create_trigger":
        event = rng.choice(events)
        ref = "old" if "DELETE" in event else "new"
        body_comment = "-- tr %d\n" % step if rng.randrange(3) == 0 else ""
        sql = maybe_comment_ddl(
            "CREATE TRIGGER %s %s BEGIN %sINSERT INTO audit(id, note) "
            "SELECT %s.id, %s WHERE NOT EXISTS (SELECT 1 FROM audit WHERE id = %s.id); END;"
            % (tname, event, body_comment, ref, sql_quote(tname), ref),
            rng, step,
        )
        expect = ("trigger", tname, True)
    elif action == "replace_trigger":
        tname = rng.choice(triggers)
        event = rng.choice(events)
        ref = "old" if "DELETE" in event else "new"
        body_comment = "/* tr %d */ " % step if rng.randrange(3) == 0 else ""
        sql = "DROP TRIGGER %s; %s" % (
            tname,
            maybe_comment_ddl(
                "CREATE TRIGGER %s %s BEGIN %sINSERT INTO audit(id, note) "
                "SELECT %s.id, %s WHERE NOT EXISTS (SELECT 1 FROM audit WHERE id = %s.id); END;"
                % (tname, event, body_comment, ref, sql_quote(tname + "b"), ref),
                rng, step,
            ),
        )
        expect = ("trigger", tname, True)
    else:
        tname = rng.choice(triggers)
        sql = "DROP TRIGGER %s;" % tname
        expect = ("trigger", tname, False)

    run_sql(doltlite, db_for_branch(db_path, branch), sql, "schema_object_%s_%s" % (action, branch))
    after = schema_objects(doltlite, db_path, branch)
    present = (expect[0], expect[1]) in after
    if present != expect[2]:
        raise AssertionError(
            "%s on %s did not take: %s %s present=%s\nschema=%r"
            % (action, branch, expect[0], expect[1], present, after)
        )
    if after == objects and action.startswith("create"):
        raise AssertionError("%s on %s left the schema unchanged" % (action, branch))
    if action.startswith("create"):
        rows = query_list(
            doltlite,
            db_path,
            branch,
            "SELECT table_name || '|' || staged FROM dolt_status WHERE table_name='dolt_schemas';",
            "schema_object_status",
        )
        if not rows:
            raise AssertionError(
                "%s on %s left dolt_status without a dolt_schemas row" % (action, branch)
            )


def assert_views_query(doltlite, db_path, branch):
    """Every view must still answer: its tables and columns are never dropped."""
    for kind, name in schema_objects(doltlite, db_path, branch):
        if kind != "view":
            continue
        query_scalar(
            doltlite,
            db_path,
            branch,
            "SELECT count(*) FROM %s;" % name,
            "view_query_%s" % name,
        )


def assert_triggers_fire(doltlite, db_path, branch):
    """A probe insert into child must reach audit exactly when an AFTER INSERT
    trigger on child is defined, and the probe is removed afterwards."""
    base = branch_base(branch)
    probe = base + 9500
    triggers = query_list(
        doltlite,
        db_path,
        branch,
        ".mode list\n.separator |\nSELECT name FROM sqlite_schema WHERE type='trigger' "
        "AND tbl_name='child' AND sql LIKE '%AFTER INSERT%';\n",
        "insert_triggers",
    )
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "DELETE FROM audit WHERE id=%d; DELETE FROM child WHERE id=%d;" % (probe, probe),
        "probe_clear_%s" % branch,
    )
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "INSERT INTO child(id, parent_id, grp, name, body) VALUES(%d, NULL, %d, 'probe', 'probe doc');"
        % (probe, base + 9),
        "probe_insert_%s" % branch,
    )
    fired = query_scalar(
        doltlite, db_path, branch,
        "SELECT count(*) FROM audit WHERE id=%d;" % probe, "probe_audit",
    )
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "DELETE FROM child WHERE id=%d; DELETE FROM audit WHERE id=%d;" % (probe, probe),
        "probe_cleanup_%s" % branch,
    )
    expected = "1" if triggers else "0"
    if fired != expected:
        raise AssertionError(
            "trigger probe on %s: audit rows=%s with insert triggers=%r"
            % (branch, fired, triggers)
        )


def mutate_branch(doltlite, db_path, branch, model, rng, step):
    branch_num = 0 if branch == "main" else int(branch[1:])
    key_base = branch_num * 10000
    key = key_base + rng.randrange(1, 80)
    action = rng.choice(("insert", "update", "delete"))

    if action == "delete":
        sql = "DELETE FROM kv WHERE id=%d;" % key
        model[branch]["working"].pop(key, None)
    else:
        val = "%s_%05d_%04d" % (branch, step, rng.randrange(10000))
        n = rng.randrange(1000000)
        sql = (
            "INSERT INTO kv(id, v, n) VALUES(%d, %s, %d) "
            "ON CONFLICT(id) DO UPDATE SET v=excluded.v, n=excluded.n;"
            % (key, sql_quote(val), n)
        )
        model[branch]["working"][key] = (val, n)

    run_sql(doltlite, db_for_branch(db_path, branch), sql, "mutate_%s" % branch)


def transaction_branch(doltlite, db_path, branch, model, step, outcome):
    branch_num = 0 if branch == "main" else int(branch[1:])
    key_base = branch_num * 10000 + step * 2 + 1000
    pre_value = "pre_tx_%s_%05d" % (branch, step)
    tx_value = "in_tx_%s_%05d" % (branch, step)
    pre_sql = (
        "INSERT INTO kv(id, v, n) VALUES(%d, %s, %d) "
        "ON CONFLICT(id) DO UPDATE SET v=excluded.v, n=excluded.n;"
        % (key_base, sql_quote(pre_value), step)
    )
    run_sql(doltlite, db_for_branch(db_path, branch), pre_sql, "pre_transaction_%s" % branch)
    model[branch]["working"][key_base] = (pre_value, step)

    before = {name: dict(rows) for name, rows in model[branch].items()}
    before_schema = query_schema(doltlite, db_path, branch)
    before_status = status_counts(doltlite, db_path, branch)
    table = "tx_aux_%d" % step
    statements = [
        "BEGIN;",
        (
            "INSERT INTO kv(id, v, n) VALUES(%d, %s, %d) "
            "ON CONFLICT(id) DO UPDATE SET v=excluded.v, n=excluded.n;"
            % (key_base + 1, sql_quote(tx_value), step + 1)
        ),
        "CREATE TABLE %s(id INTEGER PRIMARY KEY, payload TEXT);" % table,
        "INSERT INTO %s VALUES(1, %s);" % (table, sql_quote(tx_value)),
        "CREATE INDEX %s_idx ON %s(payload);" % (table, table),
        "SELECT dolt_add('-A');",
    ]
    expected = dict(before["working"])
    expected[key_base + 1] = (tx_value, step + 1)
    if outcome == "rollback":
        statements.append("ROLLBACK;")
    elif outcome == "commit":
        statements.append("COMMIT;")
    else:
        statements.append(
            "SELECT dolt_commit('-m',%s);"
            % sql_quote("stateful transaction %s %d" % (branch, step))
        )
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "\n".join(statements),
        "transaction_%s_%s" % (outcome, branch),
        timeout=30,
    )

    schema = query_schema(doltlite, db_path, branch)
    status = status_counts(doltlite, db_path, branch)
    if outcome == "rollback":
        model[branch] = before
        if schema != before_schema:
            raise AssertionError("transaction rollback kept schema changes on %s" % branch)
        if status != before_status:
            raise AssertionError("transaction rollback kept staged changes on %s" % branch)
    else:
        model[branch]["working"] = dict(expected)
        model[branch]["staged"] = dict(expected)
        if outcome == "vc_commit":
            model[branch]["committed"] = dict(expected)
            if status != (0, 0):
                raise AssertionError("VC commit left status entries on %s" % branch)
        elif status[0] != status[1]:
            raise AssertionError("transaction commit lost staged changes on %s" % branch)
        if schema == before_schema:
            raise AssertionError("transaction commit lost schema changes on %s" % branch)
    assert_rows(doltlite, db_path, branch, model)


def add_branch(doltlite, db_path, branch, model, all_tables):
    arg = "-A" if all_tables else "kv"
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "SELECT dolt_add(%s);" % sql_quote(arg),
        "add_%s" % branch,
    )
    model[branch]["staged"] = dict(model[branch]["working"])


def commit_branch(doltlite, db_path, branch, model, step, stage_all=True):
    # dolt_status can be empty while the working catalog hash still differs
    # from HEAD. commit -A records that difference. Skipping it leaves pull
    # and merge refusing with "uncommitted changes".
    if not stage_all:
        staged, _total = status_counts(doltlite, db_path, branch)
        if staged == 0:
            return
    msg = "stateful %s %d" % (branch, step)
    args = "'-A','-m',%s" % sql_quote(msg) if stage_all else "'-m',%s" % sql_quote(msg)
    # A failed statement rolls back -A's restage; complete it before treating as a no-op.
    out = run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "SELECT dolt_commit(%s);" % args,
        "commit_%s" % branch,
        allowed_errors=("nothing to commit",) if stage_all else (),
    )
    if out is None:
        run_sql(
            doltlite,
            db_for_branch(db_path, branch),
            "SELECT dolt_add('-A');",
            "restage_%s" % branch,
        )
        sync_vc_result(doltlite, db_path, branch, model)
        return
    expected = model[branch]["working"] if stage_all else model[branch]["staged"]
    committed = query_committed_rows(doltlite, db_path, branch)
    if committed != expected:
        raise AssertionError(
            "commit model mismatch on %s\nexpected=%r\nactual HEAD=%r"
            % (branch, expected, committed)
        )
    if stage_all:
        model[branch]["staged"] = dict(model[branch]["working"])
    model[branch]["committed"] = dict(committed)
    model[branch]["staged"] = dict(committed)


def reset_branch(doltlite, db_path, branch, model, hard):
    flag = "--hard" if hard else "--soft"
    committed = query_committed_rows(doltlite, db_path, branch)
    if committed != model[branch]["committed"]:
        raise AssertionError(
            "pre-reset HEAD model mismatch on %s\nexpected=%r\nactual HEAD=%r"
            % (branch, model[branch]["committed"], committed)
        )
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "SELECT dolt_reset(%s);" % sql_quote(flag),
        "reset_%s" % branch,
    )
    if hard:
        working = query_rows(doltlite, db_path, branch)
        if working != committed:
            raise AssertionError(
                "hard reset did not restore HEAD on %s\nHEAD=%r\nworking=%r"
                % (branch, committed, working)
            )
        model[branch]["working"] = dict(committed)
        model[branch]["staged"] = dict(committed)
    # --soft without a ref moves nothing, including staged. Mixed reset (no flag) is not exercised.


def create_branch(doltlite, db_path, branches, model, rng, name, via_checkout):
    source = rng.choice(branches)
    commit_branch(doltlite, db_path, source, model, len(branches))
    function = "dolt_checkout('-b',%s)" % sql_quote(name) if via_checkout else "dolt_branch(%s)" % sql_quote(name)
    run_sql(
        doltlite,
        db_for_branch(db_path, source),
        "SELECT %s;" % function,
        "branch_%s_from_%s" % (name, source),
    )
    actual = query_rows(doltlite, db_path, name)
    model[name] = new_branch_state(actual)
    branches.append(name)


def copy_branch(doltlite, db_path, branches, model, rng, name):
    source = rng.choice(branches)
    commit_branch(doltlite, db_path, source, model, len(branches))
    run_sql(
        doltlite,
        db_path,
        "SELECT dolt_branch('-c',%s,%s);" % (sql_quote(source), sql_quote(name)),
        "copy_%s_from_%s" % (name, source),
    )
    model[name] = new_branch_state(query_rows(doltlite, db_path, name))
    branches.append(name)


def rename_branch(doltlite, db_path, branches, model, rng, name):
    candidates = [branch for branch in branches if branch != "main"]
    if not candidates:
        return False
    old = rng.choice(candidates)
    commit_branch(doltlite, db_path, old, model, len(branches))
    run_sql(
        doltlite,
        db_path,
        "SELECT dolt_branch('-m',%s,%s);" % (sql_quote(old), sql_quote(name)),
        "rename_%s_to_%s" % (old, name),
    )
    branches[branches.index(old)] = name
    model[name] = model.pop(old)
    return True


def delete_branch(doltlite, db_path, branches, model, rng):
    candidates = [branch for branch in branches if branch != "main"]
    if len(candidates) < 2:
        return
    branch = rng.choice(candidates)
    run_sql(
        doltlite,
        db_path,
        "SELECT dolt_branch('-D',%s);" % sql_quote(branch),
        "delete_%s" % branch,
    )
    branches.remove(branch)
    del model[branch]


def checkout_branch(doltlite, db_path, branches, model, rng, step):
    if len(branches) < 2:
        return
    source = rng.choice(branches)
    target = rng.choice([branch for branch in branches if branch != source])
    commit_branch(doltlite, db_path, source, model, step)
    out = run_sql(
        doltlite,
        db_for_branch(db_path, source),
        "SELECT dolt_checkout(%s); SELECT active_branch();" % sql_quote(target),
        "checkout_%s_from_%s" % (target, source),
    )
    if out.splitlines()[-1].strip() != target:
        raise AssertionError("checkout did not activate %s: %r" % (target, out))


def connect_branch(doltlite, db_path, branches, model, rng, step):
    target = rng.choice(branches)
    source = rng.choice(branches)
    commit_branch(doltlite, db_path, source, model, step)
    out = run_sql(
        doltlite,
        db_for_branch(db_path, source),
        "SELECT dolt_connect_branch(%s); SELECT active_branch();" % sql_quote(target),
        "connect_%s_from_%s" % (target, source),
    )
    if out.splitlines()[-1].strip() != target:
        raise AssertionError("connect did not activate %s: %r" % (target, out))


def aux_create_sql(name, rng, step=0):
    templates = (
        "CREATE TABLE {n}(id INTEGER PRIMARY KEY, payload TEXT, n INTEGER);",
        "CREATE TABLE {n}(k TEXT PRIMARY KEY, payload TEXT, n INTEGER);",
        "CREATE TABLE {n}(a INTEGER NOT NULL, b INTEGER NOT NULL, payload TEXT, PRIMARY KEY(a, b));",
        "CREATE TABLE {n}(k TEXT PRIMARY KEY, payload TEXT, n INTEGER) WITHOUT ROWID;",
        "CREATE TABLE {n}(id INTEGER NOT NULL, payload TEXT, n INTEGER, PRIMARY KEY(id DESC)) WITHOUT ROWID;",
        "CREATE TABLE {n}(id INTEGER PRIMARY KEY, n INTEGER, g INTEGER GENERATED ALWAYS AS (n + 1) STORED);",
        "CREATE TABLE {n}(id INTEGER PRIMARY KEY, n INTEGER, g INTEGER GENERATED ALWAYS AS (n * 2) VIRTUAL);",
        "CREATE TABLE {n}(id INTEGER PRIMARY KEY, n INTEGER CHECK (n >= 0), payload TEXT);",
        "CREATE TABLE {n}(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id), payload TEXT);",
    )
    sql = rng.choice(templates).format(n=name)
    if rng.randrange(3) == 0:
        sql = sql.replace("(", "(/* col %d */ " % step, 1)
    return maybe_comment_ddl(sql, rng, step)


def extra_columns(doltlite, db_path, branch, table):
    cols = query_list(
        doltlite,
        db_path,
        branch,
        "SELECT name FROM pragma_table_info(%s) ORDER BY cid;" % sql_quote(table),
        "table_info_%s" % table,
    )
    return [c for c in cols if c.startswith("xcol_")]


def extra_generated_columns(doltlite, db_path, branch, table):
    cols = query_list(
        doltlite,
        db_path,
        branch,
        "SELECT name FROM pragma_table_xinfo(%s) WHERE hidden IN (2, 3) ORDER BY cid;"
        % sql_quote(table),
        "table_xinfo_%s" % table,
    )
    return [c for c in cols if c.startswith("xgen_")]


def data_columns(doltlite, db_path, branch, table):
    cols = query_list(
        doltlite,
        db_path,
        branch,
        "SELECT name FROM pragma_table_info(%s) WHERE pk=0 ORDER BY cid;"
        % sql_quote(table),
        "data_cols_%s" % table,
    )
    return [c for c in cols if c not in ("g",) and not c.startswith("xcol_")]


def flex_data_columns(doltlite, db_path, branch):
    cols = query_list(
        doltlite,
        db_path,
        branch,
        "SELECT name FROM pragma_table_info('t_flex') WHERE pk=0 ORDER BY cid;",
        "flex_cols",
    )
    return [c for c in cols if c != "id"]


def flex_indexed_columns(doltlite, db_path, branch):
    cols = query_list(
        doltlite,
        db_path,
        branch,
        (
            "SELECT DISTINCT ii.name FROM pragma_index_list('t_flex') il "
            "JOIN pragma_index_info(il.name) ii "
            "WHERE ii.name IS NOT NULL AND ii.name != 'id' ORDER BY ii.name;"
        ),
        "flex_indexed",
    )
    return cols


def mutate_schema(doltlite, db_path, branch, rng, step):
    schema = query_schema(doltlite, db_path, branch)
    tables = [line.split("|", 2)[1] for line in schema if line.startswith("table|aux_")]
    indexes = [line.split("|", 2)[1] for line in schema if line.startswith("index|aux_idx_")]
    shape_targets = list(SHAPE_TABLES) + tables
    actions = ["create_table", "add_column_generated"]
    if tables:
        actions.extend((
            "add_column", "add_column_default", "add_column_notnull",
            "rename_table", "drop_table",
            "create_index", "create_partial_index", "add_unique",
        ))
    probe_target = rng.choice(shape_targets) if shape_targets else "kv"
    if extra_columns(doltlite, db_path, branch, probe_target):
        actions.extend(("drop_column", "rename_column"))
    else:
        actions.extend(("add_column_default", "add_column_notnull"))
    if extra_generated_columns(doltlite, db_path, branch, probe_target):
        actions.append("drop_generated_column")
    # Data and indexed columns, not only the fuzzer's xcol_* extras.
    actions.extend((
        "drop_data_column", "rename_data_column", "rename_swap",
        "expr_unique", "partial_unique",
    ))
    if indexes:
        actions.append("drop_index")
    action = rng.choice(actions)
    name = "aux_%d" % step
    sql = ""
    if action == "create_table":
        sql = aux_create_sql(name, rng, step)
    elif action == "add_column":
        sql = "ALTER TABLE %s ADD COLUMN xcol_%d TEXT;" % (rng.choice(shape_targets), step)
    elif action == "add_column_default":
        sql = (
            "ALTER TABLE %s ADD COLUMN xcol_%d TEXT DEFAULT %s;"
            % (rng.choice(shape_targets), step, sql_quote("d%d" % step))
        )
    elif action == "add_column_notnull":
        sql = (
            "ALTER TABLE %s ADD COLUMN xcol_%d INTEGER NOT NULL DEFAULT 0;"
            % (rng.choice(shape_targets), step)
        )
    elif action == "add_column_generated":
        target = rng.choice(shape_targets)
        cols = data_columns(doltlite, db_path, branch, target)
        if cols:
            sql = (
                "ALTER TABLE %s ADD COLUMN xgen_%d INTEGER "
                "GENERATED ALWAYS AS (length(coalesce(%s, '')) + 1) VIRTUAL;"
                % (target, step, cols[0])
            )
    elif action == "drop_generated_column":
        target = rng.choice(shape_targets)
        gens = extra_generated_columns(doltlite, db_path, branch, target)
        if gens:
            sql = "ALTER TABLE %s DROP COLUMN %s;" % (target, rng.choice(gens))
    elif action == "drop_column":
        target = rng.choice(shape_targets)
        extras = extra_columns(doltlite, db_path, branch, target)
        if extras:
            sql = "ALTER TABLE %s DROP COLUMN %s;" % (target, rng.choice(extras))
    elif action == "rename_column":
        target = rng.choice(shape_targets)
        extras = extra_columns(doltlite, db_path, branch, target)
        if extras:
            sql = "ALTER TABLE %s RENAME COLUMN %s TO xcol_%d;" % (
                target, rng.choice(extras), step,
            )
    elif action == "drop_data_column":
        cols = flex_indexed_columns(doltlite, db_path, branch) or flex_data_columns(
            doltlite, db_path, branch
        )
        if len(cols) > 1:
            sql = "ALTER TABLE t_flex DROP COLUMN %s;" % rng.choice(cols)
    elif action == "rename_data_column":
        cols = flex_data_columns(doltlite, db_path, branch)
        if cols:
            src = rng.choice(cols)
            sql = "ALTER TABLE t_flex RENAME COLUMN %s TO flex_%d;" % (src, step)
    elif action == "rename_swap":
        cols = flex_data_columns(doltlite, db_path, branch)
        if len(cols) >= 2:
            a, b = cols[0], cols[1]
            tmp = "flex_swap_%d" % step
            # Chained rename that reuses an existing column name.
            sql = (
                "ALTER TABLE t_flex RENAME COLUMN %s TO %s;\n"
                "ALTER TABLE t_flex RENAME COLUMN %s TO %s;\n"
                "ALTER TABLE t_flex RENAME COLUMN %s TO %s;"
                % (a, tmp, b, a, tmp, b)
            )
    elif action == "expr_unique":
        cols = flex_data_columns(doltlite, db_path, branch)
        if cols:
            col = rng.choice(cols)
            sql = maybe_comment_ddl(
                "CREATE UNIQUE INDEX flex_xu_%d ON t_flex("
                "length(coalesce(%s, '')));" % (step, col),
                rng, step,
            )
    elif action == "partial_unique":
        cols = flex_data_columns(doltlite, db_path, branch)
        if cols:
            col = rng.choice(cols)
            sql = maybe_comment_ddl(
                "CREATE UNIQUE INDEX flex_pu_%d ON t_flex(%s) "
                "WHERE %s IS NOT NULL;" % (step, col, col),
                rng, step,
            )
    elif action == "rename_table":
        sql = "ALTER TABLE %s RENAME TO %s;" % (rng.choice(tables), name)
    elif action == "drop_table":
        sql = "DROP TABLE %s;" % rng.choice(tables)
    elif action == "create_index":
        target = rng.choice(tables)
        cols = data_columns(doltlite, db_path, branch, target) or extra_columns(
            doltlite, db_path, branch, target
        )
        if cols:
            sql = maybe_comment_ddl(
                "CREATE INDEX aux_idx_%d ON %s(%s);" % (step, target, cols[0]),
                rng, step,
            )
    elif action == "create_partial_index":
        target = rng.choice(tables)
        cols = data_columns(doltlite, db_path, branch, target)
        if cols:
            sql = maybe_comment_ddl(
                "CREATE INDEX aux_idx_%d ON %s(%s) WHERE %s IS NOT NULL;"
                % (step, target, cols[0], cols[0]),
                rng, step,
            )
    elif action == "add_unique":
        target = rng.choice(tables)
        cols = extra_columns(doltlite, db_path, branch, target)
        if cols:
            sql = maybe_comment_ddl(
                "CREATE UNIQUE INDEX aux_idx_%d ON %s(%s);" % (step, target, cols[0]),
                rng, step,
            )
    else:
        sql = "DROP INDEX %s;" % rng.choice(indexes)
    if not sql:
        return
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        sql,
        "ddl_%s_%s" % (action, branch),
        allowed_errors=(
            "duplicate column",
            "no such column",
            "cannot drop",
            "UNIQUE constraint failed",
            "error in view",
            "already exists",
        ),
    )
    changed = query_schema(doltlite, db_path, branch)
    if sql and changed == schema and action not in (
        "drop_column", "drop_generated_column", "rename_column", "add_unique",
    ):
        # drop/rename/unique can no-op when there is no extra column.
        if action == "create_table" or action.startswith("add_column"):
            raise AssertionError("DDL %s did not persist on %s" % (action, branch))
    if changed != query_schema(doltlite, db_path, branch):
        raise AssertionError("DDL %s did not persist on %s" % (action, branch))


def mutate_shapes(doltlite, db_path, branch, rng, step):
    """Write a disjoint key range into every PK shape in the same repo."""
    table = rng.choice(SHAPE_TABLES)
    key = branch_base(branch) + rng.randrange(1, 80)
    action = rng.choice(("insert", "update", "delete"))
    val = "%s_%05d" % (branch, step)
    n = rng.randrange(1000)
    k = "k%d" % key
    wor_a = "a%d" % (branch_base(branch) + rng.randrange(1, 6))
    wor_b = rng.randrange(1, 16)
    if action == "delete":
        if table in ("t_text", "t_wor"):
            sql = "DELETE FROM %s WHERE k=%s;" % (table, sql_quote(k))
        elif table == "t_comp":
            sql = "DELETE FROM t_comp WHERE a=%d AND b=%d;" % (key, branch_base(branch))
        elif table == "t_wor_comp":
            sql = "DELETE FROM t_wor_comp WHERE a=%s AND b=%d;" % (sql_quote(wor_a), wor_b)
        else:
            sql = "DELETE FROM %s WHERE id=%d;" % (table, key)
    elif table == "t_int":
        sql = (
            "INSERT INTO t_int(id, v, n) VALUES(%d, %s, %d) "
            "ON CONFLICT(id) DO UPDATE SET v=excluded.v, n=excluded.n;"
            % (key, sql_quote(val), n)
        )
    elif table == "t_text":
        sql = (
            "INSERT INTO t_text(k, v, n) VALUES(%s, %s, %d) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v, n=excluded.n;"
            % (sql_quote(k), sql_quote(val), n)
        )
    elif table == "t_comp":
        sql = (
            "INSERT INTO t_comp(a, b, v, n) VALUES(%d, %d, %s, %d) "
            "ON CONFLICT(a, b) DO UPDATE SET v=excluded.v, n=excluded.n;"
            % (key, branch_base(branch), sql_quote(val), n)
        )
    elif table == "t_wor":
        sql = (
            "INSERT INTO t_wor(k, v, n) VALUES(%s, %s, %d) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v, n=excluded.n;"
            % (sql_quote(k), sql_quote(val), n)
        )
    elif table == "t_wor_comp":
        sql = (
            "INSERT INTO t_wor_comp(a, b, v) VALUES(%s, %d, %s) "
            "ON CONFLICT(a, b) DO UPDATE SET v=excluded.v;"
            % (sql_quote(wor_a), wor_b, sql_quote(val))
        )
    elif table == "t_desc":
        sql = (
            "INSERT INTO t_desc(id, v, n) VALUES(%d, %s, %d) "
            "ON CONFLICT(id) DO UPDATE SET v=excluded.v, n=excluded.n;"
            % (key, sql_quote(val), n)
        )
    else:
        sql = (
            "INSERT INTO t_gen(id, n) VALUES(%d, %d) "
            "ON CONFLICT(id) DO UPDATE SET n=excluded.n;"
            % (key, n)
        )
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        sql,
        "mutate_shape_%s_%s" % (table, branch),
        allowed_errors=("UNIQUE constraint failed", "CHECK constraint failed"),
    )


def mutate_flex(doltlite, db_path, branch, rng, step):
    """NULL a trailing indexed column, and write REAL / NUMERIC / untyped cells."""
    cols = flex_data_columns(doltlite, db_path, branch)
    if not cols:
        return
    key = branch_base(branch) + 5000 + rng.randrange(30)
    trailing = cols[-1]
    action = rng.choice(("null_one", "null_all", "real", "untyped"))
    statements = [
        "INSERT INTO t_flex(id) VALUES(%d) ON CONFLICT(id) DO NOTHING;" % key,
    ]
    if action == "null_one":
        statements.append(
            "UPDATE t_flex SET %s=NULL WHERE id=%d;" % (trailing, key)
        )
    elif action == "null_all":
        assignments = ", ".join("%s=NULL" % c for c in cols)
        statements.append(
            "UPDATE t_flex SET %s WHERE id=%d;" % (assignments, key)
        )
    elif action == "real" and "r" in cols:
        statements.append("UPDATE t_flex SET r=1.5 WHERE id=%d;" % key)
    elif "u" in cols:
        # Untyped 1 and 1.0. Both writes are the point, not a conflict check.
        statements.append("UPDATE t_flex SET u=1 WHERE id=%d;" % key)
        statements.append("UPDATE t_flex SET u=1.0 WHERE id=%d;" % key)
    else:
        statements.append(
            "UPDATE t_flex SET %s=NULL WHERE id=%d;" % (trailing, key)
        )
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "\n".join(statements),
        "mutate_flex_%s" % branch,
        allowed_errors=("UNIQUE constraint failed", "no such column", "CHECK constraint failed"),
    )


def assert_generated_columns(doltlite, db_path, branch):
    """STORED and VIRTUAL generated columns must match their expressions."""
    for table, sql in GENERATED_CHECKS:
        bad = query_scalar(doltlite, db_path, branch, sql, "generated_%s" % table)
        if bad != "0":
            raise AssertionError(
                "generated column drifted on %s %s: %s rows disagree"
                % (branch, table, bad)
            )


def wrap_vc_rollback(doltlite, db_path, branch, model):
    """BEGIN; dolt_add; ROLLBACK must leave rows and status untouched."""
    before_rows = query_rows(doltlite, db_path, branch)
    before_status = status_counts(doltlite, db_path, branch)
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "BEGIN; SELECT dolt_add('-A'); ROLLBACK;",
        "wrap_vc_rollback_%s" % branch,
    )
    after_rows = query_rows(doltlite, db_path, branch)
    after_status = status_counts(doltlite, db_path, branch)
    if after_rows != before_rows:
        raise AssertionError("ROLLBACK of dolt_add changed rows on %s" % branch)
    if after_status != before_status:
        raise AssertionError("ROLLBACK of dolt_add changed status on %s" % branch)
    assert_rows(doltlite, db_path, branch, model)



def rebase_prediction(doltlite, db_path, branch, upstream, upstream_rows):
    """kv after replaying the branch's own non-merge commits, oldest first,
    onto upstream, and whether any replay step conflicts. Each step is a
    three-way merge from the commit's parent, so a later commit (a revert)
    can remove rows the upstream already had."""
    upstream_log = set(query_list(
        doltlite, db_path, upstream, "SELECT commit_hash FROM dolt_log;",
        "rebase_upstream_log"))
    own = [h for h in query_list(
        doltlite, db_path, branch, "SELECT commit_hash FROM dolt_log;",
        "rebase_branch_log") if h not in upstream_log]
    rows = dict(upstream_rows)
    for commit in reversed(own):
        parents = query_scalar(
            doltlite, db_path, branch,
            "SELECT count(*) FROM dolt_commit_ancestors "
        "WHERE commit_hash=%s AND parent_hash IS NOT NULL;"
            % sql_quote(commit),
            "rebase_parents",
        )
        if parents != "1":
            continue
        parent = query_scalar(
            doltlite, db_path, branch, "SELECT dolt_hashof(%s);"
            % sql_quote(commit + "~1"), "rebase_parent")
        rows, conflict = three_way(
            commit_rows(doltlite, db_path, parent), rows,
            commit_rows(doltlite, db_path, commit))
        if conflict:
            return rows, True
    return rows, False


def merge_branch(doltlite, db_path, branches, model, rng):
    if len(branches) < 2:
        return
    target = rng.choice(branches)
    source_choices = [b for b in branches if b != target]
    source = rng.choice(source_choices)
    commit_branch(doltlite, db_path, target, model, 0)
    commit_branch(doltlite, db_path, source, model, 0)
    ours = set(schema_objects(doltlite, db_path, target))
    theirs = set(schema_objects(doltlite, db_path, source))
    pre = state_of(**model[target])
    head = model[target]["committed"]
    merged, conflict, fast_forward, base = merge_prediction_state(
        doltlite, db_path, target, head, source, model[source]["committed"])
    source_tip = branch_hash(doltlite, db_path, source)
    quoted = sql_quote(source)
    kind = rng.randrange(6)
    if kind == 0:
        merge_sql = "SELECT dolt_merge(%s);" % quoted
    elif kind == 1:
        merge_sql = "SELECT dolt_merge('--squash', %s);" % quoted
    elif kind == 2:
        merge_sql = "SELECT dolt_merge('--no-ff', %s);" % quoted
    elif kind == 3:
        merge_sql = (
            "SELECT dolt_merge('--no-commit', %s);\n"
            "SELECT dolt_merge('--abort');" % quoted
        )
    elif kind == 4:
        merge_sql = (
            "SELECT dolt_merge('--no-commit', %s);\n"
            "SELECT dolt_commit('-A','-m','nocommit');" % quoted
        )
    else:
        merge_sql = "SELECT dolt_merge('--abort');"
    rc, output = run_script(
        doltlite, db_for_branch(db_path, target), merge_sql,
        "merge_%s_into_%s" % (source, target),
    )
    outcomes = []
    if kind == 5:
        if rc == 0 or not refused(output, ("no merge in progress",
                                           "not currently merging")):
            raise AssertionError(
                "--abort with no merge in progress on %s did not refuse:\n%s"
                % (target, output))
        outcomes.append(("unchanged", pre))
    else:
        if refused(output, MERGE_ROLLED_BACK):
            outcomes.append(("refused", pre))
        if not conflict:
            if kind == 1 and fast_forward:
                # Dolt stages a fast-forward squash; any other squash commits.
                outcomes.append(("squashed", state_of(merged, merged, head)))
            elif kind == 3:
                outcomes.append(("aborted", clean_state(merged) if fast_forward else pre))
            else:
                outcomes.append(("merged", clean_state(merged)))
    outcome = expect_one_of(doltlite, db_path, target, model, outcomes,
                            "merge %s (kind %d)" % (source, kind), output)
    if outcome in ("refused", "unchanged"):
        return
    if outcome == "merged" and fast_forward and kind in (0, 4):
        tip = branch_hash(doltlite, db_path, target)
        if tip != source_tip:
            raise AssertionError(
                "fast-forward merge left %s at %s, not %s's tip %s\n%s"
                % (target, tip, source, source_tip, output))
    after = set(schema_objects(doltlite, db_path, target))
    if kind == 3 and not fast_forward:
        # --abort puts the target back. The other side's views stay there.
        if after != ours:
            raise AssertionError(
                "aborted merge changed views or triggers on %s\nbefore=%r\nafter=%r"
                % (target, sorted(ours), sorted(after))
            )
        return
    if base is None or kind == 3:
        return
    # Three-way rules on entryless objects. Names are branch-scoped, so no
    # two sides ever define one name differently: an object on both sides
    # survives, one added on a single side survives, and one that a single
    # side deleted since the base is the only thing that may go.
    must_keep = (ours & theirs) | ((ours ^ theirs) - base)
    missing = must_keep - after
    resurrected = (base - ours - theirs) & after
    if missing or resurrected:
        raise AssertionError(
            "merge %s into %s: dropped=%r resurrected=%r"
            % (source, target, sorted(missing), sorted(resurrected))
        )


def cherry_pick_branch(doltlite, db_path, branches, model, rng, step):
    if len(branches) < 2:
        return
    target = rng.choice(branches)
    source = rng.choice([branch for branch in branches if branch != target])
    commit_branch(doltlite, db_path, target, model, step)
    commit_branch(doltlite, db_path, source, model, step)
    if rng.randrange(4) == 0:
        rc, output = run_script(
            doltlite, db_for_branch(db_path, target),
            "SELECT dolt_cherry_pick('--abort');", "cherry_pick_abort_%s" % target)
        if rc == 0 or "no cherry-pick in progress" not in output:
            raise AssertionError(
                "cherry-pick --abort with nothing in progress did not refuse:\n%s"
                % output)
        assert_rows(doltlite, db_path, target, model)
    pre = state_of(**model[target])
    head = model[target]["committed"]
    parents = query_scalar(
        doltlite, db_path, source,
        "SELECT count(*) FROM dolt_commit_ancestors "
        "WHERE commit_hash = dolt_hashof('HEAD') AND parent_hash IS NOT NULL;",
        "cherry_pick_parents",
    )
    outcomes = []
    if parents == "1":
        parent_rows = commit_rows(
            doltlite, db_path, branch_hash(doltlite, db_path, source, "HEAD~1"))
        merged, conflict = three_way(parent_rows, head, model[source]["committed"])
        if not conflict:
            outcomes.append(("picked", clean_state(merged)))
    rc, output = run_script(
        doltlite, db_for_branch(db_path, target),
        "SELECT dolt_cherry_pick(%s);" % sql_quote(source),
        "cherry_pick_%s_onto_%s" % (source, target),
    )
    if rc != 0 and refused(output, (
            "nothing to commit",
            "cherry-picking a merge commit",
            "cherry-pick of",
            "already exists",
        ) + MERGE_ROLLED_BACK):
        outcomes.append(("refused", pre))
    expect_one_of(doltlite, db_path, target, model, outcomes,
                  "cherry-pick %s" % source, output)


def revert_branch(doltlite, db_path, branch, model, step):
    commit_branch(doltlite, db_path, branch, model, step)
    count = int(
        query_scalar(
            doltlite,
            db_path,
            branch,
            "SELECT count(*) FROM dolt_log;",
            "revert_log_count",
        )
    )
    if count < 3:
        return
    pre = state_of(**model[branch])
    parents = query_scalar(
        doltlite, db_path, branch,
        "SELECT count(*) FROM dolt_commit_ancestors "
        "WHERE commit_hash = dolt_hashof('HEAD') AND parent_hash IS NOT NULL;",
        "revert_parents",
    )
    outcomes = []
    if parents != "0":
        # A merge commit reverts against its first parent, as in Dolt.
        parent_rows = commit_rows(
            doltlite, db_path, branch_hash(doltlite, db_path, branch, "HEAD~1"))
        outcomes.append(("reverted", clean_state(parent_rows)))
    rc, output = run_script(
        doltlite, db_for_branch(db_path, branch), "SELECT dolt_revert('HEAD');",
        "revert_%s" % branch,
    )
    if rc != 0 and refused(output, ("conflict", "nothing to commit", "merge commit") + MERGE_ROLLED_BACK):
        outcomes.append(("refused", pre))
    expect_one_of(doltlite, db_path, branch, model, outcomes, "revert HEAD", output)


def rebase_branch(doltlite, db_path, branches, model, rng, step):
    if len(branches) < 2:
        return
    branch = rng.choice(branches)
    upstream = rng.choice([name for name in branches if name != branch])
    commit_branch(doltlite, db_path, branch, model, step)
    commit_branch(doltlite, db_path, upstream, model, step)
    pre = state_of(**model[branch])
    db = db_for_branch(db_path, branch)
    if rng.randrange(3) != 0 and rng.randrange(2) == 0:
        rc, output = run_script(doltlite, db, "SELECT dolt_rebase('--abort');",
                                "rebase_abort_%s" % branch)
        if rc == 0 or "no rebase in progress" not in output:
            raise AssertionError(
                "rebase --abort with nothing in progress did not refuse:\n%s" % output)
        expect_one_of(doltlite, db_path, branch, model, [("unchanged", pre)],
                      "rebase --abort", output)
        return
    # A replay step that conflicts restores the branch whole.
    merged, conflict = rebase_prediction(
        doltlite, db_path, branch, upstream, model[upstream]["committed"])
    interactive = rng.randrange(3) == 0
    if interactive:
        rc, output = run_script(
            doltlite, db,
            "SELECT dolt_rebase('-i', %s);\n"
            "UPDATE dolt_rebase SET action='pick', commit_message='fuzz plan';\n"
            "SELECT dolt_rebase('--continue');" % sql_quote(upstream),
            "rebase_i_%s_onto_%s" % (branch, upstream),
        )
        if "Successfully rebased" not in output:
            run_script(doltlite, db, "SELECT dolt_rebase('--abort');",
                       "rebase_i_abort_%s" % branch)
    else:
        rc, output = run_script(
            doltlite, db, "SELECT dolt_rebase(%s);" % sql_quote(upstream),
            "rebase_%s_onto_%s" % (branch, upstream),
        )
    outcomes = []
    if "Successfully rebased" in output and not conflict:
        outcomes.append(("rebased", clean_state(merged)))
    if refused(output, (
            "rebase aborted",
            "didn't identify any commits",
            "no such table",
        ) + MERGE_ROLLED_BACK):
        outcomes.append(("refused", pre))
    expect_one_of(doltlite, db_path, branch, model, outcomes,
                  "rebase onto %s" % upstream, output)


def commit_flagged(doltlite, db_path, branch, model, step):
    """--allow-empty, --skip-empty, --force and --amend, including both empty flags."""
    msg = sql_quote("stateful flags %s %d" % (branch, step))
    variants = (
        "SELECT dolt_commit('--allow-empty','-m',%s);" % msg,
        "SELECT dolt_commit('--skip-empty','-m',%s);" % msg,
        "SELECT dolt_commit('--allow-empty','--skip-empty','-m',%s);" % msg,
        "SELECT dolt_commit('--force','-m',%s);" % msg,
        "SELECT dolt_commit('--amend','-m',%s);" % msg,
    )
    out = run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        variants[step % len(variants)],
        "commit_flagged_%s" % branch,
        allowed_errors=(
            "nothing to commit",
            "cannot use both --allow-empty and --skip-empty",
            "you are in the middle of a rebase",
            "constraint violation",
            "conflicts",
        ) + MERGE_ROLLED_BACK,
    )
    # These flags do not stage the worktree. A refusal or a --skip-empty
    # no-op ("0") leaves the index alone. A hash means that index was
    # published, so HEAD catches up to it and unstaged rows stay unstaged.
    # Copying working into staged makes the next commit -m look like it
    # dropped those rows.
    if out is None or out.strip() == "0":
        return
    model[branch]["committed"] = dict(model[branch]["staged"])


def reset_to_ref(doltlite, db_path, branch, model, rng):
    """Reset --hard/--soft to HEAD, HEAD~1, or the init commit, including both flags."""
    init_hash = query_scalar(
        doltlite,
        db_path,
        branch,
        "SELECT coalesce(commit_hash, '') FROM dolt_log "
        "WHERE message='init' LIMIT 1;",
        "init_hash_%s" % branch,
    )
    # The commit before 'init' is the empty repository, which has no kv.
    nlog = query_scalar(
        doltlite, db_path, branch, "SELECT count(*) FROM dolt_log;",
        "log_count_%s" % branch,
    )
    choices = ["HEAD"]
    if init_hash:
        choices.append(init_hash)
    if nlog.isdigit() and int(nlog) > 2:
        choices.append("HEAD~1")
    target = rng.choice(choices)
    quoted = sql_quote(target)
    kind = rng.randrange(3)
    if kind == 0:
        reset_sql = "SELECT dolt_reset('--hard', %s);" % quoted
    elif kind == 1:
        reset_sql = "SELECT dolt_reset('--soft', %s);" % quoted
    else:
        reset_sql = "SELECT dolt_reset('--soft','--hard', %s);" % quoted
    pre = state_of(**model[branch])
    if target == "HEAD":
        ref_rows = dict(pre["committed"])
    else:
        ref_rows = commit_rows(
            doltlite, db_path, branch_hash(doltlite, db_path, branch, target))
    rc, output = run_script(
        doltlite, db_for_branch(db_path, branch), reset_sql,
        "reset_ref_%s" % branch,
    )
    if kind == 2:
        if rc == 0 or "mutually exclusive" not in output:
            raise AssertionError(
                "reset with both --soft and --hard did not refuse:\n%s" % output)
        outcomes = [("refused", pre)]
    elif kind == 0:
        outcomes = [("hard", clean_state(ref_rows))]
    else:
        # --soft moves HEAD only: the index and the working rows stay.
        outcomes = [("soft", state_of(pre["working"], pre["staged"], ref_rows))]
    expect_one_of(doltlite, db_path, branch, model, outcomes,
                  "reset to %s (kind %d)" % (target, kind), output)

def readonly_reset(doltlite, db_path, branch, model):
    """A refused reset on a query_only connection must not stick for the next writer."""
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        (
            "PRAGMA query_only=ON;\n"
            "SELECT dolt_reset('--hard','HEAD');\n"
            "SELECT dolt_commit('--allow-empty','-m','readonly');\n"
            "PRAGMA query_only=OFF;\n"
            "SELECT dolt_commit('--allow-empty','-m','after readonly');"
        ),
        "readonly_reset_%s" % branch,
        allowed_errors=(
            "readonly",
            "query_only",
            "attempt to write a readonly database",
            "nothing to commit",
        ),
    )
    model[branch]["committed"] = query_committed_rows(doltlite, db_path, branch)


def workspace_write(doltlite, db_path, branch, rng):
    """Stage a row through dolt_workspace, including a trailing indexed NULL."""
    key = branch_base(branch) + 7000 + rng.randrange(20)
    cols = flex_data_columns(doltlite, db_path, branch)
    if cols:
        col = cols[-1]
        edit = (
            "INSERT INTO t_flex(id, %s) VALUES(%d, NULL) "
            "ON CONFLICT(id) DO UPDATE SET %s=NULL;"
            % (col, key, col)
        )
    else:
        edit = (
            "INSERT INTO t_flex(id) VALUES(%d) ON CONFLICT(id) DO NOTHING;" % key
        )
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        edit + "\nUPDATE dolt_workspace_t_flex SET staged=1 WHERE to_id=%d;" % key,
        "workspace_%s" % branch,
        allowed_errors=(
            "no such table",
            "no such column",
            "schema change",
            "not modifiable",
            "UNIQUE constraint failed",
        ),
    )


def clean_untracked(doltlite, db_path, branch, step):
    """dolt_clean of an untracked view. A view that survives must still query."""
    name = "clean_v_%d" % step
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        (
            "CREATE VIEW %s AS SELECT id FROM kv;\n"
            "SELECT dolt_clean();\n"
            "SELECT dolt_clean('--dry-run');"
            % name
        ),
        "clean_%s" % branch,
        allowed_errors=("already exists", "no such"),
    )


def merge_and_resolve(doltlite, db_path, branches, model, rng):
    """Resolve a conflict inside BEGIN, then roll the transaction back."""
    if len(branches) < 2:
        return
    target = rng.choice(branches)
    source = rng.choice([b for b in branches if b != target])
    commit_branch(doltlite, db_path, target, model, 0)
    commit_branch(doltlite, db_path, source, model, 0)
    before = query_rows(doltlite, db_path, target)
    before_status = status_counts(doltlite, db_path, target)
    before_head = query_scalar(doltlite, db_path, target,
                               "SELECT dolt_hashof('HEAD');", "head_%s" % target)
    if rng.randrange(2) == 0:
        resolve = (
            "SELECT dolt_conflicts_resolve('--ours', 't_flex');\n"
            "SELECT dolt_conflicts_resolve('--ours', 'kv');\n"
        )
    else:
        resolve = (
            "SELECT dolt_conflicts_resolve('--theirs', 't_flex');\n"
            "SELECT dolt_conflicts_resolve('--theirs', 'kv');\n"
        )
    out = run_sql(
        doltlite,
        db_for_branch(db_path, target),
        (
            "BEGIN;\n"
            "SELECT dolt_merge(%s);\n"
            "%s"
            "ROLLBACK;"
            % (sql_quote(source), resolve)
        ),
        "resolve_%s" % target,
        timeout=30,
        allowed_errors=MERGE_ROLLED_BACK + (
            "nothing to commit",
            "no conflicts",
            "not currently merging",
            "no such table",
            "uncommitted changes",
        ),
    )
    after = query_rows(doltlite, db_path, target)
    after_status = status_counts(doltlite, db_path, target)
    after_head = query_scalar(doltlite, db_path, target,
                              "SELECT dolt_hashof('HEAD');", "head_%s" % target)
    if out is None or after_head != before_head:
        # A merge that completed committed the open transaction, as in Dolt;
        # ROLLBACK only undoes what followed it.
        sync_vc_result(doltlite, db_path, target, model)
    elif after != before or after_status != before_status:
        raise AssertionError(
            "conflict resolve inside BEGIN left %s changed" % target
        )
    else:
        assert_rows(doltlite, db_path, target, model)


def create_tag(doltlite, db_path, branch, tags, name):
    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "SELECT dolt_tag(%s);" % sql_quote(name),
        "tag_%s" % name,
    )
    tags.append(name)


def delete_tag(doltlite, db_path, tags, rng):
    if not tags:
        return
    name = rng.choice(tags)
    run_sql(
        doltlite,
        db_path,
        "SELECT dolt_tag('-d',%s);" % sql_quote(name),
        "delete_tag_%s" % name,
    )
    tags.remove(name)


def detached_revision(doltlite, db_path, branches, tags, model, rng, step):
    branch = rng.choice(branches)
    commit_branch(doltlite, db_path, branch, model, step)
    head = query_scalar(
        doltlite,
        db_path,
        "main",
        "SELECT dolt_hashof(%s);" % sql_quote(branch),
        "detached_head_hash",
    )
    revisions = [head, branch + "~0"]
    if tags:
        revisions.append(rng.choice(tags))
    revision = rng.choice(revisions)
    expected_hash = query_scalar(
        doltlite,
        db_path,
        "main",
        "SELECT dolt_hashof(%s);" % sql_quote(revision),
        "detached_revision_hash",
    )
    expected_rows = query_revision_rows(doltlite, db_path, revision)
    separator = rng.choice(("/", "@"))
    detached_path = db_path + separator + revision
    out = run_sql(
        doltlite,
        detached_path,
        (
            ".mode list\n"
            ".separator |\n"
            "SELECT 'STATE', IFNULL(active_branch(),'NULL'), dolt_hashof('HEAD');\n"
            "SELECT 'ROW', id, v, n FROM kv ORDER BY id;\n"
        ),
        "detached_read_%s" % revision,
    )
    lines = out.splitlines()
    if not lines or lines[0] != "STATE|NULL|" + expected_hash:
        raise AssertionError("bad detached state for %s: %r" % (revision, out))
    actual_rows = {}
    for line in lines[1:]:
        parts = line.split("|")
        if len(parts) != 4 or parts[0] != "ROW":
            raise AssertionError("bad detached row for %s: %r" % (revision, line))
        actual_rows[int(parts[1])] = (parts[2], int(parts[3]))
    if actual_rows != expected_rows:
        raise AssertionError(
            "detached row mismatch for %s\nexpected=%r\nactual=%r"
            % (revision, expected_rows, actual_rows)
        )

    write = run_sql(
        doltlite,
        detached_path,
        "UPDATE kv SET n=n WHERE 0;",
        "detached_write_%s" % revision,
        allowed_errors=("read-only", "readonly"),
    )
    if write is not None:
        raise AssertionError("detached write unexpectedly succeeded for %s" % revision)

    target = rng.choice(branches)
    out = run_sql(
        doltlite,
        detached_path,
        (
            "SELECT 'BEFORE|' || IFNULL(active_branch(),'NULL');\n"
            "SELECT dolt_checkout(%s);\n"
            "SELECT 'AFTER|' || active_branch();\n"
            "UPDATE kv SET n=n WHERE 0;\n"
        )
        % sql_quote(target),
        "detached_reattach_%s_to_%s" % (revision, target),
    )
    if "BEFORE|NULL" not in out.splitlines() or "AFTER|" + target not in out.splitlines():
        raise AssertionError("detached reattach failed for %s: %r" % (revision, out))
    assert_rows(doltlite, db_path, target, model)


def remote_operation(doltlite, db_path, branches, model, pushed, rng, step, op):
    if op == "pull":
        candidates = [branch for branch in branches if branch in pushed]
        if not candidates:
            return
        branch = rng.choice(candidates)
    else:
        branch = rng.choice(branches)
    commit_branch(doltlite, db_path, branch, model, step)
    if op == "push":
        out = run_sql(
            doltlite,
            db_for_branch(db_path, branch),
            "SELECT dolt_push('origin',%s);" % sql_quote(branch),
            "push_%s" % branch,
            timeout=30,
            allowed_errors=("non-fast-forward", "not a fast-forward"),
        )
        if out is not None:
            pushed[branch] = (
                branch_hash(doltlite, db_path, branch),
                dict(model[branch]["committed"]),
            )
        else:
            pushed.setdefault(branch, None)
    elif pushed:
        remote_branch = branch if op == "pull" else rng.choice(sorted(pushed))
        sql = "SELECT dolt_%s('origin',%s);" % (op, sql_quote(remote_branch))
        label = "%s_%s" % (op, remote_branch)
        if op != "pull" or pushed.get(branch) is None:
            run_sql(
                doltlite,
                db_for_branch(db_path, branch),
                sql,
                label,
                timeout=30,
                allowed_errors=(
                    "conflict",
                    "diverged",
                    "non-fast-forward",
                )
                + MERGE_ROLLED_BACK,
            )
            if op == "pull":
                # No push of ours to this branch succeeded (the setup's
                # push of main is not modelled); take the result as given.
                sync_vc_result(doltlite, db_path, branch, model)
            return
        # Nothing but this repository pushes, so the remote branch is what
        # we last pushed there, and pull merges it.
        remote_hash, remote_rows = pushed[branch]
        # Fetch first: a reset and GC may have dropped the pushed commit
        # locally. Fetching never touches the working set.
        run_sql(
            doltlite,
            db_for_branch(db_path, branch),
            "SELECT dolt_fetch('origin',%s);" % sql_quote(branch),
            "pull_fetch_%s" % branch,
            timeout=30,
        )
        tracking = "origin/" + branch
        fetched = branch_hash(doltlite, db_path, branch, tracking)
        if fetched != remote_hash:
            raise AssertionError(
                "fetched %s is %s, but the last push there was %s"
                % (tracking, fetched, remote_hash))
        # The branch only pulls back what it pushed, so half the time step it
        # behind the pushed commit to give the pull a fast-forward to make.
        if rng.randrange(2) == 0 and query_scalar(
                doltlite, db_path, branch,
                "SELECT count(*) FROM dolt_commit_ancestors "
                "WHERE commit_hash=%s AND parent_hash IS NOT NULL;"
                % sql_quote(remote_hash),
                "pull_rewind_parents") != "0":
            behind = branch_hash(doltlite, db_path, branch, tracking + "~1")
        else:
            behind = None
        # The seed commit predates kv, so never rewind onto it.
        if behind and query_scalar(
                doltlite, db_path, branch,
                "SELECT count(*) FROM dolt_commit_ancestors "
                "WHERE commit_hash=%s AND parent_hash IS NOT NULL;"
                % sql_quote(behind),
                "pull_rewind_root") != "0":
            rc, output = run_script(
                doltlite, db_for_branch(db_path, branch),
                "SELECT dolt_reset('--hard',%s);" % sql_quote(behind),
                "pull_rewind_%s" % branch)
            expect_one_of(doltlite, db_path, branch, model,
                          [("rewound", clean_state(commit_rows(doltlite, db_path, behind)))],
                          "rewind before pull", output)
        pre = state_of(**model[branch])
        merged, conflict, fast_forward = merge_prediction(
            doltlite, db_path, branch, pre["committed"], tracking, remote_rows)
        rc, output = run_script(doltlite, db_for_branch(db_path, branch), sql, label)
        outcomes = []
        if rc != 0 and refused(output, ("diverged", "non-fast-forward") + MERGE_ROLLED_BACK):
            outcomes.append(("refused", pre))
        if not conflict:
            outcomes.append(("pulled", clean_state(merged)))
        outcome = expect_one_of(doltlite, db_path, branch, model, outcomes, "pull", output)
        # Rows alone cannot tell a fast-forward from a no-op when the pushed
        # commit left kv alone; the tip can.
        if outcome == "pulled" and fast_forward:
            tip = branch_hash(doltlite, db_path, branch)
            if tip != remote_hash:
                raise AssertionError(
                    "fast-forward pull left %s at %s, not the pushed %s\n%s"
                    % (branch, tip, remote_hash, output))

def reset_remote_config(doltlite, db_path, remote_path):
    run_sql(
        doltlite,
        db_path,
        (
            "SELECT dolt_remote('remove','origin'); "
            "SELECT dolt_remote('add','origin',%s);" % sql_quote("file://" + remote_path)
        ),
        "reset_remote_config",
    )


def temp_shadow(doltlite, db_path, branch, branches, model, rng, step):
    """Create a TEMP TABLE shadowing kv or docs, exercise VC ops, verify main.kv."""
    commit_branch(doltlite, db_path, branch, model, step)
    target = rng.choice(("kv", "docs"))
    other = rng.choice([b for b in branches if b != branch]) if len(branches) > 1 else None
    shadow_id = 999999
    if target == "kv":
        create_sql = (
            "CREATE TEMP TABLE kv(id INTEGER PRIMARY KEY, v TEXT, n INTEGER);\n"
            "INSERT INTO temp.kv VALUES(%d, 'shadow_%d', 42);\n"
            % (shadow_id, step)
        )
    else:
        create_sql = (
            "CREATE TEMP TABLE docs(body TEXT);\n"
            "INSERT INTO temp.docs VALUES('shadow_%d doc');\n" % step
        )
    checkout_sql = ""
    if other:
        checkout_sql = (
            "SELECT dolt_checkout(%s);\n"
            "SELECT dolt_checkout(%s);\n"
            % (sql_quote(other), sql_quote(branch))
        )
    sql = (
        ".mode list\n"
        ".separator |\n"
        + create_sql
        + "SELECT count(*) FROM dolt_status;\n"
        + "SELECT count(*) FROM dolt_diff_kv;\n"
        + "SELECT dolt_add('kv');\n"
        + "SELECT dolt_reset('--soft');\n"
        + checkout_sql
        + "SELECT dolt_reset('--hard');\n"
        + "SELECT 'MAIN_KV_CNT|' || count(*) FROM main.kv;\n"
        + "SELECT 'SHADOW_LEAK|' || count(*) FROM main.kv WHERE id=%d;\n" % shadow_id
        + "DROP TABLE temp.%s;\n" % target
    )
    out = run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        sql,
        "temp_shadow_%s_%s" % (target, branch),
        timeout=30,
    )
    vals = {}
    for line in out.splitlines():
        if "|" in line:
            tag, _, rest = line.partition("|")
            vals[tag] = rest
    expected_cnt = str(len(model[branch]["working"]))
    if vals.get("MAIN_KV_CNT") != expected_cnt:
        raise AssertionError(
            "TEMP %s shadow corrupted main.kv count on %s: expected=%s actual=%r"
            % (target, branch, expected_cnt, vals.get("MAIN_KV_CNT"))
        )
    if vals.get("SHADOW_LEAK") != "0":
        raise AssertionError(
            "TEMP %s shadow leaked row into main.kv on %s" % (target, branch)
        )
    assert_rows(doltlite, db_path, branch, model)


def assert_patch_and_dump(doltlite, db_path, branches, rng, tmp_dir, step):
    """Periodically check dolt_patch('HEAD~1','HEAD') replay and dolt_dump replay."""
    candidates = list(branches)
    rng.shuffle(candidates)
    chosen = None
    for b in candidates:
        if status_counts(doltlite, db_path, b) != (0, 0):
            continue
        parents = query_scalar(
            doltlite, db_path, b,
            "SELECT count(*) FROM dolt_commit_ancestors "
            "WHERE commit_hash = dolt_hashof('HEAD') AND parent_hash IS NOT NULL;",
            "patch_head_parents",
        )
        if parents == "0":
            continue
        parent_hash = branch_hash(doltlite, db_path, b, "HEAD~1")
        grandparents = query_scalar(
            doltlite, db_path, b,
            "SELECT count(*) FROM dolt_commit_ancestors "
            "WHERE commit_hash = %s AND parent_hash IS NOT NULL;" % sql_quote(parent_hash),
            "patch_parent_parents",
        )
        if grandparents == "0":
            continue
        chosen = b
        break
    if chosen is None:
        return

    patch_sql = run_sql(
        doltlite,
        db_for_branch(db_path, chosen),
        ".mode list\nSELECT statement FROM dolt_patch('HEAD~1', 'HEAD');\n",
        "dolt_patch_%s" % chosen,
        timeout=30,
    )
    head_kv = query_rows(doltlite, db_path, chosen)
    head_boxes = query_scalar(
        doltlite, db_path, chosen, "SELECT count(*) FROM boxes;", "dump_head_boxes"
    )

    work_dir = tempfile.mkdtemp(prefix="patch-dump-%d-" % step, dir=tmp_dir)
    try:
        # 1. Replay dolt_patch('HEAD~1', 'HEAD') onto a temp copy reset to HEAD~1.
        patch_db = os.path.join(work_dir, "patch.db")
        shutil.copyfile(db_path, patch_db)
        run_sql(
            doltlite,
            db_for_branch(patch_db, chosen),
            "SELECT dolt_reset('--hard', 'HEAD~1');\n",
            "patch_reset_%s" % chosen,
            timeout=30,
        )
        if patch_sql.strip():
            run_sql(
                doltlite,
                db_for_branch(patch_db, chosen),
                patch_sql + "\n",
                "patch_replay_%s" % chosen,
                timeout=30,
            )
        patched_kv = query_rows(doltlite, patch_db, chosen)
        if patched_kv != head_kv:
            raise AssertionError(
                "dolt_patch replay kv mismatch on %s\nexpected=%r\nactual=%r\npatch:\n%s"
                % (chosen, head_kv, patched_kv, patch_sql)
            )

        # 2. dolt_dump must cleanly reject vec1 when vecs is present.
        reject_sql_file = os.path.join(work_dir, "reject.sql")
        rc, out = run_script(
            doltlite,
            db_for_branch(db_path, chosen),
            "SELECT dolt_dump('--file-name', %s, '--result-format', 'sql');\n"
            % sql_quote(reject_sql_file),
            "dump_reject_vec1_%s" % chosen,
            timeout=30,
        )
        if rc == 0 or "virtual-table module is not part of ordinary SQLite" not in out:
            raise AssertionError(
                "dolt_dump with vec1 did not cleanly reject on %s (rc=%d):\n%s"
                % (chosen, rc, out)
            )

        # 3. On a temp copy with vecs dropped, dolt_dump must succeed and replay cleanly.
        dump_db = os.path.join(work_dir, "dump.db")
        dump_file = os.path.join(work_dir, "dump.sql")
        replayed_db = os.path.join(work_dir, "replayed.db")
        shutil.copyfile(db_path, dump_db)
        run_sql(
            doltlite,
            db_for_branch(dump_db, chosen),
            "DROP TABLE IF EXISTS vecs;\n"
            "SELECT dolt_dump('--file-name', %s, '--result-format', 'sql');\n"
            % sql_quote(dump_file),
            "dolt_dump_%s" % chosen,
            timeout=30,
        )
        with open(dump_file, "r", encoding="utf-8") as f:
            dumped_sql = f.read()
        run_sql(
            doltlite,
            replayed_db,
            dumped_sql + "\n",
            "dolt_dump_replay_%s" % chosen,
            timeout=30,
        )
        replayed_kv = query_rows(doltlite, replayed_db, "main")
        if replayed_kv != head_kv:
            raise AssertionError(
                "dolt_dump replay kv mismatch on %s\nexpected=%r\nactual=%r"
                % (chosen, head_kv, replayed_kv)
            )
        replayed_boxes = query_scalar(
            doltlite, replayed_db, "main", "SELECT count(*) FROM boxes;", "dump_replay_boxes"
        )
        if replayed_boxes != head_boxes:
            raise AssertionError(
                "dolt_dump replay boxes count mismatch on %s: expected=%s actual=%s"
                % (chosen, head_boxes, replayed_boxes)
            )
        integrity = query_scalar(
            doltlite, replayed_db, "main", "PRAGMA integrity_check;", "dump_replay_integrity"
        )
        if integrity != "ok":
            raise AssertionError(
                "dolt_dump replay integrity_check failed on %s: %r" % (chosen, integrity)
            )
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


# kv is modelled row by row. The related tables below are not: they carry the
# shapes whose index maintenance runs outside the VDBE (a foreign key, a plain
# index, two partial indexes and an fts5 virtual table's shadow tables) and are
# checked by self-consistency instead. Every branch writes a disjoint id and
# grp range and only ever points parent_id at a parent seeded in the first
# commit, so no version-control operation can produce a legitimate constraint
# violation: any violation the engine reports is a bug.
SEED_PARENTS = 8

# Several PK shapes live in the same repo so one run exercises integer, TEXT,
# composite, WITHOUT ROWID and DESC keys together. Generated columns are
# checked after every operation with `g IS NOT <expr>`.
SHAPE_TABLES = ("t_int", "t_text", "t_comp", "t_wor", "t_wor_comp", "t_desc", "t_gen")

SHAPE_SCHEMA = (
    "CREATE TABLE t_int(\n"
    "  id INTEGER PRIMARY KEY,\n"
    "  v TEXT,\n"
    "  n INTEGER,\n"
    "  g INTEGER GENERATED ALWAYS AS (n + 1) STORED\n"
    ");\n"
    "CREATE INDEX t_int_g ON t_int(g);\n"
    "CREATE TABLE t_text(k TEXT PRIMARY KEY, v TEXT, n INTEGER);\n"
    "CREATE TABLE t_comp(\n"
    "  a INTEGER NOT NULL,\n"
    "  b INTEGER NOT NULL,\n"
    "  v TEXT,\n"
    "  n INTEGER,\n"
    "  PRIMARY KEY(a, b)\n"
    ");\n"
    "CREATE TABLE t_wor(k TEXT PRIMARY KEY, v TEXT, n INTEGER) WITHOUT ROWID;\n"
    "CREATE TABLE t_wor_comp(\n"
    "  a TEXT NOT NULL,\n"
    "  b INTEGER NOT NULL,\n"
    "  v TEXT,\n"
    "  PRIMARY KEY(a, b)\n"
    ") WITHOUT ROWID;\n"
    "CREATE INDEX t_wor_comp_v ON t_wor_comp(v);\n"
    # PRIMARY KEY(id DESC) on a rowid table corrupts merge; WITHOUT ROWID is the
    # DESC clustered-PK shape that still round-trips.
    "CREATE TABLE t_desc(\n"
    "  id INTEGER NOT NULL,\n"
    "  v TEXT,\n"
    "  n INTEGER,\n"
    "  PRIMARY KEY(id DESC)\n"
    ") WITHOUT ROWID;\n"
    "CREATE TABLE t_gen(\n"
    "  id INTEGER PRIMARY KEY,\n"
    "  n INTEGER,\n"
    "  g INTEGER GENERATED ALWAYS AS (n * 2) VIRTUAL\n"
    ");\n"
    "CREATE INDEX t_gen_g ON t_gen(g);\n"
    "INSERT INTO t_int(id, v, n) VALUES(0, 'base', 0);\n"
    "INSERT INTO t_text VALUES('k0', 'base', 0);\n"
    "INSERT INTO t_comp VALUES(0, 0, 'base', 0);\n"
    "INSERT INTO t_wor VALUES('k0', 'base', 0);\n"
    "INSERT INTO t_wor_comp VALUES('a0', 0, 'base');\n"
    "INSERT INTO t_desc VALUES(0, 'base', 0);\n"
    "INSERT INTO t_gen(id, n) VALUES(0, 0);\n"
    "CREATE TABLE t_flex(\n"
    "  id INTEGER PRIMARY KEY,\n"
    "  a INTEGER,\n"
    "  r REAL,\n"
    "  num NUMERIC,\n"
    "  u,\n"
    "  trail TEXT\n"
    ");\n"
    "CREATE INDEX t_flex_trail ON t_flex(trail);\n"
    "CREATE INDEX t_flex_r ON t_flex(r);\n"
    "CREATE UNIQUE INDEX t_flex_expr ON t_flex(length(coalesce(trail, '')));\n"
    "CREATE UNIQUE INDEX t_flex_partial ON t_flex(a) WHERE a IS NOT NULL;\n"
    "INSERT INTO t_flex(id, a, r, num, u, trail) VALUES(0, 1, 1.5, 1, 1, 'base');\n"
)

GENERATED_CHECKS = (
    ("t_int", "SELECT count(*) FROM t_int WHERE g IS NOT (n + 1);"),
    ("t_gen", "SELECT count(*) FROM t_gen WHERE g IS NOT (n * 2);"),
)

RELATED_SCHEMA = (
    "CREATE TABLE parent(id INTEGER PRIMARY KEY, label TEXT);\n"
    "CREATE TABLE child(\n"
    "  id INTEGER PRIMARY KEY,\n"
    "  parent_id INTEGER REFERENCES parent(id),\n"
    "  grp INTEGER NOT NULL,\n"
    "  name TEXT NOT NULL,\n"
    "  body TEXT\n"
    ");\n"
    "CREATE INDEX child_grp ON child(grp);\n"
    "CREATE UNIQUE INDEX child_with_parent ON child(grp, parent_id, name)\n"
    "  WHERE parent_id IS NOT NULL;\n"
    "CREATE UNIQUE INDEX child_without_parent ON child(grp, name)\n"
    "  WHERE parent_id IS NULL;\n"
    "CREATE VIRTUAL TABLE docs USING fts5(body);\n"
    "CREATE VIRTUAL TABLE boxes USING rtree(id, x0, x1, y0, y1);\n"
    "INSERT INTO boxes VALUES(1, 0.0, 10.0, 0.0, 10.0);\n"
    "CREATE VIRTUAL TABLE vecs USING vec1(vector);\n"
    "INSERT INTO vecs(rowid, vector) VALUES\n"
    "  (1, x'0000803f000000000000000000000000'),\n"
    "  (2, x'000000000000803f0000000000000000'),\n"
    "  (3, x'00000000000000000000803f00000000'),\n"
    "  (4, x'0000000000000000000000000000803f'),\n"
    "  (5, x'00000040000000000000000000000000'),\n"
    "  (6, x'00000000000000400000000000000000'),\n"
    "  (7, x'00000000000000000000004000000000'),\n"
    "  (8, x'00000000000000000000000000000040');\n"
    "CREATE TABLE audit(id INTEGER PRIMARY KEY, note TEXT NOT NULL);\n"
    "CREATE VIEW v_seed AS SELECT id, v FROM kv;\n"
    "CREATE TRIGGER tr_seed AFTER INSERT ON child BEGIN\n"
    "  INSERT INTO audit(id, note) SELECT new.id, 'seed'\n"
    "  WHERE NOT EXISTS (SELECT 1 FROM audit WHERE id = new.id);\n"
    "END;\n"
)

# Views and triggers are entryless catalog rows: they have no prolly tree of
# their own and travel through commits, merges and resets as sqlite_master text.
# Names are branch-scoped so two branches never define the same name, and every
# definition reads only kv.id, kv.v, child.id and parent.id, columns no
# operation ever drops or renames; a view that cannot be queried is therefore a
# bug, not a stale definition. Triggers write to audit keyed by the branch-scoped
# child id, so their side effects merge without collision and a probe insert can
# check that the triggers present in the schema actually fire. Their bodies
# insert only when the row is absent rather than OR REPLACE: an upsert that
# fires a trigger overrides the trigger's own conflict clause (stock SQLite does
# the same), so OR REPLACE inside a trigger can still raise UNIQUE.


def setup_repo(doltlite, db_path, remote_path=None):
    run_sql(
        doltlite,
        db_path,
        (
            "CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT, n INTEGER);\n"
            "INSERT INTO kv VALUES(0, 'base', 0);\n"
            + RELATED_SCHEMA
            + SHAPE_SCHEMA
            + "INSERT INTO parent SELECT value, 'p' || value "
              "FROM generate_series(1, %d);\n" % SEED_PARENTS
            + "SELECT dolt_commit('-A','-m','init');\n"
        ),
        "setup",
    )
    if not remote_path:
        return
    shutil.copyfile(db_path, remote_path)
    remote_url = "file://" + remote_path
    run_sql(
        doltlite,
        db_path,
        "SELECT dolt_remote('add','origin',%s);" % sql_quote(remote_url),
        "setup_remote",
    )


OPERATIONS = (
    ["mutate"] * 4
    + ["mutate_related"] * 3
    + ["mutate_vtabs"] * 2
    + ["mutate_shapes"] * 3
    + ["mutate_flex"] * 2
    + ["schema_objects"] * 2
    + ["ddl"] * 3
    + ["wrap_vc_rollback", "temp_shadow"]
    + ["commit_flagged", "reset_to_ref", "readonly_reset",
       "workspace_write", "clean_untracked", "merge_resolve"]
    + [
        "add",
        "commit_staged",
        "commit_all",
        "transaction_rollback",
        "transaction_commit",
        "transaction_vc_commit",
        "reset_soft",
        "reset_hard",
        "branch_create",
        "checkout_new",
        "branch_copy",
        "branch_rename",
        "branch_delete",
        "checkout",
        "connect_branch",
        "tag_create",
        "tag_delete",
        "detached_revision",
        "merge",
        "cherry_pick",
        "revert",
        "rebase",
        "push",
        "fetch",
        "pull",
        "remote_config",
        "verify_constraints",
        "reindex",
        "gc",
    ]
)


class _FixedRng(object):
    def __init__(self, kind):
        self.kind = kind

    def choice(self, seq):
        return "HEAD"

    def randrange(self, n):
        return self.kind


def check_reset_to_ref_staged(doltlite, db_path):
    """An unstaged row must not become staged across reset --soft."""
    run_sql(
        doltlite,
        db_path,
        "CREATE TABLE kv(id INTEGER PRIMARY KEY, v, n);\n"
        "INSERT INTO kv VALUES(1, 'base', 0);\n"
        "SELECT dolt_commit('-Am','init');",
        "reset_model_init",
    )
    model = {"main": new_branch_state(query_rows(doltlite, db_path, "main"))}
    run_sql(
        doltlite,
        db_path,
        "UPDATE kv SET n=1 WHERE id=1;\nSELECT dolt_add('kv');",
        "reset_model_stage",
    )
    model["main"]["working"] = query_rows(doltlite, db_path, "main")
    model["main"]["staged"] = dict(model["main"]["working"])
    run_sql(
        doltlite,
        db_path,
        "INSERT INTO kv VALUES(2480050, 'b248_06504_5013', 981582);",
        "reset_model_unstaged",
    )
    model["main"]["working"] = query_rows(doltlite, db_path, "main")
    reset_to_ref(doltlite, db_path, "main", model, _FixedRng(1))
    if 2480050 in model["main"]["staged"]:
        raise AssertionError("soft reset staged an unstaged row")
    commit_branch(doltlite, db_path, "main", model, 6534, stage_all=False)
    if 2480050 in model["main"]["committed"]:
        raise AssertionError("commit -m stored an unstaged row")
    working = query_rows(doltlite, db_path, "main")
    if working.get(2480050) != ("b248_06504_5013", 981582):
        raise AssertionError("unstaged row disappeared from the working tree")
    print("reset_soft_keeps_unstaged")
    return 0


def setup_check(doltlite, db_path):
    setup_repo(doltlite, db_path)
    names = query_list(
        doltlite,
        db_path,
        "main",
        "SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name;",
        "setup_tables",
    )
    missing = [n for n in SHAPE_TABLES if n not in names]
    if missing:
        raise AssertionError("setup missing shape tables: %r have=%r" % (missing, names))
    assert_generated_columns(doltlite, db_path, "main")
    print("setup_tables " + " ".join(names))
    print("generated_ok")
    return 0


def check_commit_flag_keeps_unstaged(doltlite, db_path):
    """Commit flags without -A must not mark an unstaged row staged."""
    def seed(path):
        run_sql(
            doltlite,
            path,
            "CREATE TABLE kv(id INTEGER PRIMARY KEY, v, n);\n"
            "INSERT INTO kv VALUES(1, 'base', 0);\n"
            "SELECT dolt_commit('-Am','c1');\n"
            "INSERT INTO kv VALUES(2, 'parent', 0);\n"
            "SELECT dolt_commit('-Am','c2');\n"
            "SELECT dolt_branch('side', 'HEAD');",
            "flag_init",
        )
        model = {"main": new_branch_state(query_rows(doltlite, path, "main"))}
        run_sql(
            doltlite,
            path,
            "INSERT INTO kv VALUES(3770035, 'b377_10138_2843', 185199);",
            "flag_unstaged",
        )
        model["main"]["working"] = query_rows(doltlite, path, "main")
        return model

    def assert_unstaged(model, branch, label):
        if 3770035 in model[branch]["staged"]:
            raise AssertionError("%s staged an unstaged row" % label)
        if 3770035 in model[branch]["committed"]:
            raise AssertionError("%s committed an unstaged row" % label)
        if model[branch]["working"].get(3770035) != ("b377_10138_2843", 185199):
            raise AssertionError("%s dropped the unstaged row" % label)

    # Explicit staged hash equal to HEAD: --skip-empty returns 0.
    model = seed(db_path)
    commit_flagged(doltlite, db_path, "main", model, 1)
    assert_unstaged(model, "main", "skip-empty")
    run_sql(
        doltlite,
        db_path,
        "CREATE TABLE other(id INTEGER PRIMARY KEY);\n"
        "INSERT INTO other VALUES(1);\n"
        "SELECT dolt_add('other');",
        "flag_stage_other",
    )
    commit_branch(doltlite, db_path, "main", model, 10167, stage_all=False)
    if 3770035 in model["main"]["committed"]:
        raise AssertionError("commit -m stored an unstaged row after skip-empty")
    working = query_rows(doltlite, db_path, "main")
    if working.get(3770035) != ("b377_10138_2843", 185199):
        raise AssertionError("unstaged row disappeared from the working tree")

    # allow-empty, force, amend, and the conflicting flag pair.
    for step, label in ((0, "allow-empty"), (3, "force"), (4, "amend"),
                        (2, "both-empty-flags")):
        path = db_path + "-%s" % label
        flagged = seed(path)
        commit_flagged(doltlite, path, "main", flagged, step)
        assert_unstaged(flagged, "main", label)

    # A new branch has an empty staged hash. --skip-empty is "nothing to commit".
    empty_model = {"side": new_branch_state(query_rows(doltlite, db_path, "side"))}
    run_sql(
        doltlite,
        db_for_branch(db_path, "side"),
        "INSERT INTO kv VALUES(3770035, 'b377_10138_2843', 185199);",
        "flag_side_unstaged",
    )
    empty_model["side"]["working"] = query_rows(doltlite, db_path, "side")
    commit_flagged(doltlite, db_path, "side", empty_model, 1)
    assert_unstaged(empty_model, "side", "empty-staged skip-empty")
    for staged in (False, True):
        for step in range(5):
            path = db_path + "-readonly-%d-%d" % (staged, step)
            flagged = seed(path)
            if staged:
                run_sql(doltlite, path, "SELECT dolt_add('kv');", "flag_stage_kv")
                flagged["main"]["staged"] = dict(flagged["main"]["working"])
            run_sql(
                doltlite, path, "INSERT INTO kv VALUES(3, 'unstaged', 1);",
                "flag_readonly_unstaged",
            )
            flagged["main"]["working"][3] = ("unstaged", 1)
            expected_staged = dict(flagged["main"]["staged"])
            readonly_reset(doltlite, path, "main", flagged)
            if flagged["main"]["staged"] != expected_staged:
                raise AssertionError("readonly reset changed the staged model")
            if query_revision_rows(doltlite, path, "STAGED") != expected_staged:
                raise AssertionError("readonly reset changed staged rows")
            if flagged["main"]["committed"] != expected_staged:
                raise AssertionError("post-readonly commit did not publish staged rows")
            assert_rows(doltlite, path, "main", flagged)
            commit_flagged(doltlite, path, "main", flagged, step)
            assert_rows(doltlite, path, "main", flagged)
    print("commit_flag_keeps_unstaged")
    return 0


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    flags = [a for a in sys.argv[1:] if a.startswith("--")]
    doltlite = resolve_engine(args[0] if args else "./doltlite")
    setup_db = args[1] if len(args) > 1 else None
    if ("--setup-check" in flags or "--reset-staged-check" in flags
            or "--commit-flag-staged-check" in flags):
        tmp = None
        db_path = setup_db
        if not db_path:
            tmp = tempfile.mkdtemp(prefix="doltlite-shape-")
            db_path = os.path.join(tmp, "stateful.db")
        try:
            if "--commit-flag-staged-check" in flags:
                return check_commit_flag_keeps_unstaged(doltlite, db_path)
            if "--reset-staged-check" in flags:
                return check_reset_to_ref_staged(doltlite, db_path)
            return setup_check(doltlite, db_path)
        finally:
            if tmp and os.environ.get("DOLTLITE_VC_STATEFUL_KEEP_DB") != "1":
                shutil.rmtree(tmp, ignore_errors=True)
    seconds = int(os.environ.get("DOLTLITE_VC_STATEFUL_SECONDS", "600"))
    max_steps = int(os.environ.get("DOLTLITE_VC_STATEFUL_STEPS", "0"))
    seed = int(os.environ.get("DOLTLITE_VC_STATEFUL_SEED", str(int(time.time()))))
    rng = random.Random(seed)
    tmp = tempfile.mkdtemp(prefix="doltlite-stateful-")
    db_path = os.path.join(tmp, "stateful.db")
    remote_path = os.path.join(tmp, "remote.db")
    deadline = time.time() + seconds
    step = 0
    branches = ["main"]
    tags = []
    pushed = {"main": None}
    model = {"main": new_branch_state({0: ("base", 0)})}
    next_branch = 1
    next_tag = 1
    operation_cycle = []
    op_counts = {}
    current_op = "setup"

    print(
        "stateful vc fuzzer: seed=%d seconds=%d steps=%s db=%s"
        % (seed, seconds, max_steps or "unlimited", db_path),
        flush=True,
    )
    try:
        setup_repo(doltlite, db_path, remote_path)
        while time.time() < deadline:
            if max_steps and step >= max_steps:
                break
            step += 1
            if not operation_cycle:
                operation_cycle = list(OPERATIONS)
                rng.shuffle(operation_cycle)
            op = operation_cycle.pop()
            current_op = op
            op_counts[op] = op_counts.get(op, 0) + 1
            branch = rng.choice(branches)
            if op == "mutate":
                mutate_branch(doltlite, db_path, branch, model, rng, step)
            elif op == "mutate_related":
                mutate_related(doltlite, db_path, branch, rng, step)
            elif op == "mutate_vtabs":
                mutate_vtabs(doltlite, db_path, branch, rng, step)
            elif op == "mutate_shapes":
                mutate_shapes(doltlite, db_path, branch, rng, step)
            elif op == "mutate_flex":
                mutate_flex(doltlite, db_path, branch, rng, step)
            elif op == "wrap_vc_rollback":
                wrap_vc_rollback(doltlite, db_path, branch, model)
            elif op == "temp_shadow":
                temp_shadow(doltlite, db_path, branch, branches, model, rng, step)
            elif op == "schema_objects":
                mutate_schema_objects(doltlite, db_path, branch, rng, step)
            elif op == "reindex":
                assert_reindex_preserves_answers(doltlite, db_path, branch)
            elif op == "ddl":
                mutate_schema(doltlite, db_path, branch, rng, step)
            elif op == "add":
                add_branch(doltlite, db_path, branch, model, rng.randrange(2) == 0)
            elif op == "commit_staged":
                commit_branch(doltlite, db_path, branch, model, step, False)
            elif op == "commit_all":
                commit_branch(doltlite, db_path, branch, model, step)
            elif op.startswith("transaction_"):
                transaction_branch(
                    doltlite,
                    db_path,
                    branch,
                    model,
                    step,
                    op[len("transaction_"):],
                )
            elif op == "reset_soft":
                reset_branch(doltlite, db_path, branch, model, False)
            elif op == "reset_hard":
                reset_branch(doltlite, db_path, branch, model, True)
            elif op in ("branch_create", "checkout_new") and len(branches) < 10:
                name = "b%d" % next_branch
                next_branch += 1
                create_branch(
                    doltlite,
                    db_path,
                    branches,
                    model,
                    rng,
                    name,
                    op == "checkout_new",
                )
            elif op == "branch_copy" and len(branches) < 10:
                name = "b%d" % next_branch
                next_branch += 1
                copy_branch(doltlite, db_path, branches, model, rng, name)
            elif op == "branch_rename":
                name = "b%d" % next_branch
                if rename_branch(doltlite, db_path, branches, model, rng, name):
                    next_branch += 1
            elif op == "branch_delete":
                delete_branch(doltlite, db_path, branches, model, rng)
            elif op == "checkout":
                checkout_branch(doltlite, db_path, branches, model, rng, step)
            elif op == "connect_branch":
                connect_branch(doltlite, db_path, branches, model, rng, step)
            elif op == "tag_create":
                create_tag(doltlite, db_path, branch, tags, "tag%d" % next_tag)
                next_tag += 1
            elif op == "tag_delete":
                delete_tag(doltlite, db_path, tags, rng)
            elif op == "detached_revision":
                detached_revision(doltlite, db_path, branches, tags, model, rng, step)
            elif op == "merge":
                merge_branch(doltlite, db_path, branches, model, rng)
            elif op == "merge_resolve":
                merge_and_resolve(doltlite, db_path, branches, model, rng)
            elif op == "commit_flagged":
                commit_flagged(doltlite, db_path, branch, model, step)
            elif op == "reset_to_ref":
                reset_to_ref(doltlite, db_path, branch, model, rng)
            elif op == "readonly_reset":
                readonly_reset(doltlite, db_path, branch, model)
            elif op == "workspace_write":
                workspace_write(doltlite, db_path, branch, rng)
            elif op == "clean_untracked":
                clean_untracked(doltlite, db_path, branch, step)
            elif op == "cherry_pick":
                cherry_pick_branch(doltlite, db_path, branches, model, rng, step)
            elif op == "revert":
                revert_branch(doltlite, db_path, branch, model, step)
            elif op == "rebase":
                rebase_branch(doltlite, db_path, branches, model, rng, step)
            elif op in ("push", "fetch", "pull"):
                remote_operation(doltlite, db_path, branches, model, pushed, rng, step, op)
            elif op == "remote_config":
                reset_remote_config(doltlite, db_path, remote_path)
            elif op == "verify_constraints":
                run_sql(
                    doltlite,
                    db_for_branch(db_path, branch),
                    "SELECT dolt_verify_constraints('--all','--output-only');",
                    "verify_constraints_%s" % branch,
                    timeout=30,
                )
            elif op == "gc":
                run_sql(doltlite, db_path, "SELECT dolt_gc();", "gc", timeout=30)

            check_invariants(doltlite, db_path, branches, tags, model, rng)
            if step % 30 == 0:
                assert_patch_and_dump(doltlite, db_path, branches, rng, tmp, step)
            if step % 25 == 0:
                print(
                    "  steps=%d branches=%d operations=%d"
                    % (step, len(branches), len(op_counts)),
                    flush=True,
                )

        for b in list(branches):
            commit_branch(doltlite, db_path, b, model, step)
            assert_rows(doltlite, db_path, b, model)
            assert_hash_shape(doltlite, db_path, b)
        assert_refs(doltlite, db_path, branches, tags)
        print(
            "OK: stateful vc fuzzer completed %d steps across %d branches; operations=%s"
            % (step, len(branches), ",".join(sorted(op_counts))),
            flush=True,
        )
        return 0
    except Exception as e:
        fail = "FAIL: stateful vc fuzzer seed=%d step=%d op=%s\n%s" % (
            seed,
            step,
            current_op,
            e,
        )
        print(fail, flush=True)
        print(fail, file=sys.stderr, flush=True)
        return 1
    finally:
        if os.environ.get("DOLTLITE_VC_STATEFUL_KEEP_DB") != "1":
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
