import os
import shutil
import tempfile

from .runner import (
    branch_base,
    branch_hash,
    db_for_branch,
    query_committed_rows,
    query_list,
    query_rows,
    query_scalar,
    query_schema,
    query_staged_rows,
    run_script,
    run_sql,
    schema_objects,
    sql_ident,
    sql_quote,
    status_counts,
)
from .schema import ADVERSARIAL_TABLE_NAMES_LOWER, GENERATED_CHECKS, SHAPE_TABLES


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


def assert_generated_columns(doltlite, db_path, branch):
    """STORED and VIRTUAL generated columns must match their expressions."""
    for table, sql in GENERATED_CHECKS:
        bad = query_scalar(doltlite, db_path, branch, sql, "generated_%s" % table)
        if bad != "0":
            raise AssertionError(
                "generated column drifted on %s %s: %s rows disagree"
                % (branch, table, bad)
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


def assert_dynamic_vtabs(doltlite, db_path, branch, rng):
    """Exercise dolt_* built-ins and per-table dynamic vtabs alongside colliding
    user table names in a single connection (regression probe for #6631 class)."""
    schema = query_schema(doltlite, db_path, branch)
    adv_tables = [
        line.split("|", 2)[1]
        for line in schema
        if line.startswith("table|")
        and line.split("|", 2)[1].lower() in ADVERSARIAL_TABLE_NAMES_LOWER
    ]
    if not adv_tables:
        return
    sample = list(adv_tables)
    rng.shuffle(sample)
    sample = sample[:3]
    lines = [
        ".mode list",
        ".separator |",
        "SELECT 'BUILTIN_STAT|' || count(*) FROM dolt_diff_stat('HEAD', 'WORKING');",
        "SELECT 'BUILTIN_SUMM|' || count(*) FROM dolt_diff_summary('HEAD', 'WORKING');",
        "SELECT 'BUILTIN_LOG|' || count(*) FROM dolt_log;",
        "SELECT 'BUILTIN_STATUS|' || count(*) FROM dolt_status;",
        "SELECT 'BUILTIN_CF|' || count(*) FROM dolt_conflicts;",
        "SELECT 'BUILTIN_SCF|' || count(*) FROM dolt_schema_conflicts;",
        "SELECT 'BUILTIN_ENG|' || count(*) FROM dolt_engine_stats;",
    ]
    for tbl in sample:
        lines.append("SELECT count(*) FROM %s;" % sql_ident("dolt_diff_" + tbl))
        lines.append("SELECT count(*) FROM %s;" % sql_ident("dolt_history_" + tbl))
        lines.append("SELECT count(*) FROM %s('WORKING');" % sql_ident("dolt_at_" + tbl))
        lines.append("SELECT count(*) FROM %s;" % sql_ident("dolt_workspace_" + tbl))
        lines.append("SELECT count(*) FROM %s;" % sql_ident("dolt_conflicts_" + tbl))
        lines.append("SELECT count(*) FROM %s;" % sql_ident("dolt_constraint_violations_" + tbl))
        low = tbl.lower()
        if low in ("stat", "summary"):
            lines.append(
                "SELECT count(*) FROM dolt_diff_%s('HEAD', 'WORKING') JOIN %s;"
                % (low, sql_ident("dolt_diff_" + tbl))
            )
            lines.append(
                "SELECT 'MODCNT_%s|' || count(*) FROM pragma_module_list "
                "WHERE lower(name) = 'dolt_diff_%s';" % (low, low)
            )
    out = run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        "\n".join(lines) + "\n",
        "dynamic_vtabs_%s" % branch,
        timeout=30,
    )
    for line in (out or "").splitlines():
        if line.startswith("MODCNT_stat|") and line != "MODCNT_stat|1":
            raise AssertionError("duplicate dolt_diff_stat module on %s: %r" % (branch, line))
        if line.startswith("MODCNT_summary|") and line != "MODCNT_summary|1":
            raise AssertionError("duplicate dolt_diff_summary module on %s: %r" % (branch, line))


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
    if rng.randrange(3) == 0:
        assert_dynamic_vtabs(doltlite, db_path, branch, rng)
    if rng.randrange(6) == 0:
        assert_triggers_fire(doltlite, db_path, branch)
    if rng.randrange(4) == 0:
        assert_shadow_tables_consistent(doltlite, db_path, branch)
        assert_vtabs_consistent(doltlite, db_path, branch)
    if rng.randrange(3) == 0:
        assert_wor_row_value_seeks(doltlite, db_path, branch, rng)
    if rng.randrange(8) == 0:
        assert_reindex_preserves_answers(doltlite, db_path, branch)


def _pick_patch_branch(doltlite, db_path, branches, rng):
    candidates = list(branches)
    rng.shuffle(candidates)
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
        return b
    return None


def _verify_patch_replay(doltlite, db_path, chosen, patch_sql, head_kv, work_dir):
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


def _verify_dump_rejects_vec1(doltlite, db_path, chosen, work_dir):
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


def _verify_dump_replay(doltlite, db_path, chosen, head_kv, head_boxes, work_dir):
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


def assert_patch_and_dump(doltlite, db_path, branches, rng, tmp_dir, step):
    """Periodically check dolt_patch('HEAD~1','HEAD') replay and dolt_dump replay."""
    chosen = _pick_patch_branch(doltlite, db_path, branches, rng)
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
        _verify_patch_replay(doltlite, db_path, chosen, patch_sql, head_kv, work_dir)
        _verify_dump_rejects_vec1(doltlite, db_path, chosen, work_dir)
        _verify_dump_replay(doltlite, db_path, chosen, head_kv, head_boxes, work_dir)
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
