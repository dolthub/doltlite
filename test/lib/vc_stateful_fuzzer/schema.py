import os
import shutil

from .runner import (
    branch_base,
    db_for_branch,
    maybe_comment_ddl,
    query_list,
    query_scalar,
    query_schema,
    run_sql,
    schema_objects,
    sql_ident,
    sql_quote,
    vec4_literal,
)

# Adversarial user table names that collide with dolt_* system tables, TVFs
# (dolt_diff_stat / dolt_diff_summary, #6631), scalar functions
# (dolt_conflicts_resolve), dynamic prefixes, mixed case, and SQL quoting
# edge cases.
ADVERSARIAL_TABLE_NAMES = (
    "stat",
    "summary",
    "STAT",
    "Summary",
    "diff",
    "log",
    "status",
    "branches",
    "tags",
    "conflicts",
    "schema_conflicts",
    "diff_stat",
    "diff_summary",
    "resolve",
    "workspace",
    "history",
    "blame",
    "at",
    "engine_stats",
    "test_run",
    "a b",
    "a'b",
    'a"b',
)
ADVERSARIAL_TABLE_NAMES_LOWER = frozenset(n.lower() for n in ADVERSARIAL_TABLE_NAMES)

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
    sql = rng.choice(templates).format(n=sql_ident(name))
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


def _build_ddl_sql(action, doltlite, db_path, branch, tables, indexes, shape_targets,
                   name, rng, step):
    if action == "create_table":
        return aux_create_sql(name, rng, step)
    if action == "add_column":
        return "ALTER TABLE %s ADD COLUMN xcol_%d TEXT;" % (
            sql_ident(rng.choice(shape_targets)), step,
        )
    if action == "add_column_default":
        return (
            "ALTER TABLE %s ADD COLUMN xcol_%d TEXT DEFAULT %s;"
            % (sql_ident(rng.choice(shape_targets)), step, sql_quote("d%d" % step))
        )
    if action == "add_column_notnull":
        return (
            "ALTER TABLE %s ADD COLUMN xcol_%d INTEGER NOT NULL DEFAULT 0;"
            % (sql_ident(rng.choice(shape_targets)), step)
        )
    if action == "add_column_generated":
        target = rng.choice(shape_targets)
        cols = data_columns(doltlite, db_path, branch, target)
        if not cols:
            return ""
        return (
            "ALTER TABLE %s ADD COLUMN xgen_%d INTEGER "
            "GENERATED ALWAYS AS (length(coalesce(%s, '')) + 1) VIRTUAL;"
            % (sql_ident(target), step, sql_ident(cols[0]))
        )
    if action == "drop_generated_column":
        target = rng.choice(shape_targets)
        gens = extra_generated_columns(doltlite, db_path, branch, target)
        return (
            "ALTER TABLE %s DROP COLUMN %s;"
            % (sql_ident(target), sql_ident(rng.choice(gens)))
            if gens else ""
        )
    if action == "drop_column":
        target = rng.choice(shape_targets)
        extras = extra_columns(doltlite, db_path, branch, target)
        return (
            "ALTER TABLE %s DROP COLUMN %s;"
            % (sql_ident(target), sql_ident(rng.choice(extras)))
            if extras else ""
        )
    if action == "rename_column":
        target = rng.choice(shape_targets)
        extras = extra_columns(doltlite, db_path, branch, target)
        if not extras:
            return ""
        return "ALTER TABLE %s RENAME COLUMN %s TO xcol_%d;" % (
            sql_ident(target), sql_ident(rng.choice(extras)), step,
        )
    if action == "drop_data_column":
        cols = flex_indexed_columns(doltlite, db_path, branch) or flex_data_columns(
            doltlite, db_path, branch
        )
        return "ALTER TABLE t_flex DROP COLUMN %s;" % sql_ident(rng.choice(cols)) if len(cols) > 1 else ""
    if action == "rename_data_column":
        cols = flex_data_columns(doltlite, db_path, branch)
        if not cols:
            return ""
        src = rng.choice(cols)
        return "ALTER TABLE t_flex RENAME COLUMN %s TO flex_%d;" % (sql_ident(src), step)
    if action == "rename_swap":
        cols = flex_data_columns(doltlite, db_path, branch)
        if len(cols) < 2:
            return ""
        a, b = cols[0], cols[1]
        tmp = "flex_swap_%d" % step
        # Chained rename that reuses an existing column name.
        return (
            "ALTER TABLE t_flex RENAME COLUMN %s TO %s;\n"
            "ALTER TABLE t_flex RENAME COLUMN %s TO %s;\n"
            "ALTER TABLE t_flex RENAME COLUMN %s TO %s;"
            % (sql_ident(a), sql_ident(tmp), sql_ident(b), sql_ident(a), sql_ident(tmp), sql_ident(b))
        )
    if action == "expr_unique":
        cols = flex_data_columns(doltlite, db_path, branch)
        if not cols:
            return ""
        col = sql_ident(rng.choice(cols))
        return maybe_comment_ddl(
            "CREATE UNIQUE INDEX flex_xu_%d ON t_flex("
            "length(coalesce(%s, '')));" % (step, col),
            rng, step,
        )
    if action == "partial_unique":
        cols = flex_data_columns(doltlite, db_path, branch)
        if not cols:
            return ""
        col = sql_ident(rng.choice(cols))
        return maybe_comment_ddl(
            "CREATE UNIQUE INDEX flex_pu_%d ON t_flex(%s) "
            "WHERE %s IS NOT NULL;" % (step, col, col),
            rng, step,
        )
    if action == "rename_table":
        return "ALTER TABLE %s RENAME TO %s;" % (
            sql_ident(rng.choice(tables)), sql_ident(name),
        )
    if action == "drop_table":
        return "DROP TABLE %s;" % sql_ident(rng.choice(tables))
    if action == "create_index":
        target = rng.choice(tables)
        cols = data_columns(doltlite, db_path, branch, target) or extra_columns(
            doltlite, db_path, branch, target
        )
        if not cols:
            return ""
        return maybe_comment_ddl(
            "CREATE INDEX aux_idx_%d ON %s(%s);"
            % (step, sql_ident(target), sql_ident(cols[0])),
            rng, step,
        )
    if action == "create_partial_index":
        target = rng.choice(tables)
        cols = data_columns(doltlite, db_path, branch, target)
        if not cols:
            return ""
        qcol = sql_ident(cols[0])
        return maybe_comment_ddl(
            "CREATE INDEX aux_idx_%d ON %s(%s) WHERE %s IS NOT NULL;"
            % (step, sql_ident(target), qcol, qcol),
            rng, step,
        )
    if action == "add_unique":
        target = rng.choice(tables)
        cols = extra_columns(doltlite, db_path, branch, target)
        if not cols:
            return ""
        return maybe_comment_ddl(
            "CREATE UNIQUE INDEX aux_idx_%d ON %s(%s);"
            % (step, sql_ident(target), sql_ident(cols[0])),
            rng, step,
        )
    return "DROP INDEX %s;" % sql_ident(rng.choice(indexes))


def _pick_dynamic_table_name(schema, rng, step):
    if os.environ.get("DOLTLITE_VC_STATEFUL_ADVERSARIAL_TABLES", "1") != "0":
        if rng.randrange(2) == 0:
            used = {
                line.split("|", 2)[1].lower()
                for line in schema
                if line.startswith(("table|", "view|"))
            }
            available = [
                n for n in ADVERSARIAL_TABLE_NAMES if n.lower() not in used
            ]
            if available:
                return rng.choice(available)
    return "aux_%d" % step


def mutate_schema(doltlite, db_path, branch, rng, step):
    schema = query_schema(doltlite, db_path, branch)
    tables = [
        line.split("|", 2)[1]
        for line in schema
        if line.startswith("table|")
        and (
            line.split("|", 2)[1].startswith("aux_")
            or line.split("|", 2)[1].lower() in ADVERSARIAL_TABLE_NAMES_LOWER
        )
    ]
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
    name = _pick_dynamic_table_name(schema, rng, step)
    sql = _build_ddl_sql(
        action, doltlite, db_path, branch, tables, indexes, shape_targets,
        name, rng, step,
    )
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


def mutate_adversarial(doltlite, db_path, branch, rng, step):
    """Create (if none exist) and write/update/delete rows in an adversarial-named table."""
    if os.environ.get("DOLTLITE_VC_STATEFUL_ADVERSARIAL_TABLES", "1") == "0":
        return
    schema = query_schema(doltlite, db_path, branch)
    adv_tables = [
        line.split("|", 2)[1]
        for line in schema
        if line.startswith("table|")
        and line.split("|", 2)[1].lower() in ADVERSARIAL_TABLE_NAMES_LOWER
    ]
    if not adv_tables:
        used = {
            line.split("|", 2)[1].lower()
            for line in schema
            if line.startswith(("table|", "view|"))
        }
        available = [n for n in ADVERSARIAL_TABLE_NAMES if n.lower() not in used]
        if not available:
            return
        name = rng.choice(available)
        q = sql_ident(name)
        run_sql(
            doltlite,
            db_for_branch(db_path, branch),
            "CREATE TABLE %s(id INTEGER PRIMARY KEY, payload TEXT, n INTEGER);\n"
            "INSERT INTO %s(id, payload, n) VALUES(%d, %s, %d);"
            % (q, q, branch_base(branch) + 1, sql_quote("seed_%s_%d" % (branch, step)), step),
            "adv_create_%s" % branch,
            allowed_errors=("already exists",),
        )
        return

    table = rng.choice(adv_tables)
    cols = query_list(
        doltlite,
        db_path,
        branch,
        ".mode list\n.separator |\n"
        "SELECT name, pk FROM pragma_table_info(%s) ORDER BY cid;\n"
        % sql_quote(table),
        "adv_cols_%s" % branch,
    )
    if not cols:
        return
    col_info = [c.split("|", 1) for c in cols if "|" in c]
    pk_cols = [c[0] for c in col_info if c[1] != "0"]
    non_pk = [c[0] for c in col_info if c[1] == "0"]
    q = sql_ident(table)
    key = branch_base(branch) + 1 + rng.randrange(12)
    action = rng.choice(("insert", "update", "delete"))

    if action == "delete" and pk_cols:
        pk0 = pk_cols[0]
        val = sql_quote("k%d" % key) if pk0 == "k" else str(key)
        sql = "DELETE FROM %s WHERE %s=%s;" % (q, sql_ident(pk0), val)
    elif pk_cols == ["id"]:
        ins_cols = ["id"]
        ins_vals = [str(key)]
        if "payload" in non_pk:
            ins_cols.append("payload")
            ins_vals.append(sql_quote("adv_%s_%d" % (branch, step)))
        if "n" in non_pk:
            ins_cols.append("n")
            ins_vals.append(str(rng.randrange(1000)))
        if "parent_id" in non_pk:
            ins_cols.append("parent_id")
            ins_vals.append(str(rng.randrange(1, SEED_PARENTS + 1)))
        sql = (
            "INSERT OR REPLACE INTO %s(%s) VALUES(%s);"
            % (q, ", ".join(sql_ident(c) for c in ins_cols), ", ".join(ins_vals))
        )
    elif pk_cols == ["k"]:
        ins_cols = ["k"]
        ins_vals = [sql_quote("k%d" % key)]
        if "payload" in non_pk:
            ins_cols.append("payload")
            ins_vals.append(sql_quote("adv_%s_%d" % (branch, step)))
        if "n" in non_pk:
            ins_cols.append("n")
            ins_vals.append(str(rng.randrange(1000)))
        sql = (
            "INSERT OR REPLACE INTO %s(%s) VALUES(%s);"
            % (q, ", ".join(sql_ident(c) for c in ins_cols), ", ".join(ins_vals))
        )
    elif pk_cols == ["a", "b"]:
        ins_cols = ["a", "b"]
        ins_vals = [str(key), str(branch_base(branch))]
        if "payload" in non_pk:
            ins_cols.append("payload")
            ins_vals.append(sql_quote("adv_%s_%d" % (branch, step)))
        sql = (
            "INSERT OR REPLACE INTO %s(%s) VALUES(%s);"
            % (q, ", ".join(sql_ident(c) for c in ins_cols), ", ".join(ins_vals))
        )
    else:
        return

    run_sql(
        doltlite,
        db_for_branch(db_path, branch),
        sql,
        "mutate_adv_%s" % branch,
        allowed_errors=(
            "UNIQUE constraint failed",
            "CHECK constraint failed",
            "NOT NULL constraint failed",
            "FOREIGN KEY constraint failed",
            "no such column",
        ),
    )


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
