from .model import (
    clean_state,
    expect_one_of,
    new_branch_state,
    state_of,
    sync_vc_result,
)
from .runner import (
    MERGE_ROLLED_BACK,
    branch_base,
    branch_hash,
    commit_rows,
    db_for_branch,
    query_committed_rows,
    query_revision_rows,
    query_rows,
    query_scalar,
    query_schema,
    run_script,
    run_sql,
    sql_quote,
    status_counts,
)
from .schema import flex_data_columns
from .verify import assert_rows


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
