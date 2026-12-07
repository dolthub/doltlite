from .branch_ops import commit_branch
from .model import (
    clean_state,
    expect_one_of,
    merge_prediction,
    merge_prediction_state,
    rebase_prediction,
    state_of,
    sync_vc_result,
    three_way,
)
from .runner import (
    MERGE_ROLLED_BACK,
    branch_hash,
    commit_rows,
    db_for_branch,
    query_rows,
    query_scalar,
    refused,
    run_script,
    run_sql,
    schema_objects,
    sql_quote,
    status_counts,
)
from .verify import assert_rows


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
            if kind == 1:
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


def _pull_modeled_branch(doltlite, db_path, branch, model, pushed, rng, sql, label):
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
        _pull_modeled_branch(doltlite, db_path, branch, model, pushed, rng, sql, label)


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
