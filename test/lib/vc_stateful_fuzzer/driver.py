import os
import random
import shutil
import sys
import tempfile
import time

from .branch_ops import (
    add_branch,
    checkout_branch,
    clean_untracked,
    commit_branch,
    commit_flagged,
    connect_branch,
    copy_branch,
    create_branch,
    create_tag,
    delete_branch,
    delete_tag,
    detached_revision,
    readonly_reset,
    rename_branch,
    reset_branch,
    reset_to_ref,
    temp_shadow,
    transaction_branch,
    workspace_write,
    wrap_vc_rollback,
)
from .merge_ops import (
    cherry_pick_branch,
    merge_and_resolve,
    merge_branch,
    rebase_branch,
    remote_operation,
    reset_remote_config,
    revert_branch,
)
from .model import new_branch_state
from .runner import (
    db_for_branch,
    query_list,
    query_revision_rows,
    query_rows,
    resolve_engine,
    run_sql,
)
from .schema import (
    SHAPE_TABLES,
    mutate_adversarial,
    mutate_branch,
    mutate_flex,
    mutate_related,
    mutate_schema,
    mutate_schema_objects,
    mutate_shapes,
    mutate_vtabs,
    setup_repo,
)
from .verify import (
    assert_dynamic_vtabs,
    assert_generated_columns,
    assert_hash_shape,
    assert_patch_and_dump,
    assert_refs,
    assert_reindex_preserves_answers,
    assert_rows,
    check_invariants,
)

OPERATIONS = (
    ["mutate"] * 4
    + ["mutate_related"] * 3
    + ["mutate_vtabs"] * 2
    + ["mutate_shapes"] * 3
    + ["mutate_flex"] * 2
    + ["mutate_adversarial"] * 2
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


def _run_self_checks(doltlite, flags, setup_db):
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


def _dispatch_operation(op, doltlite, db_path, remote_path, branch, branches,
                        tags, pushed, model, rng, step, counters):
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
    elif op == "mutate_adversarial":
        mutate_adversarial(doltlite, db_path, branch, rng, step)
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
            doltlite, db_path, branch, model, step, op[len("transaction_"):],
        )
    elif op == "reset_soft":
        reset_branch(doltlite, db_path, branch, model, False)
    elif op == "reset_hard":
        reset_branch(doltlite, db_path, branch, model, True)
    elif op in ("branch_create", "checkout_new") and len(branches) < 10:
        name = "b%d" % counters["next_branch"]
        counters["next_branch"] += 1
        create_branch(
            doltlite, db_path, branches, model, rng, name, op == "checkout_new",
        )
    elif op == "branch_copy" and len(branches) < 10:
        name = "b%d" % counters["next_branch"]
        counters["next_branch"] += 1
        copy_branch(doltlite, db_path, branches, model, rng, name)
    elif op == "branch_rename":
        name = "b%d" % counters["next_branch"]
        if rename_branch(doltlite, db_path, branches, model, rng, name):
            counters["next_branch"] += 1
    elif op == "branch_delete":
        delete_branch(doltlite, db_path, branches, model, rng)
    elif op == "checkout":
        checkout_branch(doltlite, db_path, branches, model, rng, step)
    elif op == "connect_branch":
        connect_branch(doltlite, db_path, branches, model, rng, step)
    elif op == "tag_create":
        create_tag(doltlite, db_path, branch, tags, "tag%d" % counters["next_tag"])
        counters["next_tag"] += 1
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


def _finalize_run(doltlite, db_path, branches, tags, model, step, op_counts):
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


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    flags = [a for a in sys.argv[1:] if a.startswith("--")]
    doltlite = resolve_engine(args[0] if args else "./doltlite")
    setup_db = args[1] if len(args) > 1 else None
    if "--no-adversarial-tables" in flags:
        os.environ["DOLTLITE_VC_STATEFUL_ADVERSARIAL_TABLES"] = "0"
    elif "--adversarial-tables" in flags:
        os.environ["DOLTLITE_VC_STATEFUL_ADVERSARIAL_TABLES"] = "1"
    if ("--setup-check" in flags or "--reset-staged-check" in flags
            or "--commit-flag-staged-check" in flags):
        return _run_self_checks(doltlite, flags, setup_db)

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
    counters = {"next_branch": 1, "next_tag": 1}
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
            _dispatch_operation(
                op, doltlite, db_path, remote_path, branch, branches,
                tags, pushed, model, rng, step, counters,
            )
            check_invariants(doltlite, db_path, branches, tags, model, rng)
            if step % 30 == 0:
                assert_patch_and_dump(doltlite, db_path, branches, rng, tmp, step)
            if step % 25 == 0:
                print(
                    "  steps=%d branches=%d operations=%d"
                    % (step, len(branches), len(op_counts)),
                    flush=True,
                )

        _finalize_run(doltlite, db_path, branches, tags, model, step, op_counts)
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
