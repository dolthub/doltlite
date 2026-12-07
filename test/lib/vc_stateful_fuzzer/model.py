from .runner import (
    branch_hash,
    commit_rows,
    query_committed_rows,
    query_list,
    query_revision_rows,
    query_rows,
    query_scalar,
    query_staged_rows,
    schema_objects,
    sql_quote,
)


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
