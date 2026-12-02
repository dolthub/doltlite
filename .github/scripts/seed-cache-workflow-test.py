# Two invariants about workflows that nothing watches.
#
# A seeded cache is only seeded when it is cold, so a seed job that is given
# less time than the work it warms passes every run that finds a warm cache and
# times out on exactly the runs that matter. Nothing downstream fails: PR CI
# just quietly rebuilds from scratch forever. So each seed job must carry at
# least the budget CI already gives the same work.
#
# And a scheduled workflow that fails reports nothing by itself. Every
# scheduled workflow therefore has to cut an issue somehow.

import re
from pathlib import Path

repo = Path(__file__).resolve().parents[2]
workflows = repo / '.github/workflows'
checks = 0


def timeout_budget(value):
    if re.fullmatch(r'\d+', value):
        return int(value)
    conditional = re.fullmatch(
        r"\$\{\{\s*inputs\.platform\s*==\s*'[^']+'\s*&&\s*(\d+)\s*\|\|\s*(\d+)\s*\}\}",
        value)
    if conditional:
        return max(int(limit) for limit in conditional.groups())
    return None


def jobs(name):
    """Map job id -> (body, maximum timeout or None) for one workflow."""
    text = (workflows / name).read_text()
    start = re.search(r'^jobs:[ \t]*$', text, re.M)
    assert start, f'{name}: no jobs block'
    parts = re.split(r'^  ([A-Za-z0-9_-]+):[ \t]*$', text[start.end():], flags=re.M)
    found = {}
    for job, body in zip(parts[1::2], parts[2::2]):
        limit = re.search(r'^    timeout-minutes:[ \t]*([^\n]+)$', body, re.M)
        found[job] = (body, timeout_budget(limit[1].strip()) if limit else None)
    assert found, f'{name}: parsed no jobs'
    return found


# Work a seed job warms -> the CI job that already budgets for it. A seed job
# that warms several caches serially needs the sum, counted per occurrence.
REFERENCE = {
    'uses: ./.github/actions/development-debug-build': ('compile-checks.yml', 'development-builds'),
    'uses: ./.github/actions/compatibility-cache': ('ci-build.yml', 'compat-build'),
    'uses: ./.github/actions/sqllogictest-cache': ('ci-build.yml', 'sqllogictest-build'),
    'build-optimized-benchmark.sh': ('ci-build.yml', 'benchmark-build'),
    'macos-package-tests.sh': ('platform-test.yml', 'build-and-test'),
    'uses: ./.github/actions/macos-build-cache': ('macos-build.yml', 'checked'),
}


def seed_budgets():
    global checks
    seed = jobs('seed-ci-caches.yml')
    budgeted = 0
    for job, (body, limit) in seed.items():
        needed = 0
        for marker, (workflow, reference) in REFERENCE.items():
            count = body.count(marker)
            if not count:
                continue
            budget = jobs(workflow)[reference][1]
            assert budget, f'{workflow}:{reference} has no timeout to compare against'
            needed += budget * count
        if not needed:
            continue
        assert limit, f'seed job {job} warms a cache but sets no timeout-minutes'
        assert limit >= needed, (
            f'seed job {job} has {limit} minutes for work CI budgets {needed} '
            f'minutes for; it will time out whenever the cache is actually cold')
        budgeted += 1
        checks += 1
    assert budgeted >= 2, f'expected several seed jobs to warm caches, found {budgeted}'
    # The mapping is only worth anything if every marker still appears.
    for marker, (workflow, reference) in REFERENCE.items():
        assert any(marker in body for body, _ in seed.values()), \
            f'no seed job warms {marker}; drop it from REFERENCE or restore the seeding'
        assert reference in jobs(workflow), f'{workflow} no longer defines {reference}'
        checks += 1


# Cuts issues with `gh issue create` rather than the shared action.
REPORTS_DIRECTLY = {'sqlite-upstream-drift.yml'}
# Ratchet: scheduled workflows that still report nothing when they fail. Empty
# this set, never add to it.
KNOWN_SILENT = set()


def scheduled_workflows_report():
    global checks
    scheduled = 0
    for path in sorted(workflows.glob('*.yml')):
        text = path.read_text()
        if not re.search(r'^  schedule:[ \t]*$', text, re.M):
            continue
        scheduled += 1
        if path.name in KNOWN_SILENT:
            assert 'report-failure-issue' not in text, \
                f'{path.name} reports failures now; remove it from KNOWN_SILENT'
            continue
        reporter = ('report-failure-issue' in text or
                    (path.name in REPORTS_DIRECTLY and 'gh issue create' in text))
        assert reporter, (
            f'{path.name} runs on a schedule but reports nothing when it fails')
        checks += 1
    assert scheduled >= 6, f'expected the scheduled workflows, found {scheduled}'


# A watchdog only fires while its own run survives; a whole-run cancellation
# kills it along with everything else. So a watchdog is only half the story:
# the weekly heartbeat has to audit that workflow from outside as well.
def heartbeat_covers_every_watchdog():
    global checks
    text = (workflows / 'nightly-heartbeat.yml').read_text()
    listed = re.search(r'^        for wf in ([^;]+); do', text, re.M)
    assert listed, 'nightly-heartbeat no longer lists the workflows it audits'
    audited = set(listed[1].split())
    covered = 0
    for path in sorted(workflows.glob('*.yml')):
        body = path.read_text()
        if not re.search(r'^  schedule:[ \t]*$', body, re.M):
            continue
        if not re.search(r'^  watchdog:[ \t]*$', body, re.M):
            continue
        assert path.stem in audited, (
            f'{path.name} has a watchdog but nightly-heartbeat does not audit it; '
            f'a whole-run cancellation would kill the watchdog and report nothing')
        covered += 1
        checks += 1
    assert covered >= 5, f'expected the watchdog workflows, found {covered}'


def watchdog_arms_on_every_bad_end():
    global checks
    seed = jobs('seed-ci-caches.yml')
    assert 'watchdog' in seed, 'seed-ci-caches has no watchdog job'
    body, _ = seed['watchdog']
    assert re.search(r'^    if:.*failure\(\).*cancelled\(\)', body, re.M), \
        'the seed watchdog must arm on failure() and cancelled()'
    assert 'issues: write' in body, 'the seed watchdog cannot open an issue'
    assert 'uses: ./.github/actions/report-failure-issue' in body
    needed = re.search(r'^    needs:[ \t]*\[([^\]]*)\]', body, re.M)
    assert needed, 'the seed watchdog does not declare what it watches'
    watched = {name.strip() for name in needed[1].split(',')}
    working = {job for job, (text, _) in seed.items()
               if job != 'watchdog' and any(m in text for m in REFERENCE)}
    assert working <= watched, \
        f'seed jobs not watched by the watchdog: {sorted(working - watched)}'
    checks += 1


def macos_watchdog_reports_failures():
    global checks
    nightly = jobs('nightly-macos.yml')
    watchdog, _ = nightly['watchdog']
    needed = re.search(r'^    needs:[ \t]*\[([^\]]*)\]', watchdog, re.M)
    assert needed, 'the macOS watchdog does not declare what it watches'
    assert {job.strip() for job in needed[1].split(',')} == set(nightly) - {'watchdog'}
    assert "if: failure() || (github.event_name == 'schedule' && cancelled())" in watchdog
    assert 'issues: write' in watchdog
    assert 'uses: ./.github/actions/report-failure-issue' in watchdog
    assert 'label: nightly-macos' in watchdog
    checks += 1


# A cache saved on a pull request ref is invisible to every other pull request.
# These two have no build to key on, so the only copy PRs can share is the one
# seeded on the default branch, and it has to land under the key PRs ask for.
def shared_caches_are_seeded():
    global checks
    seed = jobs('seed-ci-caches.yml')
    key = re.compile(r'^        key: (playwright-.+)$', re.M)
    consumer = (workflows / 'test-embeddings.yml').read_text()
    used = key.search(consumer)
    assert used, 'test-embeddings no longer restores a Playwright cache'
    assert key.search(seed['playwright'][0])[1] == used[1], \
        'the seeded Playwright cache key differs from the one PR CI restores'
    step = consumer[:used.start()].rsplit('- uses: ', 1)[1].split('\n', 1)[0]
    assert step == 'actions/cache/restore@v4', \
        'PR CI must only restore the Playwright cache; a PR-saved copy is per-PR'
    checks += 1

    def packages(text, where):
        lines = text.split('\n')
        at = next((i for i, line in enumerate(lines)
                   if line.lstrip().startswith('install: ')), None)
        assert at is not None, f'{where} no longer installs MSYS2 packages'
        indent = len(lines[at]) - len(lines[at].lstrip())
        words = lines[at].split('install: ', 1)[1].split()
        for line in lines[at + 1:]:
            if not line.strip() or len(line) - len(line.lstrip()) <= indent:
                break
            words += line.split()
        return ' '.join(words)

    seeded = packages(seed['msys2-packages'][0], 'the seed job')
    lists = {packages((repo / '.github' / path).read_text(), path)
             for path in ('workflows/platform-test.yml', 'workflows/windows-suites.yml',
                          'actions/checked-build/action.yml')}
    assert lists == {seeded}, \
        f'the seeded MSYS2 package list must match PR CI exactly: {sorted(lists)} vs {seeded}'
    checks += 1


for value, expected in (
    ('45', 45),
    ("${{ inputs.platform == 'windows' && 30 || 45 }}", 45),
    ("${{ inputs.platform == 'macos' && 45 || 30 }}", 45),
    ('${{ inputs.timeout }}', None),
    ("${{ inputs.platform == 'windows' && 30 || inputs.timeout }}", None),
):
    assert timeout_budget(value) == expected, value
    checks += 1

seed_budgets()
scheduled_workflows_report()
heartbeat_covers_every_watchdog()
watchdog_arms_on_every_bad_end()
macos_watchdog_reports_failures()
shared_caches_are_seeded()
print(f'Seed cache budgets and scheduled-workflow reporting: {checks} checks passed')
