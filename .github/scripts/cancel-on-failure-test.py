import re
from pathlib import Path

workflows = Path(__file__).resolve().parents[1] / 'workflows'
STEP = '''- name: Cancel the rest of the run
  if: failure() && github.event_name == 'pull_request'
  shell: bash
  env:
    GH_TOKEN: ${{ github.token }}
  run: gh run cancel "$GITHUB_RUN_ID" -R "$GITHUB_REPOSITORY" || true'''
# Only jobs that fail deterministically cancel the run: a build, compile or
# lint failure. A test job can flake, and cancelling on it would turn a
# one-job rerun into a rerun of everything it cancelled.
CANCELLING = {'ci-build.yml', 'checked-build.yml', 'compile-checks.yml', 'ubuntu-test.yml'}


def jobs(name):
    text = (workflows / name).read_text()
    body = text.split('\njobs:\n', 1)[1]
    parts = re.split(r'^  ([A-Za-z0-9_-]+):[ \t]*\n', body, flags=re.MULTILINE)
    return text, dict(zip(parts[1::2], parts[2::2]))


seen, pending, cancelling, others = set(), ['pr-ci.yml'], 0, 0
while pending:
    name = pending.pop()
    if name in seen:
        continue
    seen.add(name)
    text, defined = jobs(name)
    pending += re.findall(r'uses: \./\.github/workflows/([\w.-]+)', text)
    for job, body in defined.items():
        if '    steps:\n' not in body:
            continue
        steps = body.split('    steps:\n', 1)[1]
        code = [line for line in steps.splitlines()
                if line.strip() and not re.match(r'  #', line)]
        tail = code[-len(STEP.splitlines()):]
        pad = len(tail[0]) - len(tail[0].lstrip())
        ends = [line[pad:] for line in tail] == STEP.splitlines()
        if name in CANCELLING:
            assert ends, f'{name}: job {job} must end by cancelling the run on failure'
            cancelling += 1
        else:
            assert 'gh run cancel' not in body, f'{name}: test job {job} must not cancel the run'
            others += 1
assert CANCELLING <= seen, CANCELLING - seen
assert 'actions: write' in (workflows / 'pr-ci.yml').read_text(), 'PR token cannot cancel runs'
print(f'Cancel on failure: {cancelling} cancelling jobs, {others} others')
