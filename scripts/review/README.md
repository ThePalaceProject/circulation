# The local review harness

Review iteration used to mean a push and a wait. This runs the same class of
checks on the laptop, against the branch diff, in minutes.

```bash
scripts/review/verify_pr.sh
```

That is the whole interface. It runs, in order: pre-commit over the branch's
files, the detectors over the whole branch diff, mypy, the tests the branch
touches, the evidence check, and a local `/code-review` pass.

## The pieces

| File | What it is |
|---|---|
| `verify_pr.sh` | the single pre-push entry point |
| `run_checks.py` | runs every detector over one diff, and applies the rigor floor |
| `_checklib.py` | diff parsing, the critical-path list, the rigor floor |
| `check_*.py` | the detectors; each takes `--diff`/`--staged`, `--quiet` |
| `evidence-template.md` | copy to `.review/evidence.md` on your branch |

Each detector runs on its own, too:

```bash
python3 scripts/review/check_test_annotations.py --staged
```

```bash
git diff upstream/main... | python3 scripts/review/check_alembic_revision.py
```

## How hard it pushes back

`run_checks.py` sizes the change before deciding whether a finding stops a
commit. A one-line fix is not held up by a style gate; a migration is.

| The change | What a finding does |
|---|---|
| touches a critical path | stops the commit, however small |
| adds ≥ 10 lines of production code | stops the commit |
| anything smaller | is printed, and does not stop |
| is a merge | is printed, and does not stop |

Critical paths are listed in `CRITICAL_PATH_RE` in `_checklib.py`:
`alembic/versions/`, the admin controllers, patron authentication, the
circulation API and loan controller, the search index and its Celery task, and
the SQLAlchemy models. Each was chosen because the mined corpus holds at least
one P1 finding under it. The merge demotion is deliberate — integrating a
branch that was already reviewed should not re-litigate its contents.

## Running it on commit

The detectors are wired into `.pre-commit-config.yaml` as the `local-review`
hook, so an ordinary `git commit` runs them against the staged diff. In an
emergency, `git commit --no-verify` bypasses them; say why in the commit body.

## Adding a detector

Two rules, and they are not negotiable:

1. It needs at least one real finding from a merged PR that it would have
   caught. Write that PR number into the module docstring. The evidence
   corpus is in
   [`bot-finding-classification.md`](bot-finding-classification.md).
2. It needs its own test under `tests/review_harness/`, including at least one
   case it must *not* flag.

Detectors that never fire, or fire wrongly, get deleted. A check that cries
wolf teaches people to ignore red.

Run the detector tests with no database and no docker:

```bash
.venv/bin/python -m pytest tests/review_harness/ --no-cov
```

## What this cannot do for you

About four findings in five from the remote bots need judgment rather than
pattern matching, and about one in twenty needs a person. The detectors cover
neither. `.claude/skills/local-review/SKILL.md` carries the evidence rules and
the judgment checklist that do.
