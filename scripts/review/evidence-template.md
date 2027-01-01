# Evidence

Copy this to `.review/evidence.md` on your branch and fill it in as you work,
not afterwards. `scripts/review/check_evidence.py` reads it, and
`scripts/review/verify_pr.sh` runs that check before you push.

The point is not paperwork. Each section exists because a claim without it has
been wrong before: a cause named before anything ruled out the alternatives, a
test that could not have failed, a "this isn't new" that nobody had checked.

## Cause

What is actually wrong, in one or two sentences.

**The check that told it apart.** The other explanations you considered, and
the one observation that distinguished them. If you have not run that check
yet, say so here in plain words — "this is still a guess" is a legitimate
entry, and it is far more useful than a confident wrong answer.

## Red before green

The test for the fix, run against the tree *before* the fix.

```console
$ git stash push -u -m red-before-green
$ tox -e py312-docker -- --no-cov tests/manager/.../test_thing.py::TestThing::test_the_bug
...
1 failed, 42 passed in 12.34s
$ git stash pop
```

Paste the real summary line. A run that collected zero tests is not a result —
this repository forces `pytest-xdist`, so a mistyped node id exits with "no
tests ran" rather than an error, and that reads like success if you are not
looking.

## Green

The same test after the fix, with its summary line.

```console
$ tox -e py312-docker -- --no-cov tests/manager/.../test_thing.py
43 passed in 12.11s
```

## Paths touched

Every call site of anything you changed, and what you did about each one.
List them; do not summarise them.

- `path/to/caller.py:123` — unaffected, passes the same argument
- `path/to/other.py:45` — updated

## What a person still has to decide

The calls this branch does not make for anyone. Leave the section empty if
there are none, but think before you do.

- Is the risk acceptable for this release?
- Does the migration work against the previous release (N-1)?
- Does this need to ship with another PR?
