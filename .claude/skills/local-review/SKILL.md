---
name: local-review
description: The evidence rules and the pre-push loop for Palace Manager. Read this before claiming a test passed, naming a cause, saying a fix works, or saying anything about how older code behaved - and before pushing a branch or opening a PR. Use it whenever you are about to write "the tests pass", "this is the cause", "this fixes it", "this is not a regression" or "ready for review", and when the user asks to run the local review, verify a branch, or get a change ready to push.
---

# Local review

Review on this project happens twice: Greptile and a Claude reviewer run on
every pull request, and a person reads the result. Every round of that costs a
push and a wait. The point of this skill is that the findings you can produce
on the laptop get produced on the laptop, and the ones that need a person get
put to a person while the work is happening rather than a day later.

Mining 260 merged pull requests for what those bots actually flagged gives the
shape of the problem: about 15% of their findings a script can catch, about
79% need judgment but not a human, and about 5% are genuinely a person's call.
The detectors under `scripts/review/` cover the first group. This skill covers
the rest, starting with the rules that make a claim count.

## The evidence rules

These bind you exactly as they bind a human author. They are short because
each one exists for a reason, and the reason is that the claim has been wrong
before.

### 1. A test result counts only if it ran more than zero tests, and you quote the summary line

Not "the tests pass". The line: `43 passed in 12.11s`.

This repository forces `pytest-xdist` through `addopts`, so a mistyped class
or test name does not error — it exits reporting that no tests ran, and that
scrolls past looking like success. Check that the collected count matches what
you asked for.

### 2. A cause counts only after the check that tells it apart from the other candidates

Before that it is a guess, and your write-up says it is a guess. Naming the
alternatives you ruled out, and the one observation that ruled them out, is
the whole of the rule.

### 3. A fix counts only if its test failed on the old code first

The highest-value rule, and the one that is easiest to skip without noticing.
A test written after the fix, run once, seen green, has proved nothing. Run it
against the pre-change tree and watch it fail:

```bash
git stash push -u -m red-before-green
```

```bash
tox -e py312-docker -- --no-cov tests/manager/.../test_thing.py::TestThing::test_the_bug
```

```bash
git stash pop
```

The stash stack is shared with every other worktree and session on this
machine, so stash by name and restore by SHA rather than using bare
`git stash pop` — or set the fix aside as a temporary commit instead, which is
safer. Record the failing summary line in `.review/evidence.md`;
`scripts/review/check_evidence.py` checks that it is there and that the count
is not zero.

### 4. A statement about an older version counts only if someone read the old code

"This is not a regression", "it was already broken", "it has always behaved
this way" — each needs the commit, the release or the `file:line` you read.
Cite it in the same sentence.

## Give the reviewer the evidence, not the conclusion

A reviewer, human or agent, verifies claims; it cannot verify a summary. So
hand over the diff, the test output, the list of every caller of anything you
changed, and what you decided about each. Agent reviewers sound equally
confident when they are right and when they are wrong, and they agree with
each other, so several of them agreeing is not proof of anything.

## The loop

Write `.review/evidence.md` from
`scripts/review/evidence-template.md` as you work — the Cause section before
you write the fix, the Red before green section when you run the test.

Then, before pushing:

```bash
scripts/review/verify_pr.sh
```

That runs pre-commit over the branch's files, the local detectors over the
whole branch diff, mypy, the touched tests, the evidence check, and a local
`/code-review` pass. It is the same class of finding the remote bots produce,
minutes instead of a round trip.

Individual pieces, when you want one:

```bash
scripts/review/verify_pr.sh --only detectors
```

```bash
python3 scripts/review/run_checks.py --staged
```

## What the detectors cover, and what they do not

`scripts/review/` holds seven detectors. Each was derived from something a bot
raised on a merged PR, and each has its own test; the evidence is in
[scripts/review/bot-finding-classification.md](../../../scripts/review/bot-finding-classification.md).
They catch missing type hints on new tests, scenario-named test classes,
unexplained local imports, mutable constants, broken or forked alembic
revision chains, undocumented new public functions, and new modules with no
companion test.

They do not catch the four in five findings that need judgment. Before you
call a branch ready, go through these yourself, because the bots will:

- **Every caller of anything you changed.** Read them. This is the single
  largest category of real defect in the mined corpus.
- **Could each new test actually fail?** A test that patches the thing it is
  meant to pin passes whatever the code does.
- **Do the comments and docstrings still describe the code?** Stale prose was
  the single most common judgment finding — 63 of 382. Check the PR
  description too; it becomes the merge commit body.
- **Exception scope.** Does the `except` cover the call that actually raises?
  Does it cover `SQLAlchemyError` as well as `BasePalaceException`?
- **Transaction and commit ordering.** Is a Celery task queued before the
  transaction that justifies it commits?
- **Logging.** Does any new log line carry a patron identifier, a SAML
  subject or OIDC claims?

## What stays with a person

Do not decide these yourself. Put them in the PR description as open
questions, named, so a reviewer answers them:

- whether a risk is acceptable for this release;
- whether a migration is safe against the previous release — this project runs
  migrations online, and a release's database must work with N-1 code;
- whether this change has to ship together with another PR;
- product and policy calls;
- anything reaching production.

## When something gets past the local pass

If a bot or a reviewer raises something `verify_pr.sh` should have caught, do
exactly one of two things, and nothing more:

- add one line to the judgment list above, or
- add one detector under `scripts/review/`, with its own test and a pointer to
  the real finding it would have caught.

A new detector needs at least one real case. Detectors that never fire, or
fire wrongly, get deleted — a check that cries wolf teaches people to ignore
red.
