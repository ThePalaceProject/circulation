# Project: Palace Manager

## Project Description

Palace Manager is a backend service that powers digital library systems.
It enables library patrons to discover, borrow, hold, return, and consume
digital content including audiobooks, e-books, and other digital media
through mobile and web applications.

## Tech Stack

**Core Framework:**

- Python 3.12+
- Flask

**Data & Storage:**
- PostgreSQL
- Redis
- OpenSearch
- SQLAlchemy
  - alembic (database migrations)
- Pydantic

**Background Processing:**
- Celery

**Development & Testing:**
- pytest, tox
- uv (package management)
- pre-commit (linting/formatting)
- mypy (type checking)

## Code Conventions

- Pre-commit for linting/formatting code
- uv for package management
- `pyproject.toml` for project configuration
- Doc comments use reStructuredText style
- Type hint all code with mypy validation
- Follow existing naming conventions and patterns
- Use f-strings for string formatting
- Whenever possible, you should do imports at the top of the file.
  If you need to do a local import, please add a comment explaining why.
- Instead of using generic exceptions. All the exceptions we raise should be subclasses of BasePalaceException, defined
  in src/palace/manager/core/exceptions.py. There are some Palace versions of common exceptions defined in that file like
  `PalaceValueError` or `PalaceTypeError`.
- Whenever possible use immutable datastructures for global and class constants.
- Whenever creating an alembic revision, always use `alembic revision` to create the revision file with the
  upgrade/downgrade stubs.
- When creating immutable dictionaries, use `frozendict` unless directed otherwise.
- In application code, never call another module's private (`_`-prefixed) function. If it is needed outside
  the module that defines it, make it public, so the source makes clear that it may be used elsewhere. Tests
  may import a private helper directly in order to exercise it.
- Use US spelling in code, comments, docstrings, commit messages, and PR text ("behavior", not "behaviour").

## Project Structure

This repository is a [`uv` workspace](https://docs.astral.sh/uv/concepts/projects/workspaces/). The main
`palace-manager` application is at the repo root; reusable namespace packages live under `/packages`.

- `/src/palace/manager` - Main application source code (`palace-manager`)
  - `/api` - REST API endpoints for mobile applications
    - `/admin` - Administrative API endpoints for the web dashboard
  - `/celery` - Background worker processes and task definitions
  - `/core` - Legacy miscellaneous components (**deprecated - no new code**)
    - Exception: `/core/classifier` is the active home of classification logic (the BISAC
      rulesets, keyword matching, `WorkClassifier`; the code tables they load live in
      `/resources/classifier`). It has no replacement elsewhere in the tree, so
      classification changes belong here.
  - `/customlists` - CLI tools for managing custom book collections
  - `/data_layer` - Pydantic models for content import and validation
  - `/feed` - OPDS (Open Publication Distribution System) feed generation
  - `/integration` - Third-party service integrations and content provider APIs
  - `/scripts` - Legacy CLI utilities (**deprecated - put new background tasks in `/celery/tasks`**)
    - The package is deprecated for *logic*, not for entry points. A thin `Script` subclass
      (here, or alongside its integration under `/integration`) plus a `bin/` wrapper is
      still a supported way to run something on demand, and is still the expected pattern
      for dispatching a Celery task by hand. There is no replacement framework:
      `palace-startup-task` is the only console script the project ships, and it resolves
      into this package.
    - "Background tasks" here means *asynchronous Celery tasks*: dispatched to a worker and
      run out of band, with no caller waiting on the result. It does not mean `asyncio`. A
      command that reports to the operator's terminal is not that and cannot become a Celery
      task, because its output would land in the worker logs. Those keep doing their work
      synchronously here: see `informational.py` and `configuration.py`, behind the
      wrappers in `bin/informational/` and `bin/configuration/`.
  - `/search` - OpenSearch integration and indexing logic
  - `/service` - Dependency injection container and service layer
  - `/sqlalchemy` - Database models and schema definitions
  - `/util` - Reusable utility functions and helpers
- `/packages` - Workspace member packages (each is independently buildable/publishable)
  - `/palace-util` - Shared utilities under the `palace.util` namespace: exceptions
    (`BasePalaceException`, `PalaceValueError`, `PalaceTypeError`), datetime helpers, and the full
    logging toolkit. Import from `palace.util.*` directly.
  - `/palace-opds` - Pydantic models for the OPDS / Readium specifications (OPDS 2.0, RWPM, ODL,
    LCP, Authentication for OPDS, Palace extensions) under the `palace.opds` namespace. Import
    from `palace.opds.*` directly. Depends on `palace-util`; depends on no other Palace package.
- `/tests` - Test files for the whole repository (both `palace-manager` and workspace-member packages)
  - `/files` - Test fixture files
  - `/fixtures` - pytest fixtures shared across test functions
  - `/manager` - pytest test files for `palace-manager` (should mirror `src/palace/manager` structure)
  - `/migration` - Database migration tests
  - `/mocks` - Test mocks (**being phased out - avoid in new code**)
  - `/palace_opds` - pytest test files for the `palace-opds` workspace package
  - `/palace_util` - pytest test files for the `palace-util` workspace package
- Workspace-member tests live under the root `tests/<package_name>/` rather than
  `packages/<name>/tests/` so they share the repo's pytest fixtures and conftest plugins and
  tooling (mypy, coverage, `testpaths`) has a single tests tree to reason about. When adding a
  new workspace package, create its test tree as `tests/<package_name>/` alongside the others.

## Architecture Overview

Palace Manager follows a service-oriented architecture with:

- API layer handling HTTP requests
- Service layer containing business logic
- Data layer managing database operations
- Background workers processing async tasks

## Development Workflow

### Running Tests

```bash
# Run all tests
tox -e py312-docker

# Run specific test file
tox -e py312-docker -- path/to/test_file.py

# Run with coverage
tox -e py312-docker -- --cov --cov-report=xml path/to/test_file.py
```

### Type Checking

```bash
mypy
```

### Database Migrations

To generate a new migration manually, use the following command:

```bash
alembic revision -m "Migration message"
```

To autogenerate a migration based on model changes:

```bash
SIMPLIFIED_PRODUCTION_DATABASE="postgresql://palace:test@localhost:5432/circ" \
  alembic revision --autogenerate -m "Migration message"
```

After creating a migration, the content of the migration file should be reviewed and adjusted as necessary. The
autogenerated comments should be removed, and any complex changes should be explained in comments.

#### Online migrations (backwards compatibility)

Migrations are run **online**, while the current version of the application is still serving traffic. The
convention is that a release's database must work with version **N-1** of the code (the previous release).
This lets a migration run while the still-running (previous-version) webservers continue to function.

The practical consequence: a schema object (table, column, etc.) can only be dropped **one release after** the
code stops using it. Removing a schema object is therefore a two-step process across two releases:

1. **Release 1:** Stop using the object in the code, but leave it in the schema. No drop migration yet.
2. **Release 2:** Drop the object in a migration, now that no running code (current or N-1) references it.

**"Stop using" an ORM column means stopping both reads _and_ writes.** SQLAlchemy eagerly includes every
mapped column in its default `SELECT`, and eagerly emits any column that has a Python-side `default=` in every
`INSERT`. So leaving a column mapped — even when no application code reads or assigns it — does **not** stop
using it, and a later drop will break the still-running previous release. To fully stop using a column in
release 1, before dropping it in release 2:

- **Reads:** mark the column `deferred()` so it is excluded from the default `SELECT`. Note that
  `deferred()` alone is not always sufficient:
  - `Query.count()` wraps its source in `SELECT count(*) FROM (<source>)`, and that inner subquery re-selects
    every mapped column, deferred ones included.
- **Writes:** remove any Python-side `default=`. If the column is `NOT NULL`, removing the Python default
  alone makes inserts fail the not-null constraint (SQLAlchemy sends no value and the database has none), so
  first move the default into the database with a `server_default`. A **nullable** column with no default
  is already omitted from `INSERT`s, so it needs no write-side change.

Both the read-side (`deferred`) and write-side (`server_default`) changes are backwards-compatible, so they
belong together in **release 1**; the drop is **release 2**.

**To drop a whole table, divide the work at the relationship, not at the model.** A table is more
difficult to stop using than the column rules above show. There are two reasons.

- **A `relationship()` is a read.** SQLAlchemy reads a relationship when you delete its parent. It does
  this to cascade the delete (`mapper.cascade_iterator`), or to set the child foreign key to null
  (`dependency.presort_deletes`). A mapped `Parent.children` thus does not stop the use of the child table,
  even if no application code uses the attribute. Each `session.delete(parent)` continues to do a SELECT on
  the child table. In release 1, delete the `relationship()` definitions and the related `back_populates`
  definitions. It is not enough to remove the code that used them.
- **A new schema comes from the models, not from the migrations.**
  `InstanceInitializationScript.initialize_database_schema` calls `SessionManager.initialize_schema`
  (`metadata.create_all`) and then sets the alembic head. If you delete the model class, the table is thus
  absent from each new database immediately. The migrations do not change this. The backwards-compatibility
  test makes its "current" schema in the same way.

These two reasons put the release boundary between the relationship and the model:

1. **Release 1:** Delete the relationships and their `back_populates`. Delete the tests of the model.
   **Keep the model class**, so that the table stays in new schemas.
2. **Release 2:** Delete the model class. Drop the table in a migration.

Do not divide the work at the model. If release 1 deletes the class and release 2 drops the table, the
procedure fails: release 1 removes the table from new installations, but N-1 continues to map the
relationships.

In release 1, three conditions are easy to miss:

- **If you delete the relationship, parent deletes can fail.** The relationship did the cascade, or it set
  the child foreign key to null. When the relationship is gone, only the database rules apply. If the child
  foreign key has no `ON DELETE` clause, the database does not permit the parent delete while rows stay in
  the child table. A foreign key that has an `ON DELETE CASCADE` clause needs no correction. For the other
  foreign keys, do one of these two procedures:
  - Add an `ON DELETE` clause to the foreign key.
  - Make the table empty in the release-1 migration.
- **To make the table empty, use `DELETE` and not `TRUNCATE`.** The release-1 migration runs while N-1
  continues to operate, and N-1 continues to map the relationship. N-1 thus does a SELECT on the child
  table at each parent delete. `TRUNCATE` gets an `ACCESS EXCLUSIVE` lock, which is not compatible with
  those reads. A `TRUNCATE` that waits for the lock also stops all later queries on that table. A `DELETE`
  gets only a `ROW EXCLUSIVE` lock and does not stop those reads. The WAL volume and the dead rows are not
  important, because release 2 drops the table.
  - If the table is too large for one `DELETE`, set a short `lock_timeout` before the `TRUNCATE`
    (`op.execute("SET lock_timeout = '2s'")`). A lock conflict then stops the migration quickly, but does
    not stop traffic.
- **Delete the tests of the model in release 1.** The backwards-compatibility test runs the N-1 *test
  suite* against the new schema. Tests that make rows in the table thus fail in release 2, although no
  application code fails.

The same constraint applies in reverse when adding required schema: a new non-nullable column must first be
added as nullable, or with a **server default** so the database fills it in for rows written by N-1 code (which
does not yet know about the column). Never write a single migration that both adds a not-yet-used column as
`NOT NULL` with no default and depends on the new code to populate it — N-1 inserts would fail.

**Workflow — two stacked PRs.** When a change requires this two-release split, open both PRs at the same time so
the removal isn't forgotten later:

1. The **first PR** (release 1 — stop using the object, or add the column as nullable/with a server default) is
   reviewed and merged normally.
2. The **second PR** (release 2 — drop the object, or tighten the column to `NOT NULL`) is stacked on the first.
   It is reviewed but left in **draft**, and only merged after the release containing the first PR has gone out.

Pushing both PRs up front is deliberate: it makes the follow-up cleanup visible and prevents the second step from
being lost.

**Verifying backwards compatibility.** CI runs a `Backwards compatibility test`
(`docker/ci/test_backwards_compatibility.sh`): it builds the schema from the current code, then runs the **latest**
**published release's** database test suite (`pytest -m db`, external-schema mode) against it. A failure there means
the migration would break the still-running previous release. It most often means a release-1 "stop using" change
did not actually stop using the object — a lingering read or write slipped past the rules above.

Because that gate tests against a *published release*, it can only catch such a mistake **after** release-1 has
shipped — a full release cycle after the bug was written. To get the same signal locally, pass a **git**
**ref** to the script; it then builds both sides from git (previous side from the ref, current side from your working
tree) instead of pulling a release:

```bash
# Prove that <release-1 commit> still works against the schema in your working tree
# (e.g. the stacked release-2 drop). Green here means the "stop using" change is real.
./docker/ci/test_backwards_compatibility.sh <release-1-commit-or-HEAD~1>
```

**Run this before you open the PR, not after it merges.** Check out the release-2 drop in your working tree, point the
script at the release-1 commit, and confirm it passes.

#### Data-shape migrations

A change to how a value is parsed, normalized, or stored — not just the schema — can orphan rows written by
older code. Before changing a parser, normalizer, or identifier format:

- Identify what the old code wrote and whether it can still be found after the change. (Example: a
  `urn:issn:0317-8471` identifier that used to parse as type `URI` with the full URN as its value, and now
  parses as type `ISSN` with value `0317-8471`. Rows in the old shape become unreachable.)
- Write a data migration that converts existing rows, or explain in the PR description why none is possible.
- **Querying our own environments is not sufficient evidence that no such rows exist.** Palace Manager is open
  source and is run by other organizations whose data we cannot see. "Zero rows in our environments" is a
  reason to expect the migration to be cheap, not a reason to skip it.
- Retain a startup task in later releases so operators who skip a release still receive its repair. Remove
  one only under a ticket (the `TODO: Remove … (PP-NNNN)` pattern in `startup_tasks/`), and note the removal
  in the release notes so operators upgrading from before it know to apply the repair by hand. Pair a repair
  with a re-runnable script when it may need to run again after failure or an overwrite by old code.
- Migrations run while the previous release is still serving (see *Online migrations* above). Consider
  whether still-running N-1 code could overwrite the migrated values, and say so in the PR description.

## Contributing Guidelines

- All new features require corresponding tests
- Maintain test coverage above existing levels
- Follow existing naming conventions
- Update documentation for public APIs
- Any new code should have a companion test file
- Branches should be created with the following prefixes:
  - `feature/` for new features
    - When creating a PR for a feature branch, add the `feature` label to the PR
  - `bugfix/` for bug fixes
    - When creating a PR for a bugfix branch, add the `bug` label to the PR
  - `chore/` for cleanup, refactors, or non-functional changes
    - Do not add any labels to PRs for chore branches
- Any PR that contains a database migration should have the `DB migration` label added to it
- Any PR that makes breaking changes to the public API should have the `incompatible changes` label added to it
- Use clear, descriptive commit messages
- When creating a PR always use the template here .github/pull_request_template.md to write the PR description
  - Check the correct boxes in the `Checklist` section
- If given a jira ticket number (e.g. PP-123), include it in the PR title
  - Example: `Add new feature to manage book loans (PP-123)`

### Branches and CI

- If you have push access to `ThePalaceProject/circulation`, push feature branches there and open PRs from
  that repository. A PR opened from a personal fork does not get the Docker build (`.github/workflows/build.yml`
  triggers `on: [push]`) or the full set of CI workflows, and will sit with red checks. If such a PR has
  already been opened from a fork, close it and re-open it from an upstream branch.
- Outside contributors without push access should open the PR from their fork as usual. Never close someone
  else's fork PR on this rule — a maintainer re-pushes the branch upstream when the full CI set is needed.

### Scope of a PR

- A PR contains only the changes its stated purpose requires. Unrelated improvements noticed along the way go
  in a separate PR.
- Do not add a public helper that nothing calls. Either use it, or leave it out. If it is deliberately landing
  ahead of its first caller, say so in the PR description and name the follow-up, so a reviewer does not have
  to work out whether it is dead code.
- In a stacked series, the description must make clear which changes belong to *this* PR and which belong to
  the PRs stacked on it.

### Pull request descriptions

- Before requesting review, re-read the description against the final diff, not against the plan you started
  with. Every claim must be true of the code as pushed. Delete or rewrite anything that describes an approach
  abandoned part way through the branch.
- Check the description for internal consistency: if it says "two changes", list two. If a callout says
  "there is deliberately no migration", remove every other section that discusses one.
- Resolve every vague reference ("here", "this", "the above"). Name the file, function, or section instead.
- Any table of numbers (query counts, timings, row counts) must explain every value a reader could find
  surprising, including ones that did not move the way the summary implies.
- Claims about another component's behavior must be verified in that component's source before being written
  down, never inferred from a test fixture.
- Only check a `Checklist` box if it is literally true. If no documentation changed, leave "I have updated the
  documentation" unchecked, or mark it N/A.
- Do not enable auto-merge on a PR before a human has reviewed the description.
- When replying to a bot review comment, quote the part being responded to. Bot comments are rewritten on each
  run, so an unquoted reference becomes unreadable later.

## Instructions for Claude

**Type Annotations:**
- Always add comprehensive type hints for new functions
- Use specific types rather than `Any`. `Any` is a last resort, not a default: if a function signature is
  accumulating `Any`s, work out the real types rather than threading `Any` through
- Import types from `typing` or `collections.abc` as needed
  - Example: `def process_books(books: list[Book]) -> dict[str, int]:`
- In the rare case a type ignore is needed, only ignore specific codes
  and add a helpful comment explaining exactly why it was needed
  - Example: `# type: ignore[code] # detailed explanation`
- Use PEP 695 syntax for new generics (`def f[T](...)`, `class C[T]:`) rather than explicit `TypeVar`s, so
  variance is inferred rather than declared

**Error Handling:**
- Follow existing error handling patterns
- Use custom exceptions defined in the codebase
- Log errors with appropriate severity levels
- Include context in error messages
- Never catch a broad `Exception` where a specific one will do, and never let a broad handler swallow a more
  informative exception (e.g. re-raising a generic problem detail over a `ProblemDetailException` that already
  says what went wrong)
- In chained or fanned-out Celery tasks, make a mid-chain failure visible to the operator, and say in the log
  what needs rerunning

**Performance:**
- Prioritize performance optimizations
- Use database queries efficiently (avoid N+1 problems)
- Consider caching for expensive operations
- Profile code when performance is critical

**Behavior Changes:**
- When a change alters observable behavior — even an improvement, even an error that becomes a success —
  grep for every docstring, comment, and PR description claim that describes the old behavior, and update
  them in the same commit
- Every behavior change needs a test that exercises the *new* behavior specifically, not merely a test that
  still passes
- Call out, in both a code comment and the PR description, any change that newly validates, rejects, or
  normalizes data that already exists in production, since it can start failing on pre-existing values
- A public function's docstring must document every parameter and must name what is actually returned
  (license pools vs. titles, works vs. editions). Private helpers keep the lighter treatment described under
  *Documentation* below

**Avoiding Drift:**
- Never restate a filter, SQL expression, constant, or rule that is already defined in the module. Compose or
  import the existing definition so the two cannot drift apart. Where duplication is genuinely unavoidable,
  add a comment at both sites saying they must stay in sync
- When two code paths differ only in which constant or ruleset they use, extract a helper parameterized on
  that difference. A well-named helper (e.g. `_keep_known_value(value, new_value)`) usually replaces the
  comment that would otherwise be needed
- The same applies to repeated mock setup in tests: extract a named helper that documents the scenario once

**Testing Requirements:**
- Write unit tests for all new functions
- Include integration tests for API endpoints
- Mock external service calls
- Test error conditions and edge cases
- Name test classes after the class or module under test
  (e.g., `TestFeed`, `TestPublication`), not after behaviors or scenarios.
  Add test methods to the appropriate existing test class rather than
  creating new classes for specific scenarios.
- Use `@pytest.mark.parametrize` instead of a `for` loop over cases, or a sequence of asserts that each
  exercise a different input, so each case reports its own result even when an earlier one fails. The same
  applies to tests that differ only in their setup. Several asserts checking different properties of one
  result are fine and need no parametrization
- Never replace an attribute on an object that outlives the test (a session- or module-scoped fixture, or
  module/class-level state) by direct assignment; use `patch` / `patch.object` so the value is restored and
  cannot leak into later tests in the session. Assigning to a function-scoped fixture, which is rebuilt for
  each test, is fine and is the usual pattern here
- Never assert on SQL text generated by SQLAlchemy. Assert on results, or on query count with
  `db.record_statements()` (`tests/fixtures/database.py`), which is the preferred helper for pinning down an
  N+1 that has been fixed. The older `DBStatementCounter` context manager in the same file does the same job
- When testing a check that short-circuits (any early `return` or `break` on first match), construct the data
  so the loop cannot exit on the first item. Confirm the assertion would fail if the code under test were
  removed
- Raise a specific exception type in tests. Raising a bare `Exception` to trigger a handler locks in an
  over-broad `except Exception`

**Documentation:**
- Add docstrings to all public functions using restructured text format
- Add a small doc comment to private/internal functions as needed, it doesn't need to be as detailed as public functions
- Update module-level docstrings if functionality changes
- Comments and docstrings describe what the code does **now**. Never write what the code used to do, what bug
  used to exist, or what an earlier revision of the branch did. That belongs in the PR description and the
  commit message, where it stays accurate; in the codebase it is noise the day the PR merges. This applies to
  test code as well as mainline code
- Never reference a symbol that the same PR deletes
- Keep comments proportionate: a few sentences, not several paragraphs. A comment that needs four paragraphs
  usually means the code or the name is wrong
- A comment on a migration explains what that migration does, not how the subsystem it repairs works

**Environment Variables:**
- Whenever you add, rename, remove, or change the default of an environment variable that the
  application reads (typically `PALACE_*`, plus legacy vars like `SIMPLIFIED_PRODUCTION_DATABASE`),
  you MUST update `README.md` in the same change.

**Pre-commit Hooks:**
- When doing a commit, the pre-commit hooks will run automatically
- If any hook fails, it should make the required changes and you should re-stage the files and commit again
- In the case where a pre-commit hook fails, you should not amend the commit message, just re-stage and commit again

### Ongoing updates

- Update CLAUDE.md with any new information about the codebase, architecture, or development practices.
- Whenever making major changes to the project update the CLAUDE.md file accordingly
- When interrupted or given new information, update the CLAUDE.md file so that you do this automatically in the future
