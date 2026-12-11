"""Tests for the ``check_evidence`` red-before-green check."""

from __future__ import annotations

import check_evidence

from tests.fixtures.review_harness import DiffFixture

GOOD_RECORD = """\
# Evidence

## Cause

`_availability_matches_pool` compares against the stored hash, not the live
columns. Ruled out the import path by re-running the same feed with the hash
cleared: the mismatch persisted, so it is not a stale-feed problem.

## Red before green

```
$ tox -e py312-docker -- --no-cov tests/manager/integration/license/test_updater.py
1 failed, 42 passed in 12.34s
```

## Green

```
$ tox -e py312-docker -- --no-cov tests/manager/integration/license/test_updater.py
43 passed in 12.11s
```
"""

PRODUCTION_CHANGE = """\
--- a/src/palace/manager/util/thing.py
+++ b/src/palace/manager/util/thing.py
@@ -1,0 +2,2 @@
+VALUE = 1
+OTHER = 2
"""

DOCS_ONLY_CHANGE = """\
--- a/README.md
+++ b/README.md
@@ -1,0 +2,1 @@
+A line.
"""


class TestCheckEvidence:
    """The red-before-green rule, which nothing in this repository checked."""

    def test_accepts_a_complete_record(self, diff_fixture: DiffFixture) -> None:
        """A cause, a distinguishing check and a quoted failing run."""
        diff_fixture.write(".review/evidence.md", GOOD_RECORD)
        assert check_evidence.find_findings(diff_fixture.root, PRODUCTION_CHANGE) == []

    def test_asks_for_a_record_when_production_code_changes(
        self, diff_fixture: DiffFixture
    ) -> None:
        """No file at all is the common case, and the message says what to do."""
        findings = check_evidence.find_findings(diff_fixture.root, PRODUCTION_CHANGE)
        assert len(findings) == 1
        assert "evidence-template.md" in findings[0].message

    def test_asks_for_nothing_on_a_docs_only_change(
        self, diff_fixture: DiffFixture
    ) -> None:
        """A branch that ships no application code owes no evidence."""
        assert check_evidence.find_findings(diff_fixture.root, DOCS_ONLY_CHANGE) == []

    def test_rejects_a_run_that_collected_zero_tests(
        self, diff_fixture: DiffFixture
    ) -> None:
        """ "no tests ran" is not a result.

        `pyproject.toml` forces pytest-xdist, so a mistyped node id exits
        reporting no tests rather than erroring — which reads like success.
        """
        record = GOOD_RECORD.replace(
            "1 failed, 42 passed in 12.34s", "no tests ran in 0.41s"
        )
        diff_fixture.write(".review/evidence.md", record)
        findings = check_evidence.find_findings(diff_fixture.root, PRODUCTION_CHANGE)
        assert any("non-zero failure count" in f.message for f in findings)

    def test_rejects_a_record_with_no_red_section(
        self, diff_fixture: DiffFixture
    ) -> None:
        """A fix counts only if its test failed on the old code first."""
        record = "# Evidence\n\n## Cause\n\nSomething.\n"
        diff_fixture.write(".review/evidence.md", record)
        findings = check_evidence.find_findings(diff_fixture.root, PRODUCTION_CHANGE)
        assert any("Red before green" in f.message for f in findings)

    def test_rejects_a_record_with_no_cause_section(
        self, diff_fixture: DiffFixture
    ) -> None:
        """A cause counts only after the check that distinguishes it."""
        record = GOOD_RECORD.replace("## Cause", "## Notes")
        diff_fixture.write(".review/evidence.md", record)
        findings = check_evidence.find_findings(diff_fixture.root, PRODUCTION_CHANGE)
        assert any("`## Cause` section" in f.message for f in findings)

    def test_rejects_an_uncited_claim_about_older_code(
        self, diff_fixture: DiffFixture
    ) -> None:
        """ "Not a regression" needs the commit or file:line somebody read."""
        record = GOOD_RECORD + "\n## Notes\n\nThis is not a regression.\n"
        diff_fixture.write(".review/evidence.md", record)
        findings = check_evidence.find_findings(diff_fixture.root, PRODUCTION_CHANGE)
        assert any("with nothing cited" in f.message for f in findings)

    def test_accepts_a_cited_claim_about_older_code(
        self, diff_fixture: DiffFixture
    ) -> None:
        """A commit SHA on the same line anchors the claim."""
        record = (
            GOOD_RECORD + "\n## Notes\n\nThis is not a regression; read 9191c210e.\n"
        )
        diff_fixture.write(".review/evidence.md", record)
        assert check_evidence.find_findings(diff_fixture.root, PRODUCTION_CHANGE) == []
