"""Tests for the ``check_companion_test`` detector."""

from __future__ import annotations

import check_companion_test

from tests.fixtures.review_harness import DiffFixture

TASK_MODULE = '''\
"""Re-apply the non-BISAC nonfiction reset."""


def run() -> None:
    pass
'''


class TestCheckCompanionTest:
    """The detector behind ThePalaceProject/circulation#3737 and #3460."""

    def test_flags_a_new_module_with_no_test(self, diff_fixture: DiffFixture) -> None:
        """#3737: a new startup task with no task-specific test anywhere."""
        diff_fixture.add_file(
            "startup_tasks/2026_10_02_reapply_non_bisac_nonfiction_reset.py",
            TASK_MODULE,
        )
        findings = check_companion_test.find_findings(
            diff_fixture.root, diff_fixture.diff
        )
        assert len(findings) == 1
        assert "companion test" in findings[0].message

    def test_accepts_a_matching_test_file(self, diff_fixture: DiffFixture) -> None:
        """A `test_<stem>.py` added in the same change satisfies the rule."""
        diff_fixture.add_file("src/palace/manager/util/issn.py", "VALUE = 1\n")
        diff_fixture.add_file(
            "tests/manager/util/test_issn.py",
            "def test_value() -> None:\n    assert True\n",
        )
        assert (
            check_companion_test.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_accepts_coverage_from_an_existing_test_module(
        self, diff_fixture: DiffFixture
    ) -> None:
        """Extending an existing test module that names the new one is enough."""
        diff_fixture.add_file("src/palace/manager/util/issn.py", "VALUE = 1\n")
        diff_fixture.change_file(
            "tests/manager/util/test_identifier.py",
            "from palace.manager.util.issn import VALUE\n\n\n"
            "def test_value() -> None:\n    assert VALUE\n",
            added_lines=[1],
        )
        assert (
            check_companion_test.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_ignores_modified_modules(self, diff_fixture: DiffFixture) -> None:
        """Only new modules are in scope; editing one does not demand a new file."""
        diff_fixture.change_file(
            "src/palace/manager/util/issn.py", "VALUE = 2\n", added_lines=[1]
        )
        assert (
            check_companion_test.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_ignores_package_markers_and_migrations(
        self, diff_fixture: DiffFixture
    ) -> None:
        """`__init__.py` and alembic revisions need no companion test."""
        diff_fixture.add_file("src/palace/manager/util/sub/__init__.py", "")
        diff_fixture.add_file(
            "alembic/versions/0004_thing.py", "def upgrade() -> None:\n    pass\n"
        )
        assert (
            check_companion_test.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )
