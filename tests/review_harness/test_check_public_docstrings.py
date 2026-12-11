"""Tests for the ``check_public_docstrings`` detector."""

from __future__ import annotations

import check_public_docstrings

from tests.fixtures.review_harness import DiffFixture


class TestCheckPublicDocstrings:
    """The detector behind ThePalaceProject/circulation#3928, #3759 and #3621.

    Half the tests here are about the cases the bot *withdrew*: a check that
    cries wolf teaches people to ignore red, so the exemptions matter as much
    as the findings.
    """

    def test_flags_an_undocumented_public_method(
        self, diff_fixture: DiffFixture
    ) -> None:
        """#3928: `ISSNURNIdentifierParser.parse` had no docstring."""
        diff_fixture.add_file(
            "src/palace/manager/sqlalchemy/model/identifier.py",
            "class ISSNURNIdentifierParser:\n"
            "    def parse(self, value: str) -> str:\n"
            "        return value\n",
        )
        findings = check_public_docstrings.find_findings(
            diff_fixture.root, diff_fixture.diff
        )
        assert len(findings) == 1
        assert "`parse`" in findings[0].message

    def test_accepts_a_documented_function(self, diff_fixture: DiffFixture) -> None:
        """A docstring satisfies the rule."""
        diff_fixture.add_file(
            "src/palace/manager/sqlalchemy/model/identifier.py",
            "class ISSNURNIdentifierParser:\n"
            "    def parse(self, value: str) -> str:\n"
            '        """Return the normalised ISSN.\n\n'
            "        :param value: The URN to read.\n"
            "        :return: The normalised ISSN.\n"
            '        """\n'
            "        return value\n",
        )
        assert (
            check_public_docstrings.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_exempts_a_startup_task_entry_point(
        self, diff_fixture: DiffFixture
    ) -> None:
        """#3737 and #3726: `run()` is discovered by name, documented by the module.

        The bot raised this twice and withdrew it both times.
        """
        diff_fixture.add_file(
            "startup_tasks/2026_10_02_reapply.py",
            '"""Re-apply the non-BISAC nonfiction reset."""\n\n\n'
            "def run() -> None:\n    pass\n",
        )
        assert (
            check_public_docstrings.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_exempts_script_framework_overrides(
        self, diff_fixture: DiffFixture
    ) -> None:
        """#3809: `arg_parser` and `do_run` are framework overrides."""
        diff_fixture.add_file(
            "src/palace/manager/integration/license/overdrive/script.py",
            "class BackfillCollection:\n"
            "    def arg_parser(self) -> None:\n        pass\n\n"
            "    def do_run(self) -> None:\n        pass\n",
        )
        assert (
            check_public_docstrings.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_exempts_private_helpers(self, diff_fixture: DiffFixture) -> None:
        """#3873: `_wait_for_log` is private; its callers exercise it."""
        diff_fixture.add_file(
            "src/palace/manager/util/thing.py",
            "def _wait_for_log(message: str) -> None:\n    pass\n",
        )
        assert (
            check_public_docstrings.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_exempts_a_closure(self, diff_fixture: DiffFixture) -> None:
        """A function defined inside another function is not public surface.

        Found by running this detector against its own branch, which is the
        only honest way to learn that a gate cries wolf.
        """
        diff_fixture.add_file(
            "src/palace/manager/util/thing.py",
            "def outer(values: list[int]) -> int:\n"
            '    """Sum the values."""\n'
            "    def flush() -> int:\n"
            "        return sum(values)\n\n"
            "    return flush()\n",
        )
        assert (
            check_public_docstrings.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_exempts_tests_and_migrations(self, diff_fixture: DiffFixture) -> None:
        """Test modules and alembic revisions have their own conventions."""
        diff_fixture.add_file(
            "tests/manager/util/test_thing.py",
            "def helper(value: int) -> int:\n    return value\n",
        )
        diff_fixture.add_file(
            "alembic/versions/0003_thing.py",
            "def upgrade() -> None:\n    pass\n",
        )
        assert (
            check_public_docstrings.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )
