"""Tests for the ``check_test_class_names`` detector."""

from __future__ import annotations

import check_test_class_names

from tests.fixtures.review_harness import DiffFixture

SCENARIO_CLASS = """\
from palace.manager.integration.configuration.library import LibrarySettings


class TestFacetsDefaultAvailable:
    def test_default(self) -> None:
        assert LibrarySettings
"""

SUBJECT_CLASS = """\
from palace.manager.integration.configuration.library import LibrarySettings


class TestLibrarySettings:
    def test_default(self) -> None:
        assert LibrarySettings
"""


class TestCheckTestClassNames:
    """The detector behind ThePalaceProject/circulation#3936, #3928 and #3680."""

    def test_flags_a_scenario_named_class(self, diff_fixture: DiffFixture) -> None:
        """#3936: `TestFacetsDefaultAvailable` names a setting, not a subject."""
        diff_fixture.add_file(
            "tests/manager/integration/configuration/test_library.py", SCENARIO_CLASS
        )
        findings = check_test_class_names.find_findings(
            diff_fixture.root, diff_fixture.diff
        )
        assert len(findings) == 1
        assert "TestFacetsDefaultAvailable" in findings[0].message

    def test_accepts_a_class_named_for_an_imported_subject(
        self, diff_fixture: DiffFixture
    ) -> None:
        """`TestLibrarySettings` names something the module imports."""
        diff_fixture.add_file(
            "tests/manager/integration/configuration/test_library.py", SUBJECT_CLASS
        )
        assert (
            check_test_class_names.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_accepts_a_class_named_for_the_module(
        self, diff_fixture: DiffFixture
    ) -> None:
        """`test_issn.py` may hold `TestISSN` even with nothing of that name imported.

        #3928 asked for exactly that: fold `TestNormalizeISSN` and
        `TestIsValidISSN` into one module-named class.
        """
        diff_fixture.add_file(
            "tests/manager/util/test_issn.py",
            "class TestISSN:\n    def test_normalize(self) -> None:\n        assert True\n",
        )
        assert (
            check_test_class_names.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_accepts_a_subject_reached_through_its_module(
        self, diff_fixture: DiffFixture
    ) -> None:
        """`TestParseDiff` is fine in a module that imports `_checklib` whole.

        Found by running this detector against its own branch: the subject is
        named, just not imported by name.
        """
        diff_fixture.add_file(
            "tests/review_harness/test_checklib.py",
            "import _checklib\n\n\n"
            "class TestParseDiff:\n"
            "    def test_reads_added_lines(self) -> None:\n"
            '        assert _checklib.parse_diff("") == {}\n',
        )
        assert (
            check_test_class_names.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_ignores_fixture_classes(self, diff_fixture: DiffFixture) -> None:
        """A `...Fixture` helper is not a test class."""
        diff_fixture.add_file(
            "tests/manager/util/test_issn.py",
            "class TestSomethingFixture:\n    value = 1\n",
        )
        assert (
            check_test_class_names.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_ignores_production_code(self, diff_fixture: DiffFixture) -> None:
        """Only the test tree is in scope."""
        diff_fixture.add_file(
            "src/palace/manager/util/thing.py", "class TestHarness:\n    pass\n"
        )
        assert (
            check_test_class_names.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )
