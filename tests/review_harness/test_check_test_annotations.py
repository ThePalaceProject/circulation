"""Tests for the ``check_test_annotations`` detector."""

from __future__ import annotations

from pathlib import Path

import check_test_annotations
import pytest

from tests.fixtures.review_harness import DiffFixture

MOTIVATING_CASE = """\
class TestLibrarySettings:
    def test_import_libraries_optional_settings_omitted(self, db):
        assert True
"""

ANNOTATED = """\
class TestLibrarySettings:
    def test_import_libraries_optional_settings_omitted(
        self, db: DatabaseTransactionFixture
    ) -> None:
        assert True
"""


class TestCheckTestAnnotations:
    """The detector behind ThePalaceProject/circulation#3936 and friends."""

    def test_flags_missing_return_annotation(self, diff_fixture: DiffFixture) -> None:
        """A new test method with no `-> None` is reported.

        This is the exact shape greptile flagged on #3936: five new import
        tests, none with a return annotation.
        """
        diff_fixture.add_file(
            "tests/manager/api/admin/controller/test_library.py", MOTIVATING_CASE
        )
        findings = check_test_annotations.find_findings(
            diff_fixture.root, diff_fixture.diff
        )
        assert len(findings) == 1
        assert findings[0].line == 2
        assert "test_import_libraries_optional_settings_omitted" in findings[0].message
        assert "-> None" in findings[0].message

    def test_flags_unannotated_parameters(self, diff_fixture: DiffFixture) -> None:
        """A parametrised test whose inputs are untyped is reported.

        #3928: "`test_parse` leaves both input parameters and its return type
        untyped."
        """
        diff_fixture.add_file(
            "tests/manager/sqlalchemy/model/test_identifier.py",
            "class TestIdentifier:\n"
            "    def test_parse(self, identifier_string, expected_result) -> None:\n"
            "        assert True\n",
        )
        findings = check_test_annotations.find_findings(
            diff_fixture.root, diff_fixture.diff
        )
        assert len(findings) == 1
        assert "`identifier_string`, `expected_result`" in findings[0].message

    def test_accepts_a_fully_annotated_test(self, diff_fixture: DiffFixture) -> None:
        """A test with full annotations produces no finding."""
        diff_fixture.add_file(
            "tests/manager/api/admin/controller/test_library.py", ANNOTATED
        )
        assert (
            check_test_annotations.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_ignores_untouched_definitions(self, diff_fixture: DiffFixture) -> None:
        """An existing unannotated test is not re-litigated.

        Only the line the change adds is in scope, so touching the body of a
        pre-existing test does not make its signature the author's problem.
        """
        source = (
            "class TestLibrarySettings:\n"
            "    def test_old(self):\n"
            "        value = 1\n"
            "        assert value\n"
        )
        diff_fixture.change_file(
            "tests/manager/api/test_library.py", source, added_lines=[3]
        )
        assert (
            check_test_annotations.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_ignores_production_code(self, diff_fixture: DiffFixture) -> None:
        """Only the test tree is in scope; mypy already covers the rest."""
        diff_fixture.add_file(
            "src/palace/manager/util/thing.py", "def helper(value):\n    return value\n"
        )
        assert (
            check_test_annotations.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_exits_non_zero_when_it_finds_something(
        self,
        diff_fixture: DiffFixture,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """The command-line entry point reports failure to the caller."""
        diff_fixture.add_file("tests/manager/api/test_library.py", MOTIVATING_CASE)
        diff_path = tmp_path / "branch.diff"
        diff_path.write_text(diff_fixture.diff, encoding="utf-8")
        status = check_test_annotations.main(
            ["--diff", str(diff_path), "--root", str(diff_fixture.root), "--quiet"]
        )
        assert status == 1
        assert "TEST-ANNOTATION:" in capsys.readouterr().out
