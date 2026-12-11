"""Tests for the ``check_mutable_constants`` detector."""

from __future__ import annotations

import check_mutable_constants

from tests.fixtures.review_harness import DiffFixture


class TestCheckMutableConstants:
    """The detector behind ThePalaceProject/circulation#3522, #3355 and #3284."""

    def test_flags_a_mutable_dict_constant(self, diff_fixture: DiffFixture) -> None:
        """#3522: `SEARCH_SLOWLOG_THRESHOLDS` was a plain dict."""
        diff_fixture.add_file(
            "src/palace/manager/search/v8.py",
            'SEARCH_SLOWLOG_THRESHOLDS = {"query.warn": "10s"}\n',
        )
        findings = check_mutable_constants.find_findings(
            diff_fixture.root, diff_fixture.diff
        )
        assert len(findings) == 1
        assert "frozendict" in findings[0].message

    def test_flags_a_mutable_list_constant(self, diff_fixture: DiffFixture) -> None:
        """#3355: `PREFIXED_SIMPLE_COMMANDS` was a plain list."""
        diff_fixture.add_file(
            "src/palace/manager/celery/monitoring.py",
            'PREFIXED_SIMPLE_COMMANDS = ["EXPIRE", "TTL"]\n',
        )
        findings = check_mutable_constants.find_findings(
            diff_fixture.root, diff_fixture.diff
        )
        assert len(findings) == 1
        assert "tuple" in findings[0].message

    def test_flags_a_class_level_constant(self, diff_fixture: DiffFixture) -> None:
        """#3284 flagged a class attribute, not a module global."""
        diff_fixture.add_file(
            "src/palace/manager/core/classifier/bisac.py",
            "class BISACClassifier:\n" '    REMAPPED = {"JUV009001": "JUV013000"}\n',
        )
        findings = check_mutable_constants.find_findings(
            diff_fixture.root, diff_fixture.diff
        )
        assert len(findings) == 1
        assert findings[0].line == 2

    def test_accepts_an_immutable_annotation(self, diff_fixture: DiffFixture) -> None:
        """A `Mapping`-annotated constant is already read-only by contract.

        #3284's accepted fix was `MappingProxyType(...)` annotated as
        `Mapping[str, str]`.
        """
        diff_fixture.add_file(
            "src/palace/manager/core/classifier/bisac.py",
            "from collections.abc import Mapping\n\n"
            'REMAPPED: Mapping[str, str] = {"JUV009001": "JUV013000"}\n',
        )
        assert (
            check_mutable_constants.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_accepts_a_frozendict_call(self, diff_fixture: DiffFixture) -> None:
        """A call is not a display literal, so it is left alone."""
        diff_fixture.add_file(
            "src/palace/manager/search/v8.py",
            "from frozendict import frozendict\n\n"
            'THRESHOLDS = frozendict({"query.warn": "10s"})\n',
        )
        assert (
            check_mutable_constants.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_ignores_lower_case_names(self, diff_fixture: DiffFixture) -> None:
        """A lower-case module global is not a constant by convention."""
        diff_fixture.add_file(
            "src/palace/manager/search/v8.py", 'registry = {"a": 1}\n'
        )
        assert (
            check_mutable_constants.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_ignores_locals_and_tests(self, diff_fixture: DiffFixture) -> None:
        """Function locals are not constants, and tests are out of scope."""
        diff_fixture.add_file(
            "src/palace/manager/search/v8.py",
            "def build() -> dict[str, int]:\n    LOCAL = {'a': 1}\n    return LOCAL\n",
        )
        diff_fixture.add_file(
            "tests/manager/search/test_v8.py", 'EXPECTED = {"a": 1}\n'
        )
        assert (
            check_mutable_constants.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )
