"""Tests for the shared detector library and the tri-state rigor floor."""

from __future__ import annotations

from pathlib import Path

import _checklib
import pytest
import run_checks

from tests.fixtures.review_harness import DiffFixture

SMALL_DIFF = """\
--- a/src/palace/manager/util/thing.py
+++ b/src/palace/manager/util/thing.py
@@ -1,0 +2,2 @@
+VALUE = 1
+OTHER = 2
"""

NEW_FILE_DIFF = """\
--- /dev/null
+++ b/src/palace/manager/util/new.py
@@ -0,0 +1,2 @@
+VALUE = 1
+OTHER = 2
"""

CRITICAL_DIFF = """\
--- a/alembic/versions/0001_thing.py
+++ b/alembic/versions/0001_thing.py
@@ -1,0 +2,1 @@
+revision = "abc"
"""


class TestParseDiff:
    """Turning a unified diff into per-file added-line sets."""

    def test_reads_added_lines_and_their_text(self) -> None:
        """Line numbers are the post-change ones, and the text comes along."""
        files = _checklib.parse_diff(SMALL_DIFF)
        file_diff = files["src/palace/manager/util/thing.py"]
        assert file_diff.added_lines == frozenset({2, 3})
        assert file_diff.added_text[2] == "VALUE = 1"
        assert not file_diff.is_new_file

    def test_marks_a_new_file(self) -> None:
        """A `/dev/null` source header means the change creates the file."""
        files = _checklib.parse_diff(NEW_FILE_DIFF)
        assert files["src/palace/manager/util/new.py"].is_new_file

    def test_classifies_paths(self) -> None:
        """Production, test and Python flags come from the path alone."""
        production = _checklib.parse_diff(SMALL_DIFF)[
            "src/palace/manager/util/thing.py"
        ]
        assert production.is_production
        assert production.is_python
        assert not production.is_test

    def test_handles_an_empty_diff(self) -> None:
        """No change means no files."""
        assert _checklib.parse_diff("") == {}


class TestRigorMode:
    """The escalation that decides whether a finding stops a commit."""

    def test_small_non_critical_change_is_warn_only(self) -> None:
        """Two added lines outside a critical path should not block a commit."""
        files = list(_checklib.parse_diff(SMALL_DIFF).values())
        assert _checklib.rigor_mode(files) == "warn-only"

    def test_ten_production_lines_blocks(self) -> None:
        """At the threshold, findings start blocking."""
        body = "".join(f"+VALUE_{index} = {index}\n" for index in range(10))
        diff = (
            "--- a/src/palace/manager/util/thing.py\n"
            "+++ b/src/palace/manager/util/thing.py\n"
            "@@ -1,0 +2,10 @@\n" + body
        )
        files = list(_checklib.parse_diff(diff).values())
        assert _checklib.production_lines_added(files) == 10
        assert _checklib.rigor_mode(files) == "block-on-fail"

    def test_a_critical_path_always_blocks(self) -> None:
        """One line under `alembic/versions/` is enough to block."""
        files = list(_checklib.parse_diff(CRITICAL_DIFF).values())
        assert _checklib.critical_paths_in(files) == ["alembic/versions/0001_thing.py"]
        assert _checklib.rigor_mode(files) == "block-always"

    def test_test_only_changes_do_not_count_as_production(self) -> None:
        """A large test-only change stays warn-only."""
        body = "".join(f"+    assert {index}\n" for index in range(20))
        diff = (
            "--- a/tests/manager/util/test_thing.py\n"
            "+++ b/tests/manager/util/test_thing.py\n"
            "@@ -1,0 +2,20 @@\n" + body
        )
        files = list(_checklib.parse_diff(diff).values())
        assert _checklib.production_lines_added(files) == 0
        assert _checklib.rigor_mode(files) == "warn-only"


class TestRunChecks:
    """The aggregate entry point the pre-commit hook calls."""

    def test_runs_every_detector(self, diff_fixture: DiffFixture) -> None:
        """One diff that trips three detectors yields all three findings."""
        diff_fixture.add_file(
            "tests/manager/util/test_issn.py",
            "class TestWhenTheFeedIsEmpty:\n"
            "    def test_thing(self):\n"
            "        assert True\n",
        )
        diff_fixture.add_file("src/palace/manager/util/issn.py", 'CODES = {"a": 1}\n')
        findings = run_checks.run(diff_fixture.root, diff_fixture.diff)
        tags = {finding.tag for finding in findings}
        assert tags == {"TEST-ANNOTATION", "TEST-CLASS-NAME", "MUTABLE-CONSTANT"}

    def test_warn_only_mode_does_not_block(
        self,
        diff_fixture: DiffFixture,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """A two-line non-critical change reports but exits zero."""
        diff_fixture.add_file("src/palace/manager/util/issn.py", 'CODES = {"a": 1}\n')
        diff_path = tmp_path / "branch.diff"
        diff_path.write_text(diff_fixture.diff, encoding="utf-8")
        status = run_checks.main(
            ["--diff", str(diff_path), "--root", str(diff_fixture.root), "--quiet"]
        )
        captured = capsys.readouterr()
        assert "MUTABLE-CONSTANT" in captured.out
        assert status == 0

    def test_force_block_overrides_the_floor(
        self,
        diff_fixture: DiffFixture,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """`--force-block` is what the pre-push entry point uses."""
        diff_fixture.add_file("src/palace/manager/util/issn.py", 'CODES = {"a": 1}\n')
        diff_path = tmp_path / "branch.diff"
        diff_path.write_text(diff_fixture.diff, encoding="utf-8")
        status = run_checks.main(
            [
                "--diff",
                str(diff_path),
                "--root",
                str(diff_fixture.root),
                "--quiet",
                "--force-block",
            ]
        )
        capsys.readouterr()
        assert status == 1

    def test_a_clean_change_exits_zero(
        self,
        diff_fixture: DiffFixture,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Nothing to report means nothing to fix."""
        diff_fixture.change_file(
            "src/palace/manager/util/issn.py",
            '"""ISSN helpers."""\n\nfrom frozendict import frozendict\n\n'
            'CODES = frozendict({"a": 1})\n',
            added_lines=[5],
        )
        diff_path = tmp_path / "branch.diff"
        diff_path.write_text(diff_fixture.diff, encoding="utf-8")
        status = run_checks.main(
            ["--diff", str(diff_path), "--root", str(diff_fixture.root), "--quiet"]
        )
        capsys.readouterr()
        assert status == 0
