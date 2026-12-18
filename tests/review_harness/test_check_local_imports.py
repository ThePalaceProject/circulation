"""Tests for the ``check_local_imports`` detector."""

from __future__ import annotations

import check_local_imports

from tests.fixtures.review_harness import DiffFixture

MOTIVATING_CASE = """\
from palace.manager.service.integration_registry.base import IntegrationRegistry


class PatronAuthRegistry(IntegrationRegistry):
    def __init__(self) -> None:
        from palace.manager.api.authentication.base import (
            AnonymousAuthenticationProvider,
        )

        self.register(AnonymousAuthenticationProvider)
"""

EXPLAINED = """\
from palace.manager.service.integration_registry.base import IntegrationRegistry


class PatronAuthRegistry(IntegrationRegistry):
    def __init__(self) -> None:
        # Imported here to break an import cycle with the provider module.
        from palace.manager.api.authentication.base import (
            AnonymousAuthenticationProvider,
        )

        self.register(AnonymousAuthenticationProvider)
"""

REDUNDANT_REIMPORT = """\
from palace.util.datetime_helpers import utc_now


class BibliothecaTaskFixture:
    def stamp(self) -> None:
        from palace.util.datetime_helpers import utc_now

        self.when = utc_now()
"""


class TestCheckLocalImports:
    """The detector behind ThePalaceProject/circulation#3465 and #3365."""

    def test_flags_an_unexplained_local_import(self, diff_fixture: DiffFixture) -> None:
        """#3465: a deferred import with no comment saying why."""
        diff_fixture.add_file(
            "src/palace/manager/service/integration_registry/patron_auth.py",
            MOTIVATING_CASE,
        )
        findings = check_local_imports.find_findings(
            diff_fixture.root, diff_fixture.diff
        )
        assert len(findings) == 1
        assert "AnonymousAuthenticationProvider" in findings[0].message
        assert "PatronAuthRegistry" in findings[0].message

    def test_accepts_a_local_import_with_a_reason(
        self, diff_fixture: DiffFixture
    ) -> None:
        """A comment above the import satisfies the CLAUDE.md rule.

        Judging whether the reason is a *good* one is a reviewer's job, not a
        script's.
        """
        diff_fixture.add_file(
            "src/palace/manager/service/integration_registry/patron_auth.py", EXPLAINED
        )
        assert (
            check_local_imports.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_flags_a_redundant_reimport(self, diff_fixture: DiffFixture) -> None:
        """#3365: `utc_now` was already imported at module level."""
        diff_fixture.add_file(
            "tests/manager/celery/tasks/test_bibliotheca.py", REDUNDANT_REIMPORT
        )
        findings = check_local_imports.find_findings(
            diff_fixture.root, diff_fixture.diff
        )
        assert len(findings) == 1
        assert "already imported at module level" in findings[0].message
        assert "redundant" in findings[0].message

    def test_ignores_module_level_imports(self, diff_fixture: DiffFixture) -> None:
        """An ordinary top-of-file import is not a local import."""
        diff_fixture.add_file(
            "src/palace/manager/util/thing.py",
            "import json\n\n\ndef load(raw: str) -> object:\n    return json.loads(raw)\n",
        )
        assert (
            check_local_imports.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )

    def test_ignores_an_untouched_local_import(self, diff_fixture: DiffFixture) -> None:
        """A pre-existing local import is left alone when the diff adds elsewhere."""
        diff_fixture.change_file(
            "src/palace/manager/service/integration_registry/patron_auth.py",
            MOTIVATING_CASE,
            added_lines=[10],
        )
        assert (
            check_local_imports.find_findings(diff_fixture.root, diff_fixture.diff)
            == []
        )
