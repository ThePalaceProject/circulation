#!/usr/bin/env python3
"""check_test_class_names.py — test classes name the thing under test.

``CLAUDE.md``: "Name test classes after the class or module under test (e.g.
``TestFeed``, ``TestPublication``), not after behaviors or scenarios. Add test
methods to the appropriate existing test class rather than creating new
classes for specific scenarios."

Review bots raised this six times in the mined corpus:
ThePalaceProject/circulation#3936 (``TestFacetsDefaultAvailable``), #3928
(``TestNormalizeISSN``, ``TestIsValidISSN``), #3872
(``TestSearchMatchesDatabase``), #3680 (``TestAllowsPublicCors``), #3511, #3479
(``TestRepairStartupTasks``).

Every one of those names describes a scenario. Every acceptable name in the
tree names something the module imports, or the module itself. So the check
is: when the diff adds ``class TestX`` under ``tests/``, ``X`` must be a name
the test module imports or defines, or must match the module's own name
(``test_issn.py`` -> ``TestISSN``). Nothing else is flagged, and a class added
to an existing, correctly named class is not affected at all.

The match ignores case and underscores, so ``test_issn.py`` accepts
``TestISSN`` and ``TestIssn``, and a module importing ``ExternalSearchIndex``
accepts ``TestExternalSearchIndex``. A name reached through an imported
*module* counts too (``_checklib.parse_diff`` makes ``TestParseDiff``
acceptable), but an attribute on anything else does not: that is a value, not
a subject, and treating ``fixture.allows_public_cors`` as one would let
``TestAllowsPublicCors`` through.

Output:
  TEST-CLASS-NAME: <file>:<line>: <detail>

Usage:
  python3 scripts/review/check_test_class_names.py [--diff <file>|--staged] [--quiet]
"""

from __future__ import annotations

import argparse
import ast
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _checklib import (  # noqa: E402  (path set up immediately above)
    Finding,
    add_common_arguments,
    added_definitions,
    iter_python_diffs,
    load_diff,
    parse_diff,
    parse_source,
    repo_root,
    report,
)

TAG = "TEST-CLASS-NAME"

#: Suffixes a fixture or helper class may carry without naming a subject.
_EXEMPT_SUFFIXES = ("Fixture", "Mock", "Fake", "Stub", "Base")


def _key(name: str) -> str:
    """Normalise a name for comparison: lowercase, no underscores or digits."""
    return re.sub(r"[^a-z]", "", name.lower())


def _imported_module_aliases(tree: ast.Module) -> set[str]:
    """Return the names bound by a plain ``import X`` at module level.

    Those names stand for modules, so ``X.thing`` reaches a subject defined
    elsewhere. An attribute on anything else (``fixture.allows_public_cors``,
    ``settings.facets_default_available``) is a value, not a subject, and must
    not be mistaken for one.
    """
    aliases: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            for alias in node.names:
                aliases.add(alias.asname or alias.name.split(".")[0])
    return aliases


def _candidate_subjects(tree: ast.Module, path: str) -> set[str]:
    """Return the normalised names this test module may legitimately test.

    That is every name it imports or defines, every name it reaches through an
    imported module, plus names derived from the module's own filename and its
    parent directory.
    """
    subjects: set[str] = set()
    module_aliases = _imported_module_aliases(tree)
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id in module_aliases
        ):
            subjects.add(_key(node.attr))
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                subjects.add(_key(alias.asname or alias.name.split(".")[-1]))
            if isinstance(node, ast.ImportFrom) and node.module:
                for part in node.module.split("."):
                    subjects.add(_key(part))
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            subjects.add(_key(node.name))

    stem = Path(path).stem
    module_name = stem[len("test_") :] if stem.startswith("test_") else stem
    subjects.add(_key(module_name))
    # test_lane.py may hold TestLanes and TestWorkList-style plurals.
    subjects.add(_key(module_name + "s"))
    subjects.add(_key(Path(path).parent.name))
    subjects.discard("")
    return subjects


def find_findings(root: Path, diff_text: str) -> list[Finding]:
    """Return one finding per scenario-named test class the diff adds."""
    findings: list[Finding] = []
    files = parse_diff(diff_text)
    for file_diff in iter_python_diffs(files.values(), tests=True):
        tree = parse_source(root, file_diff.path)
        if tree is None:
            continue
        subjects = _candidate_subjects(tree, file_diff.path)
        for node in added_definitions(tree, file_diff.added_lines):
            if not isinstance(node, ast.ClassDef):
                continue
            if not node.name.startswith("Test"):
                continue
            if node.name.endswith(_EXEMPT_SUFFIXES):
                continue
            subject = node.name[len("Test") :]
            if not subject:
                continue
            if _key(subject) in subjects:
                continue
            findings.append(
                Finding(
                    tag=TAG,
                    path=file_diff.path,
                    line=node.lineno,
                    message=(
                        f"`{node.name}` names a scenario, not something this module "
                        f"imports or defines. CLAUDE.md asks for a class named after "
                        f"the class or module under test; add these methods to that "
                        f"class instead."
                    ),
                )
            )
    findings.sort(key=lambda f: (f.path, f.line))
    return findings


def main(argv: list[str] | None = None) -> int:
    """Run the detector. Returns 1 when anything was found."""
    parser = add_common_arguments(argparse.ArgumentParser(description=__doc__))
    args = parser.parse_args(argv)
    args.root = args.root or repo_root()
    findings = find_findings(args.root, load_diff(args))
    return report(findings, quiet=args.quiet, name="check_test_class_names")


if __name__ == "__main__":
    raise SystemExit(main())
