#!/usr/bin/env python3
"""check_companion_test.py — a new module ships with a test file.

``CLAUDE.md``: "Any new code should have a companion test file."

Three findings in the mined corpus: ThePalaceProject/circulation#3737 (a new
``startup_tasks/`` module with no task-specific test), #3460 (a new validation
guard and a ``pytest_collection_modifyitems`` hook in ``tests/fixtures/`` with
no tests, while the PR description claimed a test file that was not in the
diff) and #3873.

What it flags: a Python module the diff *creates* under the production trees,
when the same diff does not also create or change a plausible test file for
it. Plausible means ``tests/**/test_<stem>.py``, or any added test file whose
own diff mentions the new module's import path.

Package markers (``__init__.py``), the alembic version modules (which have
their own ``tests/migration/`` convention and are frequently not unit-tested)
and anything already under ``tests/`` are out of scope.

Output:
  COMPANION-TEST: <file>:<line>: <detail>

Usage:
  python3 scripts/review/check_companion_test.py [--diff <file>|--staged] [--quiet]
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _checklib import (  # noqa: E402  (path set up immediately above)
    FileDiff,
    Finding,
    add_common_arguments,
    load_diff,
    parse_diff,
    repo_root,
    report,
)

TAG = "COMPANION-TEST"

#: New modules under these prefixes are expected to arrive with a test.
_WATCHED_PREFIXES = (
    "src/palace/",
    "packages/palace-opds/src/palace/",
    "packages/palace-util/src/palace/",
    "startup_tasks/",
)

#: Paths that need no companion test of their own.
_EXEMPT_PREFIXES = ("alembic/",)
_EXEMPT_NAMES = frozenset({"__init__.py", "__main__.py", "py.typed", "conftest.py"})


def _module_path(path: str) -> str:
    """Return a dotted module path for a source file, for import matching."""
    stripped = path
    for prefix in ("src/", "packages/palace-opds/src/", "packages/palace-util/src/"):
        if stripped.startswith(prefix):
            stripped = stripped[len(prefix) :]
            break
    return stripped[: -len(".py")].replace("/", ".")


def _covered_by(new_module: str, test_files: list[FileDiff]) -> bool:
    """True when some touched test file plausibly covers ``new_module``."""
    stem = Path(new_module).stem
    dotted = _module_path(new_module)
    for test in test_files:
        if Path(test.path).name == f"test_{stem}.py":
            return True
        blob = "\n".join(test.added_text.values())
        if dotted in blob or stem in blob:
            return True
    return False


def find_findings(root: Path, diff_text: str) -> list[Finding]:
    """Return one finding per new module with no companion test in the diff."""
    files = parse_diff(diff_text)
    test_files = [f for f in files.values() if f.is_test and f.is_python]
    findings: list[Finding] = []
    for file_diff in files.values():
        if not file_diff.is_python or not file_diff.is_new_file:
            continue
        if not file_diff.path.startswith(_WATCHED_PREFIXES):
            continue
        if file_diff.path.startswith(_EXEMPT_PREFIXES):
            continue
        if Path(file_diff.path).name in _EXEMPT_NAMES:
            continue
        if _covered_by(file_diff.path, test_files):
            continue
        stem = Path(file_diff.path).stem
        findings.append(
            Finding(
                tag=TAG,
                path=file_diff.path,
                line=1,
                message=(
                    f"new module with no companion test in this change. CLAUDE.md "
                    f"asks for one; add `tests/.../test_{stem}.py`, or extend an "
                    f"existing test module so it names this one."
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
    return report(findings, quiet=args.quiet, name="check_companion_test")


if __name__ == "__main__":
    raise SystemExit(main())
