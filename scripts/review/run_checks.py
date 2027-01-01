#!/usr/bin/env python3
"""run_checks.py — run every local review detector over one diff.

This is the single entry point the pre-commit hook and ``verify_pr.sh`` both
use. It parses the diff once, decides how hard to push back, runs each
detector, and prints one block of findings.

How hard it pushes back is the tri-state floor borrowed from the Palace iOS
harness, with critical paths worked out from this repository's own history
(see ``CRITICAL_PATH_RE`` in ``_checklib.py``):

======================================  ===================================
The change                              What a finding does
======================================  ===================================
touches a critical path                 stops the commit, however small
adds >= 10 lines of production code     stops the commit
anything smaller                        is printed, and does not stop
during a merge                          is printed, and does not stop
======================================  ===================================

The merge demotion matters: integrating a branch that was already reviewed
should not re-litigate its contents, and a merge commit's diff is somebody
else's work.

Usage:
  python3 scripts/review/run_checks.py --staged [--quiet]
  python3 scripts/review/run_checks.py --diff branch.diff
  python3 scripts/review/run_checks.py --diff branch.diff --force-block
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_alembic_revision  # noqa: E402
import check_companion_test  # noqa: E402
import check_local_imports  # noqa: E402
import check_mutable_constants  # noqa: E402
import check_public_docstrings  # noqa: E402
import check_test_annotations  # noqa: E402
import check_test_class_names  # noqa: E402
from _checklib import (  # noqa: E402
    Finding,
    add_common_arguments,
    critical_paths_in,
    load_diff,
    parse_diff,
    production_lines_added,
    repo_root,
    rigor_mode,
)

#: Every detector, in the order their findings are printed. Each entry is
#: ``(name, callable)`` where the callable takes ``(root, diff_text)``.
DETECTORS: tuple[tuple[str, Callable[[Path, str], list[Finding]]], ...] = (
    ("alembic_revision", check_alembic_revision.find_findings),
    ("companion_test", check_companion_test.find_findings),
    ("local_imports", check_local_imports.find_findings),
    ("mutable_constants", check_mutable_constants.find_findings),
    ("public_docstrings", check_public_docstrings.find_findings),
    ("test_annotations", check_test_annotations.find_findings),
    ("test_class_names", check_test_class_names.find_findings),
)


def _in_merge(root: Path) -> bool:
    """True when a merge is in progress in this working tree."""
    return (root / ".git" / "MERGE_HEAD").exists() or (
        root / ".git" / "MERGE_MSG"
    ).exists()


def run(root: Path, diff_text: str) -> list[Finding]:
    """Run every detector over one diff and return all findings.

    :param root: Repository root, used to read the post-change files.
    :param diff_text: A unified diff.
    :return: Every finding, grouped by detector in :data:`DETECTORS` order.
    """
    findings: list[Finding] = []
    for _, detector in DETECTORS:
        findings.extend(detector(root, diff_text))
    return findings


def main(argv: list[str] | None = None) -> int:
    """Run the suite. Returns 1 only when the rigor floor says to block."""
    parser = add_common_arguments(argparse.ArgumentParser(description=__doc__))
    parser.add_argument(
        "--force-block",
        action="store_true",
        help="Block on any finding, whatever the rigor floor would say.",
    )
    parser.add_argument(
        "--print-mode",
        action="store_true",
        help="Print the computed rigor mode and exit without running anything.",
    )
    args = parser.parse_args(argv)
    args.root = args.root or repo_root()

    diff_text = load_diff(args)
    files = list(parse_diff(diff_text).values())
    mode = rigor_mode(files)
    merging = _in_merge(args.root)
    if merging:
        mode = "warn-only"

    if args.print_mode:
        print(mode)
        return 0

    critical = critical_paths_in(files)
    prod_loc = production_lines_added(files)
    if not args.quiet:
        reason = "merge in progress" if merging else f"{prod_loc} production line(s)"
        print(
            f"local review: mode={mode} ({reason}, "
            f"{len(critical)} critical-path file(s))"
        )

    findings = run(args.root, diff_text)
    for finding in findings:
        print(finding.render())

    if not findings:
        if not args.quiet:
            print("local review: no findings")
        return 0

    blocking = args.force_block or mode in ("block-always", "block-on-fail")
    if blocking:
        print(
            f"\nlocal review: {len(findings)} finding(s) and mode={mode}. "
            "Fix them, or commit with --no-verify and say why in the commit body.",
            file=sys.stderr,
        )
        if critical:
            print("critical-path file(s) in this change:", file=sys.stderr)
            for path in critical:
                print(f"  - {path}", file=sys.stderr)
        return 1

    print(
        f"\nlocal review: {len(findings)} finding(s), not blocking (mode={mode}).",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
