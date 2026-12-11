#!/usr/bin/env python3
"""check_test_annotations.py — new test functions must carry type hints.

``CLAUDE.md`` asks for comprehensive type hints on every new function, and
mypy does not enforce that in the test tree: ``pyproject.toml`` sets
``disallow_untyped_defs = false`` for ``tests.*``. So a new test method with no
``-> None`` passes lint, passes mypy and lands in review, where a bot asks for
it and the author pays a push-and-wait round trip.

That happened in at least seventeen merged pull requests between April and
December 2026 — the single most common mechanical finding in the mined corpus.
Representative cases: ThePalaceProject/circulation#3936, #3930, #3928, #3904,
#3897, #3872, #3847, #3809, #3801, #3763, #3762, #3727, #3674.

What it flags, for functions whose ``def`` line the diff adds, under ``tests/``:

* a missing return annotation,
* a parameter with no annotation (``self``, ``cls``, ``*args`` and ``**kwargs``
  are exempt, as are parameters of a ``lambda``).

Output:
  TEST-ANNOTATION: <file>:<line>: <function> is missing <what>

Usage:
  python3 scripts/review/check_test_annotations.py [--diff <file>|--staged] [--quiet]
"""

from __future__ import annotations

import argparse
import ast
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

TAG = "TEST-ANNOTATION"

#: Parameters that carry no annotation by convention.
_EXEMPT_PARAMS = frozenset({"self", "cls"})


def _missing_parameter_annotations(
    node: ast.FunctionDef | ast.AsyncFunctionDef,
) -> list[str]:
    """Return the names of parameters that have no annotation."""
    args = node.args
    positional = [*args.posonlyargs, *args.args, *args.kwonlyargs]
    missing = [
        arg.arg
        for arg in positional
        if arg.annotation is None and arg.arg not in _EXEMPT_PARAMS
    ]
    return missing


def find_findings(root: Path, diff_text: str) -> list[Finding]:
    """Return one finding per unannotated new test function.

    :param root: Repository root, used to read the post-change files.
    :param diff_text: A unified diff.
    :return: Findings in file-and-line order.
    """
    findings: list[Finding] = []
    files = parse_diff(diff_text)
    for file_diff in iter_python_diffs(files.values(), tests=True):
        tree = parse_source(root, file_diff.path)
        if tree is None:
            continue
        for node in added_definitions(tree, file_diff.added_lines):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            problems: list[str] = []
            if node.returns is None:
                problems.append("a return annotation (add `-> None`)")
            missing = _missing_parameter_annotations(node)
            if missing:
                joined = ", ".join(f"`{name}`" for name in missing)
                problems.append(f"annotations on {joined}")
            if problems:
                findings.append(
                    Finding(
                        tag=TAG,
                        path=file_diff.path,
                        line=node.lineno,
                        message=(
                            f"`{node.name}` is missing {' and '.join(problems)}. "
                            "CLAUDE.md requires type hints on every new function, "
                            "and mypy does not check this under tests/."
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
    return report(findings, quiet=args.quiet, name="check_test_annotations")


if __name__ == "__main__":
    raise SystemExit(main())
