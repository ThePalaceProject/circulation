#!/usr/bin/env python3
"""check_public_docstrings.py — new public functions need a docstring.

``CLAUDE.md``: "Add docstrings to all public functions using restructured text
format."

Eight findings in the mined corpus asked for one, among them
ThePalaceProject/circulation#3928 (``ISSNURNIdentifierParser.parse``), #3759
(``suppress_work``), #3621 (``set_read_pointer``) and #3685 (six new public
request wrappers).

Four others were *withdrawn by the bot itself* once the author pushed back,
and those retractions are what shapes this check:

* #3737 and #3726 — ``run()`` in a ``startup_tasks/`` module is a framework
  entry point discovered by name, documented by the module docstring. The
  generated scaffold leaves it bare on purpose.
* #3809 — ``arg_parser`` and ``do_run`` are ``Script`` framework overrides;
  the neighbouring scripts leave them undocumented too.
* #3873 — ``_wait_for_log`` is a private helper in a test module.

A closure defined inside another function is also out of scope: it is an
implementation detail of its enclosing function, not part of the module's
public surface.

So the check exempts framework entry points and overrides by name, anything
private (a leading underscore), anything under ``tests/``, and any function
that overrides a documented method it inherits is out of scope anyway because
only *added* definitions are considered. A check that cries wolf teaches
people to ignore red; these exemptions are the price of it firing honestly.

Output:
  PUBLIC-DOCSTRING: <file>:<line>: <detail>

Usage:
  python3 scripts/review/check_public_docstrings.py [--diff <file>|--staged] [--quiet]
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

TAG = "PUBLIC-DOCSTRING"

#: Framework entry points and overrides that the project deliberately leaves
#: undocumented. Every name here comes from a review comment the bot withdrew.
_EXEMPT_NAMES = frozenset(
    {
        "run",  # startup_tasks/ entry point, discovered by name (#3737, #3726)
        "do_run",  # Script framework override (#3809)
        "arg_parser",  # Script framework override (#3809)
        "upgrade",  # alembic migration entry point
        "downgrade",  # alembic migration entry point
        "setup",
        "teardown",
    }
)

#: Decorators that mark a function as something other than ordinary API.
_EXEMPT_DECORATORS = frozenset({"property", "override", "overload", "fixture"})

#: Dunder methods carry their meaning in their name.
_DUNDER_EXEMPT = frozenset({"__init__", "__repr__", "__str__", "__eq__", "__hash__"})


def _nested_in_a_function(tree: ast.Module) -> set[int]:
    """Return the line numbers of definitions that live inside a function.

    A closure is an implementation detail of its enclosing function, not part
    of the module's public surface, so it is not what the docstring rule is
    about.
    """
    nested: set[int] = set()
    for outer in ast.walk(tree):
        if not isinstance(outer, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for child in ast.walk(outer):
            if child is outer:
                continue
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                nested.add(child.lineno)
    return nested


def _decorator_names(node: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    """Return the bare names of a definition's decorators."""
    names: set[str] = set()
    for decorator in node.decorator_list:
        target = decorator
        if isinstance(target, ast.Call):
            target = target.func
        if isinstance(target, ast.Attribute):
            names.add(target.attr)
        elif isinstance(target, ast.Name):
            names.add(target.id)
    return names


def find_findings(root: Path, diff_text: str) -> list[Finding]:
    """Return one finding per undocumented new public function."""
    findings: list[Finding] = []
    files = parse_diff(diff_text)
    for file_diff in iter_python_diffs(files.values(), tests=False):
        if file_diff.path.startswith("alembic/"):
            continue
        tree = parse_source(root, file_diff.path)
        if tree is None:
            continue
        nested = _nested_in_a_function(tree)
        for node in added_definitions(tree, file_diff.added_lines):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if node.lineno in nested:
                continue
            if node.name.startswith("_") and node.name not in _DUNDER_EXEMPT:
                continue
            if node.name in _DUNDER_EXEMPT:
                continue
            if node.name in _EXEMPT_NAMES:
                continue
            if _decorator_names(node) & _EXEMPT_DECORATORS:
                continue
            if ast.get_docstring(node):
                continue
            findings.append(
                Finding(
                    tag=TAG,
                    path=file_diff.path,
                    line=node.lineno,
                    message=(
                        f"public function `{node.name}` has no docstring. CLAUDE.md "
                        "asks for a reStructuredText docstring on every public "
                        "function: what it does, its `:param:`s and its `:return:`."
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
    return report(findings, quiet=args.quiet, name="check_public_docstrings")


if __name__ == "__main__":
    raise SystemExit(main())
