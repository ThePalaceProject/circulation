#!/usr/bin/env python3
"""check_mutable_constants.py — global and class constants must be immutable.

``CLAUDE.md``: "Whenever possible use immutable datastructures for global and
class constants" and "When creating immutable dictionaries, use ``frozendict``
unless directed otherwise."

Nothing enforces it, so a plain ``dict`` or ``list`` literal assigned to an
upper-case name reaches review and costs a round trip. Four findings in the
mined corpus: ThePalaceProject/circulation#3522
(``SEARCH_SLOWLOG_THRESHOLDS``, ``CHAR_FILTERS``, ``AUTHOR_CHAR_FILTER_NAMES``
in ``search/v8.py``), #3355 (``PREFIXED_*`` in ``celery/monitoring.py``) and
#3284, raised twice across two rounds, on a ``dict[str, str]`` constant in
``core/classifier/bisac.py``.

What it flags: a diff-added assignment, at module or class level in production
code, to an ``UPPER_SNAKE_CASE`` name whose value is a ``dict``, ``list`` or
``set`` display. The suggested replacement follows the shape of the literal:
``frozendict`` for a mapping, a tuple for a list, ``frozenset`` for a set.

What it does not flag: lower-case names (not constants by convention),
anything under ``tests/``, comprehensions and calls (``dict(...)``,
``frozendict({...})``, ``MappingProxyType({...})``), and names annotated with
an already-immutable type.

Output:
  MUTABLE-CONSTANT: <file>:<line>: <detail>

Usage:
  python3 scripts/review/check_mutable_constants.py [--diff <file>|--staged] [--quiet]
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
    iter_python_diffs,
    load_diff,
    parse_diff,
    parse_source,
    repo_root,
    report,
)

TAG = "MUTABLE-CONSTANT"

_CONSTANT_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")

#: Annotations that already promise immutability, so the literal is fine.
_IMMUTABLE_ANNOTATIONS = frozenset(
    {"Mapping", "Sequence", "AbstractSet", "frozendict", "frozenset", "tuple"}
)

_REPLACEMENT = {
    ast.Dict: ("dict", "frozendict({...})"),
    ast.List: ("list", "a tuple"),
    ast.Set: ("set", "frozenset({...})"),
}


def _annotation_root(node: ast.expr | None) -> str | None:
    """Return the outermost name of an annotation, e.g. ``Mapping`` in
    ``Mapping[str, int]``."""
    if node is None:
        return None
    if isinstance(node, ast.Subscript):
        return _annotation_root(node.value)
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    return None


def _constant_assignments(
    tree: ast.Module,
) -> list[tuple[str, ast.expr, ast.expr | None, int]]:
    """Return module-level and class-level constant assignments.

    Each entry is ``(name, value, annotation, line)``. Assignments inside a
    function are left alone: a local is not a constant.
    """
    found: list[tuple[str, ast.expr, ast.expr | None, int]] = []

    def scan(body: list[ast.stmt]) -> None:
        for node in body:
            if isinstance(node, ast.ClassDef):
                scan(node.body)
                continue
            if isinstance(node, ast.AnnAssign):
                if isinstance(node.target, ast.Name) and node.value is not None:
                    found.append(
                        (node.target.id, node.value, node.annotation, node.lineno)
                    )
                continue
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        found.append((target.id, node.value, None, node.lineno))

    scan(tree.body)
    return found


def find_findings(root: Path, diff_text: str) -> list[Finding]:
    """Return one finding per mutable constant the diff adds."""
    findings: list[Finding] = []
    files = parse_diff(diff_text)
    for file_diff in iter_python_diffs(files.values(), tests=False):
        tree = parse_source(root, file_diff.path)
        if tree is None:
            continue
        for name, value, annotation, line in _constant_assignments(tree):
            if line not in file_diff.added_lines:
                continue
            if not _CONSTANT_NAME_RE.match(name):
                continue
            replacement = _REPLACEMENT.get(type(value))
            if replacement is None:
                continue
            if _annotation_root(annotation) in _IMMUTABLE_ANNOTATIONS:
                continue
            kind, suggestion = replacement
            findings.append(
                Finding(
                    tag=TAG,
                    path=file_diff.path,
                    line=line,
                    message=(
                        f"`{name}` is a constant holding a mutable {kind} literal. "
                        f"CLAUDE.md asks for immutable global and class constants; "
                        f"use {suggestion}."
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
    return report(findings, quiet=args.quiet, name="check_mutable_constants")


if __name__ == "__main__":
    raise SystemExit(main())
