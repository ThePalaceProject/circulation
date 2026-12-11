#!/usr/bin/env python3
"""check_local_imports.py — a function-level import needs a reason.

``CLAUDE.md``: "Whenever possible, you should do imports at the top of the
file. If you need to do a local import, please add a comment explaining why."

Nothing in the toolchain enforces that. ``isort`` and ``autoflake`` only order
and prune imports at module level; an import tucked inside a function body is
invisible to both. Review bots flagged it seven times in the mined corpus,
twice on the same pull request across two rounds:
ThePalaceProject/circulation#3465, #3423, #3365 (four separate comments),
#3305.

What it flags, for ``import`` statements the diff adds inside a function,
method or class body:

* no comment on the import line or on the lines immediately above it, and
* the imported name is already available at module level — a redundant
  re-import, which is what #3365 was about.

A local import carrying any comment is left alone. The rule asks for an
explanation, and judging whether an explanation is a *good* one is a reviewer's
job, not a script's.

Output:
  LOCAL-IMPORT: <file>:<line>: <detail>

Usage:
  python3 scripts/review/check_local_imports.py [--diff <file>|--staged] [--quiet]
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
    iter_python_diffs,
    load_diff,
    parse_diff,
    parse_source,
    repo_root,
    report,
)

TAG = "LOCAL-IMPORT"

#: How many blank lines may separate an import from the comment explaining it.
_COMMENT_LOOKBACK = 3


def _module_level_names(tree: ast.Module) -> set[str]:
    """Return every name bound by a module-level import."""
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                names.add(alias.asname or alias.name.split(".")[0])
    return names


def _has_nearby_comment(lines: list[str], lineno: int) -> bool:
    """True when the import line, or the line just above it, carries a comment.

    Blank lines above the import are skipped, so a comment separated from the
    import by whitespace still counts. At most
    :data:`_COMMENT_LOOKBACK` blank lines are skipped before giving up.
    """
    own = lines[lineno - 1] if 0 < lineno <= len(lines) else ""
    if "#" in own:
        return True
    index = lineno - 2
    skipped = 0
    while index >= 0 and skipped <= _COMMENT_LOOKBACK:
        stripped = lines[index].strip()
        if not stripped:
            index -= 1
            skipped += 1
            continue
        return stripped.startswith("#")
    return False


def _local_imports(tree: ast.Module) -> list[tuple[ast.Import | ast.ImportFrom, str]]:
    """Return every import that is not at module level, with its scope name."""
    found: list[tuple[ast.Import | ast.ImportFrom, str]] = []
    for scope in ast.walk(tree):
        if not isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            continue
        for node in ast.walk(scope):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                found.append((node, scope.name))
    return found


def find_findings(root: Path, diff_text: str) -> list[Finding]:
    """Return one finding per unexplained local import the diff adds."""
    findings: list[Finding] = []
    seen: set[tuple[str, int]] = set()
    files = parse_diff(diff_text)
    for file_diff in iter_python_diffs(files.values()):
        tree = parse_source(root, file_diff.path)
        if tree is None:
            continue
        source_lines = (root / file_diff.path).read_text(encoding="utf-8").splitlines()
        top_level = _module_level_names(tree)
        for node, scope_name in _local_imports(tree):
            if node.lineno not in file_diff.added_lines:
                continue
            if (file_diff.path, node.lineno) in seen:
                continue
            bound = [alias.asname or alias.name.split(".")[0] for alias in node.names]
            duplicates = sorted(set(bound) & top_level)
            if duplicates:
                seen.add((file_diff.path, node.lineno))
                joined = ", ".join(f"`{name}`" for name in duplicates)
                findings.append(
                    Finding(
                        tag=TAG,
                        path=file_diff.path,
                        line=node.lineno,
                        message=(
                            f"{joined} is already imported at module level, so this "
                            f"import inside `{scope_name}` is redundant. Delete it."
                        ),
                    )
                )
                continue
            if _has_nearby_comment(source_lines, node.lineno):
                continue
            seen.add((file_diff.path, node.lineno))
            joined = ", ".join(f"`{name}`" for name in bound)
            findings.append(
                Finding(
                    tag=TAG,
                    path=file_diff.path,
                    line=node.lineno,
                    message=(
                        f"local import of {joined} inside `{scope_name}` has no "
                        "comment saying why it is not at the top of the file. "
                        "Move it to module level, or add that comment."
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
    return report(findings, quiet=args.quiet, name="check_local_imports")


if __name__ == "__main__":
    raise SystemExit(main())
