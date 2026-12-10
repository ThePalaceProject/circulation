#!/usr/bin/env python3
"""check_alembic_revision.py — a new migration must extend a single head.

Two separate failures, both seen on merged pull requests, both cheap to catch
from the files alone.

**The revision graph forks or breaks.** A new migration whose
``down_revision`` does not name the one current head either creates a second
head (``alembic upgrade head`` then fails on any database that already has the
other branch) or names a revision that does not exist at all (the chain cannot
be built, so every upgrade fails and a fresh install cannot be stamped).
ThePalaceProject/circulation#3930 shipped a ``down_revision`` of
``6f084f28e64b`` that no migration defined. #3298 pointed at
``23795e50c915``, three migrations behind ``main``'s head, and the bot had to
raise it twice across two rounds before it was fixed.

**The docstring disagrees with the code.** ``alembic revision`` writes a
``Revises:`` line into the module docstring and a ``revision identifiers``
banner above the assignments. When ``down_revision`` is later corrected by
hand the docstring is left behind, so the file documents a parent it does not
have. #3284 carried a ``Revises: 23795e50c915`` docstring over a
``down_revision`` of ``f98e4049c87d``, and the bot raised it twice. #3695
asked for the generated banner to be removed as template noise.

The head is computed from the migrations present on disk, so this works on a
branch that has not been merged: a new migration is expected to point at
whatever the tip of the existing chain is, and only one new head may exist
once the change lands.

Output:
  ALEMBIC-REVISION: <file>:<line>: <detail>

Usage:
  python3 scripts/review/check_alembic_revision.py [--diff <file>|--staged] [--quiet]
    [--versions-dir alembic/versions]
"""

from __future__ import annotations

import argparse
import ast
import re
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _checklib import (  # noqa: E402  (path set up immediately above)
    Finding,
    add_common_arguments,
    load_diff,
    parse_diff,
    repo_root,
    report,
)

TAG = "ALEMBIC-REVISION"

VERSIONS_DIR = "alembic/versions"

#: The banner `alembic revision` writes above the identifier assignments.
_GENERATED_BANNER_RE = re.compile(
    r"^\s*#\s*revision identifiers,? used by Alembic\.?\s*$", re.I | re.M
)
_REVISES_DOCSTRING_RE = re.compile(r"^Revises:[ \t]*(\S*)[ \t]*$", re.M)


@dataclass(frozen=True)
class Revision:
    """One migration module's identity.

    :param path: Repository-relative path.
    :param revision: Its own ``revision`` identifier.
    :param down_revision: The parent it claims, or ``None`` when the module
        does not assign a single string (the base revision, or an Alembic
        merge revision that lists several parents).
    :param revision_line: Line number of the ``revision`` assignment.
    :param down_line: Line number of the ``down_revision`` assignment.
    :param docstring_revises: The value on the docstring's ``Revises:`` line,
        or ``None`` when there is no such line.
    :param docstring_line: Line number of that ``Revises:`` line.
    :param has_generated_banner: Whether the generated banner survives.
    :param banner_line: Line number of that banner.
    :param down_kind: ``"string"`` for an ordinary chain link, ``"none"`` for
        the base revision, ``"other"`` for a merge revision that lists several
        parents as a tuple.
    """

    path: str
    revision: str | None
    down_revision: str | None
    revision_line: int
    down_line: int
    docstring_revises: str | None
    docstring_line: int
    has_generated_banner: bool
    banner_line: int
    down_kind: str


def _literal(node: ast.expr) -> str | None:
    """Return a string literal's value, or ``None`` for anything else."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def read_revision(root: Path, rel_path: str) -> Revision | None:
    """Parse one migration module. Returns ``None`` when it does not parse."""
    full = root / rel_path
    try:
        source = full.read_text(encoding="utf-8")
    except OSError:
        return None
    try:
        tree = ast.parse(source, filename=str(full))
    except SyntaxError:
        return None

    revision: str | None = None
    down: str | None = None
    down_kind = "none"
    revision_line = down_line = 1
    for node in tree.body:
        if not isinstance(node, (ast.Assign, ast.AnnAssign)):
            continue
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        for target in targets:
            if not isinstance(target, ast.Name) or node.value is None:
                continue
            if target.id == "revision":
                revision = _literal(node.value)
                revision_line = node.lineno
            elif target.id == "down_revision":
                down = _literal(node.value)
                if down is not None:
                    down_kind = "string"
                elif isinstance(node.value, ast.Constant) and node.value.value is None:
                    down_kind = "none"
                else:
                    # An Alembic merge revision lists several parents as a
                    # tuple. Joining two heads is a deliberate act; leave it
                    # to the reviewer.
                    down_kind = "other"
                down_line = node.lineno

    docstring = ast.get_docstring(tree) or ""
    revises_match = _REVISES_DOCSTRING_RE.search(docstring)
    docstring_revises = revises_match.group(1) if revises_match else None
    docstring_line = 1
    if revises_match:
        for offset, line in enumerate(source.splitlines(), start=1):
            if line.strip().startswith("Revises:"):
                docstring_line = offset
                break

    banner = _GENERATED_BANNER_RE.search(source)
    banner_line = source[: banner.start()].count("\n") + 1 if banner else 1

    return Revision(
        path=rel_path,
        revision=revision,
        down_revision=down,
        revision_line=revision_line,
        down_line=down_line,
        docstring_revises=docstring_revises,
        docstring_line=docstring_line,
        has_generated_banner=banner is not None,
        banner_line=banner_line,
        down_kind=down_kind,
    )


def _all_revisions(root: Path, versions_dir: str) -> list[Revision]:
    """Read every migration module on disk."""
    directory = root / versions_dir
    if not directory.is_dir():
        return []
    found: list[Revision] = []
    for path in sorted(directory.glob("*.py")):
        rel = str(path.relative_to(root))
        revision = read_revision(root, rel)
        if revision is not None and revision.revision:
            found.append(revision)
    return found


def find_findings(
    root: Path, diff_text: str, versions_dir: str = VERSIONS_DIR
) -> list[Finding]:
    """Return findings for the migrations this diff adds or changes."""
    files = parse_diff(diff_text)
    touched = [
        f
        for f in files.values()
        if f.path.startswith(versions_dir + "/") and f.path.endswith(".py")
    ]
    if not touched:
        return []

    everything = _all_revisions(root, versions_dir)
    by_id = {r.revision: r for r in everything if r.revision}
    parents = {r.down_revision for r in everything if r.down_revision}
    # _all_revisions only returns modules with a revision id, so the `or ""`
    # is unreachable; mypy cannot see that through the dataclass field.
    heads = sorted(r.revision or "" for r in everything if r.revision not in parents)

    by_path = {r.path: r for r in everything}

    findings: list[Finding] = []
    for file_diff in touched:
        revision = by_path.get(file_diff.path)
        if revision is None:
            continue

        if revision.down_kind == "other":
            pass  # A merge revision; joining heads is deliberate.
        elif revision.down_kind == "none":
            if file_diff.is_new_file and len(everything) > 1:
                findings.append(
                    Finding(
                        tag=TAG,
                        path=revision.path,
                        line=revision.down_line,
                        message=(
                            "down_revision is None, which declares this the base of "
                            "the whole chain. A new migration must point at the "
                            "current head instead."
                        ),
                    )
                )
        elif revision.down_revision not in by_id:
            findings.append(
                Finding(
                    tag=TAG,
                    path=revision.path,
                    line=revision.down_line,
                    message=(
                        f"down_revision `{revision.down_revision}` names a revision "
                        f"that no migration in {versions_dir}/ defines. Alembic "
                        "cannot build the chain, so every upgrade and every fresh "
                        "install will fail. Point it at the current head."
                    ),
                )
            )

        if revision.docstring_revises is not None:
            documented = revision.docstring_revises.strip() or None
            actual = revision.down_revision
            if documented != actual:
                findings.append(
                    Finding(
                        tag=TAG,
                        path=revision.path,
                        line=revision.docstring_line,
                        message=(
                            f"the docstring says `Revises: {documented}` but "
                            f"down_revision is `{actual}`. Alembic uses the "
                            "assignment, so the docstring is misleading. Update it."
                        ),
                    )
                )

        if revision.has_generated_banner:
            findings.append(
                Finding(
                    tag=TAG,
                    path=revision.path,
                    line=revision.banner_line,
                    message=(
                        "the generated `revision identifiers, used by Alembic` "
                        "banner is still here. CLAUDE.md asks for the autogenerated "
                        "comments to be removed from a committed migration."
                    ),
                )
            )

    if len(heads) > 1:
        joined = ", ".join(f"`{h}`" for h in heads)
        for file_diff in touched:
            findings.append(
                Finding(
                    tag=TAG,
                    path=file_diff.path,
                    line=1,
                    message=(
                        f"{versions_dir}/ now has {len(heads)} heads ({joined}). "
                        "`alembic upgrade head` fails on a branched graph. Rebase "
                        "this migration onto the other head."
                    ),
                )
            )
            break

    findings.sort(key=lambda f: (f.path, f.line))
    return findings


def main(argv: list[str] | None = None) -> int:
    """Run the detector. Returns 1 when anything was found."""
    parser = add_common_arguments(argparse.ArgumentParser(description=__doc__))
    parser.add_argument(
        "--versions-dir",
        default=VERSIONS_DIR,
        help="Directory holding the migration modules.",
    )
    args = parser.parse_args(argv)
    args.root = args.root or repo_root()
    findings = find_findings(args.root, load_diff(args), args.versions_dir)
    return report(findings, quiet=args.quiet, name="check_alembic_revision")


if __name__ == "__main__":
    raise SystemExit(main())
