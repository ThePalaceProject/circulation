"""Shared helpers for the local pre-push review detectors.

Every detector in this package has the same shape:

* it reads a unified diff (``--diff <file>``, ``--staged``, or stdin),
* it narrows its attention to the lines that diff *adds*,
* it prints one greppable line per finding, naming the file, the line and the
  fix, and
* it exits non-zero when it found anything (unless the caller asked for a
  warn-only run).

The detectors deliberately parse the *post-change working tree* with
:mod:`ast` rather than pattern-matching the diff text. A diff hunk rarely
contains a whole function, so questions like "does this function have a
docstring?" or "is this import inside a function body?" cannot be answered
from the hunk alone. Parsing the file and then intersecting the syntax tree
with the set of added line numbers gives the same diff-scoping with far fewer
false positives.

Each detector must trace back to a finding a review bot actually raised on a
merged pull request; see ``scripts/review/bot-finding-classification.md``.
"""

from __future__ import annotations

import argparse
import ast
import re
import subprocess
import sys
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TextIO

__all__ = [
    "Finding",
    "FileDiff",
    "add_common_arguments",
    "added_definitions",
    "critical_paths_in",
    "iter_python_diffs",
    "load_diff",
    "parse_diff",
    "parse_source",
    "production_lines_added",
    "report",
    "repo_root",
    "rigor_mode",
]

#: Paths whose breakage is expensive and hard to reverse: patron sign-in,
#: borrowing, the database schema, the ORM models and the search index that
#: decides which books a patron can see. Each entry below was chosen because
#: the mined bot corpus contains at least one P1 finding under it.
CRITICAL_PATH_RE = re.compile(
    r"^(?:"
    r"alembic/versions/"
    r"|src/palace/manager/api/admin/controller/"
    r"|src/palace/manager/api/authentication/"
    r"|src/palace/manager/api/circulation/"
    r"|src/palace/manager/api/controller/loan\.py"
    r"|src/palace/manager/integration/patron_auth/"
    r"|src/palace/manager/search/"
    r"|src/palace/manager/celery/tasks/search\.py"
    r"|src/palace/manager/sqlalchemy/model/"
    r")"
)

#: Directories that hold shipped application code, as opposed to tests or
#: tooling. Used to size a change for the tri-state rigor floor.
PRODUCTION_PREFIXES = (
    "src/palace/",
    "packages/palace-opds/src/palace/",
    "packages/palace-util/src/palace/",
    "alembic/",
    "startup_tasks/",
)

#: Added production lines at or above this count promote a warn-only run to a
#: blocking one. Below it a detector failure is printed but does not stop the
#: commit, so that a one-line change is not held up by a style gate.
BLOCKING_LOC_THRESHOLD = 10

_FILE_HEADER_RE = re.compile(r"^\+\+\+ b/(.+?)(?:\t.*)?$")
_OLD_FILE_HEADER_RE = re.compile(r"^--- (?:a/(.+?)|/dev/null)(?:\t.*)?$")
_HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")


@dataclass(frozen=True)
class Finding:
    """One thing a detector wants a human (or an agent) to change.

    :param tag: Short uppercase label, used as the line prefix so findings can
        be grepped out of a long verification log.
    :param path: Repository-relative path of the offending file.
    :param line: 1-indexed line number in the post-change file.
    :param message: What is wrong and what to do about it.
    """

    tag: str
    path: str
    line: int
    message: str

    def render(self) -> str:
        """Return the finding as a single greppable line."""
        return f"{self.tag}: {self.path}:{self.line}: {self.message}"


@dataclass(frozen=True)
class FileDiff:
    """The part of a unified diff that concerns one file.

    :param path: Repository-relative path, taken from the ``+++ b/`` header.
    :param is_new_file: True when the diff creates the file.
    :param added_lines: Line numbers, in the post-change file, that the diff
        adds. Frozen so a detector cannot mutate another detector's view.
    :param added_text: The added lines themselves, keyed by line number.
    :param removed_text: Every removed line, in diff order, without the
        leading ``-``.
    """

    path: str
    is_new_file: bool = False
    added_lines: frozenset[int] = frozenset()
    added_text: dict[int, str] = field(default_factory=dict)
    removed_text: tuple[str, ...] = ()

    @property
    def is_python(self) -> bool:
        """True when the file is Python source."""
        return self.path.endswith(".py")

    @property
    def is_test(self) -> bool:
        """True when the file lives in the repository's test tree."""
        return self.path.startswith("tests/")

    @property
    def is_production(self) -> bool:
        """True when the file holds shipped application code."""
        return self.path.startswith(PRODUCTION_PREFIXES)


def parse_diff(diff_text: str) -> dict[str, FileDiff]:
    """Split a unified diff into one :class:`FileDiff` per file.

    Deleted files are skipped: there is nothing in the post-change tree for a
    detector to inspect.

    :param diff_text: A unified diff, as produced by ``git diff``.
    :return: Mapping from repository-relative path to its diff.
    """
    files: dict[str, FileDiff] = {}
    path: str | None = None
    is_new = False
    added: set[int] = set()
    added_text: dict[int, str] = {}
    removed: list[str] = []
    new_line = 0
    pending_old_is_devnull = False

    def flush() -> None:
        if path is None:
            return
        files[path] = FileDiff(
            path=path,
            is_new_file=is_new,
            added_lines=frozenset(added),
            added_text=dict(added_text),
            removed_text=tuple(removed),
        )

    for raw in diff_text.splitlines():
        old_header = _OLD_FILE_HEADER_RE.match(raw)
        if old_header is not None:
            pending_old_is_devnull = old_header.group(1) is None
            continue

        header = _FILE_HEADER_RE.match(raw)
        if header is not None:
            flush()
            path = header.group(1)
            if path == "/dev/null":
                path = None
            is_new = pending_old_is_devnull
            added, added_text, removed = set(), {}, []
            new_line = 0
            continue

        if path is None:
            continue

        hunk = _HUNK_RE.match(raw)
        if hunk is not None:
            new_line = int(hunk.group(1))
            continue

        if raw.startswith("+"):
            added.add(new_line)
            added_text[new_line] = raw[1:]
            new_line += 1
        elif raw.startswith("-"):
            removed.append(raw[1:])
        elif raw.startswith(" "):
            new_line += 1

    flush()
    return files


def repo_root(start: Path | None = None) -> Path:
    """Return the repository root.

    :param start: Directory to search upwards from. Defaults to the parent of
        the ``scripts/`` directory this module lives in.
    """
    if start is not None:
        return start
    return Path(__file__).resolve().parents[2]


def load_diff(args: argparse.Namespace) -> str:
    """Read the diff named by the parsed command-line arguments.

    ``--staged`` asks git for the staged diff, ``--diff`` reads a file, and
    with neither the diff is read from stdin.
    """
    if getattr(args, "staged", False):
        completed = subprocess.run(
            ["git", "diff", "--cached", "--unified=0"],
            capture_output=True,
            text=True,
            cwd=str(args.root),
            check=False,
        )
        return completed.stdout
    if args.diff is not None:
        return Path(args.diff).read_text(encoding="utf-8", errors="replace")
    return sys.stdin.read()


def add_common_arguments(parser: argparse.ArgumentParser) -> argparse.ArgumentParser:
    """Add the flags every detector shares.

    :param parser: The detector's argument parser.
    :return: The same parser, for chaining.
    """
    parser.add_argument(
        "--diff",
        default=None,
        help="Unified diff to read. Defaults to stdin unless --staged is given.",
    )
    parser.add_argument(
        "--staged",
        action="store_true",
        help="Read the staged diff from git instead of a file or stdin.",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=None,
        help="Repository root. Defaults to the root this script was run from.",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Print findings only, with no trailing summary line.",
    )
    return parser


def iter_python_diffs(
    files: Iterable[FileDiff], *, tests: bool | None = None
) -> Iterator[FileDiff]:
    """Yield the Python files in a parsed diff.

    :param files: Parsed per-file diffs.
    :param tests: ``True`` for test files only, ``False`` for non-test files
        only, ``None`` (the default) for both.
    """
    for file_diff in files:
        if not file_diff.is_python:
            continue
        if tests is True and not file_diff.is_test:
            continue
        if tests is False and file_diff.is_test:
            continue
        yield file_diff


def parse_source(root: Path, path: str) -> ast.Module | None:
    """Parse the post-change version of a file.

    Returns ``None`` when the file is gone (it was deleted in the diff, or the
    diff describes a tree other than the one on disk) or does not parse. A
    detector cannot say anything useful about either case, and the repository's
    ``check-ast`` pre-commit hook already reports syntax errors.
    """
    full = root / path
    try:
        source = full.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None
    try:
        return ast.parse(source, filename=str(full))
    except SyntaxError:
        return None


def added_definitions(
    tree: ast.Module, added_lines: frozenset[int]
) -> list[ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef]:
    """Return every definition in ``tree`` whose signature line the diff added.

    A definition counts as added when the diff touched its ``def``/``class``
    line or any of its decorator lines. Changing a line deep inside an existing
    function does not make that function "new", which keeps a detector from
    re-litigating code the author did not write.
    """
    found: list[ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            continue
        signature_lines = {node.lineno}
        for decorator in node.decorator_list:
            signature_lines.add(decorator.lineno)
        if signature_lines & added_lines:
            found.append(node)
    return found


def production_lines_added(files: Iterable[FileDiff]) -> int:
    """Count added lines of shipped application code in a parsed diff."""
    return sum(len(f.added_lines) for f in files if f.is_production)


def critical_paths_in(files: Iterable[FileDiff]) -> list[str]:
    """Return the paths in a diff that fall on a critical path."""
    return sorted(f.path for f in files if CRITICAL_PATH_RE.match(f.path))


def rigor_mode(files: Sequence[FileDiff]) -> str:
    """Decide how hard the detectors should push back on this change.

    The three modes mirror the escalation used by the Palace iOS harness:

    ``block-always``
        The change touches a critical path. Any finding stops the commit,
        however small the change.
    ``block-on-fail``
        The change adds at least :data:`BLOCKING_LOC_THRESHOLD` lines of
        production code. A finding stops the commit.
    ``warn-only``
        A small, non-critical change. Findings are printed but do not stop
        anything, so a typo fix is not held up by a style gate.

    :param files: The parsed diff.
    :return: One of ``block-always``, ``block-on-fail`` or ``warn-only``.
    """
    if critical_paths_in(files):
        return "block-always"
    if production_lines_added(files) >= BLOCKING_LOC_THRESHOLD:
        return "block-on-fail"
    return "warn-only"


def report(
    findings: Sequence[Finding], *, quiet: bool, name: str, stream: TextIO | None = None
) -> int:
    """Print findings and return the process exit status.

    :param findings: What the detector found, in file order.
    :param quiet: Suppress the trailing summary line.
    :param name: The detector's name, used in the summary line.
    :param stream: Where to write. Defaults to stdout.
    :return: ``1`` when there is at least one finding, otherwise ``0``.
    """
    out = stream if stream is not None else sys.stdout
    for finding in findings:
        print(finding.render(), file=out)
    if not quiet:
        print(f"{name}: {len(findings)} finding(s)", file=out)
    return 1 if findings else 0
