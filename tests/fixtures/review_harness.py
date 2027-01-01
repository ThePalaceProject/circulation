"""Fixtures for the local review-harness detector tests.

The detectors under ``scripts/review/`` read a unified diff and then parse the
post-change files from disk, so a test has to build both.
:class:`DiffFixture` does that: write the files you want the detector to see,
declare which of their lines the diff "added", and it synthesises a diff in
the format ``git diff`` produces.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from pathlib import Path

import pytest


class DiffFixture:
    """A throwaway repository tree plus a diff that describes changes to it.

    :param root: Directory standing in for the repository root.
    """

    def __init__(self, root: Path) -> None:
        self.root = root
        self._chunks: list[str] = []

    def write(self, path: str, content: str) -> Path:
        """Write a file into the fake tree, creating parent directories.

        :param path: Repository-relative path.
        :param content: The file's full post-change text.
        :return: The absolute path written.
        """
        full = self.root / path
        full.parent.mkdir(parents=True, exist_ok=True)
        full.write_text(content, encoding="utf-8")
        return full

    def add_file(self, path: str, content: str) -> None:
        """Record ``path`` as a file this change creates, and write it.

        Every line counts as added, which is what ``git diff`` reports for a
        new file.
        """
        self.write(path, content)
        lines = content.splitlines()
        self._chunks.append(
            f"--- /dev/null\n+++ b/{path}\n@@ -0,0 +1,{len(lines)} @@\n"
            + "".join(f"+{line}\n" for line in lines)
        )

    def change_file(
        self, path: str, content: str, added_lines: Sequence[int] = ()
    ) -> None:
        """Record ``path`` as modified, and write its post-change text.

        :param path: Repository-relative path.
        :param content: The file's full post-change text.
        :param added_lines: 1-indexed line numbers the change adds. Each is
            emitted as its own hunk, which is what ``git diff --unified=0``
            produces for scattered edits.
        """
        self.write(path, content)
        lines = content.splitlines()
        body = f"--- a/{path}\n+++ b/{path}\n"
        for lineno in added_lines:
            text = lines[lineno - 1] if 0 < lineno <= len(lines) else ""
            body += f"@@ -{lineno},0 +{lineno},1 @@\n+{text}\n"
        self._chunks.append(body)

    def change_block(self, path: str, content: str, start: int, count: int) -> None:
        """Record a contiguous run of ``count`` added lines starting at ``start``."""
        self.change_file(path, content, range(start, start + count))

    @property
    def diff(self) -> str:
        """The synthesised unified diff for everything recorded so far."""
        return "".join(self._chunks)


@pytest.fixture
def diff_fixture(tmp_path: Path) -> Iterator[DiffFixture]:
    """Give a test an empty fake repository and a diff builder for it."""
    yield DiffFixture(tmp_path)
