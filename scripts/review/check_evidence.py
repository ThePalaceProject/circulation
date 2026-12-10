#!/usr/bin/env python3
"""check_evidence.py — the evidence rules, checked rather than asked for.

Four rules bind authors and reviewers alike on this project's sibling
repository, Palace iOS, and they are the reason its review rounds fell from as
many as six per fix to one or two:

1. A test result counts only if it ran more than zero tests and the summary
   line is quoted.
2. A cause counts only after the check that tells it apart from the other
   candidate causes. Until then it is a guess, and the write-up says so.
3. A fix counts only if its test failed on the old code first.
4. A statement about an older version counts only if someone read the old code.

Rule 3 — red before green — is the highest-value one and nothing in this
repository checks it. A test that passes on the unfixed tree proves nothing,
and the usual way that happens is not dishonesty: the test is written after
the fix, run once, seen green, and never run against the old code at all.

This script cannot watch you run the test. What it can do is insist that the
record exists and has the shape of a real result, so "I ran it" becomes a
quoted summary line with a non-zero count rather than a sentence. The record
lives in ``.review/evidence.md`` on the branch; see
``scripts/review/evidence-template.md``.

Scope: the check only asks for a record when the change touches shipped
application code. A docs-only or test-only branch owes nothing.

Output:
  EVIDENCE: <file>:<line>: <detail>

Usage:
  python3 scripts/review/check_evidence.py [--diff <file>|--staged] [--quiet]
    [--evidence .review/evidence.md]
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _checklib import (  # noqa: E402  (path set up immediately above)
    Finding,
    add_common_arguments,
    load_diff,
    parse_diff,
    production_lines_added,
    repo_root,
    report,
)

TAG = "EVIDENCE"

EVIDENCE_PATH = ".review/evidence.md"

_RED_HEADING_RE = re.compile(r"^#{1,6}\s*red[- ]before[- ]green\b", re.I | re.M)
_CAUSE_HEADING_RE = re.compile(r"^#{1,6}\s*cause\b", re.I | re.M)

#: A pytest summary line, e.g. "3 failed, 118 passed in 41.02s".
_PYTEST_SUMMARY_RE = re.compile(
    r"(?P<count>\d+)\s+(?P<outcome>failed|error[s]?|passed)", re.I
)

#: Phrases that assert something about code the author may not have read.
_OLD_VERSION_CLAIM_RE = re.compile(
    r"(not a regression|pre-?existing|was already broken|not new|"
    r"behaved the same way|unchanged since|has always)",
    re.I,
)

#: A commit SHA or a file:line citation, either of which anchors such a claim.
_CITATION_RE = re.compile(r"(\b[0-9a-f]{7,40}\b|[\w./-]+\.py:\d+|\bv?\d+\.\d+\.\d+\b)")

_MISSING_TEMPLATE = (
    "the change touches production code but there is no evidence record at "
    "{path}. Copy scripts/review/evidence-template.md there and fill it in: "
    "the cause and the check that told it apart from the alternatives, and the "
    "test failing on the pre-change tree with its summary line quoted."
)


def _line_of(text: str, match_start: int) -> int:
    """Return the 1-indexed line number of an offset in ``text``."""
    return text.count("\n", 0, match_start) + 1


def _check_red_before_green(text: str, path: str) -> list[Finding]:
    """Rule 3, and rule 1 applied to it."""
    findings: list[Finding] = []
    heading = _RED_HEADING_RE.search(text)
    if heading is None:
        findings.append(
            Finding(
                tag=TAG,
                path=path,
                line=1,
                message=(
                    "no `## Red before green` section. A fix counts only if its "
                    "test failed on the old code first. Run the new test against "
                    "the pre-change tree and quote the summary line."
                ),
            )
        )
        return findings

    section = text[heading.end() :]
    next_heading = re.search(r"^#{1,6}\s", section, re.M)
    if next_heading is not None:
        section = section[: next_heading.start()]

    summaries = list(_PYTEST_SUMMARY_RE.finditer(section))
    failing = [
        m
        for m in summaries
        if m.group("outcome").lower().startswith(("fail", "error"))
        and int(m.group("count")) > 0
    ]
    if not failing:
        findings.append(
            Finding(
                tag=TAG,
                path=path,
                line=_line_of(text, heading.start()),
                message=(
                    "the `Red before green` section quotes no pytest summary line "
                    "with a non-zero failure count. A run of zero tests is not a "
                    "result; paste the real summary line, e.g. "
                    "`1 failed, 42 passed in 12.3s`."
                ),
            )
        )

    if not re.search(r"tests?/\S+\.py", section):
        findings.append(
            Finding(
                tag=TAG,
                path=path,
                line=_line_of(text, heading.start()),
                message=(
                    "the `Red before green` section names no test module. Say "
                    "which test was run against the old code, as a path or a "
                    "pytest node id."
                ),
            )
        )
    return findings


def _check_cause(text: str, path: str) -> list[Finding]:
    """Rule 2: a cause needs the check that ruled the alternatives out."""
    if _CAUSE_HEADING_RE.search(text):
        return []
    return [
        Finding(
            tag=TAG,
            path=path,
            line=1,
            message=(
                "no `## Cause` section. Name the cause and the check that told it "
                "apart from the other candidates. Without that check it is a "
                "guess, and the write-up should say so."
            ),
        )
    ]


def _check_old_version_claims(text: str, path: str) -> list[Finding]:
    """Rule 4: a claim about an older version needs a citation."""
    findings: list[Finding] = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        claim = _OLD_VERSION_CLAIM_RE.search(line)
        if claim is None:
            continue
        if _CITATION_RE.search(line):
            continue
        findings.append(
            Finding(
                tag=TAG,
                path=path,
                line=line_no,
                message=(
                    f'"{claim.group(0)}" is a claim about code as it was before '
                    "this change, with nothing cited. Name the commit, release or "
                    "file:line you read."
                ),
            )
        )
    return findings


def find_findings(
    root: Path, diff_text: str, evidence_path: str = EVIDENCE_PATH
) -> list[Finding]:
    """Return findings about the branch's evidence record.

    :param root: Repository root.
    :param diff_text: The branch diff.
    :param evidence_path: Where the record is expected to live.
    :return: Findings, or an empty list when nothing is owed.
    """
    files = list(parse_diff(diff_text).values())
    if production_lines_added(files) == 0:
        return []

    full = root / evidence_path
    if not full.is_file():
        return [
            Finding(
                tag=TAG,
                path=evidence_path,
                line=1,
                message=_MISSING_TEMPLATE.format(path=evidence_path),
            )
        ]

    text = full.read_text(encoding="utf-8", errors="replace")
    findings = [
        *_check_cause(text, evidence_path),
        *_check_red_before_green(text, evidence_path),
        *_check_old_version_claims(text, evidence_path),
    ]
    findings.sort(key=lambda f: (f.path, f.line))
    return findings


def main(argv: list[str] | None = None) -> int:
    """Run the check. Returns 1 when the record is missing or thin."""
    parser = add_common_arguments(argparse.ArgumentParser(description=__doc__))
    parser.add_argument(
        "--evidence",
        default=EVIDENCE_PATH,
        help="Path to the branch's evidence record.",
    )
    args = parser.parse_args(argv)
    args.root = args.root or repo_root()
    findings = find_findings(args.root, load_diff(args), args.evidence)
    return report(findings, quiet=args.quiet, name="check_evidence")


if __name__ == "__main__":
    raise SystemExit(main())
