#!/usr/bin/env bash
# verify_pr.sh — the whole local review, in one command, before you push.
#
# The point is to stop paying a push-and-wait round trip for findings a laptop
# can produce. Everything here runs against the branch diff, so it finishes in
# minutes rather than re-checking the whole repository.
#
# Stages, in order of how fast they fail:
#
#   1. pre-commit over the files the branch changed (black, isort, pyupgrade,
#      autoflake, the YAML/JSON/TOML checks, and the local review detectors)
#   2. the local review detectors again, over the whole branch diff rather
#      than one commit, with --force-block so nothing is downgraded to a warning
#   3. mypy
#   4. the pytest subset the branch touches
#   5. the evidence rules: the branch's red-before-green record
#   6. a local /code-review pass over the branch diff — the judgment findings
#      the remote Claude review would otherwise send back a day later
#
# Usage:
#   scripts/review/verify_pr.sh                  # compare against upstream/main
#   scripts/review/verify_pr.sh --base main      # compare against another base
#   scripts/review/verify_pr.sh --quick          # skip the test stage
#   scripts/review/verify_pr.sh --only detectors # run one stage
#   scripts/review/verify_pr.sh --no-llm       # skip the /code-review stage
#   scripts/review/verify_pr.sh --diff-file f    # review a diff from elsewhere
#
# Exit status is 0 only when every stage that ran passed.

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$REPO_ROOT" || exit 1

BASE=""
QUICK=false
ONLY=""
DIFF_FILE=""
RUN_LLM=true

while [[ $# -gt 0 ]]; do
  case "$1" in
    --base) BASE="$2"; shift 2 ;;
    --quick) QUICK=true; shift ;;
    --no-llm) RUN_LLM=false; shift ;;
    --only) ONLY="$2"; shift 2 ;;
    --diff-file) DIFF_FILE="$2"; shift 2 ;;
    -h|--help) sed -n '2,30p' "${BASH_SOURCE[0]}"; exit 0 ;;
    *) echo "verify_pr.sh: unknown argument '$1'" >&2; exit 2 ;;
  esac
done

# --- where is python? -------------------------------------------------------
# Prefer the project venv so mypy and pytest are the pinned versions; fall back
# to whatever python3 is on PATH for the detectors, which are stdlib-only.
if [[ -x "$REPO_ROOT/.venv/bin/python" ]]; then
  PY="$REPO_ROOT/.venv/bin/python"
else
  PY="$(command -v python3)"
fi

# --- what are we reviewing? -------------------------------------------------
if [[ -z "$BASE" ]]; then
  for candidate in upstream/main origin/main main; do
    if git rev-parse --verify --quiet "$candidate" >/dev/null; then
      BASE="$candidate"
      break
    fi
  done
fi
if [[ -z "$BASE" ]]; then
  echo "verify_pr.sh: cannot find a base branch; pass --base <ref>" >&2
  exit 2
fi

DIFF_TMP=""
if [[ -n "$DIFF_FILE" ]]; then
  BRANCH_DIFF="$DIFF_FILE"
else
  MERGE_BASE="$(git merge-base HEAD "$BASE" 2>/dev/null)"
  if [[ -z "$MERGE_BASE" ]]; then
    echo "verify_pr.sh: no merge base between HEAD and $BASE" >&2
    exit 2
  fi
  DIFF_TMP="$(mktemp -t palace-review.XXXXXX)"
  trap 'rm -f "$DIFF_TMP"' EXIT
  # Include uncommitted work: this runs before a push, and the thing about to
  # be pushed is whatever is in the tree right now.
  git diff "$MERGE_BASE" > "$DIFF_TMP"
  BRANCH_DIFF="$DIFF_TMP"
fi

# Committed on the branch, plus staged, plus still-unstaged: this runs before
# a push, and what is about to be pushed is everything in the tree right now.
CHANGED_FILES="$(
  git diff --name-only --diff-filter=ACMR "$BASE"...HEAD 2>/dev/null
  git diff --name-only --diff-filter=ACMR --cached 2>/dev/null
  git diff --name-only --diff-filter=ACMR 2>/dev/null
)"
CHANGED_FILES="$(printf '%s\n' "$CHANGED_FILES" | sort -u | sed '/^$/d')"
CHANGED_PY="$(printf '%s\n' "$CHANGED_FILES" | grep '\.py$' || true)"
CHANGED_TESTS="$(printf '%s\n' "$CHANGED_PY" | grep '^tests/' || true)"

FAILED=()
PASSED=()
SKIPPED=()

stage_wanted() {
  [[ -z "$ONLY" || "$ONLY" == "$1" ]]
}

banner() {
  echo
  echo "=============================================================="
  echo "  $1"
  echo "=============================================================="
}

record() {  # record <name> <status>
  if [[ "$2" -eq 0 ]]; then
    PASSED+=("$1")
  else
    FAILED+=("$1")
  fi
}

echo "verify_pr.sh: base=$BASE  changed files=$(printf '%s\n' "$CHANGED_FILES" | wc -l | tr -d ' ')"

# --- 1. pre-commit ----------------------------------------------------------
if stage_wanted pre-commit; then
  banner "1/6  pre-commit (changed files)"
  # The project venv first, then uv. A bare `pre-commit` on PATH is last on
  # purpose: a pyenv shim can resolve to an older interpreter, and check-ast
  # then rejects 3.12 syntax that is perfectly valid here.
  PRE_COMMIT=()
  if [[ -x "$REPO_ROOT/.venv/bin/pre-commit" ]]; then
    PRE_COMMIT=("$REPO_ROOT/.venv/bin/pre-commit")
  elif command -v uv >/dev/null; then
    PRE_COMMIT=(uv run --with pre-commit pre-commit)
  elif command -v pre-commit >/dev/null; then
    PRE_COMMIT=(pre-commit)
  fi

  if [[ -z "$CHANGED_FILES" ]]; then
    echo "no changed files; nothing to lint"
    SKIPPED+=("pre-commit")
  elif [[ ${#PRE_COMMIT[@]} -eq 0 ]]; then
    echo "pre-commit is not available; run 'uv sync' first" >&2
    SKIPPED+=("pre-commit")
  else
    printf '%s\n' "$CHANGED_FILES" | xargs "${PRE_COMMIT[@]}" run --files
    record "pre-commit" $?
  fi
fi

# --- 2. the local review detectors ------------------------------------------
if stage_wanted detectors; then
  banner "2/6  local review detectors (whole branch diff)"
  "$PY" scripts/review/run_checks.py --diff "$BRANCH_DIFF" --force-block
  record "detectors" $?
fi

# --- 3. mypy ----------------------------------------------------------------
if stage_wanted mypy; then
  banner "3/6  mypy"
  if [[ -x "$REPO_ROOT/.venv/bin/mypy" ]]; then
    "$REPO_ROOT/.venv/bin/mypy"
    record "mypy" $?
  elif command -v mypy >/dev/null; then
    mypy
    record "mypy" $?
  else
    echo "mypy is not installed; run 'uv sync' first" >&2
    SKIPPED+=("mypy")
  fi
fi

# --- 4. the tests the branch touches ----------------------------------------
if stage_wanted tests; then
  banner "4/6  pytest (touched test modules)"
  if $QUICK; then
    echo "--quick: skipped"
    SKIPPED+=("tests")
  elif [[ -z "$CHANGED_TESTS" ]]; then
    echo "no test modules changed on this branch."
    echo "If this branch changes behaviour, that is itself a finding: a fix"
    echo "counts only when its test failed on the old code first."
    SKIPPED+=("tests")
  else
    # tox gives the dockerised postgres/opensearch the db tests need. Falling
    # back to a bare pytest run is fine for tests that do not touch them.
    if command -v tox >/dev/null; then
      # shellcheck disable=SC2086
      tox -e py312-docker -- --no-cov $CHANGED_TESTS
    else
      # shellcheck disable=SC2086
      "$PY" -m pytest --no-cov $CHANGED_TESTS
    fi
    record "tests" $?
  fi
fi

# --- 5. the evidence rules --------------------------------------------------
if stage_wanted evidence; then
  banner "5/6  evidence rules"
  "$PY" scripts/review/check_evidence.py --diff "$BRANCH_DIFF"
  record "evidence" $?
fi

# --- 6. a local judgment pass -----------------------------------------------
# The detectors above cover the mechanical findings. Roughly four in five of
# what the remote bots raise on this repository needs judgment instead —
# whether an exception guard is wide enough, whether a comment still describes
# the code, whether a test could actually fail. That is a review pass, and it
# can run here against the same branch diff instead of after a push.
if stage_wanted review && $RUN_LLM; then
  banner "6/6  local code review (branch diff)"
  if command -v claude >/dev/null; then
    claude -p "/code-review medium" --permission-mode plan
    record "code-review" $?
  else
    cat <<'MSG'
The `claude` CLI is not on PATH, so this stage did not run.

Run the review yourself before pushing — in a Claude Code session on this
branch:

    /code-review medium

The branch diff is at the path printed at the top of this run. Judge it the
way the remote reviewer would: every caller of anything you changed, whether
each new test could fail, whether comments and the PR description still
describe the code.
MSG
    SKIPPED+=("code-review")
  fi
fi

# --- summary ----------------------------------------------------------------
banner "summary"
for name in "${PASSED[@]:-}"; do [[ -n "$name" ]] && echo "  PASS     $name"; done
for name in "${SKIPPED[@]:-}"; do [[ -n "$name" ]] && echo "  SKIPPED  $name"; done
for name in "${FAILED[@]:-}"; do [[ -n "$name" ]] && echo "  FAIL     $name"; done

if [[ ${#FAILED[@]} -gt 0 ]]; then
  echo
  echo "Not ready to push. Fix the stages above and run this again."
  exit 1
fi

echo
echo "Ready to push. Remember what the local pass cannot tell you:"
echo "  - whether the risk is acceptable for this release"
echo "  - whether a migration is safe against the previous release (N-1)"
echo "  - whether a change needs to ship with another PR"
echo "Those are the calls a person makes. Put them in the PR description."
exit 0
