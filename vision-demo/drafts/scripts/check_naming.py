#!/usr/bin/env python3
"""Check branch names, commit messages and PR titles against the team naming rules.

  check_naming.py branch <name>
  check_naming.py title <text>
  check_naming.py commit-msg <file>        (git commit-msg hook)
  check_naming.py range <base>..<head>     (every non-merge commit in a PR)

Add --warn to report problems without failing. Standard library only.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys

TYPES = "feat|fix|chore|docs|refactor|perf|test|ci"
BRANCH = re.compile(rf"^({TYPES})/([A-Z][A-Z0-9]+-\d+|no-issue)-[a-z0-9]+(-[a-z0-9]+)*$")
SUBJECT = re.compile(rf"^({TYPES}|revert)(\([a-z0-9._/-]+\))?!?: \S")
MAX_SUBJECT = 72

EXEMPT_BRANCHES = re.compile(r"^(main|master|gh-pages|release/.+|dependabot/.+)$")
EXEMPT_SUBJECTS = re.compile(r'^(Merge |Revert "|fixup! |squash! |amend! |release v\d)')

BRANCH_HELP = "use <type>/<ISSUE-ID>-<description>, e.g. feat/PAC-712-task-grouping"
SUBJECT_HELP = "use <type>(<scope>): <summary>, e.g. fix(sync): hide console window on Windows"


def check_branch(name: str) -> str | None:
    if EXEMPT_BRANCHES.match(name) or BRANCH.match(name):
        return None
    return f"branch '{name}': {BRANCH_HELP}"


def check_subject(subject: str, label: str = "commit") -> str | None:
    subject = subject.strip()
    if EXEMPT_SUBJECTS.match(subject):
        return None
    if not SUBJECT.match(subject):
        return f"{label} '{subject}': {SUBJECT_HELP}"
    if len(subject) > MAX_SUBJECT:
        return f"{label} '{subject[:40]}...': keep the subject under {MAX_SUBJECT} characters"
    return None


def first_line(path: str) -> str:
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip() and not line.startswith("#"):
                return line.rstrip("\n")
    return ""


def range_subjects(rng: str) -> list[tuple[str, str]]:
    out = subprocess.run(["git", "log", "--no-merges", "--format=%h %s", rng],
                         capture_output=True, text=True, check=True).stdout
    return [tuple(line.split(" ", 1)) for line in out.splitlines() if " " in line]


def report(problems: list[str], warn: bool) -> int:
    gha = os.environ.get("GITHUB_ACTIONS") == "true"
    level = "warning" if warn else "error"
    for p in problems:
        print(f"::{level}::{p}" if gha else f"naming {level}: {p}", file=sys.stderr)
    if problems and not gha:
        print("See 'Branches, Commits & Pull Requests' in AGENTS.md.", file=sys.stderr)
    return 0 if warn or not problems else 1


def main(argv: list[str]) -> int:
    warn = "--warn" in argv
    args = [a for a in argv if a != "--warn"]
    if len(args) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    kind, value = args
    if kind == "branch":
        problems = [check_branch(value)]
    elif kind == "title":
        problems = [check_subject(value, "PR title")]
    elif kind == "commit-msg":
        problems = [check_subject(first_line(value))]
    elif kind == "range":
        problems = [check_subject(s, f"commit {h}") for h, s in range_subjects(value)]
    else:
        print(__doc__, file=sys.stderr)
        return 2
    return report([p for p in problems if p], warn)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
