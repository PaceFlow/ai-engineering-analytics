# Proposal: two naming rules for branches and commits

**Status:** draft for team review
**Why now:** Phase 1 of the vision needs work grouped into tasks and labelled by type. Our own git history shows we can't do either reliably today.

| Measured on our repo (24 Feb – 23 Nov 2026) | Today | Target in 4 weeks |
|---|---|---|
| Commits linked to a task | 28% (59 of 212) | 80% or more |
| Commits with a work type | 68% (144 of 212) | 95% or more |

Source: `vision-demo/extract.py` on `loop-task-session-rework-with-jev`. The same script measures progress.

---

## Rule 1: every branch starts with its type and issue ID

```
<type>/<ISSUE-ID>-<short-description>
```

| Good | Bad |
|---|---|
| `feat/PAC-712-task-grouping` | `task-grouping` |
| `fix/PAC-698-windows-sync-console` | `fix_windows_schedule_issue` |
| `chore/PAC-705-bump-release` | `claude/keen-mccarthy-4505f4` |

- **type** is one of: `feat`, `fix`, `chore`, `docs`, `refactor`, `perf`, `test`, `ci`.
- **ISSUE-ID** is the Linear issue (`PAC-123`). If the work has no issue, create one first; it takes 20 seconds.
- **Agents too.** Claude Code, Codex and Multica create most of our branches. A branch name like `claude/keen-mccarthy-4505f4` tells us nothing. Agents must rename or create branches in this format before their first commit.

**What it unlocks:** every commit on the branch is linked to a task, the task to its Linear issue, and the type is known before any commit is read.

## Rule 2: every commit message starts with its type

```
<type>(<optional scope>): <short imperative summary>
```

| Good | Bad |
|---|---|
| `feat(ingest): group sessions by Multica task ID` | `group sessions by task` |
| `fix(sync): hide console window on Windows` | `wscript fix` |
| `docs: document autopilot goals` | `update` |

- Same types as Rule 1, plus `revert`.
- Keeps our existing style (short, imperative, lower case). It only adds the prefix.
- When a PR is squash-merged, the PR title follows this rule too, because it becomes the commit message.

**What it unlocks:** "are we mostly fixing bugs or building features?" gets a real answer, and defects can be counted over time.

---

## Rollout

1. **Week 1: agree and document.** Add both rules to `AGENTS.md`, so every coding agent follows them automatically, and to `README.md` for people.
2. **Week 1: warn.** Add a `commit-msg` hook and a CI check on branch names and PR titles that **warn** but don't block.
3. **Week 3: enforce.** Switch the CI check to blocking once the warnings are rare.
4. **Week 4: measure.** Re-run `extract.py` and compare against the table above.

## Exceptions

- Release and merge commits made by tooling are skipped.
- Tiny fixes with no issue use `chore/no-issue-<description>`. They stay unlinked on purpose, so the numbers remain honest.

## Cost

About 10 minutes of setup (hook and CI check, which I can do) and a few seconds per branch.
