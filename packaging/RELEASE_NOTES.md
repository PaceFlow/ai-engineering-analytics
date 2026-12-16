# VCA and Paceflow 0.4.0: our own loop

This release covers the December phase of the [vision](../docs/VISION.md). VCA now groups sessions into goals and records setup changes as dated events. It classifies each goal as feature, defect, chore or rework, and reports cost, time and outcome per goal.

Install either or both with `cargo install --locked vibe-coding-analytics` and `cargo install --locked paceflow`, or choose the matching prebuilt archive. Run `vca ingest` once after upgrading so that the new tables and labels get filled in.

## Goals and tasks

- Sessions are split into tasks, and the tasks are grouped into goals (work items). `vca work list` and `vca work show` print each goal with its work kind, total cost and tokens.
- `vca tasks`, `vca sessions`, `vca show` and `vca review` show time and cost to completion, the agents and models used, and the context that filled each call.
- Usage is counted once per API call and priced per model from LiteLLM's public price map (`vca pricing`). Calls that report no usage show as unknown, not zero. Reasoning tokens are no longer counted twice.
- Commits are credited to the goal that wrote their lines. VCA scans each repository once across its worktrees and clones.
- Optional: Jev on OpenRouter can split tasks and label them (`vca classify`, opt-in, previewable).

## Setup changes as dated events

`vca changes` lists setup observations with the date they took effect. Repository config (skills, `CLAUDE.md`, `AGENTS.md`, `.mcp.json`, hooks) is dated from git history. Global config that git does not track, such as `~/.claude/skills` and `~/.cursor/skills`, is dated from the file's modification time. A deleted file stays undated. Add a milestone with `vca changes add`, and `vca trends --around <milestone-id>` compares the 28 days on either side of it.

## Work kind

Every task and goal gets a work kind: `feature`, `defect`, `chore`, `rework` or `unclear`. The heuristic reads conventional-commit types, bug-labelled issues, branch prefixes and fix wording. Jev can answer it too. A goal becomes `rework` when later AI work changes lines that earlier AI work wrote. Filter tasks with `--work-kind`.

## Cost, time and outcome per goal

`vca daily` and `vca trends` now group the **goal mix** by work kind instead of by the 12 intent labels. If you read that report already, note that its rows change from intent names to the five work kinds. Bug-work counters still use the `bug_fix` intent.

## Fixes

- Claude Code: a session whose working directory changed partway through no longer splits into fragments. Each write is resolved against the directory that was in effect when it happened.
- Cursor: the local client stopped recording real token counts in early 2026. VCA now adds the prompt overhead Cursor reports (system prompt, tools, rules, skills, MCP) to its text estimate. On a real session this moved the estimate from 676 to 81,628 tokens, against about 64,683 observed. These rows are tagged `estimated_text_with_overhead`.
- `vca cost`: the Coverage column can no longer read above 100%.
- Codex 0.160+, Cursor timing, resumed Claude sessions, and OpenCode 2 edits and skills are parsed correctly.
- Incremental ingest after a parser upgrade no longer rewrites the whole database.

## Known limits

- The standalone `cursor-agent` CLI's sessions are not read yet.
- Older Cursor models without a public price (for example `claude-3.5-sonnet`) show tokens but no cost.

## Upgrading from before 0.3.0

The history discovery and migration notes from 0.3.0 still apply. See the [0.3.0 release](https://github.com/PaceFlow/ai-engineering-analytics/releases/tag/v0.3.0).
