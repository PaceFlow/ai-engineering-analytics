# Learnings

Lessons from incidents and investigations that the code alone doesn't make obvious.
Add an entry when something cost real time to find. Keep each entry short: what happened,
why, and the rule to follow now. Newest first.

## Per-turn segmentation is too expensive to leave on, so trials skipped it (2026-12)

**What happened:** the 22 Dec goal checker trial (40 goals, 79 requests) ran `--passes
labels,completion` because per-turn segmentation would have added one request per user turn
(about 320 more for 20 interactive sessions). Without it, a long session that drifted to other
work was judged by its later work. The other common miss: finished work that ended waiting on
the user's go or a description edit was called `partial`.

**Why:** the segmentation request was built per turn so it could share the stage questions. On
its own it repeats the conversation once per turn.

**Rules:**
- Segmentation without the stage pass asks once per conversation (`conversation` units, 30
  turns per request). It cannot rejoin an earlier goal; the per-turn path still can.
- Judge accuracy on a fixed goal list with expected labels (the PAC-102 list is attached to that issue).
  Question wording changes move labels in both directions, so re-score all goals, not only the
  ones that were wrong.
- One Haiku run is noise: two runs of the same code changed the outcome on 11 of 39 goals. Run a
  check at least twice and report agreement before trusting a few points of accuracy.
- Claude's outcome question goes to Sonnet in its own request (`--outcome-model`). On the PAC-102
  goals Sonnet scored 31 and 28 of 39 against Haiku's 26, and its two runs agreed on 33 of 39.
- Read the request before blaming the model: `classify preview <session> --pass conversation`.
  Haiku joined a finished goal with an unrelated next request (for example "rotate the API
  key", then "update my portfolio site") even with the state correct; the `new_goal` wording now names
  that case. A re-sent prompt (Multica re-running an issue) is decided by rule, not asked.

## A landed commit is not always the commit a release holds (2026-12)

**What we found:** linking goal commits to releases (PAC-112), most goal commits that "landed"
were squash-merged. `event_commit_outcome.merged_to_mainline_flag` is set when the commit's
*lines* reach the mainline, not its SHA, so `git tag --contains <goal sha>` finds nothing for them.

**Why:** a squash merge writes a new commit. The branch commit's SHA never enters mainline history.

**Rule:** check release and deployment containment against the *landing* commit: the commit
itself only when it is in mainline history, otherwise its PR's merge or squash commit
(`goal_delivery::refresh` stores it as `landing_sha`), and only when that commit is in mainline
history. Read only tags reachable from the mainline (`for-each-ref --merged`): backup tags on
rewritten history otherwise "release" commits that never shipped. Walk tags once each with
`git rev-list <tag> --not <earlier tags>`, not one `git tag --contains` per commit.
## Every task has an outcome label, but most are not from the goal checker (2026-12)

**What happened:** `vca work` showed 1,236 of 1,239 goals as `open` (PAC-111). The goals looked
classified: every task had an `outcome` label in `view_label_effective`. But all of them had source
`heuristic`; the goal checker had never run on that machine (no `classifier_run` rows, no `jev`
labels). Goal state ignored them on purpose, because a commit or a passing test is not goal evidence
(`raw_validation_does_not_close_work_without_goal_evidence`).

**Rule:** check `source` before reading a label as the goal checker's. Goal state now follows
`jev` and `override` outcomes only (`work::checker_state`); heuristic outcomes fill the lifecycle
outcome, marked `heuristic`, and `vca work lifecycle` says when no goal has a checker outcome.
## An env guard restored after its lock is a race; a stuck CI job may never have started (2026-12)

**What happened:** `codex_sees_only_its_login_in_a_private_home` failed once on Linux CI
(`left: ""`, `right: "./auth.json\n"`). Separately, `test (macos-15)` was cancelled after 15
minutes on PRs #43, #44 and #45 and passed on rerun, which looked like a hanging test.

**Why:** the Codex test helper returned `(lock, ScopedEnvVar)`. Tuple fields drop in order, so
the lock was released first and the old `CODEX_HOME` came back a moment later, while the next
test was already running with its own. That test then copied no `auth.json`. With a 50 ms delay
in the restore, it failed 5 of 5 runs. On a developer machine the old value is the real
`~/.codex`, so the race could also write the test's fake token over a real Codex login.
The macOS jobs never ran a step. GitHub's annotation says "The job was not acquired by Runner
of type hosted even after multiple attempts". The arm64 queue was full, and the Intel runner in
the same runs started within seconds. Nothing in our tests hung.

**Rules:**
- `ScopedEnvVar` now panics if it sets or restores a variable without `test_support::lock_env()`
  held on that thread. Take the lock before the first variable and drop it after the last. In a
  struct or tuple, put the lock after the variables.
- Integration tests that change env vars use their own lock and restore on drop
  (`tests/agent_isolation.rs`, `tests/github_token_cli.rs`).
- Before you chase a "hang", check whether the job ran any steps: `gh api
  repos/<repo>/actions/jobs/<id> --jq '.runner_name, (.steps|length)'` and the job's annotations.
  An empty runner name and 0 steps mean a runner problem, not a code problem.

## Exit codes are the contract for setup agents (2026-12)

**What happened:** a clean-machine run of `skills/setup-vca` (PAC-95) could not finish sync
without help. `paceflow sync status` printed `Sync is not configured` but exited 0, so the
skill's "continue only on exit 0" gate let the agent go on. `sync config` defaulted to
`http://localhost:8443`, so pressing Enter failed for anyone outside the team. `schedule
install` succeeded with no sync config and the first run was 6 hours away.

**Why:** these commands were written for people reading the output. An agent reads the exit
code, and a person pressing Enter takes the default.

**Rules:**
- A command that reports "not set up" or "not working" exits non-zero. Print the details
  first, then return the error.
- Defaults are for outsiders: production URLs by default, local ones only by flag or env.
- Installing something that runs later (schedules, hooks) checks that it can work now, and
  runs once right away so a failure shows up while someone is watching.

## A small request cap must pick conversations that fit, or nothing ever completes (2026-12)

**What we found:** for the scheduled goal checker (20 requests per run), passing the cap straight
to the automatic run spreads the requests over every pending conversation. The run stops at the
cap with each conversation half done, so `classifier_auto_state` marks all of them `pending` and
the status would show 0 classified, run after run.

**Why:** the automatic run marks its conversations `completed` only when the whole batch finishes.
The answers it got are cached, so a later run does advance, but nothing reports a finished
conversation until the entire backlog fits in one run.

**Rule:** a capped background run plans each conversation first (`run::plan_passes`, sends nothing)
and takes only those that fit the cap, at least one (`automatic::fitting`). Also, `vca ingest`
already classifies when the classifier is on; a caller that wants its own cap passes the hidden
`ingest --no-auto-classify`, as `paceflow sync schedule run` does.

## Codex takes its tools from the model catalog, not only from feature flags (2026-12)

**What happened:** for the local classifier backend, `codex exec` with the shell, hooks, plugins
and sub-agent features off still offered the model a code runner, `apply_patch` and sub-agents.

**Why:** current models are listed with `tool_mode: code_mode_only` and `multi_agent_version: v2`,
and Codex follows that entry whatever `features.*` says. The CLI output does not show it. We only
saw it by pointing the CLI at a local fake API server and reading the request.

Two more gaps showed up the same way. Codex reads the user's global `AGENTS.md` from `CODEX_HOME`
whatever the flags say. Claude Code's `--safe-mode` drops `CLAUDE.md`, hooks and MCP but still
applies `settings.json`, including its `env`.

**Rule:** `classify/agent.rs` passes its own `model_catalog_json`, made from the installed version's
`codex debug models`, gives Codex a private `CODEX_HOME` with only `auth.json` (synced back after a
token refresh), and passes `--setting-sources=` to Claude Code. To check an agent's isolation, read
the request it sends, not its flags: `tests/agent_isolation.rs` does that offline.

## Two GitHub bug-signal tables answer different questions (2026-12)

**What happened:** building the `work_kind` classifier's "linked issue already labeled a
bug" signal (PAC-1092), it was easy to reach for `event_commit_bug_signal` / the
`bug_after_merge_flag` machinery in `analytics.rs` by name alone.

**Why:** that table answers "did a bug appear *after* this commit landed" (regression
detection: a later fix-like commit's removed line-hashes match an earlier commit's added
ones), which is what `explore::rework`'s L2 defect-evidence ladder needs. It says nothing
about whether the commit's *own* linked issue was already triaged as a bug *before* the
fix. That second question is answered by joining `fact_github_commit_pr_lookup` →
`fact_github_issue_fix_pull_request` → `fact_github_issue.bug_candidate_flag`
(`github/sync.rs::is_bug_issue_candidate`), a chain nothing else in `classify/` consumed.

**Rule:** "was this commit's issue already a labeled bug" and "did this commit's lines get
reverted/fixed later" are different evidence chains with similarly-named tables; check
which question is actually being asked before picking one.

## Queues keyed by repository path must not fan out to every alias (2026-11)

**What happened:** an incremental `vca ingest` after a parser-version bump wrote ~800 GB in
3 hours (while reading 4.6 GB) and never finished. The database grew from 8.4 GB to 21 GB.

**Why:** `mark_hashes_dirty` queued each edited line hash in `commit_assoc_dirty_hash` under
*every* path of the repository (all `repository_alias` rows). Multica creates one workdir per
issue, so one repository had ~850 aliases. Only paths that store commits (`fact_commit.repo_root`)
ever read or clear that queue, so the rest grew forever (55M rows, ~19 GB, 0.15% useful). Each
re-read session added its hashes ×850 as random-key inserts into B-trees far bigger than the page
cache, so the same pages were rewritten over and over (WAL plus checkpoint).

**Rules:**
- A per-path queue or state row must be written only for paths that something reads and clears.
  For commit association, that means paths with rows in `fact_commit`.
- Expect alias counts in the hundreds or thousands (one per Multica issue workdir). Anything that
  costs O(aliases × edits) per session is a bug.
- Every queue needs a consumer that drains it. A table that only ever grows is a red flag.

## Investigating slow or I/O-heavy ingests

- The `Stage: <name>` label stays until the next stage starts, so work between stages is shown
  under the previous label. For example, `record_repository_aliases` runs under "Session Events",
  before "Commit Association".
- Measure, don't guess: `/proc/<pid>/io` (`write_bytes` vs `read_bytes`) sampled every few
  seconds, and `SELECT name, SUM(pgsize) FROM dbstat GROUP BY name ORDER BY 2 DESC` on a read-only
  copy (`file:...?mode=ro`) to see which table or index holds the space.
- A killed ingest still keeps everything it committed. A copy of a database from a killed run is
  not the pre-run state; check `session_source_state.ingest_version` before reusing it.
- To reproduce a parser-version re-read on a copy, lower `session_source_state.ingest_version`
  for that provider.
- Validate on a copy (`sqlite3 "file:src?mode=ro" ".backup dst"`), never on production, and run
  the classifier with `env -u OPENROUTER_API_KEY` so nothing is spent.

## SQLite migrations on large tables

- To remove most rows of a big table, copy the rows you keep into a new table, `DROP` the old one
  and rename. `DROP` frees pages with reads only, while `DELETE` rewrites the whole table.
- The file doesn't shrink after that: freed pages are reused, and only `VACUUM` gives the space back.
- One-time data migrations are recorded in `schema_migrations`. Numbers in use: 2 and 3
  (`db/session_store.rs`), 4 (`change_intel/schema.rs`), 102 (accounting summary marker in
  `commands/ingest.rs`). Check other branches before you claim a number.
- A primary key that starts with column X already serves lookups on X. A separate index on X only
  adds write cost.
