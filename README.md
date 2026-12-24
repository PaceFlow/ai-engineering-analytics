# AI Engineering Analytics

Two installable products share one analytics implementation:

| Package | Command | What it includes |
| --- | --- | --- |
| [vibe-coding-analytics](crates/vca/README.md) | `vca` | Local ingestion, session/delivery/quality/cost reports, interactive dashboard, event export, optional GitHub PR metrics |
| [Paceflow](crates/paceflow/README.md) | `paceflow` | All VCA analytics plus optional Paceflow backend synchronization, schedules, and setup hooks |

```bash
cargo install --locked vibe-coding-analytics
cargo install --locked paceflow
```

Install either or both. Each package installs only its own executable: `vibe-coding-analytics` installs `vca`; `paceflow` installs `paceflow`. Prebuilt archives are available in [GitHub Releases](https://github.com/PaceFlow/ai-engineering-analytics/releases), with `cargo binstall vibe-coding-analytics` and `cargo binstall paceflow` support.

Upgrade with `vca upgrade` or `paceflow upgrade`. It uses the method the binary was installed with (cargo, Homebrew or a release archive) and keeps configuration, analytics data and the sync schedule. Once a day, a run in a terminal checks crates.io and prints one line when a newer release exists. Set `VCA_NO_UPDATE_CHECK=1` (or `PACEFLOW_NO_UPDATE_CHECK=1`) to turn the check off. See [Upgrade](packaging/INSTALL.md#upgrade).

```bash
vca ingest
vca session
vca delivery
vca quality
vca cost
vca tui
```

Conversation analytics: `vca usage`, `vca quota`, `vca sessions`, `vca tasks`, `vca show`, `vca context` and `vca rework`. Optional, opt-in task splitting and labels: `vca classify`. See the [VCA guide](crates/vca/README.md#conversations-usage-quota-and-tasks).

In `vca tui`, open a session for its **Overview**: request count and peak context, context sources and estimated repeated footprint, tool calls by type, and skills observed. Use Tab for the Conversation, Context, Skills, and Turn Context details; select a Context request and press `x` to inspect its origins. `vca show SESSION --turn-context` gives the same source-only turn progression without prompt text. User turns are coding-agent boundaries and are not asserted to be external runs. Press `8` for skill frequency across sessions. Explicit `skill` tool calls count as invocations; listings, direct injections, and file loads appear separately. When a native listing identifies the skill, the frequency view can compare tasks with the same intent, role, and stage; otherwise relevant opportunities remain unknown. Press `w` in the session Skills tab to compare downstream usage through task completion, session end, or the next skill call. These windows can overlap and include other work, so their tokens and costs are not a causal price for a skill. Current repository skill files can supply a fingerprint and optional classifier context, but the file's historical version is unverified unless the harness captured it. OpenCode's native usage and cost fields may be empty even when an external gateway charged for the request; gateway-only spend is unavailable here. When native usage is absent, session detail shows token and cost figures as unavailable and still reports captured context characters, tools, and skills.

## Set up with a coding agent

[`skills/setup-vca/SKILL.md`](skills/setup-vca/SKILL.md) is an agent skill that installs `paceflow` and sets up Paceflow sync in one go: install, first ingest, sync config, first upload, the 6-hour schedule, the optional goal checker, and optional pre-commit hooks. It is safe to run again; finished steps are skipped.

- Claude Code: copy `skills/setup-vca` to `~/.claude/skills/setup-vca`, then run `/setup-vca`.
- Codex and other agents: ask the agent to "follow skills/setup-vca/SKILL.md" (give it the raw GitHub URL if the repo is not checked out).

The agent never sees your credentials. When it reaches `paceflow sync config`, you paste the setup URL from Paceflow and type your email and verification code into that prompt yourself.

## Automatic history discovery in 0.3.0

Both commands use the same analytics database at `~/.vca/vca.db`. On the first data-using command, either executable automatically discovers and copies previous history from these locations:

- `~/.paceflow/paceflow.db`
- `~/.aieng/aieng.db`
- `~/.aea/aea.db`
- `~/.vibe/vca.db` (original VCA)

Switching directly from an older Paceflow installation to VCA preserves your history without requiring you to run the new Paceflow first. Help and version commands do not migrate or create data.

An existing valid `~/.vca/vca.db` always wins. Otherwise, the most recent usable historical database is selected by recorded session, code-change, or commit activity. If no activity timestamp exists, file modification time is used. Ties follow the order above. The application prints its selection and retains every original; databases are not merged.

Migration includes committed SQLite WAL data, upgrades and validates a temporary copy, and installs it atomically under a cross-process lock. Interrupted migration is retryable. If historical files exist but none can be read or upgraded, the command explains the failure rather than starting with empty history. A saved GitHub token is copied from the selected installation only if no shared token exists. Backend credentials stay separate under `~/.paceflow`.

Analytics-home precedence is `VCA_HOME`, `PACEFLOW_HOME`, `AIENG_HOME`, `AEA_HOME`, then your normal home. Each override names a **parent home directory**, not a database file; discovery is limited to that home. For example, `VCA_HOME=/tmp/analytics` puts shared data in `/tmp/analytics/.vca/vca.db`.

Upgrade older executables before using them again: they continue writing to their old databases, and changes made there after migration are not automatically merged. Both 0.3.0 commands share ingestion, reports, caches, and GitHub credentials. `ingest --fresh` rebuilds this shared data and resets upload cursors; it preserves credentials and original source history.

### Recovery

Keep the original historical databases until you have verified the upgrade. If migration fails, fix permissions or restore a valid backup at the reported source path and retry. If a canonical database already exists, it is never overwritten automatically, including when it is corrupt. Stop running analytics commands and move the canonical database and any `-wal`/`-shm` sidecars aside to a backup location before restoring a complete backup or retrying discovery. Do not delete the historical originals to troubleshoot migration.

## Development

The Cargo workspace has exactly two members: `crates/vca` supplies the `vibe-coding-analytics` package, library, and VCA command; `crates/paceflow` supplies backend integration and the Paceflow command. The shared implementation supports Claude Code, Codex, Cursor, and OpenCode history plus git metadata; GitHub PR metrics require an optional saved token or environment override.

```bash
cargo build --workspace
cargo run -p vibe-coding-analytics -- --help
cargo run -p paceflow -- --help
cargo test --workspace --all-targets
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo install --path crates/vca --locked
cargo install --path crates/paceflow --locked
```

The default workspace member is Paceflow, so existing `cargo run -- ingest` workflows continue to work. The fixture sanitizer is a developer example: `cargo run -p vibe-coding-analytics --example sanitize_regression_fixtures`.

Provider assumptions and override names are described in the [VCA guide](crates/vca/README.md) and [Paceflow guide](crates/paceflow/README.md). Do not commit local databases, generated reports, or build artifacts.

## Releasing

Both crates use the workspace version. A `vX.Y.Z` tag must match both manifests. The release workflow runs checks on Linux, Windows, and macOS, verifies extracted source packages, builds both products' archives, publishes VCA before Paceflow, and creates the GitHub release after both succeed. Publication no longer runs on pushes to `main`.

See [release instructions](packaging/PUBLISHING.md) and [0.4.0 release notes](packaging/RELEASE_NOTES.md).

## Observe work over time

Use `vca daily` for day-by-day model use, bug-fix work, supported completion, effort and rework, with supplemental PR/deployment evidence. `vca status` shows freshness, uncertainty and classification jobs. Use `vca trends` for eight completed weeks plus the current partial week, `vca trends --compare` for four-week comparisons, and `vca trends --around ID` to inspect changes around a setup milestone or a setup change from `vca changes list` (git commits to skills and instruction files, local setup changes, agent versions). `work` and `changes` manage cross-conversation goals and setup history. Enable the external classifier once with `vca classify auto enable`: every current and future ingested project is then processed automatically within the configured exclusions and spending caps. The same commands are available in Paceflow; the TUI adds `9: Trends`. See [Observing work](docs/OBSERVING_WORK.md) for definitions, evidence limits, examples, migration, and reproducible corpus replay.

OpenCode ingestion supports both V1 and V2 stores, deduplicates migrated sessions, and retains provider-recorded project identity after temporary work directories disappear. V2 tool calls, instruction sources, compaction usage and execution outcomes are captured. Runtime success does not establish goal completion. Empty startup conversations are excluded from trend work counts, while missing usage, classification and source coverage remain visible. Parser version 6 re-reads available history and keeps OpenCode edit line hashes for commit association; existing facts are retained when sources are unavailable. See [OpenCode V2 and coverage corrections](docs/OBSERVING_WORK.md#opencode-v2-and-coverage-corrections) for provider assumptions and migration behavior.

Parser version 7 re-reads sources so zero usage is classified honestly. Claude and Codex calls that carry a usage block are marked as reported, so a reported zero counts as a measured zero (`explicit_zero`). A Claude assistant line or Codex usage record without a usage block is kept as `missing` instead of being read as zero. OpenCode zeros stay `suspect_zero`: completed gateway calls can carry zero tokens when OpenCode never recorded their usage. Cursor bubbles report 0/0 even when nothing was measured, so Cursor zeros stay `suspect_zero`. Claude calls without a message, request or line id get a key derived from their line, so they no longer overwrite each other's usage measurement.

Goal labels read the request with its delivery wrappers removed (normalizer `request-2`): Multica agent preambles and quoted comments, "reply as a comment"-style routing lines, system reminders, template comments and platform notifications. A notification with no request stays an unknown goal. A Multica assignment that only names its issue takes its goal from the issue as the agent read it in the same conversation: a successful `multica issue get <id>` whose output is the whole issue as JSON. Its title and the first 600 characters of its description are kept, redacted, on that tool call (parser version 8 re-reads OpenCode history), and the goal is marked as extracted from the agent's issue read (`agent_issue_read`). Only the assigned issue counts; filtered or reformatted output and other issues the agent looked at are ignored, and an assignment whose run never read its issue stays an unknown goal. Nothing is fetched from Multica. A scheduled Autopilot run without an assigned issue states its goal as the autopilot's title and instructions (`recognized_autopilot`); run ids, the trigger, the pointer to the autopilot configuration and the "On Behalf Of" section are dropped. The `heuristic-3` intent needs documentation edits before it says `docs`. Reply, comment, PR-body, description and caption drafts, temporary files, and files at the top of a Multica issue `workdir` (which is not a checkout) count as scratch rather than documentation. Manual task-label overrides are kept under the goal's identity, so they stay with the goal when a conversation is re-segmented.

The classifier decides when a fundamentally new piece of work starts. Within a conversation it assigns each user request to the current task, an earlier task or a new one. For a conversation's first request it is shown up to eight earlier goals active in the previous 28 days. A goal qualifies if it is in the same repository or shares an explicit reference: an agent platform's assigned issue, a pull request link or a ticket key. Goals with shared references rank first. Each goal is one option, described by its first request that states a goal, its latest request, its conversation count and its shared references, so several runs of one goal cannot split the answer. A confident or tentative "continues C*n*" joins the conversation to that goal. Runs an agent platform starts for one assigned issue are one piece of work without asking the classifier, whichever phase each run was given (root cause, fix, validation, review) and even when each run had its own working directory; each run links to the previous run on the issue (`assigned_issue`). An automatic link never merges goals that hold different platform runs: different assigned issues, or separate Autopilot runs, stay separate goals however alike their requests read, so a scheduled job that opens a new issue every day is not chained into one goal. Only a manual `work link` joins them. A goal's title and intent come from its first request that states a goal, because a Multica run that only names the assigned issue has none. "New work", an uncertain answer, or a continuation of something not listed leaves the conversation as its own goal. References are read from the raw request but stay out of the goal text used for labels. A manual `work link` or `work unlink` on a conversation is never overridden. Adding this pass re-queues automatic classification once; every previously cached answer is reused.

Commit association scans each repository once, however many worktrees it has, across local branches and the remote mainline (`origin/main` or `origin/master`), so commits squash-merged on the hosting service are matched too. Each matched commit is credited to the goal whose edits its lines came from, and `work list` shows how many of a goal's commits reached the mainline. That landing is delivery evidence beside the goal's state; it never completes the goal. Without a hosting-service token, merged PRs are recognized from mainline subjects (`Merge pull request #N from …`, `Merged in … (pull request #N)`, and squash subjects ending in `(#N)`) for GitHub and Bitbucket remotes; PRs collected through `vca sources` take precedence.

`vca work lifecycle` gives one record per goal, from its first prompt to 30 days after its code landed: outcome (done verified, done unverified, partial, abandoned, blocked or unknown) and where it came from, tools and models, tokens, cost and cost to completion, commits, PRs and whether they merged, landing on the mainline, release, and survival. A goal's state follows the goal checker's (or your) outcome for its latest task when there is no supported completion time: completed, partial, blocked or abandoned. Heuristic outcome labels never change the state; they fill the lifecycle outcome, marked `heuristic`. Survival is judged at 7 and 30 days (`survived_7d`, `survived_30d`): the goal is done, its code landed, and in that window after landing it was not reverted, drew no bug-fix commit from outside the goal (`vca quality`), no later AI defect correction of its lines (`vca rework`), and, at 30 days, most of its AI lines were not removed within the churn window. Fixes and changes before landing, and fixups in the goal's own commits, do not count. The summary flag `survived` uses the 30-day verdict once 30 days have passed and the 7-day verdict until then; landings under 7 days old stay undecided, and goals without code have no survival flag. Grouping by tool or model puts each goal's whole cost under its primary tool and model. The summary splits cost per surviving goal (all spend divided by goals that survived) by tool, model, repository and work kind, lists how many goals have each field, and prints totals to check against `vca tasks` and `vca work`. PRs, release and deployment come from the same links as `vca github coverage` (below): release is the earliest mainline tag, GitHub release or staging→main merge that holds a landed commit, or the earliest deployment of the goal's commits or linked PRs; nothing is fetched. `--list` prints every goal, `--json` the full records, `--no-tags` uses the links from the last ingest instead of rebuilding them from local git.

`vca github coverage` follows each goal commit past the mainline: the PR it went through (merged, open, draft or closed), the first tag on the mainline that holds it (named a GitHub release when the GitHub sync saw one for that tag; a repository without tags that ships by merging `staging` into `main` counts reaching `main` as the release, including copies a release bot cherry-picked onto `main`, matched by the `(#N)` PR number in their subject or by patch id), and the first live deployment from `vca sources`. It prints the coverage per repository and lists the gaps, for example clones with no tags. With a token, PR state comes from the GitHub commit lookup and covers open and closed PRs too; without one, only merged PRs found in local git are known. Only commits in mainline history count as landed for releases: squash and rebase merges are traced to the commit GitHub put on main, and a commit on rewritten or side history gets no release. `vca ingest` and `vca sources sync` rebuild these links; the goal lifecycle record reads them through `insights::goal_delivery::for_goals`.

For long-conversation diagnosis, use `vca sessions --sort active`, `--sort elapsed`,
or `--sort requests`, followed by `vca work show <id> --explain --evidence`.
[Investigation, lifecycle import and schema 5 notes](docs/OBSERVING_WORK.md#investigating-long-conversations-schema-5)
explain supported completion, corrective-purpose coverage and source drill-down.
