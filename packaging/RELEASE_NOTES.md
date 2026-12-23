# VCA and Paceflow 0.4.1: goal checker and easier setup

This release lets the goal checker run on the Claude Code or Codex you already have, runs it in the background sync, and makes Paceflow sync easier to set up for a new team.

Install either or both with `cargo install --locked vibe-coding-analytics` and `cargo install --locked paceflow`, or choose the matching prebuilt archive.

## What's new

- **Goal checker on local Claude Code or Codex.** The classifier that decides if a goal was finished or abandoned can now use the Claude Code or Codex installed and logged in on your machine, with no OpenRouter key: `vca classify config --backend claude` (or `codex`). OpenRouter stays the default. A local run stops after 50 requests; change it with `--max-requests`. See the [user guide](../crates/vca/USER_GUIDE.md).
- **Goal checking in the background sync.** When you turn the goal checker on (`paceflow classify auto enable`), each scheduled sync checks new goals between ingest and push, at most 20 requests per run. A usage limit or other classify failure never stops the sync. `paceflow sync status` shows the last result. It stays off until you turn it on.
- **Simpler `paceflow sync config`.** Paste the setup URL from Paceflow and it fills in the API URL as well as the organization. With no setup URL it defaults to `https://app.paceflow.io` instead of a local address.
- **The schedule starts right away.** `paceflow sync schedule install` checks that sync works first, then runs once immediately instead of 6 hours later. `paceflow sync schedule status` shows the last run, and every log line has a timestamp.
- **Intel Mac archive.** Releases now include `x86_64-apple-darwin` archives, so Intel Mac users without Rust can download a prebuilt binary.

Goal outcomes are now sent with the sync as `event_goal_outcome` events (state, outcome, labels, times and counts), never goal titles or conversation text.

## Fixes

- `paceflow sync status` exits non-zero when sync is not configured, the token is rejected or the API cannot be reached.
- The scheduled sync takes over a stale lock left by a crashed run.
- The daily price list download gives up after a few seconds, so ingest no longer stalls when it is slow.

## Upgrading

Upgrade `paceflow` and run `paceflow sync schedule install` again so the schedule picks up the new binary and starts at once. Notes for 0.4.0 are in the [0.4.0 release](https://github.com/PaceFlow/ai-engineering-analytics/releases/tag/v0.4.0).
