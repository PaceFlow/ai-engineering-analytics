---
name: setup-vca
description: Install paceflow and set up Paceflow sync on this machine, so the person's coding-agent sessions reach Paceflow. Use when someone asks to set up VCA, paceflow, Paceflow sync, the sync schedule or the paceflow hooks. Safe to run again.
---

# Set up VCA / Paceflow sync

Goal: `paceflow` is installed, local history is ingested, sync is configured, events are uploaded, and a schedule keeps uploading them. Optionally, the goal checker adds goal outcomes in the background.

Run each step in order. Every step checks first and skips what is already done. Keep going after a failure when later steps do not depend on it, and record the failure for the summary.

## Rules

- **Never handle credentials.** Do not ask for, read, print or store the sync token, the email verification code or any other secret. Do not open `~/.paceflow/sync_config.json`. Do not print `PACEFLOW_SYNC_TOKEN`. The person types everything into `paceflow sync config` themselves.
- Do not run `paceflow sync config`, `paceflow sync reset` or `paceflow ingest --fresh` for the person.
- Ask before you install software or change git hooks.
- Run `paceflow` from `PATH`, never from a download folder or a `target/` build. `paceflow sync schedule install` saves the path of the binary that ran it.
- Commands are the same on macOS, Linux and Windows. Where shell syntax differs, both forms are given.

## 1. Check and install

```bash
paceflow --version          # installed?
vca --version               # optional; only report it
cargo --version
cargo binstall --version
cargo search paceflow --limit 1   # latest published version
```

On Windows, find binaries with `Get-Command paceflow`; elsewhere use `command -v paceflow`.

- `paceflow` present and at the latest version: skip.
- `paceflow` present but older: ask, then upgrade with the same commands as an install.
- `paceflow` missing: install with the first option that works.
  1. `cargo binstall -y paceflow` (prebuilt, fast). If `cargo binstall --version` failed, `cargo binstall` is not installed: go straight to option 2 and tell the person why. Do not install `cargo-binstall` first.
  2. `cargo install --locked paceflow` (compiles, takes a few minutes)
  3. Release archive from <https://github.com/PaceFlow/ai-engineering-analytics/releases/latest>. Assets: `paceflow-aarch64-apple-darwin.tar.gz`, `paceflow-x86_64-unknown-linux-gnu.tar.gz`, `paceflow-x86_64-pc-windows-msvc.zip`. Other platforms need cargo.

     ```bash
     # macOS / Linux
     asset=paceflow-aarch64-apple-darwin   # or paceflow-x86_64-unknown-linux-gnu
     curl -fsSL -o "$asset.tar.gz" "https://github.com/PaceFlow/ai-engineering-analytics/releases/latest/download/$asset.tar.gz"
     tar -xzf "$asset.tar.gz"
     mkdir -p ~/.local/bin && cp "$asset/paceflow" ~/.local/bin/paceflow
     ```

     ```powershell
     # Windows
     $asset = "paceflow-x86_64-pc-windows-msvc"
     Invoke-WebRequest -Uri "https://github.com/PaceFlow/ai-engineering-analytics/releases/latest/download/$asset.zip" -OutFile "$asset.zip"
     Expand-Archive "$asset.zip" -DestinationPath . -Force
     New-Item -ItemType Directory -Force "$env:USERPROFILE\.local\bin" | Out-Null
     Copy-Item "$asset\paceflow.exe" "$env:USERPROFILE\.local\bin\paceflow.exe"
     ```

     If `~/.local/bin` is not on `PATH`, tell the person how to add it (see `packaging/INSTALL.md`). Do not edit shell profiles without asking.

Confirm with `paceflow --version` from a new shell. Stop here if `paceflow` is still not on `PATH`.

## 2. First ingest and a short report

```bash
paceflow ingest
paceflow status
paceflow session --all-projects --overall
```

The first ingest can take 10 minutes or more on a machine with a long agent history. Run it with a long command timeout (at least 20 minutes, for example `timeout: 1200000` in Claude Code), in the foreground. Do not background it and do not kill it because it is quiet. It only reads local history and writes `~/.vca/vca.db`. Show the person a few lines: sessions found, freshness, anything flagged. If ingest finds no history, say which agent histories it looks for (Claude Code, Codex, Cursor, OpenCode) and continue.

## 3. Sync configuration

```bash
paceflow sync status --all-projects
```

Always pass `--all-projects`. Without it, `sync status` scopes to the current git repo and fails when run outside one.

- Output starts with `Sync Configuration` and the command exits 0: already configured, skip.
- Output says `Sync is not configured`: ask the person to run `paceflow sync config` (below).
- Output shows `Sync Configuration` but then fails with `401` or `403`: the saved token is no longer valid. Ask the person to run `paceflow sync config` and type `update` at the first prompt. A rejected token looks like this (exit code 1):

  ```text
  Sync Configuration
  Base URL: https://staging.paceflow.io (saved)
  Organization: SyncTest (01J...) (saved)
  Token: configured (saved)
  ...
  Org Project Eligibility
  Warning: could not load recognized repositories: sync request failed: 401 Unauthorized {"detail":"Invalid sync token"}
  Error: sync request failed: 401 Unauthorized {"detail":"Invalid sync token"}
  ```

The person runs this in their own terminal (in Claude Code they can type `! paceflow sync config`):

```bash
paceflow sync config
```

It asks for the PaceFlow API base URL (the default `http://localhost:8443` is only for local development; use the URL from their Paceflow org), the organization ID or setup URL, their email, and a verification code sent to that email.

Wait until they say it is done, then run `paceflow sync status --all-projects` again. Do not continue to step 4 until it exits 0.

## 4. Upload

```bash
paceflow sync push --all-projects
paceflow sync status --all-projects
```

Report the uploaded count and the remote `Stored Events`. If push says events were skipped from repos "not recognized by PaceFlow", it lists them under `Skipped repositories`. Give the person that list: they must add those repositories to their Paceflow org. This is not a local error. A `401` or `403` means the saved token is not valid: go back to step 3.

## 5. Schedule

```bash
paceflow sync schedule install
paceflow sync schedule status
```

`install` is safe to repeat. It prints `already installed` or `Updated` when the binary path changed. It runs `ingest` and `sync push --all-projects` every 6 hours using launchd (macOS), systemd or cron (Linux), or Task Scheduler (Windows). If status reports a non-Paceflow schedule in the way, stop and report it; do not remove it.

An installed schedule is not proof that it works. Check that a run succeeded:

- `paceflow sync schedule status` prints `Last run: <time> (<result>)` and `Last successful run: <time>`. You want a `Last successful run` from the last 6 hours.
- `Last run: never` on a fresh install is expected. Ask the person whether you may trigger one pass now with `paceflow sync schedule run` (it runs ingest and push, so use the long timeout from step 2), then check status again.
- `Last run: ... (skipped: another scheduled sync is already running (pid N))` together with `Lock: stale` means an old run died and left its lock. The next run removes it. Run `paceflow sync schedule run` once to confirm.
- `Last run: ... (failed: ...)`: report the message. Older paceflow versions do not print `Last run`; in that case read the tail of `~/.paceflow/logs/sync-schedule.log` (Windows: `%USERPROFILE%\.paceflow\logs\sync-schedule.log`) and look for `Finished scheduled sync`. Many `Skipped: another scheduled sync is already running` lines in a row mean a stale `~/.paceflow/sync_schedule.lock`; upgrade paceflow (step 1).

## 6. Goal checker (optional)

Problem it solves: Paceflow can show which goals an agent finished and which it abandoned, but only once a classifier has read the conversations. Without it, every goal stays "open" and the Engineering Analytics report has no outcomes to show.

The goal checker is off by default. Never turn it on yourself: the person reads what it does and runs the commands. Check its current state:

```bash
paceflow classify status
paceflow sync schedule status      # shows "Goal Checker" and the last scheduled classify
```

If it is off, explain it in a few lines and ask whether they want it:

- It sends redacted excerpts of their agent conversations (code blocks stripped, secrets, emails and home paths redacted) to a model, which says how each goal ended.
- With backend `claude` or `codex` it uses the Claude Code or Codex already installed and logged in on this machine. The text goes to Anthropic or OpenAI under that login and counts against its usage limits. No OpenRouter key is needed.
- The 6-hour schedule then classifies new goals after each ingest, at most 20 requests per run, and uploads the outcomes with the next push. A usage limit or a lost login only ends that run's classify step; ingest and upload still happen.

If they say yes, they run this in their own terminal (in Claude Code: `! paceflow ...`). Use `codex` instead of `claude` if that is what they use:

```bash
paceflow classify config --backend claude
paceflow classify auto enable
```

`classify config` prints where the text goes; let them read it. `paceflow classify config --scheduled-max-requests N` changes the per-run cap. `paceflow classify auto disable` turns it off again. Then check `paceflow sync schedule status` after the next scheduled run: `Last scheduled classify` shows how many conversations were classified, how many wait, and why a run stopped.

If they say no or are unsure, skip this step and say so in the summary.

## 7. Git hooks (optional)

Ask the person whether they want the Paceflow pre-commit hook, and in which repos. Explain that it blocks commits until sync is configured, and that it chains to any existing pre-commit hook. For each repo they name:

```bash
paceflow hooks status --repo <path>
paceflow hooks install --repo <path>    # only if status says it is not installed
```

Do not use `--force` unless the person asks for it; it overwrites an existing hook instead of chaining it.

## 8. Summary

End with a short summary:

- Installed: `paceflow` version, how it was installed, `vca` if present.
- Ingest: done or failed.
- Sync: configured org name (no token), uploaded count, remote stored events, skipped repos.
- Schedule: installed or not, the backend, and the last run result.
- Goal checker: on (backend) or off, and the last scheduled classify result.
- Hooks: repos done, or skipped.
- Failures: each one with the fix the person should run.
