---
name: setup-vca
description: Install paceflow and set up Paceflow sync on this machine, so the person's coding-agent sessions reach Paceflow. Use when someone asks to set up VCA, paceflow, Paceflow sync, the sync schedule or the paceflow hooks. Safe to run again.
---

# Set up VCA / Paceflow sync

Goal: `paceflow` is installed, local history is ingested, sync is configured, events are uploaded, and a schedule keeps uploading them. Optionally, the goal checker adds goal outcomes in the background.

This skill describes the first paceflow release after 0.4.0. paceflow 0.4.0 and older behave differently: `sync config` offers a local URL as its default (type the API URL from the setup URL instead, for example `https://app.paceflow.io`), `sync status` exits 0 even when sync is not configured (read its output, not only the exit code), `schedule install` does not check sync first, the first scheduled run comes 6 hours after install, and `schedule status` has no `Last run` lines. If `cargo search paceflow` shows a newer version than the installed one, upgrade in step 1.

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
- `paceflow` present but older: ask, then upgrade. If `paceflow upgrade --help` works, run `paceflow upgrade`: it uses the install method of the current binary and keeps config and the schedule. Older versions have no `upgrade` command; upgrade them with the same commands as an install.
- `paceflow` missing: install with the first option that works.
  1. `cargo binstall -y paceflow` (prebuilt, fast). Use it only when `cargo binstall --version` worked. Do not install `cargo-binstall` first.
  2. Release archive (prebuilt, no Rust needed). Use it when `cargo binstall` is missing and the platform has an archive. Assets on <https://github.com/PaceFlow/ai-engineering-analytics/releases/latest>:

     | Platform | Asset |
     | --- | --- |
     | macOS Apple Silicon (`uname -m` prints `arm64`) | `paceflow-aarch64-apple-darwin.tar.gz` |
     | macOS Intel (`uname -m` prints `x86_64`) | `paceflow-x86_64-apple-darwin.tar.gz` |
     | Linux x86_64 | `paceflow-x86_64-unknown-linux-gnu.tar.gz` |
     | Windows x86_64 | `paceflow-x86_64-pc-windows-msvc.zip` |

     ```bash
     # macOS / Linux
     asset=paceflow-aarch64-apple-darwin   # or paceflow-x86_64-apple-darwin, paceflow-x86_64-unknown-linux-gnu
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

     If the download returns 404, that release has no archive for this platform: go to option 3. If `~/.local/bin` is not on `PATH`, tell the person how to add it (see `packaging/INSTALL.md`). Do not edit shell profiles without asking.
  3. `cargo install --locked paceflow` (compiles, takes a few minutes; needs `cargo`). Other platforms only have this option.

Confirm with `paceflow --version` from a new shell. Stop here if `paceflow` is still not on `PATH`.

## 2. First ingest and a short report

```bash
paceflow ingest
paceflow status
paceflow session --all-projects --overall
```

The first ingest can take 10 minutes or more on a machine with a long agent history. Run it with a long command timeout (at least 20 minutes, for example `timeout: 1200000` in Claude Code), in the foreground. Do not background it and do not kill it because it is quiet. It only reads local history and writes `~/.vca/vca.db`. Show the person a few lines: sessions found, freshness, anything flagged. A `pricing: using cached/bundled LiteLLM prices (...)` line means the price list could not be downloaded; ingest still finishes with the bundled prices, so it is not a failure. If ingest finds no history, say which agent histories it looks for (Claude Code, Codex, Cursor, OpenCode) and continue.

## 3. Sync configuration

```bash
paceflow sync status --all-projects
```

Always pass `--all-projects`. Without it, `sync status` scopes to the current git repo and fails when run outside one.

- Exit 0 and output starts with `Sync Configuration`: already configured, skip to step 4.
- Exit non-zero with `Sync is not configured`: ask the person to run `paceflow sync config` (below).
- Exit non-zero with `401` or `403`: the saved token is no longer valid. Ask the person to run `paceflow sync config` and type `update` at the first prompt. A rejected token looks like this:

  ```text
  Sync Configuration
  Base URL: https://app.paceflow.io (saved)
  Organization: SyncTest (01J...) (saved)
  Token: configured (saved)
  ...
  Org Project Eligibility
  Warning: could not load recognized repositories: sync request failed: 401 Unauthorized {"detail":"Invalid sync token"}
  Error: the saved sync token was rejected; run `paceflow sync config` and type `update`

  Caused by:
      sync request failed: 401 Unauthorized {"detail":"Invalid sync token"}
  ```

- Exit non-zero with `could not reach PaceFlow`: the network is down or the saved API URL is wrong. Show the person the URL from the `Base URL:` line. If it is wrong, they run `paceflow sync config` and type `update`.
- Exit non-zero for another reason: report the message and stop.

The person runs this in their own terminal (in Claude Code they can type `! paceflow sync config`):

```bash
paceflow sync config
```

It asks for:

1. The setup URL. The person copies it in Paceflow from Settings > Credentials > Person CLI Sync. It looks like `https://app.paceflow.io/organizations/<id>`. The API URL is taken from it, so there is no URL to type. A bare organization ID also works and uses `https://app.paceflow.io`.
2. Their email, then the verification code sent to that email.

It prints `Using PaceFlow API <url> (...)`. Only if the person says their org is on another Paceflow server (for example staging), they run `paceflow sync config --base-url <url>` instead.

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

`install` checks the sync config against Paceflow first. If sync is not configured or the token is rejected, it exits non-zero and installs nothing: go back to step 3. Otherwise it is safe to repeat. It prints `Installed`, `Updated` (the binary path changed) or `already installed`. It runs `ingest`, the goal checker from step 6 if it is on, and `sync push --all-projects` every 6 hours using launchd (macOS), systemd or cron (Linux), or Task Scheduler (Windows). On `Installed` or `Updated`, the first run starts right away in the background. If status reports a non-Paceflow schedule in the way, stop and report it; do not remove it.

The pre-commit hook from step 7 also installs this schedule on its first commit once sync is configured. On macOS that means a `dev.paceflow.sync` launchd job can appear after a commit even if you skipped this step.

An installed schedule is not proof that it works. Check that a run succeeded:

- `paceflow sync schedule status` prints `Last run: <time> (<result>)` and `Last successful run: <time>`. You want a `Last successful run` from the last 6 hours.
- Right after a fresh install, `Last run: never` or `Lock: held by a running sync` means the first run is still going. The first ingest can take 10 minutes or more. Check again later, or ask the person whether you may run one pass in the foreground with `paceflow sync schedule run` (use the long timeout from step 2). If the background run still holds the lock, that pass is skipped; wait and check status again.
- `Last run: ... (skipped: another scheduled sync is already running (pid N))` together with `Lock: stale` means an old run died and left its lock. The next run removes it. Run `paceflow sync schedule run` once to confirm.
- `Last run: ... (failed: ...)`: report the message, and the last lines of `~/.paceflow/logs/sync-schedule.log` (Windows: `%USERPROFILE%\.paceflow\logs\sync-schedule.log`). Every line there starts with a timestamp; output from the scheduled `ingest` and `push` steps is tagged `[ingest]` and `[push]`.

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

Ask the person whether they want the Paceflow pre-commit hook, and in which repos. Explain that it blocks commits until sync is configured, that it installs the sync schedule from step 5 on the first commit if it is missing, and that it chains to any existing pre-commit hook. For each repo they name:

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
