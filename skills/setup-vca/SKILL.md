---
name: setup-vca
description: Install paceflow and set up Paceflow sync on this machine, so the person's coding-agent sessions reach Paceflow. Use when someone asks to set up VCA, paceflow, Paceflow sync, the sync schedule or the paceflow hooks. Safe to run again.
---

# Set up VCA / Paceflow sync

Goal: `paceflow` is installed, local history is ingested, sync is configured, events are uploaded, and a schedule keeps uploading them.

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
  1. `cargo binstall -y paceflow` (prebuilt, fast)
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

The first ingest can take several minutes. It only reads local history and writes `~/.vca/vca.db`. Show the person a few lines: sessions found, freshness, anything flagged. If ingest finds no history, say which agent histories it looks for (Claude Code, Codex, Cursor, OpenCode) and continue.

## 3. Sync configuration

```bash
paceflow sync status
```

- Output starts with `Sync Configuration` and the command exits 0: already configured, skip.
- Output says `Sync is not configured`: ask the person to run `paceflow sync config` (below).
- Output shows `Sync Configuration` but then fails with `401` or `403`: the saved token is no longer valid. Ask the person to run `paceflow sync config` and type `update` at the first prompt.

The person runs this in their own terminal (in Claude Code they can type `! paceflow sync config`):

```bash
paceflow sync config
```

It asks for the PaceFlow API base URL (the default `http://localhost:8443` is only for local development; use the URL from their Paceflow org), the organization ID or setup URL, their email, and a verification code sent to that email.

Wait until they say it is done, then run `paceflow sync status` again. Do not continue to step 4 until it exits 0.

## 4. Upload

```bash
paceflow sync push --all-projects
paceflow sync status --all-projects
```

Report the uploaded count and the remote `Stored Events`. If push says events were skipped from repos "not recognized by PaceFlow", the person must add those repositories to their Paceflow org; this is not a local error. A `401` or `403` means the saved token is not valid: go back to step 3.

## 5. Schedule

```bash
paceflow sync schedule install
paceflow sync schedule status
```

`install` is safe to repeat. It prints `already installed` or `Updated` when the binary path changed. It runs `ingest` and `sync push --all-projects` every 6 hours using launchd (macOS), systemd or cron (Linux), or Task Scheduler (Windows). If status reports a non-Paceflow schedule in the way, stop and report it; do not remove it.

## 6. Git hooks (optional)

Ask the person whether they want the Paceflow pre-commit hook, and in which repos. Explain that it blocks commits until sync is configured, and that it chains to any existing pre-commit hook. For each repo they name:

```bash
paceflow hooks status --repo <path>
paceflow hooks install --repo <path>    # only if status says it is not installed
```

Do not use `--force` unless the person asks for it; it overwrites an existing hook instead of chaining it.

## 7. Summary

End with a short summary:

- Installed: `paceflow` version, how it was installed, `vca` if present.
- Ingest: done or failed.
- Sync: configured org name (no token), uploaded count, remote stored events, skipped repos.
- Schedule: installed or not, and the backend.
- Hooks: repos done, or skipped.
- Failures: each one with the fix the person should run.
