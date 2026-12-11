# VCA local website

A small website that runs on your own computer. It connects to the coding agents you use, lists the projects they worked in, and shows whether each change to your AI setup (AGENTS.md, CLAUDE.md, skills, rules) helped delivery.

## Run it

```
python vision-demo/app/server.py
```

Your browser opens http://127.0.0.1:8787 by itself (`--no-open` to skip that, `--port` to pick another port). Starting it a second time just opens the running copy. Python 3.10+ and git are the only requirements (standard library only).

## Ready-made Windows program

Users who don't want Python or a terminal download `VCA.exe` and double-click it. It starts
the same server, opens the browser, and shows a small window that stops VCA when closed. Git is
still needed on the computer; the page shows a banner with a link when it's missing.

On the first screens, VCA.exe offers to add itself to the Start menu and desktop (`/api/shortcuts`,
made with PowerShell's WScript.Shell, no extra library). If the shortcuts point at another copy of
VCA.exe it offers to update them, and if VCA.exe is in Downloads it suggests moving it first.
Run from source, the offer is never shown.

Build it on Windows (PyInstaller can't cross-compile, so build macOS and Linux versions on those):

```
python -m pip install pyinstaller
python vision-demo/app/build_exe.py
```

This writes `vision-demo/app/dist/VCA.exe` (about 10 MB, ignored by git). The public page
downloads it from the GitHub release tagged `vca-preview`, so upload each new build there as
`VCA.exe`. That tag doesn't match `v*.*.*`, so it doesn't start the product release workflow.
The file isn't code-signed, so Windows SmartScreen shows "Windows protected your PC" until it is;
the page tells users to click More info, then Run anyway.

## Public page

`vision-demo/public/index.html` is the page a new user finds first: what VCA does, why it runs on your own computer, and the install steps for Windows, macOS and Linux. It's one static file with no dependencies, so it can be hosted anywhere (GitHub Pages, for example). To preview it locally:

```
python -m http.server 8795 --directory vision-demo/public
```

Its install steps clone the `feat/vca-vision-demo` branch of this repository and run `vision-demo/app/server.py`. Drop `--branch feat/vca-vision-demo` from the clone command once VCA is merged into the default branch.

## What a new user sees

1. **Pick your agents.** Claude Code, Codex, Cursor and OpenCode, each marked "Found on this computer" or not. GitHub Copilot is "Coming soon". Anything else can be requested (opens a GitHub issue).
2. **Find projects.** VCA reads each agent's history, one at a time, and shows what it found.
3. **Choose a project.** Every folder the agents worked in, grouped by git repository (worktrees fold into their repo), with session counts and last activity. Folders without git are hidden by default; any repo can be added by path.
4. **Explore.** The dashboard opens on the branch with the most AI-setup changes. It starts with **What needs you** (branches that stopped moving, nothing reaching the branch despite prompts, days without prompts, an unusually expensive day, a setup change still being measured) and **How it's going**: the last 7, 14, 28 or 90 days compared with the period before, a daily chart (tasks, commits, your prompts, cost, tokens) with setup changes marked, a day detail, and **Save as PDF**. Below that is a timeline with numbered flags, before/after numbers for each change, the tasks around it, an estimate of when the next verdict is due, and recommendations backed by evidence (including Paceflow when the data calls for it).

A **Guide** button is on every screen, and a 7-step tour runs the first time the dashboard opens (replay it from the Guide).

The page uses Paceflow's colours in two themes: light ("Daylight", like paceflow.io) and dark ("Constellation": navy, indigo and cyan). It follows the computer's light or dark setting until the sun/moon button picks one, and Save as PDF always prints in the light theme. The dashboard opens with a slowly turning 3D network of your prompts on the project, one glowing hub per agent, and links light up near the pointer. It is drawn on a canvas with no libraries, stands still when the computer asks for reduced motion, and the same numbers are written out in its caption and screen-reader label.

## Where the data comes from

| Agent | Read from | What is counted |
|---|---|---|
| Claude Code | `~/.claude/projects/*/*.jsonl`, plus subagent files in `*/*/subagents/` | sessions, prompts you typed, tokens and cost per day (subagents add tokens, not sessions) |
| Codex | `~/.codex/sessions/**/*.jsonl` | sessions, prompts, tokens and cost per day |
| Cursor | `Cursor/User/workspaceStorage` under `%APPDATA%` (Windows), `~/Library/Application Support` (macOS) or `~/.config` (Linux) | AI requests per workspace, counted as prompts (Cursor stores no tokens) |
| OpenCode | `~/.local/share/opencode/opencode.db` | sessions, prompts, tokens; its recorded cost when present |

Prompts are counts only: tool results, slash-command echoes, interruptions and hidden meta messages are not counted, and no text reaches the page. Days are local calendar days.

Cost is an estimate from token counts at list prices (`PRICES` in `server.py`, as of November 2026). Claude cache reads, 5-minute and 1-hour cache writes are priced separately. Codex's `input_tokens` includes cached input, so only the rest is priced as fresh input, and its `output_tokens` already includes reasoning, so reasoning is not added again. Tokens from a model with no known price are shown as unpriced and the cost as "≥".

"Waiting work" lists branches not yet merged into the repo's default branch (`origin/HEAD`, else a local `main` or `master`), whichever branch you view.

Git analysis reuses `vision-demo/extract.py` (rules in `vision-demo/RULES.md`).

## Tests

```
python -m unittest discover -s vision-demo/app/tests -v
```

They build a fake home folder (one session per agent) and a throwaway git repo, then exercise the readers, project grouping, analysis and the HTTP safety checks.

## Privacy and safety

- The server listens on 127.0.0.1 only and rejects requests whose Host isn't localhost.
- Agent history is opened read-only. The page receives only dates and counts, never prompts, replies or code.
- Analysis runs only on projects from the scan or on folders you add that are git repositories. Branch names are checked with `git rev-parse --verify` before use.

## Known limits

- The first scan reads the whole agent history (a few seconds for about 600 MB). Later scans reuse a cached result for 10 minutes.
- Only this computer's history is visible. Teammates' AI work is not counted.
- Folders added by hand are remembered by your browser and re-checked on every scan; "Forget this folder" removes one.
