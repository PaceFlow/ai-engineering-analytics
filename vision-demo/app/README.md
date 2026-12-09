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
4. **Explore.** The dashboard opens on the branch with the most AI-setup changes. It shows a timeline with numbered flags, before/after numbers for each change, the tasks around it, an estimate of when the next verdict is due, and recommendations backed by evidence (including Paceflow when the data calls for it).

A **Guide** button is on every screen, and a 5-step tour runs the first time the dashboard opens (replay it from the Guide).

## Where the data comes from

| Agent | Read from | What is counted |
|---|---|---|
| Claude Code | `~/.claude/projects/*/*.jsonl` | sessions, output tokens per day |
| Codex | `~/.codex/sessions/**/*.jsonl` | sessions, output tokens per day |
| Cursor | `Cursor/User/workspaceStorage` under `%APPDATA%` (Windows), `~/Library/Application Support` (macOS) or `~/.config` (Linux) | AI requests per workspace (Cursor stores no tokens) |
| OpenCode | `~/.local/share/opencode/opencode.db` | sessions, output tokens when recorded |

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
