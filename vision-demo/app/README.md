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

This writes `vision-demo/app/dist/VCA.exe` (about 14 MB, ignored by git). The public page
downloads it from the GitHub release tagged `vca-preview`, so upload each new build there as
`VCA.exe`. That tag doesn't match `v*.*.*`, so it doesn't start the product release workflow.
The file isn't code-signed, so Windows SmartScreen shows "Windows protected your PC" until it is;
the page tells users to click More info, then Run anyway.

## Public page

`vision-demo/public/index.html` is the page a new user finds first: what VCA does, why it runs on your own computer, and the install steps for Windows, macOS and Linux. It's a static page with no dependencies, so it can be hosted anywhere (GitHub Pages, for example). Its **Try the demo** button opens `demo.html` beside it: a design preview with example numbers, not a VCA feature. To preview it locally:

```
python -m http.server 8795 --directory vision-demo/public
```

Its install steps clone the `feat/vca-vision-demo` branch of this repository and run `vision-demo/app/server.py`. Drop `--branch feat/vca-vision-demo` from the clone command once VCA is merged into the default branch.

## What a new user sees

1. **Pick AI tools.** Claude Code, Codex, Cursor and OpenCode, each marked "Found" or "Not found".
2. **Choose a project.** Every git project the tools worked in. Any other folder can be added by path.
3. **See the dashboard.** One page, top to bottom: whether your AI setup changes helped, the AI results with graphs (see below), a short to-do list, activity per day (tasks, commits, prompts, cost), the list of setup changes with before and after numbers, and branches not merged yet. It opens on the branch with the most AI setup changes; the Branch menu switches to another.

The look is simple on purpose: an indigo title band, serif headings, smooth rounded controls, simple graphs and short text, with no pictures or 3D. It opens in light mode until you pick dark. **Save as PDF** always prints in light.

## AI results

This section is the `vca` command line as graphs. It has the same four reports (`vca session`,
`delivery`, `quality`, `cost`) and an Overview with the four headline numbers of `vca tui`. Pick a
number to see it compared by AI model, AI tool or task, and week by week. Good, Fair and Poor use the
limits of `vca tui` and only appear with at least 5 sessions or commits behind the number.

`cli_reports.py` reads the command line's database (`~/.vca/vca.db`) read-only, with the same
formulas as `crates/vca/src/analytics.rs`. **Update** runs `vca ingest`, which reads the agents' history
and your commits into that database; on first use it imports an older Paceflow database if there is
one and leaves the original in place. If a GitHub token was saved for the command line, `ingest` also
asks GitHub about pull requests. Otherwise nothing leaves the computer.

The program is looked for inside VCA.exe, then in `target/release` and `target/debug`, then on PATH.
Build it before building VCA.exe so it gets bundled:

```
cargo build --release -p vibe-coding-analytics
```

Without it the rest of the dashboard still works, and this section says what is missing.

## Where the data comes from

| Agent | Read from | What is counted |
|---|---|---|
| Claude Code | `~/.claude/projects/*/*.jsonl`, plus subagent files in `*/*/subagents/` | sessions, prompts you typed, tokens and cost per day (subagents add tokens, not sessions) |
| Codex | `~/.codex/sessions/**/*.jsonl` | sessions, prompts, tokens and cost per day |
| Cursor | `Cursor/User/workspaceStorage` under `%APPDATA%` (Windows), `~/Library/Application Support` (macOS) or `~/.config` (Linux) | AI requests per workspace, counted as prompts (Cursor stores no tokens) |
| OpenCode | `~/.local/share/opencode/opencode.db` | sessions, prompts, tokens; its recorded cost when present |

Prompts are counts only: tool results, slash-command echoes, interruptions and hidden meta messages are not counted, and no text reaches the page. Days are local calendar days.

Cost is an estimate from token counts at list prices (`PRICES` in `server.py`, as of November 2026). Claude cache reads, 5-minute and 1-hour cache writes are priced separately. Codex's `input_tokens` includes cached input, so only the rest is priced as fresh input, and its `output_tokens` already includes reasoning, so reasoning is not added again. Tokens from a model with no known price are not priced, and the cost is shown with a "+".

The "not merged" list holds branches not yet merged into the repo's default branch (`origin/HEAD`, else a local `main` or `master`), whichever branch you view.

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
