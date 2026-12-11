"""VCA local website: connect your coding agents, pick a project, explore delivery.

Runs only on this computer (127.0.0.1). Reads agent history read-only and returns
numbers to the page: dates, token counts, session counts. Never prompts or code.

    python vision-demo/app/server.py            # then open http://127.0.0.1:8787
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import os
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

HERE = Path(__file__).resolve().parent
FROZEN = bool(getattr(sys, "frozen", False))  # running as the packaged VCA program (VCA.exe)
sys.path.insert(0, str(HERE.parent))
import extract  # noqa: E402  (VCA analysis: tasks, config changes, verdicts)

HOME = Path.home()


def cursor_root(platform: str, home: Path, env: dict) -> Path:
    """Where Cursor keeps per-workspace state on each operating system."""
    if platform.startswith("win"):
        return Path(env.get("APPDATA") or home / "AppData" / "Roaming") / "Cursor" / "User" / "workspaceStorage"
    if platform == "darwin":
        return home / "Library" / "Application Support" / "Cursor" / "User" / "workspaceStorage"
    return Path(env.get("XDG_CONFIG_HOME") or home / ".config") / "Cursor" / "User" / "workspaceStorage"

AGENTS = [
    {"id": "claude", "name": "Claude Code", "where": "~/.claude/projects"},
    {"id": "codex", "name": "Codex", "where": "~/.codex/sessions"},
    {"id": "cursor", "name": "Cursor", "where": "Cursor workspace storage"},
    {"id": "opencode", "name": "OpenCode", "where": "~/.local/share/opencode"},
    {"id": "copilot", "name": "GitHub Copilot", "where": None, "soon": True},
]


def agent_paths() -> dict:
    return {
        "claude": HOME / ".claude" / "projects",
        "codex": HOME / ".codex" / "sessions",
        "cursor": cursor_root(sys.platform, HOME, os.environ),
        "opencode": HOME / ".local" / "share" / "opencode" / "opencode.db",
    }


def day_of(ts) -> str | None:
    """Local calendar date (this computer's time zone) from an ISO string or epoch milliseconds.

    Local, not UTC, so "a day" on the page is the day the person lived, as it is for git commits."""
    try:
        if isinstance(ts, (int, float)):
            return datetime.fromtimestamp(ts / 1000, timezone.utc).astimezone().date().isoformat()
        if not isinstance(ts, str) or len(ts) < 10:
            return None
        if len(ts) == 10:
            return ts
        d = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return (d.astimezone() if d.tzinfo else d).date().isoformat()
    except (OverflowError, OSError, ValueError):
        return ts[:10] if isinstance(ts, str) and len(ts) >= 10 else None


# ----------------------------------------------------------------- prices
# US dollars per million tokens: (input, cache read, cache write 5 min, cache write 1 h, output).
# Claude: Anthropic list prices (November 2026); cache writes are 1.25x input for 5 minutes and
# 2x for 1 hour. OpenAI: the prices in VCA's own table (crates/vca/src/cost/pricing.rs).
# Checked in order, so a longer name must come before any name it contains.
PRICED_AS_OF = "November 2026"
PRICES = [
    ("claude-fable-5-2", (8.0, 0.20, 10.0, 16.0, 40.0)),
    ("claude-mythos-5-2", (8.0, 0.20, 10.0, 16.0, 40.0)),
    ("claude-fable-5-1", (10.0, 0.25, 12.5, 20.0, 50.0)),
    ("claude-opus-5-5", (4.0, 0.20, 5.0, 8.0, 20.0)),
    ("claude-opus-5", (5.0, 0.50, 6.25, 10.0, 25.0)),
    ("claude-sonnet-5-5", (2.0, 0.10, 2.5, 4.0, 10.0)),
    ("claude-sonnet-5", (2.0, 0.20, 2.5, 4.0, 10.0)),
    ("claude-haiku-5-5", (0.10, 0.01, 0.125, 0.20, 0.50)),
    ("claude-opus-4-8", (5.0, 0.50, 6.25, 10.0, 25.0)),
    ("claude-opus-4-7", (5.0, 0.50, 6.25, 10.0, 25.0)),
    ("claude-opus-4-6", (5.0, 0.50, 6.25, 10.0, 25.0)),
    ("claude-opus-4-5", (5.0, 0.50, 6.25, 10.0, 25.0)),
    ("claude-opus-4", (15.0, 1.50, 18.75, 30.0, 75.0)),
    ("claude-sonnet-4", (3.0, 0.30, 3.75, 6.0, 15.0)),
    ("claude-haiku-4-5", (1.0, 0.10, 1.25, 2.0, 5.0)),
    ("gpt-5.5", (5.0, 0.50, 5.0, 5.0, 30.0)),
    ("gpt-5.4-mini", (0.75, 0.075, 0.75, 0.75, 4.5)),
    ("gpt-5", (2.5, 0.25, 2.5, 2.5, 15.0)),
]


def price_for(model: str | None):
    m = (model or "").strip().lower()
    for prefix in ("codex/", "openai/", "claude/", "anthropic/"):
        if m.startswith(prefix):
            m = m[len(prefix):]
    return next((p for key, p in PRICES if key in m), None)


def cost_usd(model, fresh=0, read=0, write5=0, write1h=0, out=0) -> float | None:
    """Estimated cost of one request at list prices, or None when the model has no known price."""
    p = price_for(model)
    if p is None:
        return None
    return (fresh * p[0] + read * p[1] + write5 * p[2] + write1h * p[3] + out * p[4]) / 1e6


class Day:
    """Per-day numbers for one session. Only counts and token numbers, never text."""

    def __init__(self):
        self.out = defaultdict(int)        # output tokens (the existing weekly AI chart)
        self.tok = defaultdict(int)        # every token: input, cache and output
        self.prompts = defaultdict(int)    # messages you typed to the agent
        self.cost = defaultdict(float)     # estimated US dollars, priced models only
        self.unpriced = defaultdict(int)   # tokens from models without a known price

    def usage(self, day, model, fresh=0, read=0, write5=0, write1h=0, out=0):
        if not day:
            return
        total = fresh + read + write5 + write1h + out
        self.out[day] += out
        self.tok[day] += total
        c = cost_usd(model, fresh, read, write5, write1h, out)
        if c is None:
            self.unpriced[day] += total
        else:
            self.cost[day] += c

    def fields(self) -> dict:
        return {"days": dict(self.out), "out": sum(self.out.values()), "tok": dict(self.tok),
                "prompts": dict(self.prompts), "cost": {d: round(v, 4) for d, v in self.cost.items()},
                "unpriced": dict(self.unpriced)}


# ----------------------------------------------------------------- session readers
# Each reader returns sessions: {agent, id, cwd, start, end, out, days: {date: output tokens},
# tok, prompts, cost, unpriced: {date: number}}

_file_cache: dict = {}


def _cached(path: Path, fn):
    try:
        st = path.stat()
    except OSError:
        return None
    key = (str(path), st.st_mtime, st.st_size)
    if key not in _file_cache:
        _file_cache[key] = fn(path)
    return _file_cache[key]


def _claude_prompt(d: dict) -> bool:
    """A message the person typed: not a tool result, command echo, interruption or summary."""
    if d.get("isMeta") or d.get("isSidechain") or d.get("isCompactSummary") or "toolUseResult" in d:
        return False
    content = (d.get("message") or {}).get("content")
    if isinstance(content, list):
        if any(isinstance(b, dict) and b.get("type") == "tool_result" for b in content):
            return False
        texts = [b.get("text", "") for b in content if isinstance(b, dict) and b.get("type") == "text"]
        content = texts[0] if texts else ""
    if not isinstance(content, str) or not content.strip():
        return False
    s = content.lstrip()
    return not (s.startswith("<") or s.startswith("[Request interrupted") or s.startswith("Caveat:"))


def _read_claude_file(path: Path):
    cwd, first, last, sid = None, None, None, path.stem
    per_msg: dict = {}
    day = Day()
    with open(path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if cwd and '"output_tokens"' not in line and ('"user"' not in line or '"tool_use_id"' in line):
                continue  # only usage lines and typed prompts matter; tool results can be huge
            if '"cwd"' not in line:
                continue
            try:
                d = json.loads(line)
            except ValueError:
                continue
            cwd = cwd or d.get("cwd")
            ts = d.get("timestamp")
            if ts:
                first = first or ts
                last = ts
            if d.get("type") == "user" and ts and _claude_prompt(d):
                day.prompts[day_of(ts)] += 1
            elif d.get("type") == "assistant":
                msg = d.get("message") or {}
                usage = msg.get("usage") or d.get("usage") or {}
                mid = msg.get("id") or d.get("uuid")
                out = int(usage.get("output_tokens") or 0)
                # A streamed message is written several times; keep its final (largest) usage.
                if mid and ts and out >= per_msg.get(mid, (0,))[0]:
                    per_msg[mid] = (out, day_of(ts), msg.get("model"), usage)
    if not cwd or not first:
        return None
    for out, d, model, u in per_msg.values():
        cc = u.get("cache_creation") or {}
        w1h = int(cc.get("ephemeral_1h_input_tokens") or 0)
        w5 = int(u.get("cache_creation_input_tokens") or 0) - w1h
        day.usage(d, model, fresh=int(u.get("input_tokens") or 0), read=int(u.get("cache_read_input_tokens") or 0),
                  write5=max(w5, 0), write1h=w1h, out=out)
    return {"agent": "claude", "id": sid, "cwd": cwd, "start": day_of(first), "end": day_of(last), **day.fields()}


def read_claude() -> list:
    root = agent_paths()["claude"]
    out = []
    for f in root.glob("*/*.jsonl"):
        s = _cached(f, _read_claude_file)
        if s:
            out.append(s)
    # Subagents write their own files. Their tokens are real spend, but they aren't sessions you ran.
    for f in root.glob("*/*/subagents/*.jsonl"):
        s = _cached(f, _read_claude_file)
        if s:
            out.append({**s, "subagent": True})
    return out


def _read_codex_file(path: Path):
    cwd, first, last, model = None, None, None, None
    day = Day()
    with open(path, encoding="utf-8", errors="replace") as fh:
        for i, line in enumerate(fh):
            if i and '"token_count"' not in line and '"session_meta"' not in line \
                    and '"turn_context"' not in line and '"user_message"' not in line:
                continue
            try:
                d = json.loads(line)
            except ValueError:
                continue
            ts = d.get("timestamp")
            p = d.get("payload") or {}
            if d.get("type") == "session_meta":
                cwd = p.get("cwd")
                first = p.get("timestamp") or ts
            elif d.get("type") == "turn_context":
                model = p.get("model") or model
            elif p.get("type") == "user_message" and ts:
                day.prompts[day_of(ts)] += 1
            elif p.get("type") == "token_count":
                last = ts or last
                u = (p.get("info") or {}).get("last_token_usage") or {}
                if u and ts:
                    # Codex input includes the cached part, and output already includes reasoning.
                    inp, cached = int(u.get("input_tokens") or 0), int(u.get("cached_input_tokens") or 0)
                    day.usage(day_of(ts), model, fresh=max(inp - cached, 0), read=cached,
                              out=int(u.get("output_tokens") or 0))
    if not cwd or not first:
        return None
    return {"agent": "codex", "id": path.stem, "cwd": cwd, "start": day_of(first),
            "end": day_of(last or first), **day.fields()}


def read_codex() -> list:
    root = agent_paths()["codex"]
    return [s for f in root.rglob("*.jsonl") if (s := _cached(f, _read_codex_file))]


def read_cursor() -> list:
    """Cursor keeps AI requests per workspace; it does not record token counts.

    Each request is one you started, so requests count as your prompts."""
    out = []
    for ws in agent_paths()["cursor"].glob("*/workspace.json"):
        try:
            folder = json.loads(ws.read_text(encoding="utf-8")).get("folder", "")
        except (OSError, ValueError):
            continue
        if not folder.startswith("file:///"):
            continue
        path = unquote(folder[len("file://"):])  # keeps the leading / on macOS and Linux
        if len(path) > 2 and path[0] == "/" and path[2] == ":":  # /c:/Users/... on Windows
            path = path[1].upper() + path[2:]
        db = ws.parent / "state.vscdb"
        days: dict = defaultdict(int)
        try:
            con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
            row = con.execute("select value from ItemTable where key='aiService.generations'").fetchone()
            con.close()
            for g in json.loads(row[0]) if row else []:
                d = day_of(g.get("unixMs"))
                if d:
                    days[d] += 1
        except (sqlite3.Error, ValueError, TypeError):
            pass
        if not days:
            continue
        out.append({"agent": "cursor", "id": ws.parent.name, "cwd": str(Path(path)),
                    "start": min(days), "end": max(days), "out": 0, "requests": sum(days.values()),
                    "days": {}, "tok": {}, "prompts": dict(days), "cost": {}, "unpriced": {}})
    return out


def read_opencode() -> list:
    db = agent_paths()["opencode"]
    if not db.exists():
        return []
    out = []
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        sessions = con.execute("select id, directory, time_created, time_updated from session").fetchall()
        per = defaultdict(Day)
        for sid, created, data in con.execute("select session_id, time_created, data from message"):
            try:
                m = json.loads(data)
            except (ValueError, TypeError):
                continue
            if not isinstance(m, dict):
                continue
            d = day_of(created)
            if m.get("role") == "user":
                per[sid].prompts[d] += 1
                continue
            t = m.get("tokens") or {}
            if not isinstance(t, dict):
                continue
            cache = t.get("cache") or {}
            fresh, o = int(t.get("input") or 0), int(t.get("output") or 0) + int(t.get("reasoning") or 0)
            read, write = int(cache.get("read") or 0), int(cache.get("write") or 0)
            if not (fresh or o or read or write):
                continue
            recorded = m.get("cost")
            if isinstance(recorded, (int, float)) and recorded > 0:  # OpenCode's own figure wins
                day = per[sid]
                day.out[d] += o
                day.tok[d] += fresh + o + read + write
                day.cost[d] += float(recorded)
            else:
                per[sid].usage(d, m.get("modelID"), fresh=fresh, read=read, write5=write, out=o)
        con.close()
    except sqlite3.Error:
        return []
    for sid, directory, created, updated in sessions:
        out.append({"agent": "opencode", "id": sid, "cwd": directory, "start": day_of(created),
                    "end": day_of(updated), **per[sid].fields()})
    return out


READERS = {"claude": read_claude, "codex": read_codex, "cursor": read_cursor, "opencode": read_opencode}

# ----------------------------------------------------------------- projects

_root_cache: dict = {}


def git_root(cwd: str) -> tuple[str, bool]:
    """Main repository root for a folder (worktrees fold into their repo), else the folder."""
    if cwd in _root_cache:
        return _root_cache[cwd]
    res = (os.path.normpath(cwd), False)
    if os.path.isdir(cwd):
        try:
            p = subprocess.run(["git", "-C", cwd, "rev-parse", "--path-format=absolute", "--git-common-dir"],
                               capture_output=True, text=True, timeout=10)
            if p.returncode == 0 and p.stdout.strip():
                common = Path(p.stdout.strip())
                root = common.parent if common.name == ".git" else common
                res = (os.path.normpath(str(root)), True)
        except (OSError, subprocess.SubprocessError):
            pass
    _root_cache[cwd] = res
    return res


def pid(path: str) -> str:
    return hashlib.sha256(os.path.normcase(path).encode()).hexdigest()[:12]


STATE = {"sessions": [], "projects": {}, "scanned_at": None, "manual": set()}
LOCK = threading.Lock()


def add_folder(folder: str) -> str:
    """Validate a folder the user typed and remember it for this run. Returns the repo root."""
    folder = str(folder or "").strip().strip('"')
    if not folder or not os.path.isdir(folder):
        raise ValueError("That folder doesn't exist on this computer.")
    root, is_git = git_root(folder)
    if not is_git:
        raise ValueError("That folder isn't a git repository, so there's no history to read.")
    STATE["manual"].add(root)
    return root


def scan(agents: list[str], folders: list[str] = ()) -> dict:
    for f in folders:  # folders the user added earlier, remembered by the page
        try:
            add_folder(f)
        except ValueError:
            pass  # moved or deleted since; the page drops it
    sessions, per_agent = [], {}
    for a in agents:
        if a not in READERS:
            continue
        t = time.time()
        try:
            got = READERS[a]()
        except Exception as exc:  # a broken history file must not break the page
            got, per_agent[a] = [], {"error": str(exc)}
        per_agent.setdefault(a, {}).update({"sessions": sum(1 for g in got if not g.get("subagent")),
                                            "ms": int((time.time() - t) * 1000)})
        sessions += got
    projects: dict = {}
    for s in sessions:
        root, is_git = git_root(s["cwd"])
        s["root"] = root
        p = projects.setdefault(pid(root), {
            "id": pid(root), "path": root, "name": Path(root).name or root, "git": is_git,
            "exists": os.path.isdir(root), "agents": {}, "last": None, "first": None})
        ag = p["agents"].setdefault(s["agent"], {"sessions": 0, "out": 0, "requests": 0})
        ag["sessions"] += 0 if s.get("subagent") else 1
        ag["out"] += s["out"]
        ag["requests"] += s.get("requests", 0)
        p["last"] = max(filter(None, [p["last"], s["end"]]))
        p["first"] = min(filter(None, [p["first"], s["start"]]))
    for root in STATE["manual"]:
        projects.setdefault(pid(root), {"id": pid(root), "path": root, "name": Path(root).name, "git": True,
                                        "exists": True, "agents": {}, "last": None, "first": None,
                                        "manual": True})
    with LOCK:
        STATE.update(sessions=sessions, projects=projects, scanned_at=time.time(), agents=agents)
    return {"agents": per_agent, "projects": sorted(projects.values(), key=lambda p: (
        not p["git"], -(sum(a["sessions"] for a in p["agents"].values())), p["name"].lower()))}


def detect() -> list:
    paths = agent_paths()
    out = []
    for a in AGENTS:
        p = paths.get(a["id"])
        found = bool(p and p.exists())
        out.append({**a, "found": found, "where": str(p) if found else None})
    return out


# ----------------------------------------------------------------- analysis

SETUP_PATHSPECS = [":(glob)" + ("**/" + p[2:] if p.startswith("*/") else p.replace("/*", "/**"))
                   for p in extract.SETUP_PATTERNS]


def git_out(repo: str, *args: str) -> str:
    p = subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True, timeout=60,
                       encoding="utf-8", errors="replace")
    return p.stdout if p.returncode == 0 else ""


def branches(repo: str) -> dict:
    """Branches with the number of AI-setup changes on each one's first-parent history.

    Two git calls in all: one lists which first-parent commits touch setup files, one gives
    each commit's first parent; the per-branch counts are then walked here.
    """
    current = git_out(repo, "rev-parse", "--abbrev-ref", "HEAD").strip()
    rows = [line.split("\x00") for line in git_out(
        repo, "for-each-ref", "--sort=-committerdate",
        "--format=%(objectname)%00%(refname)%00%(refname:short)%00%(committerdate:iso-strict)",
        "refs/heads", "refs/remotes").splitlines()]
    rows = [(r[0], r[2], r[1].startswith("refs/heads/"), day_of(r[3])) for r in rows
            if len(r) == 4 and not r[1].endswith("/HEAD")][:40]
    tips = sorted({sha for sha, *_ in rows})
    touched = set(git_out(repo, "rev-list", "--first-parent", *tips, "--", *SETUP_PATHSPECS).split()) if tips else set()
    parent = {}
    for line in (git_out(repo, "rev-list", "--first-parent", "--parents", *tips).splitlines() if tips else []):
        ids = line.split()
        parent[ids[0]] = ids[1] if len(ids) > 1 else None
    memo: dict = {}

    def count(sha):
        chain = []
        while sha and sha not in memo:
            chain.append(sha)
            sha = parent.get(sha)
        n = memo.get(sha, 0) if sha else 0
        for c in reversed(chain):
            n += c in touched
            memo[c] = n
        return n

    out = [{"ref": short, "changes": count(sha), "local": local, "last": last} for sha, short, local, last in rows]
    best = max(out, key=lambda b: b["changes"], default=None)
    return {"current": current, "branches": out,
            "suggested": best["ref"] if best and best["changes"] else current}


def valid_ref(repo: str, ref: str) -> bool:
    return bool(ref) and not ref.startswith("-") and bool(git_out(repo, "rev-parse", "--verify", "--quiet", ref + "^{commit}"))


def setup_diff(repo: str, a: str, b: str, limit: int = 20) -> dict:
    """Changes to the AI setup that one branch has and the other doesn't, newest first.

    Walks first parents only, the same history the branch counts use, so a merged
    feature branch counts once, as the merge that brought it in."""
    def only(x, y):
        out = []
        raw = git_out(repo, "log", "--first-parent", "--diff-merges=first-parent", "--name-only",
                      "--format=%x01%h%x00%cI%x00%s", f"-{limit}", x, "^" + y, "--", *SETUP_PATHSPECS)
        for block in raw.split("\x01")[1:]:
            head, _, files = block.partition("\n")
            parts = head.split("\x00")
            if len(parts) != 3:
                continue
            out.append({"sha": parts[0], "date": day_of(parts[1]), "subject": parts[2],
                        "files": [f for f in files.splitlines() if f.strip()]})
        return out
    return {"a_only": only(a, b), "b_only": only(b, a)}


# Git analysis depends only on the repo and the commit the branch points at, so it is kept
# until the branch moves. The AI part is cheap and always rebuilt from the latest scan.
_git_cache: dict = {}
_GIT_CACHE_MAX = 24


def git_analysis(repo: str, ref: str) -> tuple[dict, int]:
    sha = git_out(repo, "rev-parse", "--verify", "--quiet", ref + "^{commit}").strip()
    key = (os.path.normcase(repo), sha or ref)
    hit = _git_cache.pop(key, None)
    if hit is None:
        data = extract.build(Path(repo), ref)
        authors = [l for l in git_out(repo, "shortlog", "-sn", "--no-merges", ref).splitlines() if l.strip()]
        hit = (data, len(authors))
        while len(_git_cache) >= _GIT_CACHE_MAX:
            _git_cache.pop(next(iter(_git_cache)))
    _git_cache[key] = hit  # most recently used last
    return hit


def analyze(project: dict, ref: str) -> dict:
    repo = project["path"]
    built, n_authors = git_analysis(repo, ref)
    data = dict(built)  # top-level copy: ai and project are added per request
    weeks = [w["week"] for w in data["weeks"]]
    ai = {a: [0] * len(weeks) for a in READERS}
    sessions_in = [s for s in STATE["sessions"] if s.get("root") == repo]
    idx = {w: i for i, w in enumerate(weeks)}
    first_ai = None
    for s in sessions_in:
        if s["days"]:  # only agents that record tokens (Cursor doesn't)
            first_ai = min(filter(None, [first_ai, min(s["days"])]))
        days = s["days"] or {}
        for d, v in days.items():
            wk = extract.iso_week(datetime.fromisoformat(d))
            if wk in idx:
                ai[s["agent"]][idx[wk]] += v
    data["ai"] = {
        "weekly": ai,
        "first_day": first_ai,
        "sessions": {a: sum(1 for s in sessions_in if s["agent"] == a and not s.get("subagent")) for a in READERS},
        "cursor_requests": sum(s.get("requests", 0) for s in sessions_in),
        "scanned_agents": STATE.get("agents", []),
    }
    data["project"] = {"id": project["id"], "name": project["name"], "path": repo,
                       "authors": n_authors, "ref": ref}
    data["daily_ai"] = daily_ai(sessions_in)
    base = trunk(repo) or ref
    data["wip"] = open_work(repo, base)
    data["wip_base"] = base
    data["today"] = datetime.now().astimezone().date().isoformat()
    data["prices"] = {"as_of": PRICED_AS_OF}
    return data


def daily_ai(sessions: list) -> dict:
    """{date: {prompts: {agent: n}, tok, cost, unpriced, sessions}} across this project's sessions."""
    out: dict = {}
    for s in sessions:
        seen = set()
        for field in ("prompts", "tok", "cost", "unpriced"):
            for d, v in (s.get(field) or {}).items():
                if not d or not v:
                    continue
                row = out.setdefault(d, {"prompts": {}, "tok": 0, "cost": 0.0, "unpriced": 0, "sessions": 0})
                if field == "prompts":
                    row["prompts"][s["agent"]] = row["prompts"].get(s["agent"], 0) + v
                else:
                    row[field] += v
                if d not in seen and not s.get("subagent"):
                    row["sessions"] += 1
                    seen.add(d)
    for row in out.values():
        row["cost"] = round(row["cost"], 4)
    return dict(sorted(out.items()))


def trunk(repo: str) -> str | None:
    """The branch work is delivered to: the remote's default branch, else a local main or master."""
    head = git_out(repo, "symbolic-ref", "--quiet", "--short", "refs/remotes/origin/HEAD").strip()
    if head:
        return head
    for name in ("main", "master", "trunk", "develop"):
        if git_out(repo, "rev-parse", "--verify", "--quiet", "refs/heads/" + name).strip():
            return name
    return None


def open_work(repo: str, ref: str, limit: int = 30) -> list:
    """Branches holding commits that haven't reached `ref` (the trunk): work in flight or stuck.

    Newest first. A branch that also exists on a remote is listed once, as the local branch."""
    fmt = "%(refname)%00%(refname:short)%00%(objectname)%00%(committerdate:iso-strict)%00%(subject)"
    rows = []
    for line in git_out(repo, "for-each-ref", "--sort=-committerdate", "--format=" + fmt, "--no-merged=" + ref,
                        "refs/heads", "refs/remotes").splitlines():
        parts = line.split("\x00")
        if len(parts) != 5:
            continue
        full, short, sha, date, subject = parts
        if full.endswith("/HEAD") or short == ref or short.endswith("/" + ref):
            continue
        rows.append((full.startswith("refs/heads/"), short, sha, date, subject))
    # A branch and its copy on a remote are one piece of work: keep the local branch.
    local_names = {short for local, short, *_ in rows if local}
    rows = [r for r in rows if r[0] or r[1].split("/", 1)[-1] not in local_names]
    seen, out = set(), []
    for local, short, sha, date, subject in sorted(rows, key=lambda r: (r[3], r[0]), reverse=True):
        if sha in seen:
            continue
        seen.add(sha)
        ahead = git_out(repo, "rev-list", "--count", f"{ref}..{sha}").strip()
        out.append({"ref": short, "local": local, "sha": sha[:7], "last": day_of(date), "subject": subject,
                    "ahead": int(ahead) if ahead.isdigit() else None})
        if len(out) >= limit:
            break
    return out


# ----------------------------------------------------------------- shortcuts (VCA.exe on Windows)

# Windows shortcuts are made through PowerShell's WScript.Shell, so no extra library is bundled.
# Values reach the script through environment variables, never by pasting them into its text.
# VCA_SHORTCUT_DIRS replaces the Start menu and desktop folders; tests use it.
_SHORTCUT_PS = r"""
$ErrorActionPreference = 'Stop'
$sh = New-Object -ComObject WScript.Shell
if ($env:VCA_SHORTCUT_DIRS) { $dirs = $env:VCA_SHORTCUT_DIRS -split ';' }
else { $dirs = @([Environment]::GetFolderPath('Programs'), [Environment]::GetFolderPath('Desktop')) }
$out = @()
foreach ($d in $dirs) {
  $p = Join-Path $d 'VCA.lnk'
  if ($env:VCA_MODE -eq 'create') {
    $l = $sh.CreateShortcut($p)
    $l.TargetPath = $env:VCA_TARGET
    $l.WorkingDirectory = Split-Path $env:VCA_TARGET
    $l.IconLocation = $env:VCA_TARGET + ',0'
    $l.Description = 'VCA: how your AI setup changes affect delivery'
    $l.Save()
  }
  $t = ''
  if (Test-Path -LiteralPath $p) { $t = $sh.CreateShortcut($p).TargetPath }
  $out += [pscustomobject]@{ path = $p; target = $t }
}
ConvertTo-Json -InputObject @($out) -Compress
"""


def shortcuts(create: bool = False, target: str | None = None) -> dict:
    """Whether VCA is on the Start menu and desktop, optionally adding it first.

    Only offered for the packaged program on Windows: from source, the program is python.exe."""
    if not (FROZEN and sys.platform.startswith("win")):
        return {"available": False}
    target = target or sys.executable
    env = {**os.environ, "VCA_MODE": "create" if create else "status", "VCA_TARGET": target}
    try:
        p = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
                            "-Command", _SHORTCUT_PS], env=env, capture_output=True, text=True, timeout=30,
                           creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        rows = json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else None
    except (OSError, subprocess.SubprocessError, ValueError):
        rows = None
    if rows is None:
        return {"available": True, "error": "Windows didn't let VCA add shortcuts.", "items": [],
                "folder": str(Path(target).parent)}
    names = ["Start menu", "Desktop"] if not os.environ.get("VCA_SHORTCUT_DIRS") else [r["path"] for r in rows]
    same = lambda t: bool(t) and os.path.normcase(os.path.abspath(t)) == os.path.normcase(os.path.abspath(target))
    items = [{"where": n, "added": same(r["target"]), "elsewhere": bool(r["target"]) and not same(r["target"])}
             for n, r in zip(names, rows)]
    folder = Path(target).parent
    return {"available": True, "items": items, "added": all(i["added"] for i in items),
            "folder": str(folder), "in_downloads": folder.name.lower() == "downloads"}


# ----------------------------------------------------------------- http

WEB = (Path(getattr(sys, "_MEIPASS", HERE)) if FROZEN else HERE) / "web"


def git_available() -> bool:
    """Checked on every visit, so installing git while VCA runs is picked up."""
    import shutil
    return shutil.which("git") is not None
TYPES = {".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8",
         ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml"}


class Handler(BaseHTTPRequestHandler):
    server_version = "VCA/0.1"

    def log_message(self, fmt, *args):
        if FROZEN:
            return  # the packaged program's window is for the user, not request logs
        sys.stderr.write("%s %s\n" % (self.command, self.path))

    def _ok_host(self) -> bool:
        host = (self.headers.get("Host") or "").split(":")[0]
        return host in ("127.0.0.1", "localhost")

    def _send(self, code: int, body, ctype="application/json; charset=utf-8"):
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(raw)

    def _json_body(self) -> dict:
        n = int(self.headers.get("Content-Length") or 0)
        try:
            return json.loads(self.rfile.read(min(n, 65536)) or b"{}")
        except ValueError:
            return {}

    def _refuse(self, code: int, body: dict):
        """Answer a refused request. The body is read first: closing a socket with unread
        data makes Windows abort the connection, so the client would see an error instead."""
        n = int(self.headers.get("Content-Length") or 0)
        if 0 < n <= 1 << 20:
            self.rfile.read(n)
        self.close_connection = True
        return self._send(code, body)

    def _project(self, project_id: str):
        with LOCK:
            return STATE["projects"].get(project_id)

    def do_GET(self):
        if not self._ok_host():
            return self._send(403, {"error": "local use only"})
        url = urlparse(self.path)
        if url.path == "/api/agents":
            return self._send(200, {"agents": detect(), "git": git_available()})
        if url.path == "/api/shortcuts":
            return self._send(200, shortcuts())
        if url.path.startswith("/api/branches/"):
            p = self._project(url.path.rsplit("/", 1)[-1])
            if not p or not p["git"]:
                return self._send(404, {"error": "Pick a project from the list first."})
            return self._send(200, branches(p["path"]))
        if url.path.startswith("/api/setup-diff/"):
            p = self._project(url.path.rsplit("/", 1)[-1])
            if not p or not p["git"]:
                return self._send(404, {"error": "Pick a project from the list first."})
            q = parse_qs(url.query)
            a, b = (q.get("a") or [""])[0], (q.get("b") or [""])[0]
            if not valid_ref(p["path"], a) or not valid_ref(p["path"], b):
                return self._send(400, {"error": "One of those branches wasn't found in this project."})
            return self._send(200, setup_diff(p["path"], a, b))
        name ="index.html" if url.path in ("/", "") else url.path.lstrip("/")
        f = (WEB / name).resolve()
        if WEB.resolve() not in f.parents or not f.is_file():
            f = WEB / "index.html"
        return self._send(200, f.read_bytes(), TYPES.get(f.suffix, "application/octet-stream"))

    def do_POST(self):
        if not self._ok_host() or "application/json" not in (self.headers.get("Content-Type") or ""):
            return self._refuse(403, {"error": "local use only"})
        if int(self.headers.get("Content-Length") or 0) > 65536:
            return self._refuse(413, {"error": "request too large"})
        url = urlparse(self.path)
        body = self._json_body()
        if url.path == "/api/scan":
            agents = [a for a in body.get("agents", []) if a in READERS]
            folders = [str(f) for f in body.get("folders", [])][:50]
            fresh = STATE["scanned_at"] and time.time() - STATE["scanned_at"] < 600
            same = STATE.get("agents") == agents and all(git_root(f)[0] in STATE["manual"] for f in folders if os.path.isdir(f))
            if body.get("reuse") and fresh and same and STATE.get("last_result"):
                return self._send(200, STATE["last_result"])
            result = scan(agents, folders)
            STATE["last_result"] = result
            return self._send(200, result)
        if url.path == "/api/add-folder":
            try:
                root = add_folder(body.get("path", ""))
            except ValueError as exc:
                return self._send(400, {"error": str(exc)})
            STATE["last_result"] = scan(STATE.get("agents", []))
            return self._send(200, {**STATE["last_result"], "added": root})
        if url.path == "/api/shortcuts":
            return self._send(200, shortcuts(create=True))
        if url.path == "/api/remove-folder":
            STATE["manual"].discard(str(body.get("path", "")))
            STATE["last_result"] = scan(STATE.get("agents", []))
            return self._send(200, STATE["last_result"])
        if url.path == "/api/analyze":
            p = self._project(str(body.get("project", "")))
            if not p:
                return self._send(404, {"error": "Pick a project from the list first."})
            if not p["git"]:
                return self._send(400, {"error": "This folder isn't a git repository."})
            ref = str(body.get("ref") or "HEAD")
            if ref.startswith("-") or not git_out(p["path"], "rev-parse", "--verify", "--quiet", ref + "^{commit}"):
                return self._send(400, {"error": f"Branch '{ref}' wasn't found in this project."})
            try:
                return self._send(200, analyze(p, ref))
            except ValueError as exc:
                return self._send(422, {"error": "Not enough history on this branch to analyse yet.",
                                        "detail": str(exc)})
        return self._send(404, {"error": "not found"})


class VCAServer(ThreadingHTTPServer):
    """Refuses to share its port. Python's default lets a second server bind the same port on
    Windows, which would leave two copies of VCA answering at random."""
    allow_reuse_address = os.name != "nt"
    daemon_threads = True

    def server_bind(self):
        if os.name == "nt":
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


def already_running(port: int) -> bool:
    """True when VCA itself (not some other program) is answering on this port."""
    import http.client
    try:
        c = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
        c.request("GET", "/api/agents", headers={"Host": f"127.0.0.1:{port}"})
        r = c.getresponse()
        return r.status == 200 and "agents" in json.loads(r.read() or b"{}")
    except (OSError, ValueError):
        return False


def main() -> int:
    import webbrowser
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--port", type=int, default=8787)
    ap.add_argument("--no-open", action="store_true", help="don't open the browser")
    args = ap.parse_args()
    url = f"http://127.0.0.1:{args.port}"

    def fail(msg: str) -> int:
        print(msg, file=sys.stderr)
        if FROZEN:  # a double-clicked window would vanish before the message could be read
            try:
                input("\nPress Enter to close this window.")
            except (EOFError, OSError):
                pass
        return 1

    if sys.version_info < (3, 10):
        return fail(f"VCA needs Python 3.10 or newer (this is {sys.version.split()[0]}).")
    try:
        srv = VCAServer(("127.0.0.1", args.port), Handler)
    except OSError:
        if already_running(args.port):
            print(f"VCA is already running at {url}", flush=True)
            if not args.no_open:
                webbrowser.open(url)
            return 0
        return fail(f"Port {args.port} is used by another program. Try: --port 8788" if not FROZEN else
                    f"VCA can't start: another program is using port {args.port}. Close it and open VCA again.")
    if FROZEN:
        print("VCA is running.\n\n"
              f"  It has opened in your browser at {url}\n"
              "  If it didn't, open that address yourself.\n\n"
              "Keep this window open while you use VCA. Close it to stop VCA.", flush=True)
    else:
        print(f"VCA is running at {url}  (Ctrl+C to stop)", flush=True)
    if not args.no_open:
        threading.Timer(0.6, webbrowser.open, args=(url,)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
