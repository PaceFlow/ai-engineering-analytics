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
from urllib.parse import unquote, urlparse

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
    """ISO date (UTC) from an ISO string or epoch milliseconds."""
    try:
        if isinstance(ts, (int, float)):
            return datetime.fromtimestamp(ts / 1000, timezone.utc).date().isoformat()
        return ts[:10] if isinstance(ts, str) and len(ts) >= 10 else None
    except (OverflowError, OSError, ValueError):
        return None


# ----------------------------------------------------------------- session readers
# Each reader returns sessions: {agent, id, cwd, start, end, out, days: {date: output tokens}}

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


def _read_claude_file(path: Path):
    cwd, first, last, sid = None, None, None, path.stem
    per_msg: dict = {}
    with open(path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if '"cwd"' not in line or (cwd and '"output_tokens"' not in line):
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
            if d.get("type") == "assistant":
                msg = d.get("message") or {}
                usage = msg.get("usage") or d.get("usage") or {}
                mid = msg.get("id") or d.get("uuid")
                out = int(usage.get("output_tokens") or 0)
                if mid and ts and out >= per_msg.get(mid, (0, ""))[0]:
                    per_msg[mid] = (out, day_of(ts))
    if not cwd or not first:
        return None
    days: dict = defaultdict(int)
    for out, d in per_msg.values():
        days[d] += out
    return {"agent": "claude", "id": sid, "cwd": cwd, "start": day_of(first), "end": day_of(last),
            "out": sum(days.values()), "days": dict(days)}


def read_claude() -> list:
    root = agent_paths()["claude"]
    out = []
    for f in root.glob("*/*.jsonl"):
        s = _cached(f, _read_claude_file)
        if s:
            out.append(s)
    return out


def _read_codex_file(path: Path):
    cwd, first, last = None, None, None
    days: dict = defaultdict(int)
    with open(path, encoding="utf-8", errors="replace") as fh:
        for i, line in enumerate(fh):
            if i and '"token_count"' not in line and '"session_meta"' not in line:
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
            if p.get("type") == "token_count":
                last = ts or last
                info = p.get("info") or {}
                out = int((info.get("last_token_usage") or {}).get("output_tokens") or 0)
                if out and ts:
                    days[day_of(ts)] += out
    if not cwd or not first:
        return None
    return {"agent": "codex", "id": path.stem, "cwd": cwd, "start": day_of(first),
            "end": day_of(last or first), "out": sum(days.values()), "days": dict(days)}


def read_codex() -> list:
    root = agent_paths()["codex"]
    return [s for f in root.rglob("*.jsonl") if (s := _cached(f, _read_codex_file))]


def read_cursor() -> list:
    """Cursor keeps AI requests per workspace; it does not record token counts."""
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
                    "days": {}})
    return out


def read_opencode() -> list:
    db = agent_paths()["opencode"]
    if not db.exists():
        return []
    out = []
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        sessions = con.execute("select id, directory, time_created, time_updated from session").fetchall()
        tok = defaultdict(lambda: defaultdict(int))
        for sid, created, data in con.execute("select session_id, time_created, data from message"):
            try:
                o = int(((json.loads(data).get("tokens") or {}).get("output")) or 0)
            except (ValueError, TypeError, AttributeError):
                o = 0
            if o:
                tok[sid][day_of(created)] += o
        con.close()
    except sqlite3.Error:
        return []
    for sid, directory, created, updated in sessions:
        days = dict(tok.get(sid, {}))
        out.append({"agent": "opencode", "id": sid, "cwd": directory, "start": day_of(created),
                    "end": day_of(updated), "out": sum(days.values()), "days": days})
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
        per_agent.setdefault(a, {}).update({"sessions": len(got), "ms": int((time.time() - t) * 1000)})
        sessions += got
    projects: dict = {}
    for s in sessions:
        root, is_git = git_root(s["cwd"])
        s["root"] = root
        p = projects.setdefault(pid(root), {
            "id": pid(root), "path": root, "name": Path(root).name or root, "git": is_git,
            "exists": os.path.isdir(root), "agents": {}, "last": None, "first": None})
        ag = p["agents"].setdefault(s["agent"], {"sessions": 0, "out": 0, "requests": 0})
        ag["sessions"] += 1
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
    rows = [line.split(" ", 2) for line in git_out(
        repo, "for-each-ref", "--sort=-committerdate", "--format=%(objectname) %(refname) %(refname:short)",
        "refs/heads", "refs/remotes").splitlines() if line.count(" ") >= 2]
    rows = [(sha, short) for sha, full, short in rows if not full.endswith("/HEAD")][:40]
    tips = sorted({sha for sha, _ in rows})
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

    out = [{"ref": short, "changes": count(sha)} for sha, short in rows]
    best = max(out, key=lambda b: b["changes"], default=None)
    return {"current": current, "branches": out,
            "suggested": best["ref"] if best and best["changes"] else current}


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
        "sessions": {a: sum(1 for s in sessions_in if s["agent"] == a) for a in READERS},
        "cursor_requests": sum(s.get("requests", 0) for s in sessions_in),
        "scanned_agents": STATE.get("agents", []),
    }
    data["project"] = {"id": project["id"], "name": project["name"], "path": repo,
                       "authors": n_authors, "ref": ref}
    return data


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
        if url.path.startswith("/api/branches/"):
            p = self._project(url.path.rsplit("/", 1)[-1])
            if not p or not p["git"]:
                return self._send(404, {"error": "Pick a project from the list first."})
            return self._send(200, branches(p["path"]))
        name = "index.html" if url.path in ("/", "") else url.path.lstrip("/")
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
