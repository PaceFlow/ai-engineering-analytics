"""Tests for the VCA local website server.

They build a fake home folder holding one session per agent and a throwaway git
repository, so nothing on the real machine is read.

    python -m unittest discover -s vision-demo/app/tests -v
"""
from __future__ import annotations

import http.client
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import server  # noqa: E402


def git(repo: Path, *args: str, date: str | None = None) -> None:
    env = {**os.environ, "GIT_AUTHOR_NAME": "Test", "GIT_AUTHOR_EMAIL": "t@example.com",
           "GIT_COMMITTER_NAME": "Test", "GIT_COMMITTER_EMAIL": "t@example.com"}
    if date:
        env.update(GIT_AUTHOR_DATE=date, GIT_COMMITTER_DATE=date)
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, env=env)


def commit(repo: Path, name: str, text: str, msg: str, date: str) -> None:
    (repo / name).write_text(text, encoding="utf-8")
    git(repo, "add", name)
    git(repo, "commit", "-q", "-m", msg, date=date)


def jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")


class Fixture(unittest.TestCase):
    """One repo (with a worktree and a plain folder beside it) and a home folder with every agent."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="vca-test-")).resolve()
        cls.repo = cls.tmp / "repo"
        cls.repo.mkdir()
        git(cls.repo, "init", "-q", "-b", "main")
        commit(cls.repo, "app.py", "print(1)\n", "add app", "2026-03-02T10:00:00Z")
        git(cls.repo, "checkout", "-q", "-b", "feat/login")
        commit(cls.repo, "login.py", "x = 1\n", "add login form", "2026-03-03T10:00:00Z")
        commit(cls.repo, "login.py", "x = 2\n", "fix login redirect", "2026-03-04T10:00:00Z")
        git(cls.repo, "checkout", "-q", "main")
        git(cls.repo, "merge", "-q", "--no-ff", "feat/login", "-m", "Merge branch 'feat/login'", date="2026-03-05T10:00:00Z")
        commit(cls.repo, "AGENTS.md", "Be brief.\n", "docs: add AGENTS.md", "2026-03-06T10:00:00Z")
        cls.worktree = cls.tmp / "wt"
        git(cls.repo, "worktree", "add", "-q", "-b", "side", str(cls.worktree))
        cls.plain = cls.tmp / "plain"
        cls.plain.mkdir()

        home = cls.tmp / "home"
        cls.home = home
        repo_s, wt_s, plain_s = str(cls.repo), str(cls.worktree), str(cls.plain)
        # Claude Code: a streamed message appears twice; only its final size counts.
        jsonl(home / ".claude" / "projects" / "p1" / "s1.jsonl", [
            {"type": "user", "cwd": repo_s, "timestamp": "2026-03-03T09:00:00Z", "message": {"content": "secret prompt"}},
            {"type": "assistant", "cwd": repo_s, "timestamp": "2026-03-03T09:01:00Z", "message": {"id": "m1", "usage": {"output_tokens": 100}}},
            {"type": "assistant", "cwd": repo_s, "timestamp": "2026-03-03T09:01:05Z", "message": {"id": "m1", "usage": {"output_tokens": 150}}},
        ])
        jsonl(home / ".claude" / "projects" / "p2" / "s2.jsonl", [
            {"type": "assistant", "cwd": wt_s, "timestamp": "2026-03-04T09:00:00Z", "message": {"id": "m2", "usage": {"output_tokens": 50}}},
        ])
        jsonl(home / ".claude" / "projects" / "p3" / "s3.jsonl", [
            {"type": "assistant", "cwd": plain_s, "timestamp": "2026-03-04T09:00:00Z", "message": {"id": "m3", "usage": {"output_tokens": 5}}},
        ])
        # Codex: output tokens come from token_count events.
        jsonl(home / ".codex" / "sessions" / "2026" / "03" / "03" / "rollout-a.jsonl", [
            {"timestamp": "2026-03-03T08:00:00Z", "type": "session_meta", "payload": {"cwd": repo_s, "timestamp": "2026-03-03T08:00:00Z"}},
            {"timestamp": "2026-03-03T08:01:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": {"last_token_usage": {"output_tokens": 40}}}},
            {"timestamp": "2026-03-03T08:02:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": None}},
            {"timestamp": "2026-03-03T08:03:00Z", "type": "event_msg", "payload": {"type": "token_count", "info": {"last_token_usage": {"output_tokens": 60}}}},
        ])
        # Cursor: requests per workspace, no tokens.
        cls.env = {"APPDATA": str(cls.tmp / "appdata"), "XDG_CONFIG_HOME": str(cls.tmp / "config")}
        ws = server.cursor_root(sys.platform, home, cls.env) / "abc"
        ws.mkdir(parents=True)
        (ws / "workspace.json").write_text(json.dumps({"folder": cls.repo.as_uri()}), encoding="utf-8")
        con = sqlite3.connect(ws / "state.vscdb")
        con.execute("create table ItemTable (key text, value text)")
        con.execute("insert into ItemTable values ('aiService.generations', ?)",
                    (json.dumps([{"unixMs": 1772528400000}, {"unixMs": 1772614800000}]),))
        con.commit()
        con.close()
        # OpenCode: one session with tokens on its messages.
        db = home / ".local" / "share" / "opencode" / "opencode.db"
        db.parent.mkdir(parents=True)
        con = sqlite3.connect(db)
        con.execute("create table session (id text, directory text, time_created integer, time_updated integer)")
        con.execute("create table message (id text, session_id text, time_created integer, data text)")
        con.execute("insert into session values ('o1', ?, 1772528400000, 1772532000000)", (repo_s,))
        con.execute("insert into message values ('x', 'o1', 1772528400000, ?)", (json.dumps({"tokens": {"output": 30}}),))
        con.commit()
        con.close()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def setUp(self):
        patches = [mock.patch.object(server, "HOME", self.home), mock.patch.dict(os.environ, self.env)]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        server.STATE.update(sessions=[], projects={}, scanned_at=None, manual=set(), last_result=None, agents=[])
        server._root_cache.clear()
        server._file_cache.clear()

    def project(self, result: dict, path: Path) -> dict:
        want = server.pid(os.path.normpath(str(path)))
        return next(p for p in result["projects"] if p["id"] == want)


class ReaderTests(Fixture):
    def test_cursor_folder_per_operating_system(self):
        home = Path("/home/a")
        self.assertEqual(server.cursor_root("win32", home, {"APPDATA": "C:/AD"}),
                         Path("C:/AD/Cursor/User/workspaceStorage"))
        self.assertEqual(server.cursor_root("darwin", home, {}),
                         home / "Library" / "Application Support" / "Cursor" / "User" / "workspaceStorage")
        self.assertEqual(server.cursor_root("linux", home, {}), home / ".config" / "Cursor" / "User" / "workspaceStorage")
        self.assertEqual(server.cursor_root("linux", home, {"XDG_CONFIG_HOME": "/x"}), Path("/x/Cursor/User/workspaceStorage"))

    def test_detect_finds_every_agent(self):
        found = {a["id"]: a["found"] for a in server.detect()}
        self.assertEqual(found, {"claude": True, "codex": True, "cursor": True, "opencode": True, "copilot": False})

    def test_scan_counts_sessions_per_agent(self):
        result = server.scan(["claude", "codex", "cursor", "opencode"])
        self.assertEqual({a: v["sessions"] for a, v in result["agents"].items()},
                         {"claude": 3, "codex": 1, "cursor": 1, "opencode": 1})

    def test_streamed_claude_message_counted_once(self):
        s = next(x for x in server.read_claude() if x["id"] == "s1")
        self.assertEqual(s["out"], 150)
        self.assertEqual(s["days"], {"2026-03-03": 150})

    def test_codex_sums_token_events_and_skips_empty_ones(self):
        (s,) = server.read_codex()
        self.assertEqual(s["out"], 100)

    def test_cursor_counts_requests_not_tokens(self):
        (s,) = server.read_cursor()
        self.assertEqual((s["requests"], s["out"], s["days"]), (2, 0, {}))
        self.assertEqual(server.pid(server.git_root(s["cwd"])[0]), server.pid(os.path.normpath(str(self.repo))))

    def test_page_never_receives_prompt_text(self):
        result = server.scan(["claude", "codex", "cursor", "opencode"])
        self.assertNotIn("secret prompt", json.dumps(result))


class ProjectTests(Fixture):
    def test_worktree_folds_into_its_repository(self):
        result = server.scan(["claude", "codex", "cursor", "opencode"])
        p = self.project(result, self.repo)
        self.assertTrue(p["git"])
        self.assertEqual(p["agents"]["claude"]["sessions"], 2)  # repo + worktree
        self.assertEqual(p["agents"]["claude"]["out"], 200)
        self.assertEqual(set(p["agents"]), {"claude", "codex", "cursor", "opencode"})

    def test_folder_without_git_is_listed_but_not_trackable(self):
        p = self.project(server.scan(["claude"]), self.plain)
        self.assertFalse(p["git"])

    def test_git_projects_sort_first(self):
        result = server.scan(["claude"])
        self.assertTrue(result["projects"][0]["git"])

    def test_added_folders_survive_a_new_scan(self):
        result = server.scan([], folders=[str(self.repo / "")])
        p = self.project(result, self.repo)
        self.assertTrue(p.get("manual"))

    def test_add_folder_rejects_missing_and_non_git(self):
        with self.assertRaisesRegex(ValueError, "doesn't exist"):
            server.add_folder(str(self.tmp / "nope"))
        with self.assertRaisesRegex(ValueError, "isn't a git repository"):
            server.add_folder(str(self.plain))

    def test_stale_remembered_folder_is_ignored(self):
        result = server.scan([], folders=[str(self.tmp / "gone")])
        self.assertEqual(result["projects"], [])


class AnalysisTests(Fixture):
    def test_branches_count_setup_changes(self):
        b = server.branches(str(self.repo))
        counts = {x["ref"]: x["changes"] for x in b["branches"]}
        self.assertEqual(counts["main"], 1)
        self.assertEqual(counts["feat/login"], 0)
        self.assertIn(b["suggested"], ("main", "side"))

    def test_analyze_joins_git_and_ai_history(self):
        result = server.scan(["claude", "codex", "cursor", "opencode"])
        data = server.analyze(self.project(result, self.repo), "main")
        self.assertEqual([e["files"] for e in data["events"]], [["AGENTS.md"]])
        self.assertEqual(data["summary"]["tasks"], 1)
        self.assertEqual(sum(data["ai"]["weekly"]["claude"]), 200)
        self.assertEqual(sum(data["ai"]["weekly"]["codex"]), 100)
        self.assertEqual(sum(data["ai"]["weekly"]["opencode"]), 30)
        self.assertEqual(data["ai"]["first_day"], "2026-03-03")  # Cursor has no tokens, so it doesn't set the start
        self.assertEqual(data["ai"]["cursor_requests"], 2)
        self.assertEqual(data["project"]["authors"], 1)



class DeliveryTests(unittest.TestCase):
    """A repo where the AI-setup change arrives through its own pull request, with a nested merge."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp())
        r = cls.repo = cls.tmp / "repo"
        r.mkdir()
        git(r, "init", "-q", "-b", "main")
        commit(r, "a.txt", "1", "init", "2026-01-01T10:00:00Z")
        git(r, "checkout", "-q", "-b", "feat/a")
        commit(r, "a.txt", "2", "feat: a", "2026-01-02T10:00:00Z")
        git(r, "checkout", "-q", "-b", "fix/inner")
        commit(r, "b.txt", "1", "fix: inner", "2026-01-03T10:00:00Z")
        git(r, "checkout", "-q", "feat/a")
        git(r, "merge", "-q", "--no-ff", "fix/inner", "-m", "Merge branch 'fix/inner' into feat/a", date="2026-01-04T10:00:00Z")
        git(r, "checkout", "-q", "main")
        commit(r, "c.txt", "1", "chore: on main", "2026-01-05T10:00:00Z")
        git(r, "merge", "-q", "--no-ff", "feat/a", "-m", "Merge pull request #1 from org/feat/a", date="2026-01-06T10:00:00Z")
        git(r, "checkout", "-q", "-b", "docs/agents")
        commit(r, "AGENTS.md", "Be brief.", "docs: add AGENTS.md", "2026-01-07T10:00:00Z")
        git(r, "checkout", "-q", "main")
        git(r, "merge", "-q", "--no-ff", "docs/agents", "-m", "Merge pull request #2 from org/docs/agents", date="2026-01-08T10:00:00Z")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_merge_commits_match_git_log_ranges(self):
        import extract
        mainline = list(reversed(extract.read_first_parent(self.repo, "main")))
        reach = extract.Reach(extract.read_all(self.repo, "main"))
        for c in mainline:
            got = [x.sha for x in reach.step(c)]
            if len(c.parents) > 1:
                want = [x.sha for x in extract.read_range(self.repo, f"{c.parents[0]}..{c.parents[1]}")]
                self.assertEqual(sorted(got), sorted(want), c.subject)
            else:
                self.assertEqual(got, [])

    def test_pr_that_delivers_the_change_counts_on_neither_side(self):
        import extract
        data = extract.build(self.repo, "main")
        (event,) = data["events"]
        self.assertEqual(event["delivered_by"], "PR #2")
        self.assertEqual(event["window"]["before"]["tasks"], 1)  # PR #1 only
        self.assertEqual(event["window"]["after"]["tasks"], 0)

    def test_analysis_is_cached_until_the_branch_moves(self):
        project = {"id": "x", "name": "repo", "path": str(self.repo)}
        server._git_cache.clear()
        with mock.patch.object(server.extract, "build", wraps=server.extract.build) as build:
            server.analyze(project, "main")
            server.analyze(project, "main")
            self.assertEqual(build.call_count, 1)
            commit(self.repo, "d.txt", "1", "chore: later", "2026-01-09T10:00:00Z")
            try:
                server.analyze(project, "main")
                self.assertEqual(build.call_count, 2)
            finally:
                git(self.repo, "reset", "-q", "--hard", "HEAD~1")


class HttpTests(Fixture):
    def setUp(self):
        super().setUp()
        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), server.Handler)
        server.Handler.log_message = lambda *a: None
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.addCleanup(self.srv.server_close)
        self.addCleanup(self.srv.shutdown)

    def call(self, method, path, body=None, host="127.0.0.1", ctype="application/json"):
        con = http.client.HTTPConnection("127.0.0.1", self.srv.server_address[1], timeout=30)
        headers = {"Host": host}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = ctype
        con.request(method, path, body=data, headers=headers)
        res = con.getresponse()
        raw = res.read()
        con.close()
        try:
            return res.status, json.loads(raw)
        except ValueError:
            return res.status, raw.decode("utf-8", "replace")

    def test_agents_report_whether_git_is_installed(self):
        self.assertIs(self.call("GET", "/api/agents")[1]["git"], True)
        with mock.patch("shutil.which", return_value=None):
            self.assertIs(self.call("GET", "/api/agents")[1]["git"], False)

    def test_rejects_other_hosts(self):
        self.assertEqual(self.call("GET", "/api/agents", host="evil.example")[0], 403)

    def test_rejects_non_json_posts(self):
        self.assertEqual(self.call("POST", "/api/scan", {}, ctype="text/plain")[0], 403)

    def test_rejects_oversized_posts(self):
        self.assertEqual(self.call("POST", "/api/scan", {"pad": "x" * 70000})[0], 413)

    def test_path_traversal_serves_the_page_not_the_server(self):
        status, body = self.call("GET", "/../server.py")
        self.assertEqual(status, 200)
        self.assertIn("<!doctype html>", body)
        self.assertNotIn("ThreadingHTTPServer", body)

    def test_full_flow(self):
        status, scan = self.call("POST", "/api/scan", {"agents": ["claude", "codex", "cursor", "opencode"]})
        self.assertEqual(status, 200)
        p = self.project(scan, self.repo)
        status, b = self.call("GET", "/api/branches/" + p["id"])
        self.assertEqual(status, 200)
        status, data = self.call("POST", "/api/analyze", {"project": p["id"], "ref": "main"})
        self.assertEqual(status, 200)
        self.assertEqual(len(data["events"]), 1)
        status, again = self.call("POST", "/api/scan", {"agents": ["claude", "codex", "cursor", "opencode"], "reuse": True})
        self.assertEqual(again, scan)

    def test_analyze_errors(self):
        _, scan = self.call("POST", "/api/scan", {"agents": ["claude"]})
        p = self.project(scan, self.repo)
        plain = self.project(scan, self.plain)
        self.assertEqual(self.call("POST", "/api/analyze", {"project": "nope"})[0], 404)
        self.assertEqual(self.call("POST", "/api/analyze", {"project": plain["id"]})[0], 400)
        self.assertEqual(self.call("POST", "/api/analyze", {"project": p["id"], "ref": "no-such-branch"})[0], 400)
        self.assertEqual(self.call("POST", "/api/analyze", {"project": p["id"], "ref": "--output=x"})[0], 400)

    def test_add_and_forget_folder(self):
        self.call("POST", "/api/scan", {"agents": []})
        status, err = self.call("POST", "/api/add-folder", {"path": str(self.plain)})
        self.assertEqual((status, "isn't a git repository" in err["error"]), (400, True))
        status, res = self.call("POST", "/api/add-folder", {"path": str(self.repo)})
        self.assertEqual(status, 200)
        self.assertTrue(self.project(res, self.repo).get("manual"))
        status, res = self.call("POST", "/api/remove-folder", {"path": res["added"]})
        self.assertEqual((status, res["projects"]), (200, []))



class LaunchTests(unittest.TestCase):
    """Starting VCA twice, or on a port another program holds, gives a clear answer."""

    SCRIPT = str(Path(server.__file__).resolve())

    def free_port(self) -> int:
        import socket
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    def launch(self, port: int) -> subprocess.CompletedProcess:
        return subprocess.run([sys.executable, self.SCRIPT, "--port", str(port), "--no-open"],
                              capture_output=True, text=True, timeout=30)

    def test_second_launch_reports_already_running(self):
        port = self.free_port()
        first = subprocess.Popen([sys.executable, self.SCRIPT, "--port", str(port), "--no-open"],
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            self.assertIn("VCA is running", first.stdout.readline())
            second = self.launch(port)
            self.assertEqual(second.returncode, 0)
            self.assertIn("already running", second.stdout)
        finally:
            first.kill()
            first.communicate()

    def test_port_held_by_another_program_fails_clearly(self):
        import socket
        with socket.socket() as other:
            other.bind(("127.0.0.1", 0))
            other.listen()
            res = self.launch(other.getsockname()[1])
        self.assertEqual(res.returncode, 1)
        self.assertIn("used by another program", res.stderr)


if __name__ == "__main__":
    unittest.main()
