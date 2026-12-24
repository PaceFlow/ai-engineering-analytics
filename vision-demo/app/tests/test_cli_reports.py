"""Tests for the reports the dashboard shares with the vca command line.

The test database uses the command line's own tables and views, taken from its Rust source, so
these tests fail if that schema changes under the dashboard.

    python -m unittest discover -s vision-demo/app/tests -v
"""
from __future__ import annotations

import os
import re
import sqlite3
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import cli_reports  # noqa: E402

SRC = Path(__file__).resolve().parents[3] / "crates" / "vca" / "src"
TODAY = date(2026, 12, 12)
REPO = "C:\\code\\shop" if os.name == "nt" else "/code/shop"
STORED = "\\\\?\\" + REPO if os.name == "nt" else REPO  # how the command line writes the folder


def insert(con, table: str, **values) -> None:
    con.execute(f"INSERT INTO {table} ({','.join(values)}) VALUES ({','.join('?' * len(values))})", list(values.values()))


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(self.tmp.cleanup)
        for p in (mock.patch.dict(os.environ, {"VCA_HOME": self.tmp.name}), mock.patch.object(cli_reports, "program", lambda: None)):
            p.start()
            self.addCleanup(p.stop)

    def build(self) -> None:
        path = cli_reports.db_path()
        path.parent.mkdir()
        con = sqlite3.connect(path)
        tables = re.findall(r"CREATE TABLE IF NOT EXISTS (?:event_|fact_commit |fact_github_commit_pr_lookup ).*?\n        \);",
                            (SRC / "db" / "mod.rs").read_text(encoding="utf-8"), re.S)
        views = re.search(r'REPORTING_VIEWS_SQL: &str = r#"(.*?)"#', (SRC / "analytics.rs").read_text(encoding="utf-8"), re.S).group(1)
        con.executescript("\n".join(tables) + views)

        def session(sid, model, day, provider="claude", **more):
            insert(con, "event_session_quality", provider=provider, session_id=sid, repo_root=STORED, model_name=model,
                   started_at=day + "T09:00:00Z", ended_at=day + "T10:00:00Z", **more)

        def made(sha, sid, day, landed, removed=0, bug=0):
            when = day + "T10:00:00Z"
            insert(con, "event_commit_outcome", repo_root=STORED, repo_key="git:github.com/acme/shop", commit_sha=sha, commit_time=when,
                   mainline_reached_at=day + "T22:00:00Z" if landed else None, heavy_ai_flag=1, merged_to_mainline_flag=landed)
            insert(con, "event_commit_churn", repo_root=STORED, commit_sha=sha, ai_added_lines_reaching_mainline=100 * landed,
                   ai_added_lines_removed_within_window=removed)
            insert(con, "event_commit_bug_signal", repo_root=STORED, commit_sha=sha, bug_after_merge_flag=bug)
            insert(con, "event_commit_session", repo_root=STORED, commit_sha=sha, provider="claude", session_id=sid,
                   commit_time=when, model_name="opus", matched_lines=10, share_of_ai=1.0)

        session("s1", "opus", "2026-12-10", user_turn_count=4, accepted_output_flag=1, minutes_to_first_accepted_change=2.0, session_commit_within_4h_flag=1)
        session("s2", "opus", "2026-12-11", user_turn_count=8, accepted_output_flag=1, minutes_to_first_accepted_change=6.0, debug_loop_flag=1)
        session("s3", "gpt", "2026-12-11", provider="codex", user_turn_count=3)
        session("old", "opus", "2026-11-01", user_turn_count=1)
        made("c1", "s1", "2026-12-10", 1, removed=20, bug=1)
        made("c2", "s2", "2026-12-11", 0)
        insert(con, "event_session_cost", provider="claude", session_id="s1", repo_root=STORED, model_name="opus", started_at="2026-12-10T09:00:00Z",
               accepted_total_changed_lines=50, accepted_output_flag=1, total_tokens=1000, estimated_cost_usd=2.0)
        insert(con, "event_session_cost", provider="claude", session_id="s2", repo_root=STORED, model_name="opus", started_at="2026-12-11T09:00:00Z",
               accepted_total_changed_lines=50, total_tokens=1000)
        for branch, task, sid in (("acme-7-login", "ACME-7", "s1"), ("main", "ACME-8", "s2")):
            insert(con, "event_task_session", repo_root=STORED, task_key=task, branch_name=branch, provider="claude", session_id=sid,
                   started_at="2026-12-10T09:00:00Z", user_turn_count=4, attribution_weight=10)
        con.commit()
        con.close()

    def report(self, **options):
        return cli_reports.report(REPO, today=TODAY, **options)

    def test_without_a_database_it_says_so(self):
        out = self.report()
        self.assertFalse(out["data"])
        self.assertFalse(out["status"]["ready"])
        self.assertFalse(out["status"]["available"])

    def test_overall_numbers_follow_the_command_line(self):
        self.build()
        o = self.report()["overall"]
        self.assertEqual((o["sessions"], o["prompts"], o["first_change"]), (3, 5.0, 4.0))
        self.assertEqual((o["loop"]["n"], o["loop"]["d"]), (1, 3))
        self.assertEqual((o["no_output"]["n"], o["to_commit"]["n"]), (1, 1))
        self.assertEqual((o["commits"], o["heavy"], o["mainline"]["v"]), (2, 2, 50.0))
        self.assertAlmostEqual(o["lead"], 12.0, places=3)
        self.assertEqual((o["churn"]["v"], o["bug"]["v"], o["rev"]["v"]), (20.0, 100.0, 0.0))
        # One of two sessions has a price, and cost per session still divides by both, as `vca cost` does.
        self.assertEqual((o["cost"], o["per_session"], o["per_line"], o["per_mainline"]), (2.0, 1.0, 0.02, 2.0))
        self.assertEqual(o["coverage"]["v"], 50.0)
        self.assertIsNone(o["pr_reach"])  # nothing looked up on GitHub yet

    def test_one_row_per_model_with_sessions_commits_and_cost_together(self):
        self.build()
        rows = {g["name"]: g for g in self.report()["groups"]}
        self.assertEqual(set(rows), {"claude/opus", "codex/gpt"})
        self.assertEqual((rows["claude/opus"]["sessions"], rows["claude/opus"]["heavy"], rows["claude/opus"]["cost"]), (2, 2, 2.0))

    def test_periods_and_weeks(self):
        self.build()
        self.assertEqual(self.report(days=7)["overall"]["sessions"], 3)
        self.assertEqual(self.report(days=30)["previous"]["sessions"], 1)
        everything = self.report(days=0)
        self.assertEqual(everything["overall"]["sessions"], 4)
        self.assertIsNone(everything["previous"])
        self.assertEqual([w["week"] for w in everything["weeks"]], ["2026-10-26", "2026-12-07"])

    def test_tasks_leave_out_shared_branches(self):
        self.build()
        self.assertEqual([g["name"] for g in self.report(group="task")["groups"]], ["ACME-7"])

    def test_unknown_options_are_refused(self):
        for options in ({"group": "1; DROP TABLE x"}, {"days": 5}):
            with self.assertRaises(ValueError):
                self.report(**options)

    def test_other_projects_are_not_mixed_in(self):
        self.build()
        self.assertFalse(cli_reports.report(REPO + "-two", today=TODAY)["data"])

    def test_refresh_without_the_program_does_nothing(self):
        self.assertFalse(cli_reports.refresh()["running"])


if __name__ == "__main__":
    unittest.main()
