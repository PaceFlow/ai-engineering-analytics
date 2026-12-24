import unittest

from extract import allocate, classify, is_setup_path, parse_merge, verdict


class ClassifyTests(unittest.TestCase):
    def test_revert_is_rework(self):
        self.assertEqual(classify('Revert "add sync"')[0], "rework")

    def test_conventional_fix_with_scope_and_no_colon(self):
        self.assertEqual(classify("fix(windows) use wscript to hide sync console")[0], "defect")

    def test_conventional_feat(self):
        self.assertEqual(classify("feat(ingest): add Codex metrics")[0], "feature")

    def test_conventional_chore_types(self):
        for s in ("ci: enforce rustfmt", "docs: tidy", "perf(cursor): faster"):
            self.assertEqual(classify(s)[0], "chore", s)

    def test_branch_prefix_beats_first_word(self):
        cls, rule = classify("add retry", branch="fix/task-branch-ownership")
        self.assertEqual((cls, rule), ("defect", "branch prefix 'fix/'"))

    def test_first_word_rules(self):
        self.assertEqual(classify("fix first-change timing")[0], "defect")
        self.assertEqual(classify("show cost as unknown")[0], "feature")
        self.assertEqual(classify("document autopilot goals")[0], "chore")

    def test_no_evidence_is_unclassified(self):
        self.assertEqual(classify("Split VCA and Paceflow crates"), ("unclassified", "no rule matched"))


class MergeTests(unittest.TestCase):
    def test_pull_request_merge(self):
        self.assertEqual(parse_merge("Merge pull request #19 from PaceFlow/PAC-700_first_change"),
                         {"pr": 19, "branch": "PAC-700_first_change"})

    def test_branch_merge_strips_refs_heads(self):
        self.assertEqual(parse_merge("Merge branch 'refs/heads/claude/keen' into codex/x"),
                         {"pr": None, "branch": "claude/keen"})

    def test_plain_subject_is_not_a_merge(self):
        self.assertIsNone(parse_merge("merge helpers into one module"))


class SetupPathTests(unittest.TestCase):
    def test_instruction_and_skill_files(self):
        for p in ("AGENTS.md", "crates/vca/CLAUDE.md", ".claude/settings.json",
                  "skills/review/SKILL.md", ".mcp.json"):
            self.assertTrue(is_setup_path(p), p)

    def test_ordinary_files(self):
        for p in ("README.md", "src/main.rs", "crates/vca/src/explore/skills.rs"):
            self.assertFalse(is_setup_path(p), p)


class VerdictTests(unittest.TestCase):
    def test_confounded_wins(self):
        self.assertEqual(verdict(10, 10, (-3, -1), True), "Confounded")

    def test_small_sample(self):
        self.assertEqual(verdict(4, 10, (-3, -1), False), "Insufficient evidence")

    def test_interval_crossing_zero(self):
        self.assertEqual(verdict(6, 6, (-2, 1), False), "No clear change")

    def test_never_says_caused(self):
        self.assertEqual(verdict(6, 6, (-2, -1), False), "Followed by shorter cycle time")


class AllocateTests(unittest.TestCase):
    def sess(self, key, cost, tokens=1000):
        return {"session": key, "cost_usd": cost, "total_tokens": tokens}

    def match(self, commit, sess, share):
        return {(commit, sess): {"commit": commit, "session": sess, "share_of_ai": share}}

    def test_cost_split_by_share_of_ai(self):
        sessions = {"s1": self.sess("s1", 10.0)}
        matches = {**self.match("c1", "s1", 0.6), **self.match("c2", "s1", 0.2)}
        out = allocate(sessions, matches, {"c1", "c2"})
        self.assertAlmostEqual(out["c1"]["cost"], 6.0)
        self.assertAlmostEqual(out["c2"]["cost"], 2.0)

    def test_commits_off_the_mainline_are_ignored(self):
        sessions = {"s1": self.sess("s1", 10.0)}
        matches = {**self.match("c1", "s1", 0.5), **self.match("elsewhere", "s1", 0.5)}
        out = allocate(sessions, matches, {"c1"})
        self.assertEqual(set(out), {"c1"})
        self.assertAlmostEqual(out["c1"]["cost"], 5.0)

    def test_shares_over_one_are_capped(self):
        sessions = {"s1": self.sess("s1", 10.0)}
        matches = {**self.match("c1", "s1", 0.9), **self.match("c2", "s1", 0.6)}
        out = allocate(sessions, matches, {"c1", "c2"})
        self.assertAlmostEqual(out["c1"]["cost"] + out["c2"]["cost"], 10.0)

    def test_unknown_session_cost_stays_unknown(self):
        sessions = {"s1": self.sess("s1", None)}
        out = allocate(sessions, self.match("c1", "s1", 1.0), {"c1"})
        self.assertIsNone(out["c1"]["cost"])


if __name__ == "__main__":
    unittest.main()
