"""VCA vision demo: derive tasks, setup changes and work mix from git history.

Rules live in vision-demo/RULES.md. Standard library only, read-only on the repo.
The VCA website (vision-demo/app) uses build(); run this file directly to dump the data as JSON.

    python vision-demo/extract.py --ref origin/main
"""

from __future__ import annotations

import argparse
import fnmatch
import hashlib
import json
import random
import re
import statistics
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent

SETUP_PATTERNS = [
    "AGENTS.md", "*/AGENTS.md",
    "CLAUDE.md", "*/CLAUDE.md",
    "LEARNINGS.md",
    ".claude/*",
    ".cursor/rules/*", ".cursorrules",
    ".codex/*",
    "SKILL.md", "*/SKILL.md",
    "skills/*",
    ".github/copilot-instructions.md",
    ".mcp.json",
    ".githooks/*",
]

CLASSES = ["feature", "defect", "chore", "rework", "unclassified"]
CONV = re.compile(r"^(?P<type>[a-z]+)(?:\([^)]*\)!?:?|!?:)", re.I)
CHORE_TYPES = {"chore", "ci", "docs", "build", "refactor", "style", "test", "perf"}
FEATURE_WORDS = {"add", "show", "support", "introduce", "implement", "enable"}
CHORE_WORDS = {"document", "update", "bump", "release", "rename", "move", "drop",
               "remove", "apply", "clean"}
DEFECT_WORDS = {"fix", "fixes", "fixed"}

PR_MERGE = re.compile(r"^Merge pull request #(?P<num>\d+) from [^/\s]+/(?P<branch>\S+)")
BRANCH_MERGE = re.compile(r"^Merge branch '(?:refs/heads/)?(?P<branch>[^']+)'")
SQUASH = re.compile(r"\(#(?P<num>\d+)\)\s*$")
ISSUE = re.compile(r"\b([A-Z][A-Z0-9]+-\d+)\b")

WINDOW_DAYS = 42
CONFOUND_DAYS = 14
MIN_N = 5
BOOTSTRAP = 2000

# ---------------------------------------------------------------- rules


def branch_prefix_class(branch: str | None) -> tuple[str, str] | None:
    if not branch:
        return None
    head = branch.split("/", 1)[0].lower() if "/" in branch else ""
    if head in {"fix", "hotfix", "bug"}:
        return "defect", f"branch prefix '{head}/'"
    if head in {"feat", "feature"}:
        return "feature", f"branch prefix '{head}/'"
    if head in CHORE_TYPES or head == "docs":
        return "chore", f"branch prefix '{head}/'"
    return None


def classify(subject: str, branch: str | None = None) -> tuple[str, str]:
    """Return (class, rule) for one commit subject. First match wins (RULES 3.3)."""
    s = subject.strip()
    if s.lower().startswith("revert") or " revert" in s.lower():
        return "rework", "revert"
    m = CONV.match(s)
    ctype = m.group("type").lower() if m else None
    if ctype == "fix":
        return "defect", "conventional 'fix'"
    by_branch = branch_prefix_class(branch)
    if by_branch and by_branch[0] == "defect":
        return by_branch
    if ctype == "feat":
        return "feature", "conventional 'feat'"
    if by_branch and by_branch[0] == "feature":
        return by_branch
    if ctype in CHORE_TYPES:
        return "chore", f"conventional '{ctype}'"
    if by_branch:
        return by_branch
    first = re.split(r"[\s(:]", s.lower(), maxsplit=1)[0]
    if first in DEFECT_WORDS:
        return "defect", f"first word '{first}'"
    if first in FEATURE_WORDS:
        return "feature", f"first word '{first}'"
    if first in CHORE_WORDS:
        return "chore", f"first word '{first}'"
    return "unclassified", "no rule matched"


def is_setup_path(path: str) -> bool:
    path = path.replace("\\", "/")
    return any(fnmatch.fnmatchcase(path, p) for p in SETUP_PATTERNS)


def parse_merge(subject: str) -> dict | None:
    m = PR_MERGE.match(subject)
    if m:
        return {"pr": int(m.group("num")), "branch": m.group("branch")}
    m = BRANCH_MERGE.match(subject)
    if m:
        return {"pr": None, "branch": m.group("branch")}
    return None


def median_or_none(xs: list[float]) -> float | None:
    return round(statistics.median(xs), 2) if xs else None


def bootstrap_diff(before: list[float], after: list[float], seed: str) -> tuple[float, float]:
    """80% interval for median(after) - median(before), seeded for determinism (R5, R8)."""
    rng = random.Random(int(hashlib.sha256(seed.encode()).hexdigest()[:12], 16))
    diffs = []
    for _ in range(BOOTSTRAP):
        b = [rng.choice(before) for _ in before]
        a = [rng.choice(after) for _ in after]
        diffs.append(statistics.median(a) - statistics.median(b))
    diffs.sort()
    return round(diffs[int(0.10 * BOOTSTRAP)], 2), round(diffs[int(0.90 * BOOTSTRAP) - 1], 2)


def verdict(n_before: int, n_after: int, interval: tuple[float, float] | None,
            confounded: bool) -> str:
    if confounded:
        return "Confounded"
    if n_before < MIN_N or n_after < MIN_N or interval is None:
        return "Insufficient evidence"
    lo, hi = interval
    if lo <= 0 <= hi:
        return "No clear change"
    return "Followed by shorter cycle time" if hi < 0 else "Followed by longer cycle time"


# ---------------------------------------------------------------- git


def git(repo: Path, *args: str) -> str:
    out = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True,
                         encoding="utf-8", errors="replace", check=True)
    return out.stdout


def parse_date(s: str) -> datetime:
    return datetime.fromisoformat(s).astimezone(timezone.utc)


@dataclass
class Commit:
    sha: str
    parents: list[str]
    authored: datetime
    committed: datetime
    subject: str
    files: list[tuple[str, int, int]] = field(default_factory=list)


def read_first_parent(repo: Path, ref: str) -> list[Commit]:
    fmt = "%x1e%H%x1f%P%x1f%aI%x1f%cI%x1f%s"
    raw = git(repo, "log", ref, "--first-parent", "--diff-merges=first-parent",
              "--numstat", f"--format={fmt}")
    commits = []
    for block in raw.split("\x1e")[1:]:
        head, _, rest = block.partition("\n")
        sha, parents, a, c, subject = head.split("\x1f")
        files = []
        for line in rest.splitlines():
            parts = line.split("\t")
            if len(parts) == 3:
                add = int(parts[0]) if parts[0].isdigit() else 0
                rem = int(parts[1]) if parts[1].isdigit() else 0
                files.append((parts[2], add, rem))
        commits.append(Commit(sha, parents.split(), parse_date(a), parse_date(c), subject, files))
    return commits


def read_all(repo: Path, ref: str) -> dict[str, Commit]:
    """Every commit reachable from ref, in one git call (no file stats)."""
    raw = git(repo, "log", ref, "--format=%H%x1f%P%x1f%aI%x1f%cI%x1f%s")
    out = {}
    for line in raw.splitlines():
        sha, parents, a, c, subject = line.split("", 4)
        out[sha] = Commit(sha, parents.split(), parse_date(a), parse_date(c), subject)
    return out


class Reach:
    """Walks the mainline in order, keeping the set of commits reachable from the current one.

    For a merge, the commits newly reachable through its second parent are exactly
    `git log --no-merges <first parent>..<second parent>`, without one git call per merge.
    """

    def __init__(self, commits: dict[str, Commit]):
        self.commits, self.seen = commits, set()

    def _walk(self, start: str) -> list[Commit]:
        found, stack = [], [start]
        while stack:
            sha = stack.pop()
            if sha in self.seen or sha not in self.commits:
                continue
            self.seen.add(sha)
            c = self.commits[sha]
            if len(c.parents) <= 1:
                found.append(c)
            stack.extend(c.parents)
        return sorted(found, key=lambda c: (c.committed, c.sha), reverse=True)

    def step(self, c: Commit) -> list[Commit]:
        """Advance to mainline commit c; return the non-merge commits its second parent brings in."""
        for p in c.parents[:1]:
            self._walk(p)  # normally already seen; covers a history that starts mid-chain
        inner = self._walk(c.parents[1]) if len(c.parents) > 1 else []
        for p in c.parents[2:]:
            self._walk(p)
        self.seen.add(c.sha)
        return inner


def read_range(repo: Path, rng: str) -> list[Commit]:
    raw = git(repo, "log", rng, "--no-merges", "--format=%H%x1f%aI%x1f%cI%x1f%s")
    out = []
    for line in raw.splitlines():
        sha, a, c, subject = line.split("\x1f")
        out.append(Commit(sha, [], parse_date(a), parse_date(c), subject))
    return out


# ---------------------------------------------------------------- AI usage (RULES section 7)


def load_usage(paths: list[Path]) -> tuple[dict, dict, list[str]]:
    """Merge usage exports. Sessions and matches are de-duplicated by key, first file wins."""
    sessions, matches, contributors = {}, {}, []
    for p in sorted(paths, key=lambda p: str(p)):
        data = json.loads(Path(p).read_text(encoding="utf-8"))
        if data.get("schema") != "vca-usage-export/1":
            raise SystemExit(f"{p}: not a vca-usage-export/1 file")
        contributors.append(data.get("contributor") or Path(p).stem)
        for s in data["sessions"]:
            sessions.setdefault(s["session"], s)
        for m in data["matches"]:
            matches.setdefault((m["commit"], m["session"]), m)
    return sessions, matches, sorted(set(contributors))


def allocate(sessions: dict, matches: dict, commits: set[str]) -> dict:
    """Split each session's cost and tokens over the mainline commits it wrote (R22).

    Returns {commit: {"cost": float|None, "tokens": float, "sessions": set}}. A session's
    shares on mainline commits are capped at 1 in total, so no cost is counted twice.
    """
    shares: dict[str, dict[str, float]] = {}
    for (commit, sess), m in matches.items():
        if commit in commits and m["share_of_ai"] > 0:
            shares.setdefault(sess, {})[commit] = m["share_of_ai"]
    out: dict[str, dict] = {}
    for sess, per_commit in shares.items():
        total = sum(per_commit.values())
        scale = 1 / total if total > 1 else 1
        s = sessions.get(sess)
        for commit, share in per_commit.items():
            rec = out.setdefault(commit, {"cost": 0.0, "tokens": 0.0, "sessions": set()})
            rec["sessions"].add(sess)
            if s is None or s.get("cost_usd") is None:
                rec["cost"] = None
            elif rec["cost"] is not None:
                rec["cost"] += s["cost_usd"] * share * scale
            if s is not None:
                rec["tokens"] += s.get("total_tokens", 0) * share * scale
    return out


def join_usage(tasks: list, work: list, weeks: dict, paths: list[Path]) -> dict | None:
    for t in tasks:
        t["ai"] = None
    if not paths:
        return None
    sessions, matches, contributors = load_usage(paths)
    by_commit = allocate(sessions, matches, {w["full"] for w in work})

    per_task: dict[str, dict] = {}
    landed = 0.0
    for w in work:
        rec = by_commit.get(w["full"])
        if not rec:
            continue
        landed += rec["cost"] or 0
        if not w["task"]:
            continue
        agg = per_task.setdefault(w["task"], {"cost": 0.0, "tokens": 0.0, "sessions": set(),
                                              "complete": True})
        agg["sessions"] |= rec["sessions"]
        agg["tokens"] += rec["tokens"]
        if rec["cost"] is None:
            agg["complete"] = False
        else:
            agg["cost"] += rec["cost"]
    for t in tasks:
        agg = per_task.get(t["id"])
        if agg:
            t["ai"] = {"cost_usd": round(agg["cost"], 2), "cost_complete": agg["complete"],
                       "tokens": round(agg["tokens"]), "sessions": len(agg["sessions"])}

    for wk in weeks.values():
        wk["ai_cost"] = 0.0
    for s in sessions.values():
        if s.get("last_active") and s.get("cost_usd") is not None:
            wk = weeks.get(iso_week(datetime.fromisoformat(s["last_active"])))
            if wk:
                wk["ai_cost"] = round(wk["ai_cost"] + s["cost_usd"], 2)

    known = [s["cost_usd"] for s in sessions.values() if s.get("cost_usd") is not None]
    total = sum(known)
    task_costs = [t["ai"]["cost_usd"] for t in tasks if t["ai"] and t["ai"]["cost_complete"]]
    return {
        "contributors": contributors,
        "sessions": len(sessions),
        "sessions_unknown_cost": len(sessions) - len(known),
        "total_cost_usd": round(total, 2),
        "total_tokens": sum(s.get("total_tokens", 0) for s in sessions.values()),
        "landed_cost_usd": round(landed, 2),
        "landed_share": round(landed / total, 3) if total else None,
        "commits_with_ai": sum(1 for w in work if w["full"] in by_commit),
        "tasks_with_ai": len(per_task),
        "median_task_cost_usd": median_or_none(task_costs),
        "tasks_with_cost": len(task_costs),
    }


# ---------------------------------------------------------------- build


def iso_week(d: datetime) -> str:
    monday = (d - timedelta(days=d.weekday())).date()
    return monday.isoformat()


def day(d: datetime) -> str:
    return d.date().isoformat()


def build(repo: Path, ref: str, usage_files: list[Path] = ()) -> dict:
    head = git(repo, "rev-parse", ref).strip()
    mainline = list(reversed(read_first_parent(repo, ref)))
    reach = Reach(read_all(repo, ref))

    tasks, work = [], []  # work = every non-merge commit that landed on the mainline
    for c in mainline:
        inner = reach.step(c)
        if len(c.parents) > 1:
            merge = parse_merge(c.subject)
            branch = merge["branch"] if merge else None
            task_id = (f"PR #{merge['pr']}" if merge and merge["pr"] else
                       f"branch {branch}" if branch else f"merge {c.sha[:7]}")
            for ic in inner:
                cls, rule = classify(ic.subject, branch)
                work.append({"sha": ic.sha[:7], "full": ic.sha, "date": day(ic.authored), "class": cls,
                             "rule": rule, "task": task_id, "subject": ic.subject})
            by_branch = branch_prefix_class(branch)
            if by_branch:
                tcls, trule = by_branch
            else:
                counts = {k: 0 for k in CLASSES}
                for ic in inner:
                    counts[classify(ic.subject, branch)[0]] += 1
                counts.pop("unclassified")
                best = max(sorted(counts), key=lambda k: counts[k])
                tcls, trule = (best, f"majority of {len(inner)} commits") if counts[best] else (
                    "unclassified", "no rule matched")
            start = min((ic.authored for ic in inner), default=None)
            issue = ISSUE.search(branch or "")
            tasks.append({
                "id": task_id, "pr": merge["pr"] if merge else None, "branch": branch,
                "issue": issue.group(1) if issue else None, "merge_sha": c.sha[:7],
                "start": day(start) if start else None, "end": day(c.committed),
                "cycle_days": round((c.committed - start).total_seconds() / 86400, 2)
                if start else None,
                "commits": len(inner), "class": tcls, "rule": trule,
                "title": branch or c.subject,
                "evidence": f"merge commit {c.sha[:7]}",
            })
            continue
        squash = SQUASH.search(c.subject)
        cls, rule = classify(c.subject)
        if squash:
            tid = f"PR #{squash.group('num')}"
            tasks.append({
                "id": tid, "pr": int(squash.group("num")), "branch": None, "issue": None,
                "merge_sha": c.sha[:7], "start": None, "end": day(c.committed),
                "cycle_days": None, "commits": 1, "class": cls, "rule": rule,
                "title": SQUASH.sub("", c.subject).strip(),
                "evidence": f"squash commit {c.sha[:7]} (start unknown)",
            })
        work.append({"sha": c.sha[:7], "full": c.sha, "date": day(c.authored), "class": cls, "rule": rule,
                     "task": tid if squash else None, "subject": c.subject})

    # setup-change events (RULES 3.2)
    events = []
    for c in mainline:
        hit = [(p, a, r) for p, a, r in c.files if is_setup_path(p)]
        if hit:
            events.append({
                "sha": c.sha[:7], "date": day(c.committed), "subject": c.subject,
                "files": sorted({p for p, _, _ in hit}),
                "added": sum(a for _, a, _ in hit), "removed": sum(r for _, _, r in hit),
            })
    for e in events:
        d = datetime.fromisoformat(e["date"])
        e["confounded_with"] = [o["sha"] for o in events if o is not e and
                                abs((datetime.fromisoformat(o["date"]) - d).days) <= CONFOUND_DAYS]

    first_day = min(w["date"] for w in work)
    last_day = max(max(w["date"] for w in work), max(t["end"] for t in tasks))
    data_end = datetime.fromisoformat(last_day)

    for e in events:
        t0 = datetime.fromisoformat(e["date"])
        lo, hi = t0 - timedelta(days=WINDOW_DAYS), t0 + timedelta(days=WINDOW_DAYS)
        # The task that delivered the change (merged in the change's own commit) is neither
        # before nor after it: it is how the change arrived.
        own = next((t["id"] for t in tasks if t["merge_sha"] == e["sha"]), None)
        e["delivered_by"] = own
        around = [t for t in tasks if t["id"] != own]
        before = [t for t in around if lo < datetime.fromisoformat(t["end"]) <= t0]
        after = [t for t in around if t0 < datetime.fromisoformat(t["end"]) <= hi]
        cb = [t["cycle_days"] for t in before if t["cycle_days"] is not None]
        ca = [t["cycle_days"] for t in after if t["cycle_days"] is not None]
        interval = bootstrap_diff(cb, ca, e["sha"]) if cb and ca else None
        after_days = min(WINDOW_DAYS, max((data_end - t0).days, 0))

        def defect_share(ts):
            known = [t for t in ts if t["class"] != "unclassified"]
            return round(sum(t["class"] == "defect" for t in known) / len(known), 3) if known else None

        e["window"] = {
            "days": WINDOW_DAYS, "after_days_observed": after_days,
            "before": {"tasks": len(before), "with_cycle": len(cb), "median_cycle": median_or_none(cb),
                       "per_week": round(len(before) / (WINDOW_DAYS / 7), 2),
                       "defect_share": defect_share(before)},
            "after": {"tasks": len(after), "with_cycle": len(ca), "median_cycle": median_or_none(ca),
                      "per_week": round(len(after) / (after_days / 7), 2) if after_days else None,
                      "defect_share": defect_share(after)},
            "diff_median_cycle": round(statistics.median(ca) - statistics.median(cb), 2)
            if cb and ca else None,
            "interval80": list(interval) if interval else None,
        }
        e["verdict"] = verdict(len(cb), len(ca), interval, bool(e["confounded_with"]))

    # weekly series
    weeks: dict[str, dict] = {}
    start_w = datetime.fromisoformat(iso_week(datetime.fromisoformat(first_day)))
    w = start_w
    while w <= data_end:
        weeks[w.date().isoformat()] = {"week": w.date().isoformat(),
                                       **{k: 0 for k in CLASSES}, "tasks": 0, "linked": 0}
        w += timedelta(days=7)
    for item in work:
        wk = weeks[iso_week(datetime.fromisoformat(item["date"]))]
        wk[item["class"]] += 1
        wk["linked"] += 1 if item["task"] else 0
    for t in tasks:
        weeks[iso_week(datetime.fromisoformat(t["end"]))]["tasks"] += 1

    # daily series: commits by the day they were written, tasks by the day they merged
    days: dict[str, dict] = {}
    for item in work:
        days.setdefault(item["date"], {"commits": 0, "tasks": 0})["commits"] += 1
    for t in tasks:
        days.setdefault(t["end"], {"commits": 0, "tasks": 0})["tasks"] += 1

    usage = join_usage(tasks, work, weeks, usage_files)
    for x in work:
        x.pop("full", None)

    linked = sum(1 for x in work if x["task"])
    classified = sum(1 for x in work if x["class"] != "unclassified")
    cycles = [t["cycle_days"] for t in tasks if t["cycle_days"] is not None]
    mix = {k: sum(1 for x in work if x["class"] == k) for k in CLASSES}

    return {
        "schema": "vca-vision-demo/1",
        "source": {"ref": ref, "head": head[:12], "first_day": first_day, "last_day": last_day},
        "rules": {"window_days": WINDOW_DAYS, "confound_days": CONFOUND_DAYS, "min_n": MIN_N,
                  "bootstrap": BOOTSTRAP, "interval": 0.8},
        "summary": {
            "commits": len(work), "tasks": len(tasks), "linked_commits": linked,
            "task_coverage": round(linked / len(work), 3) if work else None,
            "classified_commits": classified,
            "class_coverage": round(classified / len(work), 3) if work else None,
            "median_cycle_days": median_or_none(cycles), "tasks_with_cycle": len(cycles),
            "setup_changes": len(events), "mix": mix,
        },
        "usage": usage,
        "tasks": sorted(tasks, key=lambda t: (t["end"], t["id"])),
        "events": events,
        "weeks": list(weeks.values()),
        "days": dict(sorted(days.items())),
        "unlinked_sample": [x for x in work if not x["task"]][-12:],
        "not_measured": ([] if usage else ["Tokens and cost per task", "Sessions per task"])
        + ["Human interventions", "Escaped defects", "A/B experiments"],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", default=str(HERE.parent))
    ap.add_argument("--ref", default="HEAD")
    ap.add_argument("--out", default=str(HERE / "dist"))
    ap.add_argument("--usage", action="append", default=[],
                    help="team usage export (vca-usage-export/1 JSON); repeat for each teammate")
    args = ap.parse_args(argv)

    data = build(Path(args.repo), args.ref, [Path(p) for p in args.usage])
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "data.json").write_text(json.dumps(data, sort_keys=True, indent=2, ensure_ascii=False)
                                   + "\n", encoding="utf-8")
    s = data["summary"]
    print(f"{s['tasks']} tasks, {s['commits']} commits, {s['setup_changes']} setup changes, "
          f"task coverage {s['task_coverage']:.0%} -> {out / 'data.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
