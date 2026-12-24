"""The vca command line's reports, for the dashboard.

`vca ingest` builds a SQLite database (~/.vca/vca.db) and its reporting views. This module opens
that database read-only and asks the same questions as `vca session`, `delivery`, `quality` and
`cost`, over the same views and with the same formulas (crates/vca/src/analytics.rs), so the
dashboard and the terminal always show the same numbers. It never writes to the database: to
refresh it, it runs the `vca` program itself.
"""
from __future__ import annotations

import os
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
GROUPS = ("model", "provider", "task")
WINDOWS = (7, 30, 90, 0)  # 0 = all time
VIEWS = ("view_session_metrics_base", "view_change_metrics_base", "view_commit_session_metrics_base",
         "view_task_session_metrics_base", "view_task_commit_metrics_base")
# Commits made straight on these are not a task's own work (the CLI's is_integration_branch).
SHARED = "('staging', 'main', 'master', 'develop', '(unknown)')"


# ----------------------------------------------------------------- where the data and the program are

def data_home() -> Path:
    """The folder the CLI keeps .vca in (same order as crates/vca/src/data_home.rs)."""
    for key in ("VCA_HOME", "PACEFLOW_HOME", "AIENG_HOME", "AEA_HOME"):
        if os.environ.get(key):
            return Path(os.environ[key])
    return Path.home()


def db_path() -> Path:
    return data_home() / ".vca" / "vca.db"


def program() -> str | None:
    """The vca program: bundled with the app, built in this repository, or on PATH."""
    exe = "vca.exe" if os.name == "nt" else "vca"
    target = HERE.parent.parent / "target"
    for p in (Path(getattr(sys, "_MEIPASS", HERE)) / "cli" / exe, target / "release" / exe, target / "debug" / exe):
        if p.is_file():
            return str(p)
    found = shutil.which("vca")
    # VCA.exe is also the name of the packaged dashboard: never start ourselves.
    if found and getattr(sys, "frozen", False) and os.path.normcase(os.path.realpath(found)) == os.path.normcase(os.path.realpath(sys.executable)):
        return None
    return found


def connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.is_file():
        return None
    con = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)
    con.row_factory = sqlite3.Row
    names = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type = 'view'")}
    if not names.issuperset(VIEWS):
        con.close()
        return None
    return con


# ----------------------------------------------------------------- refresh (`vca ingest`)

_job = {"running": False, "error": None, "finished": 0.0}
_job_lock = threading.Lock()


def _ingest(exe: str) -> None:
    error = None
    try:
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        # The reporting views are only made when a report runs, so ask for one after the import.
        for command in (["ingest"], ["session", "--overall", "--all-projects"]):
            done = subprocess.run([exe, *command], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, timeout=1800, creationflags=flags)
            if done.returncode:
                lines = done.stdout.decode("utf-8", "replace").strip().splitlines()
                error = lines[-1][:300] if lines else "The update stopped early."
                break
    except (OSError, subprocess.SubprocessError) as exc:
        error = str(exc)[:300]
    with _job_lock:
        _job.update(running=False, error=error, finished=time.time())


def refresh() -> dict:
    """Start `vca ingest` unless one is already running."""
    exe = program()
    with _job_lock:
        if exe and not _job["running"]:
            _job.update(running=True, error=None)
            threading.Thread(target=_ingest, args=(exe,), daemon=True).start()
    return status()


def status() -> dict:
    path = db_path()
    with _job_lock:
        job = dict(_job)
    updated = path.stat().st_mtime if path.is_file() else None
    return {"available": program() is not None, "running": job["running"], "error": job["error"],
            "ready": path.is_file(), "updated": max(updated, job["finished"]) if updated else None}


# ----------------------------------------------------------------- the four reports

def _where(roots: list[str], column: str, start: str | None, end: str | None, prefix: str = "") -> tuple[str, list]:
    sql = f"{prefix}repo_root IN ({','.join('?' * len(roots))})"
    args: list = list(roots)
    if start:
        sql += f" AND date({column}) >= date(?)"
        args.append(start)
    if end:
        sql += f" AND date({column}) <= date(?)"
        args.append(end)
    return sql, args


def _key(group: str | None, weekly: bool) -> str:
    if weekly:
        return "week_start"
    return {None: "'all'", "model": "COALESCE(model_name, '(unknown)')", "provider": "provider",
            "task": "task_key"}[group]


def _rate(n, d) -> dict | None:
    """A percentage with the counts behind it; None when there is nothing to measure."""
    return {"v": n / d * 100, "n": n, "d": d} if d else None


def session_rows(con, roots, start=None, end=None, group=None, weekly=False) -> dict:
    weighted = group == "task"
    view = "view_task_session_metrics_base" if weighted else "view_session_metrics_base"
    w = "(CASE WHEN attribution_weight > 0 THEN attribution_weight ELSE 1 END)" if weighted else "1.0"
    commit = "commit_within_window_flag" if weighted else "session_commit_within_4h_flag"
    where, args = _where(roots, "started_at", start, end)
    if weighted:
        where += f" AND COALESCE(branch_name, '') NOT IN {SHARED}"

    def total(cond):
        return f"SUM(CASE WHEN {cond} THEN {w} ELSE 0 END)"

    def avg(col):
        return f"SUM(CASE WHEN {col} IS NOT NULL THEN {w} * {col} ELSE 0 END) / NULLIF({total(col + ' IS NOT NULL')}, 0)"

    sql = f"""SELECT {_key(group, weekly)} AS k, COUNT(*) AS sessions,
        {avg('user_turn_count')} AS prompts, {avg('minutes_to_first_accepted_change')} AS first_change,
        {total('debug_loop_flag = 1')} AS loop_n, {total('debug_loop_flag IS NOT NULL')} AS loop_d,
        {total('mid_session_error_paste_flag = 1')} AS err_n, {total('mid_session_error_paste_flag IS NOT NULL')} AS err_d,
        {total(commit + ' = 1')} AS com_n, {total(commit + ' IS NOT NULL')} AS com_d,
        {total('user_turn_count IS NOT NULL AND accepted_output_flag = 0')} AS non_n, {total('user_turn_count IS NOT NULL')} AS non_d
        FROM {view} WHERE {where} GROUP BY k HAVING sessions > 0"""
    return {r["k"]: {"sessions": r["sessions"], "prompts": r["prompts"], "first_change": r["first_change"],
                     "loop": _rate(r["loop_n"], r["loop_d"]), "error": _rate(r["err_n"], r["err_d"]),
                     "to_commit": _rate(r["com_n"], r["com_d"]), "no_output": _rate(r["non_n"], r["non_d"])}
            for r in con.execute(sql, args)}


def _commit_view(group: str | None) -> str:
    return {"task": "view_task_commit_metrics_base", None: "view_change_metrics_base"}.get(group, "view_commit_session_metrics_base")


def delivery_rows(con, roots, start=None, end=None, group=None, weekly=False) -> dict:
    where, args = _where(roots, "commit_time", start, end)
    if group == "task":
        where += f" AND COALESCE(branch_name, '') NOT IN {SHARED}"
    github = "b.heavy_ai_flag = 1 AND eo.repo_key LIKE 'git:github.com/%'"
    landed = """CASE WHEN b.mainline_reached_at IS NOT NULL AND julianday(b.mainline_reached_at) > julianday(b.commit_time) THEN b.mainline_reached_at
        WHEN pr.pr_merged_at IS NOT NULL AND julianday(pr.pr_merged_at) > julianday(b.commit_time) THEN pr.pr_merged_at
        ELSE b.mainline_reached_at END"""
    key = "b.week_start" if weekly else {None: "'all'", "model": "COALESCE(b.model_name, '(unknown)')"}.get(group, "b." + _key(group, False))

    def count(cond):
        return f"COUNT(DISTINCT CASE WHEN {cond} THEN b.repo_root || b.commit_sha END)"

    sql = f"""SELECT {key} AS k, {count('1')} AS commits, {count('b.heavy_ai_flag = 1')} AS heavy,
        {count('b.heavy_ai_flag = 1 AND b.merged_to_mainline_flag = 1')} AS main_n,
        {count(github + " AND lu.status IN ('resolved', 'no_pr')")} AS pr_d, {count(github + ' AND pr.pr_opened_flag = 1')} AS pr_n,
        {count(github + ' AND pr.pr_opened_flag = 1 AND pr.pr_merged_flag = 1')} AS merged_n,
        AVG(CASE WHEN b.heavy_ai_flag = 1 AND b.merged_to_mainline_flag = 1 AND ({landed}) IS NOT NULL
                  AND julianday(({landed})) >= julianday(b.commit_time)
             THEN (julianday(({landed})) - julianday(b.commit_time)) * 24.0 END) AS lead
        FROM (SELECT * FROM {_commit_view(group)} WHERE {where}) b
        LEFT JOIN event_commit_outcome eo ON eo.repo_root = b.repo_root AND eo.commit_sha = b.commit_sha
        LEFT JOIN fact_github_commit_pr_lookup lu ON lu.repo_key = eo.repo_key AND lu.commit_sha = b.commit_sha
        LEFT JOIN event_commit_pr_outcome pr ON pr.repo_root = b.repo_root AND pr.commit_sha = b.commit_sha
        GROUP BY k HAVING commits > 0"""
    return {r["k"]: {"commits": r["commits"], "heavy": r["heavy"], "mainline": _rate(r["main_n"], r["heavy"]),
                     "lead": r["lead"], "pr_reach": _rate(r["pr_n"], r["pr_d"]) if r["pr_d"] else None,
                     "pr_merge": _rate(r["merged_n"], r["pr_n"])}
            for r in con.execute(sql, args)}


def quality_rows(con, roots, start=None, end=None, group=None, weekly=False) -> dict:
    view = _commit_view(group)
    # A commit written by several sessions counts once, split by how much of it each one wrote.
    w = "share_of_ai" if view == "view_commit_session_metrics_base" else "1.0"
    where, args = _where(roots, "commit_time", start, end)
    if group == "task":
        where += f" AND COALESCE(branch_name, '') NOT IN {SHARED}"

    def total(cond, value="1"):
        return f"COALESCE(SUM(CASE WHEN heavy_ai_flag = 1 AND {cond} THEN {w} * {value} ELSE 0 END), 0)"

    sql = f"""SELECT {_key(group, weekly)} AS k,
        {total('1', 'ai_added_lines_removed_within_window')} AS churn_n, {total('1', 'ai_added_lines_reaching_mainline')} AS churn_d,
        {total('merged_to_mainline_flag = 1 AND bug_after_merge_flag = 1')} AS bug_n, {total('merged_to_mainline_flag = 1')} AS bug_d,
        {total('reverted_later_flag = 1')} AS rev_n, {total('1')} AS rev_d
        FROM {view} WHERE {where} GROUP BY k"""
    # The CLI rounds both sides to whole commits or lines before dividing.
    return {r["k"]: {name: _rate(_round(r[name + "_n"]), _round(r[name + "_d"])) for name in ("churn", "bug", "rev")}
            for r in con.execute(sql, args)}


def _round(v: float) -> int:
    return int(v + 0.5)  # SQLite's ROUND: halves go up


# The cost table keeps the bare model name; the other reports put the agent in front of it.
_MODEL = """CASE WHEN NULLIF(TRIM(ec.model_name), '') IS NULL THEN ec.provider || '/(unknown)'
    WHEN ec.model_name LIKE ec.provider || '/%' THEN ec.model_name ELSE ec.provider || '/' || ec.model_name END"""


def cost_rows(con, roots, start=None, end=None, group=None, weekly=False) -> dict:
    task = group == "task"
    when = "COALESCE(ec.started_at, ec.ended_at)"
    where, args = _where(roots, when, start, end, "ec.")
    if task:
        where += f" AND COALESCE(ts.branch_name, '') NOT IN {SHARED}"
    key = (f"date({when}, '-' || ((CAST(strftime('%w', {when}) AS INTEGER) + 6) % 7) || ' days')" if weekly
           else {None: "'all'", "model": _MODEL, "provider": "ec.provider",
                 "task": "ts.task_key"}[group])
    join = "JOIN event_task_session ts ON ts.provider = ec.provider AND ts.session_id = ec.session_id" if task else ""
    price = "COALESCE(ec.actual_cost_usd, ec.estimated_cost_usd)"
    sql = f"""SELECT {key} AS k, COUNT(DISTINCT ec.session_id) AS sessions,
        COUNT(DISTINCT CASE WHEN {price} IS NOT NULL THEN ec.session_id END) AS priced,
        COUNT(DISTINCT CASE WHEN ec.accepted_output_flag = 1 THEN ec.session_id END) AS accepted,
        COUNT(DISTINCT CASE WHEN ec.total_tokens > 0 THEN ec.session_id END) AS used,
        COALESCE(SUM(ec.accepted_total_changed_lines), 0) AS lines, COALESCE(SUM(ec.total_tokens), 0) AS tokens, SUM({price}) AS cost,
        COALESCE(SUM((SELECT COUNT(DISTINCT cs.commit_sha) FROM event_commit_session cs
            JOIN event_commit_outcome eo ON eo.repo_root = cs.repo_root AND eo.commit_sha = cs.commit_sha
            WHERE cs.provider = ec.provider AND cs.session_id = ec.session_id
              AND eo.heavy_ai_flag = 1 AND eo.merged_to_mainline_flag = 1)), 0) AS landed
        FROM event_session_cost ec {join} WHERE {where} GROUP BY k"""
    out = {}
    for r in con.execute(sql, args):
        c = r["cost"]
        out[r["k"]] = {"cost": c, "tokens": r["tokens"], "coverage": _rate(r["priced"], r["used"]),
                       "per_session": c / r["sessions"] if c is not None else None,
                       "per_accepted": c / r["accepted"] if c is not None and r["accepted"] else None,
                       "per_line": c / r["lines"] if c is not None and r["lines"] else None,
                       "per_mainline": c / r["landed"] if c is not None and r["landed"] else None}
    return out


_TASK = re.compile(r"^[A-Z]+-\d+$")
REPORTS = (session_rows, delivery_rows, quality_rows, cost_rows)


def combined(con, roots, start=None, end=None, group=None, weekly=False) -> dict:
    """{key: every measure of the four reports}."""
    out: dict = {}
    for report in REPORTS:
        for k, v in report(con, roots, start, end, group, weekly).items():
            if k is None or (group == "task" and not _TASK.match(k)):
                continue
            out.setdefault(k, {}).update(v)
    return out


def repo_roots(con, repo: str) -> list[str]:
    """How the database spells this repository's folder."""
    def plain(path):  # on Windows the command line puts \\?\ in front of the path
        return os.path.normcase(os.path.normpath(path.removeprefix("\\\\?\\")))

    want = plain(repo)
    seen = {r[0] for r in con.execute("SELECT repo_root FROM event_commit_outcome UNION SELECT repo_root FROM event_session_quality") if r[0]}
    return sorted(r for r in seen if plain(r) == want)


def report(repo: str, days: int = 30, group: str = "model", today: date | None = None) -> dict:
    """Everything the dashboard's report section shows for one project."""
    if group not in GROUPS or days not in WINDOWS:
        raise ValueError("unknown report option")
    out = {"status": status(), "days": days, "group": group, "data": False}
    con = connect()
    if con is None:
        return out
    try:
        roots = repo_roots(con, repo)
        if not roots:
            return out
        today = today or date.today()
        # The same windows as `vca tui`: the last N days, and the N days before them.
        start = (today - timedelta(days=days - 1)).isoformat() if days else None
        until = today.isoformat()
        before = ((today - timedelta(days=2 * days - 1)).isoformat(), (today - timedelta(days=days)).isoformat()) if days else None
        weeks = combined(con, roots, (today - timedelta(days=max(days, 84) - 1)).isoformat() if days else None, until, None, True)
        rows = combined(con, roots, start, until, group)
        human = rows.pop("human/(unknown)", None) or rows.pop("human", None)
        out.update(data=True, overall=combined(con, roots, start, until).get("all"),
                   previous=combined(con, roots, *before).get("all") if before else None,
                   groups=[{"name": k, **v} for k, v in rows.items()], human=human,
                   weeks=[{"week": k, **weeks[k]} for k in sorted(weeks)])
        return out
    finally:
        con.close()
