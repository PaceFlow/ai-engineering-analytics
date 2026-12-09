"""Export AI usage from a local VCA/Paceflow database, numbers only.

Each teammate runs this on their own machine after `vca ingest`, then shares the JSON file:

    python vision-demo/export_usage.py --name daniel

What the file contains: per AI session, the provider, model, last-active date, token counts
and cost; and per commit, which session wrote what share of it. What it never contains:
prompts, responses, file paths, file contents, emails or device ids. Session ids are hashed.
The database is opened read-only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
from pathlib import Path

SCHEMA = "vca-usage-export/1"
DEFAULT_DBS = ["~/.vca/vca.db", "~/.paceflow/paceflow.db"]
TOKEN_FIELDS = ["input_tokens", "cached_input_tokens", "cache_creation_tokens",
                "output_tokens", "reasoning_tokens", "total_tokens"]


def session_key(provider: str, session_id: str) -> str:
    return hashlib.sha256(f"{provider}:{session_id}".encode()).hexdigest()[:16]


def repo_matches(repo_root: str | None, repo_name: str | None) -> bool:
    if repo_name is None:
        return True
    if not repo_root:
        return False
    name = repo_root.replace("\\", "/").rstrip("/").rsplit("/", 1)[-1]
    return name == repo_name


def find_db(explicit: str | None) -> Path:
    for candidate in ([explicit] if explicit else DEFAULT_DBS):
        p = Path(os.path.expanduser(candidate))
        if p.is_file():
            return p
    raise SystemExit("No VCA database found. Run `vca ingest` first, or pass --db.")


def export(db: Path, repo_name: str | None, name: str) -> dict:
    con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row

    matches = {}
    for r in con.execute("SELECT repo_root, commit_sha, provider, session_id, matched_lines, "
                         "share_of_commit, share_of_ai FROM fact_commit_session_match"):
        if not repo_matches(r["repo_root"], repo_name):
            continue
        key = (r["commit_sha"], session_key(r["provider"], r["session_id"]))
        matches[key] = {"commit": r["commit_sha"], "session": key[1],
                        "matched_lines": round(r["matched_lines"] or 0, 2),
                        "share_of_commit": round(r["share_of_commit"] or 0, 4),
                        "share_of_ai": round(r["share_of_ai"] or 0, 4)}
    matched_sessions = {m["session"] for m in matches.values()}

    sessions = {}
    for r in con.execute("SELECT * FROM view_session_cost"):
        key = session_key(r["provider"], r["session_id"])
        if key not in matched_sessions and not repo_matches(r["repo_root"], repo_name):
            continue
        s = sessions.setdefault(key, {"session": key, "provider": r["provider"], "models": [],
                                      "last_active": None, "cost_usd": None, "cost_source": None,
                                      **{f: 0 for f in TOKEN_FIELDS}})
        for f in TOKEN_FIELDS:
            s[f] += int(r[f] or 0)
        if r["model_name"] and r["model_name"] not in s["models"]:
            s["models"].append(r["model_name"])
        cost = r["actual_cost_usd"] if r["actual_cost_usd"] is not None else r["estimated_cost_usd"]
        if cost is not None:
            s["cost_usd"] = round((s["cost_usd"] or 0) + cost, 6)
            s["cost_source"] = "actual" if r["actual_cost_usd"] is not None else "estimated"
        day = (r["last_active"] or "")[:10] or None
        if day and (s["last_active"] is None or day > s["last_active"]):
            s["last_active"] = day
    con.close()

    for s in sessions.values():
        s["models"].sort()
    return {
        "schema": SCHEMA,
        "contributor": name,
        "repo": repo_name,
        "sessions": sorted(sessions.values(), key=lambda s: s["session"]),
        "matches": sorted(matches.values(), key=lambda m: (m["commit"], m["session"])),
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--name", required=True, help="your first name, shown as the data source")
    ap.add_argument("--db", help="database path (default: ~/.vca/vca.db, then ~/.paceflow/paceflow.db)")
    ap.add_argument("--repo", default="ai-engineering-analytics",
                    help="repository folder name to keep (default: %(default)s)")
    ap.add_argument("--all-repos", action="store_true", help="keep every repository")
    ap.add_argument("--out", help="output file (default: usage-<name>.json)")
    args = ap.parse_args(argv)

    db = find_db(args.db)
    data = export(db, None if args.all_repos else args.repo, args.name)
    out = Path(args.out or f"usage-{args.name.lower()}.json")
    out.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    cost = sum(s["cost_usd"] or 0 for s in data["sessions"])
    print(f"Read {db}\nWrote {out}: {len(data['sessions'])} sessions, "
          f"{len(data['matches'])} commit matches, ${cost:,.2f} AI cost.\n"
          "Contains numbers only: no prompts, paths or emails. Share this file.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
