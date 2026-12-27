//! Setup observations are dated evidence; filesystem scans never backdate installation.
use anyhow::{Result, bail};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};

pub const SCHEMA:&str="
CREATE TABLE IF NOT EXISTS setup_observation (
 id TEXT PRIMARY KEY, repo_root TEXT, identity TEXT NOT NULL, kind TEXT NOT NULL,
 fingerprint TEXT, observed_at TEXT NOT NULL, effective_at TEXT,
 previous_observed_at TEXT, source TEXT NOT NULL, state TEXT NOT NULL,
 provider TEXT, session_id TEXT, detail TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_setup_observed ON setup_observation(observed_at);
CREATE TABLE IF NOT EXISTS setup_scan (
 root TEXT PRIMARY KEY, repo_root TEXT, observed_at TEXT NOT NULL,
 complete INTEGER NOT NULL, identities_json TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS session_setup (
 provider TEXT NOT NULL, session_id TEXT NOT NULL, repo_root TEXT, started_at TEXT,
 setup_fingerprint TEXT NOT NULL, fingerprint TEXT NOT NULL, items INTEGER NOT NULL,
 model TEXT, agent_version TEXT, changed INTEGER NOT NULL, computed_at TEXT NOT NULL,
 PRIMARY KEY(provider, session_id));
CREATE TABLE IF NOT EXISTS change_milestone (
 id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL, at TEXT NOT NULL,
 repo_root TEXT, kind TEXT NOT NULL, note TEXT NOT NULL DEFAULT '', observation_id TEXT,
 created_at TEXT NOT NULL DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS classifier_auto_project (
 repo_root TEXT PRIMARY KEY, enabled INTEGER NOT NULL, since TEXT NOT NULL,
 monthly_budget REAL NOT NULL, max_run_usd REAL NOT NULL, updated_at TEXT NOT NULL DEFAULT (datetime('now')));
CREATE TABLE IF NOT EXISTS classifier_project_spend (
 request_id INTEGER PRIMARY KEY, repo_root TEXT NOT NULL, at TEXT NOT NULL, usd REAL NOT NULL);
CREATE TABLE IF NOT EXISTS classifier_auto_state (
 provider TEXT NOT NULL,session_id TEXT NOT NULL,fingerprint TEXT NOT NULL,
 question_version TEXT NOT NULL,status TEXT NOT NULL,error TEXT,updated_at TEXT NOT NULL,
 PRIMARY KEY(provider,session_id));
";
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Milestone {
    pub id: i64,
    pub title: String,
    pub at: String,
    pub repo_root: Option<String>,
    pub kind: String,
    pub note: String,
    pub observation_id: Option<String>,
}
/// The setup one session ran with, as hashes only.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionSetup {
    pub provider: String,
    pub session_id: String,
    pub repo_root: Option<String>,
    pub started_at: Option<String>,
    /// Hash of the skills, instructions and config files in effect at the session start.
    pub setup_fingerprint: String,
    /// `setup_fingerprint` plus the session's main model and agent version.
    pub fingerprint: String,
    /// Number of setup files in the hash.
    pub items: i64,
    pub model: Option<String>,
    pub agent_version: Option<String>,
    /// The setup differs from the previous session of this agent in this repository: a
    /// setup change for this person and repository.
    pub changed: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Observation {
    pub id: String,
    pub repo_root: Option<String>,
    pub identity: String,
    pub kind: String,
    pub fingerprint: Option<String>,
    pub observed_at: String,
    pub effective_at: Option<String>,
    pub previous_observed_at: Option<String>,
    pub source: String,
    pub state: String,
    pub provider: Option<String>,
    pub session_id: Option<String>,
    pub detail: String,
}
pub fn milestones(conn: &Connection, repo: Option<&str>) -> Result<Vec<Milestone>> {
    let mut stmt=conn.prepare("SELECT id,title,at,repo_root,kind,note,observation_id FROM change_milestone WHERE ?1 IS NULL OR repo_root IS NULL OR repo_root=?1 ORDER BY at,id")?;
    Ok(stmt
        .query_map([repo], |r| {
            Ok(Milestone {
                id: r.get(0)?,
                title: r.get(1)?,
                at: r.get(2)?,
                repo_root: r.get(3)?,
                kind: r.get(4)?,
                note: r.get(5)?,
                observation_id: r.get(6)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}
pub fn observations(conn: &Connection, repo: Option<&str>) -> Result<Vec<Observation>> {
    let mut stmt=conn.prepare("SELECT id,repo_root,identity,kind,fingerprint,observed_at,effective_at,previous_observed_at,source,state,provider,session_id,detail FROM setup_observation WHERE ?1 IS NULL OR repo_root IS NULL OR repo_root=?1 ORDER BY COALESCE(effective_at,observed_at),observed_at,rowid")?;
    Ok(stmt
        .query_map([repo], |r| {
            Ok(Observation {
                id: r.get(0)?,
                repo_root: r.get(1)?,
                identity: r.get(2)?,
                kind: r.get(3)?,
                fingerprint: r.get(4)?,
                observed_at: r.get(5)?,
                effective_at: r.get(6)?,
                previous_observed_at: r.get(7)?,
                source: r.get(8)?,
                state: r.get(9)?,
                provider: r.get(10)?,
                session_id: r.get(11)?,
                detail: r.get(12)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}
#[allow(clippy::too_many_arguments)]
pub fn save_milestone(
    conn: &Connection,
    id: Option<i64>,
    title: &str,
    at: &str,
    repo: Option<&str>,
    kind: &str,
    note: &str,
    observation: Option<&str>,
) -> Result<i64> {
    if title.trim().is_empty() {
        bail!("A milestone needs a title");
    }
    let at = chrono::DateTime::parse_from_rfc3339(at)?
        .with_timezone(&chrono::Utc)
        .to_rfc3339();
    if let Some(observation) = observation {
        let found: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM setup_observation WHERE id=?1)",
            [observation],
            |r| r.get(0),
        )?;
        if !found {
            bail!("Observation not found");
        }
    }
    if let Some(id) = id {
        if conn.execute("UPDATE change_milestone SET title=?2,at=?3,repo_root=?4,kind=?5,note=?6,observation_id=?7 WHERE id=?1",params![id,title,at,repo,kind,note,observation])?==0 {bail!("Milestone not found");}
        Ok(id)
    } else {
        conn.execute("INSERT INTO change_milestone(title,at,repo_root,kind,note,observation_id) VALUES(?1,?2,?3,?4,?5,?6)",params![title,at,repo,kind,note,observation])?;
        Ok(conn.last_insert_rowid())
    }
}
fn store(conn: &Connection, o: &Observation) -> Result<()> {
    conn.execute("INSERT OR IGNORE INTO setup_observation VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",params![o.id,o.repo_root,o.identity,o.kind,o.fingerprint,o.observed_at,o.effective_at,o.previous_observed_at,o.source,o.state,o.provider,o.session_id,o.detail])?;
    Ok(())
}
fn hash(s: &str) -> String {
    format!("{:x}", md5::compute(s))
}

/// What a scan root holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Inventory {
    /// `<root>/<name>/SKILL.md`, one skill per directory.
    Skills,
    /// These files below the root, each with its kind. The inventory is complete for the list.
    Files(&'static [(&'static str, &'static str)]),
    /// Every `*.md` / `*.mdc` file below the root (commands, sub-agents, cursor rules).
    Markdown(&'static str),
}
/// Repository files an agent reads. Nested `CLAUDE.md` / `AGENTS.md` come from git history.
const REPO_FILES: &[(&str, &str)] = &[
    ("AGENTS.md", "instructions"),
    ("CLAUDE.md", "instructions"),
    (".cursorrules", "instructions"),
    ("AGENTS.override.md", "instructions"),
    ("CLAUDE.local.md", "instructions"),
    (".claude/CLAUDE.md", "instructions"),
    (".codex/AGENTS.md", "instructions"),
    (".github/copilot-instructions.md", "instructions"),
    (".claude/settings.json", "hook"),
    (".claude/settings.local.json", "hook"),
    (".mcp.json", "mcp_config"),
    (".cursor/mcp.json", "mcp_config"),
    (".codex/config.toml", "config"),
    ("opencode.json", "config"),
];
const CLAUDE_HOME_FILES: &[(&str, &str)] = &[
    (".claude/CLAUDE.md", "instructions"),
    (".claude/settings.json", "hook"),
    (".cursor/mcp.json", "mcp_config"),
    (".config/opencode/opencode.json", "config"),
];
const CODEX_HOME_FILES: &[(&str, &str)] = &[
    ("AGENTS.md", "instructions"),
    ("AGENTS.override.md", "instructions"),
    ("config.toml", "config"),
];
pub fn capture(conn: &Connection, repo: Option<&str>, additional: &[PathBuf]) -> Result<usize> {
    let before: i64 = conn.query_row("SELECT COUNT(*) FROM setup_observation", [], |r| r.get(0))?;
    let now = chrono::Utc::now().to_rfc3339();
    let (tz, _) = super::trends::timezone(conn, None)?;
    conn.execute(
        "INSERT OR IGNORE INTO analytics_setting VALUES('timezone',?1)",
        [tz.name()],
    )?;
    let repos = if let Some(repo) = repo {
        vec![repo.to_string()]
    } else {
        let mut stmt = conn.prepare("SELECT DISTINCT repo_root FROM metadata_repositories")?;
        stmt.query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?
    };
    let mut roots: Vec<(PathBuf, Option<String>, Inventory)> = Vec::new();
    for repo in &repos {
        for dir in [
            ".agents/skills",
            ".claude/skills",
            ".codex/skills",
            ".cursor/skills",
            ".opencode/skills",
            "skills",
        ] {
            roots.push((
                Path::new(repo).join(dir),
                Some(repo.clone()),
                Inventory::Skills,
            ));
        }
        // An instruction inventory is only complete for these allowlisted root files.
        roots.push((
            PathBuf::from(repo),
            Some(repo.clone()),
            Inventory::Files(REPO_FILES),
        ));
        for (dir, kind) in [
            (".claude/commands", "instructions"),
            (".claude/agents", "instructions"),
            (".cursor/rules", "instructions"),
        ] {
            roots.push((
                Path::new(repo).join(dir),
                Some(repo.clone()),
                Inventory::Markdown(kind),
            ));
        }
    }
    if let Some(home) = crate::path_utils::agent_home() {
        for dir in [
            ".agents/skills",
            ".claude/skills",
            ".cursor/skills",
            ".config/opencode/skills",
        ] {
            roots.push((home.join(dir), None, Inventory::Skills));
        }
        roots.push((home.clone(), None, Inventory::Files(CLAUDE_HOME_FILES)));
        for dir in [".claude/commands", ".claude/agents"] {
            roots.push((home.join(dir), None, Inventory::Markdown("instructions")));
        }
    }
    if let Ok(home) = crate::path_utils::codex_home() {
        roots.push((home.join("skills"), None, Inventory::Skills));
        roots.push((home.clone(), None, Inventory::Files(CODEX_HOME_FILES)));
        roots.push((
            home.join("prompts"),
            None,
            Inventory::Markdown("instructions"),
        ));
    }
    for path in additional {
        roots.push((path.clone(), repo.map(str::to_owned), Inventory::Skills));
    }
    if let Some(json) = conn
        .query_row(
            "SELECT value FROM analytics_setting WHERE key='skill_roots'",
            [],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    {
        for path in serde_json::from_str::<Vec<PathBuf>>(&json)? {
            roots.push((path, None, Inventory::Skills));
        }
    }
    roots.sort();
    roots.dedup();
    for (root, scope, inventory) in roots {
        scan(conn, &root, scope.as_deref(), inventory, &now)?;
    }
    capture_sessions(conn, repo, &now)?;
    capture_from_git(conn, repo, &now)?;
    refresh_session_setup(conn, &now)?;
    let after: i64 = conn.query_row("SELECT COUNT(*) FROM setup_observation", [], |r| r.get(0))?;
    Ok((after - before) as usize)
}
fn scan(
    conn: &Connection,
    root: &Path,
    repo: Option<&str>,
    inventory: Inventory,
    now: &str,
) -> Result<()> {
    let root_id = format!(
        "{}:{}",
        match inventory {
            Inventory::Files(_) => "instructions",
            Inventory::Skills => "skills",
            Inventory::Markdown(_) => "files",
        },
        root.display()
    );
    let previous: Option<(String, bool, String)> = conn
        .query_row(
            "SELECT observed_at,complete,identities_json FROM setup_scan WHERE root=?1",
            [&root_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let mut files: Vec<(PathBuf, &str)> = Vec::new();
    let mut complete = true;
    match inventory {
        Inventory::Files(list) => {
            for (name, kind) in list {
                files.push((root.join(name), kind));
            }
            if !root.is_dir() {
                complete = false;
            }
        }
        Inventory::Markdown(kind) => {
            let mut stack = vec![root.to_path_buf()];
            while let Some(dir) = stack.pop() {
                match std::fs::read_dir(&dir) {
                    Ok(entries) => {
                        for e in entries.flatten() {
                            let path = e.path();
                            if path.is_dir() {
                                stack.push(path);
                            } else if path.extension().is_some_and(|x| x == "md" || x == "mdc") {
                                files.push((path, kind));
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(_) => complete = false,
                }
                if files.len() > 500 {
                    complete = false;
                    break;
                }
            }
        }
        Inventory::Skills => match std::fs::read_dir(root) {
            Ok(entries) => {
                for entry in entries {
                    match entry {
                        Ok(e) => files.push((e.path().join("SKILL.md"), "skill")),
                        Err(_) => complete = false,
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => complete = false,
        },
    }
    let mut identities = BTreeSet::new();
    for (file, kind) in files {
        let identity = file.to_string_lossy().replace('\\', "/");
        let meta = match std::fs::metadata(&file) {
            Ok(meta) if meta.is_file() && meta.len() <= 128_000 => meta,
            Ok(_) => {
                complete = false;
                continue;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => {
                complete = false;
                continue;
            }
        };
        let effective_at = meta
            .modified()
            .ok()
            .map(|t| chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339());
        identities.insert(identity.clone());
        let bytes = match std::fs::read(&file) {
            Ok(v) => v,
            Err(_) => {
                complete = false;
                continue;
            }
        };
        let fingerprint = content_fingerprint(&identity, &bytes);
        let last:Option<(Option<String>,String)>=conn.query_row("SELECT fingerprint,state FROM setup_observation WHERE identity=?1 AND source='filesystem' ORDER BY observed_at DESC,rowid DESC LIMIT 1",[&identity],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if last
            .as_ref()
            .is_some_and(|(fp, state)| fp.as_deref() == Some(&fingerprint) && state != "removed")
        {
            continue;
        }
        store(
            conn,
            &Observation {
                id: hash(&format!("{identity}|{fingerprint}|{now}")),
                repo_root: repo.map(str::to_owned),
                identity: identity.clone(),
                kind: kind.into(),
                fingerprint: Some(fingerprint),
                observed_at: now.into(),
                effective_at,
                previous_observed_at: previous.as_ref().map(|p| p.0.clone()),
                source: "filesystem".into(),
                state: if last.is_some() {
                    "changed"
                } else {
                    "first_observed"
                }
                .into(),
                provider: None,
                session_id: None,
                detail:
                    "Current file fingerprint; historical version and installation date unverified"
                        .into(),
            },
        )?;
    }
    if complete && let Some((at, true, old)) = &previous {
        let old: BTreeSet<String> = serde_json::from_str(old)?;
        for identity in old.difference(&identities) {
            store(
                conn,
                &Observation {
                    id: hash(&format!("{identity}|removed|{now}")),
                    repo_root: repo.map(str::to_owned),
                    identity: identity.clone(),
                    kind: removed_kind(inventory, identity).into(),
                    fingerprint: None,
                    observed_at: now.into(),
                    effective_at: None,
                    previous_observed_at: Some(at.clone()),
                    source: "filesystem".into(),
                    state: "removed".into(),
                    provider: None,
                    session_id: None,
                    detail:
                        "Absent from a complete inventory; removed sometime since previous scan"
                            .into(),
                },
            )?;
        }
    }
    // Preserve the last complete inventory through a failed scan.
    if complete || previous.is_none() {
        conn.execute("INSERT INTO setup_scan VALUES(?1,?2,?3,?4,?5) ON CONFLICT(root) DO UPDATE SET observed_at=excluded.observed_at,complete=excluded.complete,identities_json=excluded.identities_json",params![root_id,repo,now,complete,serde_json::to_string(&identities)?])?;
    }
    Ok(())
}
/// Classifies a repo-relative path as a tracked kind of setup config, or
/// `None` if it isn't one VISION.md calls out (skills, instructions, hooks,
/// MCP configuration).
fn git_config_kind(rel_path: &str) -> Option<&'static str> {
    if let Some(rest) = rel_path.strip_prefix(".claude/") {
        return Some(if rest.starts_with("skills/") {
            "skill"
        } else if rest.starts_with("commands/")
            || rest.starts_with("agents/")
            || rest == "CLAUDE.md"
        {
            "instructions"
        } else {
            // settings.json / settings.local.json and anything else directly
            // under .claude/ — hook configuration lives in settings.json.
            "hook"
        });
    }
    if let Some(rest) = rel_path.strip_prefix(".codex/") {
        return Some(if rest.starts_with("skills/") {
            "skill"
        } else if rest == "AGENTS.md" || rest.starts_with("prompts/") {
            "instructions"
        } else {
            "config"
        });
    }
    if rel_path.starts_with(".cursor/rules/") {
        return Some("instructions");
    }
    let file = rel_path.rsplit('/').next().unwrap_or(rel_path);
    match rel_path {
        ".cursorrules" | ".github/copilot-instructions.md" => Some("instructions"),
        ".mcp.json" | ".cursor/mcp.json" => Some("mcp_config"),
        "opencode.json" => Some("config"),
        _ => {
            for prefix in [
                ".agents/skills/",
                ".cursor/skills/",
                ".opencode/skills/",
                "skills/",
            ] {
                if rel_path.starts_with(prefix) {
                    return Some("skill");
                }
            }
            // Root and nested instruction files (agents read the nearest one).
            matches!(
                file,
                "CLAUDE.md" | "AGENTS.md" | "AGENTS.override.md" | "CLAUDE.local.md"
            )
            .then_some("instructions")
        }
    }
}

/// The kind a removed file had, from the inventory that listed it.
fn removed_kind(inventory: Inventory, identity: &str) -> &'static str {
    match inventory {
        Inventory::Skills => "skill",
        Inventory::Markdown(kind) => kind,
        Inventory::Files(list) => list
            .iter()
            .find(|(name, _)| identity.ends_with(&format!("/{name}")))
            .map(|(_, kind)| *kind)
            .unwrap_or("instructions"),
    }
}

/// Claude Code settings keys that change agent behavior. Allow-lists and `env` are left out:
/// they change on every "always allow" click and may hold secrets.
const CLAUDE_SETTINGS_KEYS: [&str; 9] = [
    "hooks",
    "model",
    "enabledPlugins",
    "mcpServers",
    "enabledMcpjsonServers",
    "disabledMcpjsonServers",
    "enableAllProjectMcpServers",
    "outputStyle",
    "statusLine",
];

/// Hash of the part of a setup file that changes agent behavior. Claude settings keep only
/// `CLAUDE_SETTINGS_KEYS` and the permission mode; Codex `config.toml` drops the sections
/// Codex rewrites on its own (trusted projects, notices, history, UI). Other files: all bytes.
fn content_fingerprint(identity: &str, bytes: &[u8]) -> String {
    let name = identity.rsplit('/').next().unwrap_or(identity);
    let text = String::from_utf8_lossy(bytes);
    if matches!(name, "settings.json" | "settings.local.json")
        && identity.contains("/.claude/")
        && let Ok(value) = serde_json::from_str::<serde_json::Value>(&text)
    {
        let mut kept = serde_json::Map::new();
        for key in CLAUDE_SETTINGS_KEYS {
            if let Some(v) = value.get(key) {
                kept.insert(key.into(), v.clone());
            }
        }
        if let Some(mode) = value.pointer("/permissions/defaultMode") {
            kept.insert("permissions.defaultMode".into(), mode.clone());
        }
        return hash(&serde_json::Value::Object(kept).to_string());
    }
    if name == "config.toml" {
        let mut table = String::new();
        let mut kept = String::new();
        for line in text.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if line.starts_with('[') {
                table = line
                    .trim_matches(|c| c == '[' || c == ']')
                    .trim()
                    .to_string();
            }
            let churn = ["projects", "notice", "history", "tui", "analytics", "otel"]
                .iter()
                .any(|t| table == *t || table.starts_with(&format!("{t}.")));
            if !churn {
                kept.push_str(line);
                kept.push('\n');
            }
        }
        return hash(&kept);
    }
    format!("{:x}", md5::compute(bytes))
}

/// `change_type` as stored on `fact_commit_file_change` to the `Observation`
/// state it represents.
fn git_change_state(change_type: &str) -> &'static str {
    match change_type {
        "add" => "first_observed",
        "delete" => "removed",
        _ => "changed", // modify, rename, copy
    }
}

/// Setup changes to repo-tracked config files, dated by the real commit
/// time rather than whenever VCA happened to notice them — the one source
/// here with a genuine, complete timeline instead of a best-effort scan.
fn capture_from_git(conn: &Connection, repo: Option<&str>, now: &str) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT c.repo_root, c.commit_sha, c.commit_time, c.subject, f.rel_path, f.change_type
         FROM fact_commit_file_change f
         JOIN fact_commit c ON c.repo_root = f.repo_root AND c.commit_sha = f.commit_sha
         WHERE ?1 IS NULL OR f.repo_root = ?1
         ORDER BY c.commit_time, c.commit_sha",
    )?;
    let rows = stmt
        .query_map(params![repo], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (repo_root, commit_sha, commit_time, subject, rel_path, change_type) in rows {
        let Some(kind) = git_config_kind(&rel_path) else {
            continue;
        };
        let short_sha = commit_sha.chars().take(12).collect::<String>();
        store(
            conn,
            &Observation {
                id: hash(&format!("git|{repo_root}|{commit_sha}|{rel_path}")),
                repo_root: Some(repo_root),
                identity: rel_path,
                kind: kind.into(),
                fingerprint: Some(commit_sha),
                observed_at: now.into(),
                effective_at: Some(commit_time),
                previous_observed_at: None,
                source: "git".into(),
                state: git_change_state(&change_type).into(),
                provider: None,
                session_id: None,
                detail: format!("{subject} ({short_sha})"),
            },
        )?;
    }
    Ok(())
}

fn capture_sessions(conn: &Connection, repo: Option<&str>, now: &str) -> Result<()> {
    let mut stmt=conn.prepare("SELECT s.provider,s.session_id,r.repo_root,s.started_at,s.client_version FROM metadata_sessions s LEFT JOIN metadata_repositories r ON r.id=s.repository_id WHERE ?1 IS NULL OR r.repo_root=?1")?;
    let sessions = stmt
        .query_map([repo], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, Option<String>>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (provider, session, repo, started, version) in sessions {
        let mut evidence: Vec<(String, String, Option<String>, String)> = Vec::new();
        if let Some(version) = version {
            evidence.push((
                "agent_version".into(),
                format!("{provider}:{version}"),
                started.clone(),
                "observed".into(),
            ));
        }
        let mut q=conn.prepare("SELECT DISTINCT model_name,usage_ts FROM derived_usage_event WHERE provider=?1 AND session_id=?2 AND model_name IS NOT NULL")?;
        for row in q.query_map(params![provider, session], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })? {
            let (model, at) = row?;
            evidence.push(("model".into(), model, at, "used".into()));
        }
        let mut q=conn.prepare("SELECT tool_name,target,ts FROM fact_session_tool_call WHERE provider=?1 AND session_id=?2")?;
        for row in q.query_map(params![provider, session], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        })? {
            let (tool, target, at) = row?;
            evidence.push(("tool".into(), tool.clone(), at.clone(), "used".into()));
            let lower = tool.to_lowercase();
            if lower == "skill"
                || lower.ends_with(".skill")
                || lower.ends_with("_skill")
                || lower.ends_with(":skill")
            {
                if let Some(target) = target {
                    evidence.push((
                        "skill".into(),
                        format!("{provider}:{target}"),
                        at,
                        "call".into(),
                    ));
                }
            } else if let Some(target) =
                target.filter(|t| t.ends_with("/SKILL.md") && !t.contains('\n') && !t.contains(' '))
            {
                evidence.push(("skill".into(), target, at, "loaded".into()));
            }
        }
        let mut q=conn.prepare("SELECT kind,source,ts FROM fact_session_context_injection WHERE provider=?1 AND session_id=?2 AND kind IN ('skill_listing','skill_body','skill_injection','instructions','tool_definitions','mcp_instructions')")?;
        for row in q.query_map(params![provider, session], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        })? {
            let (kind, source, at) = row?;
            if let Some(source) = source {
                evidence.push((kind, format!("{provider}:{source}"), at, "visible".into()));
            }
        }
        let mut seen = BTreeSet::new();
        for (kind, identity, at, state) in evidence {
            if !seen.insert((kind.clone(), identity.clone(), state.clone())) {
                continue;
            }

            store(conn,&Observation{id:hash(&format!("{provider}|{session}|{kind}|{identity}|{at:?}|{state}")),repo_root:repo.clone(),identity,kind,fingerprint:None,observed_at:now.into(),effective_at:at,previous_observed_at:None,source:"session".into(),state,provider:Some(provider.clone()),session_id:Some(session.clone()),detail:"Recorded session evidence; inventory completeness and historical file version unknown".into()})?;
        }
    }
    Ok(())
}

/// Whether `provider` reads the setup file at `path` (absolute or repo-relative). Files no
/// agent claims, such as `.mcp.json` siblings or custom skill roots, count for every agent.
fn applies_to(provider: &str, path: &str) -> bool {
    let p = format!("/{}", path.replace('\\', "/"));
    let file = p.rsplit('/').next().unwrap_or_default();
    let claude = p.contains("/.claude/") || file.starts_with("CLAUDE") || file == ".mcp.json";
    let codex = p.contains("/.codex/") || p.contains("/.agents/") || file == "config.toml";
    let cursor = p.contains("/.cursor/") || file == ".cursorrules";
    let opencode = p.contains("opencode");
    let agents_md = file.starts_with("AGENTS");
    let copilot = file == "copilot-instructions.md";
    match provider {
        _ if !(claude || codex || cursor || opencode || agents_md || copilot) => true,
        "claude" => claude,
        "codex" => codex || agents_md,
        "cursor" => cursor || agents_md,
        "opencode" => opencode || agents_md,
        _ => false,
    }
}

/// Give every session one fingerprint of the setup in effect when it started: for each
/// skill, instruction and config file, its latest observation at or before the start.
/// Repo files with git history use the git observation; the filesystem copy of the same
/// file is skipped so one edit is one change.
pub fn refresh_session_setup(conn: &Connection, now: &str) -> Result<()> {
    struct Item {
        at: i64,
        key: String,
        value: Option<String>,
    }
    let mut by_repo: std::collections::HashMap<Option<String>, Vec<Item>> = Default::default();
    let mut git_paths: BTreeSet<(String, String)> = BTreeSet::new();
    let rows = {
        let mut q = conn.prepare(
            "SELECT repo_root,identity,kind,fingerprint,COALESCE(effective_at,observed_at),source,state
             FROM setup_observation WHERE source IN ('filesystem','git')",
        )?;
        q.query_map([], |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (repo, identity, _, _, _, source, _) in &rows {
        if source == "git"
            && let Some(repo) = repo
        {
            git_paths.insert((repo.clone(), identity.clone()));
        }
    }
    for (repo, identity, kind, fingerprint, at, source, state) in rows {
        let Some(at) = super::structure::parse_ts(&at) else {
            continue;
        };
        if source == "filesystem"
            && let Some(repo) = &repo
            && let Some(rel) = identity.strip_prefix(&format!("{repo}/"))
            && git_paths.contains(&(repo.clone(), rel.to_string()))
        {
            continue;
        }
        let key = format!("{kind}\0{identity}");
        let value = (state != "removed").then(|| fingerprint.unwrap_or_default());
        by_repo
            .entry(repo)
            .or_default()
            .push(Item { at, key, value });
    }
    for items in by_repo.values_mut() {
        items.sort_by_key(|i| i.at);
    }
    let sessions = {
        let mut q = conn.prepare(
            "SELECT s.provider,s.session_id,r.repo_root,s.started_at,s.client_version,
              (SELECT model_name FROM derived_usage_event u WHERE u.provider=s.provider
               AND u.session_id=s.session_id AND model_name IS NOT NULL
               GROUP BY model_name ORDER BY COUNT(*) DESC, model_name LIMIT 1)
             FROM metadata_sessions s LEFT JOIN metadata_repositories r ON r.id=s.repository_id
             WHERE s.started_at IS NOT NULL ORDER BY s.provider,r.repo_root,s.started_at",
        )?;
        q.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, Option<String>>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let tx = conn.unchecked_transaction()?;
    tx.execute("DELETE FROM session_setup", [])?;
    let mut previous: Option<(String, Option<String>, String)> = None;
    for (provider, session, repo, started, version, model) in sessions {
        let Some(start) = super::structure::parse_ts(&started) else {
            continue;
        };
        let mut state = std::collections::BTreeMap::new();
        let scopes = [None, repo.clone()];
        for scope in scopes.iter().take(if repo.is_some() { 2 } else { 1 }) {
            for item in by_repo.get(scope).into_iter().flatten() {
                if item.at > start {
                    break;
                }
                let path = item.key.split('\0').nth(1).unwrap_or_default();
                let rel = scope
                    .as_deref()
                    .and_then(|r| path.strip_prefix(&format!("{r}/")))
                    .unwrap_or(path);
                if applies_to(&provider, rel) {
                    state.insert(item.key.clone(), item.value.clone());
                }
            }
        }
        let listing: String = state
            .iter()
            .filter_map(|(k, v)| v.as_ref().map(|v| format!("{k}\0{v}\n")))
            .collect();
        let items = state.values().filter(|v| v.is_some()).count() as i64;
        let setup_fp = hash(&listing);
        let fp = hash(&format!(
            "{setup_fp}|{}|{}",
            model.as_deref().unwrap_or_default(),
            version.as_deref().unwrap_or_default()
        ));
        let changed = previous
            .as_ref()
            .is_some_and(|(p, r, f)| *p == provider && *r == repo && *f != setup_fp);
        tx.execute(
            "INSERT OR REPLACE INTO session_setup VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            params![
                provider, session, repo, started, setup_fp, fp, items, model, version, changed, now
            ],
        )?;
        previous = Some((provider, repo, setup_fp));
    }
    tx.commit()?;
    Ok(())
}

pub fn session_setups(conn: &Connection, repo: Option<&str>) -> Result<Vec<SessionSetup>> {
    let mut q = conn.prepare(
        "SELECT provider,session_id,repo_root,started_at,setup_fingerprint,fingerprint,items,
                model,agent_version,changed FROM session_setup
         WHERE ?1 IS NULL OR repo_root=?1 ORDER BY started_at,provider,session_id",
    )?;
    Ok(q.query_map([repo], |r| {
        Ok(SessionSetup {
            provider: r.get(0)?,
            session_id: r.get(1)?,
            repo_root: r.get(2)?,
            started_at: r.get(3)?,
            setup_fingerprint: r.get(4)?,
            fingerprint: r.get(5)?,
            items: r.get(6)?,
            model: r.get(7)?,
            agent_version: r.get(8)?,
            changed: r.get(9)?,
        })
    })?
    .collect::<rusqlite::Result<_>>()?)
}

/// A setup observation as a comparison marker for `trends --around <observation id>`.
pub fn observation_marker(conn: &Connection, repo: Option<&str>, id: &str) -> Result<Milestone> {
    let o = observations(conn, repo)?
        .into_iter()
        .find(|o| o.id == id)
        .ok_or_else(|| {
            anyhow::anyhow!("Milestone or observation {id} not found in selected scope")
        })?;
    Ok(Milestone {
        id: 0,
        title: format!("{} {} ({})", o.state, o.identity, o.detail),
        at: o.effective_at.clone().unwrap_or(o.observed_at.clone()),
        repo_root: o.repo_root.clone(),
        kind: format!("observation:{}", o.source),
        note: String::new(),
        observation_id: Some(o.id),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db() -> Result<Connection> {
        let c = Connection::open_in_memory()?;
        crate::db::init_app_schema(&c)?;
        c.execute(
            "INSERT INTO metadata_repositories(id,repo_root,repo_name) VALUES(1,'/project','project')",
            [],
        )?;
        Ok(c)
    }

    #[test]
    fn git_config_kind_covers_cursor_codex_nested_and_other_agents() {
        for (path, kind) in [
            (".cursor/rules/style.mdc", Some("instructions")),
            (".cursor/mcp.json", Some("mcp_config")),
            (".codex/config.toml", Some("config")),
            (".codex/AGENTS.md", Some("instructions")),
            (".codex/skills/review/SKILL.md", Some("skill")),
            ("opencode.json", Some("config")),
            (".github/copilot-instructions.md", Some("instructions")),
            ("crates/vca/AGENTS.md", Some("instructions")),
            ("web/CLAUDE.md", Some("instructions")),
            (".claude/CLAUDE.md", Some("instructions")),
            (".claude/settings.json", Some("hook")),
            ("CLAUDE.md", Some("instructions")),
            ("src/lib.rs", None),
            ("docs/AGENTS_GUIDE.md", None),
        ] {
            assert_eq!(git_config_kind(path), kind, "{path}");
        }
    }

    #[test]
    fn filesystem_scan_reads_settings_and_ignores_churn() -> Result<()> {
        let c = db()?;
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let write = |rel: &str, text: &str| {
            let p = root.join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, text).unwrap();
        };
        let count = |c: &Connection| -> i64 {
            c.query_row("SELECT COUNT(*) FROM setup_observation", [], |r| r.get(0))
                .unwrap()
        };
        write(
            ".claude/settings.json",
            r#"{"permissions":{"allow":["Bash(ls)"]}}"#,
        );
        write(
            ".codex/config.toml",
            "model = \"gpt-5.4\"\n[projects.\"/a\"]\ntrust_level = \"trusted\"\n",
        );
        write(".cursor/rules/style.mdc", "be brief");
        let repo = root.to_string_lossy().into_owned();
        let scan_all = |c: &Connection, now: &str| -> Result<()> {
            scan(c, root, Some(&repo), Inventory::Files(REPO_FILES), now)?;
            scan(
                c,
                &root.join(".cursor/rules"),
                Some(&repo),
                Inventory::Markdown("instructions"),
                now,
            )
        };
        scan_all(&c, "2030-01-01T00:00:00Z")?;
        assert_eq!(count(&c), 3);
        let kind: String = c.query_row(
            "SELECT kind FROM setup_observation WHERE identity LIKE '%config.toml'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(kind, "config");
        // A new allow-list entry and a newly trusted project are not setup changes.
        write(
            ".claude/settings.json",
            r#"{"permissions":{"allow":["Bash(ls)","Bash(pwd)"]}}"#,
        );
        write(
            ".codex/config.toml",
            "model = \"gpt-5.4\"\n[projects.\"/a\"]\ntrust_level = \"trusted\"\n[projects.\"/b\"]\ntrust_level = \"trusted\"\n",
        );
        scan_all(&c, "2030-01-02T00:00:00Z")?;
        assert_eq!(count(&c), 3);
        // Hooks and the model are.
        write(".claude/settings.json", r#"{"hooks":{"Stop":[]}}"#);
        write(".codex/config.toml", "model = \"gpt-5.5\"\n");
        scan_all(&c, "2030-01-03T00:00:00Z")?;
        assert_eq!(count(&c), 5);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn observe(
        c: &Connection,
        id: &str,
        repo: Option<&str>,
        identity: &str,
        kind: &str,
        fp: &str,
        at: &str,
        source: &str,
    ) -> Result<()> {
        store(
            c,
            &Observation {
                id: id.into(),
                repo_root: repo.map(str::to_owned),
                identity: identity.into(),
                kind: kind.into(),
                fingerprint: Some(fp.into()),
                observed_at: "2030-01-01T00:00:00Z".into(),
                effective_at: Some(at.into()),
                previous_observed_at: None,
                source: source.into(),
                state: "changed".into(),
                provider: None,
                session_id: None,
                detail: String::new(),
            },
        )
    }

    #[test]
    fn session_fingerprint_changes_with_skills_and_instructions_only() -> Result<()> {
        let c = db()?;
        // Sessions on days 1..=5; one setup event between each pair except 3→4.
        for day in 1..=5 {
            c.execute(
                "INSERT INTO metadata_sessions(provider,session_id,repository_id,started_at,client_version)
                 VALUES('claude',?1,1,?2,'2.0.1')",
                params![format!("s{day}"), format!("2026-11-0{day}T12:00:00Z")],
            )?;
        }
        observe(
            &c,
            "o1",
            Some("/project"),
            "CLAUDE.md",
            "instructions",
            "c1",
            "2026-11-01T00:00:00Z",
            "git",
        )?;
        // Filesystem copy of a git-tracked file is ignored: no double change.
        observe(
            &c,
            "o1f",
            Some("/project"),
            "/project/CLAUDE.md",
            "instructions",
            "f1",
            "2026-11-01T06:00:00Z",
            "filesystem",
        )?;
        // Skill added (user level).
        observe(
            &c,
            "o2",
            None,
            "/home/.claude/skills/review/SKILL.md",
            "skill",
            "a",
            "2026-11-01T18:00:00Z",
            "filesystem",
        )?;
        // Skill edited.
        observe(
            &c,
            "o3",
            None,
            "/home/.claude/skills/review/SKILL.md",
            "skill",
            "b",
            "2026-11-02T18:00:00Z",
            "filesystem",
        )?;
        // A Codex-only change does not touch Claude sessions (no change 3→4).
        observe(
            &c,
            "o4",
            None,
            "/home/.codex/config.toml",
            "config",
            "x",
            "2026-11-03T18:00:00Z",
            "filesystem",
        )?;
        // Instructions edited.
        observe(
            &c,
            "o5",
            Some("/project"),
            "CLAUDE.md",
            "instructions",
            "c2",
            "2026-11-04T18:00:00Z",
            "git",
        )?;
        refresh_session_setup(&c, "2030-01-01T00:00:00Z")?;
        let rows = session_setups(&c, Some("/project"))?;
        assert_eq!(rows.len(), 5);
        let changed: Vec<bool> = rows.iter().map(|r| r.changed).collect();
        assert_eq!(changed, vec![false, true, true, false, true]);
        assert_eq!(rows[0].items, 1);
        assert_eq!(rows[1].items, 2);
        assert_eq!(rows[2].setup_fingerprint, rows[3].setup_fingerprint);
        assert_eq!(rows[4].agent_version.as_deref(), Some("2.0.1"));
        // Rebuilding with no new observations gives the same fingerprints.
        refresh_session_setup(&c, "2030-01-02T00:00:00Z")?;
        assert_eq!(
            session_setups(&c, Some("/project"))?
                .iter()
                .map(|r| r.fingerprint.clone())
                .collect::<Vec<_>>(),
            rows.iter()
                .map(|r| r.fingerprint.clone())
                .collect::<Vec<_>>()
        );
        Ok(())
    }

    #[test]
    fn around_marker_comes_from_a_git_observation() -> Result<()> {
        let c = db()?;
        observe(
            &c,
            "g1",
            Some("/project"),
            ".cursor/rules/style.mdc",
            "instructions",
            "sha1",
            "2026-11-04T18:00:00Z",
            "git",
        )?;
        let m = observation_marker(&c, Some("/project"), "g1")?;
        assert_eq!(m.kind, "observation:git");
        assert_eq!(m.at, "2026-11-04T18:00:00Z");
        assert!(observation_marker(&c, Some("/project"), "nope").is_err());
        Ok(())
    }
}
