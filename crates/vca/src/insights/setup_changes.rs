//! Setup-change events: when an agent's setup (skills, instructions, config) changed.
//!
//! The problem: to tell whether a skill or config change helped, a before/after comparison
//! needs a dated change and needs to know which setup each session ran with. Three sources
//! feed `setup_change_event`:
//!
//! - `git`: commits on the mainline that touched setup files (CLAUDE.md, AGENTS.md,
//!   `.claude/**`, `.codex/**`, `.cursor/rules/**`, MCP config). Dated by commit time.
//! - `local`: the fingerprint of a person's local setup changed between two captures. It
//!   covers user-level files (`~/.claude`, `$CODEX_HOME`) and untracked repo files.
//! - `agent_version`: the first session that ran a new agent version.
//!
//! Only names, hashes and line counts are stored. File contents never enter the database.
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    process::Command,
    time::SystemTime,
};

pub const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS setup_change_event (
 id TEXT PRIMARY KEY, source TEXT NOT NULL, repo_root TEXT, provider TEXT, person TEXT,
 at TEXT NOT NULL, earliest_at TEXT, commit_sha TEXT, files_json TEXT NOT NULL,
 added_lines INTEGER, removed_lines INTEGER, summary TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_setup_change_at ON setup_change_event(at);
CREATE TABLE IF NOT EXISTS setup_git_scan (
 repo_root TEXT PRIMARY KEY, tip TEXT NOT NULL, scanned_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS setup_snapshot (
 scope_key TEXT NOT NULL, provider TEXT NOT NULL, fingerprint TEXT NOT NULL,
 valid_from TEXT, first_seen_at TEXT NOT NULL, last_seen_at TEXT NOT NULL,
 person TEXT NOT NULL, components_json TEXT NOT NULL,
 PRIMARY KEY(scope_key, provider, first_seen_at));
CREATE TABLE IF NOT EXISTS session_setup (
 provider TEXT NOT NULL, session_id TEXT NOT NULL, repo_root TEXT, started_at TEXT,
 user_fingerprint TEXT, repo_fingerprint TEXT, fingerprint TEXT, basis TEXT NOT NULL,
 model TEXT, agent_version TEXT, updated_at TEXT NOT NULL,
 PRIMARY KEY(provider, session_id));
";

/// Agents whose setup files VCA knows how to fingerprint.
pub const PROVIDERS: [&str; 3] = ["claude", "codex", "cursor"];

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SetupChange {
    pub id: String,
    /// `git`, `local` or `agent_version`.
    pub source: String,
    /// `None` when the change applies to every repository (user-level setup, agent version).
    pub repo_root: Option<String>,
    pub provider: Option<String>,
    pub person: Option<String>,
    /// When the change took effect: commit time, or the latest file time inside the window.
    pub at: String,
    /// For changes seen between two captures: the change happened after this time.
    pub earliest_at: Option<String>,
    pub commit_sha: Option<String>,
    pub files: Vec<String>,
    pub added_lines: Option<i64>,
    pub removed_lines: Option<i64>,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionSetup {
    pub provider: String,
    pub session_id: String,
    pub repo_root: Option<String>,
    pub started_at: Option<String>,
    pub user_fingerprint: Option<String>,
    pub repo_fingerprint: Option<String>,
    /// Hash of the user part, the repo part, the model and the agent version. Set only when
    /// both parts were observed unchanged around the session start.
    pub fingerprint: Option<String>,
    /// `observed`, or `unknown` when no capture brackets the session start.
    pub basis: String,
    pub model: Option<String>,
    pub agent_version: Option<String>,
}

/// One named, hashed piece of a setup. Never holds file contents.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Component {
    /// `user` or `repo`.
    pub scope: String,
    /// `skill`, `instructions`, `command`, `agent`, `settings`, `mcp`.
    pub kind: String,
    /// Skill name or file name relative to its scope root, never an absolute path.
    pub name: String,
    pub hash: String,
    #[serde(skip)]
    pub modified_ms: Option<i64>,
}

/// Where each agent keeps its user-level setup. Tests pass temporary directories.
#[derive(Debug, Clone)]
pub struct Homes {
    pub home: Option<PathBuf>,
    pub codex_home: Option<PathBuf>,
}
impl Homes {
    pub fn detect() -> Self {
        Self {
            home: crate::path_utils::agent_home(),
            codex_home: crate::path_utils::codex_home().ok(),
        }
    }
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn short(s: &str) -> String {
    s.chars().take(12).collect()
}
fn iso(ms: i64) -> String {
    super::structure::ms_to_iso(ms)
}
fn parse_ms(s: &str) -> Option<i64> {
    super::structure::parse_ts(s)
}
fn modified_ms(path: &Path) -> Option<i64> {
    let t = std::fs::metadata(path).ok()?.modified().ok()?;
    let d = t.duration_since(SystemTime::UNIX_EPOCH).ok()?;
    Some(d.as_millis() as i64)
}

const MAX_FILE_BYTES: u64 = 2_000_000;
const MAX_DIR_FILES: usize = 500;

/// Hash a file's bytes; large files are hashed by size so a scan stays cheap.
fn file_hash(path: &Path) -> Option<String> {
    let meta = std::fs::metadata(path).ok()?;
    if !meta.is_file() {
        return None;
    }
    if meta.len() > MAX_FILE_BYTES {
        return Some(sha(format!("size:{}", meta.len()).as_bytes()));
    }
    std::fs::read(path).ok().map(|b| sha(&b))
}

/// Hash every file below `dir` by relative path and content, newest file time included.
fn dir_hash(dir: &Path) -> Option<(String, Option<i64>)> {
    let mut files = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    let mut newest = modified_ms(dir);
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(ft) = entry.file_type() else { continue };
            if ft.is_dir() {
                newest = newest.max(modified_ms(&path));
                stack.push(path);
            } else if ft.is_file() || ft.is_symlink() {
                files.push(path);
            }
            if files.len() > MAX_DIR_FILES {
                break;
            }
        }
    }
    files.sort();
    let mut listing = String::new();
    for f in files.iter().take(MAX_DIR_FILES) {
        let rel = f.strip_prefix(dir).unwrap_or(f).to_string_lossy();
        let h = file_hash(f).unwrap_or_default();
        listing.push_str(&format!("{rel}\0{h}\n"));
        newest = newest.max(modified_ms(f));
    }
    (!files.is_empty()).then(|| (sha(listing.as_bytes()), newest))
}

fn push_file(out: &mut Vec<Component>, scope: &str, kind: &str, name: &str, path: &Path) {
    if let Some(hash) = file_hash(path) {
        out.push(Component {
            scope: scope.into(),
            kind: kind.into(),
            name: name.into(),
            hash,
            modified_ms: modified_ms(path),
        });
    }
}

/// Each directory below `root` that holds a `SKILL.md` is one skill, named by its directory.
fn push_skills(out: &mut Vec<Component>, scope: &str, root: &Path, prefix: &str) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    let mut dirs: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    dirs.sort();
    for dir in dirs {
        if !dir.join("SKILL.md").is_file() {
            continue;
        }
        let name = dir.file_name().unwrap_or_default().to_string_lossy();
        if let Some((hash, modified)) = dir_hash(&dir) {
            out.push(Component {
                scope: scope.into(),
                kind: "skill".into(),
                name: format!("{prefix}{name}"),
                hash,
                modified_ms: modified.max(modified_ms(root)),
            });
        }
    }
}

/// Each `*.md` / `*.mdc` file below `root` (commands, sub-agents, cursor rules).
fn push_markdown(out: &mut Vec<Component>, scope: &str, kind: &str, root: &Path, prefix: &str) {
    let mut stack = vec![root.to_path_buf()];
    let mut found = Vec::new();
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if p
                .extension()
                .is_some_and(|x| x == "md" || x == "mdc" || x == "toml")
            {
                found.push(p);
            }
        }
        if found.len() > MAX_DIR_FILES {
            break;
        }
    }
    found.sort();
    for p in found.into_iter().take(MAX_DIR_FILES) {
        let rel = p.strip_prefix(root).unwrap_or(&p).to_string_lossy();
        push_file(out, scope, kind, &format!("{prefix}{rel}"), &p);
    }
}

/// Claude Code settings keys that change agent behavior. Allow-lists and env are left out:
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

fn claude_settings_hash(path: &Path) -> Option<(String, Option<i64>)> {
    let text = std::fs::read_to_string(path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&text).ok()?;
    let mut kept = serde_json::Map::new();
    for key in CLAUDE_SETTINGS_KEYS {
        if let Some(v) = value.get(key) {
            kept.insert(key.into(), v.clone());
        }
    }
    if let Some(mode) = value.pointer("/permissions/defaultMode") {
        kept.insert("permissions.defaultMode".into(), mode.clone());
    }
    Some((
        sha(serde_json::Value::Object(kept).to_string().as_bytes()),
        modified_ms(path),
    ))
}

/// Codex `config.toml` without the sections Codex rewrites on its own (trusted projects,
/// notices, history, UI). Line-based: enough to tell whether the relevant part changed.
fn codex_config_hash(path: &Path) -> Option<(String, Option<i64>)> {
    let text = std::fs::read_to_string(path).ok()?;
    let mut table = String::new();
    let mut kept = String::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with('[') {
            table = line
                .trim_matches(|c| c == '[' || c == ']')
                .trim()
                .to_string();
        }
        let skip = ["projects", "notice", "history", "tui", "analytics", "otel"]
            .iter()
            .any(|t| table == *t || table.starts_with(&format!("{t}.")));
        if !skip {
            kept.push_str(line);
            kept.push('\n');
        }
    }
    Some((sha(kept.as_bytes()), modified_ms(path)))
}

fn push_hashed(
    out: &mut Vec<Component>,
    scope: &str,
    kind: &str,
    name: &str,
    v: Option<(String, Option<i64>)>,
) {
    if let Some((hash, modified_ms)) = v {
        out.push(Component {
            scope: scope.into(),
            kind: kind.into(),
            name: name.into(),
            hash,
            modified_ms,
        });
    }
}

/// `~/.claude.json` holds user-level and per-project MCP servers among a lot of unrelated
/// state, so only those subtrees are hashed. Read once per capture.
#[derive(Default)]
pub struct ClaudeState {
    value: Option<serde_json::Value>,
    modified_ms: Option<i64>,
}
impl ClaudeState {
    pub fn load(homes: &Homes) -> Self {
        let Some(path) = homes.home.as_ref().map(|h| h.join(".claude.json")) else {
            return Self::default();
        };
        Self {
            value: std::fs::read_to_string(&path)
                .ok()
                .and_then(|t| serde_json::from_str(&t).ok()),
            modified_ms: modified_ms(&path),
        }
    }
    fn hash_of(&self, v: Option<&serde_json::Value>) -> Option<(String, Option<i64>)> {
        v.filter(|v| !v.is_null())
            .map(|v| (sha(v.to_string().as_bytes()), self.modified_ms))
    }
    fn user_mcp(&self) -> Option<(String, Option<i64>)> {
        self.hash_of(self.value.as_ref().and_then(|v| v.get("mcpServers")))
    }
    fn project_mcp(&self, repo: &Path) -> Option<(String, Option<i64>)> {
        let key = repo.to_string_lossy();
        self.hash_of(
            self.value
                .as_ref()
                .and_then(|v| v.get("projects"))
                .and_then(|p| p.get(key.as_ref()))
                .and_then(|p| p.get("mcpServers"))
                .filter(|m| m.as_object().is_some_and(|o| !o.is_empty())),
        )
    }
}

/// The user-level setup an agent loads for every repository.
pub fn user_components(provider: &str, homes: &Homes, claude: &ClaudeState) -> Vec<Component> {
    let mut out = Vec::new();
    let home = homes.home.as_deref();
    match provider {
        "claude" => {
            if let Some(home) = home {
                let c = home.join(".claude");
                push_skills(&mut out, "user", &c.join("skills"), "");
                push_markdown(&mut out, "user", "command", &c.join("commands"), "");
                push_markdown(&mut out, "user", "agent", &c.join("agents"), "");
                push_file(
                    &mut out,
                    "user",
                    "instructions",
                    "CLAUDE.md",
                    &c.join("CLAUDE.md"),
                );
                push_hashed(
                    &mut out,
                    "user",
                    "settings",
                    "settings.json",
                    claude_settings_hash(&c.join("settings.json")),
                );
            }
            push_hashed(
                &mut out,
                "user",
                "mcp",
                ".claude.json mcpServers",
                claude.user_mcp(),
            );
        }
        "codex" => {
            if let Some(c) = homes.codex_home.as_deref() {
                push_skills(&mut out, "user", &c.join("skills"), "");
                push_skills(&mut out, "user", &c.join("skills/.system"), ".system/");
                push_markdown(&mut out, "user", "command", &c.join("prompts"), "");
                push_file(
                    &mut out,
                    "user",
                    "instructions",
                    "AGENTS.md",
                    &c.join("AGENTS.md"),
                );
                push_file(
                    &mut out,
                    "user",
                    "instructions",
                    "AGENTS.override.md",
                    &c.join("AGENTS.override.md"),
                );
                push_hashed(
                    &mut out,
                    "user",
                    "settings",
                    "config.toml",
                    codex_config_hash(&c.join("config.toml")),
                );
            }
            if let Some(home) = home {
                push_skills(&mut out, "user", &home.join(".agents/skills"), ".agents/");
            }
        }
        "cursor" => {
            if let Some(home) = home {
                push_skills(&mut out, "user", &home.join(".cursor/skills"), "");
                push_file(
                    &mut out,
                    "user",
                    "mcp",
                    ".cursor/mcp.json",
                    &home.join(".cursor/mcp.json"),
                );
            }
        }
        _ => {}
    }
    out.sort();
    out
}

/// The repository-level setup an agent loads in `repo` (tracked or not).
pub fn repo_components(provider: &str, repo: &Path, claude: &ClaudeState) -> Vec<Component> {
    let mut out = Vec::new();
    match provider {
        "claude" => {
            push_skills(&mut out, "repo", &repo.join(".claude/skills"), "");
            push_markdown(
                &mut out,
                "repo",
                "command",
                &repo.join(".claude/commands"),
                "",
            );
            push_markdown(&mut out, "repo", "agent", &repo.join(".claude/agents"), "");
            for name in ["CLAUDE.md", ".claude/CLAUDE.md", "CLAUDE.local.md"] {
                push_file(&mut out, "repo", "instructions", name, &repo.join(name));
            }
            for name in [".claude/settings.json", ".claude/settings.local.json"] {
                push_hashed(
                    &mut out,
                    "repo",
                    "settings",
                    name,
                    claude_settings_hash(&repo.join(name)),
                );
            }
            push_file(
                &mut out,
                "repo",
                "mcp",
                ".mcp.json",
                &repo.join(".mcp.json"),
            );
            push_hashed(
                &mut out,
                "repo",
                "mcp",
                ".claude.json project mcpServers",
                claude.project_mcp(repo),
            );
        }
        "codex" => {
            push_skills(&mut out, "repo", &repo.join(".agents/skills"), ".agents/");
            push_skills(&mut out, "repo", &repo.join(".codex/skills"), "");
            for name in ["AGENTS.md", "AGENTS.override.md"] {
                push_file(&mut out, "repo", "instructions", name, &repo.join(name));
            }
            push_hashed(
                &mut out,
                "repo",
                "settings",
                ".codex/config.toml",
                codex_config_hash(&repo.join(".codex/config.toml")),
            );
        }
        "cursor" => {
            push_skills(&mut out, "repo", &repo.join(".cursor/skills"), "");
            push_markdown(
                &mut out,
                "repo",
                "instructions",
                &repo.join(".cursor/rules"),
                ".cursor/rules/",
            );
            for name in [".cursorrules", "AGENTS.md"] {
                push_file(&mut out, "repo", "instructions", name, &repo.join(name));
            }
            push_file(
                &mut out,
                "repo",
                "mcp",
                ".cursor/mcp.json",
                &repo.join(".cursor/mcp.json"),
            );
        }
        _ => {}
    }
    out.sort();
    out
}

/// Newest time of the directories that hold a setup. Creating or deleting a file in them
/// changes it, so a setup with no files (or a removed one) is dated too.
pub fn dir_floor(provider: &str, homes: &Homes, repo: Option<&Path>) -> Option<i64> {
    let dirs: Vec<PathBuf> = match (repo, provider) {
        (Some(r), "claude") => vec![r.to_path_buf(), r.join(".claude"), r.join(".claude/skills")],
        (Some(r), "codex") => vec![r.to_path_buf(), r.join(".codex"), r.join(".agents/skills")],
        (Some(r), _) => vec![r.to_path_buf(), r.join(".cursor"), r.join(".cursor/rules")],
        (None, "claude") => homes
            .home
            .iter()
            .flat_map(|h| [h.join(".claude"), h.join(".claude/skills")])
            .collect(),
        (None, "codex") => homes
            .codex_home
            .iter()
            .flat_map(|c| [c.clone(), c.join("skills")])
            .chain(homes.home.iter().map(|h| h.join(".agents/skills")))
            .collect(),
        (None, _) => homes.home.iter().map(|h| h.join(".cursor")).collect(),
    };
    // A missing directory is dated by the nearest one that exists: creating it changes that.
    dirs.iter()
        .filter_map(|d| d.ancestors().find(|a| a.is_dir()).and_then(modified_ms))
        .max()
}

pub fn fingerprint(components: &[Component]) -> String {
    let mut s = String::new();
    for c in components {
        s.push_str(&format!(
            "{}\0{}\0{}\0{}\n",
            c.scope, c.kind, c.name, c.hash
        ));
    }
    sha(s.as_bytes())
}

/// What changed between two component sets, as `(files, summary)`. Names only.
pub fn describe_diff(old: &[Component], new: &[Component]) -> (Vec<String>, String) {
    let key = |c: &Component| (c.scope.clone(), c.kind.clone(), c.name.clone());
    let old: BTreeMap<_, _> = old.iter().map(|c| (key(c), c.hash.clone())).collect();
    let new: BTreeMap<_, _> = new.iter().map(|c| (key(c), c.hash.clone())).collect();
    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut files = Vec::new();
    for (k, h) in &new {
        let verb = match old.get(k) {
            None => "added",
            Some(o) if o != h => "edited",
            _ => continue,
        };
        files.push(format!("{}:{}", k.0, k.2));
        groups
            .entry(format!("{} {} {verb}", k.0, k.1))
            .or_default()
            .push(k.2.clone());
    }
    for k in old.keys().filter(|k| !new.contains_key(*k)) {
        files.push(format!("{}:{}", k.0, k.2));
        groups
            .entry(format!("{} {} removed", k.0, k.1))
            .or_default()
            .push(k.2.clone());
    }
    let summary = groups
        .into_iter()
        .map(|(g, names)| format!("{g}: {}", names.join(", ")))
        .collect::<Vec<_>>()
        .join(" · ");
    (files, summary)
}

/// Record one observation of a setup and an event when its fingerprint changed.
#[allow(clippy::too_many_arguments)]
fn observe_snapshot(
    conn: &Connection,
    scope_key: &str,
    repo_root: Option<&str>,
    provider: &str,
    person: &str,
    components: &[Component],
    dirs_modified: Option<i64>,
    now: &str,
) -> Result<()> {
    let fp = fingerprint(components);
    let last: Option<(String, String, String, String)> = conn
        .query_row(
            "SELECT fingerprint,first_seen_at,last_seen_at,components_json FROM setup_snapshot
             WHERE scope_key=?1 AND provider=?2 ORDER BY first_seen_at DESC LIMIT 1",
            params![scope_key, provider],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    if let Some((last_fp, first, _, _)) = &last
        && *last_fp == fp
    {
        conn.execute(
            "UPDATE setup_snapshot SET last_seen_at=?4 WHERE scope_key=?1 AND provider=?2 AND first_seen_at=?3",
            params![scope_key, provider, first, now],
        )?;
        return Ok(());
    }
    let now_ms = parse_ms(now).unwrap_or_default();
    let newest = components
        .iter()
        .filter_map(|c| c.modified_ms)
        .chain(dirs_modified)
        .max();
    // The setup is known unchanged since its newest file time, but never before the last
    // capture that saw a different setup.
    let floor = last.as_ref().and_then(|l| parse_ms(&l.2));
    let valid_from = match (newest, floor) {
        (Some(n), Some(f)) => Some(n.max(f).min(now_ms)),
        (Some(n), None) => Some(n.min(now_ms)),
        (None, f) => f,
    };
    conn.execute(
        "INSERT OR REPLACE INTO setup_snapshot VALUES(?1,?2,?3,?4,?5,?5,?6,?7)",
        params![
            scope_key,
            provider,
            fp,
            valid_from.map(iso),
            now,
            person,
            serde_json::to_string(components)?
        ],
    )?;
    if let Some((_, _, last_seen, old_json)) = last {
        let old: Vec<Component> = serde_json::from_str(&old_json).unwrap_or_default();
        let (files, summary) = describe_diff(&old, components);
        let at = valid_from.map(iso).unwrap_or_else(|| now.to_string());
        conn.execute(
            "INSERT OR REPLACE INTO setup_change_event VALUES(?1,'local',?2,?3,?4,?5,?6,NULL,?7,NULL,NULL,?8)",
            params![
                short(&sha(format!("local|{scope_key}|{provider}|{fp}|{now}").as_bytes())),
                repo_root,
                provider,
                person,
                at,
                last_seen,
                serde_json::to_string(&files)?,
                format!("{provider} setup changed: {summary}")
            ],
        )?;
    }
    Ok(())
}

/// Classify a repo-relative path as a setup file: `(kind, skill name)`.
pub fn setup_path_kind(rel: &str) -> Option<(&'static str, Option<String>)> {
    for prefix in [
        ".claude/skills/",
        ".agents/skills/",
        ".codex/skills/",
        ".cursor/skills/",
    ] {
        if let Some(rest) = rel.strip_prefix(prefix) {
            let name = rest.split('/').next().filter(|n| !n.is_empty())?;
            return Some(("skill", Some(name.to_string())));
        }
    }
    let file = rel.rsplit('/').next().unwrap_or(rel);
    if matches!(
        file,
        "CLAUDE.md" | "AGENTS.md" | "AGENTS.override.md" | "CLAUDE.local.md"
    ) || rel == ".cursorrules"
        || rel.starts_with(".cursor/rules/")
    {
        return Some(("instructions", None));
    }
    if rel == ".mcp.json" || rel == ".cursor/mcp.json" {
        return Some(("mcp", None));
    }
    if rel.starts_with(".claude/commands/") || rel.starts_with(".codex/prompts/") {
        return Some(("command", None));
    }
    if rel.starts_with(".claude/agents/") {
        return Some(("agent", None));
    }
    if rel.starts_with(".claude/hooks/") {
        return Some(("hook", None));
    }
    if rel.starts_with(".claude/settings") || rel == ".codex/config.toml" {
        return Some(("settings", None));
    }
    if rel.starts_with(".claude/") || rel.starts_with(".codex/") {
        return Some(("other", None));
    }
    None
}

const GIT_PATHSPECS: [&str; 12] = [
    ":(glob)**/CLAUDE.md",
    ":(glob)**/AGENTS.md",
    ":(glob)**/AGENTS.override.md",
    "CLAUDE.local.md",
    ".claude",
    ".codex",
    ".agents/skills",
    ".cursor/rules",
    ".cursor/skills",
    ".cursor/mcp.json",
    ".cursorrules",
    ".mcp.json",
];

#[derive(Debug, Clone, PartialEq)]
pub struct GitFileChange {
    /// `A`, `M`, `D`, `R`, `C`, `T`.
    pub status: char,
    pub path: String,
    pub old_path: Option<String>,
    pub added: i64,
    pub removed: i64,
}
#[derive(Debug, Clone, PartialEq)]
pub struct GitSetupCommit {
    pub sha: String,
    pub at: String,
    pub files: Vec<GitFileChange>,
}

/// Parse `git log -z --format=%x1e%H%x1f%cI --raw --numstat -M`.
pub fn parse_git_log(out: &str) -> Vec<GitSetupCommit> {
    let mut commits = Vec::new();
    for chunk in out.split('\x1e').filter(|c| !c.trim().is_empty()) {
        let mut tokens = chunk.split('\0').map(|t| t.trim_start_matches('\n'));
        let Some(header) = tokens.next() else {
            continue;
        };
        let Some((sha, at)) = header.split_once('\x1f') else {
            continue;
        };
        let mut files: Vec<GitFileChange> = Vec::new();
        let mut numstat = Vec::new();
        while let Some(t) = tokens.next() {
            if t.is_empty() {
                continue;
            }
            if let Some(meta) = t.strip_prefix(':') {
                let status = meta
                    .split_whitespace()
                    .last()
                    .and_then(|s| s.chars().next())
                    .unwrap_or('M');
                let first = tokens.next().unwrap_or_default().to_string();
                let (path, old_path) = if matches!(status, 'R' | 'C') {
                    (tokens.next().unwrap_or_default().to_string(), Some(first))
                } else {
                    (first, None)
                };
                files.push(GitFileChange {
                    status,
                    path,
                    old_path,
                    added: 0,
                    removed: 0,
                });
            } else {
                let mut parts = t.splitn(3, '\t');
                let added = parts.next().and_then(|v| v.parse().ok()).unwrap_or(0);
                let removed = parts.next().and_then(|v| v.parse().ok()).unwrap_or(0);
                let path = match parts.next() {
                    Some(p) if !p.is_empty() => p.to_string(),
                    _ => {
                        tokens.next();
                        tokens.next().unwrap_or_default().to_string()
                    }
                };
                numstat.push((path, added, removed));
            }
        }
        for (path, added, removed) in numstat {
            if let Some(f) = files.iter_mut().find(|f| f.path == path) {
                f.added = added;
                f.removed = removed;
            }
        }
        commits.push(GitSetupCommit {
            sha: sha.trim().to_string(),
            at: at.trim().to_string(),
            files,
        });
    }
    commits
}

/// One-line summary of a setup commit: line counts and which skills changed. Names only.
pub fn summarize_commit(files: &[GitFileChange]) -> String {
    let mut groups: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
    let mut skills: BTreeMap<String, &str> = BTreeMap::new();
    let (mut added, mut removed) = (0, 0);
    for f in files {
        added += f.added;
        removed += f.removed;
        let (kind, skill) = setup_path_kind(&f.path).unwrap_or(("other", None));
        let old_skill = f
            .old_path
            .as_deref()
            .and_then(setup_path_kind)
            .and_then(|(_, s)| s);
        if let Some(name) = skill {
            let is_skill_md = f.path.ends_with("/SKILL.md");
            let verb = match (f.status, old_skill) {
                ('R', Some(old)) if old != name => {
                    skills.remove(&old);
                    groups
                        .entry("skill renamed")
                        .or_default()
                        .insert(format!("{old} → {name}"));
                    continue;
                }
                ('A', _) if is_skill_md => "added",
                ('D', _) if is_skill_md => "removed",
                _ => "edited",
            };
            let entry = skills.entry(name).or_insert(verb);
            if verb != "edited" {
                *entry = verb;
            }
            continue;
        }
        let verb = match f.status {
            'A' => "added",
            'D' => "removed",
            'R' => "renamed",
            _ => "edited",
        };
        let label = match f.status {
            'R' => format!("{} → {}", f.old_path.as_deref().unwrap_or("?"), f.path),
            _ => f.path.clone(),
        };
        let group: &'static str = match (kind, verb) {
            ("instructions", "added") => "instructions added",
            ("instructions", "removed") => "instructions removed",
            ("instructions", "renamed") => "instructions renamed",
            ("instructions", _) => "instructions edited",
            ("settings", _) => "settings edited",
            ("mcp", _) => "mcp config edited",
            ("hook", _) => "hooks edited",
            ("command", _) => "commands changed",
            ("agent", _) => "agents changed",
            _ => "other setup files changed",
        };
        groups.entry(group).or_default().insert(label);
    }
    for (name, verb) in skills {
        let g: &'static str = match verb {
            "added" => "skill added",
            "removed" => "skill removed",
            _ => "skill edited",
        };
        groups.entry(g).or_default().insert(name);
    }
    let mut parts = vec![format!(
        "+{added} -{removed} lines in {} file{}",
        files.len(),
        if files.len() == 1 { "" } else { "s" }
    )];
    for (g, names) in groups {
        parts.push(format!(
            "{g}: {}",
            names.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }
    parts.join(" · ")
}

fn git(repo: &str, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(crate::path_utils::on_disk_str(repo))
        .args(args)
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Rebuild `repo`'s git setup events when its mainline moved since the last scan.
pub fn scan_git(conn: &Connection, scan_path: &str, repo_root: &str, now: &str) -> Result<usize> {
    if git(scan_path, &["rev-parse", "--is-inside-work-tree"]).is_none() {
        return Ok(0);
    }
    let mainline = crate::analytics::resolve_mainline_ref(scan_path)
        .ok()
        .flatten()
        .unwrap_or_else(|| "HEAD".into());
    let Some(tip) = git(scan_path, &["rev-parse", "--verify", "--quiet", &mainline])
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    else {
        return Ok(0);
    };
    let seen: Option<String> = conn
        .query_row(
            "SELECT tip FROM setup_git_scan WHERE repo_root=?1",
            [repo_root],
            |r| r.get(0),
        )
        .optional()?;
    if seen.as_deref() == Some(tip.as_str()) {
        return Ok(0);
    }
    let mut args = vec![
        "log",
        "-z",
        "--format=%x1e%H%x1f%cI",
        "--raw",
        "--numstat",
        "-M",
        "--no-abbrev",
        tip.as_str(),
        "--",
    ];
    args.extend(GIT_PATHSPECS);
    let Some(out) = git(scan_path, &args) else {
        return Ok(0);
    };
    let commits = parse_git_log(&out);
    let tx = conn.unchecked_transaction()?;
    tx.execute(
        "DELETE FROM setup_change_event WHERE source='git' AND repo_root=?1",
        [repo_root],
    )?;
    let mut n = 0;
    for c in commits {
        let files: Vec<GitFileChange> = c
            .files
            .into_iter()
            .filter(|f| {
                setup_path_kind(&f.path).is_some()
                    || f.old_path.as_deref().and_then(setup_path_kind).is_some()
            })
            .collect();
        if files.is_empty() {
            continue;
        }
        let at = chrono::DateTime::parse_from_rfc3339(&c.at)
            .map(|d| d.with_timezone(&chrono::Utc).to_rfc3339())
            .unwrap_or(c.at.clone());
        let names: Vec<String> = files.iter().map(|f| f.path.clone()).collect();
        tx.execute(
            "INSERT OR REPLACE INTO setup_change_event VALUES(?1,'git',?2,NULL,NULL,?3,NULL,?4,?5,?6,?7,?8)",
            params![
                short(&sha(format!("git|{repo_root}|{}", c.sha).as_bytes())),
                repo_root,
                at,
                c.sha,
                serde_json::to_string(&names)?,
                files.iter().map(|f| f.added).sum::<i64>(),
                files.iter().map(|f| f.removed).sum::<i64>(),
                summarize_commit(&files)
            ],
        )?;
        n += 1;
    }
    tx.execute(
        "INSERT OR REPLACE INTO setup_git_scan VALUES(?1,?2,?3)",
        params![repo_root, tip, now],
    )?;
    tx.commit()?;
    Ok(n)
}

/// One event per agent version change, dated by the first session that ran it.
fn refresh_version_events(conn: &Connection) -> Result<()> {
    conn.execute(
        "DELETE FROM setup_change_event WHERE source='agent_version'",
        [],
    )?;
    let mut q = conn.prepare(
        "SELECT provider,client_version,started_at FROM metadata_sessions
         WHERE client_version IS NOT NULL AND client_version!='' AND started_at IS NOT NULL
         ORDER BY provider,started_at",
    )?;
    let rows = q
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // Sessions overlap and resume, so a version counts as current from its first session.
    let mut first_seen: BTreeMap<(String, String), String> = BTreeMap::new();
    let mut last_seen: BTreeMap<(String, String), String> = BTreeMap::new();
    for (p, v, at) in &rows {
        first_seen
            .entry((p.clone(), v.clone()))
            .or_insert(at.clone());
        last_seen.insert((p.clone(), v.clone()), at.clone());
    }
    let mut by_provider: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    for ((p, v), at) in &first_seen {
        by_provider
            .entry(p.clone())
            .or_default()
            .push((at.clone(), v.clone()));
    }
    for (provider, mut versions) in by_provider {
        versions.sort();
        for pair in versions.windows(2) {
            let (_, old) = &pair[0];
            let (at, new) = &pair[1];
            let earliest = last_seen
                .get(&(provider.clone(), old.clone()))
                .filter(|l| *l < at);
            let at_utc = parse_ms(at).map(iso).unwrap_or(at.clone());
            conn.execute(
                "INSERT OR REPLACE INTO setup_change_event VALUES(?1,'agent_version',NULL,?2,NULL,?3,?4,NULL,'[]',NULL,NULL,?5)",
                params![
                    short(&sha(format!("version|{provider}|{new}").as_bytes())),
                    provider,
                    at_utc,
                    earliest.and_then(|e| parse_ms(e)).map(iso),
                    format!("{provider} {old} → {new}")
                ],
            )?;
        }
    }
    Ok(())
}

/// The snapshot that was current at `at_ms`: observed at or before it and still the same
/// at a capture after it.
fn snapshot_at(
    conn: &Connection,
    scope_key: &str,
    provider: &str,
    at_ms: i64,
) -> Result<Option<String>> {
    let mut q = conn.prepare_cached(
        "SELECT fingerprint,COALESCE(valid_from,first_seen_at),last_seen_at FROM setup_snapshot
         WHERE scope_key=?1 AND provider=?2",
    )?;
    let rows = q
        .query_map(params![scope_key, provider], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows.into_iter().find_map(|(fp, from, to)| {
        let (from, to) = (parse_ms(&from)?, parse_ms(&to)?);
        (from <= at_ms && at_ms <= to).then_some(fp)
    }))
}

/// Give each session the setup fingerprint it ran with, where captures bracket its start.
fn assign_sessions(conn: &Connection, repo: Option<&str>, now: &str) -> Result<()> {
    let mut q = conn.prepare(
        "SELECT s.provider,s.session_id,r.repo_root,s.started_at,s.client_version
         FROM metadata_sessions s LEFT JOIN metadata_repositories r ON r.id=s.repository_id
         LEFT JOIN session_setup x ON x.provider=s.provider AND x.session_id=s.session_id
         WHERE s.provider IN ('claude','codex','cursor') AND (x.basis IS NULL OR x.basis!='observed')
           AND (?1 IS NULL OR r.repo_root=?1)",
    )?;
    let rows = q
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
    let mut model_q = conn.prepare(
        "SELECT model_name FROM derived_usage_event WHERE provider=?1 AND session_id=?2
         AND model_name IS NOT NULL GROUP BY model_name ORDER BY COUNT(*) DESC, model_name LIMIT 1",
    )?;
    for (provider, session, path, started, version) in rows {
        let start_ms = started.as_deref().and_then(parse_ms);
        let user_fp = match start_ms {
            Some(ms) => snapshot_at(conn, "user", &provider, ms)?,
            None => None,
        };
        let repo_fp = match (start_ms, &path) {
            (Some(ms), Some(p)) => snapshot_at(conn, p, &provider, ms)?,
            (Some(_), None) => Some("no-repository".into()),
            _ => None,
        };
        let model: Option<String> = model_q
            .query_row(params![provider, session], |r| r.get(0))
            .optional()?;
        let observed = user_fp.is_some() && repo_fp.is_some();
        let fp = observed.then(|| {
            sha(format!(
                "{}|{}|{}|{}",
                user_fp.as_deref().unwrap_or_default(),
                repo_fp.as_deref().unwrap_or_default(),
                model.as_deref().unwrap_or_default(),
                version.as_deref().unwrap_or_default()
            )
            .as_bytes())
        });
        let repo_root = path
            .as_deref()
            .map(|p| super::observation::canonical_repo(conn, p))
            .transpose()?;
        conn.execute(
            "INSERT OR REPLACE INTO session_setup VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            params![
                provider,
                session,
                repo_root,
                started,
                user_fp,
                repo_fp,
                fp,
                if observed { "observed" } else { "unknown" },
                model,
                version,
                now
            ],
        )?;
    }
    Ok(())
}

/// Capture setup changes for every known repository (or one) with this machine's homes.
pub fn capture(conn: &Connection, repo: Option<&str>, now: &str) -> Result<()> {
    capture_with(conn, repo, &Homes::detect(), now)
}

pub fn capture_with(conn: &Connection, repo: Option<&str>, homes: &Homes, now: &str) -> Result<()> {
    let paths: Vec<String> = if let Some(repo) = repo {
        vec![repo.to_string()]
    } else {
        let mut q =
            conn.prepare("SELECT repo_root FROM metadata_repositories ORDER BY repo_root")?;
        q.query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?
    };
    let claude = ClaudeState::load(homes);
    let person = crate::event_identity::member_email_for_repo(None);
    for provider in PROVIDERS {
        let components = user_components(provider, homes, &claude);
        let dirs = dir_floor(provider, homes, None);
        observe_snapshot(
            conn,
            "user",
            None,
            provider,
            &person,
            &components,
            dirs,
            now,
        )?;
    }
    let mut scanned = BTreeSet::new();
    for path in &paths {
        if !Path::new(&crate::path_utils::on_disk_str(path)).is_dir() {
            continue;
        }
        let canonical = super::observation::canonical_repo(conn, path)?;
        let person = crate::event_identity::member_email_for_repo(Some(path));
        for provider in PROVIDERS {
            let components = repo_components(provider, Path::new(path), &claude);
            let dirs = dir_floor(provider, homes, Some(Path::new(path)));
            observe_snapshot(
                conn,
                path,
                Some(&canonical),
                provider,
                &person,
                &components,
                dirs,
                now,
            )?;
        }
        if scanned.insert(canonical.clone())
            && let Err(e) = scan_git(conn, path, &canonical, now)
        {
            eprintln!("Setup history from git incomplete for {canonical}: {e}");
        }
    }
    refresh_version_events(conn)?;
    assign_sessions(conn, repo, now)?;
    Ok(())
}

fn in_scope(conn: &Connection, event_repo: Option<&str>, repo: Option<&str>) -> bool {
    match (event_repo, repo) {
        (_, None) | (None, _) => true,
        (Some(e), Some(r)) => {
            e == r
                || super::observation::canonical_repo(conn, r).ok().as_deref() == Some(e)
                || super::observation::canonical_repo(conn, e).ok()
                    == super::observation::canonical_repo(conn, r).ok()
        }
    }
}

/// Setup changes in scope, oldest first. Repo-less changes apply to every repository.
pub fn events(conn: &Connection, repo: Option<&str>) -> Result<Vec<SetupChange>> {
    let mut q = conn.prepare(
        "SELECT id,source,repo_root,provider,person,at,earliest_at,commit_sha,files_json,
                added_lines,removed_lines,summary FROM setup_change_event ORDER BY at,id",
    )?;
    let rows = q
        .query_map([], |r| {
            let files: String = r.get(8)?;
            Ok(SetupChange {
                id: r.get(0)?,
                source: r.get(1)?,
                repo_root: r.get(2)?,
                provider: r.get(3)?,
                person: r.get(4)?,
                at: r.get(5)?,
                earliest_at: r.get(6)?,
                commit_sha: r.get(7)?,
                files: serde_json::from_str(&files).unwrap_or_default(),
                added_lines: r.get(9)?,
                removed_lines: r.get(10)?,
                summary: r.get(11)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows
        .into_iter()
        .filter(|e| in_scope(conn, e.repo_root.as_deref(), repo))
        .collect())
}

/// Find a setup change by its ID or a commit SHA prefix (at least 7 characters).
pub fn find(conn: &Connection, repo: Option<&str>, key: &str) -> Result<SetupChange> {
    let all = events(conn, repo)?;
    if let Some(e) = all.iter().find(|e| e.id == key) {
        return Ok(e.clone());
    }
    let by_sha: Vec<_> = all
        .iter()
        .filter(|e| key.len() >= 7 && e.commit_sha.as_deref().is_some_and(|s| s.starts_with(key)))
        .collect();
    match by_sha.as_slice() {
        [one] => Ok((*one).clone()),
        [] => anyhow::bail!("Setup change {key} not found in selected scope"),
        _ => anyhow::bail!("Commit {key} matches several setup changes; pass the change ID"),
    }
}

pub fn sessions(conn: &Connection, repo: Option<&str>) -> Result<Vec<SessionSetup>> {
    let mut q = conn.prepare(
        "SELECT provider,session_id,repo_root,started_at,user_fingerprint,repo_fingerprint,
                fingerprint,basis,model,agent_version FROM session_setup ORDER BY started_at,provider,session_id",
    )?;
    let rows = q
        .query_map([], |r| {
            Ok(SessionSetup {
                provider: r.get(0)?,
                session_id: r.get(1)?,
                repo_root: r.get(2)?,
                started_at: r.get(3)?,
                user_fingerprint: r.get(4)?,
                repo_fingerprint: r.get(5)?,
                fingerprint: r.get(6)?,
                basis: r.get(7)?,
                model: r.get(8)?,
                agent_version: r.get(9)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows
        .into_iter()
        .filter(|s| {
            repo.is_none()
                || (s.repo_root.is_some() && in_scope(conn, s.repo_root.as_deref(), repo))
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::init_app_schema;

    const SECRET: &str = "private-instruction-text-that-must-not-leave";

    fn db() -> Result<Connection> {
        let c = Connection::open_in_memory()?;
        init_app_schema(&c)?;
        Ok(c)
    }

    struct Repo {
        dir: tempfile::TempDir,
        day: u32,
    }
    impl Repo {
        fn new() -> Result<Self> {
            let r = Self {
                dir: tempfile::tempdir()?,
                day: 0,
            };
            r.git(&["init", "-q", "-b", "main"]);
            r.git(&["config", "user.email", "test@example.com"]);
            r.git(&["config", "user.name", "Test"]);
            Ok(r)
        }
        fn path(&self) -> String {
            self.dir.path().to_string_lossy().into_owned()
        }
        fn git(&self, args: &[&str]) {
            let date = format!("2026-11-{:02}T09:00:00+00:00", self.day.max(1));
            let ok = Command::new("git")
                .arg("-C")
                .arg(self.dir.path())
                .args(args)
                .env("GIT_COMMITTER_DATE", &date)
                .env("GIT_AUTHOR_DATE", &date)
                .status()
                .expect("git runs")
                .success();
            assert!(ok, "git {args:?} failed");
        }
        fn write(&self, rel: &str, text: &str) {
            let p = self.dir.path().join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, text).unwrap();
        }
        fn commit(&mut self, msg: &str) {
            self.day += 1;
            self.git(&["add", "-A"]);
            self.git(&["commit", "-q", "-m", msg]);
        }
    }

    fn git_events(c: &Connection, repo: &Repo) -> Result<Vec<SetupChange>> {
        scan_git(c, &repo.path(), &repo.path(), "2026-12-01T00:00:00Z")?;
        Ok(events(c, Some(&repo.path()))?
            .into_iter()
            .filter(|e| e.source == "git")
            .collect())
    }

    fn assert_no_contents(c: &Connection) -> Result<()> {
        for table in ["setup_change_event", "setup_snapshot", "session_setup"] {
            let mut q = c.prepare(&format!("SELECT * FROM {table}"))?;
            let n = q.column_count();
            let mut rows = q.query([])?;
            while let Some(r) = rows.next()? {
                for i in 0..n {
                    if let Ok(Some(v)) = r.get::<_, Option<String>>(i) {
                        assert!(!v.contains(SECRET), "{table} stored file contents: {v}");
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn git_events_cover_skill_instruction_and_settings_changes() -> Result<()> {
        let c = db()?;
        let mut repo = Repo::new()?;
        repo.write("src/lib.rs", "fn main() {}\n");
        repo.commit("code only");
        repo.write(".claude/skills/review/SKILL.md", &format!("{SECRET}\n"));
        repo.commit("add review skill");
        repo.write(
            ".claude/skills/review/SKILL.md",
            &format!("{SECRET}\nmore\n"),
        );
        repo.commit("edit review skill");
        repo.write("CLAUDE.md", "one\n");
        repo.commit("add instructions");
        repo.write("CLAUDE.md", "one\ntwo\n");
        repo.commit("edit instructions");
        repo.write(".claude/settings.json", "{\"hooks\":{}}\n");
        repo.commit("add settings");
        repo.write(".claude/settings.json", "{\"hooks\":{\"Stop\":[]}}\n");
        repo.commit("edit settings");
        repo.git(&["mv", ".claude/skills/review", ".claude/skills/code-review"]);
        repo.commit("rename skill");

        let e = git_events(&c, &repo)?;
        let summaries: Vec<&str> = e.iter().map(|e| e.summary.as_str()).collect();
        assert_eq!(e.len(), 7, "{summaries:#?}");
        assert!(
            summaries[0].contains("skill added: review"),
            "{}",
            summaries[0]
        );
        assert!(summaries[0].starts_with("+1 -0 lines in 1 file"));
        assert!(
            summaries[1].contains("skill edited: review"),
            "{}",
            summaries[1]
        );
        assert!(summaries[2].contains("instructions added: CLAUDE.md"));
        assert!(summaries[3].contains("instructions edited: CLAUDE.md"));
        assert!(summaries[4].contains("settings edited: .claude/settings.json"));
        assert!(summaries[5].contains("settings edited"));
        assert!(
            summaries[6].contains("skill renamed: review → code-review"),
            "{}",
            summaries[6]
        );
        // Dated by commit time, with the commit and files recorded.
        assert_eq!(e[0].at, "2026-11-02T09:00:00+00:00");
        assert_eq!(e[0].files, vec![".claude/skills/review/SKILL.md"]);
        assert_eq!(e[0].commit_sha.as_deref().map(str::len), Some(40));
        assert_eq!(find(&c, Some(&repo.path()), &e[0].id)?.id, e[0].id);
        let sha = e[1].commit_sha.clone().unwrap();
        assert_eq!(find(&c, Some(&repo.path()), &sha[..8])?.id, e[1].id);
        assert_no_contents(&c)?;
        Ok(())
    }

    #[test]
    fn git_scan_without_new_commits_or_setup_files_adds_nothing() -> Result<()> {
        let c = db()?;
        let mut repo = Repo::new()?;
        repo.write("README.md", "hello\n");
        repo.commit("init");
        assert!(
            git_events(&c, &repo)?.is_empty(),
            "repo without setup files"
        );
        repo.write("AGENTS.md", "be brief\n");
        repo.commit("add agents");
        assert_eq!(git_events(&c, &repo)?.len(), 1);
        // A code-only commit moves the mainline but adds no setup change.
        repo.write("README.md", "hello again\n");
        repo.commit("docs");
        assert_eq!(git_events(&c, &repo)?.len(), 1);
        // Same tip: the scan is skipped.
        assert_eq!(
            scan_git(&c, &repo.path(), &repo.path(), "2026-12-02T00:00:00Z")?,
            0
        );
        assert_eq!(git_events(&c, &repo)?.len(), 1);
        Ok(())
    }

    #[test]
    fn parses_renames_and_binary_numstat() {
        let out = concat!(
            "\x1eabc\x1f2026-11-01T09:00:00+00:00\0\n:100644 100644 a b R100\0.claude/skills/a/SKILL.md\0.claude/skills/b/SKILL.md\0:000000 100644 0 c A\0.mcp.json\0",
            "0\t0\t\0.claude/skills/a/SKILL.md\0.claude/skills/b/SKILL.md\0-\t-\t.mcp.json\0"
        );
        let commits = parse_git_log(out);
        assert_eq!(commits.len(), 1);
        let f = &commits[0].files;
        assert_eq!(f.len(), 2);
        assert_eq!(f[0].status, 'R');
        assert_eq!(f[0].old_path.as_deref(), Some(".claude/skills/a/SKILL.md"));
        assert_eq!(f[0].path, ".claude/skills/b/SKILL.md");
        assert_eq!(f[1].status, 'A');
        assert_eq!(f[1].path, ".mcp.json");
    }

    struct Machine {
        home: tempfile::TempDir,
        repo: tempfile::TempDir,
    }
    impl Machine {
        fn new() -> Result<Self> {
            Ok(Self {
                home: tempfile::tempdir()?,
                repo: tempfile::tempdir()?,
            })
        }
        fn homes(&self) -> Homes {
            Homes {
                home: Some(self.home.path().to_path_buf()),
                codex_home: Some(self.home.path().join(".codex")),
            }
        }
        fn write(&self, base: &Path, rel: &str, text: &str) {
            let p = base.join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, text).unwrap();
        }
        fn repo_path(&self) -> String {
            self.repo.path().to_string_lossy().into_owned()
        }
        fn capture(&self, c: &Connection, now: &str) -> Result<Vec<SetupChange>> {
            capture_with(c, Some(&self.repo_path()), &self.homes(), now)?;
            Ok(events(c, None)?
                .into_iter()
                .filter(|e| e.source == "local")
                .collect())
        }
    }

    #[test]
    fn local_fingerprint_events_for_skill_and_instruction_changes() -> Result<()> {
        let c = db()?;
        let m = Machine::new()?;
        m.write(m.home.path(), ".claude/CLAUDE.md", SECRET);
        m.write(m.repo.path(), "CLAUDE.md", SECRET);
        m.write(
            m.home.path(),
            ".codex/config.toml",
            "model = \"gpt-5.4\"\n[projects.\"/a\"]\ntrust_level = \"trusted\"\n",
        );
        // The first capture is a baseline, not a change.
        assert!(m.capture(&c, "2030-01-01T00:00:00Z")?.is_empty());
        // No change.
        assert!(m.capture(&c, "2030-01-02T00:00:00Z")?.is_empty());
        let seen: String = c.query_row(
            "SELECT last_seen_at FROM setup_snapshot WHERE scope_key='user' AND provider='claude'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(seen, "2030-01-02T00:00:00Z");

        // Skill added.
        m.write(m.home.path(), ".claude/skills/review/SKILL.md", SECRET);
        let e = m.capture(&c, "2030-01-03T00:00:00Z")?;
        assert_eq!(e.len(), 1);
        assert_eq!(
            e[0].summary,
            "claude setup changed: user skill added: review"
        );
        assert_eq!(e[0].repo_root, None);
        assert_eq!(e[0].earliest_at.as_deref(), Some("2030-01-02T00:00:00Z"));
        assert_eq!(e[0].at, "2030-01-02T00:00:00Z");

        // Skill edited: a file next to SKILL.md counts too.
        m.write(m.home.path(), ".claude/skills/review/checklist.md", "x");
        let e = m.capture(&c, "2030-01-04T00:00:00Z")?;
        assert_eq!(e.len(), 2);
        assert_eq!(
            e[1].summary,
            "claude setup changed: user skill edited: review"
        );

        // Repo instructions edited.
        m.write(m.repo.path(), "CLAUDE.md", &format!("{SECRET} v2"));
        let e = m.capture(&c, "2030-01-05T00:00:00Z")?;
        assert_eq!(e.len(), 3);
        assert_eq!(
            e[2].summary,
            "claude setup changed: repo instructions edited: CLAUDE.md"
        );
        assert!(e[2].repo_root.is_some());
        assert_eq!(e[2].files, vec!["repo:CLAUDE.md"]);
        assert_no_contents(&c)?;
        Ok(())
    }

    #[test]
    fn local_fingerprint_ignores_settings_that_churn_by_themselves() -> Result<()> {
        let c = db()?;
        let m = Machine::new()?;
        m.write(
            m.home.path(),
            ".claude/settings.json",
            r#"{"permissions":{"allow":["Bash(ls)"],"defaultMode":"default"}}"#,
        );
        m.write(
            m.home.path(),
            ".codex/config.toml",
            "model = \"gpt-5.4\"\n[projects.\"/a\"]\ntrust_level = \"trusted\"\n",
        );
        assert!(m.capture(&c, "2030-01-01T00:00:00Z")?.is_empty());
        // A new allow-list entry and a newly trusted project are not setup changes.
        m.write(
            m.home.path(),
            ".claude/settings.json",
            r#"{"permissions":{"allow":["Bash(ls)","Bash(pwd)"],"defaultMode":"default"}}"#,
        );
        m.write(m.home.path(), ".codex/config.toml", "model = \"gpt-5.4\"\n[projects.\"/a\"]\ntrust_level = \"trusted\"\n[projects.\"/b\"]\ntrust_level = \"trusted\"\n");
        assert!(m.capture(&c, "2030-01-02T00:00:00Z")?.is_empty());
        // The permission mode, hooks and the Codex model are.
        m.write(
            m.home.path(),
            ".claude/settings.json",
            r#"{"permissions":{"defaultMode":"acceptEdits"},"hooks":{"Stop":[]}}"#,
        );
        m.write(m.home.path(), ".codex/config.toml", "model = \"gpt-5.5\"\n");
        let e = m.capture(&c, "2030-01-03T00:00:00Z")?;
        let summaries: Vec<_> = e.iter().map(|e| e.summary.as_str()).collect();
        assert!(
            summaries.contains(&"claude setup changed: user settings edited: settings.json"),
            "{summaries:?}"
        );
        assert!(
            summaries.contains(&"codex setup changed: user settings edited: config.toml"),
            "{summaries:?}"
        );
        Ok(())
    }

    #[test]
    fn sessions_get_the_fingerprint_observed_around_their_start() -> Result<()> {
        let c = db()?;
        let m = Machine::new()?;
        m.write(m.repo.path(), "AGENTS.md", SECRET);
        c.execute(
            "INSERT INTO metadata_repositories(id,repo_root,repo_name) VALUES(1,?1,'repo')",
            [m.repo_path()],
        )?;
        for (id, started) in [
            ("old", "2020-01-01T00:00:00Z"),
            ("new", "2029-06-01T00:00:00Z"),
        ] {
            c.execute(
                "INSERT INTO metadata_sessions(provider,session_id,repository_id,started_at,client_version)
                 VALUES('codex',?1,1,?2,'0.50.0')",
                params![id, started],
            )?;
        }
        m.capture(&c, "2030-01-01T00:00:00Z")?;
        let rows = sessions(&c, Some(&m.repo_path()))?;
        let get = |id: &str| rows.iter().find(|s| s.session_id == id).unwrap().clone();
        // Files were last written after 2020, so the old session's setup is unknown.
        assert_eq!(get("old").basis, "unknown");
        assert_eq!(get("old").fingerprint, None);
        assert_eq!(get("new").basis, "observed");
        assert!(get("new").fingerprint.is_some());
        assert_eq!(get("new").agent_version.as_deref(), Some("0.50.0"));
        assert_no_contents(&c)?;
        Ok(())
    }

    #[test]
    fn agent_version_changes_are_dated_by_the_first_session() -> Result<()> {
        let c = db()?;
        for (id, started, v) in [
            ("a", "2026-11-01T00:00:00Z", "2.0.1"),
            ("b", "2026-11-03T00:00:00Z", "2.0.1"),
            ("c", "2026-11-05T00:00:00Z", "2.0.5"),
        ] {
            c.execute(
                "INSERT INTO metadata_sessions(provider,session_id,started_at,client_version) VALUES('claude',?1,?2,?3)",
                params![id, started, v],
            )?;
        }
        refresh_version_events(&c)?;
        let e = events(&c, None)?;
        assert_eq!(e.len(), 1);
        assert_eq!(e[0].summary, "claude 2.0.1 → 2.0.5");
        assert_eq!(e[0].at, "2026-11-05T00:00:00Z");
        assert_eq!(e[0].earliest_at.as_deref(), Some("2026-11-03T00:00:00Z"));
        Ok(())
    }
}
