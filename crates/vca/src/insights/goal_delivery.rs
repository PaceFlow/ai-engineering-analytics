//! Where each goal commit went after it was written: its pull request (opened, merged or
//! closed) and the release or deployment that shipped it.
//!
//! `landed` on a goal only says that the code reached the mainline. This module answers the
//! next questions: through which PR, and in which release. It keeps one row per goal commit in
//! `commit_delivery_link`, rebuilt by [`refresh`], and offers [`for_goals`] / [`for_commits`] so
//! the goal lifecycle record can read the result without knowing where it came from.
//!
//! Evidence, strongest first:
//! - PR: the GitHub commit→PR lookup (`github_api`, needs a token), then a stored PR record
//!   whose commits include the SHA (`pr_record`: provider sources, imports, or a mainline merge
//!   subject read from local git), then a squash merge whose mainline time equals the commit's
//!   landing time (`mainline_time_match`).
//! - Release: the first tag (local git) whose history holds the landing commit, named a
//!   `github_release` when the GitHub sync saw a published release for that tag.
//! - Deployment: a successful live deployment from `vca sources` whose artifact is, or descends
//!   from, the landing commit.
//!
//! Without a token the PR state is known only for merged PRs found in local git, and
//! deployments are absent; tags still work.
use anyhow::Result;
use chrono::Utc;
use rusqlite::{Connection, params};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::process::Command;

use super::delivery;
use super::structure::parse_ts;

pub const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS release_record (
 repo_key TEXT NOT NULL, tag TEXT NOT NULL, name TEXT, published_at TEXT, url TEXT,
 prerelease INTEGER NOT NULL DEFAULT 0, source TEXT NOT NULL, observed_at TEXT NOT NULL,
 PRIMARY KEY(repo_key,tag));
CREATE TABLE IF NOT EXISTS release_sync_state (
 repo_key TEXT PRIMARY KEY, fetched_at TEXT NOT NULL, error TEXT);
CREATE TABLE IF NOT EXISTS commit_delivery_link (
 repo_key TEXT NOT NULL, commit_sha TEXT NOT NULL, repo_root TEXT NOT NULL,
 landed INTEGER NOT NULL, landed_at TEXT, landing_sha TEXT,
 pr_number INTEGER, pr_state TEXT NOT NULL, pr_url TEXT, pr_opened_at TEXT,
 pr_merged_at TEXT, pr_closed_at TEXT, pr_source TEXT,
 release_tag TEXT, release_kind TEXT, released_at TEXT, release_url TEXT,
 deployment_id TEXT, deployment_environment TEXT, deployed_at TEXT, deployment_url TEXT,
 PRIMARY KEY(repo_key,commit_sha));
CREATE TABLE IF NOT EXISTS goal_commit (
 work_id TEXT NOT NULL, commit_sha TEXT NOT NULL, PRIMARY KEY(work_id,commit_sha));
";

/// PR states written to `commit_delivery_link.pr_state`.
/// `none` means the GitHub lookup confirmed there is no PR (a direct push).
/// `unknown` means no source could tell.
pub const PR_STATES: [&str; 6] = ["merged", "open", "draft", "closed", "none", "unknown"];

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct PrLink {
    pub number: i64,
    pub state: String,
    pub url: Option<String>,
    pub opened_at: Option<String>,
    pub merged_at: Option<String>,
    pub closed_at: Option<String>,
    pub source: String,
}
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ReleaseLink {
    pub tag: String,
    /// `tag` or `github_release`.
    pub kind: String,
    pub at: Option<String>,
    pub url: Option<String>,
}
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct DeploymentLink {
    pub id: String,
    pub environment: String,
    pub at: String,
    pub url: Option<String>,
}
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct CommitDelivery {
    pub repo_key: String,
    pub commit_sha: String,
    pub landed: bool,
    pub landed_at: Option<String>,
    /// The mainline commit that carries this one: itself, or the PR's merge or squash commit.
    pub landing_sha: Option<String>,
    /// One of [`PR_STATES`]; `pr` is set for merged, open, draft and closed.
    pub pr_state: String,
    pub pr: Option<PrLink>,
    pub release: Option<ReleaseLink>,
    pub deployment: Option<DeploymentLink>,
}

/// What a goal's commits reached, for the goal lifecycle record.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct GoalDelivery {
    pub commits: Vec<CommitDelivery>,
    /// Distinct PRs the commits went through.
    pub prs: Vec<PrLink>,
    /// `open` while any PR is open or draft, else `merged` if any merged, else `closed`,
    /// else `none` when every commit was pushed without a PR, else `unknown`.
    pub pr_state: String,
    pub released_commits: usize,
    /// The earliest release holding any of the goal's commits.
    pub first_release: Option<ReleaseLink>,
    /// When the last landed commit was released; set only once every landed commit is.
    pub fully_released_at: Option<String>,
    pub deployed_commits: usize,
    pub first_deployed_at: Option<String>,
}

/// Coverage of the linkage for one repository.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct RepoCoverage {
    pub repo_key: String,
    pub goals: usize,
    pub goals_landed: usize,
    pub goals_with_pr: usize,
    pub goals_released: usize,
    pub goals_deployed: usize,
    pub commits: usize,
    pub landed: usize,
    pub pr_merged: usize,
    pub pr_open: usize,
    pub pr_closed: usize,
    pub pr_none: usize,
    pub pr_unknown: usize,
    /// Landed commits with no PR evidence at all.
    pub landed_without_pr: usize,
    pub released: usize,
    pub deployed: usize,
    pub tags_seen: bool,
    pub github_releases: usize,
    pub pr_sources: BTreeMap<String, usize>,
}

pub fn save_github_releases(
    conn: &Connection,
    repo_key: &str,
    releases: &[crate::github::types::ReleaseRecord],
    error: Option<&str>,
) -> Result<()> {
    let now = Utc::now().to_rfc3339();
    if error.is_none() {
        conn.execute(
            "DELETE FROM release_record WHERE repo_key=?1 AND source='github_api'",
            [repo_key],
        )?;
        for r in releases {
            conn.execute(
                "INSERT INTO release_record VALUES(?1,?2,?3,?4,?5,?6,'github_api',?7)
                 ON CONFLICT(repo_key,tag) DO UPDATE SET name=excluded.name,
                 published_at=excluded.published_at,url=excluded.url,
                 prerelease=excluded.prerelease,source=excluded.source,observed_at=excluded.observed_at",
                params![
                    repo_key,
                    r.tag,
                    r.name,
                    r.published_at,
                    r.html_url,
                    r.prerelease,
                    now
                ],
            )?;
        }
    }
    conn.execute(
        "INSERT INTO release_sync_state VALUES(?1,?2,?3) ON CONFLICT(repo_key) DO UPDATE SET
         fetched_at=CASE WHEN excluded.error IS NULL THEN excluded.fetched_at ELSE release_sync_state.fetched_at END,
         error=excluded.error",
        params![repo_key, now, error],
    )?;
    Ok(())
}

/// GitHub repositories with goal commits whose releases were fetched before `cutoff`, or never.
pub fn stale_release_repos(conn: &Connection, cutoff: &str) -> Result<Vec<String>> {
    Ok(conn
        .prepare(
            "SELECT DISTINCT o.repo_key FROM event_commit_outcome o
             LEFT JOIN release_sync_state s ON s.repo_key=o.repo_key
             WHERE o.repo_key LIKE 'git:github.com/%'
               AND (s.fetched_at IS NULL OR s.fetched_at < ?1)
               AND EXISTS(SELECT 1 FROM fact_commit_session_match m
                          WHERE m.repo_root=o.repo_root AND m.commit_sha=o.commit_sha AND m.matched_lines>0)
             ORDER BY 1",
        )?
        .query_map([cutoff], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

struct Candidate {
    repo_key: String,
    repo_root: String,
    landed: bool,
    landed_at: Option<String>,
    committed_at: Option<String>,
}

/// Rebuilds `commit_delivery_link` for every commit credited to a goal. Reads local git, never
/// the network.
pub fn refresh(conn: &Connection) -> Result<usize> {
    let members = delivery::commit_members(conn)?;
    let shas: BTreeSet<String> = members.iter().map(|(_, sha)| sha.clone()).collect();
    let work: HashMap<String, String> = conn
        .prepare("SELECT identity_id, work_id FROM derived_work_index_member")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let goals: BTreeSet<(&String, &String)> = members
        .iter()
        .filter_map(|(member, sha)| Some((work.get(member)?, sha)))
        .collect();
    let candidates = load_candidates(conn, &shas)?;
    let api_prs = github_api_prs(conn)?;
    let records = delivery::prs(conn)?;
    let mut record_by_sha: HashMap<(&str, &str), &delivery::PullRequest> = HashMap::new();
    let mut record_by_number: HashMap<(&str, i64), &delivery::PullRequest> = HashMap::new();
    let mut merged_at_index: HashMap<(&str, i64), Vec<&delivery::PullRequest>> = HashMap::new();
    for pr in &records {
        record_by_number.insert((pr.repo_key.as_str(), pr.number), pr);
        for sha in &pr.commits {
            record_by_sha
                .entry((pr.repo_key.as_str(), sha.as_str()))
                .or_insert(pr);
        }
        if let Some(at) = pr.merged_at.as_deref().and_then(parse_ts) {
            merged_at_index
                .entry((pr.repo_key.as_str(), at / 1000))
                .or_default()
                .push(pr);
        }
    }

    let mut rows: Vec<CommitDelivery> = Vec::new();
    for (sha, c) in &candidates {
        let key = (c.repo_key.as_str(), sha.as_str());
        let api = api_prs.get(&(c.repo_key.clone(), sha.clone()));
        let squash_match = || {
            c.landed_at
                .as_deref()
                .filter(|_| c.landed)
                .and_then(parse_ts)
                .and_then(|at| merged_at_index.get(&(c.repo_key.as_str(), at / 1000)))
                .filter(|matches| matches.len() == 1)
                .map(|matches| matches[0])
        };
        let (pr_state, pr, landing) = if let Some(ApiLookup::Pr(link)) = api {
            let landing = record_by_number
                .get(&(c.repo_key.as_str(), link.number))
                .and_then(|r| r.merge_sha.clone());
            (link.state.clone(), Some(link.clone()), landing)
        } else if let Some(record) = record_by_sha.get(&key) {
            (
                record_state(record),
                Some(record_link(record, "pr_record")),
                record.merge_sha.clone(),
            )
        } else if let Some(record) = squash_match() {
            (
                record_state(record),
                Some(record_link(record, "mainline_time_match")),
                record.merge_sha.clone(),
            )
        } else if matches!(api, Some(ApiLookup::NoPr)) && c.landed {
            // GitHub knows the commit, no PR holds it, and it reached the mainline: a direct push.
            ("none".to_string(), None, None)
        } else {
            ("unknown".to_string(), None, None)
        };
        // A commit that is on the mainline as-is carries itself; otherwise its PR's merge commit.
        let on_mainline_as_is = c.landed && c.landed_at.is_some() && c.landed_at == c.committed_at;
        let landing_sha = if on_mainline_as_is {
            Some(sha.clone())
        } else if c.landed || pr_state == "merged" {
            landing.or_else(|| c.landed.then(|| sha.clone()))
        } else {
            None
        };
        rows.push(CommitDelivery {
            repo_key: c.repo_key.clone(),
            commit_sha: sha.clone(),
            landed: c.landed,
            landed_at: c.landed_at.clone(),
            landing_sha,
            pr_state,
            pr,
            release: None,
            deployment: None,
        });
    }

    attach_releases(conn, &candidates, &mut rows)?;
    attach_deployments(conn, &candidates, &mut rows)?;

    conn.execute_batch("SAVEPOINT goal_delivery")?;
    let result = (|| -> Result<()> {
        conn.execute("DELETE FROM commit_delivery_link", [])?;
        conn.execute("DELETE FROM goal_commit", [])?;
        let mut goal = conn.prepare("INSERT INTO goal_commit VALUES(?1,?2)")?;
        for (work_id, sha) in &goals {
            goal.execute(params![work_id, sha])?;
        }
        let mut insert = conn.prepare(
            "INSERT INTO commit_delivery_link VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21)",
        )?;
        for r in &rows {
            let pr = r.pr.as_ref();
            let rel = r.release.as_ref();
            let dep = r.deployment.as_ref();
            insert.execute(params![
                r.repo_key,
                r.commit_sha,
                candidates[&r.commit_sha].repo_root,
                r.landed,
                r.landed_at,
                r.landing_sha,
                pr.map(|p| p.number),
                r.pr_state,
                pr.and_then(|p| p.url.clone()),
                pr.and_then(|p| p.opened_at.clone()),
                pr.and_then(|p| p.merged_at.clone()),
                pr.and_then(|p| p.closed_at.clone()),
                pr.map(|p| p.source.clone()),
                rel.map(|x| x.tag.clone()),
                rel.map(|x| x.kind.clone()),
                rel.and_then(|x| x.at.clone()),
                rel.and_then(|x| x.url.clone()),
                dep.map(|x| x.id.clone()),
                dep.map(|x| x.environment.clone()),
                dep.map(|x| x.at.clone()),
                dep.and_then(|x| x.url.clone()),
            ])?;
        }
        Ok(())
    })();
    match result {
        Ok(()) => conn.execute_batch("RELEASE goal_delivery")?,
        Err(e) => {
            conn.execute_batch("ROLLBACK TO goal_delivery; RELEASE goal_delivery")?;
            return Err(e);
        }
    }
    Ok(rows.len())
}

/// One row per goal commit, keyed by SHA. A commit stored for several clones of one repository
/// counts once, landed if any clone saw it reach mainline, and uses a clone that is still on disk.
fn load_candidates(
    conn: &Connection,
    shas: &BTreeSet<String>,
) -> Result<BTreeMap<String, Candidate>> {
    let mut q = conn.prepare(
        "SELECT commit_sha, COALESCE(repo_key, repo_root), repo_root, merged_to_mainline_flag,
                CASE WHEN merged_to_mainline_flag=1 THEN COALESCE(mainline_reached_at, commit_time) END,
                commit_time
         FROM event_commit_outcome ORDER BY commit_sha, repo_root",
    )?;
    let mut out: BTreeMap<String, Candidate> = BTreeMap::new();
    let rows = q.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, i64>(3)? != 0,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, String>(5)?,
        ))
    })?;
    for row in rows {
        let (sha, repo_key, root, landed, landed_at, committed) = row?;
        if !shas.contains(&sha) {
            continue;
        }
        let exists = crate::path_utils::on_disk(std::path::Path::new(&root)).exists();
        match out.get_mut(&sha) {
            None => {
                out.insert(
                    sha,
                    Candidate {
                        repo_key,
                        repo_root: root,
                        landed,
                        landed_at,
                        committed_at: Some(committed),
                    },
                );
            }
            Some(c) => {
                if landed
                    && (!c.landed
                        || landed_at.as_deref().and_then(parse_ts)
                            < c.landed_at.as_deref().and_then(parse_ts))
                {
                    c.landed = true;
                    c.landed_at = landed_at;
                }
                if exists
                    && !crate::path_utils::on_disk(std::path::Path::new(&c.repo_root)).exists()
                {
                    c.repo_root = root;
                }
            }
        }
    }
    Ok(out)
}

enum ApiLookup {
    NoPr,
    Pr(PrLink),
}

fn github_api_prs(conn: &Connection) -> Result<HashMap<(String, String), ApiLookup>> {
    let mut q = conn.prepare(
        "SELECT lu.repo_key, lu.commit_sha, lu.status, pr.pr_number, pr.state, pr.draft_flag,
                pr.html_url, pr.created_at, pr.merged_at, pr.closed_at
         FROM fact_github_commit_pr_lookup lu
         LEFT JOIN fact_github_pull_request pr
           ON pr.repo_key = lu.repo_key AND pr.pr_number = lu.owning_pr_number
         WHERE lu.status IN ('resolved','no_pr')",
    )?;
    let rows = q.query_map([], |r| {
        let status: String = r.get(2)?;
        let number: Option<i64> = r.get(3)?;
        let lookup = match (status.as_str(), number) {
            ("resolved", Some(number)) => {
                let merged_at: Option<String> = r.get(8)?;
                let raw: Option<String> = r.get(4)?;
                let draft = r.get::<_, Option<i64>>(5)?.unwrap_or(0) != 0;
                let state = if merged_at.is_some() {
                    "merged"
                } else if raw.as_deref() == Some("open") {
                    if draft { "draft" } else { "open" }
                } else {
                    "closed"
                };
                Some(ApiLookup::Pr(PrLink {
                    number,
                    state: state.into(),
                    url: r.get(6)?,
                    opened_at: r.get(7)?,
                    merged_at,
                    closed_at: r.get(9)?,
                    source: "github_api".into(),
                }))
            }
            ("no_pr", _) => Some(ApiLookup::NoPr),
            _ => None,
        };
        Ok(((r.get::<_, String>(0)?, r.get::<_, String>(1)?), lookup))
    })?;
    let mut out = HashMap::new();
    for row in rows {
        let (key, lookup) = row?;
        if let Some(lookup) = lookup {
            out.insert(key, lookup);
        }
    }
    Ok(out)
}

fn record_state(pr: &delivery::PullRequest) -> String {
    match pr.state.as_str() {
        "merged" => "merged",
        "open" => "open",
        "draft" => "draft",
        _ => "closed",
    }
    .into()
}
fn record_link(pr: &delivery::PullRequest, source: &str) -> PrLink {
    PrLink {
        number: pr.number,
        state: record_state(pr),
        url: (!pr.url.is_empty()).then(|| pr.url.clone()),
        opened_at: pr.created_at.clone(),
        merged_at: pr.merged_at.clone(),
        closed_at: pr.closed_at.clone(),
        source: source.into(),
    }
}

fn git(repo_root: &str, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(crate::path_utils::on_disk_str(repo_root))
        .args(args)
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).into_owned())
}

struct Tag {
    name: String,
    at: Option<i64>,
    at_text: String,
}

/// Tags in creation order. Lightweight tags take their commit's date.
fn tags(repo_root: &str) -> Vec<Tag> {
    let Some(out) = git(
        repo_root,
        &[
            "for-each-ref",
            "--sort=creatordate",
            "--format=%(refname:short)%00%(creatordate:iso-strict)",
            "refs/tags",
        ],
    ) else {
        return vec![];
    };
    out.lines()
        .filter_map(|line| {
            let (name, at) = line.split_once('\0')?;
            Some(Tag {
                name: name.to_string(),
                at: parse_ts(at),
                at_text: at.to_string(),
            })
        })
        .collect()
}

/// For each landing commit, the first tag (by creation time) whose history contains it.
/// Walks each tag once, excluding the history of the tags before it, so the cost is one
/// `git rev-list` per tag created after the oldest commit, not one per commit.
fn first_tags(
    repo_root: &str,
    targets: &HashSet<String>,
    since: Option<i64>,
) -> HashMap<String, usize> {
    let tags = tags(repo_root);
    let mut found = HashMap::new();
    let mut seen: Vec<&str> = Vec::new();
    for (index, tag) in tags.iter().enumerate() {
        // A tag made before the oldest commit cannot contain it; it only bounds later walks.
        let skip = matches!((tag.at, since), (Some(at), Some(since)) if at + 86_400_000 < since);
        if !skip && found.len() < targets.len() {
            let mut args = vec!["rev-list".to_string(), format!("{}^{{commit}}", tag.name)];
            if !seen.is_empty() {
                args.push("--not".into());
                args.extend(seen.iter().map(|t| format!("{t}^{{commit}}")));
            }
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            if let Some(out) = git(repo_root, &args) {
                for sha in out.lines() {
                    if targets.contains(sha) && !found.contains_key(sha) {
                        found.insert(sha.to_string(), index);
                    }
                }
            }
        }
        seen.push(&tag.name);
    }
    found
}

fn attach_releases(
    conn: &Connection,
    candidates: &BTreeMap<String, Candidate>,
    rows: &mut [CommitDelivery],
) -> Result<()> {
    let mut github: HashMap<(String, String), (Option<String>, Option<String>)> = HashMap::new();
    for row in conn
        .prepare(
            "SELECT repo_key, tag, published_at, url FROM release_record WHERE source='github_api'",
        )?
        .query_map([], |r| {
            Ok((
                (r.get::<_, String>(0)?, r.get::<_, String>(1)?),
                (
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                ),
            ))
        })?
    {
        let (k, v) = row?;
        github.insert(k, v);
    }
    // Group landing commits by the clone used to read them.
    let mut by_root: BTreeMap<&str, (HashSet<String>, Option<i64>)> = BTreeMap::new();
    for row in rows.iter() {
        let Some(landing) = &row.landing_sha else {
            continue;
        };
        let c = &candidates[&row.commit_sha];
        let entry = by_root.entry(c.repo_root.as_str()).or_default();
        entry.0.insert(landing.clone());
        let at = c.committed_at.as_deref().and_then(parse_ts);
        entry.1 = match (entry.1, at) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
    let mut first: HashMap<(String, String), ReleaseLink> = HashMap::new();
    for (root, (targets, since)) in by_root {
        let tags = tags(root);
        if tags.is_empty() {
            continue;
        }
        for (sha, index) in first_tags(root, &targets, since) {
            let tag = &tags[index];
            let repo_key = rows
                .iter()
                .find(|r| r.landing_sha.as_deref() == Some(sha.as_str()))
                .map(|r| r.repo_key.clone())
                .unwrap_or_default();
            let link = match github.get(&(repo_key, tag.name.clone())) {
                Some((published, url)) => ReleaseLink {
                    tag: tag.name.clone(),
                    kind: "github_release".into(),
                    at: published.clone().or_else(|| Some(tag.at_text.clone())),
                    url: url.clone(),
                },
                None => ReleaseLink {
                    tag: tag.name.clone(),
                    kind: "tag".into(),
                    at: Some(tag.at_text.clone()),
                    url: None,
                },
            };
            first.insert((root.to_string(), sha), link);
        }
    }
    for row in rows.iter_mut() {
        if let Some(landing) = &row.landing_sha {
            let root = &candidates[&row.commit_sha].repo_root;
            row.release = first.get(&(root.clone(), landing.clone())).cloned();
        }
    }
    Ok(())
}

/// Earliest successful live deployment whose artifact is, or descends from, the landing commit.
/// Provider ancestry and pipeline inclusion records count first; otherwise local git decides.
fn attach_deployments(
    conn: &Connection,
    candidates: &BTreeMap<String, Candidate>,
    rows: &mut [CommitDelivery],
) -> Result<()> {
    let mut deployments: Vec<delivery::Deployment> = delivery::deployments(conn)?
        .into_iter()
        .filter(|d| d.live && d.status == "success" && !d.artifact_sha.is_empty())
        .collect();
    if deployments.is_empty() {
        return Ok(());
    }
    deployments.sort_by_key(|d| parse_ts(&d.occurred_at));
    let included: HashSet<(String, String)> = conn
        .prepare("SELECT deployment_id, pr_id FROM deployment_inclusion")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut ancestry: HashMap<(String, String, String), bool> = HashMap::new();
    for row in rows.iter_mut() {
        let Some(landing) = row.landing_sha.clone() else {
            continue;
        };
        let root = &candidates[&row.commit_sha].repo_root;
        let landed = row.landed_at.as_deref().and_then(parse_ts);
        let provider = if row.repo_key.starts_with("git:bitbucket.org/") {
            "bitbucket"
        } else {
            "github"
        };
        let pr_id = row
            .pr
            .as_ref()
            .map(|p| format!("{provider}:{}#{}", row.repo_key, p.number));
        for d in deployments.iter().filter(|d| d.repo_key == row.repo_key) {
            if landed.is_some_and(|l| parse_ts(&d.occurred_at).is_some_and(|at| at < l)) {
                continue;
            }
            let hit = d.artifact_sha == landing
                || d.artifact_sha == row.commit_sha
                || d.included_commits
                    .iter()
                    .any(|s| *s == landing || *s == row.commit_sha)
                || pr_id
                    .as_ref()
                    .is_some_and(|id| included.contains(&(d.id.clone(), id.clone())))
                || *ancestry
                    .entry((root.clone(), landing.clone(), d.artifact_sha.clone()))
                    .or_insert_with(|| {
                        Command::new("git")
                            .arg("-C")
                            .arg(crate::path_utils::on_disk_str(root))
                            .args(["merge-base", "--is-ancestor", &landing, &d.artifact_sha])
                            .output()
                            .is_ok_and(|o| o.status.success())
                    });
            if hit {
                row.deployment = Some(DeploymentLink {
                    id: d.id.clone(),
                    environment: d.environment.clone(),
                    at: d.occurred_at.clone(),
                    url: (!d.evidence_url.is_empty()).then(|| d.evidence_url.clone()),
                });
                break;
            }
        }
    }
    Ok(())
}

fn read_rows(
    conn: &Connection,
    filter: &str,
    arg: &[&dyn rusqlite::ToSql],
) -> Result<Vec<CommitDelivery>> {
    let sql = format!(
        "SELECT repo_key,commit_sha,landed,landed_at,landing_sha,pr_number,pr_state,pr_url,
                pr_opened_at,pr_merged_at,pr_closed_at,pr_source,release_tag,release_kind,
                released_at,release_url,deployment_id,deployment_environment,deployed_at,deployment_url
         FROM commit_delivery_link {filter} ORDER BY repo_key, commit_sha"
    );
    Ok(conn
        .prepare(&sql)?
        .query_map(arg, |r| {
            let number: Option<i64> = r.get(5)?;
            let state: String = r.get(6)?;
            let tag: Option<String> = r.get(12)?;
            let deployment: Option<String> = r.get(16)?;
            Ok(CommitDelivery {
                repo_key: r.get(0)?,
                commit_sha: r.get(1)?,
                landed: r.get(2)?,
                landed_at: r.get(3)?,
                landing_sha: r.get(4)?,
                pr: match number {
                    Some(number) => Some(PrLink {
                        number,
                        state: state.clone(),
                        url: r.get(7)?,
                        opened_at: r.get(8)?,
                        merged_at: r.get(9)?,
                        closed_at: r.get(10)?,
                        source: r.get::<_, Option<String>>(11)?.unwrap_or_default(),
                    }),
                    None => None,
                },
                pr_state: state,
                release: match tag {
                    Some(tag) => Some(ReleaseLink {
                        tag,
                        kind: r.get::<_, Option<String>>(13)?.unwrap_or_default(),
                        at: r.get(14)?,
                        url: r.get(15)?,
                    }),
                    None => None,
                },
                deployment: match deployment {
                    Some(id) => Some(DeploymentLink {
                        id,
                        environment: r.get::<_, Option<String>>(17)?.unwrap_or_default(),
                        at: r.get::<_, Option<String>>(18)?.unwrap_or_default(),
                        url: r.get(19)?,
                    }),
                    None => None,
                },
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// Delivery of the given commits, as last computed by [`refresh`]. Unknown SHAs are skipped.
pub fn for_commits(conn: &Connection, shas: &[String]) -> Result<Vec<CommitDelivery>> {
    let wanted: HashSet<&str> = shas.iter().map(String::as_str).collect();
    Ok(read_rows(conn, "", &[])?
        .into_iter()
        .filter(|r| wanted.contains(r.commit_sha.as_str()))
        .collect())
}

/// Rolls commit delivery up to a goal.
pub fn summarize(commits: Vec<CommitDelivery>) -> GoalDelivery {
    let mut prs: Vec<PrLink> = Vec::new();
    for pr in commits.iter().filter_map(|c| c.pr.as_ref()) {
        if !prs.iter().any(|p| p.number == pr.number && p.url == pr.url) {
            prs.push(pr.clone());
        }
    }
    let states: BTreeSet<&str> = commits.iter().map(|c| c.pr_state.as_str()).collect();
    let pr_state = if states.contains("open") || states.contains("draft") {
        "open"
    } else if states.contains("merged") {
        "merged"
    } else if states.contains("closed") {
        "closed"
    } else if !states.is_empty() && states.iter().all(|s| *s == "none") {
        "none"
    } else {
        "unknown"
    };
    let released: Vec<&ReleaseLink> = commits.iter().filter_map(|c| c.release.as_ref()).collect();
    let first_release = released
        .iter()
        .min_by_key(|r| r.at.as_deref().and_then(parse_ts))
        .map(|r| (*r).clone());
    let landed: Vec<&CommitDelivery> = commits.iter().filter(|c| c.landed).collect();
    let fully_released_at = (!landed.is_empty() && landed.iter().all(|c| c.release.is_some()))
        .then(|| {
            landed
                .iter()
                .filter_map(|c| c.release.as_ref()?.at.clone())
                .max_by_key(|at| parse_ts(at))
        })
        .flatten();
    let deployed: Vec<&DeploymentLink> = commits
        .iter()
        .filter_map(|c| c.deployment.as_ref())
        .collect();
    GoalDelivery {
        released_commits: released.len(),
        deployed_commits: deployed.len(),
        first_deployed_at: deployed
            .iter()
            .map(|d| d.at.clone())
            .min_by_key(|at| parse_ts(at)),
        prs,
        pr_state: pr_state.into(),
        first_release,
        fully_released_at,
        commits,
    }
}

/// Goal id (`derived_work_index_member.work_id`) → commits credited to it, as of [`refresh`].
fn goal_commits(conn: &Connection) -> Result<BTreeMap<String, BTreeSet<String>>> {
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for row in conn
        .prepare("SELECT work_id, commit_sha FROM goal_commit")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
    {
        let (goal, sha) = row?;
        out.entry(goal).or_default().insert(sha);
    }
    Ok(out)
}

/// Delivery for every goal with commits, keyed by goal id, as of the last [`refresh`]. This is
/// the call the goal lifecycle record uses: goal commits in, PR state and release out.
pub fn for_goals(conn: &Connection) -> Result<BTreeMap<String, GoalDelivery>> {
    let mut by_sha: HashMap<String, Vec<CommitDelivery>> = HashMap::new();
    for row in read_rows(conn, "", &[])? {
        by_sha.entry(row.commit_sha.clone()).or_default().push(row);
    }
    Ok(goal_commits(conn)?
        .into_iter()
        .map(|(goal, shas)| {
            let commits = shas
                .iter()
                .flat_map(|s| by_sha.get(s).cloned().unwrap_or_default())
                .collect();
            (goal, summarize(commits))
        })
        .collect())
}

/// Per-repository coverage of the linkage. A goal counts once in every repository it has
/// commits in.
pub fn coverage(conn: &Connection) -> Result<Vec<RepoCoverage>> {
    let rows = read_rows(conn, "", &[])?;
    let mut repos: BTreeMap<String, RepoCoverage> = BTreeMap::new();
    let mut by_sha: HashMap<&str, &CommitDelivery> = HashMap::new();
    for r in &rows {
        by_sha.insert(&r.commit_sha, r);
        let c = repos
            .entry(r.repo_key.clone())
            .or_insert_with(|| RepoCoverage {
                repo_key: r.repo_key.clone(),
                ..RepoCoverage::default()
            });
        c.commits += 1;
        c.landed += usize::from(r.landed);
        match r.pr_state.as_str() {
            "merged" => c.pr_merged += 1,
            "open" | "draft" => c.pr_open += 1,
            "closed" => c.pr_closed += 1,
            "none" => c.pr_none += 1,
            _ => c.pr_unknown += 1,
        }
        c.landed_without_pr += usize::from(r.landed && r.pr.is_none() && r.pr_state != "none");
        c.released += usize::from(r.release.is_some());
        c.deployed += usize::from(r.deployment.is_some());
        if let Some(pr) = &r.pr {
            *c.pr_sources.entry(pr.source.clone()).or_default() += 1;
        }
    }
    for (_, shas) in goal_commits(conn)? {
        let mut per_repo: BTreeMap<&str, Vec<&CommitDelivery>> = BTreeMap::new();
        for sha in &shas {
            if let Some(r) = by_sha.get(sha.as_str()) {
                per_repo.entry(r.repo_key.as_str()).or_default().push(r);
            }
        }
        for (repo, commits) in per_repo {
            let c = repos.get_mut(repo).expect("repo seen in rows");
            c.goals += 1;
            c.goals_landed += usize::from(commits.iter().any(|r| r.landed));
            c.goals_with_pr += usize::from(commits.iter().any(|r| r.pr.is_some()));
            c.goals_released += usize::from(commits.iter().any(|r| r.release.is_some()));
            c.goals_deployed += usize::from(commits.iter().any(|r| r.deployment.is_some()));
        }
    }
    let roots: Vec<(String, String)> = conn
        .prepare("SELECT repo_key, MIN(repo_root) FROM commit_delivery_link GROUP BY repo_key")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (repo, root) in roots {
        if let Some(c) = repos.get_mut(&repo) {
            c.tags_seen = !tags(&root).is_empty();
            c.github_releases = conn.query_row(
                "SELECT COUNT(*) FROM release_record WHERE repo_key=?1 AND source='github_api'",
                [&repo],
                |r| r.get::<_, i64>(0),
            )? as usize;
        }
    }
    let mut out: Vec<RepoCoverage> = repos.into_values().collect();
    out.sort_by(|a, b| b.goals.cmp(&a.goals).then(a.repo_key.cmp(&b.repo_key)));
    Ok(out)
}

/// Text table of [`coverage`].
pub fn render_coverage(rows: &[RepoCoverage]) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "{:<44} {:>5} {:>6} {:>6} {:>8} {:>8} | {:>7} {:>6} {:>6} {:>4} {:>6} {:>4} {:>7} {:>8} {:>8}\n",
        "repository", "goals", "landed", "w/ PR", "released", "deployed",
        "commits", "landed", "merged", "open", "closed", "noPR", "unknown", "released", "deployed"
    ));
    let mut total = RepoCoverage::default();
    for r in rows {
        out.push_str(&coverage_line(&short_repo(&r.repo_key), r));
        total.goals += r.goals;
        total.goals_landed += r.goals_landed;
        total.goals_with_pr += r.goals_with_pr;
        total.goals_released += r.goals_released;
        total.goals_deployed += r.goals_deployed;
        total.commits += r.commits;
        total.landed += r.landed;
        total.pr_merged += r.pr_merged;
        total.pr_open += r.pr_open;
        total.pr_closed += r.pr_closed;
        total.pr_none += r.pr_none;
        total.pr_unknown += r.pr_unknown;
        total.released += r.released;
        total.deployed += r.deployed;
        total.landed_without_pr += r.landed_without_pr;
    }
    if rows.len() > 1 {
        out.push_str(&coverage_line(
            "total (a goal in two repos counts twice)",
            &total,
        ));
    }
    let untagged: Vec<String> = rows
        .iter()
        .filter(|r| r.goals > 0 && !r.tags_seen)
        .map(|r| short_repo(&r.repo_key))
        .collect();
    let unsynced: Vec<String> = rows
        .iter()
        .filter(|r| {
            r.repo_key.starts_with("git:github.com/")
                && !r.pr_sources.contains_key("github_api")
                && r.pr_none == 0
        })
        .map(|r| short_repo(&r.repo_key))
        .collect();
    if !untagged.is_empty() || !unsynced.is_empty() {
        out.push_str("\nGaps:\n");
    }
    if !untagged.is_empty() {
        out.push_str(&format!(
            "  No tags in the local clone, so no releases ({}): {}\n",
            untagged.len(),
            untagged.join(", ")
        ));
    }
    if !unsynced.is_empty() {
        out.push_str(&format!(
            "  No GitHub PR lookups yet; only merged PRs from local git ({}): {}\n  Run `vca github token`, then `vca ingest`.\n",
            unsynced.len(),
            unsynced.join(", ")
        ));
    }
    out
}
fn coverage_line(label: &str, r: &RepoCoverage) -> String {
    format!(
        "{:<44} {:>5} {:>6} {:>6} {:>8} {:>8} | {:>7} {:>6} {:>6} {:>4} {:>6} {:>4} {:>7} {:>8} {:>8}\n",
        label,
        r.goals,
        r.goals_landed,
        r.goals_with_pr,
        r.goals_released,
        r.goals_deployed,
        r.commits,
        r.landed,
        r.pr_merged,
        r.pr_open,
        r.pr_closed,
        r.pr_none,
        r.pr_unknown,
        r.released,
        r.deployed
    )
}
fn short_repo(key: &str) -> String {
    let key = key
        .strip_prefix("git:github.com/")
        .or_else(|| key.strip_prefix("git:"))
        .unwrap_or(key);
    let chars: Vec<char> = key.chars().collect();
    if chars.len() > 44 {
        format!("…{}", chars[chars.len() - 43..].iter().collect::<String>())
    } else {
        key.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn run(dir: &Path, args: &[&str]) -> String {
        let output = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args)
            .output()
            .expect("git runs");
        assert!(output.status.success(), "git {args:?}");
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    }

    fn commit(dir: &Path, file: &str, message: &str) -> String {
        std::fs::write(dir.join(file), message).unwrap();
        run(dir, &["add", "."]);
        run(dir, &["commit", "-q", "-m", message]);
        run(dir, &["rev-parse", "HEAD"])
    }

    /// One goal whose session wrote `sha`, stored for `root`.
    fn credit(conn: &Connection, goal: &str, root: &str, sha: &str, landed: bool, task: i64) {
        let session = format!("s{task}");
        conn.execute(
            "INSERT OR IGNORE INTO metadata_sessions (provider, session_id) VALUES ('codex', ?1)",
            [&session],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO derived_task (provider, session_id, task_index, segmentation_source, started_at, completion_source, harness)
             VALUES ('codex', ?1, 0, 'test', '2020-01-01T00:00:00Z', 'none', 'codex')",
            [&session],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO derived_work_member VALUES (?1, 'codex', ?2, 0)",
            params![format!("m{task}"), session],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO derived_work_index_member VALUES (?1, ?2, 'codex', ?3, 0, ?4)",
            params![format!("m{task}"), goal, session, root],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO fact_commit (repo_root, commit_sha, commit_time, subject) VALUES (?1, ?2, '2020-01-02T00:00:00Z', '')",
            params![root, sha],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO fact_commit_session_match (repo_root, commit_sha, provider, session_id, matched_lines)
             VALUES (?1, ?2, 'codex', ?3, 1)",
            params![root, sha, session],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO event_commit_outcome (repo_root, repo_key, commit_sha, commit_time, mainline_reached_at, merged_to_mainline_flag)
             VALUES (?1, 'git:github.com/org/app', ?2, '2020-01-02T00:00:00.000Z', ?3, ?4)",
            params![root, sha, landed.then_some("2020-01-02T00:00:00.000Z"), landed],
        )
        .unwrap();
    }

    #[test]
    fn goal_commits_link_to_their_pr_and_first_release() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let repo = dir.path();
        run(repo, &["init", "-q", "-b", "main"]);
        commit(repo, "a", "start");
        run(repo, &["tag", "v0.1.0"]);
        run(repo, &["checkout", "-q", "-b", "feature"]);
        let feature = commit(repo, "b", "add b");
        run(repo, &["checkout", "-q", "main"]);
        run(
            repo,
            &[
                "merge",
                "-q",
                "--no-ff",
                "-m",
                "Merge pull request #5 from org/feature",
                "feature",
            ],
        );
        let merge = run(repo, &["rev-parse", "HEAD"]);
        run(repo, &["tag", "-a", "v0.2.0", "-m", "v0.2.0"]);
        run(repo, &["checkout", "-q", "-b", "wip"]);
        let wip = commit(repo, "c", "still open");
        let root =
            crate::change_intel::commit_assoc::git_scan::validate_git_repo(repo.to_str().unwrap())?
                .unwrap();

        let conn = Connection::open_in_memory()?;
        crate::db::init_app_schema(&conn)?;
        credit(&conn, "goal-shipped", &root, &feature, true, 1);
        credit(&conn, "goal-open", &root, &wip, false, 2);
        delivery::save_pr(
            &conn,
            &delivery::PullRequest {
                provider: "github".into(),
                repo_key: "git:github.com/org/app".into(),
                number: 5,
                url: "https://github.com/org/app/pull/5".into(),
                state: "merged".into(),
                merged_at: Some("2020-01-03T00:00:00Z".into()),
                merge_sha: Some(merge.clone()),
                commits: vec![feature.clone()],
                ..delivery::PullRequest::default()
            },
        )?;
        // The open PR is only known to the GitHub API.
        conn.execute(
            "INSERT INTO fact_github_pull_request (repo_key, pr_number, state, draft_flag, created_at, html_url)
             VALUES ('git:github.com/org/app', 9, 'open', 0, '2020-01-04T00:00:00Z', 'https://github.com/org/app/pull/9')",
            [],
        )?;
        conn.execute(
            "INSERT INTO fact_github_commit_pr_lookup (repo_key, commit_sha, status, owning_pr_number, last_checked_at)
             VALUES ('git:github.com/org/app', ?1, 'resolved', 9, '2020-01-05T00:00:00Z')",
            [&wip],
        )?;
        save_github_releases(
            &conn,
            "git:github.com/org/app",
            &[crate::github::types::ReleaseRecord {
                tag: "v0.2.0".into(),
                name: Some("Second".into()),
                published_at: Some("2020-01-06T00:00:00Z".into()),
                html_url: Some("https://github.com/org/app/releases/tag/v0.2.0".into()),
                prerelease: false,
            }],
            None,
        )?;

        assert_eq!(refresh(&conn)?, 2);
        let goals = for_goals(&conn)?;
        let shipped = &goals["goal-shipped"];
        assert_eq!(shipped.pr_state, "merged");
        assert_eq!(shipped.prs[0].number, 5);
        // The branch commit is in mainline history itself, so it is its own landing commit.
        assert_eq!(
            shipped.commits[0].landing_sha.as_deref(),
            Some(feature.as_str())
        );
        let release = shipped.first_release.as_ref().expect("released");
        assert_eq!(release.tag, "v0.2.0");
        assert_eq!(release.kind, "github_release");
        assert_eq!(
            shipped.fully_released_at.as_deref(),
            Some("2020-01-06T00:00:00Z")
        );

        let open = &goals["goal-open"];
        assert_eq!(open.pr_state, "open");
        assert_eq!(open.prs[0].source, "github_api");
        assert!(open.first_release.is_none());

        let coverage = coverage(&conn)?;
        assert_eq!(coverage.len(), 1);
        let c = &coverage[0];
        assert_eq!(
            (c.goals, c.goals_landed, c.goals_with_pr, c.goals_released),
            (2, 1, 2, 1)
        );
        assert_eq!((c.pr_merged, c.pr_open, c.released), (1, 1, 1));
        assert!(c.tags_seen);
        assert!(render_coverage(&coverage).contains("org/app"));
        // Rebuilding gives the same rows.
        assert_eq!(refresh(&conn)?, 2);
        assert_eq!(for_goals(&conn)?, goals);
        Ok(())
    }

    #[test]
    fn squash_merge_links_by_mainline_time_and_direct_push_has_no_pr() -> Result<()> {
        let conn = Connection::open_in_memory()?;
        crate::db::init_app_schema(&conn)?;
        credit(&conn, "squashed", "/missing", "aaa", true, 1);
        conn.execute(
            "UPDATE event_commit_outcome SET mainline_reached_at='2020-01-03T10:00:00.000Z' WHERE commit_sha='aaa'",
            [],
        )?;
        credit(&conn, "pushed", "/missing", "bbb", true, 2);
        conn.execute(
            "INSERT INTO fact_github_commit_pr_lookup (repo_key, commit_sha, status, last_checked_at)
             VALUES ('git:github.com/org/app', 'bbb', 'no_pr', '2020-01-05T00:00:00Z')",
            [],
        )?;
        credit(&conn, "unseen", "/missing", "ccc", false, 3);
        delivery::save_pr(
            &conn,
            &delivery::PullRequest {
                provider: "github".into(),
                repo_key: "git:github.com/org/app".into(),
                number: 7,
                url: "https://github.com/org/app/pull/7".into(),
                state: "merged".into(),
                merged_at: Some("2020-01-03T13:00:00+03:00".into()),
                merge_sha: Some("squash".into()),
                commits: vec!["squash".into()],
                ..delivery::PullRequest::default()
            },
        )?;
        refresh(&conn)?;
        let goals = for_goals(&conn)?;
        assert_eq!(goals["squashed"].pr_state, "merged");
        assert_eq!(goals["squashed"].prs[0].source, "mainline_time_match");
        assert_eq!(
            goals["squashed"].commits[0].landing_sha.as_deref(),
            Some("squash")
        );
        assert_eq!(goals["pushed"].pr_state, "none");
        assert!(goals["pushed"].prs.is_empty());
        assert_eq!(goals["unseen"].pr_state, "unknown");
        let c = &coverage(&conn)?[0];
        assert_eq!(
            (c.pr_merged, c.pr_none, c.pr_unknown, c.landed_without_pr),
            (1, 1, 1, 0)
        );
        assert!(!c.tags_seen);
        Ok(())
    }

    #[test]
    fn summary_prefers_open_then_merged_then_closed() {
        let commit = |state: &str| CommitDelivery {
            repo_key: "r".into(),
            commit_sha: state.into(),
            landed: state == "merged",
            landed_at: None,
            landing_sha: None,
            pr_state: state.into(),
            pr: None,
            release: None,
            deployment: None,
        };
        assert_eq!(
            summarize(vec![commit("merged"), commit("draft")]).pr_state,
            "open"
        );
        assert_eq!(
            summarize(vec![commit("closed"), commit("merged")]).pr_state,
            "merged"
        );
        assert_eq!(
            summarize(vec![commit("closed"), commit("unknown")]).pr_state,
            "closed"
        );
        assert_eq!(
            summarize(vec![commit("none"), commit("none")]).pr_state,
            "none"
        );
        assert_eq!(
            summarize(vec![commit("none"), commit("unknown")]).pr_state,
            "unknown"
        );
        // A landed commit without a release keeps the goal from counting as fully released.
        assert_eq!(summarize(vec![commit("merged")]).fully_released_at, None);
    }
}
