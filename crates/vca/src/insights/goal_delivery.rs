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
    /// `tag`, `github_release`, or `main_merge` (a staging→main repository without tags;
    /// `tag` then holds the branch name).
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
    /// Tags on the mainline.
    pub tags_seen: bool,
    /// How releases are read: `tags`, `main_merge` (staging merged into main), or `none`.
    pub release_flow: String,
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
    let repos: HashMap<String, RepoGit> = candidates
        .values()
        .map(|c| c.repo_root.as_str())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter_map(|root| Some((root.to_string(), RepoGit::load(root)?)))
        .collect();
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
        let (pr_state, pr, landing) = if let Some(ApiLookup::Pr(link, merge_commit)) = api {
            // A local merge-subject record names the merge commit; otherwise GitHub's
            // merge_commit_sha does (squash and rebase merges have no merge subject).
            let landing = record_by_number
                .get(&(c.repo_key.as_str(), link.number))
                .and_then(|r| r.merge_sha.clone())
                .or_else(|| merge_commit.clone());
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
        // The landing commit must be in mainline history. The goal commit itself qualifies only
        // when it is; otherwise its PR's merge commit, when that is. A commit that only looks
        // landed (its lines reached main through another commit) or sits on rewritten history
        // gets none, so no backup tag or side branch can claim to have released it.
        let mainline = repos.get(&c.repo_root).filter(|g| g.has_mainline);
        let landing_sha = if !(c.landed || pr_state == "merged") {
            None
        } else if mainline.is_some_and(|g| g.mainline.contains(sha)) {
            Some(sha.clone())
        } else {
            // Without a readable mainline, trust a PR merge commit but never the bare commit.
            landing.filter(|l| mainline.is_none_or(|g| g.mainline.contains(l)))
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

    attach_releases(conn, &candidates, &repos, &mut rows)?;
    attach_cherry_picked(&candidates, &repos, &mut rows);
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
    /// The PR and the commit it put on its base branch, when GitHub reported one.
    Pr(PrLink, Option<String>),
}

fn github_api_prs(conn: &Connection) -> Result<HashMap<(String, String), ApiLookup>> {
    let mut q = conn.prepare(
        "SELECT lu.repo_key, lu.commit_sha, lu.status, pr.pr_number, pr.state, pr.draft_flag,
                pr.html_url, pr.created_at, pr.merged_at, pr.closed_at, pr.merge_commit_sha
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
                let merge_commit = r
                    .get::<_, Option<String>>(10)?
                    .filter(|sha| !sha.is_empty() && merged_at.is_some());
                Some(ApiLookup::Pr(
                    PrLink {
                        number,
                        state: state.into(),
                        url: r.get(6)?,
                        opened_at: r.get(7)?,
                        merged_at,
                        closed_at: r.get(9)?,
                        source: "github_api".into(),
                    },
                    merge_commit,
                ))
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

/// What one clone's history says about releases, read once per refresh.
struct RepoGit {
    /// Every commit reachable from the mainline. Empty when no mainline ref resolves.
    mainline: HashSet<String>,
    has_mainline: bool,
    /// Tags reachable from the mainline, in creation order. Tags on rewritten or side
    /// history (backups, experiments) are left out.
    tags: Vec<Tag>,
    /// Repositories that release by merging (or cherry-picking) `staging` into `main`.
    main_merge: Option<MainMerge>,
}

/// How a staging→main repository's `main` branch was built.
struct MainMerge {
    /// Branch name, e.g. `main`.
    branch: String,
    main_ref: &'static str,
    /// Each commit on main and when it reached main (its first-parent commit's committer date).
    reached: HashMap<String, String>,
    /// Main commits by the PR number at the end of their subject (`… (#123)`), the earliest
    /// to reach main per number. A release bot that cherry-picks keeps these subjects.
    by_pr: HashMap<i64, String>,
}

impl RepoGit {
    fn load(root: &str) -> Option<Self> {
        if !crate::path_utils::on_disk(std::path::Path::new(root)).exists() {
            return None;
        }
        git(root, &["rev-parse", "--git-dir"])?;
        let mainline_ref = crate::analytics::resolve_mainline_ref(root).ok().flatten();
        let mainline: HashSet<String> = mainline_ref
            .as_deref()
            .and_then(|r| git(root, &["rev-list", r]))
            .map(|out| out.lines().map(str::to_string).collect())
            .unwrap_or_default();
        let tags = mainline_ref
            .as_deref()
            .map(|r| tags(root, r))
            .unwrap_or_default();
        Some(Self {
            has_mainline: !mainline.is_empty(),
            mainline,
            tags,
            main_merge: staging_flow(root),
        })
    }
}

fn ref_exists(root: &str, name: &str) -> bool {
    git(
        root,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{name}^{{commit}}"),
        ],
    )
    .is_some()
}

/// For a repository with both a `staging` and a `main` (or `master`) branch, each commit on
/// main with the time it reached main. `None` for any other branch layout.
fn staging_flow(root: &str) -> Option<MainMerge> {
    let main = staging_main_refs(root)?;
    let mut parents: HashMap<String, Vec<String>> = HashMap::new();
    for line in git(root, &["rev-list", "--parents", main])?.lines() {
        let mut it = line.split(' ').map(str::to_string);
        if let Some(sha) = it.next() {
            parents.insert(sha, it.collect());
        }
    }
    let first_parent = git(root, &["log", "--first-parent", "--format=%H%x00%cI", main])?;
    let mut reached: HashMap<String, String> = HashMap::new();
    // Oldest first: each first-parent commit claims the commits it brought into main.
    for line in first_parent.lines().rev() {
        let Some((sha, at)) = line.split_once('\0') else {
            continue;
        };
        let mut stack = vec![sha.to_string()];
        while let Some(x) = stack.pop() {
            if reached.contains_key(&x) {
                continue;
            }
            if let Some(ps) = parents.get(&x) {
                stack.extend(ps.iter().cloned());
            }
            reached.insert(x, at.to_string());
        }
    }
    let pr_subject = regex::Regex::new(r"\(#(\d+)\)\s*$").expect("valid regex");
    let mut by_pr: HashMap<i64, String> = HashMap::new();
    for line in git(root, &["log", "--format=%H%x00%s", main])?.lines() {
        let Some((sha, subject)) = line.split_once('\0') else {
            continue;
        };
        let Some(number) = pr_subject
            .captures(subject)
            .and_then(|c| c[1].parse::<i64>().ok())
        else {
            continue;
        };
        let at = |s: &str| reached.get(s).and_then(|t| parse_ts(t));
        let earlier = by_pr.get(&number).is_none_or(|known| at(sha) < at(known));
        if earlier {
            by_pr.insert(number, sha.to_string());
        }
    }
    Some(MainMerge {
        branch: main.rsplit('/').next().unwrap_or(main).to_string(),
        main_ref: main,
        reached,
        by_pr,
    })
}

/// `git patch-id --stable` of the diffs `git <args>` prints: patch id → commit.
fn patch_ids(root: &str, args: &[&str]) -> HashMap<String, String> {
    use std::process::Stdio;
    let dir = crate::path_utils::on_disk_str(root);
    let Ok(mut source) = Command::new("git")
        .arg("-C")
        .arg(&dir)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    else {
        return HashMap::new();
    };
    let Some(diffs) = source.stdout.take() else {
        return HashMap::new();
    };
    let out = Command::new("git")
        .arg("-C")
        .arg(&dir)
        .args(["patch-id", "--stable"])
        .stdin(diffs)
        .stderr(Stdio::null())
        .output();
    let _ = source.wait();
    let Ok(out) = out else {
        return HashMap::new();
    };
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| {
            let (patch, sha) = line.split_once(' ')?;
            Some((patch.to_string(), sha.trim().to_string()))
        })
        .collect()
}

/// Goal commits that reached `main` as a copy (a release bot's cherry-pick has a new SHA):
/// matched to the main commit carrying their PR number in its subject, or else to the main
/// commit with the same patch id. The copy reaching main is the release (`main_merge`).
fn attach_cherry_picked(
    candidates: &BTreeMap<String, Candidate>,
    repos: &HashMap<String, RepoGit>,
    rows: &mut [CommitDelivery],
) {
    let mut by_root: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (index, row) in rows.iter().enumerate() {
        if row.release.is_none() {
            by_root
                .entry(candidates[&row.commit_sha].repo_root.clone())
                .or_default()
                .push(index);
        }
    }
    for (root, indexes) in by_root {
        let Some(repo) = repos.get(&root).filter(|r| r.tags.is_empty()) else {
            continue;
        };
        let Some(main) = &repo.main_merge else {
            continue;
        };
        let release = |sha: &str| {
            main.reached.get(sha).map(|at| ReleaseLink {
                tag: main.branch.clone(),
                kind: "main_merge".into(),
                at: Some(at.clone()),
                url: None,
            })
        };
        let mut unmatched = vec![];
        for index in indexes {
            let row = &mut rows[index];
            let merged = row.landed || row.pr_state == "merged";
            let copy = row
                .pr
                .as_ref()
                .filter(|_| merged)
                .and_then(|pr| main.by_pr.get(&pr.number));
            match copy.and_then(|sha| release(sha)) {
                Some(link) => row.release = Some(link),
                None => unmatched.push(index),
            }
        }
        if unmatched.is_empty() {
            continue;
        }
        // Patch ids of main's own commits since a day before the oldest unmatched goal commit.
        let since = unmatched
            .iter()
            .filter_map(|i| candidates[&rows[*i].commit_sha].committed_at.as_deref())
            .filter_map(parse_ts)
            .min()
            .and_then(|ms| chrono::DateTime::<Utc>::from_timestamp_millis(ms - 86_400_000))
            .map(|t| format!("--since={}", t.to_rfc3339()));
        let mut args = vec!["log", "--no-merges", "--no-color", "-p", main.main_ref];
        if let Some(since) = since.as_deref() {
            args.push(since);
        }
        let on_main = patch_ids(&root, &args);
        if on_main.is_empty() {
            continue;
        }
        let shas: Vec<String> = unmatched
            .iter()
            .map(|i| rows[*i].commit_sha.clone())
            .collect();
        let mut goal_patches: HashMap<String, String> = HashMap::new();
        for chunk in shas.chunks(200) {
            let mut args = vec!["show", "--no-color", "-p"];
            args.extend(chunk.iter().map(String::as_str));
            for (patch, sha) in patch_ids(&root, &args) {
                goal_patches.insert(sha, patch);
            }
        }
        for index in unmatched {
            let row = &mut rows[index];
            if let Some(link) = goal_patches
                .get(&row.commit_sha)
                .and_then(|patch| on_main.get(patch))
                .and_then(|sha| release(sha))
            {
                row.release = Some(link);
            }
        }
    }
}

/// The `main` (or `master`) ref of a repository that also has a `staging` branch.
fn staging_main_refs(root: &str) -> Option<&'static str> {
    ["refs/remotes/origin/staging", "refs/heads/staging"]
        .iter()
        .find(|r| ref_exists(root, r))?;
    [
        "refs/remotes/origin/main",
        "refs/heads/main",
        "refs/remotes/origin/master",
        "refs/heads/master",
    ]
    .into_iter()
    .find(|r| ref_exists(root, r))
}

/// Tags reachable from `mainline`, in creation order. Lightweight tags take their commit's date.
fn tags(repo_root: &str, mainline: &str) -> Vec<Tag> {
    let Some(out) = git(
        repo_root,
        &[
            "for-each-ref",
            "--sort=creatordate",
            &format!("--merged={mainline}"),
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
    tags: &[Tag],
    targets: &HashSet<String>,
    since: Option<i64>,
) -> HashMap<String, usize> {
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

/// Releases come from tags on the mainline (named a `github_release` when GitHub published
/// one for the tag). A repository without such a tag that ships by merging `staging` into
/// `main` counts reaching `main` as the release (`main_merge`).
fn attach_releases(
    conn: &Connection,
    candidates: &BTreeMap<String, Candidate>,
    repos: &HashMap<String, RepoGit>,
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
    let mut by_root: BTreeMap<&str, (String, HashSet<String>, Option<i64>)> = BTreeMap::new();
    for row in rows.iter() {
        let Some(landing) = &row.landing_sha else {
            continue;
        };
        let c = &candidates[&row.commit_sha];
        let entry = by_root
            .entry(c.repo_root.as_str())
            .or_insert_with(|| (row.repo_key.clone(), HashSet::new(), None));
        entry.1.insert(landing.clone());
        let at = c.committed_at.as_deref().and_then(parse_ts);
        entry.2 = match (entry.2, at) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
    let mut first: HashMap<(String, String), ReleaseLink> = HashMap::new();
    for (root, (repo_key, targets, since)) in by_root {
        let Some(repo) = repos.get(root) else {
            continue;
        };
        for (sha, index) in first_tags(root, &repo.tags, &targets, since) {
            let tag = &repo.tags[index];
            let link = match github.get(&(repo_key.clone(), tag.name.clone())) {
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
        if repo.tags.is_empty()
            && let Some(main) = &repo.main_merge
        {
            for sha in &targets {
                if let Some(at) = main.reached.get(sha) {
                    first.insert(
                        (root.to_string(), sha.clone()),
                        ReleaseLink {
                            tag: main.branch.clone(),
                            kind: "main_merge".into(),
                            at: Some(at.clone()),
                            url: None,
                        },
                    );
                }
            }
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
            let on_disk = crate::path_utils::on_disk(std::path::Path::new(&root)).exists();
            let mainline = on_disk
                .then(|| crate::analytics::resolve_mainline_ref(&root).ok().flatten())
                .flatten();
            c.tags_seen = mainline.is_some_and(|m| !tags(&root, &m).is_empty());
            c.release_flow = if c.tags_seen {
                "tags"
            } else if on_disk && staging_main_refs(&root).is_some() {
                "main_merge"
            } else {
                "none"
            }
            .into();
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
        .filter(|r| r.goals > 0 && r.release_flow == "none")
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
            "  No tags on the mainline and no staging branch in the local clone, so no releases ({}): {}\n",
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

    fn root_of(repo: &Path) -> String {
        crate::change_intel::commit_assoc::git_scan::validate_git_repo(repo.to_str().unwrap())
            .unwrap()
            .unwrap()
    }

    #[test]
    fn rebase_merge_lands_through_the_api_merge_commit_and_off_mainline_commits_get_no_release()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let repo = dir.path();
        run(repo, &["init", "-q", "-b", "main"]);
        commit(repo, "a", "start");
        run(repo, &["checkout", "-q", "-b", "feature"]);
        let original = commit(repo, "b", "add b");
        // GitHub's rebase merge writes a new commit on main for the branch commit.
        run(repo, &["checkout", "-q", "main"]);
        commit(repo, "z", "main moves on");
        run(repo, &["cherry-pick", &original]);
        let rebased = run(repo, &["rev-parse", "HEAD"]);
        run(repo, &["tag", "v1.0.0"]);
        // A backup tag on rewritten history that never reached main.
        run(repo, &["checkout", "-q", "-b", "rewrite", "HEAD~1"]);
        let stray = commit(repo, "c", "rewritten history");
        run(repo, &["tag", "backup-before-rewrite"]);
        run(repo, &["checkout", "-q", "main"]);
        let root = root_of(repo);

        let conn = Connection::open_in_memory()?;
        crate::db::init_app_schema(&conn)?;
        credit(&conn, "rebased", &root, &original, true, 1);
        // Content matching can mark a commit landed that is not in mainline history.
        credit(&conn, "stray", &root, &stray, true, 2);
        conn.execute(
            "INSERT INTO fact_github_pull_request (repo_key, pr_number, state, draft_flag, merged_at, merge_commit_sha)
             VALUES ('git:github.com/org/app', 3, 'closed', 0, '2020-01-03T00:00:00Z', ?1)",
            [&rebased],
        )?;
        conn.execute(
            "INSERT INTO fact_github_commit_pr_lookup (repo_key, commit_sha, status, owning_pr_number, last_checked_at)
             VALUES ('git:github.com/org/app', ?1, 'resolved', 3, '2020-01-05T00:00:00Z')",
            [&original],
        )?;
        conn.execute(
            "UPDATE event_commit_outcome SET mainline_reached_at = '2020-01-03T00:00:00.000Z' WHERE commit_sha = ?1",
            [&original],
        )?;

        refresh(&conn)?;
        let goals = for_goals(&conn)?;
        let rebased_goal = &goals["rebased"].commits[0];
        assert_eq!(rebased_goal.pr_state, "merged");
        assert_eq!(rebased_goal.landing_sha.as_deref(), Some(rebased.as_str()));
        assert_eq!(
            rebased_goal.release.as_ref().map(|r| r.tag.as_str()),
            Some("v1.0.0")
        );

        let stray_goal = &goals["stray"].commits[0];
        assert_eq!(stray_goal.landing_sha, None);
        assert_eq!(stray_goal.release, None);
        Ok(())
    }

    #[test]
    fn staging_repo_without_tags_releases_when_staging_reaches_main() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let repo = dir.path();
        run(repo, &["init", "-q", "-b", "main"]);
        commit(repo, "a", "start");
        run(repo, &["checkout", "-q", "-b", "staging"]);
        let shipped = commit(repo, "b", "shipped change");
        run(repo, &["checkout", "-q", "main"]);
        run(
            repo,
            &["merge", "-q", "--no-ff", "-m", "release staging", "staging"],
        );
        let release_at = run(repo, &["log", "-1", "--format=%cI"]);
        run(repo, &["checkout", "-q", "staging"]);
        let waiting = commit(repo, "c", "only on staging");
        run(repo, &["checkout", "-q", "main"]);
        let root = root_of(repo);

        let conn = Connection::open_in_memory()?;
        crate::db::init_app_schema(&conn)?;
        credit(&conn, "shipped", &root, &shipped, true, 1);
        credit(&conn, "waiting", &root, &waiting, false, 2);

        refresh(&conn)?;
        let goals = for_goals(&conn)?;
        let release = goals["shipped"].first_release.as_ref().expect("released");
        assert_eq!(release.kind, "main_merge");
        assert_eq!(release.tag, "main");
        assert_eq!(release.at.as_deref(), Some(release_at.as_str()));
        assert!(goals["waiting"].first_release.is_none());

        let c = &coverage(&conn)?[0];
        assert!(!c.tags_seen);
        assert_eq!(c.release_flow, "main_merge");
        assert_eq!(c.released, 1);
        assert!(!render_coverage(&coverage(&conn)?).contains("so no releases"));
        Ok(())
    }

    #[test]
    fn release_bot_cherry_picks_count_as_main_merge_by_pr_number_or_patch_id() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let repo = dir.path();
        run(repo, &["init", "-q", "-b", "main"]);
        commit(repo, "a", "start");
        run(repo, &["checkout", "-q", "-b", "staging"]);
        let by_number = commit(repo, "b", "add b");
        let by_patch = commit(repo, "c", "add c");
        let waiting = commit(repo, "d", "add d");
        // The release bot copies two commits onto main; the copies get new SHAs.
        run(repo, &["checkout", "-q", "main"]);
        commit(repo, "z", "main moves on");
        run(repo, &["cherry-pick", "-n", &by_number]);
        run(repo, &["commit", "-q", "-m", "release: add b (#12)"]);
        let number_copy_at = run(repo, &["log", "-1", "--format=%cI"]);
        run(repo, &["cherry-pick", &by_patch]);
        let patch_copy_at = run(repo, &["log", "-1", "--format=%cI"]);
        let root = root_of(repo);

        let conn = Connection::open_in_memory()?;
        crate::db::init_app_schema(&conn)?;
        credit(&conn, "number", &root, &by_number, false, 1);
        credit(&conn, "patch", &root, &by_patch, true, 2);
        credit(&conn, "waiting", &root, &waiting, false, 3);
        conn.execute(
            "INSERT INTO fact_github_pull_request (repo_key, pr_number, state, draft_flag, merged_at)
             VALUES ('git:github.com/org/app', 12, 'closed', 0, '2020-01-03T00:00:00Z')",
            [],
        )?;
        conn.execute(
            "INSERT INTO fact_github_commit_pr_lookup (repo_key, commit_sha, status, owning_pr_number, last_checked_at)
             VALUES ('git:github.com/org/app', ?1, 'resolved', 12, '2020-01-05T00:00:00Z')",
            [&by_number],
        )?;

        refresh(&conn)?;
        let goals = for_goals(&conn)?;
        let number = goals["number"].first_release.as_ref().expect("released");
        assert_eq!(
            (number.kind.as_str(), number.tag.as_str()),
            ("main_merge", "main")
        );
        assert_eq!(number.at.as_deref(), Some(number_copy_at.as_str()));
        let patch = goals["patch"].first_release.as_ref().expect("released");
        assert_eq!(patch.kind, "main_merge");
        assert_eq!(patch.at.as_deref(), Some(patch_copy_at.as_str()));
        assert!(goals["waiting"].first_release.is_none());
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
