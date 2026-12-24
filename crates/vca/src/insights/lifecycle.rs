//! One record per goal, from its first prompt to 30 days after its code landed.
//!
//! The problem this solves: a goal's cost (`vca work`), its outcome (the goal
//! checker), its commits and PRs (`vca delivery`), and what happened to its
//! code afterwards (`vca quality`, `vca rework`) were all recorded, but never
//! joined per goal. So "what did this goal cost, and did its code survive?"
//! had no answer. This module joins them. It reads only local tables. PR,
//! release and deployment data come from `goal_delivery`, rebuilt from local
//! git first unless the caller asks not to.
use super::delivery::gap;
use super::goal_delivery::GoalDelivery;
use super::structure::parse_ts;
use super::work::WorkItem;
use anyhow::Result;
use rusqlite::Connection;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

const DAY_MS: i64 = 86_400_000;
/// Survival is judged over this many days after the code landed.
pub const SURVIVAL_DAYS: i64 = 30;

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct GoalLifecycle {
    pub goal_id: String,
    pub title: String,
    pub repo: Option<String>,
    pub work_kind: String,
    pub intent: String,
    /// The goal state from `vca work` (completed, partial, blocked, abandoned, open, unobserved).
    pub state: String,
    /// done_verified | done_unverified | partial | abandoned | blocked | unknown
    pub outcome: String,
    /// The task outcome label the outcome came from, e.g. `completed_verified`.
    pub outcome_label: Option<String>,
    /// completion (a supported completion time) | jev (the goal checker) |
    /// override (you) | heuristic (local rules) | none
    pub outcome_source: String,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    /// Harnesses used (claude, codex, cursor, opencode…).
    pub tools: Vec<String>,
    pub models: Vec<String>,
    /// The tool and model with the most cost (tokens when unpriced); used for grouping.
    pub primary_tool: Option<String>,
    pub primary_model: Option<String>,
    pub tokens: i64,
    pub cost_usd: Option<f64>,
    /// Cost of usage up to the completion; `None` when the goal has no completion time.
    pub cost_to_completion_usd: Option<f64>,
    pub commits: usize,
    pub landed_commits: usize,
    pub reverted_commits: usize,
    pub first_committed_at: Option<String>,
    pub landed_at: Option<String>,
    pub pull_requests: Vec<PullRequestRef>,
    /// Commits whose PR is known: a PR was found, or GitHub confirmed there is none.
    pub pr_lookups: usize,
    pub released: Option<Release>,
    pub survival: Survival,
    /// The 30-day verdict once 30 days have passed, until then the 7-day one.
    /// `None` when it cannot be judged yet (no code, too recent, outcome unknown).
    pub survived: Option<bool>,
    pub survival_reason: String,
    /// Survived the first 7 days after landing; `None` until 7 days have passed.
    pub survived_7d: Option<bool>,
    /// Survived the first 30 days after landing; `None` until 30 days have passed.
    pub survived_30d: Option<bool>,
    /// How long each stage from first prompt to release took.
    pub cycle: CycleTime,
}

/// Stage durations in minutes. A delivery stage is `None` when either end is
/// missing or the end comes before the start (clock skew, or a commit made
/// before the goal was done); a duration is never negative.
///
/// The work stage and the PR stages reuse the definitions `vca trends` uses
/// (`trends::cycle_minutes`, `trends::active_minutes`, `delivery::pr_lead_minutes`,
/// `delivery::deployment_lag_minutes`), so the two commands agree.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct CycleTime {
    /// First prompt to the goal's supported completion (wall time), as
    /// `vca trends` measures goal cycle time.
    pub work_minutes: Option<f64>,
    /// Agent activity up to that completion, without idle gaps over 30 minutes.
    pub work_active_minutes: Option<f64>,
    /// Done (or the first prompt when there is no completion) to the first
    /// commit; 0 when the first commit came before done. Done is the same
    /// completion the work stage ends at.
    pub to_commit_minutes: Option<f64>,
    /// First commit to the goal's first PR being opened.
    pub time_to_pr_minutes: Option<f64>,
    /// That PR opened to merged.
    pub pr_lead_minutes: Option<f64>,
    /// That PR merged to its first successful deployment.
    pub deployment_lag_minutes: Option<f64>,
    /// First commit to landed on the mainline: review and merge wait.
    pub to_land_minutes: Option<f64>,
    /// Landed to the first release or deployment.
    pub to_release_minutes: Option<f64>,
    /// First prompt to the first successful deployment of one of its PRs.
    pub delivery_lead_minutes: Option<f64>,
    /// Where the PR stages came from: `pr_link` (the PR evidence `vca trends`
    /// reads) or `commit_lookup` (the PR found for the goal's commits, used
    /// when there is no PR evidence).
    pub pr_source: Option<String>,
    /// First prompt to release, or to landing when there is no release.
    pub total_minutes: Option<f64>,
    /// `released` or `landed`: which end `total_minutes` used.
    pub total_end: Option<String>,
}

/// The commit, landing and release stages from the record's timestamps (ms).
/// The work and PR stages are filled by `goal_cycle`.
pub fn cycle_time(
    started: Option<i64>,
    completed: Option<i64>,
    first_committed: Option<i64>,
    landed: Option<i64>,
    released: Option<i64>,
) -> CycleTime {
    let (total_minutes, total_end) = match gap(started, released) {
        Some(m) => (Some(m), Some("released".to_string())),
        None => match gap(started, landed) {
            Some(m) => (Some(m), Some("landed".to_string())),
            None => (None, None),
        },
    };
    CycleTime {
        to_commit_minutes: match (completed, first_committed) {
            // Agents commit mid-work: a commit before done is no wait, so 0
            // (still `None` when the commit predates the first prompt).
            (Some(done), Some(commit)) if commit < done => gap(started, Some(commit)).map(|_| 0.0),
            _ => gap(completed.or(started), first_committed),
        },
        to_land_minutes: gap(first_committed, landed),
        to_release_minutes: gap(landed, released),
        total_minutes,
        total_end,
        ..CycleTime::default()
    }
}

/// Every stage for one goal: `cycle_time`, plus the work stage as `vca trends`
/// measures it and the PR stages of the goal's first-opened PR.
pub fn goal_cycle(
    w: &WorkItem,
    delivery: Option<&GoalDelivery>,
    now_ms: i64,
    first_committed: Option<i64>,
    landed: Option<i64>,
    released: Option<i64>,
) -> CycleTime {
    use super::delivery as pr;
    // One done time for every stage: the completion the work stage ends at.
    let done = super::trends::completed_at(w, now_ms);
    let mut c = cycle_time(
        w.started_at,
        done.map(|d| d.at),
        first_committed,
        landed,
        released,
    );
    if let Some(done) = done {
        c.work_minutes = super::trends::cycle_minutes(w, done);
        c.work_active_minutes = c
            .work_minutes
            .map(|_| super::trends::active_minutes(w, done));
    }
    let ts = |v: Option<&str>| v.and_then(parse_ts);
    let opened = |e: &&pr::PrEvidence| ts(e.pr.created_at.as_deref());
    let evidence = w
        .pull_requests
        .iter()
        .filter(|e| opened(e).is_some())
        .min_by_key(|e| (opened(e), e.pr.id.clone()));
    let deployed = w
        .pull_requests
        .iter()
        .filter_map(|e| ts(e.deployed_at.as_deref()))
        .min()
        .or_else(|| delivery.and_then(|d| ts(d.first_deployed_at.as_deref())));
    if let Some(first) = evidence {
        c.pr_source = Some("pr_link".into());
        c.time_to_pr_minutes = first_committed.and_then(|at| pr::time_to_pr_minutes(at, first));
        c.pr_lead_minutes = pr::pr_lead_minutes(first);
        c.deployment_lag_minutes = pr::deployment_lag_minutes(first);
    } else if let Some(link) = delivery.and_then(|d| {
        d.prs
            .iter()
            .filter(|p| ts(p.opened_at.as_deref()).is_some())
            .min_by_key(|p| (ts(p.opened_at.as_deref()), p.number))
    }) {
        // Same rules as the PR evidence, from the PR found for the goal's commits.
        let (opened, merged) = (ts(link.opened_at.as_deref()), ts(link.merged_at.as_deref()));
        c.pr_source = Some("commit_lookup".into());
        c.time_to_pr_minutes = pr::gap(first_committed, opened);
        c.pr_lead_minutes = pr::gap(opened, merged);
        c.deployment_lag_minutes = pr::gap(merged, deployed);
    }
    c.delivery_lead_minutes = gap(w.started_at, deployed);
    c
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct PullRequestRef {
    pub repo_key: Option<String>,
    pub number: i64,
    pub merged: bool,
    pub merged_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Release {
    pub at: Option<String>,
    /// `tag:<name>`, `release:<tag>` (a GitHub release), `main_merge:<branch>`
    /// (staging merged into main in a repository without tags) or `deploy:<id>`.
    pub via: String,
}

#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct Survival {
    /// Whole days from landing to now.
    pub days_since_landed: Option<i64>,
    /// Ever reverted (the `vca quality` flag), and reverted within 7 and 30 days of landing.
    pub reverted: bool,
    pub reverted_7d: usize,
    pub reverted_30d: usize,
    /// Later AI tasks in other goals that changed this goal's AI-written lines
    /// after it landed.
    pub ai_rework_7d: usize,
    pub ai_rework_30d: usize,
    /// Of those, the ones labeled a defect correction.
    pub defect_rework_7d: usize,
    pub defect_rework_30d: usize,
    /// Fix-like commits from outside this goal that touched its lines after
    /// they landed (`vca quality` bug signal).
    pub bug_fix_7d: usize,
    pub bug_fix_30d: usize,
    /// AI-added lines that reached the mainline, and how many of them any
    /// later commit (AI or human) removed within the churn window.
    pub ai_lines_landed: i64,
    pub ai_lines_removed: i64,
    pub churn_window_days: Option<i64>,
}

/// Per-commit facts, merged over every clone that stored the commit.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CommitFacts {
    pub repo_root: String,
    pub committed_at: Option<i64>,
    pub landed_at: Option<i64>,
    pub reverted: bool,
    /// When the revert was committed; `None` for data ingested before it was recorded.
    pub reverted_at: Option<i64>,
    /// The first later fix-like commit touching this commit's lines, and when.
    pub first_bug_fix: Option<(String, Option<i64>)>,
    pub ai_lines_landed: i64,
    pub ai_lines_removed: i64,
    pub churn_window_days: Option<i64>,
}

/// Everything the records are built from, loaded once.
#[derive(Debug, Clone, Default)]
pub struct Facts {
    pub commits: BTreeMap<String, CommitFacts>,
    /// PR, release and deployment per goal id, from `goal_delivery::for_goals`.
    pub delivery: BTreeMap<String, GoalDelivery>,
}

pub struct Options {
    pub now_ms: i64,
    /// Rebuild the goal PR, release and deployment links from local git before
    /// reading them. When off, the links from the last ingest are used.
    pub refresh_delivery: bool,
}

pub fn load_facts(conn: &Connection, refresh_delivery: bool) -> Result<Facts> {
    let mut facts = Facts::default();
    let mut q = conn.prepare(
        "SELECT o.commit_sha, MIN(o.repo_root), MIN(o.commit_time),
                MIN(CASE WHEN o.merged_to_mainline_flag = 1 THEN COALESCE(o.mainline_reached_at, o.commit_time) END),
                MAX(o.reverted_later_flag),
                (SELECT b.first_bug_signal_commit_sha FROM event_commit_bug_signal b
                  WHERE b.commit_sha = o.commit_sha AND b.bug_after_merge_flag = 1
                  ORDER BY b.first_bug_signal_commit_time LIMIT 1),
                (SELECT b.first_bug_signal_commit_time FROM event_commit_bug_signal b
                  WHERE b.commit_sha = o.commit_sha AND b.bug_after_merge_flag = 1
                  ORDER BY b.first_bug_signal_commit_time LIMIT 1),
                (SELECT MAX(c.ai_added_lines_reaching_mainline) FROM event_commit_churn c WHERE c.commit_sha = o.commit_sha),
                (SELECT MAX(c.ai_added_lines_removed_within_window) FROM event_commit_churn c WHERE c.commit_sha = o.commit_sha),
                (SELECT MAX(c.churn_window_days) FROM event_commit_churn c WHERE c.commit_sha = o.commit_sha),
                MIN(o.reverted_at)
         FROM event_commit_outcome o GROUP BY o.commit_sha",
    )?;
    let rows = q.query_map([], |r| {
        let ts = |v: Option<String>| v.as_deref().and_then(parse_ts);
        Ok((
            r.get::<_, String>(0)?,
            CommitFacts {
                repo_root: r.get(1)?,
                committed_at: ts(r.get(2)?),
                landed_at: ts(r.get(3)?),
                reverted: r.get::<_, i64>(4)? != 0,
                first_bug_fix: {
                    let at = ts(r.get(6)?);
                    r.get::<_, Option<String>>(5)?.map(|sha| (sha, at))
                },
                ai_lines_landed: r.get::<_, Option<i64>>(7)?.unwrap_or(0),
                ai_lines_removed: r.get::<_, Option<i64>>(8)?.unwrap_or(0),
                churn_window_days: r.get(9)?,
                reverted_at: ts(r.get(10)?),
            },
        ))
    })?;
    for row in rows {
        let (sha, commit) = row?;
        facts.commits.insert(sha, commit);
    }
    if refresh_delivery {
        super::goal_delivery::refresh(conn)?;
    }
    facts.delivery = super::goal_delivery::for_goals(conn)?;
    Ok(facts)
}

fn rfc3339(ms: Option<i64>) -> Option<String> {
    ms.and_then(chrono::DateTime::from_timestamp_millis)
        .map(|t| t.to_rfc3339())
}

/// The goal's outcome, rolled up from its latest task: a supported completion
/// first, then that task's outcome label from the checker, you, or the heuristic.
pub fn outcome(w: &WorkItem) -> (String, Option<String>, String) {
    let last = w.members.last().map(|m| &m.task);
    let label = last.and_then(|t| t.outcome.clone());
    if w.state == "unobserved" {
        return ("unknown".into(), label, "none".into());
    }
    if w.completed_at.is_some() {
        let outcome = if w.verified {
            "done_verified"
        } else {
            "done_unverified"
        };
        return (outcome.into(), label, "completion".into());
    }
    let source = last
        .and_then(|t| t.outcome_source.clone())
        .unwrap_or_else(|| "none".into());
    let outcome = match label.as_deref() {
        Some("completed_verified") => "done_verified",
        Some("completed_unverified" | "answered") => "done_unverified",
        Some("partial" | "stalled") => "partial",
        Some("abandoned_redirected") => "abandoned",
        Some("blocked_external") => "blocked",
        _ => "unknown",
    };
    (outcome.into(), label, source)
}

pub fn is_done(outcome: &str) -> bool {
    matches!(outcome, "done_verified" | "done_unverified")
}

fn primary<'a>(rows: impl Iterator<Item = (&'a str, f64, i64)>) -> Option<String> {
    let mut totals: BTreeMap<&str, (f64, i64)> = BTreeMap::new();
    for (key, cost, tokens) in rows {
        let entry = totals.entry(key).or_default();
        entry.0 += cost;
        entry.1 += tokens;
    }
    totals
        .into_iter()
        .max_by(|a, b| {
            a.1.0
                .partial_cmp(&b.1.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(a.1.1.cmp(&b.1.1))
                .then(b.0.cmp(a.0))
        })
        .map(|(key, _)| key.to_string())
}

pub fn build(w: &WorkItem, facts: &Facts, opts: &Options) -> GoalLifecycle {
    let (outcome, outcome_label, outcome_source) = outcome(w);
    // The same commits `vca work` counts for this goal.
    let shas: BTreeSet<&String> = w.code.shas.iter().collect();
    let commits: Vec<&CommitFacts> = shas.iter().filter_map(|s| facts.commits.get(*s)).collect();

    let tools: BTreeSet<String> = w.members.iter().map(|m| m.task.provider.clone()).collect();
    let models: BTreeSet<String> = w.usage.iter().filter_map(|u| u.model.clone()).collect();
    let primary_tool = primary(w.usage.iter().map(|u| {
        (
            u.provider.as_str(),
            u.api_equivalent_cost.unwrap_or(0.0),
            u.tokens.total,
        )
    }))
    .or_else(|| w.members.first().map(|m| m.task.provider.clone()));
    let primary_model = primary(w.usage.iter().filter_map(|u| {
        Some((
            u.model.as_deref()?,
            u.api_equivalent_cost.unwrap_or(0.0),
            u.tokens.total,
        ))
    }));

    // Cost to completion: usage up to the supported completion, or else the
    // end of the latest task when the goal is done.
    let done_at = w.completed_at.or_else(|| {
        is_done(&outcome)
            .then(|| {
                w.members
                    .last()?
                    .task
                    .completed_at
                    .as_deref()
                    .and_then(parse_ts)
            })
            .flatten()
    });
    let cost_to_completion_usd = done_at.and_then(|at| {
        let mut total: Option<f64> = None;
        for u in w.usage.iter().filter(|u| u.ts.is_none_or(|ts| ts <= at)) {
            if let Some(cost) = u.api_equivalent_cost {
                total = Some(total.unwrap_or(0.0) + cost);
            }
        }
        total
    });

    let first_committed_at = commits.iter().filter_map(|c| c.committed_at).min();
    let landed: Vec<&&CommitFacts> = commits.iter().filter(|c| c.landed_at.is_some()).collect();
    let landed_at = landed.iter().filter_map(|c| c.landed_at).max();
    let reverted_commits = commits.iter().filter(|c| c.reverted).count();

    let delivery = facts.delivery.get(&w.id);
    let delivered = delivery.map(|d| d.commits.as_slice()).unwrap_or_default();
    let mut pull_requests: BTreeSet<PullRequestRef> = delivered
        .iter()
        .filter_map(|c| {
            let pr = c.pr.as_ref()?;
            Some(PullRequestRef {
                repo_key: Some(c.repo_key.clone()),
                number: pr.number,
                merged: pr.state == "merged",
                merged_at: pr.merged_at.clone(),
            })
        })
        .collect();
    for e in &w.pull_requests {
        pull_requests.insert(PullRequestRef {
            repo_key: Some(e.pr.repo_key.clone()),
            number: e.pr.number,
            merged: e.pr.state == "merged" || e.pr.merged_at.is_some(),
            merged_at: e.pr.merged_at.clone(),
        });
    }
    // One PR found by both the commit lookup and a PR link counts once.
    let mut seen = BTreeSet::new();
    let pull_requests: Vec<PullRequestRef> = pull_requests
        .into_iter()
        .rev()
        .filter(|p| seen.insert((p.repo_key.clone(), p.number)))
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();

    let tag_release = delivered
        .iter()
        .filter_map(|c| c.release.as_ref())
        .map(|r| {
            let kind = match r.kind.as_str() {
                "github_release" => "release",
                "main_merge" => "main_merge",
                _ => "tag",
            };
            (
                r.at.as_deref().and_then(parse_ts),
                format!("{kind}:{}", r.tag),
            )
        })
        .min_by_key(|(at, _)| at.unwrap_or(i64::MAX));
    // Deployments matched to the goal's commits, and those recorded on its linked PRs.
    let deploy_release = delivered
        .iter()
        .filter_map(|c| c.deployment.as_ref())
        .map(|d| (parse_ts(&d.at), format!("deploy:{}", d.id)))
        .chain(
            w.pull_requests
                .iter()
                .flat_map(|e| e.deployments.iter())
                .filter(|d| d.status == "success" && d.rollback_of.is_none())
                .map(|d| (parse_ts(&d.occurred_at), format!("deploy:{}", d.id))),
        )
        .min_by_key(|(at, _)| at.unwrap_or(i64::MAX));
    let released = [tag_release, deploy_release]
        .into_iter()
        .flatten()
        .min_by_key(|(at, _)| at.unwrap_or(i64::MAX))
        .map(|(at, via)| Release {
            at: rfc3339(at),
            via,
        });

    // Survival windows start when the code landed (or, if nothing landed, at
    // the first commit); events before that are part of getting it done.
    let reference = landed_at.or(first_committed_at);
    let within = |at: Option<i64>, days: i64| -> bool {
        match (at, reference) {
            (Some(at), Some(reference)) => at >= reference && at - reference <= days * DAY_MS,
            _ => false,
        }
    };
    let mut survival = Survival {
        days_since_landed: landed_at.map(|at| (opts.now_ms - at).max(0) / DAY_MS),
        reverted: reverted_commits > 0,
        ..Survival::default()
    };
    let mut seen_rework = BTreeSet::new();
    for r in &w.later_ai_rework {
        if !seen_rework.insert(&r.to) {
            continue;
        }
        let at = r.to_ts.as_deref().and_then(parse_ts);
        let defect = r.rework_kind.as_deref() == Some("defect_correction");
        for (days, all, defects) in [
            (
                7,
                &mut survival.ai_rework_7d,
                &mut survival.defect_rework_7d,
            ),
            (
                SURVIVAL_DAYS,
                &mut survival.ai_rework_30d,
                &mut survival.defect_rework_30d,
            ),
        ] {
            if within(at, days) {
                *all += 1;
                *defects += usize::from(defect);
            }
        }
    }
    for c in &landed {
        // Measured from this commit's own landing.
        let after_landing = |at: Option<i64>, days: i64| {
            at.zip(c.landed_at)
                .is_some_and(|(at, landed)| at >= landed && at - landed <= days * DAY_MS)
        };
        // A fix committed in this same goal is the goal finishing its own work.
        let fixed_at = c
            .first_bug_fix
            .as_ref()
            .filter(|(sha, _)| !shas.contains(sha))
            .and_then(|(_, at)| *at);
        survival.bug_fix_7d += usize::from(after_landing(fixed_at, 7));
        survival.bug_fix_30d += usize::from(after_landing(fixed_at, SURVIVAL_DAYS));
        // A revert without a recorded time (ingested before it was stored) counts as early.
        let reverted_in =
            |days| c.reverted && c.reverted_at.is_none_or(|at| after_landing(Some(at), days));
        survival.reverted_7d += usize::from(reverted_in(7));
        survival.reverted_30d += usize::from(reverted_in(SURVIVAL_DAYS));
        survival.ai_lines_landed += c.ai_lines_landed;
        survival.ai_lines_removed += c.ai_lines_removed;
        survival.churn_window_days = survival.churn_window_days.max(c.churn_window_days);
    }

    let survived_7d = judge(&outcome, commits.len(), landed.len(), &survival, 7);
    let survived_30d = judge(
        &outcome,
        commits.len(),
        landed.len(),
        &survival,
        SURVIVAL_DAYS,
    );
    // Until 30 days have passed, the 7-day verdict stands in, marked "so far".
    let (survived, survival_reason) = match (&survived_30d, &survived_7d) {
        ((None, reason), (Some(true), _)) if reason.starts_with("window open") => (
            Some(true),
            format!(
                "survived {} days so far",
                survival.days_since_landed.unwrap_or(0)
            ),
        ),
        ((None, reason), (Some(false), seven)) if reason.starts_with("window open") => {
            (Some(false), seven.clone())
        }
        ((None, reason), (None, seven)) if reason.starts_with("window open") => {
            (None, seven.clone())
        }
        (thirty, _) => thirty.clone(),
    };
    let cycle = goal_cycle(
        w,
        delivery,
        opts.now_ms,
        first_committed_at,
        landed_at,
        released
            .as_ref()
            .and_then(|r| r.at.as_deref())
            .and_then(parse_ts),
    );
    GoalLifecycle {
        goal_id: w.id.clone(),
        title: w.title.clone(),
        repo: w.members.first().and_then(|m| m.task.repo_root.clone()),
        work_kind: w.work_kind.clone(),
        intent: w.intent.clone(),
        state: w.state.clone(),
        outcome,
        outcome_label,
        outcome_source,
        started_at: rfc3339(w.started_at),
        completed_at: rfc3339(done_at),
        tools: tools.into_iter().collect(),
        models: models.into_iter().collect(),
        primary_tool,
        primary_model,
        tokens: w.total_tokens(),
        cost_usd: w.api_equivalent_cost_total(),
        cost_to_completion_usd,
        commits: commits.len(),
        landed_commits: landed.len(),
        reverted_commits,
        first_committed_at: rfc3339(first_committed_at),
        landed_at: rfc3339(landed_at),
        pr_lookups: delivered.iter().filter(|c| c.pr_state != "unknown").count(),
        pull_requests,
        released,
        survival,
        survived,
        survival_reason,
        survived_7d: survived_7d.0,
        survived_30d: survived_30d.0,
        cycle,
    }
}

/// Whether the goal survived the first `days` after landing, and why. The
/// first failing check wins. `None` while the window is still open, or when
/// there is nothing to judge.
pub fn judge(
    outcome: &str,
    commits: usize,
    landed: usize,
    s: &Survival,
    days: i64,
) -> (Option<bool>, String) {
    let pick = |seven: usize, thirty: usize| if days <= 7 { seven } else { thirty };
    if outcome == "unknown" {
        return (None, "outcome unknown".into());
    }
    if !is_done(outcome) {
        return (Some(false), format!("goal {outcome}"));
    }
    if commits == 0 {
        return (None, "no code".into());
    }
    if landed == 0 {
        return (Some(false), "not landed".into());
    }
    if pick(s.reverted_7d, s.reverted_30d) > 0 {
        return (Some(false), format!("reverted within {days} days"));
    }
    if pick(s.bug_fix_7d, s.bug_fix_30d) > 0 {
        return (Some(false), format!("bug-fix follow-up within {days} days"));
    }
    if pick(s.defect_rework_7d, s.defect_rework_30d) > 0 {
        return (
            Some(false),
            format!("defect correction by later AI work within {days} days"),
        );
    }
    let churn_days = s.churn_window_days.unwrap_or(14);
    if days >= churn_days && s.ai_lines_landed > 0 && s.ai_lines_removed * 2 > s.ai_lines_landed {
        return (
            Some(false),
            format!("most AI lines removed within {churn_days} days"),
        );
    }
    match s.days_since_landed {
        Some(age) if age < days => (None, format!("window open: landed {age} days ago")),
        _ => (Some(true), format!("survived {days} days")),
    }
}

pub fn records(
    conn: &Connection,
    items: &[WorkItem],
    opts: &Options,
) -> Result<Vec<GoalLifecycle>> {
    let facts = load_facts(conn, opts.refresh_delivery)?;
    let mut rows: Vec<GoalLifecycle> = items.iter().map(|w| build(w, &facts, opts)).collect();
    // Group worktrees and per-issue workdirs under their repository.
    for row in &mut rows {
        if let Some(repo) = &row.repo {
            row.repo = Some(super::observation::canonical_repo(conn, repo)?);
        }
    }
    Ok(rows)
}

// ── Summary ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct GroupRow {
    pub key: String,
    pub goals: usize,
    pub done: usize,
    pub with_code: usize,
    pub landed: usize,
    pub survived: usize,
    pub not_survived: usize,
    pub cost_usd: Option<f64>,
    /// All spend in the group divided by goals that survived: what one
    /// surviving goal cost, failures included.
    pub cost_per_surviving_goal: Option<f64>,
    /// Median and p75 of each cycle-time stage over the goals that have it.
    pub cycle: CycleSummary,
}

/// The median and 75th percentile of one stage, in minutes, and how many
/// goals they are based on.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct StageStats {
    pub goals: usize,
    pub median_minutes: Option<f64>,
    pub p75_minutes: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct CycleSummary {
    pub work: StageStats,
    pub work_active: StageStats,
    pub to_commit: StageStats,
    pub time_to_pr: StageStats,
    pub pr_lead: StageStats,
    pub deployment_lag: StageStats,
    pub to_land: StageStats,
    pub to_release: StageStats,
    pub delivery_lead: StageStats,
    pub total: StageStats,
    /// Goals whose total ended at a release, and at landing.
    pub total_to_released: usize,
    pub total_to_landed: usize,
}

/// Median and p75 of the known values, by `daily::distribution`'s rule.
pub fn stage_stats(values: impl Iterator<Item = Option<f64>>) -> StageStats {
    let d = super::daily::distribution(values.flatten().collect(), 0);
    StageStats {
        goals: d.samples,
        median_minutes: d.median,
        p75_minutes: d.p75,
    }
}

fn cycle_summary(rows: &[&GoalLifecycle]) -> CycleSummary {
    let stats = |f: fn(&CycleTime) -> Option<f64>| stage_stats(rows.iter().map(|r| f(&r.cycle)));
    let ended = |end: &str| {
        rows.iter()
            .filter(|r| r.cycle.total_end.as_deref() == Some(end))
            .count()
    };
    CycleSummary {
        work: stats(|c| c.work_minutes),
        work_active: stats(|c| c.work_active_minutes),
        to_commit: stats(|c| c.to_commit_minutes),
        time_to_pr: stats(|c| c.time_to_pr_minutes),
        pr_lead: stats(|c| c.pr_lead_minutes),
        deployment_lag: stats(|c| c.deployment_lag_minutes),
        to_land: stats(|c| c.to_land_minutes),
        to_release: stats(|c| c.to_release_minutes),
        delivery_lead: stats(|c| c.delivery_lead_minutes),
        total: stats(|c| c.total_minutes),
        total_to_released: ended("released"),
        total_to_landed: ended("landed"),
    }
}

#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct Coverage {
    pub goals: usize,
    pub outcome_by_source: BTreeMap<String, usize>,
    pub with_cost: usize,
    pub with_tokens: usize,
    pub with_cost_to_completion: usize,
    pub with_commits: usize,
    pub with_pr_lookup: usize,
    pub with_pull_request: usize,
    pub with_merged_pull_request: usize,
    pub landed: usize,
    pub released: usize,
    pub survival_decided: usize,
}

/// Totals to check against the other reports for the same goals.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct Reconcile {
    /// Tasks in these goals; `vca tasks` lists the same tasks.
    pub tasks: usize,
    /// Sum of `vca tasks` cost for those tasks.
    pub task_cost_usd: Option<f64>,
    /// Sum of goal cost; equals `vca work` totals.
    pub goal_cost_usd: Option<f64>,
    pub commits: usize,
    pub landed_commits: usize,
    /// Same flag `vca quality` counts as reverted.
    pub reverted_commits: usize,
    /// The same three counts as `vca work` reports them (`code` per goal).
    pub work_commits: usize,
    pub work_landed_commits: usize,
    pub work_reverted_commits: usize,
    /// Later AI tasks in other goals that changed these goals' lines within 30
    /// days of landing (`vca rework` relations).
    pub ai_rework_after_landing_30d: usize,
}

#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct Summary {
    pub goals: usize,
    pub by_outcome: BTreeMap<String, usize>,
    pub by_state: BTreeMap<String, usize>,
    pub survived: usize,
    pub not_survived: usize,
    pub undecided: usize,
    pub not_survived_reasons: BTreeMap<String, usize>,
    pub overall: GroupRow,
    pub by_tool: Vec<GroupRow>,
    pub by_model: Vec<GroupRow>,
    pub by_repo: Vec<GroupRow>,
    pub by_work_kind: Vec<GroupRow>,
    pub coverage: Coverage,
    pub reconcile: Reconcile,
}

fn add_cost(total: &mut Option<f64>, cost: Option<f64>) {
    if let Some(cost) = cost {
        *total = Some(total.unwrap_or(0.0) + cost);
    }
}

fn group(key: &str, rows: &[&GoalLifecycle]) -> GroupRow {
    let mut g = GroupRow {
        key: key.into(),
        goals: rows.len(),
        ..GroupRow::default()
    };
    for r in rows {
        g.done += usize::from(is_done(&r.outcome));
        g.with_code += usize::from(r.commits > 0);
        g.landed += usize::from(r.landed_commits > 0);
        g.survived += usize::from(r.survived == Some(true));
        g.not_survived += usize::from(r.survived == Some(false));
        add_cost(&mut g.cost_usd, r.cost_usd);
    }
    g.cost_per_surviving_goal = g
        .cost_usd
        .filter(|_| g.survived > 0)
        .map(|c| c / g.survived as f64);
    g.cycle = cycle_summary(rows);
    g
}

fn groups(rows: &[GoalLifecycle], key: impl Fn(&GoalLifecycle) -> String) -> Vec<GroupRow> {
    let mut by: BTreeMap<String, Vec<&GoalLifecycle>> = BTreeMap::new();
    for r in rows {
        by.entry(key(r)).or_default().push(r);
    }
    let mut out: Vec<GroupRow> = by.iter().map(|(k, rows)| group(k, rows)).collect();
    out.sort_by(|a, b| {
        b.cost_usd
            .unwrap_or(0.0)
            .partial_cmp(&a.cost_usd.unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.key.cmp(&b.key))
    });
    out
}

pub fn summarize(rows: &[GoalLifecycle], items: &[WorkItem]) -> Summary {
    let mut s = Summary {
        goals: rows.len(),
        ..Summary::default()
    };
    let all: Vec<&GoalLifecycle> = rows.iter().collect();
    s.overall = group("all", &all);
    let unknown = || "unknown".to_string();
    s.by_tool = groups(rows, |r| r.primary_tool.clone().unwrap_or_else(unknown));
    s.by_model = groups(rows, |r| r.primary_model.clone().unwrap_or_else(unknown));
    s.by_repo = groups(rows, |r| r.repo.clone().unwrap_or_else(unknown));
    s.by_work_kind = groups(rows, |r| r.work_kind.clone());
    let c = &mut s.coverage;
    c.goals = rows.len();
    for r in rows {
        *s.by_outcome.entry(r.outcome.clone()).or_default() += 1;
        *s.by_state.entry(r.state.clone()).or_default() += 1;
        match r.survived {
            Some(true) => s.survived += 1,
            Some(false) => {
                s.not_survived += 1;
                let reason = if r.survival_reason.starts_with("goal ") {
                    "goal not done".to_string()
                } else {
                    r.survival_reason.clone()
                };
                *s.not_survived_reasons.entry(reason).or_default() += 1;
            }
            None => s.undecided += 1,
        }
        *c.outcome_by_source
            .entry(r.outcome_source.clone())
            .or_default() += 1;
        c.with_cost += usize::from(r.cost_usd.is_some());
        c.with_tokens += usize::from(r.tokens > 0);
        c.with_cost_to_completion += usize::from(r.cost_to_completion_usd.is_some());
        c.with_commits += usize::from(r.commits > 0);
        c.with_pr_lookup += usize::from(r.pr_lookups > 0 || !r.pull_requests.is_empty());
        c.with_pull_request += usize::from(!r.pull_requests.is_empty());
        c.with_merged_pull_request += usize::from(r.pull_requests.iter().any(|p| p.merged));
        c.landed += usize::from(r.landed_commits > 0);
        c.released += usize::from(r.released.is_some());
        c.survival_decided += usize::from(r.survived.is_some());
        s.reconcile.commits += r.commits;
        s.reconcile.landed_commits += r.landed_commits;
        s.reconcile.reverted_commits += r.reverted_commits;
        s.reconcile.ai_rework_after_landing_30d += r.survival.ai_rework_30d;
        add_cost(&mut s.reconcile.goal_cost_usd, r.cost_usd);
    }
    let ids: BTreeSet<&str> = rows.iter().map(|r| r.goal_id.as_str()).collect();
    for w in items.iter().filter(|w| ids.contains(w.id.as_str())) {
        s.reconcile.tasks += w.members.len();
        s.reconcile.work_commits += w.code.commits;
        s.reconcile.work_landed_commits += w.code.landed_commits;
        s.reconcile.work_reverted_commits += w.code.reverted_commits;
        for m in &w.members {
            add_cost(&mut s.reconcile.task_cost_usd, m.task.cost_total);
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn survival(days: i64) -> Survival {
        Survival {
            days_since_landed: Some(days),
            ..Survival::default()
        }
    }

    #[test]
    fn judge_orders_checks_and_waits_for_the_window() {
        assert_eq!(judge("unknown", 1, 1, &survival(40), 30).0, None);
        assert_eq!(
            judge("partial", 1, 1, &survival(40), 30),
            (Some(false), "goal partial".into())
        );
        assert_eq!(judge("done_verified", 0, 0, &survival(40), 30).1, "no code");
        assert_eq!(
            judge("done_verified", 2, 0, &Survival::default(), 30).1,
            "not landed"
        );
        assert_eq!(judge("done_verified", 1, 1, &survival(3), 7).0, None);
        assert_eq!(
            judge("done_verified", 1, 1, &survival(10), 7),
            (Some(true), "survived 7 days".into())
        );
        assert_eq!(judge("done_verified", 1, 1, &survival(10), 30).0, None);
        let churned = Survival {
            ai_lines_landed: 10,
            ai_lines_removed: 6,
            churn_window_days: Some(14),
            ..survival(40)
        };
        assert_eq!(
            judge("done_unverified", 1, 1, &churned, 30).1,
            "most AI lines removed within 14 days"
        );
        // The 14-day churn window is longer than the 7-day check.
        assert_eq!(judge("done_unverified", 1, 1, &churned, 7).0, Some(true));
        let late_revert = Survival {
            reverted: true,
            ..survival(40)
        };
        assert_eq!(judge("done_verified", 1, 1, &late_revert, 30).0, Some(true));
    }

    const MIN: i64 = 60_000;
    const T0: i64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z

    #[test]
    fn cycle_time_measures_each_stage() {
        let at = |m: i64| Some(T0 + m * MIN);
        let c = cycle_time(at(0), at(60), at(90), at(150), at(1590));
        assert_eq!(c.to_commit_minutes, Some(30.0));
        assert_eq!(c.to_land_minutes, Some(60.0));
        assert_eq!(c.to_release_minutes, Some(1440.0));
        assert_eq!(c.total_minutes, Some(1590.0));
        assert_eq!(c.total_end.as_deref(), Some("released"));
    }

    #[test]
    fn cycle_time_is_null_when_an_end_is_missing() {
        let c = cycle_time(None, None, None, None, None);
        assert_eq!(c, CycleTime::default());
        let at = |m: i64| Some(T0 + m * MIN);
        // Started, never done, never committed.
        let c = cycle_time(at(0), None, None, None, None);
        assert_eq!(c.to_commit_minutes, None);
        assert_eq!(c.total_minutes, None);
        assert_eq!(c.total_end, None);
        // A release time without a landing time measures no release stage.
        let c = cycle_time(at(0), at(10), at(20), None, at(40));
        assert_eq!(c.to_land_minutes, None);
        assert_eq!(c.to_release_minutes, None);
        assert_eq!(c.total_minutes, Some(40.0));
    }

    #[test]
    fn cycle_time_never_goes_negative() {
        let at = |m: i64| Some(T0 + m * MIN);
        // A commit before the start (clock skew) and a release tagged before landing.
        let c = cycle_time(at(60), at(0), at(30), at(30), at(10));
        assert_eq!(
            c.to_commit_minutes,
            Some(30.0),
            "from completion, which is earlier"
        );
        assert_eq!(c.to_release_minutes, None);
        // The release is before the start, so the total falls back to landing,
        // and landing is before the start too.
        assert_eq!(c.total_minutes, None);
        assert_eq!(c.total_end, None);
        let c = cycle_time(at(0), at(60), at(30), at(90), None);
        assert_eq!(
            c.to_commit_minutes,
            Some(0.0),
            "committed before done: no wait"
        );
        assert_eq!(c.to_land_minutes, Some(60.0));
        // A commit before the first prompt is clock skew, not a 0.
        let c = cycle_time(at(30), at(60), at(0), None, None);
        assert_eq!(c.to_commit_minutes, None);
        // Zero gaps are real (a commit made straight on main lands at once).
        let c = cycle_time(at(0), at(0), at(0), at(0), at(0));
        assert_eq!(c.to_commit_minutes, Some(0.0));
        assert_eq!(c.to_land_minutes, Some(0.0));
        assert_eq!(c.to_release_minutes, Some(0.0));
        assert_eq!(c.total_minutes, Some(0.0));
    }

    #[test]
    fn cycle_time_without_release_ends_at_landing() {
        let at = |m: i64| Some(T0 + m * MIN);
        let c = cycle_time(at(0), at(60), at(70), at(100), None);
        assert_eq!(c.to_release_minutes, None);
        assert_eq!(c.total_minutes, Some(100.0));
        assert_eq!(c.total_end.as_deref(), Some("landed"));
    }

    #[test]
    fn cycle_time_landed_without_completion_counts_from_the_start() {
        let at = |m: i64| Some(T0 + m * MIN);
        let c = cycle_time(at(0), None, at(45), at(120), None);
        assert_eq!(c.to_commit_minutes, Some(45.0));
        assert_eq!(c.to_land_minutes, Some(75.0));
        assert_eq!(c.total_minutes, Some(120.0));
        assert_eq!(c.total_end.as_deref(), Some("landed"));
    }

    #[test]
    fn stage_stats_use_median_and_p75_over_known_values() {
        let s = stage_stats([Some(10.0), None, Some(30.0), Some(20.0), Some(1000.0)].into_iter());
        assert_eq!(s.goals, 4);
        assert_eq!(s.median_minutes, Some(25.0));
        assert_eq!(s.p75_minutes, Some(30.0));
        let s = stage_stats([Some(5.0)].into_iter());
        assert_eq!((s.median_minutes, s.p75_minutes), (Some(5.0), Some(5.0)));
        assert_eq!(stage_stats(std::iter::empty()), StageStats::default());
    }
}
