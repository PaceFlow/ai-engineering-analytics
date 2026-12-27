//! Public work, changes and trend commands, shared by both products.
use crate::insights::{
    lifecycle, setup,
    trends::{self, Options, Report, Scope},
    work,
};
use anyhow::{Result, bail};
use clap::{Args, Subcommand};
use rusqlite::{Connection, params};

#[derive(Debug, Clone, Default, Args)]
pub struct ScopeArgs {
    #[arg(long, global = true, conflicts_with = "all_projects")]
    pub repo: Option<String>,
    #[arg(long, global = true)]
    pub all_projects: bool,
    #[arg(long, global = true)]
    pub provider: Vec<String>,
    #[arg(long, global = true)]
    pub model: Option<String>,
    #[arg(long, global = true)]
    pub intent: Option<String>,
    #[arg(long, global = true)]
    pub json: bool,
}
impl ScopeArgs {
    pub fn scope(&self) -> Result<Scope> {
        let repo = if self.all_projects {
            None
        } else if let Some(repo) = &self.repo {
            Some(
                crate::path_utils::canonicalize(std::path::Path::new(repo))
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| repo.clone()),
            )
        } else {
            crate::path_utils::detect_repo_root(&std::env::current_dir()?)
                .map(|p| p.to_string_lossy().into_owned())
        };
        Ok(Scope {
            repo,
            providers: self.provider.clone(),
            model: self.model.clone(),
            intent: self.intent.clone(),
            ..Scope::default()
        })
    }
}
#[derive(Debug, Clone, Args)]
pub struct TrendsArgs {
    #[command(flatten)]
    pub scope: ScopeArgs,
    #[arg(long)]
    pub from: Option<String>,
    #[arg(long)]
    pub to: Option<String>,
    #[arg(long)]
    pub timezone: Option<String>,
    #[arg(long)]
    pub daily: bool,
    /// Compare against the previous equal period (default: four completed weeks each).
    #[arg(long)]
    pub compare: bool,
    #[arg(long, requires = "baseline_to")]
    pub baseline_from: Option<String>,
    #[arg(long, requires = "baseline_from")]
    pub baseline_to: Option<String>,
    /// Milestone number or setup observation ID (`changes list`); compare 28 days either
    /// side, excluding its day.
    #[arg(long,conflicts_with_all=["from","to","baseline_from","baseline_to"])]
    pub around: Option<String>,
    #[arg(long)]
    pub verified_only: bool,
    #[arg(long)]
    pub include_estimated: bool,
    #[arg(long, default_value_t = 7)]
    pub follow_up_days: u32,
}
impl TrendsArgs {
    pub fn options(&self) -> Result<Options> {
        let mut scope = self.scope.scope()?;
        scope.verified_only = self.verified_only;
        scope.include_estimated = self.include_estimated;
        Ok(Options {
            scope,
            from: self.from.clone(),
            to: self.to.clone(),
            timezone: self.timezone.clone(),
            daily: self.daily,
            compare: self.compare,
            baseline_from: self.baseline_from.clone(),
            baseline_to: self.baseline_to.clone(),
            around: self.around.clone(),
            follow_up_days: self.follow_up_days,
        })
    }
}
const LIFECYCLE_AFTER_HELP: &str = "Examples:\n  vca work lifecycle                  # outcomes, survival, cost per surviving goal, coverage\n  vca work lifecycle --list --all-projects\n  vca work lifecycle --outcome done_verified --json\n\nOutcome: a supported completion first, then the latest task's outcome label from the goal checker\n(`jev`), your override, or the local heuristic; the source is shown.\nSurvived (7 and 30 days): done, its code landed, and in that window after landing it was not\nreverted, drew no bug-fix commit from outside the goal, no later AI defect correction, and (30 days\nonly) most AI lines were not removed. Fixes and changes before landing, and the goal's own fixups,\ndo not count. Until 30 days have passed the summary flag uses the 7-day verdict; landings under\n7 days old are undecided.\nCost per surviving goal = all spend in the group / goals that survived. \"By tool\" and \"by model\"\nput each goal's whole cost under its primary tool and model (the one with the most cost, or tokens\nwhen unpriced); a goal that used several models is not split.";
#[derive(Debug, Clone, Args)]
pub struct WorkArgs {
    #[command(flatten)]
    pub scope: ScopeArgs,
    #[command(subcommand)]
    pub command: Option<WorkCommand>,
}
#[derive(Debug, Clone, Subcommand)]
pub enum WorkCommand {
    List,
    /// One record per goal: outcome, cost, commits, PRs, landing, release and 30-day survival
    #[command(after_help = LIFECYCLE_AFTER_HELP)]
    Lifecycle {
        /// Also list every goal, one line each
        #[arg(long)]
        list: bool,
        /// Only goals with this outcome (done_verified, done_unverified, partial, abandoned, blocked, unknown)
        #[arg(long)]
        outcome: Option<String>,
        /// Do not rebuild PR and release links from local git; use the links from the last ingest
        #[arg(long)]
        no_tags: bool,
    },
    Show {
        id: String,
        #[arg(long)]
        explain: bool,
        #[arg(long)]
        evidence: bool,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Join two member IDs (or provider:session#task references).
    Link {
        from: String,
        to: String,
        #[arg(long, default_value = "continuation")]
        kind: String,
        #[arg(long, default_value = "Manual link")]
        note: String,
    },
    /// Detach one member from all membership links; keeps rejection decisions.
    Unlink {
        id: String,
    },
    Suggestions,
    Accept {
        id: String,
    },
    Reject {
        id: String,
    },
}
#[derive(Debug, Clone, Args)]
pub struct ChangesArgs {
    #[command(flatten)]
    pub scope: ScopeArgs,
    #[command(subcommand)]
    pub command: Option<ChangesCommand>,
}
#[derive(Debug, Clone, Args)]
pub struct MilestoneArgs {
    pub title: String,
    /// RFC3339 timestamp, or local YYYY-MM-DD at the reporting timezone's midnight.
    #[arg(long)]
    pub at: String,
    #[arg(long, default_value = "workflow")]
    pub kind: String,
    #[arg(long, default_value = "")]
    pub note: String,
    #[arg(long)]
    pub observation: Option<String>,
}
#[derive(Debug, Clone, Subcommand)]
pub enum ChangesCommand {
    List,
    /// The setup fingerprint each session ran with; `changed` marks a setup change.
    Sessions,
    Add(MilestoneArgs),
    Edit {
        id: i64,
        #[command(flatten)]
        milestone: MilestoneArgs,
    },
    Remove {
        id: i64,
    },
    /// Observe current files and session evidence. Additional roots are persisted.
    Capture {
        #[arg(long)]
        skill_root: Vec<std::path::PathBuf>,
        #[arg(long)]
        timezone: Option<String>,
    },
}
#[derive(Debug, Clone, Args)]
pub struct AutoArgs {
    #[command(flatten)]
    pub scope: ScopeArgs,
    #[command(subcommand)]
    pub command: AutoCommand,
}
#[derive(Debug, Clone, Subcommand)]
pub enum AutoCommand {
    /// Enable the external classifier globally for every current and future ingested project.
    Enable {
        #[arg(long)]
        monthly_budget: Option<f64>,
        #[arg(long)]
        project_monthly_budget: Option<f64>,
        #[arg(long)]
        max_run_usd: Option<f64>,
        #[arg(long)]
        backfill_days: Option<u32>,
    },
    Disable,
    Status,
    /// Optional project spending and coverage overrides; activation remains global.
    Limits {
        #[arg(long)]
        monthly_budget: Option<f64>,
        #[arg(long)]
        max_run_usd: Option<f64>,
        #[arg(long)]
        backfill_days: Option<u32>,
    },
}
pub fn run_trends(args: TrendsArgs) -> Result<()> {
    let conn = crate::db::open()?;
    let report = trends::report(&conn, &args.options()?)?;
    if args.scope.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!("{}", report_text(&report));
    }
    Ok(())
}
pub fn report_text(report: &Report) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Engineering trends · {} · {}",
        report.timezone,
        report.scope.repo.as_deref().unwrap_or("all projects")
    );
    let _ = writeln!(
        out,
        "Cutoff {} · {}\n",
        report.data_cutoff, report.metric_version
    );
    let _ = writeln!(
        out,
        "Period                  Started Done Open Abandoned  Cycle median/p90  Tokens median/p90  Activity min"
    );
    for p in &report.periods {
        let _ = writeln!(
            out,
            "{}..{}{} {:>4} {:>4} {:>4} {:>5}  {}/{}  {}/{}  {:.1}",
            p.from,
            p.to,
            if p.provisional { "*" } else { " " },
            p.started,
            p.completed,
            p.open,
            p.abandoned,
            num(p.cycle_minutes.median),
            num(p.cycle_minutes.p90),
            num(p.tokens_per_completed.median),
            num(p.tokens_per_completed.p90),
            p.work_activity_minutes
        );
        let _ = writeln!(
            out,
            "  Samples: {} cycle, {} tokens; missing tokens {}; excluded completion samples {}; {} unclassified, {} heuristic; {} pending links",
            p.cycle_minutes.samples,
            p.tokens_per_completed.samples,
            p.tokens_per_completed.missing,
            p.cycle_minutes.excluded,
            p.coverage.unclassified_intents,
            p.coverage.heuristic_intents,
            p.coverage.pending_links
        );
        let pr = &p.pull_requests;
        let dist = |d: &crate::insights::daily::Distribution| {
            format!("{}/{} ({})", num(d.median), num(d.p90), d.samples)
        };
        let _ = writeln!(
            out,
            "  Delivery minutes median/p90 (n): time to PR {} · PR lead {} · deployment lag {} · first work to live {}",
            dist(&pr.time_to_pr_minutes),
            dist(&pr.pr_lead_minutes),
            dist(&pr.deployment_lag_minutes),
            dist(&pr.engineering_delivery_minutes)
        );
        let _ = writeln!(
            out,
            "  Native usage complete: {}/{} work items; empty conversations excluded: {}. Runtime outcomes: {} succeeded, {} failed (goal completion assessed separately).",
            p.coverage.native_complete,
            p.coverage.work_items,
            p.coverage.empty_conversations_excluded,
            p.runtime_succeeded,
            p.runtime_failed
        );
        let _ = writeln!(
            out,
            "  Goal mix (work / activity / native tokens): {}",
            p.goal_mix
                .iter()
                .map(|m| format!(
                    "{} {} / {} / {}",
                    m.label,
                    pct(m.work_share),
                    pct(m.activity_share),
                    pct(m.token_share)
                ))
                .collect::<Vec<_>>()
                .join(" · ")
        );
        let _ = writeln!(
            out,
            "  Activity mix: {}",
            p.activity_mix
                .iter()
                .map(|m| format!(
                    "{} {} ({:.1} min)",
                    m.label,
                    pct(m.activity_share),
                    m.activity_minutes
                ))
                .collect::<Vec<_>>()
                .join(" · ")
        );
        let _ = writeln!(
            out,
            "  Usage: {} native, {} estimated tokens; {} missing work items. Follow-up: {} mature, {} pending; reopen {}, correction {}",
            p.native_tokens.total,
            p.estimated_tokens.total,
            p.coverage.missing_usage,
            p.mature_followups,
            p.pending_followups,
            pct(p.reopen_rate),
            pct(p.correction_rate)
        );
    }
    if let Some(c) = &report.comparison {
        let _ = writeln!(
            out,
            "\nComparison {}..{} → {}..{}{}",
            c.before.from,
            c.before.to,
            c.after.from,
            c.after.to,
            if c.after.provisional {
                " (provisional)"
            } else {
                ""
            }
        );
        for d in &c.deltas {
            let _ = writeln!(
                out,
                "  {}: {} → {} · Δ {} {} · {}{}",
                d.metric,
                num(d.before),
                num(d.after),
                num(d.absolute),
                d.unit,
                d.relative_percent
                    .map(|v| format!("{v:+.1}%"))
                    .unwrap_or_default(),
                d.note.as_deref().unwrap_or("")
            );
        }
        let _ = writeln!(
            out,
            "  Spanning change: {} work items; their lifecycle is excluded from setup attribution.",
            c.before
                .spanning_change_ids
                .iter()
                .chain(&c.after.spanning_change_ids)
                .collect::<std::collections::BTreeSet<_>>()
                .len()
        );
        for b in &c.breakdowns {
            let _ = writeln!(
                out,
                "  {} = {}: items {} → {}, cycle {} → {}, tokens {} → {}",
                b.dimension,
                b.key,
                b.before_items,
                b.after_items,
                num(b.before_cycle.median),
                num(b.after_cycle.median),
                num(b.before_tokens.median),
                num(b.after_tokens.median)
            );
        }
    }
    for m in &report.milestones {
        let _ = writeln!(out, "Change #{} · {} · {}", m.id, m.at, m.title);
    }
    let changed = report
        .observations
        .iter()
        .filter(|o| o.source == "filesystem")
        .count();
    let _ = writeln!(
        out,
        "Setup observations: {} ({} current-file observations; see changes --json)",
        report.observations.len(),
        changed
    );
    for warning in &report.warnings {
        let _ = writeln!(out, "Note: {warning}");
    }
    let _ = writeln!(
        out,
        "* partial period; samples below 10 are small. Activity is estimated work activity, not measured human hours. JSON includes evidence and contributing IDs."
    );
    out
}
fn num(value: Option<f64>) -> String {
    value
        .map(|v| format!("{v:.1}"))
        .unwrap_or_else(|| "—".into())
}
fn pct(value: Option<f64>) -> String {
    value
        .map(|v| format!("{:.1}%", v * 100.0))
        .unwrap_or_else(|| "—".into())
}
fn envelope<T: serde::Serialize>(
    conn: &Connection,
    scope: &Scope,
    data: T,
) -> Result<serde_json::Value> {
    let (tz, warning) = trends::timezone(conn, None)?;
    let review_decisions: i64 = conn.query_row(
        "SELECT COUNT(*) FROM work_saved_decision WHERE review_reason IS NOT NULL",
        [],
        |r| r.get(0),
    )?;
    Ok(
        serde_json::json!({"schema_version":1,"metric_version":trends::METRIC_VERSION,"data_cutoff":chrono::Utc::now().to_rfc3339(),"timezone":tz.name(),"scope":scope,"period_boundaries":null,"provenance":{"classification_version":crate::classify::questions::QUESTION_SET_VERSION},"coverage":{"saved_decisions_needing_review":review_decisions},"warnings":warning.into_iter().collect::<Vec<_>>(),"data":data}),
    )
}
pub fn lifecycle_text(s: &lifecycle::Summary, rows: Option<&[lifecycle::GoalLifecycle]>) -> String {
    use crate::explore::format::usd;
    use std::fmt::Write;
    let mut out = String::new();
    let counts = |m: &std::collections::BTreeMap<String, usize>| {
        m.iter()
            .map(|(k, v)| format!("{k} {v}"))
            .collect::<Vec<_>>()
            .join(" · ")
    };
    let _ = writeln!(
        out,
        "Goal lifecycle · {} goals · {}",
        s.goals,
        usd(s.overall.cost_usd)
    );
    let _ = writeln!(out, "Outcome:  {}", counts(&s.by_outcome));
    let _ = writeln!(out, "State:    {}", counts(&s.by_state));
    let _ = writeln!(
        out,
        "Survived: {} yes · {} no · {} undecided · cost per surviving goal {}",
        s.survived,
        s.not_survived,
        s.undecided,
        usd(s.overall.cost_per_surviving_goal)
    );
    if !s.not_survived_reasons.is_empty() {
        let _ = writeln!(out, "Not survived: {}", counts(&s.not_survived_reasons));
    }
    let cy = &s.overall.cycle;
    let stage = |st: &lifecycle::StageStats| {
        format!(
            "{:>6} {:>6} {:>6}",
            duration(st.median_minutes),
            duration(st.p75_minutes),
            st.goals
        )
    };
    let _ = writeln!(out, "\nCycle time       median    p75  goals");
    let _ = writeln!(
        out,
        "  work           {}   agent active {} median · {} p75",
        stage(&cy.work),
        duration(cy.work_active.median_minutes),
        duration(cy.work_active.p75_minutes)
    );
    let _ = writeln!(out, "  to commit      {}", stage(&cy.to_commit));
    let _ = writeln!(out, "  time to PR     {}", stage(&cy.time_to_pr));
    let _ = writeln!(out, "  PR lead        {}", stage(&cy.pr_lead));
    let _ = writeln!(out, "  deploy lag     {}", stage(&cy.deployment_lag));
    let _ = writeln!(out, "  to land        {}", stage(&cy.to_land));
    let _ = writeln!(out, "  to release     {}", stage(&cy.to_release));
    let _ = writeln!(out, "  to live        {}", stage(&cy.delivery_lead));
    let _ = writeln!(
        out,
        "  total          {}   ends at release {} · at landing {}",
        stage(&cy.total),
        cy.total_to_released,
        cy.total_to_landed
    );
    for (title, groups) in [
        ("tool", &s.by_tool),
        ("model", &s.by_model),
        ("work kind", &s.by_work_kind),
        ("repo", &s.by_repo),
    ] {
        let _ = writeln!(
            out,
            "\nBy {title:<10}                          Goals  Done  Code Landed Survived     Cost  Per surviving  Cycle p50 (n)"
        );
        for g in groups.iter().take(12) {
            let key: String = if g.key.chars().count() > 40 {
                let tail: String = g
                    .key
                    .chars()
                    .rev()
                    .take(39)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect();
                format!("…{tail}")
            } else {
                g.key.clone()
            };
            let _ = writeln!(
                out,
                "  {key:<40} {:>5} {:>5} {:>5} {:>6} {:>8} {:>8} {:>14} {:>7} ({})",
                g.goals,
                g.done,
                g.with_code,
                g.landed,
                g.survived,
                usd(g.cost_usd),
                usd(g.cost_per_surviving_goal),
                duration(g.cycle.total.median_minutes),
                g.cycle.total.goals
            );
        }
        if groups.len() > 12 {
            let _ = writeln!(out, "  … {} more (use --json)", groups.len() - 12);
        }
    }
    let c = &s.coverage;
    let _ = writeln!(out, "\nCoverage (goals with each field, of {})", c.goals);
    let _ = writeln!(out, "  outcome source: {}", counts(&c.outcome_by_source));
    let _ = writeln!(
        out,
        "  cost {} · tokens {} · cost to completion {} · commits {} · PR lookup {} · PR {} · merged PR {} · landed {} · released {} · survival decided {}",
        c.with_cost,
        c.with_tokens,
        c.with_cost_to_completion,
        c.with_commits,
        c.with_pr_lookup,
        c.with_pull_request,
        c.with_merged_pull_request,
        c.landed,
        c.released,
        c.survival_decided
    );
    let r = &s.reconcile;
    let _ = writeln!(
        out,
        "\nReconcile: {} tasks · vca tasks cost {} · goal cost {} · commits {}/{} landed {}/{} reverted {}/{} (lifecycle/vca work) · {} later AI tasks in other goals changed these goals' lines within 30 days of landing (vca rework)",
        r.tasks,
        usd(r.task_cost_usd),
        usd(r.goal_cost_usd),
        r.commits,
        r.work_commits,
        r.landed_commits,
        r.work_landed_commits,
        r.reverted_commits,
        r.work_reverted_commits,
        r.ai_rework_after_landing_30d
    );
    if s.goals > 0 && !c.outcome_by_source.contains_key("jev") {
        let _ = writeln!(
            out,
            "\nNo goal has a goal-checker outcome yet, so states stay open and outcomes come from local heuristics.\nTurn it on with `vca classify auto enable` (or `paceflow classify auto enable`)."
        );
    }
    if let Some(rows) = rows {
        let _ = writeln!(out);
        for g in rows {
            let survived = match g.survived {
                Some(true) => "survived",
                Some(false) => "not survived",
                None => "undecided",
            };
            let cy = &g.cycle;
            let cycle = if cy.work_minutes.is_some()
                || cy.total_minutes.is_some()
                || cy.pr_lead_minutes.is_some()
            {
                format!(
                    " · work {} ({} active) → commit {} → PR {} (lead {}) → land {} → release {} = {}{}",
                    duration(cy.work_minutes),
                    duration(cy.work_active_minutes),
                    duration(cy.to_commit_minutes),
                    duration(cy.time_to_pr_minutes),
                    duration(cy.pr_lead_minutes),
                    duration(cy.to_land_minutes),
                    duration(cy.to_release_minutes),
                    duration(cy.total_minutes),
                    cy.total_end
                        .as_deref()
                        .map(|e| format!(" to {e}"))
                        .unwrap_or_default()
                )
            } else {
                String::new()
            };
            let _ = writeln!(
                out,
                "{} {} ({}) · {} · {} · {}/{} landed{}{} · {}: {}{} · {}",
                &g.goal_id[..g.goal_id.len().min(8)],
                g.outcome,
                g.outcome_source,
                g.primary_tool.as_deref().unwrap_or("-"),
                usd(g.cost_usd),
                g.landed_commits,
                g.commits,
                if g.pull_requests.is_empty() {
                    String::new()
                } else {
                    format!(
                        " · PR {}",
                        g.pull_requests
                            .iter()
                            .map(|p| format!(
                                "#{}{}",
                                p.number,
                                if p.merged { " merged" } else { "" }
                            ))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                },
                g.released
                    .as_ref()
                    .map(|r| format!(" · released {}", r.via))
                    .unwrap_or_default(),
                survived,
                g.survival_reason,
                cycle,
                g.title.chars().take(80).collect::<String>()
            );
        }
    }
    out
}
/// A stage duration at a glance: minutes under an hour, hours under two days, then days.
fn duration(minutes: Option<f64>) -> String {
    match minutes {
        None => "—".into(),
        Some(m) if m < 60.0 => format!("{m:.0}m"),
        Some(m) if m < 48.0 * 60.0 => format!("{:.1}h", m / 60.0),
        Some(m) => format!("{:.1}d", m / 1440.0),
    }
}
/// Landing is reported next to the goal's state, never in place of it.
fn code_status(code: &work::CodeOutcome) -> String {
    if code.commits == 0 {
        return String::new();
    }
    let reverted = if code.reverted_commits > 0 {
        format!(", {} reverted", code.reverted_commits)
    } else {
        String::new()
    };
    format!(
        "{}/{} commits landed{} · ",
        code.landed_commits, code.commits, reverted
    )
}
fn work_summary_line(summary: &work::WorkSummary) -> String {
    let mix = summary
        .by_work_kind
        .iter()
        .map(|(kind, count)| format!("{kind} {count}"))
        .collect::<Vec<_>>()
        .join(" · ");
    format!(
        "— {} goals · {} · {} active · {} verified · {} —",
        summary.count,
        crate::explore::format::usd(summary.total_cost_usd),
        crate::explore::format::minutes(Some(summary.total_active_minutes)),
        summary.verified,
        mix
    )
}
/// Human-readable cost/time/outcome report for one goal (`vca work show <id>`
/// without `--json`/`--explain`/`--evidence`).
fn render_work_report(w: &work::WorkItem) -> String {
    let verified = if w.verified { "verified" } else { "unverified" };
    let native = w
        .native_tokens()
        .map(crate::explore::format::tokens)
        .unwrap_or_else(|| "—".into());
    format!(
        "{} {}\n{} · {verified} · {} ({})\n{} · {} tokens ({} native)\n{} wall-clock · {} active\n{}attempts {} · validation failures {} · corrections {}\n",
        w.id,
        w.title,
        w.state,
        w.work_kind,
        w.work_kind_source,
        crate::explore::format::usd(w.api_equivalent_cost_total()),
        crate::explore::format::tokens(w.total_tokens()),
        native,
        crate::explore::format::minutes(w.cycle_minutes()),
        crate::explore::format::minutes(Some(w.active_minutes())),
        code_status(&w.code),
        w.attempts,
        w.validation_failures,
        w.corrections,
    )
}

pub fn run_work(args: WorkArgs) -> Result<()> {
    let conn = crate::db::open()?;
    let scope = args.scope.scope()?;
    match args.command.unwrap_or(WorkCommand::List) {
        WorkCommand::List => {
            let rows: Vec<_> = work::items(&conn)?
                .into_iter()
                .filter(|w| scope.includes(w))
                .collect();
            let summary = work::summarize(&rows);
            if args.scope.json {
                let json_rows: Vec<_> = rows.iter().map(work::WorkItemJson::from).collect();
                let mut envelope = envelope(&conn, &scope, &json_rows)?;
                envelope["summary"] = serde_json::to_value(&summary)?;
                println!("{}", serde_json::to_string_pretty(&envelope)?);
            } else {
                for w in &rows {
                    println!(
                        "{} {} · {} ({}) · {} · {} chats · {} min · {}{}",
                        w.id,
                        w.state,
                        w.intent,
                        w.work_kind,
                        crate::explore::format::usd(w.api_equivalent_cost_total()),
                        w.conversations,
                        num(w.cycle_minutes()),
                        code_status(&w.code),
                        w.title
                    );
                }
                println!("{}", work_summary_line(&summary));
            }
        }
        WorkCommand::Lifecycle {
            list,
            outcome,
            no_tags,
        } => {
            let items: Vec<_> = work::items(&conn)?
                .into_iter()
                .filter(|w| scope.includes(w))
                .collect();
            let opts = lifecycle::Options {
                now_ms: chrono::Utc::now().timestamp_millis(),
                refresh_delivery: !no_tags,
            };
            let rows: Vec<_> = lifecycle::records(&conn, &items, &opts)?
                .into_iter()
                .filter(|r| outcome.as_ref().is_none_or(|o| &r.outcome == o))
                .collect();
            let summary = lifecycle::summarize(&rows, &items);
            if args.scope.json {
                let data = serde_json::json!({"summary": summary, "goals": rows});
                println!(
                    "{}",
                    serde_json::to_string_pretty(&envelope(&conn, &scope, data)?)?
                );
            } else {
                print!(
                    "{}",
                    lifecycle_text(&summary, list.then_some(rows.as_slice()))
                );
            }
        }
        WorkCommand::Show {
            id,
            explain,
            evidence,
            limit,
            cursor,
        } => {
            let rows: Vec<_> = work::items(&conn)?
                .into_iter()
                .filter(|w| {
                    (w.id.starts_with(&id) || w.members.iter().any(|m| m.id.starts_with(&id)))
                        && scope.includes(w)
                })
                .collect();
            if rows.len() != 1 {
                bail!("Reference must identify one work item in scope");
            }
            if explain || evidence {
                let report = crate::insights::investigation::explain(
                    &conn,
                    &rows[0],
                    evidence,
                    limit,
                    cursor.as_deref(),
                )?;
                if args.scope.json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&envelope(&conn, &scope, &report)?)?
                    );
                } else {
                    print!("{}", crate::insights::investigation::text(&report));
                }
            } else if args.scope.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&envelope(
                        &conn,
                        &scope,
                        work::WorkItemJson::from(&rows[0])
                    )?)?
                );
            } else {
                print!("{}", render_work_report(&rows[0]));
            }
        }
        WorkCommand::Link {
            from,
            to,
            kind,
            note,
        } => {
            let a = work::resolve_member(&conn, &from)?;
            let b = work::resolve_member(&conn, &to)?;
            for id in [&a, &b] {
                let current: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM derived_work_member WHERE identity_id=?1)",
                    [id],
                    |r| r.get(0),
                )?;
                if !current {
                    bail!("Choose current task identities; this member is stale");
                }
            }
            conn.execute(
                "UPDATE work_identity SET review_reason=NULL WHERE id IN (?1,?2)",
                params![a, b],
            )?;
            let id = work::insert_relation(
                &conn,
                &a,
                &b,
                &kind,
                "accepted",
                "manual",
                &note,
                Some(1.0),
            )?;
            println!("Linked {id}");
        }
        WorkCommand::Unlink { id } => {
            let id = work::resolve_member(&conn, &id)?;
            let count=conn.execute("UPDATE work_relation SET decision='rejected',source='manual',evidence='Manually detached' WHERE (from_id=?1 OR to_id=?1) AND kind IN ('continuation','reopens')",[id])?;
            println!("Detached {count} links");
        }
        WorkCommand::Suggestions => {
            let items = work::items(&conn)?;
            let ids: std::collections::BTreeSet<_> = items
                .iter()
                .filter(|w| scope.includes(w))
                .flat_map(|w| w.members.iter().map(|m| m.id.clone()))
                .collect();
            let rows: Vec<_> = work::relations(&conn)?
                .into_iter()
                .filter(|r| {
                    (r.decision == "suggested" || r.review_reason.is_some())
                        && (ids.contains(&r.from_id) || ids.contains(&r.to_id))
                })
                .collect();
            println!(
                "{}",
                serde_json::to_string_pretty(&envelope(
                    &conn,
                    &scope,
                    serde_json::json!({"relationships":rows,"saved_decisions":work::pending_decisions(&conn,scope.repo.as_deref())?})
                )?)?
            );
        }
        WorkCommand::Accept { id } => {
            work::decide(&conn, &id, true)?;
            println!("Accepted");
        }
        WorkCommand::Reject { id } => {
            work::decide(&conn, &id, false)?;
            println!("Rejected");
        }
    }
    Ok(())
}
pub fn milestone_time(conn: &Connection, at: &str) -> Result<String> {
    if at.len() == 10 {
        let (tz, _) = trends::timezone(conn, None)?;
        let date = chrono::NaiveDate::parse_from_str(at, "%Y-%m-%d")?;
        Ok(crate::insights::structure::ms_to_iso(trends::midnight(
            tz, date,
        )?))
    } else {
        Ok(chrono::DateTime::parse_from_rfc3339(at)?
            .with_timezone(&chrono::Utc)
            .to_rfc3339())
    }
}
pub fn run_changes(args: ChangesArgs) -> Result<()> {
    let conn = crate::db::open()?;
    let scope = args.scope.scope()?;
    match args.command.unwrap_or(ChangesCommand::List) {
        ChangesCommand::List => {
            let data = serde_json::json!({"milestones":setup::milestones(&conn,scope.repo.as_deref())?,"observations":setup::observations(&conn,scope.repo.as_deref())?});
            if args.scope.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&envelope(&conn, &scope, data)?)?
                );
            } else {
                for m in setup::milestones(&conn, scope.repo.as_deref())? {
                    println!("#{} {} · {} · {}", m.id, m.at, m.kind, m.title);
                }
                for o in setup::observations(&conn, scope.repo.as_deref())? {
                    println!(
                        "{} {} · {} · {} ({})",
                        o.id,
                        o.effective_at.as_deref().unwrap_or(&o.observed_at),
                        o.state,
                        o.identity,
                        o.source
                    );
                }
            }
        }
        ChangesCommand::Sessions => {
            let rows = setup::session_setups(&conn, scope.repo.as_deref())?;
            if args.scope.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&envelope(&conn, &scope, rows)?)?
                );
            } else {
                for s in rows {
                    println!(
                        "{} {}:{} · setup {}{} · {} files · {} · {}",
                        s.started_at.as_deref().unwrap_or("?"),
                        s.provider,
                        s.session_id,
                        &s.setup_fingerprint[..12],
                        if s.changed { " (changed)" } else { "" },
                        s.items,
                        s.model.as_deref().unwrap_or("unknown model"),
                        s.agent_version.as_deref().unwrap_or("unknown version")
                    );
                }
            }
        }
        ChangesCommand::Add(m) => {
            let id = setup::save_milestone(
                &conn,
                None,
                &m.title,
                &milestone_time(&conn, &m.at)?,
                scope.repo.as_deref(),
                &m.kind,
                &m.note,
                m.observation.as_deref(),
            )?;
            println!("Milestone #{id}");
        }
        ChangesCommand::Edit { id, milestone: m } => {
            setup::save_milestone(
                &conn,
                Some(id),
                &m.title,
                &milestone_time(&conn, &m.at)?,
                scope.repo.as_deref(),
                &m.kind,
                &m.note,
                m.observation.as_deref(),
            )?;
            println!("Updated #{id}");
        }
        ChangesCommand::Remove { id } => {
            if conn.execute("DELETE FROM change_milestone WHERE id=?1", [id])? == 0 {
                bail!("Milestone not found");
            }
            println!("Removed #{id}");
        }
        ChangesCommand::Capture {
            skill_root,
            timezone,
        } => {
            let (tz, _) = trends::timezone(&conn, timezone.as_deref())?;
            conn.execute(
                "INSERT OR REPLACE INTO analytics_setting VALUES('timezone',?1)",
                [tz.name()],
            )?;
            if !skill_root.is_empty() {
                conn.execute(
                    "INSERT OR REPLACE INTO analytics_setting VALUES('skill_roots',?1)",
                    [serde_json::to_string(&skill_root)?],
                )?;
            }
            let count = setup::capture(&conn, scope.repo.as_deref(), &[])?;
            println!("Captured {count} new observations · timezone {tz}");
        }
    }
    Ok(())
}
pub fn run_auto(conn: &Connection, args: AutoArgs) -> Result<()> {
    let mut scope = args.scope.scope()?;
    if args.scope.repo.is_none() {
        scope.repo = None;
    }
    let mut config = crate::classify::config::ClassifierConfig::load()?;
    if matches!(
        args.command,
        AutoCommand::Enable { .. } | AutoCommand::Disable
    ) && args.scope.repo.is_some()
    {
        bail!(
            "Classifier enable/disable applies globally. Omit --repo; use allow_projects/deny_projects to exclude specific projects."
        );
    }
    match args.command {
        AutoCommand::Status => {
            let mut result = envelope(
                conn,
                &scope,
                crate::classify::automatic::status(conn, scope.repo.as_deref(), &config)?,
            )?;
            result["automatic_classification"] = serde_json::json!({"enabled":config.enabled,"backend":config.backend,"model":config.model_name(),"destination":crate::classify::backend::destination(&config),"max_run_requests":config.request_limit(None),"scope":"all_ingested_projects","monthly_budget_usd":config.monthly_budget_usd,"project_monthly_budget_usd":config.project_monthly_budget_usd,"max_run_usd":config.max_run_usd,"backfill_days":config.backfill_days,"allow_projects":config.allow_projects,"deny_projects":config.deny_projects});
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
        AutoCommand::Enable {
            monthly_budget,
            project_monthly_budget,
            max_run_usd,
            backfill_days,
        } => {
            if let Some(value) = monthly_budget {
                config.monthly_budget_usd = value;
            }
            if let Some(value) = project_monthly_budget {
                config.project_monthly_budget_usd = value;
            }
            if let Some(value) = max_run_usd {
                config.max_run_usd = value;
            }
            if let Some(value) = backfill_days {
                config.backfill_days = value;
            }
            for value in [
                config.monthly_budget_usd,
                config.project_monthly_budget_usd,
                config.max_run_usd,
            ] {
                if !value.is_finite() || value <= 0.0 {
                    bail!("Spending caps must be positive finite amounts");
                }
            }
            config.enabled = true;
            config.save()?;
            crate::classify::automatic::ensure_projects(conn, &config)?;
            if backfill_days.is_some() {
                let since = (chrono::Utc::now()
                    - chrono::Duration::days(config.backfill_days as i64))
                .to_rfc3339();
                conn.execute("UPDATE classifier_auto_project SET since=?1 WHERE julianday(since)>julianday(?1)",[since])?;
            }
            let caps = if config.backend.is_local() {
                format!(
                    "At most {} requests per ingest, no OpenRouter spending;",
                    config.request_limit(None).unwrap_or_default()
                )
            } else {
                format!(
                    "Global monthly cap ${:.2}; default project monthly cap ${:.2}; run cap ${:.2};",
                    config.monthly_budget_usd,
                    config.project_monthly_budget_usd,
                    config.max_run_usd
                )
            };
            println!(
                "Enabled the external classifier globally. All current and future ingested projects are covered, subject to project exclusions and spending caps. Future ingestion sends eligible redacted excerpts. {caps} initial backfill {} days. No content sent by this command.",
                config.backfill_days
            );
            println!("{}", crate::classify::backend::notice(&config));
            if let Some(reason) = crate::classify::backend::blocked_reason(&config)? {
                if config.backend.is_local() {
                    println!("Classification pending: {reason}");
                } else {
                    println!(
                        "Classification pending: configure the classifier API key before ingestion can send excerpts."
                    );
                }
            }
        }
        AutoCommand::Disable => {
            config.enabled = false;
            config.save()?;
            println!(
                "Disabled automatic classification globally. Existing labels and spending history are retained."
            );
        }
        AutoCommand::Limits {
            monthly_budget,
            max_run_usd,
            backfill_days,
        } => {
            let project_scope = args.scope.scope()?;
            let repo = project_scope.repo.as_deref().ok_or_else(|| {
                anyhow::anyhow!("Choose a project with --repo or run inside its repository")
            })?;
            let previous = crate::classify::automatic::status(conn, Some(repo), &config)?
                .into_iter()
                .next();
            let budget = monthly_budget.unwrap_or_else(|| {
                previous
                    .as_ref()
                    .map_or(config.project_monthly_budget_usd, |p| p.monthly_budget)
            });
            let run_cap = max_run_usd.unwrap_or_else(|| {
                previous
                    .as_ref()
                    .map_or(config.max_run_usd, |p| p.max_run_usd)
            });
            crate::classify::automatic::configure_limits(
                conn,
                repo,
                budget,
                run_cap,
                backfill_days.unwrap_or(config.backfill_days),
            )?;
            if backfill_days.is_none()
                && let Some(previous) = previous
            {
                conn.execute(
                    "UPDATE classifier_auto_project SET since=?2 WHERE repo_root=?1",
                    rusqlite::params![repo, previous.since],
                )?;
            }
            println!(
                "Updated limits and historical coverage for {repo}. Global classifier activation is unchanged."
            );
        }
    }
    Ok(())
}
