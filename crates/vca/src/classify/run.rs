//! Classification runs: plan, preview and send.
//!
//! Order per run: segmentation (which task each user turn belongs to,
//! sequential within a session) → structure refresh → exchange feedback →
//! task labels → completion turn → full insight refresh. Every answer is
//! cached by content, so re-running only sends what changed.

use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::classify::client::{
    Answer, DecisionClient, DecisionRequest, ErrorKind, answer_valid, band,
};
use crate::classify::config::{Backend, ClassifierConfig};
use crate::classify::heuristic::{task_unit_key, turn_unit_key};
use crate::classify::questions::{
    QUESTION_SET_VERSION, SKILL_QUESTION_VERSION, completion_question, exchange_questions,
    goal_shift_questions, rework_question, skill_follow_through_question, task_assignment_question,
    task_label_questions, turn_questions, work_start_question,
};
use crate::classify::state::{
    BuiltState, Level, TurnFacts, assignment_state, conversation_state, estimate_tokens,
    exchange_state, head_tail, load_turns, redact, task_state, turn_option,
};

const MAX_COMPLETION_OPTIONS: usize = 250;
/// User turns judged per batched segmentation request.
const SEGMENT_BATCH_TURNS: usize = 30;
/// Shortest message that counts as a repeated request. Shorter repeats ("go",
/// "continue") are replies, not requests.
const REPEAT_MIN_CHARS: usize = 80;
/// Most text a re-sent message may add after the earlier one and still count
/// as a repeat ("…, it's a bug fix"). A longer addition can be new work, so the
/// classifier is asked.
const REPEAT_MAX_ADDED_CHARS: usize = 120;

/// Turns (by position) whose message repeats an earlier turn's message word
/// for word, alone or with a short addition after it, mapped to the first such
/// earlier turn. A platform re-run or a re-sent prompt continues the goal it
/// repeats, so it is not asked about.
fn repeated_requests(turns: &[TurnFacts]) -> BTreeMap<usize, usize> {
    let mut earlier: Vec<(usize, String)> = Vec::new();
    let mut repeats = BTreeMap::new();
    for (position, turn) in turns.iter().enumerate() {
        let text = turn.user.split_whitespace().collect::<Vec<_>>().join(" ");
        if text.chars().count() < REPEAT_MIN_CHARS {
            continue;
        }
        let repeated = earlier.iter().find(|(_, before)| {
            text == *before
                || text.strip_prefix(before.as_str()).is_some_and(|rest| {
                    rest.starts_with([' ', ',', '.', ';', ':', '!', '?'])
                        && rest.chars().count() <= REPEAT_MAX_ADDED_CHARS
                })
        });
        match repeated {
            Some((first, _)) => {
                repeats.insert(position, *first);
            }
            None => earlier.push((position, text)),
        }
    }
    repeats
}

/// Turn positions that batched segmentation asks about: every turn after the
/// first that is neither overridden nor a repeated request.
fn segment_judged(
    turns: &[TurnFacts],
    overrides: &BTreeMap<i64, i64>,
    repeats: &BTreeMap<usize, usize>,
) -> Vec<usize> {
    (1..turns.len())
        .filter(|position| {
            !overrides.contains_key(&turns[*position].index) && !repeats.contains_key(position)
        })
        .collect()
}

/// The task label questions for one request: all of them, or with the outcome
/// question split into its own request (`outcome_only` picks that request).
fn split_task_questions(
    mut questions: Map<String, Value>,
    split_outcome: bool,
    outcome_only: bool,
) -> Map<String, Value> {
    if !split_outcome {
        return questions;
    }
    let outcome = questions.remove("outcome");
    if outcome_only {
        outcome
            .map(|q| Map::from_iter([("outcome".to_string(), q)]))
            .unwrap_or_default()
    } else {
        questions
    }
}

#[derive(Debug, Clone)]
pub struct SessionRef {
    pub provider: String,
    pub session_id: String,
    pub repo_root: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub struct Passes {
    pub segment: bool,
    pub feedback: bool,
    pub labels: bool,
    pub completion: bool,
    pub rework: bool,
    pub stages: bool,
    pub skills: bool,
    pub prs: bool,
    /// Whether each conversation's first request continues earlier work.
    pub starts: bool,
}

impl Passes {
    pub const ALL: Self = Self {
        segment: true,
        feedback: true,
        labels: true,
        completion: true,
        rework: true,
        stages: true,
        skills: true,
        prs: true,
        starts: true,
    };

    pub fn parse(value: &str) -> Option<Self> {
        let mut passes = Self {
            segment: false,
            feedback: false,
            labels: false,
            completion: false,
            rework: false,
            stages: false,
            skills: false,
            prs: false,
            starts: false,
        };
        for part in value.split(',').map(str::trim) {
            match part {
                "all" => return Some(Self::ALL),
                "segment" | "segmentation" => passes.segment = true,
                "feedback" | "exchanges" => passes.feedback = true,
                "labels" | "tasks" => passes.labels = true,
                "completion" => passes.completion = true,
                "rework" | "relations" => passes.rework = true,
                "stages" | "stage" => passes.stages = true,
                "skills" => passes.skills = true,
                "prs" => passes.prs = true,
                "starts" | "work_starts" => passes.starts = true,
                _ => return None,
            }
        }
        Some(passes)
    }
}

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub level: Level,
    pub max_usd: f64,
    /// Stop after this many requests; `None` is unlimited.
    pub max_requests: Option<usize>,
    pub passes: Passes,
    /// Count units and tokens without sending anything.
    pub dry_run: bool,
    pub dispatch_seconds: Option<u64>,
    pub job_id: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct RunSummary {
    pub run_id: Option<i64>,
    pub job_id: Option<i64>,
    pub backend: Backend,
    /// The model asked, as stored with its answers.
    pub model: String,
    pub sessions: usize,
    pub excluded_projects: usize,
    pub units: BTreeMap<String, usize>,
    /// Requests a plan would send, or a run has sent, failed ones included.
    pub requests: usize,
    pub max_requests: Option<usize>,
    /// Requests that were answered.
    pub sent: usize,
    pub cached: usize,
    pub failed: usize,
    pub invalid_answers: usize,
    pub degraded: usize,
    pub redactions: usize,
    pub est_tokens: usize,
    pub est_usd: f64,
    pub input_tokens: i64,
    pub cost_usd: f64,
    pub budget_usd: f64,
    pub tasks_split: usize,
    pub completions: usize,
    pub completion_decisions: usize,
    pub new_completions: usize,
    pub stopped: Option<String>,
    /// Why the latest failed request failed.
    pub last_error: Option<String>,
}

struct Asked {
    answers: BTreeMap<String, (Answer, &'static str)>,
}

type Builder<'a> = dyn Fn(Level) -> (BuiltState, Map<String, Value>) + 'a;

struct Runner<'a> {
    conn: &'a Connection,
    client: Option<&'a dyn DecisionClient>,
    config: &'a ClassifierConfig,
    level: Level,
    run_id: Option<i64>,
    budget: f64,
    summary: RunSummary,
    deadline: Option<Instant>,
    prepaid: bool,
    prefetched: BTreeSet<String>,
    job_id: Option<i64>,
    prefetched_tasks: BTreeSet<String>,
    /// Settings and client for the task outcome question when it has its own
    /// model; `None` asks it with the other task labels.
    outcome: Option<(&'a ClassifierConfig, Option<&'a dyn DecisionClient>)>,
}

pub fn monthly_spend(conn: &Connection) -> Result<f64> {
    Ok(conn.query_row(
        "SELECT COALESCE(SUM(cost_usd), 0) FROM classifier_run
         WHERE started_at >= datetime('now', 'start of month')",
        [],
        |row| row.get(0),
    )?)
}

/// Count what a run would send (nothing is sent).
pub fn plan(
    conn: &Connection,
    config: &ClassifierConfig,
    sessions: &[SessionRef],
    level: Level,
) -> Result<RunSummary> {
    plan_passes(conn, config, sessions, level, Passes::ALL)
}
pub fn plan_passes(
    conn: &Connection,
    config: &ClassifierConfig,
    sessions: &[SessionRef],
    level: Level,
    passes: Passes,
) -> Result<RunSummary> {
    execute(
        conn,
        None,
        config,
        sessions,
        &RunOptions {
            level,
            max_usd: f64::INFINITY,
            max_requests: None,
            passes,
            dry_run: true,
            dispatch_seconds: None,
            job_id: None,
        },
    )
}

pub fn run(
    conn: &Connection,
    client: &dyn DecisionClient,
    config: &ClassifierConfig,
    sessions: &[SessionRef],
    options: &RunOptions,
) -> Result<RunSummary> {
    // Serialize all entry points, including TUI and automatic runs. SQLite is not
    // held in a write transaction during network calls.
    static RUN_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = RUN_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let database: String = conn.query_row(
        "SELECT file FROM pragma_database_list WHERE name='main'",
        [],
        |r| r.get(0),
    )?;
    let _file_lock = if database.is_empty() {
        None
    } else {
        use fs2::FileExt;
        let path = std::path::Path::new(&database).with_extension("classifier.lock");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)?;
        file.try_lock_exclusive().map_err(|_| {
            anyhow::anyhow!("Another classification run is active; retry after it finishes")
        })?;
        Some(file)
    };
    let before: i64 = conn.query_row(
        "SELECT COALESCE(MAX(id),0) FROM classification_job",
        [],
        |r| r.get(0),
    )?;
    let result = execute(conn, Some(client), config, sessions, options);
    if let Err(error) = &result {
        if let Some(id) = options.job_id {
            conn.execute("UPDATE classification_job SET state='pending',error=?2,updated_at=datetime('now') WHERE id=?1",params![id,error.to_string()])?;
        } else {
            conn.execute("UPDATE classification_job SET state='pending',error=?2,updated_at=datetime('now') WHERE id>?1 AND state='running'",params![before,error.to_string()])?;
        }
    }
    result
}

fn execute(
    conn: &Connection,
    client: Option<&dyn DecisionClient>,
    config: &ClassifierConfig,
    sessions: &[SessionRef],
    options: &RunOptions,
) -> Result<RunSummary> {
    let remaining_job = options
        .job_id
        .map(|id| {
            conn.query_row(
                "SELECT max_usd-spent_usd FROM classification_job WHERE id=?1",
                [id],
                |r| r.get::<_, f64>(0),
            )
        })
        .transpose()?
        .unwrap_or(f64::INFINITY)
        .max(0.0);
    let budget = if options.dry_run {
        f64::INFINITY
    } else {
        options
            .max_usd
            .min(remaining_job)
            .min((config.monthly_budget_usd - monthly_spend(conn)?).max(0.0))
    };
    let job_id = if options.dry_run {
        None
    } else if let Some(id) = options.job_id {
        Some(id)
    } else {
        conn.execute("INSERT INTO classification_job(created_at,updated_at,state,passes,level,policy,max_usd) VALUES(datetime('now'),datetime('now'),'running',?1,?2,?3,?4)",params![options.passes.names(),options.level.as_str(),job_policy(config),options.max_usd])?;
        Some(conn.last_insert_rowid())
    };
    if let Some(id) = job_id {
        conn.execute("UPDATE classification_job SET state='running',updated_at=datetime('now'),error=NULL WHERE id=?1",[id])?;
        for session in sessions {
            conn.execute("INSERT OR IGNORE INTO classification_job_unit(job_id,provider,session_id,repo_root,fingerprint,state,pass) VALUES(?1,?2,?3,?4,?5,'pending','session')",params![id,session.provider,session.session_id,session.repo_root,session_fingerprint(conn,session)?])?;
        }
    }
    let outcome_config = if options.passes.labels {
        config.outcome_config()
    } else {
        None
    };
    // Unit tests answer the outcome question with the scripted client.
    let outcome_owned = match (&outcome_config, client) {
        (Some(outcome), Some(_)) if !options.dry_run && !cfg!(test) => {
            Some(crate::classify::backend::client(outcome)?)
        }
        _ => None,
    };
    let outcome_client: Option<&dyn DecisionClient> = if cfg!(test) {
        client
    } else {
        outcome_owned.as_deref()
    };
    let mut runner = Runner {
        conn,
        client: if options.dry_run { None } else { client },
        outcome: outcome_config.as_ref().map(|c| (c, outcome_client)),
        config,
        level: options.level,
        run_id: None,
        budget,
        summary: RunSummary {
            budget_usd: budget,
            job_id,
            backend: config.backend,
            model: config.model_name(),
            max_requests: options.max_requests,
            ..RunSummary::default()
        },
        deadline: options
            .dispatch_seconds
            .map(|s| Instant::now() + Duration::from_secs(s)),
        prepaid: false,
        prefetched: BTreeSet::new(),
        prefetched_tasks: BTreeSet::new(),
        job_id,
    };
    if !options.dry_run {
        conn.execute(
            "INSERT INTO classifier_run(model, endpoint, question_set_version, level, status)
             VALUES (?1, ?2, ?3, ?4, 'running')",
            params![
                config.model_name(),
                config.endpoint_name(),
                QUESTION_SET_VERSION,
                options.level.as_str()
            ],
        )?;
        runner.run_id = Some(conn.last_insert_rowid());
        runner.summary.run_id = runner.run_id;
    }

    let mut selected: Vec<(&SessionRef, Vec<TurnFacts>)> = Vec::new();
    for session in sessions {
        if !config.project_allowed(session.repo_root.as_deref()) {
            runner.summary.excluded_projects += 1;
            continue;
        }
        let turns = load_turns(conn, &session.provider, &session.session_id)?;
        if turns.is_empty() {
            continue;
        }
        selected.push((session, turns));
    }
    runner.summary.sessions = selected.len();

    let segment = options.passes.segment && options.level > Level::EvidenceOnly;
    if segment || options.passes.stages {
        let mut changed = false;
        for (session, turns) in &selected {
            if runner.stopped() {
                break;
            }
            changed |= if segment && !options.passes.stages {
                runner.segment_session_batched(session, turns)?
            } else {
                runner.segment_session(session, turns, segment, options.passes.stages)?
            };
        }
        if changed && !options.dry_run {
            crate::insights::refresh_structure(conn)?;
        }
    }
    if options.passes.feedback && options.level > Level::EvidenceOnly {
        for (session, turns) in &selected {
            if runner.stopped() {
                break;
            }
            runner.feedback_session(session, turns)?;
        }
    }
    if options.passes.labels || options.passes.completion {
        let split = runner.outcome.is_some();
        let mut units: Vec<(&SessionRef, TaskUnit)> = Vec::new();
        for (session, turns) in &selected {
            let shared = Arc::new(turns.clone());
            for task in load_tasks(conn, session)? {
                for (enabled, kind) in [
                    (options.passes.labels, "task"),
                    (options.passes.labels && split, "task_outcome"),
                    (options.passes.completion, "task_completion"),
                ] {
                    if enabled {
                        units.push((
                            *session,
                            TaskUnit {
                                kind,
                                split_outcome: split,
                                key: task_unit_key(
                                    &session.provider,
                                    &session.session_id,
                                    task.index,
                                ),
                                task: task.clone(),
                                turns: shared.clone(),
                                repo: session.repo_root.clone(),
                            },
                        ));
                    }
                }
            }
        }
        // Under a request cap, every conversation's first goal comes before later ones.
        units.sort_by_key(|(_, unit)| unit.task.index);
        if !options.dry_run && config.concurrency > 1 {
            let mut at = 0;
            while at < units.len() {
                let index = units[at].1.task.index;
                let end = units[at..]
                    .iter()
                    .position(|(_, unit)| unit.task.index != index)
                    .map_or(units.len(), |n| at + n);
                let (outcome, main): (Vec<&TaskUnit>, Vec<&TaskUnit>) = units[at..end]
                    .iter()
                    .map(|(_, unit)| unit)
                    .partition(|unit| unit.kind == "task_outcome");
                runner.prefetch_tasks(&main)?;
                runner.with_outcome(|runner| runner.prefetch_tasks(&outcome))?;
                at = end;
            }
        }
        for (session, unit) in &units {
            if runner.stopped() && !runner.prefetched_tasks.contains(&unit.key) {
                continue;
            }
            match unit.kind {
                "task_completion" => runner.complete_task(session, &unit.turns, &unit.task)?,
                "task_outcome" => {
                    runner.with_outcome(|runner| {
                        runner.ask_counted(unit.kind, unit.store_kind(), &unit.key, &|level| {
                            unit.build(level)
                        })
                    })?;
                }
                _ => {
                    runner.ask_counted(unit.kind, unit.store_kind(), &unit.key, &|level| {
                        unit.build(level)
                    })?;
                }
            }
        }
    }

    if options.passes.prs {
        runner.classify_prs(sessions)?;
    }
    if options.passes.skills {
        for (session, turns) in &selected {
            for task in load_tasks(conn, session)? {
                runner.classify_skills(session, turns, &task)?;
            }
        }
    }
    if options.passes.rework {
        let selected_keys: Vec<(String, String)> = selected
            .iter()
            .map(|(session, _)| (session.provider.clone(), session.session_id.clone()))
            .collect();
        for relation in load_relations(conn)? {
            if selected_keys.contains(&(relation.to.0.clone(), relation.to.1.clone())) {
                runner.classify_relation(&relation)?;
            }
        }
    }

    if options.passes.starts {
        // New tasks need goal-member identities before they can be joined.
        if !options.dry_run && (runner.summary.sent > 0 || options.passes.rework) {
            crate::insights::refresh(conn)?;
        }
        if runner.classify_work_starts(&selected)? && !options.dry_run {
            crate::insights::refresh(conn)?;
        }
    }
    runner.summary.est_usd = config.estimate_usd(runner.summary.est_tokens);
    if let Some(run_id) = runner.run_id {
        let summary = &runner.summary;
        let status = match &summary.stopped {
            Some(reason) if reason.starts_with("aborted") => "aborted",
            Some(_) => "budget_reached",
            None => "completed",
        };
        conn.execute(
            "UPDATE classifier_run SET finished_at = datetime('now'), units_planned = ?2,
                 units_sent = ?3, units_cached = ?4, input_tokens = ?5, cost_usd = ?6,
                 status = ?7, error = ?8
             WHERE run_id = ?1",
            params![
                run_id,
                summary.units.values().sum::<usize>() as i64,
                summary.sent as i64,
                summary.cached as i64,
                summary.input_tokens,
                summary.cost_usd,
                status,
                summary.stopped
            ],
        )?;
        if summary.sent > 0 || summary.cached > 0 {
            crate::insights::refresh(conn)?;
        }
    }
    if let Some(id) = job_id {
        let state = if runner.summary.stopped.is_none()
            && runner.summary.failed == 0
            && runner.summary.invalid_answers == 0
        {
            "completed"
        } else {
            "pending"
        };
        conn.execute("UPDATE classification_job SET state=?2,updated_at=datetime('now'),error=?3 WHERE id=?1",params![id,state,runner.summary.stopped])?;
        if state == "completed" {
            conn.execute("UPDATE classification_job_unit SET state='completed',error=NULL WHERE job_id=?1 AND pass='session'",[id])?;
        }
    }
    Ok(runner.summary)
}

impl Passes {
    pub const CORE: Self = Self {
        segment: true,
        feedback: true,
        labels: true,
        completion: true,
        rework: false,
        stages: true,
        skills: false,
        prs: true,
        starts: true,
    };
    pub fn names(self) -> String {
        [
            (self.segment, "segment"),
            (self.feedback, "feedback"),
            (self.labels, "labels"),
            (self.completion, "completion"),
            (self.stages, "stages"),
            (self.rework, "rework"),
            (self.skills, "skills"),
            (self.prs, "prs"),
            (self.starts, "starts"),
        ]
        .into_iter()
        .filter_map(|(enabled, name)| enabled.then_some(name))
        .collect::<Vec<_>>()
        .join(",")
    }
}

// SQLite otherwise favors scanning the provider's ordered fact index for each
// conversation. Keep session selection first, then perform indexed fact lookups.
const SESSION_FINGERPRINT_QUERIES: [&str; 2] = [
    "SELECT COALESCE(m.message_key,'')||':'||COALESCE(m.message_ts,'')||':'||m.role||':'||m.content FROM metadata_sessions s CROSS JOIN fact_session_message m ON m.provider=s.provider AND m.session_id=s.session_id WHERE s.provider=?1 AND (s.root_session_id=?2 OR (s.root_session_id IS NULL AND s.session_id=?2)) ORDER BY m.session_id,m.message_index",
    "SELECT t.call_key||':'||COALESCE(t.ts,'')||':'||t.tool_name||':'||COALESCE(t.target,'')||':'||t.status||COALESCE(':'||t.issue_read,'') FROM metadata_sessions s CROSS JOIN fact_session_tool_call t ON t.provider=s.provider AND t.session_id=s.session_id WHERE s.provider=?1 AND (s.root_session_id=?2 OR (s.root_session_id IS NULL AND s.session_id=?2)) ORDER BY t.session_id,t.call_index",
];

pub fn session_fingerprint(conn: &Connection, session: &SessionRef) -> Result<String> {
    let mut material = super::request::VERSION.to_owned();
    for sql in SESSION_FINGERPRINT_QUERIES {
        for value in conn
            .prepare(sql)?
            .query_map(params![session.provider, session.session_id], |r| {
                r.get::<_, String>(0)
            })?
        {
            material.push_str(&value?);
            material.push('\0');
        }
    }
    Ok(format!("{:x}", md5::compute(material)))
}

pub fn job_policy(config: &ClassifierConfig) -> String {
    format!(
        "{}|{}|{}|{}|{}",
        QUESTION_SET_VERSION,
        SKILL_QUESTION_VERSION,
        config.model_name(),
        config.endpoint_name(),
        config.level().as_str()
    )
}
pub fn resume_job(
    conn: &Connection,
    id: i64,
    config: &ClassifierConfig,
) -> Result<(Vec<SessionRef>, RunOptions)> {
    let (state,passes,level,policy,max,spent):(String,String,String,String,f64,f64)=conn.query_row("SELECT state,passes,level,policy,max_usd,spent_usd FROM classification_job WHERE id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)))?;
    anyhow::ensure!(
        state != "completed",
        "Classification job is already complete"
    );
    anyhow::ensure!(
        policy == job_policy(config),
        "Classifier policy changed; start a new run"
    );
    anyhow::ensure!(
        config.backend.is_local() || spent < max,
        "This job reached its spending cap; start an explicit new run to extend work"
    );
    let sessions=conn.prepare("SELECT provider,session_id,repo_root FROM classification_job_unit WHERE job_id=?1 AND pass='session' ORDER BY rowid")?.query_map([id],|r|Ok(SessionRef{provider:r.get(0)?,session_id:r.get(1)?,repo_root:r.get(2)?}))?.collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((
        sessions,
        RunOptions {
            level: Level::parse(&level)
                .ok_or_else(|| anyhow::anyhow!("Invalid saved content level"))?,
            max_usd: max - spent,
            max_requests: config.request_limit(None),
            passes: Passes::parse(&passes)
                .ok_or_else(|| anyhow::anyhow!("Invalid saved passes"))?,
            dry_run: false,
            dispatch_seconds: None,
            job_id: Some(id),
        },
    ))
}

struct ResponseTransaction<'a> {
    conn: &'a Connection,
    done: bool,
}
impl<'a> ResponseTransaction<'a> {
    fn new(conn: &'a Connection) -> Result<Self> {
        conn.execute_batch("SAVEPOINT classifier_response")?;
        Ok(Self { conn, done: false })
    }
    fn commit(mut self) -> Result<()> {
        self.conn.execute_batch("RELEASE classifier_response")?;
        self.done = true;
        Ok(())
    }
}
impl Drop for ResponseTransaction<'_> {
    fn drop(&mut self) {
        if !self.done {
            let _ = self
                .conn
                .execute_batch("ROLLBACK TO classifier_response; RELEASE classifier_response");
        }
    }
}

struct TaskUnit {
    /// `task` (labels), `task_outcome` (the outcome question alone) or
    /// `task_completion`.
    kind: &'static str,
    /// Whether the outcome question has its own request.
    split_outcome: bool,
    key: String,
    task: TaskRef,
    turns: Arc<Vec<TurnFacts>>,
    repo: Option<String>,
}
impl TaskUnit {
    /// Unit kind the answers are stored under.
    fn store_kind(&self) -> &'static str {
        if self.kind == "task_outcome" {
            "task"
        } else {
            self.kind
        }
    }

    fn build(&self, level: Level) -> (BuiltState, Map<String, Value>) {
        let mut built = task_state(
            &self.task.harness,
            &self.turns,
            &self.task.turns,
            self.task.commits,
            self.task.subagents,
            &self.task.commit_signals,
            level,
        );
        if self.kind == "task" || self.kind == "task_outcome" {
            let questions = split_task_questions(
                task_label_questions(built.level),
                self.split_outcome,
                self.kind == "task_outcome",
            );
            return (built, questions);
        }
        let task_turns: Vec<_> = self
            .turns
            .iter()
            .filter(|t| self.task.turns.contains(&t.index))
            .collect();
        let skip = task_turns.len().saturating_sub(MAX_COMPLETION_OPTIONS);
        let mut redactions = 0;
        let options: Vec<_> = task_turns[skip..]
            .iter()
            .map(|t| (t.index, turn_option(t, built.level, &mut redactions)))
            .collect();
        built.redactions += redactions;
        (built, completion_question(&options))
    }
}
struct ReplyClient<'a> {
    response: Mutex<
        Option<
            std::result::Result<
                crate::classify::client::DecisionResponse,
                crate::classify::client::ClientError,
            >,
        >,
    >,
    fallback: &'a dyn DecisionClient,
}
impl DecisionClient for ReplyClient<'_> {
    fn decide(
        &self,
        request: &DecisionRequest,
    ) -> std::result::Result<
        crate::classify::client::DecisionResponse,
        crate::classify::client::ClientError,
    > {
        if let Some(response) = self
            .response
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            response
        } else {
            self.fallback.decide(request)
        }
    }
}
impl Runner<'_> {
    /// Runs `f` with the outcome question's settings and client, when the
    /// outcome has its own model; otherwise does nothing.
    fn with_outcome<R>(&mut self, f: impl FnOnce(&mut Self) -> Result<R>) -> Result<Option<R>> {
        let Some((config, client)) = self.outcome else {
            return Ok(None);
        };
        let saved = (self.config, self.client);
        self.config = config;
        self.client = if self.client.is_some() { client } else { None };
        let result = f(self);
        (self.config, self.client) = saved;
        result.map(Some)
    }

    fn record_job_unit(
        &self,
        kind: &str,
        unit_key: &str,
        fingerprint: &str,
        state: &str,
        error: Option<&str>,
    ) -> Result<()> {
        if let Some(job) = self.job_id {
            let parts: Vec<_> = unit_key.split('|').collect();
            let provider = parts.first().copied().unwrap_or(kind);
            let session = parts.get(1).copied().unwrap_or(unit_key);
            self.conn.execute("INSERT INTO classification_job_unit(job_id,provider,session_id,repo_root,fingerprint,state,pass,error) VALUES(?1,?2,?3,NULL,?4,?5,?6,?7) ON CONFLICT(job_id,provider,session_id,pass) DO UPDATE SET fingerprint=excluded.fingerprint,state=excluded.state,error=excluded.error",params![job,provider,session,fingerprint,state,format!("{kind}:{}",parts.get(2).copied().unwrap_or(unit_key)),error])?;
        }
        Ok(())
    }
    fn prefetch_tasks(&mut self, units: &[&TaskUnit]) -> Result<()> {
        let Some(client) = self.client else {
            return Ok(());
        };
        let concurrency = self.config.parallel_requests();
        let mut at = 0;
        while at < units.len() && !self.stopped() {
            if self.deadline.is_some_and(|d| Instant::now() >= d) {
                self.summary.stopped = Some(
                    "dispatch time budget reached; resume the saved classification job".into(),
                );
                break;
            }
            let mut indices = vec![];
            let mut requests = vec![];
            let mut reserved = 0.0;
            let mut project_reserved: BTreeMap<String, f64> = BTreeMap::new();
            while at < units.len() && requests.len() < concurrency {
                let index = at;
                at += 1;
                let unit = &units[index];
                let (built, questions) = unit.build(self.level);
                let key = cache_key(
                    &self.config.model_name(),
                    built.level,
                    &questions,
                    &built.state,
                );
                if self
                    .cached(unit.store_kind(), &unit.key, &key, &questions)?
                    .is_some()
                {
                    continue;
                }
                if self.request_limit_reached(requests.len()) {
                    break;
                }
                let request = DecisionRequest {
                    model: self.config.model_name(),
                    state: built.state,
                    questions,
                    provider: self.config.provider.clone(),
                };
                let estimate = self.config.estimate_usd(estimate_tokens(&request.body()));
                if self.summary.cost_usd + reserved + estimate > self.budget {
                    self.summary.stopped = Some(
                        "run budget reached; resume pending work within remaining limits".into(),
                    );
                    break;
                }
                let repo = crate::insights::observation::canonical_repo(
                    self.conn,
                    unit.repo
                        .as_deref()
                        .unwrap_or(super::automatic::UNATTRIBUTED_PROJECT),
                )?;
                let cap = super::automatic::project_cap(
                    self.conn,
                    &repo,
                    self.config.project_monthly_budget_usd,
                )?;
                if !self.config.backend.is_local()
                    && super::automatic::project_spend(self.conn, &repo)?
                        + project_reserved.get(&repo).copied().unwrap_or(0.0)
                        + estimate
                        > cap
                {
                    self.summary.stopped = Some(format!("project budget reached: {repo}"));
                    break;
                }
                reserved += estimate;
                *project_reserved.entry(repo).or_default() += estimate;
                indices.push(index);
                requests.push(request);
            }
            if requests.is_empty() {
                continue;
            }
            self.summary.requests += requests.len();
            let mut error = None;
            client.decide_many(&requests, &mut |index, response| {
                let unit = &units[indices[index]];
                let reply = ReplyClient {
                    response: Mutex::new(Some(response)),
                    fallback: client,
                };
                let mut child = Runner {
                    conn: self.conn,
                    client: Some(&reply),
                    config: self.config,
                    level: self.level,
                    run_id: self.run_id,
                    budget: self.budget,
                    summary: self.summary.clone(),
                    deadline: self.deadline,
                    prepaid: true,
                    prefetched: BTreeSet::new(),
                    prefetched_tasks: BTreeSet::new(),
                    job_id: self.job_id,
                    outcome: None,
                };
                let result = child.ask_counted(unit.kind, unit.store_kind(), &unit.key, &|level| {
                    unit.build(level)
                });
                self.summary = child.summary;
                self.prefetched_tasks.insert(unit.key.clone());
                let (built, questions) = unit.build(self.level);
                self.prefetched.insert(cache_key(
                    &self.config.model_name(),
                    built.level,
                    &questions,
                    &built.state,
                ));
                if let Err(e) = result {
                    error = Some(e);
                }
            });
            if let Some(e) = error {
                return Err(e);
            }
        }
        Ok(())
    }
    fn classify_prs(&mut self, sessions: &[SessionRef]) -> Result<()> {
        use crate::insights::{delivery, observation};
        let roots: BTreeSet<_> = sessions
            .iter()
            .filter_map(|s| s.repo_root.as_deref())
            .map(|r| observation::canonical_repo(self.conn, r))
            .collect::<Result<_>>()?;
        for pr in delivery::prs(self.conn)? {
            if !roots.contains(&observation::canonical_repo(self.conn, &pr.repo_key)?) {
                continue;
            }
            let (source_intent, source) = delivery::intent(self.conn, &pr)?;
            if source == "override" || source == "mapping" {
                let _ = source_intent;
                continue;
            }
            let build = |level: Level| {
                let text = format!("{}\n{}", pr.title, pr.description);
                let text = if level == Level::EvidenceOnly {
                    String::new()
                } else if level == Level::Full {
                    text
                } else {
                    crate::classify::state::strip_code_blocks(&text)
                };
                let (text, redactions) = redact(&head_tail(&text, 12000));
                (
                    BuiltState {
                        state: json!({"pull_request":{"title_and_description":text,"labels":pr.labels,"state":pr.state,"files":pr.files}}),
                        level,
                        redactions,
                        est_tokens: 0,
                    },
                    crate::classify::questions::pr_questions(),
                )
            };
            if let Some(asked) = self.ask("pr", &pr.id, &build)?
                && let Some((answer, band)) = asked.answers.get("intent")
                && matches!(*band, "confident" | "tentative")
                && let Some(label) = answer.label.as_deref()
            {
                delivery::set_intent(self.conn, &pr.id, label, "classifier")?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct TaskRef {
    index: i64,
    turns: Vec<i64>,
    harness: String,
    commits: i64,
    subagents: i64,
    commit_signals: super::heuristic::TaskCommitSignals,
}

fn load_tasks(conn: &Connection, session: &SessionRef) -> Result<Vec<TaskRef>> {
    let commit_signals =
        load_commit_signals_for_session(conn, &session.provider, &session.session_id)?;
    let mut stmt = conn.prepare(
        "SELECT task_index, COALESCE(turn_list, ''), harness, commits, subagents FROM derived_task
         WHERE provider = ?1 AND session_id = ?2 ORDER BY task_index",
    )?;
    let rows = stmt.query_map(params![session.provider, session.session_id], |row| {
        let index: i64 = row.get(0)?;
        Ok(TaskRef {
            index,
            turns: row
                .get::<_, String>(1)?
                .split(',')
                .filter_map(|value| value.trim().parse().ok())
                .collect(),
            harness: row.get(2)?,
            commits: row.get(3)?,
            subagents: row.get(4)?,
            commit_signals: commit_signals.get(&index).cloned().unwrap_or_default(),
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// Same evidence as `heuristic::load_commit_signals`, scoped to one session
/// (cheap: `fact_commit_session_match` and `derived_task` are both indexed by
/// provider/session_id) rather than a whole-database bulk pass.
fn load_commit_signals_for_session(
    conn: &Connection,
    provider: &str,
    session_id: &str,
) -> Result<HashMap<i64, super::heuristic::TaskCommitSignals>> {
    use super::heuristic::TaskCommitSignals;
    use crate::insights::structure::parse_ts;

    struct TaskWindow {
        branch: Option<String>,
        start: Option<i64>,
        end: Option<i64>,
    }
    let mut stmt = conn.prepare(
        "SELECT task_index, git_branch, started_at, last_activity_at FROM derived_task
         WHERE provider = ?1 AND session_id = ?2",
    )?;
    let windows: HashMap<i64, TaskWindow> = stmt
        .query_map(params![provider, session_id], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .map(|(task, branch, started_at, last_activity_at)| {
            (
                task,
                TaskWindow {
                    branch,
                    start: started_at.as_deref().and_then(parse_ts),
                    end: last_activity_at
                        .as_deref()
                        .and_then(parse_ts)
                        .map(|ms| ms + 4 * 3_600_000),
                },
            )
        })
        .collect();

    let mut stmt = conn.prepare(
        "SELECT sm.repo_root, sm.commit_sha, c.commit_time, c.subject
         FROM fact_commit_session_match sm
         JOIN fact_commit c ON c.repo_root = sm.repo_root AND c.commit_sha = sm.commit_sha
         WHERE sm.provider = ?1 AND sm.session_id = ?2 AND sm.matched_lines > 0",
    )?;
    let commits: Vec<(String, String, i64, String)> = stmt
        .query_map(params![provider, session_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter_map(|(repo_root, sha, time, subject)| {
            parse_ts(&time).map(|time| (repo_root, sha, time, subject))
        })
        .collect();

    let mut signals: HashMap<i64, TaskCommitSignals> = HashMap::new();
    let mut per_task_shas: HashMap<i64, Vec<(String, String)>> = HashMap::new();
    for (&task, window) in &windows {
        let mut subjects = Vec::new();
        let mut shas = Vec::new();
        for (repo_root, sha, time, subject) in &commits {
            let in_window = window.start.is_some_and(|start| *time >= start)
                && window.end.is_none_or(|end| *time <= end);
            if in_window {
                subjects.push(subject.clone());
                shas.push((repo_root.clone(), sha.clone()));
            }
        }
        per_task_shas.insert(task, shas);
        signals.insert(
            task,
            TaskCommitSignals {
                branch: window.branch.clone(),
                commit_subjects: subjects,
                issue_bug_label: false,
            },
        );
    }

    let distinct_shas: Vec<(String, String)> = per_task_shas
        .values()
        .flatten()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if !distinct_shas.is_empty() {
        let bug_shas = super::heuristic::bug_labeled_commit_shas_among(conn, &distinct_shas)?;
        if !bug_shas.is_empty() {
            for (task, shas) in &per_task_shas {
                let flagged = shas.iter().any(|(repo_root, sha)| {
                    crate::event_identity::repo_key_for_repo_root(Some(repo_root))
                        .is_some_and(|repo_key| bug_shas.contains(&(repo_key, sha.clone())))
                });
                if flagged && let Some(entry) = signals.get_mut(task) {
                    entry.issue_bug_label = true;
                }
            }
        }
    }

    Ok(signals)
}

/// Smallest overlap worth asking about; smaller overlaps keep the heuristic.
const MIN_RELATION_LINES: i64 = 5;

#[derive(Debug, Clone)]
struct RelationRef {
    from: (String, String, i64),
    to: (String, String, i64),
    lines: i64,
    files: i64,
    gap_hours: Option<f64>,
}

fn load_relations(conn: &Connection) -> Result<Vec<RelationRef>> {
    let mut stmt = conn.prepare(
        "SELECT from_provider, from_session, from_task, to_provider, to_session, to_task,
                overlap_lines, overlap_files, gap_hours
         FROM derived_task_relation
         WHERE relation_kind = 'touches_earlier_ai_lines' AND overlap_lines >= ?1",
    )?;
    let rows = stmt.query_map(params![MIN_RELATION_LINES], |row| {
        Ok(RelationRef {
            from: (row.get(0)?, row.get(1)?, row.get(2)?),
            to: (row.get(3)?, row.get(4)?, row.get(5)?),
            lines: row.get(6)?,
            files: row.get(7)?,
            gap_hours: row.get(8)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// Most earlier conversations offered when asking whether a request continues one.
const MAX_WORK_START_OPTIONS: usize = 8;
/// How long after an earlier conversation a request can still continue it.
const WORK_START_WINDOW_MS: i64 = 28 * 86_400_000;
/// Evidence prefix marking the continuation links the work-start pass owns.
const WORK_START_EVIDENCE: &str = "Work start:";

/// One goal member (a task of a conversation) as a possible continuation target.
#[derive(Debug, Clone)]
struct WorkStart {
    member: String,
    provider: String,
    session_id: String,
    task_index: i64,
    repo: Option<String>,
    started_ms: i64,
    request: String,
}

fn load_work_starts(conn: &Connection) -> Result<Vec<WorkStart>> {
    let mut stmt = conn.prepare(
        "SELECT m.identity_id, m.provider, m.session_id, m.task_index,
                COALESCE(x.repo_root, t.repo_root), t.started_at, COALESCE(t.title, '')
         FROM derived_work_member m
         JOIN derived_task t USING(provider, session_id, task_index)
         JOIN work_identity i ON i.id = m.identity_id
         LEFT JOIN derived_work_index_member x ON x.identity_id = m.identity_id
         WHERE i.review_reason IS NULL",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, i64>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, Option<String>>(5)?,
            r.get::<_, String>(6)?,
        ))
    })?;
    let mut starts = Vec::new();
    for row in rows {
        let (member, provider, session_id, task_index, repo, started, request) = row?;
        // Without a start time the order of conversations is unknown.
        let Some(started_ms) = started
            .as_deref()
            .and_then(crate::insights::structure::parse_ts)
        else {
            continue;
        };
        starts.push(WorkStart {
            member,
            provider,
            session_id,
            task_index,
            repo,
            started_ms,
            request,
        });
    }
    Ok(starts)
}

/// One earlier goal offered as continuation target, by positions in the
/// chronological member list.
struct WorkGoal {
    /// Earliest conversation whose request states a goal (bare assignments
    /// and notifications do not), else the earliest one.
    first: usize,
    latest: usize,
    conversations: usize,
    same_repo: bool,
    shared: Vec<String>,
}

impl WorkGoal {
    /// Explicit shared references rank first: an assigned issue above a pull
    /// request above a ticket key mentioned in passing.
    fn weight(&self) -> usize {
        self.shared
            .iter()
            .map(|r| match r.split(':').next() {
                Some("issue") => 4,
                Some("pr") => 2,
                _ => 1,
            })
            .sum()
    }
}

fn find(parent: &mut [usize], mut i: usize) -> usize {
    while parent[i] != i {
        parent[i] = parent[parent[i]];
        i = parent[i];
    }
    i
}

fn union(parent: &mut [usize], a: usize, b: usize) {
    let (a, b) = (find(parent, a), find(parent, b));
    parent[a.max(b)] = a.min(b);
}

/// Explicit references in a conversation's first request, cached per conversation.
fn session_references(
    conn: &Connection,
    cache: &mut BTreeMap<(String, String), Vec<String>>,
    provider: &str,
    session_id: &str,
) -> Result<Vec<String>> {
    let key = (provider.to_string(), session_id.to_string());
    if let Some(found) = cache.get(&key) {
        return Ok(found.clone());
    }
    let first: Option<String> = conn
        .query_row(
            "SELECT content FROM fact_session_message WHERE provider=?1 AND session_id=?2
               AND role='user' ORDER BY message_index LIMIT 1",
            params![provider, session_id],
            |r| r.get(0),
        )
        .optional()?;
    let found = first
        .map(|text| crate::classify::request::references(&text))
        .unwrap_or_default();
    cache.insert(key, found.clone());
    Ok(found)
}

/// First request and evidence summary of one task, at a content level.
fn task_side(
    conn: &Connection,
    task: &(String, String, i64),
    level: Level,
    redactions: &mut usize,
) -> Result<Value> {
    let session = SessionRef {
        provider: task.0.clone(),
        session_id: task.1.clone(),
        repo_root: None,
    };
    let turns = load_turns(conn, &task.0, &task.1)?;
    let info = load_tasks(conn, &session)?
        .into_iter()
        .find(|t| t.index == task.2);
    let Some(info) = info else {
        return Ok(json!({"missing": true}));
    };
    let built = task_state(
        &info.harness,
        &turns,
        &info.turns,
        info.commits,
        info.subagents,
        &info.commit_signals,
        Level::EvidenceOnly,
    );
    let mut side = json!({"turns": info.turns.len(), "evidence": built.state["evidence"]});
    if level > Level::EvidenceOnly
        && let Some(first) = turns.iter().find(|turn| info.turns.contains(&turn.index))
    {
        let (text, count) = redact(&head_tail(&first.user, 600));
        *redactions += count;
        side["first_request"] = Value::String(text);
    }
    Ok(side)
}

/// Estimated input tokens of one request, with a local agent's own preamble.
fn request_tokens(config: &ClassifierConfig, request: &DecisionRequest) -> usize {
    let tokens = estimate_tokens(&request.body());
    if config.backend.is_local() {
        tokens + super::agent::OVERHEAD_TOKENS
    } else {
        tokens
    }
}

fn cache_key(model: &str, level: Level, questions: &Map<String, Value>, state: &Value) -> String {
    format!(
        "{:x}",
        md5::compute(format!(
            "{QUESTION_SET_VERSION}|{model}|{}|{}|{}",
            level.as_str(),
            Value::Object(questions.clone()),
            state
        ))
    )
}

fn task_request_text(turn: &TurnFacts) -> String {
    redact(&head_tail(&turn.user, 200)).0.replace('\n', " ")
}

fn post_skill_actions(
    conn: &Connection,
    provider: &str,
    session_id: &str,
    task_index: i64,
    after: Option<&str>,
) -> Result<Vec<Value>> {
    let Some(after) = after else {
        return Ok(Vec::new());
    };
    let end: Option<String> = conn
        .query_row(
            "SELECT COALESCE(completed_at, last_activity_at) FROM derived_task
         WHERE provider = ?1 AND session_id = ?2 AND task_index = ?3",
            params![provider, session_id, task_index],
            |row| row.get(0),
        )
        .unwrap_or(None);
    let mut stmt = conn.prepare(
        "SELECT tool_name, tool_category, status, validation_kind FROM fact_session_tool_call
         WHERE provider = ?1 AND session_id = ?2 AND ts >= ?3
           AND (?4 IS NULL OR ts <= ?4) ORDER BY ts, call_index LIMIT 100",
    )?;
    let rows = stmt.query_map(params![provider, session_id, after, end], |row| {
        Ok(json!({
            "tool": row.get::<_, String>(0)?,
            "category": row.get::<_, String>(1)?,
            "status": row.get::<_, String>(2)?,
            "validation": row.get::<_, Option<String>>(3)?,
        }))
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

impl Runner<'_> {
    fn stopped(&self) -> bool {
        self.summary.stopped.is_some()
    }

    /// Whether another request would exceed the run's limit; stops the run if
    /// so. `reserved` requests are about to be sent but not counted yet.
    fn request_limit_reached(&mut self, reserved: usize) -> bool {
        let Some(limit) = self.summary.max_requests else {
            return false;
        };
        if self.summary.requests + reserved < limit {
            return false;
        }
        self.summary.stopped = Some(format!("request limit reached ({limit})"));
        true
    }

    /// Ask one unit's questions, from cache when the content is unchanged.
    fn ask(&mut self, unit_kind: &str, unit_key: &str, build: &Builder) -> Result<Option<Asked>> {
        self.ask_counted(unit_kind, unit_kind, unit_key, build)
    }

    /// `ask`, counted in the run summary as `count_kind` while answers are
    /// stored under `unit_kind`.
    fn ask_counted(
        &mut self,
        count_kind: &str,
        unit_kind: &str,
        unit_key: &str,
        build: &Builder,
    ) -> Result<Option<Asked>> {
        *self
            .summary
            .units
            .entry(count_kind.to_string())
            .or_default() += 1;
        let mut level = self.level;
        let mut degraded = false;
        loop {
            let (built, questions) = build(level);
            let key = cache_key(
                &self.config.model_name(),
                built.level,
                &questions,
                &built.state,
            );
            if let Some(cached) = self.cached(unit_kind, unit_key, &key, &questions)? {
                if self.prefetched.remove(&key) {
                    *self.summary.units.entry(count_kind.into()).or_default() -= 1;
                } else {
                    self.summary.cached += 1;
                }
                self.record_job_unit(unit_kind, unit_key, &key, "completed", None)?;
                return Ok(Some(cached));
            }
            if self.prefetched.remove(&key) {
                *self.summary.units.entry(count_kind.into()).or_default() -= 1;
                return Ok(None);
            }
            if !self.prepaid {
                if self.deadline.is_some_and(|d| Instant::now() >= d)
                    && self.summary.stopped.is_none()
                {
                    self.summary.stopped = Some(
                        "dispatch time budget reached; resume the saved classification job".into(),
                    );
                }
                if self.stopped() {
                    return Ok(None);
                }
            }
            let request = DecisionRequest {
                model: self.config.model_name(),
                state: built.state.clone(),
                questions: questions.clone(),
                provider: self.config.provider.clone(),
            };
            let tokens = request_tokens(self.config, &request);
            self.summary.redactions += built.redactions;
            let Some(client) = self.client else {
                self.summary.requests += 1;
                self.summary.est_tokens += tokens;
                return Ok(None);
            };
            let est_usd = self.config.estimate_usd(tokens);
            let parts: Vec<_> = unit_key.split('|').collect();
            let project: Option<String> = if unit_kind == "pr" {
                let repo: Option<String> = self
                    .conn
                    .query_row(
                        "SELECT repo_key FROM pull_request_record WHERE id=?1",
                        [unit_key],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(repo) = repo {
                    Some(
                        crate::delivery_sources::sources(self.conn)?
                            .into_iter()
                            .find(|s| s.repo_key() == repo)
                            .map(|s| s.repo_root)
                            .unwrap_or(repo),
                    )
                } else {
                    None
                }
            } else if parts.len() >= 2 {
                self.conn.query_row("SELECT COALESCE(r.repo_root,?3) FROM metadata_sessions s LEFT JOIN metadata_repositories r ON r.id=s.repository_id WHERE s.provider=?1 AND s.session_id=?2", params![parts[0],parts[1],super::automatic::UNATTRIBUTED_PROJECT], |r|r.get(0)).ok()
            } else {
                None
            };
            if !self.prepaid && self.request_limit_reached(0) {
                return Ok(None);
            }
            if !self.prepaid
                && !self.config.backend.is_local()
                && let Some(repo) = &project
            {
                let cap = super::automatic::project_cap(
                    self.conn,
                    repo,
                    self.config.project_monthly_budget_usd,
                )?;
                if crate::classify::automatic::project_spend(self.conn, repo)? + est_usd > cap {
                    self.summary.stopped = Some(format!("project budget reached: {repo}"));
                    return Ok(None);
                }
            }
            if !self.prepaid && self.summary.cost_usd + est_usd > self.budget {
                self.summary.stopped = Some(format!(
                    "budget reached (${:.4} spent of ${:.4})",
                    self.summary.cost_usd, self.budget
                ));
                return Ok(None);
            }
            let payload_digest = format!("{:x}", md5::compute(request.body().to_string()));
            let degraded_level =
                (degraded || built.level != self.level).then(|| built.level.as_str());
            // The coordinator already counted a prefetched request.
            if !std::mem::take(&mut self.prepaid) {
                self.summary.requests += 1;
            }
            match client.decide(&request) {
                Ok(response) => {
                    let response_transaction = ResponseTransaction::new(self.conn)?;
                    let cost = response
                        .cost_usd
                        .filter(|c| c.is_finite() && *c >= 0.0)
                        .unwrap_or(est_usd);
                    self.summary.sent += 1;
                    self.summary.cost_usd += cost;
                    if let Some(job) = self.job_id {
                        self.conn.execute("UPDATE classification_job SET spent_usd=spent_usd+?2,updated_at=datetime('now') WHERE id=?1",params![job,cost])?;
                    }
                    if self.summary.cost_usd > self.budget {
                        self.summary.stopped = Some(format!(
                            "Reported cost exceeded dispatch estimate: ${:.4} spent, ${:.4} run limit",
                            self.summary.cost_usd, self.budget
                        ));
                    }
                    if let Some(run_id) = self.run_id {
                        self.conn.execute(
                            "UPDATE classifier_run SET cost_usd=?2,units_sent=?3 WHERE run_id=?1",
                            params![run_id, self.summary.cost_usd, self.summary.sent as i64],
                        )?;
                    }
                    self.summary.input_tokens += response.input_tokens.unwrap_or(tokens as i64);
                    if degraded_level.is_some() {
                        self.summary.degraded += 1;
                    }
                    let mut answers = BTreeMap::new();
                    let mut invalid = 0;
                    for (name, question) in &questions {
                        match response.answers.get(name) {
                            Some(answer) if answer_valid(question, answer) => {
                                let answer_band = band(question, answer);
                                self.store_result(
                                    unit_kind,
                                    unit_key,
                                    name,
                                    answer,
                                    answer_band,
                                    &key,
                                )?;
                                answers.insert(name.clone(), (answer.clone(), answer_band));
                            }
                            _ => invalid += 1,
                        }
                    }
                    self.summary.invalid_answers += invalid;
                    self.record_request(
                        unit_kind,
                        unit_key,
                        &key,
                        &payload_digest,
                        tokens,
                        response.input_tokens,
                        Some(cost),
                        (response.http_status != 0).then_some(response.http_status),
                        if invalid > 0 { "invalid_answer" } else { "ok" },
                        response.attempts,
                        degraded_level,
                        built.redactions,
                        None,
                    )?;
                    let manifest = input_manifest(&built.state, built.level);
                    self.conn.execute("UPDATE classifier_request SET input_manifest_json=?1 WHERE request_id=last_insert_rowid()",[manifest.to_string()])?;
                    self.conn.execute("UPDATE classification_result SET evidence_json=?1 WHERE unit_kind=?2 AND unit_key=?3 AND cache_key=?4 AND source='jev'", params![json!({"input_refs":manifest["source_refs"],"supports":[],"contradicts":[],"citation_status":"uncited"}).to_string(),unit_kind,unit_key,key])?;
                    if let Some(repo) = &project
                        && !self.config.backend.is_local()
                    {
                        self.conn.execute("INSERT OR IGNORE INTO classifier_project_spend(request_id,repo_root,at,usd) VALUES(?1,?2,datetime('now'),?3)",params![self.conn.last_insert_rowid(),repo,cost])?;
                    }
                    response_transaction.commit()?;
                    return Ok(Some(Asked { answers }));
                }
                Err(error) => {
                    let status = match error.kind {
                        ErrorKind::Transient => "failed_transient",
                        ErrorKind::TooLarge => "too_large",
                        ErrorKind::InvalidRequest => "invalid_request",
                        ErrorKind::Timeout => "timeout",
                        ErrorKind::BadResponse => "invalid_response",
                        ErrorKind::Auth
                        | ErrorKind::Credits
                        | ErrorKind::UsageLimit
                        | ErrorKind::Unavailable => "aborted",
                    };
                    self.record_request(
                        unit_kind,
                        unit_key,
                        &key,
                        &payload_digest,
                        tokens,
                        None,
                        None,
                        error.status,
                        status,
                        error.attempts,
                        degraded_level,
                        built.redactions,
                        Some(&error.message),
                    )?;
                    self.summary.last_error = Some(error.message.clone());
                    match error.kind {
                        ErrorKind::TooLarge if !degraded => {
                            if let Some(lower) = built.level.lower() {
                                level = lower;
                                degraded = true;
                                continue;
                            }
                            self.summary.failed += 1;
                        }
                        // Local agents' messages already say what to do.
                        ErrorKind::UsageLimit | ErrorKind::Unavailable => {
                            self.summary.stopped = Some(format!("aborted: {}", error.message));
                        }
                        ErrorKind::Auth if self.config.backend.is_local() => {
                            self.summary.stopped = Some(format!("aborted: {}", error.message));
                        }
                        ErrorKind::Auth => {
                            self.summary.stopped =
                                Some(format!("aborted: check the OpenRouter key ({error})"));
                        }
                        ErrorKind::Credits => {
                            self.summary.stopped =
                                Some(format!("aborted: insufficient credits ({error})"));
                        }
                        _ => self.summary.failed += 1,
                    }
                    return Ok(None);
                }
            }
        }
    }

    fn cached(
        &self,
        unit_kind: &str,
        unit_key: &str,
        key: &str,
        questions: &Map<String, Value>,
    ) -> Result<Option<Asked>> {
        let mut stmt = self.conn.prepare(
            "SELECT question_id, label, score, probability, probabilities_json, confidence, band
             FROM classification_result
             WHERE source = 'jev' AND unit_kind = ?1 AND unit_key = ?2 AND cache_key = ?3",
        )?;
        let rows = stmt
            .query_map(params![unit_kind, unit_key, key], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    Answer {
                        label: row.get(1)?,
                        score: row.get(2)?,
                        probability: row.get(3)?,
                        probabilities: row
                            .get::<_, Option<String>>(4)?
                            .and_then(|text| serde_json::from_str(&text).ok()),
                        confidence: row.get(5)?,
                    },
                    row.get::<_, String>(6)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if rows.is_empty() {
            return Ok(None);
        }
        let mut answers = BTreeMap::new();
        for (question, answer, stored_band) in rows {
            if questions.contains_key(&question) {
                let fixed: &'static str = match stored_band.as_str() {
                    "confident" => "confident",
                    "tentative" => "tentative",
                    _ => "uncertain",
                };
                answers.insert(question, (answer, fixed));
            }
        }
        // Make the newest cached result current again (it may have been
        // superseded by a later, since-reverted content change).
        self.conn.execute(
            "UPDATE classification_result SET superseded_by = NULL
             WHERE source = 'jev' AND unit_kind = ?1 AND unit_key = ?2 AND cache_key = ?3",
            params![unit_kind, unit_key, key],
        )?;
        // Older answers for this unit are superseded, except that a split task
        // outcome (its own request on its own model) and the other task labels
        // leave each other's answers alone. Questions a level leaves out are
        // still superseded, so no stale answer stays current.
        let split_outcome = unit_kind == "task" && self.outcome.is_some();
        let scope = match (split_outcome, questions.contains_key("outcome")) {
            (true, true) => "AND question_id = 'outcome'",
            (true, false) => "AND question_id <> 'outcome'",
            (false, _) => "",
        };
        self.conn.execute(
            &format!(
                "UPDATE classification_result SET superseded_by = -1
                 WHERE source = 'jev' AND unit_kind = ?1 AND unit_key = ?2 AND cache_key <> ?3
                   AND superseded_by IS NULL {scope}"
            ),
            params![unit_kind, unit_key, key],
        )?;
        Ok(Some(Asked { answers }))
    }

    fn store_result(
        &self,
        unit_kind: &str,
        unit_key: &str,
        question: &str,
        answer: &Answer,
        answer_band: &str,
        key: &str,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR IGNORE INTO classification_result (
                unit_kind, unit_key, question_id, question_version, source, label, score,
                probability, probabilities_json, confidence, band, model_version, cache_key, run_id
             ) VALUES (?1, ?2, ?3, ?4, 'jev', ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                unit_kind,
                unit_key,
                question,
                if question == "skill_follow_through" {
                    SKILL_QUESTION_VERSION
                } else {
                    QUESTION_SET_VERSION
                },
                answer.label,
                answer.score,
                answer.probability,
                answer.probabilities.as_ref().map(Value::to_string),
                answer.confidence,
                answer_band,
                self.config.model_name(),
                key,
                self.run_id
            ],
        )?;
        let id: i64 = self.conn.query_row(
            "SELECT id FROM classification_result
             WHERE source = 'jev' AND unit_kind = ?1 AND unit_key = ?2 AND question_id = ?3 AND cache_key = ?4",
            params![unit_kind, unit_key, question, key],
            |row| row.get(0),
        )?;
        self.conn.execute(
            "UPDATE classification_result SET superseded_by = ?5
             WHERE source = 'jev' AND unit_kind = ?1 AND unit_key = ?2 AND question_id = ?3
               AND cache_key <> ?4",
            params![unit_kind, unit_key, question, key, id],
        )?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn record_request(
        &self,
        unit_kind: &str,
        unit_key: &str,
        key: &str,
        payload_digest: &str,
        est_tokens: usize,
        input_tokens: Option<i64>,
        cost: Option<f64>,
        http_status: Option<u16>,
        status: &str,
        attempts: u32,
        degraded_level: Option<&str>,
        redactions: usize,
        error: Option<&str>,
    ) -> Result<()> {
        let Some(run_id) = self.run_id else {
            return Ok(());
        };
        self.conn.execute(
            "INSERT INTO classifier_request (
                run_id, unit_kind, unit_key, cache_key, payload_sha256, est_tokens, input_tokens,
                cost_usd, http_status, status, attempts, degraded_level, redactions, error, model
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            params![
                run_id,
                unit_kind,
                unit_key,
                key,
                payload_digest,
                est_tokens as i64,
                input_tokens,
                cost,
                http_status.map(i64::from),
                status,
                attempts as i64,
                degraded_level,
                redactions as i64,
                error,
                // The outcome request runs with the outcome model's settings.
                self.config.model_name()
            ],
        )?;
        self.record_job_unit(
            unit_kind,
            unit_key,
            key,
            if status == "ok" {
                "completed"
            } else {
                "pending"
            },
            error,
        )?;
        Ok(())
    }

    // ── Passes ───────────────────────────────────────────────────────────

    /// Assign every user turn to a task. Returns whether stored assignments changed.
    /// Per user turn, one request with the task-assignment question (when
    /// `segment`) and the stage, request-kind and flag questions (when
    /// `stages`). Returns whether stored task assignments changed.
    fn segment_session(
        &mut self,
        session: &SessionRef,
        turns: &[TurnFacts],
        segment: bool,
        stages: bool,
    ) -> Result<bool> {
        let overrides: BTreeMap<i64, i64> = {
            let mut stmt = self.conn.prepare(
                "SELECT turn_index, task_index FROM task_turn_assignment
                 WHERE provider = ?1 AND session_id = ?2 AND source = 'override'",
            )?;
            stmt.query_map(params![session.provider, session.session_id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?
        };
        let mut tasks: Vec<(i64, String)> = Vec::new();
        let mut assigned: Vec<(i64, Option<f64>)> = Vec::with_capacity(turns.len());
        let mut answered = 0usize;
        for (position, turn) in turns.iter().enumerate() {
            let key = turn_unit_key(&session.provider, &session.session_id, turn.index);
            let fixed = if let Some(task) = overrides.get(&turn.index) {
                if !tasks.iter().any(|(index, _)| index == task) {
                    tasks.push((*task, task_request_text(turn)));
                }
                Some((*task, Some(1.0)))
            } else if position == 0 || !segment {
                if position == 0 {
                    tasks.push((0, task_request_text(turn)));
                }
                let previous = if position == 0 {
                    0
                } else {
                    assigned[position - 1].0
                };
                Some((previous, None))
            } else {
                None
            };
            if let Some(entry) = fixed {
                if stages {
                    let build = |level: Level| {
                        (
                            assignment_state(turns, position, level),
                            turn_questions(level),
                        )
                    };
                    self.ask("turn", &key, &build)?;
                }
                assigned.push(entry);
                continue;
            }
            let current = assigned[position - 1].0;
            let current_request = tasks
                .iter()
                .find(|(index, _)| *index == current)
                .map(|(_, request)| request.clone())
                .unwrap_or_default();
            let open: Vec<(i64, String)> = tasks
                .iter()
                .filter(|(index, _)| *index != current)
                .map(|(index, request)| (index + 1, request.clone()))
                .collect();
            let current_label = format!("T{}", current + 1);
            let build = |level: Level| {
                let mut built = assignment_state(turns, position, level);
                if turn.events_before.iter().any(|event| event == "clear") {
                    built.state["note"] =
                        Value::String("The user cleared the context before this message.".into());
                }
                let mut questions =
                    task_assignment_question(Some((&current_label, &current_request)), &open);
                if stages {
                    questions.extend(turn_questions(level));
                }
                (built, questions)
            };
            let asked = self.ask("turn", &key, &build)?;
            let mut choice = (current, None);
            if let Some(asked) = asked
                && let Some((answer, answer_band)) = asked.answers.get("task_assignment")
            {
                answered += 1;
                if matches!(*answer_band, "confident" | "tentative") {
                    let label = answer.label.as_deref().unwrap_or("continue");
                    let task = if label == "new_task" {
                        let next = tasks.iter().map(|(index, _)| *index).max().unwrap_or(-1) + 1;
                        tasks.push((next, task_request_text(turn)));
                        next
                    } else if let Some(number) = label
                        .strip_prefix("resume_T")
                        .and_then(|n| n.parse::<i64>().ok())
                        && tasks.iter().any(|(index, _)| *index == number - 1)
                    {
                        number - 1
                    } else {
                        current
                    };
                    choice = (task, answer.confidence);
                }
            }
            assigned.push(choice);
        }
        self.store_assignments(session, turns, assigned, &overrides, answered)
    }

    /// Segmentation without the per-turn stage questions: one request per
    /// `SEGMENT_BATCH_TURNS` user turns asks, for each turn, whether it starts a
    /// different goal. A new goal opens a new task; returning to an earlier
    /// goal is not detected, so it opens a new task too. Returns whether stored
    /// assignments changed.
    fn segment_session_batched(
        &mut self,
        session: &SessionRef,
        turns: &[TurnFacts],
    ) -> Result<bool> {
        let overrides: BTreeMap<i64, i64> = {
            let mut stmt = self.conn.prepare(
                "SELECT turn_index, task_index FROM task_turn_assignment
                 WHERE provider = ?1 AND session_id = ?2 AND source = 'override'",
            )?;
            stmt.query_map(params![session.provider, session.session_id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?
        };
        let repeats = repeated_requests(turns);
        let judged = segment_judged(turns, &overrides, &repeats);
        let mut shifts: HashMap<i64, (String, Option<f64>)> = HashMap::new();
        let mut answered = repeats
            .keys()
            .filter(|position| !overrides.contains_key(&turns[**position].index))
            .count();
        for (batch_number, batch) in judged.chunks(SEGMENT_BATCH_TURNS).enumerate() {
            if self.stopped() {
                break;
            }
            let indices: Vec<i64> = batch
                .iter()
                .map(|position| turns[*position].index)
                .collect();
            let key = format!("{}|{}|{batch_number}", session.provider, session.session_id);
            let build = |level: Level| {
                (
                    conversation_state(turns, batch, level),
                    goal_shift_questions(&indices),
                )
            };
            let Some(asked) = self.ask("conversation", &key, &build)? else {
                continue;
            };
            for index in &indices {
                if let Some((answer, answer_band)) = asked.answers.get(&format!("turn_{index}")) {
                    answered += 1;
                    if matches!(*answer_band, "confident" | "tentative")
                        && let Some(label) = answer.label.clone()
                    {
                        shifts.insert(*index, (label, answer.confidence));
                    }
                }
            }
        }
        let mut assigned: Vec<(i64, Option<f64>)> = Vec::with_capacity(turns.len());
        let mut next_task = overrides.values().copied().max().unwrap_or(0) + 1;
        for (position, turn) in turns.iter().enumerate() {
            if let Some(task) = overrides.get(&turn.index) {
                assigned.push((*task, Some(1.0)));
                continue;
            }
            if position == 0 {
                assigned.push((0, None));
                continue;
            }
            if let Some(&earlier) = repeats.get(&position) {
                assigned.push((assigned[earlier].0, Some(1.0)));
                continue;
            }
            let previous = assigned[position - 1].0;
            match shifts.get(&turn.index) {
                Some((label, confidence)) if label == "new_goal" => {
                    assigned.push((next_task, *confidence));
                    next_task += 1;
                }
                Some((_, confidence)) => assigned.push((previous, *confidence)),
                None => assigned.push((previous, None)),
            }
        }
        self.store_assignments(session, turns, assigned, &overrides, answered)
    }

    /// Smooth, renumber and store one conversation's turn-to-task assignments.
    /// Returns whether stored assignments changed.
    fn store_assignments(
        &mut self,
        session: &SessionRef,
        turns: &[TurnFacts],
        mut assigned: Vec<(i64, Option<f64>)>,
        overrides: &BTreeMap<i64, i64>,
        answered: usize,
    ) -> Result<bool> {
        if self.client.is_none() || answered == 0 {
            return Ok(false);
        }

        // A one-turn task between two turns of the same task is an aside.
        for position in 1..assigned.len().saturating_sub(1) {
            let task = assigned[position].0;
            let single = assigned.iter().filter(|(other, _)| *other == task).count() == 1;
            if single
                && assigned[position - 1].0 == assigned[position + 1].0
                && !overrides.contains_key(&turns[position].index)
            {
                assigned[position].0 = assigned[position - 1].0;
            }
        }
        // Number tasks by first appearance unless overrides pin indices.
        if overrides.is_empty() {
            let mut order: Vec<i64> = Vec::new();
            for (task, _) in &assigned {
                if !order.contains(task) {
                    order.push(*task);
                }
            }
            for entry in &mut assigned {
                entry.0 = order.iter().position(|task| *task == entry.0).unwrap_or(0) as i64;
            }
        }
        let task_count = {
            let mut distinct: Vec<i64> = assigned.iter().map(|(task, _)| *task).collect();
            distinct.sort_unstable();
            distinct.dedup();
            distinct.len()
        };
        if task_count > 1 {
            self.summary.tasks_split += 1;
        }

        let previous: Vec<(i64, i64)> = {
            let mut stmt = self.conn.prepare(
                "SELECT turn_index, task_index FROM task_turn_assignment
                 WHERE provider = ?1 AND session_id = ?2 AND source = 'jev' ORDER BY turn_index",
            )?;
            stmt.query_map(params![session.provider, session.session_id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?
        };
        let next: Vec<(i64, i64)> = turns
            .iter()
            .zip(&assigned)
            .map(|(turn, (task, _))| (turn.index, *task))
            .collect();
        if previous == next {
            return Ok(false);
        }
        self.conn.execute(
            "DELETE FROM task_turn_assignment WHERE provider = ?1 AND session_id = ?2 AND source = 'jev'",
            params![session.provider, session.session_id],
        )?;
        // Task indices moved, so completion marks for the old numbering are void.
        self.conn.execute(
            "DELETE FROM task_completion_mark WHERE provider = ?1 AND session_id = ?2 AND source = 'jev'",
            params![session.provider, session.session_id],
        )?;
        for (turn, (task, confidence)) in turns.iter().zip(&assigned) {
            self.conn.execute(
                "INSERT INTO task_turn_assignment(provider, session_id, turn_index, task_index, source, confidence)
                 VALUES (?1, ?2, ?3, ?4, 'jev', ?5)",
                params![session.provider, session.session_id, turn.index, task, confidence],
            )?;
        }
        Ok(true)
    }

    fn feedback_session(&mut self, session: &SessionRef, turns: &[TurnFacts]) -> Result<()> {
        for position in 1..turns.len() {
            let build =
                |level: Level| (exchange_state(turns, position, level), exchange_questions());
            let key = turn_unit_key(
                &session.provider,
                &session.session_id,
                turns[position].index,
            );
            self.ask("exchange", &key, &build)?;
        }
        Ok(())
    }

    fn classify_skills(
        &mut self,
        session: &SessionRef,
        turns: &[TurnFacts],
        task: &TaskRef,
    ) -> Result<()> {
        let Some(repo_root) = session.repo_root.as_deref() else {
            return Ok(());
        };
        for event in crate::explore::skills::session_skill_events(
            self.conn,
            &session.provider,
            &session.session_id,
        )? {
            if event.task_index != Some(task.index)
                || event.kind == "listed"
                || (event.kind == "call" && event.status != "ok")
            {
                continue;
            }
            let Some(instructions) =
                crate::explore::skills::local_skill_instructions(repo_root, &event.skill_id)
            else {
                continue;
            };
            let start = event
                .ts
                .as_deref()
                .and_then(crate::insights::structure::parse_ts);
            let first_turn = turns
                .iter()
                .filter(|turn| task.turns.contains(&turn.index))
                .filter(|turn| start.is_none_or(|start| turn.ts.is_some_and(|ts| ts <= start)))
                .map(|turn| turn.index)
                .max();
            let after: Vec<TurnFacts> = turns
                .iter()
                .filter(|turn| {
                    task.turns.contains(&turn.index)
                        && first_turn.is_none_or(|first| turn.index >= first)
                })
                .cloned()
                .collect();
            if after.is_empty() {
                continue;
            }
            let turn_ids: Vec<i64> = after.iter().map(|turn| turn.index).collect();
            let post_actions = post_skill_actions(
                self.conn,
                &session.provider,
                &session.session_id,
                task.index,
                event.ts.as_deref(),
            )?;
            let skill_id = event.skill_id.clone();
            let build = |level: Level| {
                let mut built = task_state(
                    &task.harness,
                    &after,
                    &turn_ids,
                    task.commits,
                    task.subagents,
                    &task.commit_signals,
                    level,
                );
                let (redacted, count) = redact(&head_tail(&instructions, 12_000));
                built.redactions += count;
                built.state["skill"] = json!({
                    "id": skill_id,
                    "instructions": redacted,
                    "current_file_fingerprint": format!("{:x}", md5::compute(instructions.as_bytes())),
                    "historical_version_verified": false,
                });
                built.state["post_invocation_tools"] = Value::Array(post_actions.clone());
                (built, skill_follow_through_question())
            };
            let key = format!("{}|{}|{}", session.provider, session.session_id, event.key);
            self.ask("skill", &key, &build)?;
        }
        Ok(())
    }

    fn complete_task(
        &mut self,
        session: &SessionRef,
        turns: &[TurnFacts],
        task: &TaskRef,
    ) -> Result<()> {
        let task_turns: Vec<&TurnFacts> = turns
            .iter()
            .filter(|turn| task.turns.contains(&turn.index))
            .collect();
        if task_turns.is_empty() {
            return Ok(());
        }
        let skip = task_turns.len().saturating_sub(MAX_COMPLETION_OPTIONS);
        let build = |level: Level| {
            let mut built = task_state(
                &task.harness,
                turns,
                &task.turns,
                task.commits,
                task.subagents,
                &task.commit_signals,
                level,
            );
            let mut redactions = 0;
            let options: Vec<(i64, String)> = task_turns[skip..]
                .iter()
                .map(|turn| (turn.index, turn_option(turn, built.level, &mut redactions)))
                .collect();
            built.redactions += redactions;
            (built, completion_question(&options))
        };
        let key = task_unit_key(&session.provider, &session.session_id, task.index);
        let Some(asked) = self.ask("task_completion", &key, &build)? else {
            return Ok(());
        };
        let Some((answer, answer_band)) = asked.answers.get("completion_turn") else {
            return Ok(());
        };
        if !matches!(*answer_band, "confident" | "tentative") {
            return Ok(());
        }
        let mut mark = match answer.label.as_deref() {
            Some("not_completed") => None,
            Some(label) => match label
                .strip_prefix("turn_")
                .and_then(|n| n.parse::<i64>().ok())
            {
                Some(turn) => Some(turn),
                None => return Ok(()),
            },
            None => return Ok(()),
        };
        // Reopen: a defect report after the chosen turn means it was not done.
        if let Some(turn) = mark
            && let Some(reopened_at) = self.defect_report_after(session, &task.turns, turn)?
        {
            let _ = reopened_at;
            mark = None; // A new supported decision is required after a correction.
        }
        if self.client.is_none() {
            return Ok(());
        }
        let prior:bool=self.conn.query_row("SELECT EXISTS(SELECT 1 FROM task_completion_mark WHERE provider=?1 AND session_id=?2 AND task_index=?3 AND completion_turn IS NOT NULL)",params![session.provider,session.session_id,task.index],|r|r.get(0))?;
        self.conn.execute(
            "INSERT OR REPLACE INTO task_completion_mark(provider, session_id, task_index, completion_turn, source, confidence)
             VALUES (?1, ?2, ?3, ?4, 'jev', ?5)",
            params![session.provider, session.session_id, task.index, mark, answer.confidence],
        )?;
        let member: Option<String> = self.conn.query_row("SELECT identity_id FROM derived_work_member WHERE provider=?1 AND session_id=?2 AND task_index=?3",params![session.provider,session.session_id,task.index],|r|r.get(0)).optional()?;
        if let Some(member) = member {
            let result_id:Option<i64>=self.conn.query_row("SELECT id FROM classification_result WHERE unit_kind='task_completion' AND unit_key=?1 AND question_id='completion_turn' AND source='jev' AND superseded_by IS NULL ORDER BY id DESC LIMIT 1",[&key],|r|r.get(0)).optional()?;
            let evidence = result_id
                .into_iter()
                .map(|id| crate::insights::audit::Reference::Classification { id })
                .collect();
            let outcome:Option<String>=self.conn.query_row("SELECT label FROM view_label_effective WHERE unit_kind='task' AND unit_key=?1 AND question_id='outcome'",[&key],|r|r.get(0)).optional()?;
            let supported = matches!(
                outcome.as_deref(),
                Some("completed_verified" | "completed_unverified" | "answered")
            );
            // Completion is observed at the end of the selected turn, not at
            // the request that started it. Unknown timestamps stay unknown.
            let at = if let Some(turn) = mark.filter(|_| supported) {
                self.conn.query_row("SELECT ended_at FROM derived_turn WHERE provider=?1 AND session_id=?2 AND turn_index=?3",params![session.provider,session.session_id,turn],|r|r.get::<_,Option<String>>(0)).optional()?.flatten().as_deref().and_then(crate::insights::structure::parse_ts)
            } else {
                None
            };
            crate::insights::audit::record_completion(
                self.conn,
                &member,
                "classifier",
                at,
                outcome.as_deref() == Some("completed_verified"),
                evidence,
                "classifier reassessment: no supported completion",
            )?;
        }
        self.summary.completions += 1;
        self.summary.completion_decisions += 1;
        self.summary.new_completions += usize::from(mark.is_some() && !prior);
        Ok(())
    }

    /// Ask whether each conversation's first request continues earlier work or
    /// starts a fundamentally new piece of it. Earlier work is offered per goal
    /// (its latest conversation), so runs of one goal do not split the answer.
    /// A confident or tentative continuation joins the conversation to that
    /// goal; a manual link or unlink of the conversation always wins. Returns
    /// whether links changed.
    fn classify_work_starts(&mut self, selected: &[(&SessionRef, Vec<TurnFacts>)]) -> Result<bool> {
        let mut earlier = load_work_starts(self.conn)?;
        earlier.sort_by_key(|w| w.started_ms);
        let index: BTreeMap<&str, usize> = earlier
            .iter()
            .enumerate()
            .map(|(i, w)| (w.member.as_str(), i))
            .collect();
        let mut order: Vec<(&(&SessionRef, Vec<TurnFacts>), usize)> = selected
            .iter()
            .filter_map(|entry| {
                let first = earlier.iter().position(|w| {
                    w.provider == entry.0.provider
                        && w.session_id == entry.0.session_id
                        && w.task_index == 0
                })?;
                Some((entry, first))
            })
            .collect();
        order.sort_by_key(|(_, first)| earlier[*first].started_ms);
        // Goals as they stand, without the links this pass is about to decide.
        let deciding: BTreeSet<&str> = order
            .iter()
            .map(|(_, i)| earlier[*i].member.as_str())
            .collect();
        let mut parent: Vec<usize> = (0..earlier.len()).collect();
        let links: Vec<(String, String, String, String)> = self
            .conn
            .prepare(
                "SELECT r.from_id, r.to_id, r.source, r.evidence FROM work_relation r
                 JOIN work_identity a ON a.id = r.from_id JOIN work_identity b ON b.id = r.to_id
                 WHERE r.decision = 'accepted' AND r.kind IN ('continuation', 'reopens')
                   AND a.review_reason IS NULL AND b.review_reason IS NULL",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (from, to, source, evidence) in &links {
            if source == "classifier"
                && evidence.starts_with(WORK_START_EVIDENCE)
                && deciding.contains(to.as_str())
            {
                continue;
            }
            if let (Some(&a), Some(&b)) = (index.get(from.as_str()), index.get(to.as_str())) {
                union(&mut parent, a, b);
            }
        }
        let mut references: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
        let mut changed = false;
        for ((session, turns), position) in order {
            let this = &earlier[position];
            if self.stopped() || turns.is_empty() {
                continue;
            }
            let manual: bool = self.conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_relation WHERE to_id=?1 AND source='manual' AND kind IN ('continuation','reopens'))",
                [&this.member],
                |r| r.get(0),
            )?;
            if manual {
                continue;
            }
            // A later run on an assigned issue belongs to that issue's work;
            // there is nothing for the classifier to decide, and an older
            // classifier link into it must not override the issue.
            let by_issue: bool = self.conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_relation WHERE to_id=?1 AND source='assigned_issue' AND decision='accepted')",
                [&this.member],
                |r| r.get(0),
            )?;
            if by_issue {
                changed |= self.set_work_start(this, None)?;
                continue;
            }
            let own =
                session_references(self.conn, &mut references, &this.provider, &this.session_id)?;
            let own_goal = find(&mut parent, position);
            // Per earlier goal: latest and first conversation in the window,
            // conversations, same repository, shared references.
            let mut goals: BTreeMap<usize, WorkGoal> = BTreeMap::new();
            for (i, candidate) in earlier.iter().enumerate().take(position) {
                if candidate.session_id == this.session_id
                    || candidate.started_ms >= this.started_ms
                    || this.started_ms - candidate.started_ms > WORK_START_WINDOW_MS
                {
                    continue;
                }
                let goal = find(&mut parent, i);
                if goal == own_goal {
                    continue;
                }
                let theirs = session_references(
                    self.conn,
                    &mut references,
                    &candidate.provider,
                    &candidate.session_id,
                )?;
                let entry = goals.entry(goal).or_insert_with(|| WorkGoal {
                    first: i,
                    latest: i,
                    conversations: 0,
                    same_repo: false,
                    shared: Vec::new(),
                });
                entry.latest = i;
                entry.conversations += 1;
                let stated = |w: &WorkStart| {
                    !crate::classify::request::normalize(&w.request).goal_unavailable()
                };
                if !stated(&earlier[entry.first]) && stated(candidate) {
                    entry.first = i;
                }
                entry.same_repo |= candidate.repo.is_some() && candidate.repo == this.repo;
                for reference in own.iter().filter(|r| theirs.contains(r)) {
                    if !entry.shared.contains(reference) {
                        entry.shared.push(reference.clone());
                    }
                }
            }
            let mut options: Vec<WorkGoal> = goals
                .into_values()
                .filter(|g| {
                    g.same_repo
                        || !g.shared.is_empty()
                        || this.repo.is_none() && earlier[g.latest].repo.is_none()
                })
                .collect();
            options.sort_by(|a, b| {
                b.weight().cmp(&a.weight()).then(
                    earlier[b.latest]
                        .started_ms
                        .cmp(&earlier[a.latest].started_ms),
                )
            });
            options.truncate(MAX_WORK_START_OPTIONS);
            if options.is_empty() {
                changed |= self.set_work_start(this, None)?;
                continue;
            }
            let build = |level: Level| {
                let mut built = assignment_state(turns, 0, level);
                let listed: Vec<Value> = options
                    .iter()
                    .enumerate()
                    .map(|(n, goal)| {
                        json!({
                            "option": format!("resume_C{}", n + 1),
                            "hours_since_latest": ((this.started_ms - earlier[goal.latest].started_ms) as f64 / 3_600_000.0).round(),
                            "conversations": goal.conversations,
                            "same_repository": goal.same_repo,
                            "shared_references": goal.shared,
                        })
                    })
                    .collect();
                built.state["unit"] = Value::String("conversation_start".into());
                built.state["references"] = json!(own);
                built.state["earlier_work"] = Value::Array(listed);
                built.est_tokens = estimate_tokens(&built.state);
                let mut text = |member: usize| {
                    let (text, count) = redact(&head_tail(&earlier[member].request, 200));
                    built.redactions += count;
                    text.replace('\n', " ")
                };
                let described: Vec<(String, String)> = options
                    .iter()
                    .enumerate()
                    .map(|(n, goal)| {
                        let requests = if level <= Level::EvidenceOnly {
                            String::new()
                        } else if goal.first == goal.latest {
                            format!(": '{}'", text(goal.latest))
                        } else {
                            format!(
                                ": first '{}'; latest '{}'",
                                text(goal.first),
                                text(goal.latest)
                            )
                        };
                        let mut context = format!("{} conversation", goal.conversations);
                        if goal.conversations != 1 {
                            context.push('s');
                        }
                        for reference in &goal.shared {
                            let (kind, value) =
                                reference.split_once(':').unwrap_or(("", reference));
                            let kind = if kind == "issue" {
                                "assigned issue"
                            } else {
                                kind
                            };
                            context.push_str(&format!("; same {kind} {value}"));
                        }
                        (
                            format!("resume_C{}", n + 1),
                            format!("Continues earlier work C{} ({context}){requests}.", n + 1),
                        )
                    })
                    .collect();
                (built, work_start_question(&described))
            };
            let key = task_unit_key(&session.provider, &session.session_id, 0);
            let Some(asked) = self.ask("work_start", &key, &build)? else {
                continue;
            };
            let chosen = asked.answers.get("work_start").and_then(|(answer, band)| {
                let n: usize = answer
                    .label
                    .as_deref()?
                    .strip_prefix("resume_C")?
                    .parse()
                    .ok()?;
                if !matches!(*band, "confident" | "tentative") {
                    return None;
                }
                let goal = options.get(n.checked_sub(1)?)?;
                Some((goal.latest, goal.shared.clone(), answer.confidence))
            });
            if let Some((latest, _, _)) = &chosen {
                union(&mut parent, *latest, position);
            }
            changed |= self.set_work_start(
                this,
                chosen.map(|(latest, shared, confidence)| (&earlier[latest], shared, confidence)),
            )?;
        }
        Ok(changed)
    }

    /// Replace the classifier's continuation link into `this`. Returns whether it changed.
    fn set_work_start(
        &mut self,
        this: &WorkStart,
        chosen: Option<(&WorkStart, Vec<String>, Option<f64>)>,
    ) -> Result<bool> {
        let keep = chosen.as_ref().map_or("", |(c, _, _)| c.member.as_str());
        let removed = self.conn.execute(
            "DELETE FROM work_relation WHERE to_id=?1 AND from_id<>?2 AND source='classifier'
               AND evidence LIKE ?3 || '%'",
            params![this.member, keep, WORK_START_EVIDENCE],
        )?;
        let Some((candidate, shared, confidence)) = chosen else {
            return Ok(removed > 0);
        };
        let existing: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM work_relation WHERE from_id=?1 AND to_id=?2 AND decision='accepted')",
            params![candidate.member, this.member],
            |r| r.get(0),
        )?;
        let mut evidence = format!(
            "{WORK_START_EVIDENCE} classifier judged the first request to continue this work"
        );
        if !shared.is_empty() {
            evidence.push_str(&format!("; shared {}", shared.join(", ")));
        }
        crate::insights::work::insert_relation(
            self.conn,
            &candidate.member,
            &this.member,
            "continuation",
            "accepted",
            "classifier",
            &evidence,
            confidence,
        )?;
        Ok(removed > 0 || !existing)
    }

    fn classify_relation(&mut self, relation: &RelationRef) -> Result<()> {
        let conn = self.conn;
        let feedback: Vec<String> = {
            let prefix = format!("{}|{}|", relation.to.0, relation.to.1);
            let mut stmt = conn.prepare(
                "SELECT label FROM view_label_effective
                 WHERE unit_kind = 'exchange' AND question_id = 'feedback' AND source <> 'heuristic'
                   AND substr(unit_key, 1, length(?1)) = ?1",
            )?;
            stmt.query_map(params![prefix], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        let build = |level: Level| {
            let mut redactions = 0;
            let earlier =
                task_side(conn, &relation.from, level, &mut redactions).unwrap_or(Value::Null);
            let mut later =
                task_side(conn, &relation.to, level, &mut redactions).unwrap_or(Value::Null);
            if !feedback.is_empty() {
                later["prior_feedback_labels"] = json!(feedback);
            }
            let state = json!({
                "unit": "relation",
                "earlier_task": earlier,
                "later_task": later,
                "hours_between": relation.gap_hours.map(|h| h.round()),
                "overlap": {"files": relation.files, "lines_changed": relation.lines},
            });
            let est_tokens = estimate_tokens(&state);
            (
                BuiltState {
                    state,
                    level,
                    redactions,
                    est_tokens,
                },
                rework_question(),
            )
        };
        let key = crate::insights::relations::relation_unit_key(&relation.from, &relation.to);
        self.ask("relation", &key, &build)?;
        Ok(())
    }

    fn defect_report_after(
        &self,
        session: &SessionRef,
        task_turns: &[i64],
        after: i64,
    ) -> Result<Option<i64>> {
        for turn in task_turns.iter().filter(|turn| **turn > after) {
            let key = turn_unit_key(&session.provider, &session.session_id, *turn);
            let label: Option<String> = self
                .conn
                .query_row(
                    "SELECT label FROM view_label_effective
                     WHERE unit_kind = 'exchange' AND unit_key = ?1 AND question_id = 'feedback'
                       AND source IN ('jev', 'override')",
                    params![key],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            if label.as_deref() == Some("correct_defect") {
                return Ok(Some(*turn));
            }
        }
        Ok(None)
    }
}

/// The exact request a pass would send for one unit.
pub fn preview(
    conn: &Connection,
    config: &ClassifierConfig,
    session: &SessionRef,
    pass: &str,
    unit: Option<i64>,
    level: Level,
) -> Result<Value> {
    let turns = load_turns(conn, &session.provider, &session.session_id)?;
    if turns.is_empty() {
        anyhow::bail!("session has no user turns");
    }
    let (built, questions, unit_key) = match pass {
        "segment" | "feedback" => {
            let position = unit.unwrap_or(1).clamp(1, turns.len().max(2) as i64 - 1) as usize;
            if position >= turns.len() {
                anyhow::bail!("session has a single turn; nothing to segment");
            }
            let key = turn_unit_key(&session.provider, &session.session_id, position as i64);
            if pass == "segment" {
                let first = (0, task_request_text(&turns[0]));
                let built = assignment_state(&turns, position, level);
                (
                    built,
                    task_assignment_question(Some(("T1", &first.1)), &[]),
                    key,
                )
            } else {
                (
                    exchange_state(&turns, position, level),
                    exchange_questions(),
                    key,
                )
            }
        }
        "labels" | "completion" => {
            let tasks = load_tasks(conn, session)?;
            let index = unit.unwrap_or(0);
            let task = tasks
                .iter()
                .find(|task| task.index == index)
                .ok_or_else(|| anyhow::anyhow!("task {index} not found"))?;
            let built = task_state(
                &task.harness,
                &turns,
                &task.turns,
                task.commits,
                task.subagents,
                &task.commit_signals,
                level,
            );
            let key = task_unit_key(&session.provider, &session.session_id, index);
            let questions = if pass == "labels" {
                task_label_questions(built.level)
            } else {
                let mut redactions = 0;
                let options: Vec<(i64, String)> = turns
                    .iter()
                    .filter(|turn| task.turns.contains(&turn.index))
                    .map(|turn| (turn.index, turn_option(turn, built.level, &mut redactions)))
                    .collect();
                completion_question(&options)
            };
            (built, questions, key)
        }
        "conversation" => {
            let batch_number = unit.unwrap_or(0).max(0) as usize;
            let repeats = repeated_requests(&turns);
            let judged = segment_judged(&turns, &BTreeMap::new(), &repeats);
            let batch = judged
                .chunks(SEGMENT_BATCH_TURNS)
                .nth(batch_number)
                .ok_or_else(|| anyhow::anyhow!("no conversation batch {batch_number}"))?;
            let indices: Vec<i64> = batch
                .iter()
                .map(|position| turns[*position].index)
                .collect();
            let key = format!("{}|{}|{batch_number}", session.provider, session.session_id);
            (
                conversation_state(&turns, batch, level),
                goal_shift_questions(&indices),
                key,
            )
        }
        other => anyhow::bail!(
            "unknown pass '{other}' (segment, conversation, feedback, labels, completion)"
        ),
    };
    let request = DecisionRequest {
        model: config.model_name(),
        state: built.state.clone(),
        questions,
        provider: config.provider.clone(),
    };
    let body = if config.backend.is_local() {
        super::agent::preview(&request)
    } else {
        request.body()
    };
    Ok(json!({
        "unit_key": unit_key,
        "level": built.level.as_str(),
        "redactions": built.redactions,
        "est_tokens": request_tokens(config, &request),
        "backend": config.backend,
        "model": config.model_name(),
        "endpoint": config.endpoint_name(),
        "request": body,
    }))
}

fn input_manifest(state: &Value, level: Level) -> Value {
    fn walk(value: &Value, refs: &mut Vec<Value>, omitted: &mut Vec<Value>) {
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    if key == "source_refs" {
                        if let Some(items) = value.as_array() {
                            for item in items {
                                if !refs.contains(item) {
                                    refs.push(item.clone());
                                }
                            }
                        }
                    } else if key == "omitted" {
                        omitted.push(value.clone());
                    } else {
                        walk(value, refs, omitted);
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(item, refs, omitted);
                }
            }
            _ => {}
        }
    }
    let (mut refs, mut omitted) = (vec![], vec![]);
    walk(state, &mut refs, &mut omitted);
    json!({"normalizer_version":super::request::VERSION,"question_version":QUESTION_SET_VERSION,"content_level":level.as_str(),"source_refs":refs,"omitted_ranges":omitted})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::classify::client::{ClientError, ScriptedClient, canned_response};
    use crate::db::session_store::{MessageRecord, SessionRecord, store_session_record};

    #[test]
    fn skill_follow_through_state_uses_bounded_structural_actions() -> Result<()> {
        let conn = Connection::open_in_memory()?;
        crate::db::init_app_schema(&conn)?;
        conn.execute(
            "INSERT INTO fact_session_tool_call
             (provider, session_id, call_key, call_index, ts, tool_name, tool_category,
              status, target) VALUES ('claude', 's1', 't1', 0, '2026-10-01T10:00:00Z',
              'Bash', 'exec', 'ok', 'secret=do-not-send')",
            [],
        )?;
        let actions = post_skill_actions(&conn, "claude", "s1", 0, Some("2026-10-01T10:00:00Z"))?;
        assert_eq!(actions.len(), 1);
        assert!(!actions[0].to_string().contains("do-not-send"));
        Ok(())
    }

    fn message(key: &str, ts: &str, role: &str, text: &str) -> MessageRecord {
        MessageRecord {
            key: key.into(),
            ts: Some(ts.into()),
            role: role.into(),
            text: text.into(),
            is_compaction_summary: false,
        }
    }

    /// Session with three user turns: a feature ask, a different goal, and a
    /// return to the first goal.
    /// One session `s1` whose user turns are `users`, each with a short reply.
    fn seeded_with(users: &[&str]) -> Result<(Connection, SessionRef)> {
        let conn = Connection::open_in_memory()?;
        crate::db::init_app_schema(&conn)?;
        let mut record = SessionRecord::new("claude", "s1");
        record.started_at = Some("2026-10-01T10:00:00Z".into());
        record.ended_at = Some("2026-10-01T11:00:00Z".into());
        for (turn, user) in users.iter().enumerate() {
            let at = |minute: usize| format!("2026-10-01T10:{:02}:00Z", turn * 10 + minute);
            record
                .messages
                .push(message(&format!("u{turn}"), &at(0), "user", user));
            record
                .messages
                .push(message(&format!("a{turn}"), &at(1), "assistant", "Done."));
        }
        store_session_record(&conn, &record)?;
        crate::db::session_store::refresh_session_roots(&conn)?;
        crate::insights::refresh(&conn)?;
        Ok((
            conn,
            SessionRef {
                provider: "claude".into(),
                session_id: "s1".into(),
                repo_root: None,
            },
        ))
    }

    fn seeded() -> Result<(Connection, SessionRef)> {
        let conn = Connection::open_in_memory()?;
        crate::db::init_app_schema(&conn)?;
        let mut record = SessionRecord::new("claude", "s1");
        record.started_at = Some("2026-10-01T10:00:00Z".into());
        record.ended_at = Some("2026-10-01T11:00:00Z".into());
        record.messages = vec![
            message(
                "m1",
                "2026-10-01T10:00:00Z",
                "user",
                "Add a --weekly flag to the cost report",
            ),
            message("m2", "2026-10-01T10:01:00Z", "assistant", "Added the flag."),
            message(
                "m3",
                "2026-10-01T10:10:00Z",
                "user",
                "Separate thing: fix the README typo",
            ),
            message("m4", "2026-10-01T10:11:00Z", "assistant", "Fixed."),
            message(
                "m5",
                "2026-10-01T10:20:00Z",
                "user",
                "Back to the weekly flag: it breaks on empty weeks",
            ),
            message(
                "m6",
                "2026-10-01T10:21:00Z",
                "assistant",
                "Handled empty weeks.",
            ),
            message(
                "m7",
                "2026-10-01T10:30:00Z",
                "user",
                "Docs: also explain the flag in USER_GUIDE",
            ),
            message("m8", "2026-10-01T10:31:00Z", "assistant", "Documented."),
        ];
        store_session_record(&conn, &record)?;
        crate::db::session_store::refresh_session_roots(&conn)?;
        crate::insights::refresh(&conn)?;
        Ok((
            conn,
            SessionRef {
                provider: "claude".into(),
                session_id: "s1".into(),
                repo_root: None,
            },
        ))
    }

    fn scripted() -> ScriptedClient {
        ScriptedClient::new(|request| {
            let user = request
                .state
                .get("new_message")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            Ok(canned_response(request, |name, question| match name {
                "task_assignment" if user.starts_with("Separate") => ("new_task".into(), 0.9),
                "task_assignment" if user.starts_with("Back to") => ("resume_T1".into(), 0.8),
                "task_assignment" if user.starts_with("Docs") => ("new_task".into(), 0.7),
                "task_assignment" => ("continue".into(), 0.9),
                "completion_turn" => {
                    let criteria = question["criteria"].as_object().unwrap();
                    let last = criteria
                        .keys()
                        .filter(|k| k.starts_with("turn_"))
                        .max()
                        .unwrap()
                        .clone();
                    (last, 0.8)
                }
                "feedback" if user.is_empty() => ("other".into(), 0.5),
                "feedback" => ("accept_continue".into(), 0.7),
                "frustration" | "framing" | "progress" => ("1".into(), 0.6),
                "intent" => ("feature".into(), 0.8),
                "outcome" => ("completed_unverified".into(), 0.65),
                _ if question["type"] == "noul" => ("false".into(), 0.9),
                _ => {
                    let first = question["criteria"]
                        .as_object()
                        .unwrap()
                        .keys()
                        .next()
                        .unwrap()
                        .clone();
                    (first, 0.5)
                }
            }))
        })
    }

    fn options(max_usd: f64) -> RunOptions {
        RunOptions {
            level: Level::Conversation,
            max_usd,
            max_requests: None,
            passes: Passes::ALL,
            dry_run: false,
            dispatch_seconds: None,
            job_id: None,
        }
    }

    fn config() -> ClassifierConfig {
        ClassifierConfig {
            monthly_budget_usd: 10.0,
            ..ClassifierConfig::default()
        }
    }

    #[test]
    fn fingerprint_scopes_indexed_facts_to_the_conversation_and_subagents() -> Result<()> {
        use crate::db::session_store::{AgentKind, ToolCallRecord, refresh_session_roots};
        let (conn, root) = seeded()?;
        let original = session_fingerprint(&conn, &root)?;
        let mut other = SessionRecord::new("claude", "other");
        other.messages.push(message(
            "other-request",
            "2026-10-01T12:00:00Z",
            "user",
            "Unrelated work",
        ));
        store_session_record(&conn, &other)?;
        refresh_session_roots(&conn)?;
        assert_eq!(session_fingerprint(&conn, &root)?, original);
        let mut child = SessionRecord::new("claude", "child");
        child.parent_session_id = Some("s1".into());
        child.agent_kind = AgentKind::Subagent;
        child.messages.push(message(
            "child-request",
            "2026-10-01T10:01:00Z",
            "user",
            "Check this goal",
        ));
        child.tool_calls.push(ToolCallRecord {
            key: "child-tool".into(),
            tool_name: "Bash".into(),
            target: Some("cargo test".into()),
            status: "ok".into(),
            ..Default::default()
        });
        store_session_record(&conn, &child)?;
        refresh_session_roots(&conn)?;
        let with_child = session_fingerprint(&conn, &root)?;
        assert_ne!(with_child, original);
        conn.execute(
            "UPDATE fact_session_tool_call SET target='cargo build' WHERE session_id='child'",
            [],
        )?;
        assert_ne!(session_fingerprint(&conn, &root)?, with_child);
        for (sql, alias) in SESSION_FINGERPRINT_QUERIES.into_iter().zip(["m", "t"]) {
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map(params![root.provider, root.session_id], |r| {
                    r.get::<_, String>(3)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                plan.iter()
                    .any(|detail| detail.starts_with(&format!("SEARCH {alias} "))
                        && detail.contains("provider=? AND session_id=?")),
                "Fact lookups must constrain both conversation keys: {plan:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn segments_session_into_tasks_with_recorded_answers() -> Result<()> {
        let (conn, session) = seeded()?;
        let client = scripted();
        let summary = run(
            &conn,
            &client,
            &config(),
            std::slice::from_ref(&session),
            &options(1.0),
        )?;
        assert!(summary.sent > 0 && summary.stopped.is_none(), "{summary:?}");
        let rows: Vec<(i64, String, String)> = conn
            .prepare(
                "SELECT task_index, turn_list, segmentation_source FROM derived_task
                 WHERE session_id = 's1' ORDER BY task_index",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?;
        assert_eq!(
            rows,
            // The one-turn README detour between two turns of T1 is an aside.
            vec![
                (0, "0,1,2".to_string(), "classified".to_string()),
                (1, "3".to_string(), "classified".to_string()),
            ]
        );
        let completion: (Option<i64>, String) = conn.query_row(
            "SELECT completion_turn, completion_source FROM derived_task WHERE session_id = 's1' AND task_index = 0",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(completion, (Some(2), "jev".to_string()));
        let intent: String = conn.query_row(
            "SELECT label FROM view_label_effective WHERE unit_kind = 'task' AND unit_key = 'claude|s1|0'
               AND question_id = 'intent'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(intent, "feature");
        Ok(())
    }

    #[test]
    fn segmentation_without_stages_asks_once_per_conversation() -> Result<()> {
        let (conn, session) = seeded()?;
        let client = ScriptedClient::new(|request| {
            let users: HashMap<String, String> = request.state["turns"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|turn| {
                    (
                        format!("turn_{}", turn["turn"]),
                        turn["user"].as_str().unwrap_or("").to_string(),
                    )
                })
                .collect();
            Ok(canned_response(request, |name, _| {
                let user = users.get(name).map(String::as_str).unwrap_or("");
                if user.starts_with("Separate") || user.starts_with("Docs") {
                    ("new_goal".into(), 0.9)
                } else {
                    ("same_goal".into(), 0.9)
                }
            }))
        });
        let passes = Passes {
            segment: true,
            feedback: false,
            labels: false,
            completion: false,
            rework: false,
            stages: false,
            skills: false,
            prs: false,
            starts: false,
        };
        let summary = run(
            &conn,
            &client,
            &config(),
            std::slice::from_ref(&session),
            &RunOptions {
                passes,
                ..options(1.0)
            },
        )?;
        assert_eq!(summary.units.get("conversation"), Some(&1));
        assert_eq!(summary.units.get("turn"), None);
        assert_eq!(client.calls(), 1);
        let rows: Vec<(i64, String)> = conn
            .prepare(
                "SELECT task_index, turn_list FROM derived_task
                 WHERE session_id = 's1' ORDER BY task_index",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        assert_eq!(
            rows,
            vec![
                (0, "0".to_string()),
                (1, "1,2".to_string()),
                (2, "3".to_string()),
            ]
        );
        Ok(())
    }

    #[test]
    fn a_repeated_request_continues_the_goal_it_repeats_without_asking() {
        let prompt = "You are running as a local coding agent. Your assigned issue ID is 42. \
                      Start by reading the issue, then complete it.";
        let turn = |index: i64, user: &str| TurnFacts {
            index,
            user: user.into(),
            ..TurnFacts::default()
        };
        let turns = vec![
            turn(0, prompt),
            turn(1, "go"),
            turn(
                2,
                "Now a separate thing: rename the config file and update every caller of it.",
            ),
            // The platform ran the same issue again with the same prompt.
            turn(3, &prompt.replace(". Start", ".\n\n  Start")),
            turn(4, "go"),
            // The same prompt again with a few words added.
            turn(5, &format!("{prompt} It's a bug fix.")),
            // Longer than the first prompt but not a re-send of it.
            turn(6, &format!("{prompt}Extra")),
        ];
        let repeats = repeated_requests(&turns);
        assert_eq!(
            repeats,
            BTreeMap::from([(3, 0), (5, 0)]),
            "whitespace differences and added words still repeat; a short 'go' is a reply, \
             not a request"
        );
        let overrides = BTreeMap::from([(2, 5)]);
        assert_eq!(segment_judged(&turns, &overrides, &repeats), vec![1, 4, 6]);
    }

    #[test]
    fn a_repeat_needs_80_chars_and_at_most_a_short_addition() {
        let turns: Vec<TurnFacts> = [
            "x".repeat(79),
            "x".repeat(79),
            "y".repeat(80),
            "y".repeat(80),
            format!(
                "{} {}",
                "y".repeat(80),
                "z".repeat(REPEAT_MAX_ADDED_CHARS - 1)
            ),
            format!("{} {}", "y".repeat(80), "z".repeat(REPEAT_MAX_ADDED_CHARS)),
        ]
        .iter()
        .enumerate()
        .map(|(index, user)| TurnFacts {
            index: index as i64,
            user: user.clone(),
            ..TurnFacts::default()
        })
        .collect();
        assert_eq!(
            repeated_requests(&turns),
            BTreeMap::from([(3, 2), (4, 2)]),
            "79 chars is a reply, 80 a request; the addition counts its leading space"
        );
    }

    #[test]
    fn a_repeat_then_different_work_still_opens_a_new_goal() -> Result<()> {
        let prompt = "You are running as a local coding agent. Your assigned issue ID is 42. \
                      Start by reading the issue, then complete it.";
        let different = "Separate thing: write a migration that adds an index to the billing \
                         table, then backfill the invoice totals for last month and check them.";
        let (conn, session) = seeded_with(&[
            prompt,
            prompt,
            // The prompt re-sent with clearly different work after it.
            &format!("{prompt} {different}"),
            different,
        ])?;
        let asked = std::sync::Arc::new(Mutex::new(Vec::<Vec<String>>::new()));
        let log = asked.clone();
        let client = ScriptedClient::new(move |request| {
            log.lock()
                .unwrap()
                .push(request.questions.keys().cloned().collect());
            Ok(canned_response(request, |name, _| {
                if name == "turn_3" {
                    ("new_goal".into(), 0.9)
                } else {
                    ("same_goal".into(), 0.9)
                }
            }))
        });
        run(
            &conn,
            &client,
            &config(),
            std::slice::from_ref(&session),
            &RunOptions {
                passes: Passes {
                    segment: true,
                    feedback: false,
                    labels: false,
                    completion: false,
                    rework: false,
                    stages: false,
                    skills: false,
                    prs: false,
                    starts: false,
                },
                ..options(1.0)
            },
        )?;
        assert_eq!(
            *asked.lock().unwrap(),
            vec![vec!["turn_2".to_string(), "turn_3".to_string()]],
            "the plain repeat is not asked; the long addition and the new work are"
        );
        let rows: Vec<(i64, String)> = conn
            .prepare(
                "SELECT task_index, turn_list FROM derived_task
                 WHERE session_id = 's1' ORDER BY task_index",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        assert_eq!(rows, vec![(0, "0,1,2".to_string()), (1, "3".to_string())]);
        Ok(())
    }

    #[test]
    fn asking_a_task_again_at_a_lower_level_retires_answers_it_no_longer_asks() -> Result<()> {
        let dropped: Vec<String> = task_label_questions(Level::Conversation)
            .keys()
            .filter(|question| {
                !task_label_questions(Level::EvidenceOnly).contains_key(question.as_str())
            })
            .cloned()
            .collect();
        assert!(!dropped.is_empty());
        let (conn, session) = seeded()?;
        let client = scripted();
        let passes = Passes {
            segment: false,
            feedback: false,
            labels: true,
            completion: false,
            rework: false,
            stages: false,
            skills: false,
            prs: false,
            starts: false,
        };
        for level in [Level::Conversation, Level::EvidenceOnly] {
            run(
                &conn,
                &client,
                &config(),
                std::slice::from_ref(&session),
                &RunOptions {
                    level,
                    passes,
                    ..options(1.0)
                },
            )?;
        }
        for question in &dropped {
            let current: i64 = conn.query_row(
                "SELECT COUNT(*) FROM classification_result
                 WHERE source = 'jev' AND unit_kind = 'task' AND question_id = ?1
                   AND superseded_by IS NULL",
                [question],
                |row| row.get(0),
            )?;
            assert_eq!(current, 0, "{question} keeps a stale answer");
        }
        Ok(())
    }

    #[test]
    fn goal_shift_question_names_a_finished_goal_followed_by_another_thing() {
        let questions = goal_shift_questions(&[3]);
        let question = &questions["turn_3"];
        let new_goal = question["criteria"]["new_goal"].as_str().unwrap();
        assert!(new_goal.contains("different thing"), "{new_goal}");
        assert!(new_goal.contains("minutes later"), "{new_goal}");
        assert!(
            question["instructions"]
                .as_str()
                .unwrap()
                .contains("request that started the goal"),
            "{question}"
        );
    }

    #[test]
    fn outcome_model_asks_the_outcome_question_on_its_own() -> Result<()> {
        let (conn, session) = seeded()?;
        let seen = std::sync::Arc::new(Mutex::new(Vec::<(String, Vec<String>)>::new()));
        let log = seen.clone();
        let client = ScriptedClient::new(move |request| {
            log.lock().unwrap().push((
                request.model.clone(),
                request.questions.keys().cloned().collect(),
            ));
            Ok(canned_response(request, |name, question| match name {
                "outcome" => ("answered".into(), 0.9),
                _ if question["type"] == "noul" => ("false".into(), 0.9),
                _ if question["type"] == "score" => ("1".into(), 0.6),
                _ => {
                    let first = question["criteria"]
                        .as_object()
                        .unwrap()
                        .keys()
                        .next()
                        .unwrap()
                        .clone();
                    (first, 0.6)
                }
            }))
        });
        let mut cfg = config();
        cfg.backend = Backend::Claude;
        cfg.claude.outcome_model = Some("claude-sonnet-5-5".into());
        cfg.concurrency = 1;
        let passes = Passes {
            segment: false,
            feedback: false,
            labels: true,
            completion: false,
            rework: false,
            stages: false,
            skills: false,
            prs: false,
            starts: false,
        };
        let summary = run(
            &conn,
            &client,
            &cfg,
            std::slice::from_ref(&session),
            &RunOptions {
                passes,
                ..options(1.0)
            },
        )?;
        assert_eq!(summary.units.get("task"), Some(&1));
        assert_eq!(summary.units.get("task_outcome"), Some(&1));
        let seen = seen.lock().unwrap().clone();
        let outcome: Vec<_> = seen
            .iter()
            .filter(|(_, q)| q.contains(&"outcome".to_string()))
            .collect();
        assert_eq!(outcome.len(), 1, "{seen:?}");
        assert_eq!(outcome[0].1, vec!["outcome".to_string()]);
        assert_eq!(outcome[0].0, "claude-code/claude-sonnet-5-5");
        assert!(
            seen.iter()
                .any(|(model, q)| model == "claude-code/claude-haiku-5-5"
                    && q.contains(&"intent".to_string()))
        );
        let (label, model): (String, String) = conn.query_row(
            "SELECT r.label, r.model_version FROM view_label_effective v
               JOIN classification_result r ON r.unit_kind = v.unit_kind AND r.unit_key = v.unit_key
                AND r.question_id = v.question_id AND r.superseded_by IS NULL AND r.source = 'jev'
             WHERE v.unit_kind = 'task' AND v.unit_key = 'claude|s1|0' AND v.question_id = 'outcome'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(
            (label.as_str(), model.as_str()),
            ("answered", "claude-code/claude-sonnet-5-5")
        );
        // A second run is served from cache, labels and outcome alike.
        let before = client.calls();
        run(
            &conn,
            &client,
            &cfg,
            std::slice::from_ref(&session),
            &RunOptions {
                passes,
                ..options(1.0)
            },
        )?;
        assert_eq!(client.calls(), before);
        let intent: i64 = conn.query_row(
            "SELECT COUNT(*) FROM classification_result WHERE source = 'jev' AND unit_kind = 'task' AND question_id = 'intent' AND superseded_by IS NULL",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(
            intent, 1,
            "the outcome request must not supersede the other labels"
        );
        Ok(())
    }

    #[test]
    fn second_run_is_served_from_cache() -> Result<()> {
        let (conn, session) = seeded()?;
        let client = scripted();
        run(
            &conn,
            &client,
            &config(),
            std::slice::from_ref(&session),
            &options(1.0),
        )?;
        let first = client.calls();
        let summary = run(
            &conn,
            &client,
            &config(),
            std::slice::from_ref(&session),
            &options(1.0),
        )?;
        assert_eq!(client.calls(), first, "no request should be re-sent");
        assert_eq!(summary.sent, 0);
        assert!(summary.cached > 0);
        Ok(())
    }

    #[test]
    fn uncertain_assignment_falls_back_to_continue() -> Result<()> {
        let (conn, session) = seeded()?;
        let client = ScriptedClient::new(|request| {
            Ok(canned_response(request, |name, _| match name {
                "task_assignment" => ("new_task".into(), 0.2),
                _ => ("other".into(), 0.2),
            }))
        });
        let passes = Passes {
            segment: true,
            feedback: false,
            labels: false,
            completion: false,
            rework: false,
            stages: true,
            skills: false,
            prs: false,
            starts: false,
        };
        run(
            &conn,
            &client,
            &config(),
            &[session],
            &RunOptions {
                passes,
                ..options(1.0)
            },
        )?;
        let tasks: i64 = conn.query_row(
            "SELECT COUNT(*) FROM derived_task WHERE session_id = 's1'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(tasks, 1);
        Ok(())
    }

    #[test]
    fn stopped_jobs_resume_without_resetting_spend_or_mutating_during_planning() -> Result<()> {
        let (conn, session) = seeded()?;
        let client = scripted();
        let cfg = config();
        let mut opts = options(1.0);
        opts.dispatch_seconds = Some(0);
        let first = run(&conn, &client, &cfg, std::slice::from_ref(&session), &opts)?;
        assert_eq!(first.sent, 0);
        assert!(first.stopped.is_some());
        let id = first.job_id.unwrap();
        conn.execute(
            "UPDATE classification_job SET spent_usd=0.1 WHERE id=?1",
            [id],
        )?;
        let (sessions, resume) = resume_job(&conn, id, &cfg)?;
        assert!((resume.max_usd - 0.9).abs() < 1e-9);
        assert_eq!(
            conn.query_row(
                "SELECT state FROM classification_job WHERE id=?1",
                [id],
                |r| r.get::<_, String>(0)
            )?,
            "pending"
        );
        let result = run(&conn, &client, &cfg, &sessions, &resume)?;
        assert!(result.sent > 0);
        let spent: f64 = conn.query_row(
            "SELECT spent_usd FROM classification_job WHERE id=?1",
            [id],
            |r| r.get(0),
        )?;
        assert!((spent - 0.1 - result.cost_usd).abs() < 1e-9);
        let mut changed = cfg;
        changed.model = "different-policy".into();
        assert!(resume_job(&conn, id, &changed).is_err());
        Ok(())
    }

    fn local(backend: Backend) -> ClassifierConfig {
        ClassifierConfig {
            backend,
            // Exhausted dollar budgets must not hold back a local agent.
            monthly_budget_usd: 0.0,
            project_monthly_budget_usd: 0.0,
            ..ClassifierConfig::default()
        }
    }

    fn free(kind: Option<ErrorKind>) -> ScriptedClient {
        let answers = scripted();
        ScriptedClient::new(move |request| match kind {
            Some(kind) => Err(ClientError {
                kind,
                status: None,
                message: "agent says no".into(),
                attempts: 1,
            }),
            None => {
                answers
                    .decide(request)
                    .map(|response| crate::classify::client::DecisionResponse {
                        cost_usd: Some(0.0),
                        http_status: 0,
                        ..response
                    })
            }
        })
    }

    #[test]
    fn request_limit_is_exact_and_a_later_run_continues_from_the_cache() -> Result<()> {
        let config = local(Backend::Claude);
        let limited = |n| RunOptions {
            max_requests: Some(n),
            ..options(0.5)
        };
        let (conn, session) = seeded()?;
        let sessions = std::slice::from_ref(&session);
        let client = free(None);
        run(&conn, &client, &config, sessions, &limited(1000))?;
        let needed = client.calls();
        assert!(needed > 6, "{needed}");

        for limit in 1..=needed {
            let (conn, session) = seeded()?;
            let sessions = std::slice::from_ref(&session);
            let client = free(None);
            let first = run(&conn, &client, &config, sessions, &limited(limit))?;
            assert_eq!(client.calls(), limit);
            assert_eq!(first.requests, limit);
            assert_eq!(first.stopped.is_some(), limit < needed, "{first:?}");
            if limit == needed / 2 {
                let (sessions, options) = resume_job(&conn, first.job_id.unwrap(), &config)?;
                assert_eq!(options.max_requests, Some(50));
                let rest = run(&conn, &client, &config, &sessions, &options)?;
                assert_eq!(rest.stopped, None);
                assert_eq!(client.calls(), needed);
            }
        }
        Ok(())
    }

    #[test]
    fn local_runs_record_no_spend_and_name_the_model_that_answered() -> Result<()> {
        let (conn, session) = seeded()?;
        let config = local(Backend::Claude);
        let sessions = std::slice::from_ref(&session);
        let plan = plan(&conn, &config, sessions, Level::Conversation)?;
        assert!(plan.requests > 0 && plan.est_tokens > plan.requests * 800);
        assert_eq!(plan.est_usd, 0.0);
        let client = free(None);
        let summary = run(&conn, &client, &config, sessions, &options(0.5))?;
        assert_eq!(summary.stopped, None);
        assert_eq!(summary.cost_usd, 0.0);
        assert_eq!(monthly_spend(&conn)?, 0.0);
        let spend_rows: i64 =
            conn.query_row("SELECT COUNT(*) FROM classifier_project_spend", [], |r| {
                r.get(0)
            })?;
        assert_eq!(spend_rows, 0);
        let models: String = conn.query_row(
            "SELECT group_concat(model_version) FROM (SELECT DISTINCT model_version
             FROM classification_result WHERE source='jev' AND question_id != 'outcome'
             ORDER BY 1)",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(models, "claude-code/claude-haiku-5-5");
        let outcome_models: String = conn.query_row(
            "SELECT group_concat(model_version) FROM (SELECT DISTINCT model_version
             FROM classification_result WHERE source='jev' AND question_id = 'outcome'
             ORDER BY 1)",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(
            outcome_models, "claude-code/claude-sonnet-5-5",
            "Claude asks the outcome of Sonnet by default"
        );
        let run_row: (String, String) =
            conn.query_row("SELECT model, endpoint FROM classifier_run", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?;
        assert_eq!(
            run_row,
            ("claude-code/claude-haiku-5-5".into(), "local:claude".into())
        );
        Ok(())
    }

    #[test]
    fn backends_and_models_never_share_cached_answers() -> Result<()> {
        let (conn, session) = seeded()?;
        let sessions = std::slice::from_ref(&session);
        let mut other_model = local(Backend::Claude);
        other_model.claude.model = Some("claude-sonnet-5-5".into());
        let configs = [
            config(),
            local(Backend::Claude),
            other_model,
            local(Backend::Codex),
        ];
        for config in &configs {
            let summary = run(&conn, &free(None), config, sessions, &options(0.5))?;
            assert_eq!(summary.cached, 0, "{}", config.model_name());
            let again = free(None);
            run(&conn, &again, config, sessions, &options(0.5))?;
            assert_eq!(again.calls(), 0, "{}", config.model_name());
        }
        Ok(())
    }

    #[test]
    fn login_and_usage_limit_errors_stop_a_local_run_but_a_bad_answer_does_not() -> Result<()> {
        for (kind, stops) in [
            (ErrorKind::Auth, true),
            (ErrorKind::UsageLimit, true),
            (ErrorKind::Unavailable, true),
            (ErrorKind::Timeout, false),
            (ErrorKind::BadResponse, false),
        ] {
            let (conn, session) = seeded()?;
            let client = free(Some(kind));
            let config = local(Backend::Codex);
            let sessions = std::slice::from_ref(&session);
            let summary = run(&conn, &client, &config, sessions, &options(0.5))?;
            assert_eq!(client.calls() == 1, stops, "{kind:?}");
            assert_eq!(summary.requests, client.calls());
            assert_eq!(
                summary.stopped,
                stops.then(|| "aborted: agent says no".to_string())
            );
            assert_eq!(summary.last_error.as_deref(), Some("agent says no"));
        }
        Ok(())
    }

    #[test]
    fn budget_cap_stops_the_run() -> Result<()> {
        let (conn, session) = seeded()?;
        let client = scripted();
        let summary = run(&conn, &client, &config(), &[session], &options(0.000_000_1))?;
        assert_eq!(client.calls(), 0);
        assert!(
            summary
                .stopped
                .as_deref()
                .unwrap_or("")
                .starts_with("budget")
        );
        Ok(())
    }

    #[test]
    fn auth_failure_aborts_and_keeps_heuristics() -> Result<()> {
        let (conn, session) = seeded()?;
        let client = ScriptedClient::new(|_| {
            Err(ClientError {
                kind: ErrorKind::Auth,
                status: Some(401),
                message: "bad key".into(),
                attempts: 1,
            })
        });
        let summary = run(&conn, &client, &config(), &[session], &options(1.0))?;
        assert_eq!(client.calls(), 1);
        assert!(
            summary
                .stopped
                .as_deref()
                .unwrap_or("")
                .starts_with("aborted")
        );
        let source: String = conn.query_row(
            "SELECT segmentation_source FROM derived_task WHERE session_id = 's1'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(source, "whole_session");
        Ok(())
    }

    #[test]
    fn plan_sends_nothing_and_estimates_tokens() -> Result<()> {
        let (conn, session) = seeded()?;
        let summary = plan(&conn, &config(), &[session], Level::Conversation)?;
        assert!(summary.est_tokens > 0);
        // Every turn gets stage questions; turns after the first also get task assignment.
        assert_eq!(summary.units.get("turn"), Some(&4));
        assert_eq!(summary.units.get("exchange"), Some(&3));
        let runs: i64 =
            conn.query_row("SELECT COUNT(*) FROM classifier_run", [], |row| row.get(0))?;
        assert_eq!(runs, 0);
        Ok(())
    }

    #[test]
    fn completion_reopened_after_defect_report() -> Result<()> {
        let (conn, session) = seeded()?;
        // Single task; Jev says done at turn 1, but turn 2 reports a defect.
        let client = ScriptedClient::new(|request| {
            let user = request
                .state
                .get("user_message")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            Ok(canned_response(request, |name, question| match name {
                "task_assignment" => ("continue".into(), 0.9),
                "feedback" if user.starts_with("Back to") => ("correct_defect".into(), 0.8),
                "feedback" => ("accept_continue".into(), 0.8),
                "completion_turn" => ("turn_1".into(), 0.7),
                _ if question["type"] == "noul" => ("false".into(), 0.9),
                _ if question["type"] == "score" => ("1".into(), 0.6),
                _ => ("other".into(), 0.6),
            }))
        });
        run(&conn, &client, &config(), &[session], &options(1.0))?;
        let mark: Option<i64> = conn.query_row(
            "SELECT completion_turn FROM task_completion_mark WHERE session_id = 's1' AND source = 'jev'",
            [],
            |row| row.get(0),
        )?;
        // canned answers carry no probabilities, so no later turn qualifies.
        assert_eq!(mark, None);
        Ok(())
    }

    #[test]
    fn rework_pass_labels_relations_between_tasks() -> Result<()> {
        let conn = Connection::open_in_memory()?;
        crate::db::init_app_schema(&conn)?;
        for (id, day, ask) in [
            ("early", "01", "Add the parser"),
            ("late", "03", "Fix the parser crash"),
        ] {
            let mut record = SessionRecord::new("claude", id);
            record.started_at = Some(format!("2026-10-{day}T10:00:00Z"));
            record.ended_at = Some(format!("2026-10-{day}T11:00:00Z"));
            record.messages = vec![message(
                "u1",
                &format!("2026-10-{day}T10:00:00Z"),
                "user",
                ask,
            )];
            store_session_record(&conn, &record)?;
        }
        crate::db::session_store::refresh_session_roots(&conn)?;
        for (session, ts, side) in [
            ("early", "2026-10-01T10:05:00Z", "+"),
            ("late", "2026-10-03T10:05:00Z", "-"),
        ] {
            conn.execute(
                "INSERT INTO fact_session_code_change(provider, session_id, change_ts, repo_root, rel_path, source_kind)
                 VALUES ('claude', ?1, ?2, '/repo', 'src/p.rs', 'tool_write')",
                params![session, ts],
            )?;
            let id = conn.last_insert_rowid();
            for hash in ["a", "b", "c", "d", "e", "f"] {
                conn.execute(
                    "INSERT INTO fact_session_code_change_line_hashes(code_change_id, side, line_hash, count)
                     VALUES (?1, ?2, ?3, 1)",
                    params![id, side, hash],
                )?;
            }
        }
        crate::insights::refresh(&conn)?;
        let heuristic: String = conn.query_row(
            "SELECT label FROM view_label_effective WHERE unit_kind = 'relation'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(heuristic, "defect_correction");
        let client = ScriptedClient::new(|request| {
            assert_eq!(request.state["unit"], "relation");
            assert_eq!(
                request.state["earlier_task"]["first_request"],
                "Add the parser"
            );
            Ok(canned_response(request, |_, _| {
                ("requirement_change".into(), 0.8)
            }))
        });
        let passes = Passes {
            segment: false,
            feedback: false,
            labels: false,
            completion: false,
            rework: true,
            stages: false,
            skills: false,
            prs: false,
            starts: false,
        };
        let late = SessionRef {
            provider: "claude".into(),
            session_id: "late".into(),
            repo_root: Some("/repo".into()),
        };
        run(
            &conn,
            &client,
            &config(),
            &[late],
            &RunOptions {
                passes,
                ..options(1.0)
            },
        )?;
        assert_eq!(client.calls(), 1);
        let (label, source): (String, String) = conn.query_row(
            "SELECT label, source FROM view_label_effective WHERE unit_kind = 'relation'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(
            (label.as_str(), source.as_str()),
            ("requirement_change", "jev")
        );
        Ok(())
    }

    #[test]
    fn stage_questions_ride_with_task_assignment_and_cover_turn_zero() -> Result<()> {
        let (conn, session) = seeded()?;
        let client = scripted();
        run(
            &conn,
            &client,
            &config(),
            std::slice::from_ref(&session),
            &options(1.0),
        )?;
        let requests = client.requests.lock().unwrap().clone();
        let turn_requests: Vec<_> = requests
            .iter()
            .filter(|r| r.state["unit"] == "user_turn")
            .collect();
        assert_eq!(turn_requests.len(), 4, "one request per user turn");
        let first = turn_requests[0];
        assert!(first.questions.contains_key("turn_stage"));
        assert!(!first.questions.contains_key("task_assignment"));
        assert!(turn_requests[1..].iter().all(|r| {
            r.questions.contains_key("task_assignment")
                && r.questions.contains_key("turn_stage")
                && r.questions.contains_key("request_kind")
                && r.questions.contains_key("unrequested_changes")
        }));
        assert!(first.state.get("current_turn").is_some());
        let stages: i64 = conn.query_row(
            "SELECT COUNT(*) FROM classification_result
             WHERE source = 'jev' AND unit_kind = 'turn' AND question_id = 'turn_stage' AND superseded_by IS NULL",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(stages, 4);
        Ok(())
    }
    #[test]
    fn project_limit_and_reported_overrun_are_persisted() -> Result<()> {
        let (conn, mut session) = seeded()?;
        conn.execute("INSERT INTO metadata_repositories(id,repo_root,repo_name) VALUES(1,'/project','project')",[])?;
        conn.execute("UPDATE metadata_sessions SET repository_id=1", [])?;
        session.repo_root = Some("/project".into());
        crate::classify::automatic::configure_limits(&conn, "/project", 0.00000001, 0.5, 56)?;
        let client = scripted();
        let summary = run(
            &conn,
            &client,
            &config(),
            std::slice::from_ref(&session),
            &options(1.0),
        )?;
        assert_eq!(client.calls(), 0);
        assert!(summary.stopped.unwrap().contains("project budget"));
        crate::classify::automatic::configure_limits(&conn, "/project", 2.0, 0.5, 56)?;
        let client = ScriptedClient::new(|r| {
            let mut response = canned_response(r, |_, q| {
                (
                    q["criteria"]
                        .as_object()
                        .unwrap()
                        .keys()
                        .next()
                        .unwrap()
                        .clone(),
                    0.8,
                )
            });
            response.cost_usd = Some(0.7);
            Ok(response)
        });
        let summary = run(&conn, &client, &config(), &[session], &options(0.5))?;
        assert_eq!(client.calls(), 1);
        assert_eq!(summary.cost_usd, 0.7);
        assert!(summary.stopped.is_some());
        assert_eq!(
            crate::classify::automatic::project_spend(&conn, "/project")?,
            0.7
        );
        assert_eq!(monthly_spend(&conn)?, 0.7);
        Ok(())
    }

    #[test]
    fn simultaneous_classifier_entry_point_cannot_dispatch() -> Result<()> {
        use fs2::FileExt;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("vca.db");
        let conn = Connection::open(&path)?;
        crate::db::init_app_schema(&conn)?;
        let lock = std::fs::File::create(path.with_extension("classifier.lock"))?;
        lock.try_lock_exclusive()?;
        let client = scripted();
        let error = run(&conn, &client, &config(), &[], &options(0.5)).unwrap_err();
        assert!(error.to_string().contains("Another classification run"));
        assert_eq!(client.calls(), 0);
        drop(lock);
        assert!(run(&conn, &client, &config(), &[], &options(0.5)).is_ok());
        Ok(())
    }

    /// Two Multica runs of one issue and an unrelated run, an hour apart each.
    fn issue_runs() -> Result<(Connection, Vec<SessionRef>)> {
        let conn = Connection::open_in_memory()?;
        crate::db::init_app_schema(&conn)?;
        let runs = [
            (
                "r1",
                "2026-10-01T10:00:00Z",
                "issue-0001-aaaa",
                "Fix the RocketReach page size cap",
            ),
            (
                "r2",
                "2026-10-01T11:00:00Z",
                "issue-0002-bbbb",
                "Rotate the staging certificates",
            ),
            (
                "r3",
                "2026-10-01T12:00:00Z",
                "issue-0001-aaaa",
                "Monitoring verdict: page size 100 still fails",
            ),
            (
                "r4",
                "2026-10-01T13:00:00Z",
                "issue-0001-aaaa",
                "Engineering handback: cap set to 15",
            ),
        ];
        let mut sessions = Vec::new();
        for (id, ts, issue, comment) in runs {
            let mut record = SessionRecord::new("opencode", id);
            record.started_at = Some(ts.into());
            record.ended_at = Some(ts.into());
            record.messages = vec![
                message(
                    &format!("{id}-u"),
                    ts,
                    "user",
                    &format!(
                        "You are running as a local coding agent for a Multica workspace.\n\nYour assigned issue ID is: {issue}\n\n[NEW COMMENT] Another agent (Monitoring Agent) just left a new comment.\n\n> {comment}\n\nReply as a comment."
                    ),
                ),
                message(&format!("{id}-a"), ts, "assistant", "Done."),
            ];
            store_session_record(&conn, &record)?;
            sessions.push(SessionRef {
                provider: "opencode".into(),
                session_id: id.into(),
                repo_root: None,
            });
        }
        crate::db::session_store::refresh_session_roots(&conn)?;
        crate::insights::refresh(&conn)?;
        Ok((conn, sessions))
    }

    fn starts_only() -> RunOptions {
        RunOptions {
            passes: Passes::parse("starts").unwrap(),
            ..options(1.0)
        }
    }

    /// Continue the earlier conversation that shares an issue, otherwise new work.
    fn issue_aware() -> ScriptedClient {
        ScriptedClient::new(|request| {
            let shared = request.state["earlier_work"]
                .as_array()
                .and_then(|list| {
                    list.iter().find(|c| {
                        c["shared_references"]
                            .as_array()
                            .is_some_and(|r| !r.is_empty())
                    })
                })
                .and_then(|c| c["option"].as_str())
                .map(str::to_owned);
            Ok(canned_response(request, |name, _| match name {
                "work_start" => (shared.clone().unwrap_or("new_work".into()), 0.9),
                _ => ("other".into(), 0.5),
            }))
        })
    }

    fn goal_members(conn: &Connection) -> Result<Vec<Vec<String>>> {
        let mut goals: Vec<Vec<String>> = crate::insights::work::items(conn)?
            .into_iter()
            .map(|w| {
                let mut ids: Vec<String> = w
                    .members
                    .iter()
                    .map(|m| m.task.session_id.clone())
                    .collect();
                ids.sort();
                ids
            })
            .collect();
        goals.sort();
        Ok(goals)
    }

    #[test]
    fn a_joined_goal_is_described_by_its_first_stated_request() -> Result<()> {
        let (conn, sessions) = issue_runs()?;
        run(&conn, &issue_aware(), &config(), &sessions, &starts_only())?;
        conn.execute(
            "UPDATE derived_task SET title='Assigned external task; substantive goal unavailable in this request.' WHERE session_id='r1'",
            [],
        )?;
        let goal = crate::insights::work::items(&conn)?
            .into_iter()
            .find(|w| w.members.iter().any(|m| m.task.session_id == "r1"))
            .unwrap();
        assert!(
            goal.title.starts_with("Monitoring verdict"),
            "{}",
            goal.title
        );
        assert_eq!(goal.members[0].task.session_id, "r1");
        Ok(())
    }

    #[test]
    fn runs_on_one_issue_join_without_asking_and_other_runs_are_asked() -> Result<()> {
        let (conn, sessions) = issue_runs()?;
        let client = issue_aware();
        run(&conn, &client, &config(), &sessions, &starts_only())?;
        assert_eq!(
            goal_members(&conn)?,
            vec![
                vec!["r1".to_string(), "r3".to_string(), "r4".to_string()],
                vec!["r2".to_string()]
            ]
        );
        let requests = client.requests.lock().unwrap().clone();
        // The first run has nothing earlier to continue, and later runs on its
        // issue are joined by the issue; only the run on another issue is asked.
        assert_eq!(requests.len(), 1);
        let asked = &requests[0];
        assert_eq!(asked.state["references"][0], "issue:issue-0002-bbbb");
        let offered = asked.state["earlier_work"].as_array().unwrap();
        assert_eq!(offered.len(), 1);
        assert_eq!(offered[0]["conversations"], 1);
        let described = asked.questions["work_start"]["criteria"]["resume_C1"]
            .as_str()
            .unwrap();
        assert!(
            described.contains("(1 conversation): 'Fix the RocketReach"),
            "{described}"
        );
        assert!(
            !asked.state["new_message"]
                .as_str()
                .unwrap()
                .contains("issue-0002"),
            "the goal text stays free of the envelope"
        );
        // Re-running is served from cache and keeps the same goals.
        run(&conn, &client, &config(), &sessions, &starts_only())?;
        assert_eq!(client.calls(), 1);
        Ok(())
    }

    #[test]
    fn new_work_and_uncertain_continuations_stay_separate_goals() -> Result<()> {
        let (conn, sessions) = issue_runs()?;
        let client = ScriptedClient::new(|request| {
            let uncertain = request.state["new_message"]
                .as_str()
                .is_some_and(|m| m.contains("verdict"));
            Ok(canned_response(request, |name, _| match name {
                "work_start" if uncertain => ("resume_C1".into(), 0.2),
                "work_start" => ("new_work".into(), 0.9),
                _ => ("other".into(), 0.5),
            }))
        });
        run(&conn, &client, &config(), &sessions, &starts_only())?;
        // "New work" keeps the run on another issue apart; runs on one issue
        // stay one goal whatever the classifier answers.
        assert_eq!(goal_members(&conn)?.len(), 2);
        Ok(())
    }

    #[test]
    fn a_shared_issue_reaches_runs_in_another_working_directory() -> Result<()> {
        let (conn, sessions) = issue_runs()?;
        conn.execute(
            "UPDATE derived_task SET repo_root='/work/run-'||session_id",
            [],
        )?;
        let client = issue_aware();
        run(&conn, &client, &config(), &sessions, &starts_only())?;
        assert_eq!(
            goal_members(&conn)?,
            vec![
                vec!["r1".to_string(), "r3".to_string(), "r4".to_string()],
                vec!["r2".to_string()]
            ]
        );
        Ok(())
    }

    #[test]
    fn a_manual_unlink_survives_the_classifier() -> Result<()> {
        let (conn, sessions) = issue_runs()?;
        let client = issue_aware();
        run(&conn, &client, &config(), &sessions, &starts_only())?;
        let member: String = conn.query_row(
            "SELECT identity_id FROM derived_work_member WHERE session_id='r3'",
            [],
            |r| r.get(0),
        )?;
        conn.execute(
            "UPDATE work_relation SET decision='rejected',source='manual',evidence='Manually detached' WHERE to_id=?1",
            [&member],
        )?;
        crate::insights::refresh(&conn)?;
        run(&conn, &client, &config(), &sessions, &starts_only())?;
        assert_eq!(goal_members(&conn)?.len(), 3);
        Ok(())
    }
}
