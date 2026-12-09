//! Local keyword and activity heuristics that fill the same label slots as
//! the optional classifier, marked `source = 'heuristic'`. They are the
//! baseline the classifier must beat and keep every view usable without it.

use anyhow::Result;
use rusqlite::{Connection, params};
use std::collections::{BTreeSet, HashMap};

pub const QUESTION_VERSION: &str = "heuristic-4";

fn contains_any(text: &str, words: &[&str]) -> bool {
    words.iter().any(|word| text.contains(word))
}

/// Edits a task made, by kind of file (see `stages::edit_kind`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EditMix {
    /// All edit calls, as counted by task structure.
    pub edits: i64,
    pub docs: i64,
    /// Source and test files.
    pub code: i64,
    /// Temporary files and reply drafts; not work on the project.
    pub scratch: i64,
}

impl EditMix {
    pub fn only(edits: i64) -> Self {
        Self {
            edits,
            ..Self::default()
        }
    }
}

/// The request itself asks for documentation.
fn asks_for_docs(text: &str) -> bool {
    contains_any(
        text,
        &[
            "readme",
            "documentation",
            "document the",
            "document how",
            "write docs",
            "write the docs",
            "update docs",
            "update the docs",
            "add docs",
            "changelog",
            "docstring",
            "doc comment",
        ],
    )
}

/// Intent from the opening request and the task's tool activity.
///
/// Delivery wrappers are stripped by `request::normalize` first. `docs` needs
/// documentation edits: doc files only, or an explicit docs ask whose edits
/// are not mostly code. Generic words (config, deploy, pipeline) only decide
/// when nothing more specific matched.
pub fn task_intent(first_request: &str, mix: EditMix, reads: i64) -> &'static str {
    let request = super::request::normalize(first_request);
    if request.goal_unavailable() {
        return "other";
    }
    let text = request.text.to_lowercase();
    let edit_calls = (mix.edits - mix.scratch).max(0);
    let docs_asked = asks_for_docs(&text);
    if contains_any(
        &text,
        &[
            "cache",
            "maintenance",
            "retention",
            "reliability",
            "outage",
            "incident",
            "kubectl",
            "restart",
            "rollback",
            "redeploy",
        ],
    ) && !docs_asked
    {
        return "ops_config";
    }
    if contains_any(&text, &["fix", "bug", "broken", "crash", "regression"]) {
        return "bug_fix";
    }
    if contains_any(
        &text,
        &[
            "review this",
            "review the",
            "code review",
            "review pr",
            "review my",
        ],
    ) {
        return "review";
    }
    if edit_calls == 0
        && contains_any(
            &text,
            &[
                "plan ",
                "plan.",
                "design",
                "proposal",
                "approach",
                "architecture",
                "spec ",
            ],
        )
    {
        return "planning_design";
    }
    if contains_any(
        &text,
        &["why ", "investigate", "debug", "root cause", "figure out"],
    ) && edit_calls <= 2
    {
        return "debug_investigate";
    }
    if edit_calls == 0 {
        return if reads > 0 || !text.trim().is_empty() {
            "research_explain"
        } else {
            "other"
        };
    }
    if contains_any(&text, &["error", "failing", "repair"]) {
        return "bug_fix";
    }
    if contains_any(
        &text,
        &[
            "refactor", "clean up", "cleanup", "rename", "simplify", "extract ",
        ],
    ) {
        return "refactor";
    }
    if contains_any(&text, &["test", "coverage"]) {
        return "tests";
    }
    if (mix.docs > 0 && mix.code == 0) || (docs_asked && mix.docs >= mix.code) {
        return "docs";
    }
    if contains_any(
        &text,
        &[
            "ci ",
            "pipeline",
            "deploy",
            "dependency",
            "dependencies",
            "upgrade",
            "release",
            "docker",
            "config",
            "namespace",
            "cluster",
            "helm",
            "terraform",
        ],
    ) {
        return "ops_config";
    }
    "feature"
}

/// Commit- and branch-derived evidence for `task_work_kind`, loaded once per
/// heuristic pass by `load_commit_signals`.
#[derive(Debug, Clone, Default)]
pub struct TaskCommitSignals {
    pub branch: Option<String>,
    pub commit_subjects: Vec<String>,
    pub issue_bug_label: bool,
}

/// A commit subject's conventional-commit type, or a revert, mapped onto the
/// feature/defect/chore split. `refactor` work is neither a new capability
/// nor a reported repair, so it is a chore; a revert undoes something, so it
/// counts as a defect even though it carries no conventional type of its own.
fn conventional_commit_kind(subject: &str) -> Option<&'static str> {
    let trimmed = subject.trim();
    if crate::analytics::is_revert_commit_message(trimmed) {
        return Some("defect");
    }
    let (head, _) = trimmed.split_once(':')?;
    let type_token = head.split('(').next().unwrap_or(head).trim();
    if type_token.is_empty() || type_token.contains(char::is_whitespace) {
        return None;
    }
    match type_token.to_lowercase().as_str() {
        "feat" | "feature" => Some("feature"),
        "fix" | "revert" => Some("defect"),
        "refactor" | "chore" | "docs" | "doc" | "test" | "tests" | "perf" | "ci" | "build"
        | "style" => Some("chore"),
        _ => None,
    }
}

/// A branch name's leading path segment, mapped the same way as a
/// conventional-commit type. Ticket-style branches (`PAC-1090-fix-...`) have
/// no recognized prefix and fall through to the fix-like regex instead.
fn branch_prefix_kind(branch: &str) -> Option<&'static str> {
    let trimmed = branch.trim().trim_start_matches("origin/");
    let prefix = trimmed.split('/').next().unwrap_or(trimmed).to_lowercase();
    match prefix.as_str() {
        "feat" | "feature" => Some("feature"),
        "fix" | "hotfix" | "revert" => Some("defect"),
        "chore" | "refactor" | "docs" | "doc" | "test" | "tests" | "perf" | "ci" | "build"
        | "style" => Some("chore"),
        _ => None,
    }
}

/// `defect` beats `feature` beats `chore` when several commits in the same
/// task disagree, so a defect fix buried in an otherwise-feature task is not
/// hidden from the mix metric.
fn pick_precedence(kinds: &[&'static str]) -> Option<&'static str> {
    if kinds.contains(&"defect") {
        Some("defect")
    } else if kinds.contains(&"feature") {
        Some("feature")
    } else if kinds.contains(&"chore") {
        Some("chore")
    } else {
        None
    }
}

/// Feature/defect/chore for one task. Precedence, most to least authoritative:
/// 1. A conventional-commit type (or revert) on an attributed commit.
/// 2. A linked GitHub issue already labeled a bug.
/// 3. The task's branch-name prefix.
/// 4. The existing fix-like-commit-message regex, over commit subjects, the
///    branch name, then the task's first request.
/// 5. The already-computed `intent`/`purpose`/`corrective_subtype` labels.
///
/// `rework` is never returned here: it is decided from task relations, not
/// from this per-task signal (see insights::work / explore::rework).
pub fn task_work_kind(
    first_request: &str,
    intent: &str,
    purpose: &str,
    corrective_subtype: &str,
    commits: &TaskCommitSignals,
) -> &'static str {
    let commit_kinds: Vec<&'static str> = commits
        .commit_subjects
        .iter()
        .filter_map(|subject| conventional_commit_kind(subject))
        .collect();
    if let Some(kind) = pick_precedence(&commit_kinds) {
        return kind;
    }
    if commits.issue_bug_label {
        return "defect";
    }
    if let Some(kind) = commits.branch.as_deref().and_then(branch_prefix_kind) {
        return kind;
    }
    let fix_like = commits
        .commit_subjects
        .iter()
        .any(|subject| crate::analytics::is_fix_like_commit_message(subject))
        || commits
            .branch
            .as_deref()
            .is_some_and(crate::analytics::is_fix_like_commit_message)
        || crate::analytics::is_fix_like_commit_message(first_request);
    if fix_like {
        return "defect";
    }
    if intent == "feature" {
        return "feature";
    }
    if corrective_subtype == "defect_repair" {
        return "defect";
    }
    if purpose == "new_capability" {
        return "feature";
    }
    if purpose == "unknown" && intent == "other" {
        return "unclear";
    }
    "chore"
}

/// `(repo_key, commit_sha)` pairs whose owning pull request fixes a GitHub
/// issue already labeled a bug candidate.
fn bug_labeled_commit_shas(conn: &Connection) -> Result<BTreeSet<(String, String)>> {
    let mut stmt = conn.prepare(
        "SELECT lu.repo_key, lu.commit_sha
         FROM fact_github_commit_pr_lookup lu
         JOIN fact_github_issue_fix_pull_request fx
           ON fx.repo_key = lu.repo_key AND fx.pr_number = lu.owning_pr_number
         JOIN fact_github_issue gi
           ON gi.repo_key = fx.repo_key AND gi.issue_number = fx.issue_number
         WHERE gi.bug_candidate_flag = 1 AND lu.owning_pr_number IS NOT NULL",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows.into_iter().collect())
}

/// Same as `bug_labeled_commit_shas`, filtered to `(repo_root, commit_sha)`
/// pairs of interest, for callers (`classify::run`) that only need signals
/// for one session's commits rather than the whole database. Filters by
/// `commit_sha` alone (SHAs collide across repos only in theory); callers
/// still check the resolved repo_key before trusting a match.
pub(crate) fn bug_labeled_commit_shas_among(
    conn: &Connection,
    shas: &[(String, String)],
) -> Result<BTreeSet<(String, String)>> {
    if shas.is_empty() {
        return Ok(BTreeSet::new());
    }
    let placeholders = shas.iter().map(|_| "?").collect::<Vec<_>>().join(",");
    let sql = format!(
        "SELECT lu.repo_key, lu.commit_sha
         FROM fact_github_commit_pr_lookup lu
         JOIN fact_github_issue_fix_pull_request fx
           ON fx.repo_key = lu.repo_key AND fx.pr_number = lu.owning_pr_number
         JOIN fact_github_issue gi
           ON gi.repo_key = fx.repo_key AND gi.issue_number = fx.issue_number
         WHERE gi.bug_candidate_flag = 1 AND lu.owning_pr_number IS NOT NULL
           AND lu.commit_sha IN ({placeholders})"
    );
    let mut stmt = conn.prepare(&sql)?;
    let sha_params: Vec<&str> = shas.iter().map(|(_, sha)| sha.as_str()).collect();
    let rows = stmt
        .query_map(rusqlite::params_from_iter(sha_params), |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows.into_iter().collect())
}

/// Per-task branch, commit subjects and bug-issue signal for `task_work_kind`.
/// Commits are attributed to a task using the same window as
/// `derived_task.commits` (insights::structure): from the task's start
/// through 4 hours after its last activity.
pub(crate) fn load_commit_signals(
    conn: &Connection,
) -> Result<HashMap<(String, String, i64), TaskCommitSignals>> {
    use crate::insights::structure::parse_ts;

    struct TaskWindow {
        branch: Option<String>,
        start: Option<i64>,
        end: Option<i64>,
    }
    let mut stmt = conn.prepare(
        "SELECT provider, session_id, task_index, git_branch, started_at, last_activity_at
         FROM derived_task",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut windows: HashMap<(String, String, i64), TaskWindow> = HashMap::new();
    for (provider, session_id, task, branch, started_at, last_activity_at) in rows {
        windows.insert(
            (provider, session_id, task),
            TaskWindow {
                branch,
                start: started_at.as_deref().and_then(parse_ts),
                end: last_activity_at
                    .as_deref()
                    .and_then(parse_ts)
                    .map(|ms| ms + 4 * 3_600_000),
            },
        );
    }

    let mut stmt = conn.prepare(
        "SELECT sm.provider, sm.session_id, sm.repo_root, sm.commit_sha, c.commit_time, c.subject
         FROM fact_commit_session_match sm
         JOIN fact_commit c ON c.repo_root = sm.repo_root AND c.commit_sha = sm.commit_sha
         WHERE sm.matched_lines > 0",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // (repo_root, commit_sha, commit_time_ms, subject)
    type SessionCommit = (String, String, i64, String);
    let mut by_session: HashMap<(String, String), Vec<SessionCommit>> = HashMap::new();
    for (provider, session_id, repo_root, sha, time, subject) in rows {
        let Some(time) = parse_ts(&time) else {
            continue;
        };
        by_session
            .entry((provider, session_id))
            .or_default()
            .push((repo_root, sha, time, subject));
    }

    let mut signals: HashMap<(String, String, i64), TaskCommitSignals> = HashMap::new();
    let mut per_task_shas: HashMap<(String, String, i64), Vec<(String, String)>> = HashMap::new();
    let mut any_shas = false;
    for (key, window) in &windows {
        let (provider, session_id, _task) = key;
        let mut subjects = Vec::new();
        let mut shas = Vec::new();
        if let Some(commits) = by_session.get(&(provider.clone(), session_id.clone())) {
            for (repo_root, sha, time, subject) in commits {
                let in_window = window.start.is_some_and(|start| *time >= start)
                    && window.end.is_none_or(|end| *time <= end);
                if in_window {
                    subjects.push(subject.clone());
                    shas.push((repo_root.clone(), sha.clone()));
                }
            }
        }
        any_shas = any_shas || !shas.is_empty();
        per_task_shas.insert(key.clone(), shas);
        signals.insert(
            key.clone(),
            TaskCommitSignals {
                branch: window.branch.clone(),
                commit_subjects: subjects,
                issue_bug_label: false,
            },
        );
    }

    if any_shas {
        let bug_shas = bug_labeled_commit_shas(conn)?;
        if !bug_shas.is_empty() {
            for (key, shas) in &per_task_shas {
                let flagged = shas.iter().any(|(repo_root, sha)| {
                    crate::event_identity::repo_key_for_repo_root(Some(repo_root))
                        .is_some_and(|repo_key| bug_shas.contains(&(repo_key, sha.clone())))
                });
                if flagged && let Some(entry) = signals.get_mut(key) {
                    entry.issue_bug_label = true;
                }
            }
        }
    }

    Ok(signals)
}

/// Outcome from deterministic completion evidence and the attempt sequence.
pub fn task_outcome(
    completion_source: &str,
    edit_calls: i64,
    validations: i64,
    loop_attempts: i64,
    last_attempt_result: Option<&str>,
    assistant_chars: i64,
) -> &'static str {
    match completion_source {
        "commit" | "validation_pass" => return "completed_verified",
        _ => {}
    }
    if loop_attempts > 0 && last_attempt_result == Some("fail") {
        return "stalled";
    }
    if edit_calls == 0 {
        return if assistant_chars > 0 {
            "answered"
        } else {
            "unclear"
        };
    }
    if last_attempt_result == Some("fail") {
        return "partial";
    }
    if validations == 0 {
        return "completed_unverified";
    }
    "unclear"
}

/// How a user message reacts to the previous assistant output.
pub fn exchange_feedback(user_text: &str) -> &'static str {
    let text = super::request::normalize(user_text)
        .text
        .trim()
        .to_lowercase();
    if text.is_empty() {
        return "other";
    }
    if contains_any(
        &text,
        &[
            "still failing",
            "still fails",
            "same error",
            "that broke",
            "doesn't work",
            "does not work",
            "didn't work",
            "not working",
            "error:",
            "error[",
            "panic",
            "traceback",
            "broken",
        ],
    ) {
        return "correct_defect";
    }
    if contains_any(
        &text,
        &[
            "no, i meant",
            "not what i",
            "i meant",
            "that's not what",
            "misunderstood",
            "wrong file",
            "you misread",
        ],
    ) {
        return "correct_misunderstanding";
    }
    if contains_any(
        &text,
        &[
            "actually",
            "instead",
            "change it to",
            "also make",
            "let's make it",
            "rather than",
        ],
    ) {
        return "change_requirement";
    }
    if contains_any(
        &text,
        &[
            "separate thing",
            "unrelated",
            "new task",
            "different topic",
            "switching to",
            "next task",
        ],
    ) {
        return "redirect_new_goal";
    }
    if text.ends_with('?')
        || text.starts_with("why ")
        || text.starts_with("what ")
        || text.starts_with("how ")
    {
        return "question";
    }
    if contains_any(
        &text,
        &[
            "thanks",
            "great",
            "looks good",
            "lgtm",
            "perfect",
            "ok ",
            "okay",
            "go ahead",
            "yes",
            "continue",
            "proceed",
            "now ",
        ],
    ) {
        return "accept_continue";
    }
    "other"
}

/// Store one heuristic label (used by other insight modules too).
pub(crate) fn insert_heuristic(
    conn: &Connection,
    unit_kind: &str,
    unit_key: &str,
    question: &str,
    label: &str,
) -> Result<()> {
    insert(conn, unit_kind, unit_key, question, label)
}

fn insert(
    conn: &Connection,
    unit_kind: &str,
    unit_key: &str,
    question: &str,
    label: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO classification_result (
            unit_kind, unit_key, question_id, question_version, source, label, band, cache_key
         ) VALUES (?1, ?2, ?3, ?4, 'heuristic', ?5, 'heuristic', 'heuristic')",
        params![unit_kind, unit_key, question, QUESTION_VERSION, label],
    )?;
    Ok(())
}

pub fn task_unit_key(provider: &str, session_id: &str, task_index: i64) -> String {
    format!("{provider}|{session_id}|{task_index}")
}

pub fn turn_unit_key(provider: &str, session_id: &str, turn_index: i64) -> String {
    format!("{provider}|{session_id}|{turn_index}")
}

/// Rebuild heuristic labels for all tasks and exchanges.
pub fn refresh_heuristic_labels(conn: &Connection) -> Result<()> {
    conn.execute(
        "DELETE FROM classification_result WHERE source = 'heuristic'",
        [],
    )?;

    let mut stmt = conn.prepare(
        "SELECT t.provider, t.session_id, t.task_index, COALESCE(t.title, ''), t.edit_calls,
                t.validations, t.loop_attempts, t.completion_source,
                (SELECT a.validation_result FROM derived_attempt a
                  WHERE a.provider = t.provider AND a.session_id = t.session_id
                    AND a.task_index = t.task_index
                  ORDER BY a.attempt_index DESC LIMIT 1),
                (SELECT COALESCE(SUM(dt.assistant_chars), 0) FROM derived_turn dt
                  WHERE dt.provider = t.provider AND dt.session_id = t.session_id
                    AND (',' || t.turn_list || ',') LIKE ('%,' || dt.turn_index || ',%')),
                (SELECT COUNT(*) FROM fact_session_tool_call c
                  WHERE c.provider = t.provider AND c.session_id = t.session_id
                    AND c.tool_category IN ('read', 'search'))
         FROM derived_task t",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, i64>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, Option<String>>(8)?,
                row.get::<_, i64>(9)?,
                row.get::<_, i64>(10)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mixes = task_edit_mixes(conn)?;
    let commit_signals = load_commit_signals(conn)?;
    for (
        provider,
        session_id,
        task,
        title,
        edits,
        validations,
        loops,
        completion,
        last,
        assistant,
        reads,
    ) in rows
    {
        let mix = EditMix {
            edits,
            ..mixes
                .get(&(provider.clone(), session_id.clone(), task))
                .copied()
                .unwrap_or_default()
        };
        let key = task_unit_key(&provider, &session_id, task);
        let (purpose, subtype) = corrective_purpose(&title);
        insert(conn, "task", &key, "purpose", purpose)?;
        insert(conn, "task", &key, "corrective_subtype", subtype)?;
        let intent = task_intent(&title, mix, reads);
        insert(conn, "task", &key, "intent", intent)?;
        let signals = commit_signals
            .get(&(provider.clone(), session_id.clone(), task))
            .cloned()
            .unwrap_or_default();
        insert(
            conn,
            "task",
            &key,
            "work_kind",
            task_work_kind(&title, intent, purpose, subtype, &signals),
        )?;
        insert(
            conn,
            "task",
            &key,
            "outcome",
            task_outcome(
                &completion,
                edits,
                validations,
                loops,
                last.as_deref(),
                assistant,
            ),
        )?;
        if loops > 0 {
            insert(conn, "task", &key, "p_repeated_failure", "true")?;
        }
    }

    let mut stmt = conn.prepare(
        "SELECT provider, session_id, turn_index, COALESCE(user_text_head, '')
         FROM derived_turn
         WHERE turn_index > 0 AND root_session_id = session_id",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (provider, session_id, turn, text) in rows {
        insert(
            conn,
            "exchange",
            &turn_unit_key(&provider, &session_id, turn),
            "feedback",
            exchange_feedback(&text),
        )?;
    }

    // Why later work changed earlier AI lines: only a fix-like ask is evidence.
    let mut stmt = conn.prepare(
        "SELECT r.from_provider, r.from_session, r.from_task, r.to_provider, r.to_session, r.to_task,
                COALESCE(t.title, '')
         FROM derived_task_relation r
         LEFT JOIN derived_task t
           ON t.provider = r.to_provider AND t.session_id = r.to_session AND t.task_index = r.to_task
         WHERE r.relation_kind = 'touches_earlier_ai_lines'",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                (
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ),
                (
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)?,
                ),
                row.get::<_, String>(6)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (from, to, later_ask) in rows {
        insert(
            conn,
            "relation",
            &crate::insights::relations::relation_unit_key(&from, &to),
            "rework_kind",
            rework_kind(&later_ask),
        )?;
    }
    Ok(())
}

/// Doc, code and scratch edits per task, from each edit's target file.
fn task_edit_mixes(conn: &Connection) -> Result<HashMap<(String, String, i64), EditMix>> {
    use crate::insights::stages::{EditKind, edit_kind};
    let mut task_of_turn = HashMap::new();
    let mut stmt = conn.prepare(
        "SELECT t.provider, t.session_id, t.task_index, COALESCE(t.turn_list, '') FROM derived_task t
         WHERE EXISTS(SELECT 1 FROM fact_session_tool_call c
                      WHERE c.provider = t.provider AND c.session_id = t.session_id
                        AND c.tool_category = 'edit')",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (provider, session, task, list) in rows {
        for turn in list.split(',').filter_map(|v| v.trim().parse::<i64>().ok()) {
            task_of_turn.insert((provider.clone(), session.clone(), turn), task);
        }
    }
    let sessions: BTreeSet<(String, String)> = task_of_turn
        .keys()
        .map(|(provider, session, _)| (provider.clone(), session.clone()))
        .collect();
    let mut mixes: HashMap<(String, String, i64), EditMix> = HashMap::new();
    for (provider, session) in sessions {
        for turn in crate::classify::state::load_turns(conn, &provider, &session)? {
            let key = (provider.clone(), session.clone(), turn.index);
            let Some(&task) = task_of_turn.get(&key) else {
                continue;
            };
            let mix = mixes
                .entry((provider.clone(), session.clone(), task))
                .or_default();
            for tool in turn.tools.iter().filter(|tool| tool.category == "edit") {
                match edit_kind(tool.target.as_deref().unwrap_or("")) {
                    EditKind::Doc | EditKind::PlanDoc => mix.docs += 1,
                    EditKind::Scratch => mix.scratch += 1,
                    EditKind::Source | EditKind::Test => mix.code += 1,
                }
            }
        }
    }
    Ok(mixes)
}

/// Heuristic rework kind from the later task's first request.
pub fn rework_kind(later_ask: &str) -> &'static str {
    if crate::analytics::is_fix_like_commit_message(later_ask)
        || contains_any(
            &later_ask.to_lowercase(),
            &["error", "failing", "crash", "wrong", "doesn't work"],
        )
    {
        "defect_correction"
    } else {
        "unclear"
    }
}

pub fn corrective_purpose(text: &str) -> (&'static str, &'static str) {
    let request = super::request::normalize(text);
    let text = request.text.to_lowercase();
    if request.goal_unavailable() {
        return ("unknown", "not_applicable");
    }
    if contains_any(
        &text,
        &["fix", "broken", "crash", "bug", "regression", "repair"],
    ) {
        return ("corrective", "defect_repair");
    }
    if contains_any(
        &text,
        &[
            "cache",
            "retention",
            "performance",
            "memory",
            "latency",
            "optimize",
            "tune",
        ],
    ) {
        return ("corrective", "performance_resource");
    }
    if contains_any(
        &text,
        &[
            "reliability",
            "deployment failure",
            "configure",
            "maintenance",
            "pin ",
        ],
    ) {
        return ("corrective", "configuration_reliability");
    }
    if contains_any(&text, &["usability", "polish", "simplify", "refine"]) {
        return ("corrective", "usability");
    }
    if contains_any(&text, &["improve", "adjust"]) {
        return ("corrective", "unspecified");
    }
    if contains_any(&text, &["add ", "implement ", "create ", "build "]) {
        return ("new_capability", "not_applicable");
    }
    ("other", "not_applicable")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heuristic_intent_examples() {
        assert_eq!(
            task_intent(
                "Ingest crashes on empty Cursor DB, fix it",
                EditMix::only(3),
                2
            ),
            "bug_fix"
        );
        assert_eq!(
            task_intent("How does the matcher handle renames?", EditMix::only(0), 5),
            "research_explain"
        );
        assert_eq!(
            task_intent("Plan the schema v2 migration", EditMix::only(0), 3),
            "planning_design"
        );
        assert_eq!(
            task_intent("Split analytics.rs into modules", EditMix::only(8), 2),
            "feature"
        );
        assert_eq!(
            task_intent("Refactor analytics.rs into modules", EditMix::only(8), 2),
            "refactor"
        );
        assert_eq!(
            task_intent("Review this PR for correctness", EditMix::only(0), 4),
            "review"
        );
    }

    #[test]
    fn reply_as_comment_ops_repair_is_not_docs() {
        let reply_draft = EditMix {
            edits: 1,
            scratch: 1,
            ..EditMix::default()
        };
        for ask in [
            "The nightly sync job stopped; restart it and confirm it runs. Reply as a comment.",
            "You are running as a local coding agent for a Multica workspace.
[NEW COMMENT] Another agent (Ops) just left a new comment.
> The sync worker stopped overnight, restart it.

Reply as a comment.",
        ] {
            assert_eq!(task_intent(ask, reply_draft, 3), "ops_config", "{ask}");
            assert_eq!(task_intent(ask, EditMix::only(0), 3), "ops_config");
        }
        // Commenting on an issue is delivery even when the job needs a code edit.
        let code = EditMix {
            edits: 2,
            code: 1,
            scratch: 1,
            ..EditMix::default()
        };
        assert_eq!(
            task_intent("Add CSV export. Post the summary as a comment.", code, 1),
            "feature"
        );
        // A docs path in the request is context, not a docs goal.
        assert_eq!(
            task_intent(
                "@docs/postmortems/POSTMORTEM_DB.md:104-108 implement these suggestions",
                EditMix {
                    edits: 4,
                    code: 4,
                    ..EditMix::default()
                },
                2
            ),
            "feature"
        );
    }

    #[test]
    fn real_docs_edits_are_still_docs() {
        let docs = EditMix {
            edits: 2,
            docs: 2,
            ..EditMix::default()
        };
        assert_eq!(
            task_intent("Add a VPN client section to README_VPN.md", docs, 1),
            "docs"
        );
        assert_eq!(
            task_intent("Explain the onboarding flow for new hires", docs, 1),
            "docs"
        );
        // An explicit docs ask with a small code touch stays docs.
        let mostly_docs = EditMix {
            edits: 3,
            docs: 2,
            code: 1,
            ..EditMix::default()
        };
        assert_eq!(
            task_intent("Update the docs for the sync command", mostly_docs, 1),
            "docs"
        );
        // Without doc edits, mentioning a readme is not enough.
        assert_eq!(
            task_intent(
                "Read README first, then add the export button",
                EditMix {
                    edits: 3,
                    code: 3,
                    ..EditMix::default()
                },
                1
            ),
            "feature"
        );
    }

    #[test]
    fn heuristic_outcome_examples() {
        assert_eq!(
            task_outcome("commit", 4, 2, 0, Some("pass"), 10),
            "completed_verified"
        );
        assert_eq!(task_outcome("none", 6, 5, 3, Some("fail"), 10), "stalled");
        assert_eq!(task_outcome("none", 0, 0, 0, None, 400), "answered");
        assert_eq!(
            task_outcome("none", 3, 0, 0, None, 400),
            "completed_unverified"
        );
    }

    #[test]
    fn conventional_commit_kind_examples() {
        assert_eq!(
            conventional_commit_kind("feat(cost): add token budget"),
            Some("feature")
        );
        assert_eq!(
            conventional_commit_kind("fix(delivery): handle empty queue"),
            Some("defect")
        );
        assert_eq!(
            conventional_commit_kind("chore(release): bump version"),
            Some("chore")
        );
        assert_eq!(
            conventional_commit_kind("ci: enforce rustfmt"),
            Some("chore")
        );
        assert_eq!(
            conventional_commit_kind("refactor: split analytics.rs into modules"),
            Some("chore")
        );
        assert_eq!(
            conventional_commit_kind("Revert \"add token budget\""),
            Some("defect")
        );
        // No recognized conventional type: not a false match on a stray colon.
        assert_eq!(
            conventional_commit_kind("Note: this also fixes the sync job"),
            None
        );
        assert_eq!(
            conventional_commit_kind("refresh stale habits snapshot"),
            None
        );
    }

    #[test]
    fn branch_prefix_kind_examples() {
        assert_eq!(
            branch_prefix_kind("feat/cross-device-multi-user-sync"),
            Some("feature")
        );
        assert_eq!(
            branch_prefix_kind("fix/windows-cursor-path-normalization"),
            Some("defect")
        );
        assert_eq!(branch_prefix_kind("chore/clippy-fmt-sweep"), Some("chore"));
        assert_eq!(
            branch_prefix_kind("refactor/simplify-ingest-progress"),
            Some("chore")
        );
        // Ticket-style branches have no recognized prefix.
        assert_eq!(
            branch_prefix_kind("PAC-1090-fix-multica-session-fragmentation"),
            None
        );
    }

    #[test]
    fn work_kind_prefers_conventional_commit_over_everything_else() {
        let signals = TaskCommitSignals {
            branch: Some("feat/add-export".into()),
            commit_subjects: vec!["fix(export): correct csv header order".into()],
            issue_bug_label: false,
        };
        // The commit says fix (defect); the branch says feat (feature). Tier
        // 1 (commit type) outranks tier 3 (branch prefix).
        assert_eq!(
            task_work_kind(
                "Add CSV export",
                "feature",
                "new_capability",
                "not_applicable",
                &signals
            ),
            "defect"
        );
    }

    #[test]
    fn work_kind_falls_through_to_branch_then_fix_regex_then_labels() {
        let no_commits = TaskCommitSignals::default();
        // No commits, no branch match: falls through to the existing
        // fix-like regex over the first request.
        assert_eq!(
            task_work_kind(
                "Fix the crash on empty Cursor DB",
                "bug_fix",
                "corrective",
                "defect_repair",
                &no_commits
            ),
            "defect"
        );
        // Ticket-slug branch with a "fix" substring: no recognized prefix,
        // but the fix-like regex still matches the branch text.
        let ticket_branch = TaskCommitSignals {
            branch: Some("PAC-1090-fix-multica-session-fragmentation".into()),
            commit_subjects: vec![],
            issue_bug_label: false,
        };
        assert_eq!(
            task_work_kind(
                "Join Multica runs by assigned issue",
                "feature",
                "new_capability",
                "not_applicable",
                &ticket_branch
            ),
            "defect"
        );
        // No signal at all: falls back to the already-computed intent/purpose.
        assert_eq!(
            task_work_kind(
                "Split VCA and Paceflow into separately published crates",
                "feature",
                "new_capability",
                "not_applicable",
                &no_commits
            ),
            "feature"
        );
        assert_eq!(
            task_work_kind(
                "Review this PR for correctness",
                "review",
                "other",
                "not_applicable",
                &no_commits
            ),
            "chore"
        );
    }

    #[test]
    fn work_kind_bug_issue_label_outranks_branch_prefix() {
        let signals = TaskCommitSignals {
            branch: Some("feat/add-export".into()),
            commit_subjects: vec!["add csv export button".into()],
            issue_bug_label: true,
        };
        assert_eq!(
            task_work_kind(
                "Add CSV export",
                "feature",
                "new_capability",
                "not_applicable",
                &signals
            ),
            "defect"
        );
    }

    #[test]
    fn heuristic_feedback_examples() {
        assert_eq!(
            exchange_feedback("still failing: E0308 in sync.rs"),
            "correct_defect"
        );
        assert_eq!(
            exchange_feedback("No, I meant per-session, not per-model"),
            "correct_misunderstanding"
        );
        assert_eq!(
            exchange_feedback("Actually make it weekly instead"),
            "change_requirement"
        );
        assert_eq!(exchange_feedback("Great, now add tests"), "accept_continue");
        assert_eq!(
            exchange_feedback("Why did you use a HashMap here?"),
            "question"
        );
    }
}
