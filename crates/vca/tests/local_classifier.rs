//! `vca classify` with a local agent, end to end through the CLI. The agent is
//! a fake script and every run uses a temporary home, so nothing is sent.
#![cfg(unix)]

use anyhow::Result;
use assert_cmd::cargo::CommandCargoExt;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use tempfile::TempDir;
use vca::db::session_store::{MessageRecord, SessionRecord};

fn vca(home: &TempDir, args: &[&str]) -> Result<(bool, String)> {
    let output = Command::cargo_bin("vca")?
        .args(args)
        .current_dir(home.path())
        .env("VCA_HOME", home.path())
        .env("HOME", home.path())
        .env("CODEX_HOME", home.path().join(".codex"))
        .env("VCA_PRICING_OFFLINE", "1")
        .env_remove("OPENROUTER_API_KEY")
        .output()?;
    let text = [output.stdout, output.stderr].map(|b| String::from_utf8_lossy(&b).into_owned());
    Ok((output.status.success(), text.concat()))
}

fn db(home: &TempDir) -> Result<Connection> {
    Ok(Connection::open(home.path().join(".vca/vca.db"))?)
}

/// A home with one finished conversation and a fake `claude` that answers the
/// task label questions and counts its calls.
fn home() -> Result<TempDir> {
    let home = TempDir::new()?;
    std::fs::create_dir_all(home.path().join(".vca"))?;
    let conn = db(&home)?;
    vca::db::init_app_schema(&conn)?;
    let mut session = SessionRecord::new("codex", "local-one");
    let at = |hours| (chrono::Utc::now() - chrono::Duration::hours(hours)).to_rfc3339();
    session.started_at = Some(at(3));
    session.ended_at = Some(at(2));
    for (key, role, text, hours) in [
        ("q", "user", "Fix the crash in the parser", 3),
        ("a", "assistant", "Fixed it", 2),
    ] {
        session.messages.push(MessageRecord {
            key: key.into(),
            ts: Some(at(hours)),
            role: role.into(),
            text: text.into(),
            is_compaction_summary: false,
        });
    }
    vca::db::session_store::store_session_record(&conn, &session)?;
    vca::db::session_store::refresh_session_roots(&conn)?;
    vca::insights::refresh(&conn)?;

    let questions =
        vca::classify::questions::task_label_questions(vca::classify::state::Level::Conversation);
    let answers: serde_json::Map<String, Value> = questions
        .iter()
        .map(|(name, question)| {
            let answer = match question["type"].as_str() {
                Some("noul") => json!({"probability": 0.1}),
                Some("score") => json!({"score": 1, "confidence": 0.7}),
                _ => {
                    let label = question["criteria"].as_object().unwrap().keys().next();
                    json!({"choice": label, "confidence": 0.8})
                }
            };
            (name.clone(), answer)
        })
        .collect();
    let reply = json!({"type": "result", "is_error": false, "usage": {"input_tokens": 100},
        "result": json!({"answers": answers}).to_string()});
    let agent = home.path().join("fake-claude");
    std::fs::write(
        &agent,
        format!(
            "#!/bin/sh\ncat > /dev/null\necho x >> \"$(dirname \"$0\")/calls\"\ncat <<'EOF'\n{reply}\nEOF\n"
        ),
    )?;
    std::fs::set_permissions(&agent, std::fs::Permissions::from_mode(0o755))?;
    Ok(home)
}

fn calls(home: &TempDir) -> usize {
    std::fs::read_to_string(home.path().join("calls")).map_or(0, |text| text.lines().count())
}

fn use_claude(home: &TempDir) -> Result<()> {
    let agent = home.path().join("fake-claude");
    let agent = agent.to_string_lossy();
    let (ok, text) = vca(
        home,
        &[
            "classify",
            "config",
            "--backend",
            "claude",
            "--agent-path",
            &agent,
        ],
    )?;
    assert!(ok, "{text}");
    assert!(
        text.contains("to Anthropic through the Claude Code"),
        "{text}"
    );
    Ok(())
}

#[test]
fn local_backend_plans_runs_and_reports_without_an_openrouter_key() -> Result<()> {
    let home = home()?;
    let (ok, text) = vca(&home, &["classify", "run", "--yes"])?;
    assert!(!ok && text.contains("No OpenRouter key"), "{text}");
    use_claude(&home)?;

    let (ok, plan) = vca(&home, &["classify", "plan"])?;
    assert!(ok, "{plan}");
    assert!(
        plan.contains("Claude Code (claude-haiku-5-5, outcome claude-sonnet-5-5, local login)"),
        "{plan}"
    );
    assert!(
        plan.contains(" requests, ~") && plan.contains("Goes to: Anthropic"),
        "{plan}"
    );
    assert_eq!(calls(&home), 0, "a plan sends nothing");

    let labels = ["classify", "run", "--passes", "labels"];
    let (ok, text) = vca(&home, &labels)?;
    assert!(!ok && text.contains("Re-run with --yes"), "{text}");
    assert!(
        text.contains("Run cap: 50 requests") && text.contains("to Anthropic"),
        "{text}"
    );
    assert_eq!(calls(&home), 0, "nothing is sent before consent");

    let (ok, text) = vca(&home, &[&labels[..], &["--yes"]].concat())?;
    assert!(ok, "{text}");
    assert!(
        text.contains("Sent 2 requests (0 cached, 0 failed, 0 invalid"),
        "labels and the outcome on its own model: {text}"
    );
    assert_eq!(calls(&home), 2);
    let (cost, model): (f64, String) =
        db(&home)?.query_row("SELECT cost_usd, model FROM classifier_run", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    assert_eq!(
        (cost, model.as_str()),
        (0.0, "claude-code/claude-haiku-5-5")
    );

    let (ok, status) = vca(&home, &["classify", "status"])?;
    assert!(ok, "{status}");
    assert!(
        status.contains("Backend claude · at most 50 requests"),
        "{status}"
    );
    assert!(status.contains("over 0 runs"), "{status}");
    assert!(!status.contains("zdr"), "{status}");
    assert!(
        status.contains("Answered locally this month: claude-code/claude-haiku-5-5 1 · claude-code/claude-sonnet-5-5 1"),
        "{status}"
    );
    Ok(())
}

#[test]
fn ingest_and_resume_use_the_local_backend_within_the_request_limit() -> Result<()> {
    let home = home()?;
    use_claude(&home)?;
    let (ok, text) = vca(&home, &["classify", "config", "--max-requests", "2"])?;
    assert!(ok, "{text}");
    let (ok, text) = vca(&home, &["classify", "auto", "enable"])?;
    assert!(
        ok && text.contains("At most 2 requests per ingest"),
        "{text}"
    );
    assert!(!text.contains("API key before ingestion"), "{text}");
    assert_eq!(calls(&home), 0);

    let (ok, text) = vca(&home, &["ingest"])?;
    assert!(ok, "{text}");
    assert!(text.contains("answered by Claude Code"), "{text}");
    assert!(text.contains("request limit reached (2)"), "{text}");
    assert_eq!(calls(&home), 2);
    let sessions: i64 =
        db(&home)?.query_row("SELECT COUNT(*) FROM metadata_sessions", [], |r| r.get(0))?;
    assert_eq!(sessions, 1);

    let job: i64 =
        db(&home)?.query_row("SELECT MAX(id) FROM classification_job", [], |r| r.get(0))?;
    let job = job.to_string();
    let resume = [
        "classify",
        "run",
        "--resume",
        &job,
        "--max-requests",
        "1",
        "--yes",
    ];
    let (ok, text) = vca(&home, &resume)?;
    assert!(ok && text.contains("Run cap: 1 requests"), "{text}");
    assert_eq!(calls(&home), 3);
    Ok(())
}
