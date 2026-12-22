//! `paceflow sync schedule run` with the goal classifier, end to end. The agent
//! is a fake script and every run uses a temporary home, so nothing is sent.
#![cfg(unix)]

use anyhow::Result;
use assert_cmd::cargo::CommandCargoExt;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use tempfile::TempDir;
use vca::db::session_store::{MessageRecord, SessionRecord};

fn paceflow(home: &TempDir, args: &[&str]) -> Result<(bool, String)> {
    let output = Command::cargo_bin("paceflow")?
        .args(args)
        .current_dir(home.path())
        .env("VCA_HOME", home.path())
        .env("PACEFLOW_HOME", home.path())
        .env("HOME", home.path())
        .env("USERPROFILE", home.path())
        .env("XDG_CONFIG_HOME", home.path().join(".config"))
        .env("CODEX_HOME", home.path().join(".codex"))
        .env("VCA_PRICING_OFFLINE", "1")
        .env(
            "VCA_OPENCODE_DB_PATH",
            home.path().join("missing-opencode.db"),
        )
        .env(
            "PACEFLOW_OPENCODE_DB_PATH",
            home.path().join("missing-opencode.db"),
        )
        .env_remove("OPENROUTER_API_KEY")
        .env_remove("GITHUB_TOKEN")
        .env_remove("VCA_GITHUB_TOKEN")
        .env_remove("PACEFLOW_GITHUB_TOKEN")
        .env_remove("PACEFLOW_SYNC_BASE_URL")
        .env_remove("PACEFLOW_SYNC_ORGANIZATION_ID")
        .env_remove("PACEFLOW_SYNC_TOKEN")
        .output()?;
    let text = [output.stdout, output.stderr].map(|b| String::from_utf8_lossy(&b).into_owned());
    Ok((output.status.success(), text.concat()))
}

/// A home with two finished conversations and a fake `claude` that answers
/// the task label questions and counts its calls.
fn home() -> Result<TempDir> {
    let home = TempDir::new()?;
    std::fs::create_dir_all(home.path().join(".vca"))?;
    let conn = Connection::open(home.path().join(".vca/vca.db"))?;
    vca::db::init_app_schema(&conn)?;
    let at = |hours| (chrono::Utc::now() - chrono::Duration::hours(hours)).to_rfc3339();
    for id in ["goal-one", "goal-two"] {
        let mut session = SessionRecord::new("codex", id);
        session.started_at = Some(at(3));
        session.ended_at = Some(at(2));
        for (key, role, text, hours) in [
            ("q", "user", "Fix the crash in the parser", 3),
            ("a", "assistant", "Fixed it", 2),
        ] {
            session.messages.push(MessageRecord {
                key: format!("{id}-{key}"),
                ts: Some(at(hours)),
                role: role.into(),
                text: text.into(),
                is_compaction_summary: false,
            });
        }
        vca::db::session_store::store_session_record(&conn, &session)?;
    }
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

fn log(home: &TempDir) -> String {
    std::fs::read_to_string(home.path().join(".paceflow/logs/sync-schedule.log"))
        .unwrap_or_default()
}

fn classify_record(home: &TempDir) -> Option<Value> {
    let path = home
        .path()
        .join(".paceflow/sync_schedule_last_classify.json");
    let text = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

#[test]
fn schedule_with_the_classifier_off_sends_nothing_and_records_no_classify_step() -> Result<()> {
    let home = home()?;
    let agent = home.path().join("fake-claude");
    let agent = agent.to_string_lossy();
    // A chosen backend alone does not turn the classifier on.
    let (ok, text) = paceflow(
        &home,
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

    let (_, text) = paceflow(&home, &["sync", "schedule", "run"])?;
    assert_eq!(calls(&home), 0, "{text}");
    let log = log(&home);
    assert!(log.contains("Started scheduled sync"), "{log}");
    assert!(!log.contains("Goal classifier"), "{log}");
    assert!(classify_record(&home).is_none());

    let (ok, text) = paceflow(&home, &["sync", "schedule", "status"])?;
    assert!(ok, "{text}");
    assert!(text.contains("Goal Checker\nSetting: off"), "{text}");
    assert!(text.contains("Last scheduled classify: never"), "{text}");
    Ok(())
}

#[test]
fn schedule_with_the_classifier_on_classifies_at_most_the_cap_then_pushes() -> Result<()> {
    let home = home()?;
    let agent = home.path().join("fake-claude");
    let agent = agent.to_string_lossy();
    let (ok, text) = paceflow(
        &home,
        &[
            "classify",
            "config",
            "--backend",
            "claude",
            "--agent-path",
            &agent,
            "--scheduled-max-requests",
            "2",
        ],
    )?;
    assert!(ok, "{text}");
    let (ok, text) = paceflow(&home, &["classify", "auto", "enable"])?;
    assert!(ok, "{text}");
    assert_eq!(calls(&home), 0);

    // Sync is not configured here, so the push step fails after classify ran.
    let (ok, text) = paceflow(&home, &["sync", "schedule", "run"])?;
    assert!(!ok, "{text}");
    assert!(text.contains("Sync is not configured"), "{text}");
    // Ingest left classification to the capped step: two requests in total.
    assert_eq!(calls(&home), 2, "{text}");

    let log = log(&home);
    let classify = log.find("Goal classifier classified").expect(&log);
    let failed = log.find("Scheduled sync failed").expect(&log);
    assert!(classify < failed, "classify runs before push:\n{log}");

    let record = classify_record(&home).expect("classify record");
    assert_eq!(record["result"], "classified", "{record}");
    assert_eq!(record["max_requests"], 2, "{record}");
    assert_eq!(record["requests"], 2, "{record}");
    assert_eq!(record["backend"], "Claude Code", "{record}");
    assert!(
        record["reason"]
            .as_str()
            .is_some_and(|r| r.contains("request limit reached (2)")),
        "{record}"
    );

    let (ok, text) = paceflow(&home, &["sync", "schedule", "status"])?;
    assert!(ok, "{text}");
    assert!(
        text.contains("Setting: on (Claude Code, at most 2 requests per scheduled sync)"),
        "{text}"
    );
    assert!(text.contains("2/2 requests via Claude Code"), "{text}");
    Ok(())
}

#[test]
fn schedule_classify_step_ends_quietly_when_the_agent_is_missing() -> Result<()> {
    let home = home()?;
    let agent = home.path().join("fake-claude");
    let agent_path = agent.to_string_lossy().into_owned();
    let (ok, text) = paceflow(
        &home,
        &[
            "classify",
            "config",
            "--backend",
            "claude",
            "--agent-path",
            &agent_path,
        ],
    )?;
    assert!(ok, "{text}");
    let (ok, text) = paceflow(&home, &["classify", "auto", "enable"])?;
    assert!(ok, "{text}");
    std::fs::remove_file(&agent)?;

    let (_, text) = paceflow(&home, &["sync", "schedule", "run"])?;
    let record = classify_record(&home).expect("classify record");
    assert_eq!(record["result"], "skipped", "{record}\n{text}");
    assert!(record["reason"].as_str().is_some(), "{record}");
    // The push step still ran.
    assert!(text.contains("Sync is not configured"), "{text}");
    Ok(())
}
