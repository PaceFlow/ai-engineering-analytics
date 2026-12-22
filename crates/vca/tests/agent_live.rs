//! Live tests of the local classifier backends. Opt-in: they are `#[ignore]`d,
//! need the CLI installed and logged in, and use one small request each of its
//! plan. The conversation is made up.
//!
//! ```bash
//! cargo test -p vibe-coding-analytics --test agent_live -- --ignored --nocapture claude
//! ```

use anyhow::Result;
use serde_json::json;
use std::path::Path;
use vca::classify::backend;
use vca::classify::client::{DecisionRequest, answer_valid};
use vca::classify::config::{Backend, ClassifierConfig};

/// Transcripts under `root` of sessions that ran in the classifier's working
/// directory. Other sessions may well mention its name.
fn traces(root: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(root) else {
        return 0;
    };
    entries
        .flatten()
        .map(|entry| {
            let path = entry.path();
            let named = path.to_string_lossy().contains("vca-classifier-");
            let recent = entry
                .metadata()
                .and_then(|m| m.modified())
                .is_ok_and(|at| at.elapsed().is_ok_and(|age| age.as_secs() < 300));
            if path.is_dir() {
                usize::from(named) + traces(&path)
            } else {
                usize::from(
                    recent
                        && std::fs::read(&path).is_ok_and(|bytes| {
                            String::from_utf8_lossy(&bytes)
                                .split("\"cwd\":\"")
                                .skip(1)
                                .any(|rest| {
                                    rest.split('"')
                                        .next()
                                        .is_some_and(|cwd| cwd.contains("vca-classifier-"))
                                })
                        }),
                )
            }
        })
        .sum()
}

fn one_request(selected: Backend) -> Result<()> {
    let config = ClassifierConfig {
        backend: selected,
        ..Default::default()
    };
    let questions = json!({
        "intent": {"type": "choice", "instructions": "What did the user ask for?",
            "criteria": {"feature": "New behaviour", "bug_fix": "Something broken made to work"}},
        "done": {"type": "noul", "instructions": "Does the evidence show the work was finished?"},
        "size": {"type": "score", "instructions": "How large was the change?",
            "criteria": ["a few lines", "one file", "many files"]},
    });
    let request = DecisionRequest {
        model: config.model_name(),
        state: json!({"request": "The date parser crashes on 29 February, please fix it",
            "reply": "Fixed the leap year check in one line; all tests pass."}),
        questions: questions.as_object().unwrap().clone(),
        provider: config.provider.clone(),
    };
    let response = backend::client(&config)?
        .decide(&request)
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    println!("{}: {response:#?}", config.model_name());
    for (name, question) in &request.questions {
        assert!(answer_valid(question, &response.answers[name]), "{name}");
    }
    assert_eq!(response.answers["intent"].label.as_deref(), Some("bug_fix"));
    assert_eq!(response.cost_usd, Some(0.0));
    let home = vca::path_utils::require_agent_home()?;
    assert_eq!(traces(&home.join(".claude/projects")), 0);
    assert_eq!(traces(&vca::path_utils::codex_home()?.join("sessions")), 0);
    Ok(())
}

#[test]
#[ignore = "sends one request through the local Claude Code login"]
fn claude_answers_one_made_up_request() -> Result<()> {
    one_request(Backend::Claude)
}

#[test]
#[ignore = "sends one request through the local Codex login"]
fn codex_answers_one_made_up_request() -> Result<()> {
    one_request(Backend::Codex)
}
