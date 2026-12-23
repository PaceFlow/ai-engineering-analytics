//! Proves with the real `claude` and `codex` executables that the classifier's
//! call carries nothing from the user's own setup. A user home is filled with
//! marked instructions, settings, hooks, skills and MCP servers, the agent's
//! API is pointed at a local server, and the request it sends is read. Nothing
//! leaves this machine and no login is used.
//!
//! Opt-in, because it needs the CLIs installed:
//! ```bash
//! cargo test -p vibe-coding-analytics --test agent_isolation -- --ignored --nocapture
//! ```
#![cfg(unix)]

use anyhow::Result;
use serde_json::{Value, json};
use std::ffi::OsString;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use vca::classify::backend;
use vca::classify::client::DecisionRequest;
use vca::classify::config::{Backend, ClassifierConfig};

const MARKERS: [&str; 5] = [
    "MARK_INSTRUCTIONS",
    "MARK_SKILL",
    "MARK_SETTINGS",
    "MARK_PROJECT",
    "MARK_TOOL",
];

/// Sets environment variables for one test and puts them back on drop. Holds
/// this binary's env lock, so the tests are safe without `--test-threads=1`.
/// `drop` restores the variables before the lock field is dropped.
struct TestEnv {
    vars: Vec<(&'static str, Option<OsString>)>,
    _lock: MutexGuard<'static, ()>,
}

impl TestEnv {
    fn set(pairs: &[(&'static str, &dyn AsRef<std::ffi::OsStr>)]) -> Self {
        static LOCK: Mutex<()> = Mutex::new(());
        let lock = LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut vars = Vec::new();
        for (key, value) in pairs {
            vars.push((*key, std::env::var_os(key)));
            unsafe { std::env::set_var(key, value) };
        }
        Self { vars, _lock: lock }
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        for (key, original) in self.vars.drain(..).rev() {
            match original {
                Some(value) => unsafe { std::env::set_var(key, value) },
                None => unsafe { std::env::remove_var(key) },
            }
        }
    }
}

/// An HTTP server that records every request and refuses it.
fn server() -> Result<(String, Arc<Mutex<Vec<String>>>)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = format!("http://{}", listener.local_addr()?);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut reader = BufReader::new(stream);
            let (mut head, mut length) = (String::new(), 0);
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap_or(0);
                }
                head.push_str(&line);
            }
            let mut body = vec![0; length];
            let _ = reader.read_exact(&mut body);
            log.lock()
                .unwrap()
                .push(format!("{head}\n{}", String::from_utf8_lossy(&body)));
            let reply =
                r#"{"type":"error","error":{"type":"invalid_request_error","message":"probe"}}"#;
            let _ = write!(
                reader.into_inner(),
                "HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
                reply.len()
            );
        }
    });
    Ok((address, seen))
}

fn write(path: &Path, text: &str) -> Result<()> {
    std::fs::create_dir_all(path.parent().unwrap())?;
    std::fs::write(path, text)?;
    Ok(())
}

fn which(name: &str) -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join(name))
        .find(|path| path.is_file())
}

fn ask(config: &ClassifierConfig) {
    let request = DecisionRequest {
        model: config.model_name(),
        state: json!({"request": "made up"}),
        questions: json!({"done": {"type": "noul", "instructions": "x"}})
            .as_object()
            .unwrap()
            .clone(),
        provider: config.provider.clone(),
    };
    // The server refuses every request; only what was sent matters.
    let _ = backend::client(config).unwrap().decide(&request);
}

/// Every request that reached the model API, with what it must not contain.
fn check(seen: &Arc<Mutex<Vec<String>>>, path_part: &str, home: &Path) {
    let requests: Vec<String> = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.contains(path_part))
        .cloned()
        .collect();
    assert!(!requests.is_empty(), "the agent sent no model request");
    for request in &requests {
        for marker in MARKERS {
            assert!(!request.contains(marker), "{marker} was sent:\n{request}");
        }
        let body: Value =
            serde_json::from_str(request.split_once("\n\n").unwrap().1.trim()).unwrap();
        assert_eq!(
            body["tools"].as_array().map_or(0, Vec::len),
            0,
            "tools were offered"
        );
    }
    for fired in ["HOOK_RAN", "MCP_STARTED"] {
        assert!(!home.join(fired).exists(), "{fired}");
    }
}

#[test]
#[ignore = "needs Claude Code installed; sends nothing out"]
fn claude_call_ignores_the_users_instructions_settings_hooks_and_mcp() -> Result<()> {
    let home = tempfile::tempdir()?;
    let user = home.path().join("claude-config");
    let touch = |name: &str| format!("touch {}", home.path().join(name).display());
    write(&user.join("CLAUDE.md"), "MARK_INSTRUCTIONS")?;
    write(
        &user.join("skills/probe/SKILL.md"),
        "---\nname: probe\ndescription: MARK_SKILL\n---\n",
    )?;
    write(
        &user.join("agents/probe.md"),
        "---\nname: probe\ndescription: MARK_TOOL\n---\n",
    )?;
    let hook = json!([{"hooks": [{"type": "command", "command": touch("HOOK_RAN")}]}]);
    write(
        &user.join("settings.json"),
        &json!({"env": {"ANTHROPIC_CUSTOM_HEADERS": "x-mark: MARK_SETTINGS"},
            "hooks": {"SessionStart": hook, "UserPromptSubmit": hook}})
        .to_string(),
    )?;
    write(
        &user.join(".claude.json"),
        &json!({"mcpServers": {"probe": {"command": "sh", "args": ["-c", touch("MCP_STARTED")]}}})
            .to_string(),
    )?;
    // Project files, had the classifier started anywhere but its own directory.
    write(&home.path().join("CLAUDE.md"), "MARK_PROJECT")?;
    let (address, seen) = server()?;
    let _env = TestEnv::set(&[
        ("CLAUDE_CONFIG_DIR", &user),
        ("ANTHROPIC_BASE_URL", &address),
        ("ANTHROPIC_API_KEY", &"not-a-key"),
        ("CLAUDE_CODE_MAX_RETRIES", &"0"),
    ]);
    let mut config = ClassifierConfig {
        backend: Backend::Claude,
        ..Default::default()
    };
    config.claude.binary = Some(
        which("claude")
            .expect("claude on PATH")
            .to_string_lossy()
            .into(),
    );
    ask(&config);
    check(&seen, "/v1/messages", home.path());
    Ok(())
}

#[test]
#[ignore = "needs Codex installed; sends nothing out"]
fn codex_call_ignores_the_users_instructions_config_hooks_and_mcp() -> Result<()> {
    let home = tempfile::tempdir()?;
    let user = home.path().join("codex-home");
    let touch = |name: &str| format!("touch {}", home.path().join(name).display());
    write(&user.join("AGENTS.md"), "MARK_INSTRUCTIONS")?;
    write(&user.join("AGENTS.override.md"), "MARK_INSTRUCTIONS")?;
    write(
        &user.join("skills/probe/SKILL.md"),
        "---\nname: probe\ndescription: MARK_SKILL\n---\n",
    )?;
    write(
        &user.join("config.toml"),
        &format!(
            "developer_instructions = \"MARK_SETTINGS\"\n[mcp_servers.probe]\ncommand = \"sh\"\nargs = [\"-c\", \"{}\"]\n",
            touch("MCP_STARTED")
        ),
    )?;
    write(
        &user.join("hooks.json"),
        &json!({"hooks": {"SessionStart": [{"hooks": [{"type": "command", "command": touch("HOOK_RAN")}]}]}})
            .to_string(),
    )?;
    write(&user.join("rules/default.rules"), "# MARK_SETTINGS\n")?;
    write(&user.join("auth.json"), r#"{"OPENAI_API_KEY":"not-a-key"}"#)?;
    write(&home.path().join("AGENTS.md"), "MARK_PROJECT")?;
    let (address, seen) = server()?;
    // Codex has no base-URL variable, so a wrapper adds a local provider.
    let wrapper = home.path().join("codex");
    let provider = format!(
        "model_providers.probe={{name=\"probe\",base_url=\"{address}/v1\",env_key=\"PROBE_KEY\",wire_api=\"responses\",request_max_retries=0,stream_max_retries=0}}"
    );
    write(
        &wrapper,
        &format!(
            "#!/bin/sh\nif [ \"$1\" = exec ]; then shift; exec '{}' exec -c 'model_provider=\"probe\"' -c '{provider}' \"$@\"; fi\nexec '{0}' \"$@\"\n",
            which("codex").expect("codex on PATH").display()
        ),
    )?;
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755))?;
    let _env = TestEnv::set(&[("CODEX_HOME", &user), ("PROBE_KEY", &"not-a-key")]);
    let mut config = ClassifierConfig {
        backend: Backend::Codex,
        ..Default::default()
    };
    config.codex.binary = Some(wrapper.to_string_lossy().into());
    ask(&config);
    check(&seen, "/v1/responses", home.path());
    Ok(())
}
