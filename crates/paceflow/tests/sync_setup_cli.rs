//! First-time setup paths an outside team hits: `sync config`, `sync status`
//! and `sync schedule install`, run as the real binary against a fake
//! PaceFlow API in a temporary home. Nothing here installs a real schedule.

use assert_cmd::Command;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use tempfile::TempDir;

const ORG_STATUS: &str = r#"{"organization_id":"01ORG","organization_name":"Example Org","total_events":0,"last_event_at":null}"#;
const ORG_REPOSITORIES: &str = r#"{"organization_id":"01ORG","repositories":[]}"#;
const LINK_REQUEST: &str = r#"{"message":"sent"}"#;
const LINK_VERIFY: &str = r#"{"token":"tok-1","organization_id":"01ORG","organization_name":"Example Org","member_email":"dev@example.com"}"#;

/// Serves canned answers until the test process ends. `reject` answers every
/// request with 401, like a revoked sync token.
fn fake_api(reject: bool) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut buf = [0_u8; 8192];
            let read = stream.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..read]);
            let path = request.split_whitespace().nth(1).unwrap_or("").to_string();
            let (status, body) = if reject {
                ("401 Unauthorized", r#"{"detail":"Invalid sync token"}"#)
            } else if path.ends_with("/sync/status") {
                ("200 OK", ORG_STATUS)
            } else if path.ends_with("/sync/repositories") {
                ("200 OK", ORG_REPOSITORIES)
            } else if path.ends_with("/sync/person-link/request") {
                ("200 OK", LINK_REQUEST)
            } else if path.ends_with("/sync/person-link/verify") {
                ("200 OK", LINK_VERIFY)
            } else {
                ("404 Not Found", "{}")
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    format!("http://{addr}")
}

fn paceflow(home: &Path) -> Command {
    let mut command = Command::cargo_bin("paceflow").expect("paceflow binary");
    command
        .current_dir(home)
        .env("PACEFLOW_HOME", home)
        .env("VCA_HOME", home)
        .env("VCA_PRICING_OFFLINE", "1")
        .env("HOME", home)
        .env("USERPROFILE", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env_remove("PACEFLOW_SYNC_BASE_URL")
        .env_remove("PACEFLOW_SYNC_ORGANIZATION_ID")
        .env_remove("PACEFLOW_SYNC_TOKEN");
    command
}

fn with_env_config(command: &mut Command, base_url: &str) {
    command
        .env("PACEFLOW_SYNC_BASE_URL", base_url)
        .env("PACEFLOW_SYNC_ORGANIZATION_ID", "01ORG")
        .env("PACEFLOW_SYNC_TOKEN", "tok-1");
}

fn stderr(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn assert_no_schedule_written(home: &Path) {
    assert!(!home.join("Library/LaunchAgents").exists());
    assert!(!home.join(".config/systemd").exists());
}

#[test]
fn status_exits_non_zero_when_sync_is_not_configured() {
    let home = TempDir::new().unwrap();
    let output = paceflow(home.path())
        .args(["sync", "status", "--all-projects"])
        .assert()
        .failure()
        .get_output()
        .clone();
    assert!(stderr(&output).contains("Sync is not configured"));
}

#[test]
fn status_exits_non_zero_when_the_token_is_rejected() {
    let home = TempDir::new().unwrap();
    let api = fake_api(true);
    let mut command = paceflow(home.path());
    with_env_config(&mut command, &api);
    let output = command
        .args(["sync", "status", "--all-projects"])
        .assert()
        .failure()
        .get_output()
        .clone();
    let message = stderr(&output);
    assert!(message.contains("401"), "{message}");
    assert!(message.contains("paceflow sync config"), "{message}");
}

#[test]
fn status_exits_non_zero_when_the_api_cannot_be_reached() {
    let home = TempDir::new().unwrap();
    let mut command = paceflow(home.path());
    with_env_config(&mut command, "http://127.0.0.1:1");
    let output = command
        .args(["sync", "status", "--all-projects"])
        .assert()
        .failure()
        .get_output()
        .clone();
    assert!(stderr(&output).contains("could not reach PaceFlow"));
    // Local state is still shown before the error.
    assert!(String::from_utf8_lossy(&output.stdout).contains("Sync Configuration"));
}

#[test]
fn status_succeeds_when_the_api_accepts_the_token() {
    let home = TempDir::new().unwrap();
    let api = fake_api(false);
    let mut command = paceflow(home.path());
    with_env_config(&mut command, &api);
    let output = command
        .args(["sync", "status", "--all-projects"])
        .assert()
        .success()
        .get_output()
        .clone();
    assert!(String::from_utf8_lossy(&output.stdout).contains("Stored Events: 0"));
}

#[test]
fn schedule_install_refuses_when_sync_is_not_configured() {
    let home = TempDir::new().unwrap();
    let output = paceflow(home.path())
        .args(["sync", "schedule", "install"])
        .assert()
        .failure()
        .get_output()
        .clone();
    assert!(stderr(&output).contains("Sync is not configured"));
    assert_no_schedule_written(home.path());
}

#[test]
fn schedule_install_refuses_when_the_token_is_rejected() {
    let home = TempDir::new().unwrap();
    let api = fake_api(true);
    let mut command = paceflow(home.path());
    with_env_config(&mut command, &api);
    let output = command
        .args(["sync", "schedule", "install"])
        .assert()
        .failure()
        .get_output()
        .clone();
    let message = stderr(&output);
    assert!(
        message.contains("check against PaceFlow failed"),
        "{message}"
    );
    assert_no_schedule_written(home.path());
}

#[test]
fn config_takes_the_api_url_from_the_pasted_setup_url() {
    let home = TempDir::new().unwrap();
    let api = fake_api(false);
    let output = paceflow(home.path())
        .args(["sync", "config"])
        .write_stdin(format!(
            "{api}/organizations/01ORG\ndev@example.com\n123456\n"
        ))
        .assert()
        .success()
        .get_output()
        .clone();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(&format!("Using PaceFlow API {api} (from the setup URL)")),
        "{stdout}"
    );
    let saved: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(home.path().join(".paceflow/sync_config.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(saved["base_url"], api.as_str());
    assert_eq!(saved["organization_id"], "01ORG");
}

#[test]
fn config_refuses_a_setup_url_that_is_not_paceflow_before_sending_anything() {
    let home = TempDir::new().unwrap();
    // A lookalike host must never receive the email, code or token.
    let output = paceflow(home.path())
        .args(["sync", "config"])
        .write_stdin("https://paceflow.io.evil.com/organizations/01ORG\ndev@example.com\n123456\n")
        .assert()
        .failure()
        .get_output()
        .clone();
    let message = stderr(&output);
    assert!(message.contains("--base-url"), "{message}");
    assert!(!String::from_utf8_lossy(&output.stdout).contains("Sent a PaceFlow"));
    assert!(!home.path().join(".paceflow/sync_config.json").exists());
}
