use anyhow::{Result, anyhow, bail};
use std::io::{self, Write};

use crate::cli::{
    SyncArgs, SyncCommands, SyncConfigArgs, SyncPushArgs, SyncScheduleCommands, SyncStatusArgs,
};
use crate::db;
use crate::event_identity;
use crate::sync::{
    ResolvedSyncConfig, SYNC_BASE_URL_ENV_VAR, SavedSyncConfig, SyncApiClient, SyncConfigSource,
    delete_saved_sync_config, grouped_event_counts, is_sync_auth_rejection, last_sync_run_state,
    load_saved_sync_config, make_push_request, mark_synced_events, normalized_base_url,
    partition_eligible_sync_events, pending_sync_events, reset_local_sync_state,
    resolve_sync_scope, resolved_sync_config, save_sync_config, skipped_events_by_repo,
    sync_env_fallback_keys,
};
use crate::sync_schedule::{
    ScheduleInstallOutcome, ScheduleLockState, ScheduleRunInfo, ScheduleState, current_backend,
    install_or_update_schedule, run_scheduled_sync, schedule_run_info, schedule_status,
    uninstall_schedule,
};

use vca::classify::config::ClassifierConfig;

/// Production PaceFlow API. The web app and the API share this origin.
/// Local development passes `--base-url` or sets `PACEFLOW_SYNC_BASE_URL`.
pub const DEFAULT_SYNC_API_BASE_URL: &str = "https://app.paceflow.io";

const NOT_CONFIGURED_MESSAGE: &str = "Sync is not configured. Run `paceflow sync config` first.";

pub fn run(args: SyncArgs) -> Result<()> {
    match args.command {
        SyncCommands::Config(args) => run_config(args),
        SyncCommands::Push(args) => run_push(args),
        SyncCommands::Status(args) => run_status(args),
        SyncCommands::Schedule(args) => run_schedule(args.command),
        SyncCommands::Reset => run_reset(),
    }
}

fn run_config(args: SyncConfigArgs) -> Result<()> {
    let base_url = args.base_url.as_deref();
    match load_saved_sync_config()? {
        Some(_) => prompt_existing_config_flow(base_url),
        None => prompt_initial_config_flow(base_url),
    }
}

fn run_push(args: SyncPushArgs) -> Result<()> {
    let config = resolved_sync_config()?.ok_or_else(|| anyhow!(NOT_CONFIGURED_MESSAGE))?;
    let scope = resolve_sync_scope(args.repo.as_deref(), args.all_projects)?;
    let mut conn = db::open()?;
    let pending = pending_sync_events(&conn, &config.organization_id, &scope)?;

    if pending.is_empty() {
        println!(
            "No pending sync events for {} ({})",
            config
                .organization_name
                .as_deref()
                .unwrap_or("(unnamed organization)"),
            config.organization_id
        );
        return Ok(());
    }

    println!(
        "Uploading {} pending sync events to {} ({})",
        pending.len(),
        config
            .organization_name
            .as_deref()
            .unwrap_or("(unnamed organization)"),
        config.organization_id
    );
    print_event_counts("Pending", &grouped_event_counts(&pending));

    let runtime = new_runtime()?;
    let client = SyncApiClient::new(config.base_url.clone(), Some(config.token.clone()))?;
    let allowlist = runtime.block_on(client.repositories(&config.organization_id))?;
    let partitioned = partition_eligible_sync_events(pending, &allowlist);

    if !partitioned.skipped.is_empty() {
        println!(
            "Skipping {} pending sync events from {} repos not recognized by PaceFlow.",
            partitioned.skipped.len(),
            partitioned.skipped_repo_keys.len()
        );
        print_skipped_repositories(&partitioned);
    }

    if partitioned.eligible.is_empty() {
        println!(
            "No eligible org project sync events found. Skipped {} pending sync events from {} repos not recognized by PaceFlow.",
            partitioned.skipped.len(),
            partitioned.skipped_repo_keys.len()
        );
        return Ok(());
    }

    println!(
        "Uploading {} eligible org project sync events.",
        partitioned.eligible.len()
    );
    print_event_counts("Eligible", &grouped_event_counts(&partitioned.eligible));

    let batch_size = args.batch_size.max(1);
    let mut uploaded = 0usize;

    for chunk in partitioned.eligible.chunks(batch_size) {
        let request = make_push_request(chunk);
        let response = runtime.block_on(client.push_events(&config.organization_id, &request))?;
        if response.rejected > 0 || response.accepted != chunk.len() {
            bail!(
                "sync push was only partially accepted: accepted={} rejected={}",
                response.accepted,
                response.rejected
            );
        }
        mark_synced_events(
            &mut conn,
            &config.organization_id,
            chunk,
            &response.checkpoint,
        )?;
        uploaded += response.accepted;
    }

    println!("Uploaded {uploaded} sync events.");
    Ok(())
}

fn run_schedule(command: SyncScheduleCommands) -> Result<()> {
    match command {
        SyncScheduleCommands::Install => {
            ensure_working_sync_config()?;
            let mut backend = current_backend();
            let outcome = install_or_update_schedule(backend.as_mut())?;
            match outcome {
                ScheduleInstallOutcome::Installed => {
                    println!("Installed Paceflow periodic sync schedule.")
                }
                ScheduleInstallOutcome::Updated => {
                    println!("Updated Paceflow periodic sync schedule.")
                }
                ScheduleInstallOutcome::AlreadyInstalled => {
                    println!("Paceflow periodic sync schedule is already installed.")
                }
            }
            if outcome != ScheduleInstallOutcome::AlreadyInstalled {
                println!(
                    "The first run starts now in the background. Check it with `paceflow sync schedule status`."
                );
            }
            Ok(())
        }
        SyncScheduleCommands::Status => {
            let backend = current_backend();
            let status = schedule_status(backend.as_ref())?;
            match status.state {
                ScheduleState::Missing => println!(
                    "Paceflow periodic sync schedule is not installed ({:?}).",
                    status.backend
                ),
                ScheduleState::Installed(_) => println!(
                    "Paceflow periodic sync schedule is installed ({:?}).",
                    status.backend
                ),
                ScheduleState::NonPaceflowArtifact => println!(
                    "A non-Paceflow schedule exists where the periodic sync schedule would be installed ({:?}).",
                    status.backend
                ),
            }
            let info = schedule_run_info()?;
            print_schedule_run_info(&info);
            print_goal_checker(&info);
            Ok(())
        }
        SyncScheduleCommands::Uninstall => {
            let mut backend = current_backend();
            if uninstall_schedule(backend.as_mut())? {
                println!("Removed Paceflow periodic sync schedule.");
            } else {
                println!("Paceflow periodic sync schedule is not installed.");
            }
            Ok(())
        }
        SyncScheduleCommands::Run => run_scheduled_sync(),
    }
}

/// After `paceflow upgrade`: the schedule saves the binary path. Cargo and
/// the release archive replace the binary at the same path, so nothing
/// changes. A package manager that moves the binary (a Homebrew Cellar path)
/// leaves the schedule pointing at a missing file; reinstall it with the new
/// binary so the background sync keeps running.
pub fn check_schedule_after_upgrade(exe: &std::path::Path) {
    let backend = current_backend();
    match backend.state() {
        Ok(ScheduleState::Installed(definition)) if definition.exe.exists() => {
            println!(
                "Sync schedule unchanged: it runs {}.",
                definition.exe.display()
            );
        }
        Ok(ScheduleState::Installed(definition)) => {
            println!(
                "The sync schedule runs {}, which no longer exists. Reinstalling it for {}.",
                definition.exe.display(),
                exe.display()
            );
            let status = std::process::Command::new(exe)
                .args(["sync", "schedule", "install"])
                .status();
            if !matches!(status, Ok(status) if status.success()) {
                eprintln!(
                    "Run `paceflow sync schedule install` to point the schedule at the new binary."
                );
            }
        }
        _ => {}
    }
}

/// The schedule only helps once sync works, so `install` checks the saved
/// config against the PaceFlow API first. A missing config or a rejected
/// token stops the install; nothing is written.
fn ensure_working_sync_config() -> Result<()> {
    let config = resolved_sync_config()?.ok_or_else(|| {
        anyhow!("{NOT_CONFIGURED_MESSAGE} The schedule is installed only once sync works.")
    })?;
    check_sync_api(&config).map_err(|err| {
        anyhow!(
            "Sync is configured but the check against PaceFlow failed: {err}\n\
             Run `paceflow sync config` (type `update`), then `paceflow sync schedule install` again."
        )
    })
}

fn check_sync_api(config: &ResolvedSyncConfig) -> Result<()> {
    let runtime = new_runtime()?;
    let client = SyncApiClient::new(config.base_url.clone(), Some(config.token.clone()))?;
    runtime.block_on(client.status(&config.organization_id))?;
    Ok(())
}

fn run_status(args: SyncStatusArgs) -> Result<()> {
    let Some(config) = resolved_sync_config()? else {
        bail!(NOT_CONFIGURED_MESSAGE);
    };

    let scope = resolve_sync_scope(args.repo.as_deref(), args.all_projects)?;
    let conn = db::open()?;
    let pending = pending_sync_events(&conn, &config.organization_id, &scope)?;
    let counts = grouped_event_counts(&pending);

    println!("Sync Configuration");
    println!(
        "Base URL: {} ({})",
        config.base_url,
        format_source(config.base_url_source)
    );
    println!(
        "Organization: {} ({}) ({})",
        config
            .organization_name
            .as_deref()
            .unwrap_or("(unnamed organization)"),
        config.organization_id,
        format_source(config.organization_id_source)
    );
    println!("Token: configured ({})", format_source(config.token_source));

    if let Some(run_state) = last_sync_run_state(&conn, &config.organization_id)? {
        println!(
            "Last Successful Push: {}",
            run_state.last_successful_push_at
        );
        println!(
            "Last Server Checkpoint: {}",
            run_state.last_server_checkpoint.as_deref().unwrap_or("-")
        );
    }

    print_event_counts("Local Pending", &counts);
    print_goal_checker(&schedule_run_info()?);

    let runtime = new_runtime()?;
    let client = SyncApiClient::new(config.base_url.clone(), Some(config.token.clone()))?;
    match runtime.block_on(client.repositories(&config.organization_id)) {
        Ok(allowlist) => {
            let partitioned = partition_eligible_sync_events(pending.clone(), &allowlist);
            println!("\nOrg Project Eligibility");
            println!("Recognized Repositories: {}", allowlist.repositories.len());
            println!("Eligible Pending Events: {}", partitioned.eligible.len());
            println!("Skipped Pending Events: {}", partitioned.skipped.len());
            println!(
                "Skipped Repositories: {}",
                partitioned.skipped_repo_keys.len()
            );
            print_skipped_repositories(&partitioned);
        }
        Err(err) => {
            println!("\nOrg Project Eligibility");
            println!("Warning: could not load recognized repositories: {err}");
            if is_sync_auth_rejection(&err) {
                return Err(err.context(
                    "the saved sync token was rejected; run `paceflow sync config` and type `update`",
                ));
            }
        }
    }

    match runtime.block_on(client.status(&config.organization_id)) {
        Ok(remote) => {
            println!("\nRemote Status");
            println!(
                "Organization: {} ({})",
                remote
                    .organization_name
                    .as_deref()
                    .unwrap_or("(unnamed organization)"),
                remote.organization_id
            );
            println!("Stored Events: {}", remote.total_events);
            println!(
                "Last Event At: {}",
                remote.last_event_at.as_deref().unwrap_or("-")
            );
        }
        Err(err) => {
            if is_sync_auth_rejection(&err) {
                return Err(err.context(
                    "the saved sync token was rejected; run `paceflow sync config` and type `update`",
                ));
            }
            println!("\nRemote Status");
            println!("Unavailable: {err}");
            // A sync that cannot reach PaceFlow is not working; callers such as
            // the setup skill gate on this exit code.
            return Err(err.context(format!(
                "could not reach PaceFlow at {}; check the network or the API URL (`paceflow sync config`)",
                config.base_url
            )));
        }
    }

    Ok(())
}

fn run_reset() -> Result<()> {
    let deleted = delete_saved_sync_config()?;
    let conn = db::open()?;
    reset_local_sync_state(&conn)?;
    if deleted {
        println!("Deleted saved sync configuration and cleared local sync state.");
    } else {
        println!("Cleared local sync state. No saved sync configuration was present.");
    }
    Ok(())
}

fn prompt_initial_config_flow(base_url_flag: Option<&str>) -> Result<()> {
    let config = prompt_sync_configuration(base_url_flag)?;
    let path = save_sync_config(&config)?;
    println!("Saved sync configuration to {}", path.display());
    print_env_override_notice();
    Ok(())
}

fn prompt_existing_config_flow(base_url_flag: Option<&str>) -> Result<()> {
    println!("A saved sync configuration already exists.");
    print_env_override_notice();
    print!("Type `update` to replace it or `delete` to remove it: ");
    io::stdout().flush()?;
    let choice = read_line()?;
    match choice.as_str() {
        "update" | "u" => prompt_initial_config_flow(base_url_flag),
        "delete" | "d" => {
            delete_saved_sync_config()?;
            println!("Deleted saved sync configuration.");
            Ok(())
        }
        _ => bail!("Expected `update` or `delete`"),
    }
}

fn prompt_sync_configuration(base_url_flag: Option<&str>) -> Result<SavedSyncConfig> {
    let setup = parse_organization_setup_input(&prompt_line(
        "PaceFlow setup URL or organization ID (Settings > Credentials > Person CLI Sync): ",
    )?)?;
    let env_base_url = std::env::var(SYNC_BASE_URL_ENV_VAR)
        .ok()
        .filter(|value| !value.trim().is_empty());
    let (base_url, origin) = choose_sync_api_base_url(
        base_url_flag,
        env_base_url.as_deref(),
        setup.setup_url.as_deref(),
    )?;
    println!("Using PaceFlow API {base_url} ({origin}).");
    let organization_id = setup.organization_id;
    let email = prompt_line("PaceFlow person email: ")?;

    let runtime = new_runtime()?;
    let unauthenticated = SyncApiClient::new(base_url.clone(), None)?;
    runtime.block_on(unauthenticated.request_person_link(&organization_id, &email))?;
    println!("Sent a PaceFlow CLI sync verification code to {email}.");
    let code = prompt_line("Verification code: ")?;
    let linked = runtime.block_on(unauthenticated.verify_person_link(
        &organization_id,
        &email,
        &code,
        &event_identity::device_id(),
    ))?;

    Ok(SavedSyncConfig {
        base_url,
        organization_id: linked.organization_id,
        organization_name: linked.organization_name,
        member_email: Some(linked.member_email),
        token: linked.token,
    })
}

/// Picks the API base URL without a prompt: an explicit `--base-url` wins, then
/// `PACEFLOW_SYNC_BASE_URL` (local development), then the origin of a pasted
/// setup URL (the web app serves the API on its own origin), then production.
///
/// The person-link token is sent to this URL, so a setup URL only picks the
/// API when it points at PaceFlow (see [`trusted_setup_url_origin`]). Any other
/// setup URL is refused rather than trusted.
fn choose_sync_api_base_url(
    flag: Option<&str>,
    env: Option<&str>,
    setup_url: Option<&str>,
) -> Result<(String, &'static str)> {
    if let Some(flag) = flag {
        return Ok((normalized_base_url(flag)?, "from --base-url"));
    }
    if let Some(env) = env {
        return Ok((normalized_base_url(env)?, "from PACEFLOW_SYNC_BASE_URL"));
    }
    if let Some(setup_url) = setup_url {
        return Ok((trusted_setup_url_origin(setup_url)?, "from the setup URL"));
    }
    Ok((normalized_base_url(DEFAULT_SYNC_API_BASE_URL)?, "default"))
}

#[derive(Debug, PartialEq, Eq)]
struct OrganizationSetupInput {
    organization_id: String,
    /// The part of a pasted setup URL before `/organizations/`, when it has a
    /// scheme. Not trusted until [`trusted_setup_url_origin`] accepts it.
    setup_url: Option<String>,
}

fn parse_organization_setup_input(raw: &str) -> Result<OrganizationSetupInput> {
    let value = raw.trim();
    if value.is_empty() {
        bail!("PaceFlow organization ID cannot be empty");
    }
    if let Some((head, tail)) = value.split_once("/organizations/") {
        let organization_id = tail
            .split(['/', '?', '#'])
            .next()
            .filter(|part| !part.trim().is_empty())
            .map(|part| part.trim().to_string())
            .ok_or_else(|| anyhow!("Could not read organization ID from setup URL"))?;
        return Ok(OrganizationSetupInput {
            organization_id,
            setup_url: head.contains("://").then(|| head.to_string()),
        });
    }
    Ok(OrganizationSetupInput {
        organization_id: value.to_string(),
        setup_url: None,
    })
}

/// Returns `scheme://host[:port]` of a setup URL that points at PaceFlow:
/// `https` on `paceflow.io` or a `*.paceflow.io` subdomain, or `http`/`https`
/// on `localhost`, `127.0.0.1` or `[::1]` for local development. Anything else
/// (other hosts, lookalikes, plain `http` on paceflow.io, `user@host` tricks)
/// is refused.
fn trusted_setup_url_origin(setup_url: &str) -> Result<String> {
    use reqwest::Url;
    use std::net::IpAddr;
    let refuse = |what: &str| {
        anyhow!(
            "Refusing to use {what} from the setup URL as the PaceFlow API. \
             Only https://paceflow.io and https://*.paceflow.io setup URLs are trusted. \
             If your organization uses another PaceFlow server, run \
             `paceflow sync config --base-url <url>` and paste the organization ID."
        )
    };
    let url = Url::parse(setup_url).map_err(|_| refuse(&format!("`{setup_url}`")))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(refuse("a URL with a user name or password"));
    }
    let scheme = url.scheme();
    // `Url` lowercases the host and brackets IPv6 addresses (`[::1]`).
    let host = url.host_str().unwrap_or_default();
    let web = matches!(scheme, "http" | "https");
    let loopback = host == "localhost"
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    let paceflow = host == "paceflow.io" || host.ends_with(".paceflow.io");
    let trusted = (paceflow && scheme == "https") || (loopback && web);
    if !trusted {
        return Err(refuse(&format!("{scheme}://{host}")));
    }
    Ok(match url.port() {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    })
}

fn print_env_override_notice() {
    let active = sync_env_fallback_keys()
        .iter()
        .copied()
        .filter(|key| std::env::var(key).ok().is_some())
        .collect::<Vec<_>>();
    if active.is_empty() {
        return;
    }

    println!(
        "{} is currently set but will be ignored because a saved sync configuration is now present. \
         Unset it (or run `paceflow sync reset`) if you intended to use the environment value.",
        active.join(", ")
    );
}

fn print_skipped_repositories(partitioned: &crate::sync::EligibleSyncEvents) {
    let by_repo = skipped_events_by_repo(partitioned);
    if by_repo.is_empty() {
        return;
    }
    println!("Skipped repositories (add them to your PaceFlow organization to sync their events):");
    for (repo_key, count) in by_repo {
        println!("  {repo_key}: {count} events");
    }
}

fn print_schedule_run_info(info: &ScheduleRunInfo) {
    match &info.last_run {
        Some(record) => {
            match &record.last_message {
                Some(message) => println!(
                    "Last run: {} ({}: {message})",
                    record.last_run_at, record.last_result
                ),
                None => println!("Last run: {} ({})", record.last_run_at, record.last_result),
            }
            println!(
                "Last successful run: {}",
                record.last_success_at.as_deref().unwrap_or("never")
            );
        }
        None => println!("Last run: never"),
    }
    match &info.lock {
        ScheduleLockState::Free => {}
        ScheduleLockState::Running(holder) => println!("Lock: held by a running sync ({holder})"),
        ScheduleLockState::Stale(holder) => {
            println!("Lock: stale ({holder} is not running); the next run will take it over")
        }
    }
    println!("Log: {}", info.log_path.display());
}

/// The goal classifier setting and what its last scheduled run did.
fn print_goal_checker(info: &ScheduleRunInfo) {
    println!("\nGoal Checker");
    match ClassifierConfig::load() {
        Ok(config) if config.enabled => println!(
            "Setting: on ({}, at most {} requests per scheduled sync)",
            config.backend.label(),
            config.scheduled_request_limit()
        ),
        Ok(_) => println!(
            "Setting: off (see `paceflow classify --help`; the scheduled sync classifies nothing)"
        ),
        Err(err) => println!("Setting: unreadable ({err:#})"),
    }
    match &info.last_classify {
        Some(record) => println!(
            "Last scheduled classify: {} ({})",
            record.at,
            record.report.describe()
        ),
        None => println!("Last scheduled classify: never"),
    }
}

fn print_event_counts(label: &str, counts: &std::collections::BTreeMap<String, usize>) {
    println!("{label} Events");
    if counts.is_empty() {
        println!("  none");
        return;
    }
    for (event_type, count) in counts {
        println!("  {event_type}: {count}");
    }
}

fn format_source(source: SyncConfigSource) -> &'static str {
    match source {
        SyncConfigSource::Environment => "env",
        SyncConfigSource::Saved => "saved",
    }
}

fn prompt_line(prompt: &str) -> Result<String> {
    print!("{prompt}");
    io::stdout().flush()?;
    let value = read_line()?;
    if value.is_empty() {
        bail!("Input cannot be empty");
    }
    Ok(value)
}

fn read_line() -> Result<String> {
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    Ok(input.trim().to_string())
}

fn new_runtime() -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_api_base_url_defaults_to_production_not_localhost() -> Result<()> {
        let (url, origin) = choose_sync_api_base_url(None, None, None)?;
        assert_eq!(url, "https://app.paceflow.io");
        assert_eq!(origin, "default");
        assert!(!url.contains("localhost"));
        Ok(())
    }

    #[test]
    fn sync_api_base_url_comes_from_setup_url_when_nothing_else_is_set() -> Result<()> {
        let setup =
            parse_organization_setup_input("https://staging.paceflow.io/organizations/01ORG")?;
        assert_eq!(setup.organization_id, "01ORG");
        let (url, origin) = choose_sync_api_base_url(None, None, setup.setup_url.as_deref())?;
        assert_eq!(url, "https://staging.paceflow.io");
        assert_eq!(origin, "from the setup URL");
        Ok(())
    }

    #[test]
    fn explicit_flag_then_env_override_the_setup_url() -> Result<()> {
        let setup = Some("https://app.paceflow.io");
        let (url, _) = choose_sync_api_base_url(
            Some("http://localhost:8443/"),
            Some("http://localhost:9000"),
            setup,
        )?;
        assert_eq!(url, "http://localhost:8443");
        let (url, origin) = choose_sync_api_base_url(None, Some("http://localhost:9000"), setup)?;
        assert_eq!(url, "http://localhost:9000");
        assert_eq!(origin, "from PACEFLOW_SYNC_BASE_URL");
        Ok(())
    }

    #[test]
    fn sync_api_base_url_rejects_non_url_values() {
        let err = choose_sync_api_base_url(Some("localhost:8443"), None, None)
            .expect_err("missing scheme should fail");
        assert!(err.to_string().contains("http:// or https://"));
    }

    #[test]
    fn setup_input_accepts_org_id_or_setup_url_with_port_and_suffix() -> Result<()> {
        assert_eq!(
            parse_organization_setup_input("  01ORG  ")?,
            OrganizationSetupInput {
                organization_id: "01ORG".to_string(),
                setup_url: None,
            }
        );
        assert_eq!(
            parse_organization_setup_input(
                "http://127.0.0.1:3000/organizations/01ORG/settings?x=1"
            )?,
            OrganizationSetupInput {
                organization_id: "01ORG".to_string(),
                setup_url: Some("http://127.0.0.1:3000".to_string()),
            }
        );
        assert_eq!(
            trusted_setup_url_origin("http://127.0.0.1:3000")?,
            "http://127.0.0.1:3000"
        );
        // A bare path keeps the org ID and leaves the base URL to the default.
        assert_eq!(
            parse_organization_setup_input("/organizations/01ORG")?.setup_url,
            None
        );
        assert!(parse_organization_setup_input("https://app.paceflow.io/organizations/").is_err());
        Ok(())
    }

    #[test]
    fn setup_url_api_is_trusted_only_on_paceflow_https_or_loopback() -> Result<()> {
        for (setup_url, expected) in [
            ("https://app.paceflow.io", "https://app.paceflow.io"),
            ("https://paceflow.io", "https://paceflow.io"),
            ("https://staging.paceflow.io", "https://staging.paceflow.io"),
            ("https://APP.PaceFlow.io", "https://app.paceflow.io"),
            ("http://localhost:8443", "http://localhost:8443"),
            ("http://127.0.0.1:3000", "http://127.0.0.1:3000"),
            ("http://[::1]:3000", "http://[::1]:3000"),
        ] {
            assert_eq!(
                trusted_setup_url_origin(setup_url)?,
                expected,
                "{setup_url}"
            );
        }
        Ok(())
    }

    #[test]
    fn setup_url_refuses_lookalike_hosts_plain_http_and_userinfo() {
        for setup_url in [
            "https://paceflow.io.evil.com",
            "https://app.paceflow.io.evil.com",
            "https://evilpaceflow.io",
            "https://paceflow.io-evil.com",
            "http://app.paceflow.io",
            "http://paceflow.io",
            "https://app.paceflow.io@evil.com",
            "https://user:pass@app.paceflow.io",
            "https://evil.com",
            "http://10.0.0.5:8443",
            "ftp://app.paceflow.io",
        ] {
            let err = trusted_setup_url_origin(setup_url)
                .expect_err(&format!("{setup_url} must be refused"));
            assert!(err.to_string().contains("--base-url"), "{setup_url}: {err}");
        }
    }

    #[test]
    fn config_refuses_a_phishing_setup_url_but_honors_an_explicit_base_url() -> Result<()> {
        let setup =
            parse_organization_setup_input("https://app.paceflow.io@evil.com/organizations/01ORG")?;
        assert_eq!(setup.organization_id, "01ORG");
        assert!(choose_sync_api_base_url(None, None, setup.setup_url.as_deref()).is_err());
        let (url, _) = choose_sync_api_base_url(
            Some("https://pf.example.com"),
            None,
            setup.setup_url.as_deref(),
        )?;
        assert_eq!(url, "https://pf.example.com");
        Ok(())
    }

    #[test]
    fn auth_rejection_is_read_from_the_http_status_not_the_message() {
        let rejected = |code: u16| -> anyhow::Error {
            crate::sync::SyncHttpError {
                status: reqwest::StatusCode::from_u16(code).unwrap(),
                body: "{}".to_string(),
            }
            .into()
        };
        assert!(is_sync_auth_rejection(&rejected(401)));
        assert!(is_sync_auth_rejection(&rejected(403)));
        assert!(is_sync_auth_rejection(
            &rejected(401).context("could not load recognized repositories")
        ));
        assert!(!is_sync_auth_rejection(&rejected(500)));
        // A 500 whose body mentions 401, or a transport error naming port 4030,
        // is not a rejected token.
        let server_error: anyhow::Error = crate::sync::SyncHttpError {
            status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            body: "upstream returned 401".to_string(),
        }
        .into();
        assert!(!is_sync_auth_rejection(&server_error));
        assert!(!is_sync_auth_rejection(&anyhow!(
            "error sending request for url (http://127.0.0.1:4030/)"
        )));
    }
}
