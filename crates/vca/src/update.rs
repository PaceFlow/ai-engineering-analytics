//! Daily check for a newer published release.
//!
//! Problem it solves: people install `paceflow` or `vca` once and never
//! upgrade, so fixes and new features never reach them. Each run in a terminal
//! looks at a small cache file; at most once a day it asks crates.io for the
//! latest published version. When a newer one exists, the run ends with one
//! line on stderr that names the upgrade command.
//!
//! The check never fails a command: a network error only records the attempt,
//! so an offline machine asks again the next day. Set `PACEFLOW_NO_UPDATE_CHECK=1`
//! or `VCA_NO_UPDATE_CHECK=1` to turn it off.
use crate::app::AppContext;
use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver};

/// How long a check result stays fresh, including a failed check.
pub const CHECK_INTERVAL_HOURS: i64 = 24;
/// The background check gives up after this long, so a slow network adds at
/// most this much to a short command.
const CHECK_TIMEOUT_SECS: u64 = 3;
const CRATES_IO_API: &str = "https://crates.io/api/v1/crates";

/// A release version, compared by its `major.minor.patch` core. A pre-release
/// (`0.5.0-beta.1`) sorts before the release with the same core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Version {
    core: (u64, u64, u64),
    pre_release: bool,
}

impl Version {
    pub fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        let text = text.strip_prefix('v').unwrap_or(text);
        // `0.4.0 (abc123 clean, ...)` is how `--version` prints it.
        let text = text.split_whitespace().next()?;
        let text = text.split('+').next()?;
        let (core, pre_release) = match text.split_once('-') {
            Some((core, pre)) => {
                let valid = !pre.is_empty()
                    && pre
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-');
                if !valid {
                    return None;
                }
                (core, true)
            }
            None => (text, false),
        };
        let mut parts = core.split('.').map(|part| part.parse::<u64>().ok());
        let major = parts.next()??;
        let minor = parts.next()??;
        let patch = parts.next()??;
        if parts.next().is_some() {
            return None;
        }
        Some(Self {
            core: (major, minor, patch),
            pre_release,
        })
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Version {
    fn cmp(&self, other: &Self) -> Ordering {
        self.core
            .cmp(&other.core)
            .then((!self.pre_release).cmp(&!other.pre_release))
    }
}

/// True when `latest` is a newer version than `current`. Unparseable input is
/// never newer, so a bad registry answer cannot produce a notice.
pub fn is_newer(latest: &str, current: &str) -> bool {
    match (Version::parse(latest), Version::parse(current)) {
        (Some(latest), Some(current)) => latest > current,
        _ => false,
    }
}

/// What the last check found. Stored as JSON in `~/.vca/update-check-<command>.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckCache {
    /// When the registry was last asked, whether or not it answered.
    #[serde(default)]
    pub checked_at: Option<DateTime<Utc>>,
    /// The latest published version from the last answer that succeeded.
    #[serde(default)]
    pub latest: Option<String>,
}

impl CheckCache {
    /// True when the last attempt is older than a day (or in the future,
    /// which means the clock moved).
    pub fn is_due(&self, now: DateTime<Utc>) -> bool {
        match self.checked_at {
            None => true,
            Some(at) => at > now || now - at >= Duration::hours(CHECK_INTERVAL_HOURS),
        }
    }

    /// Asks `fetch` for the latest version when a check is due. A failed fetch
    /// keeps the previous answer and still counts as the day's attempt.
    /// Returns true when the cache changed and should be saved.
    pub fn refresh(&mut self, now: DateTime<Utc>, fetch: impl FnOnce() -> Result<String>) -> bool {
        if !self.is_due(now) {
            return false;
        }
        if let Ok(latest) = fetch() {
            self.latest = Some(latest);
        }
        self.checked_at = Some(now);
        true
    }
}

/// The one line printed when a newer version exists, or `None`.
pub fn notice(command: &str, current: &str, latest: Option<&str>) -> Option<String> {
    let latest = latest?;
    if !is_newer(latest, current) {
        return None;
    }
    let current = current.split_whitespace().next().unwrap_or(current);
    Some(format!(
        "{command} {latest} is available (you have {current}). Upgrade: {command} upgrade"
    ))
}

/// The installed version without the git suffix, e.g. `0.4.0`.
pub fn installed_version(context: AppContext) -> &'static str {
    context
        .version
        .split_whitespace()
        .next()
        .unwrap_or(context.version)
}

/// True when the person turned the check off with `<PREFIX>_NO_UPDATE_CHECK`
/// or `VCA_NO_UPDATE_CHECK`. Any value other than `0` or `false` turns it off.
pub fn disabled_by_env(context: AppContext) -> bool {
    context
        .env("NO_UPDATE_CHECK")
        .map(|value| {
            let value = value.to_string_lossy().trim().to_ascii_lowercase();
            !(value == "0" || value == "false")
        })
        .unwrap_or(false)
}

pub fn cache_path(context: AppContext) -> Result<PathBuf> {
    Ok(crate::data_home::directory()?.join(format!("update-check-{}.json", context.command)))
}

pub fn load_cache(context: AppContext) -> CheckCache {
    cache_path(context)
        .ok()
        .and_then(|path| std::fs::read_to_string(path).ok())
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default()
}

pub fn save_cache(context: AppContext, cache: &CheckCache) -> Result<()> {
    let path = cache_path(context)?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&path, serde_json::to_vec_pretty(cache)?)
        .with_context(|| format!("failed to write {}", path.display()))
}

/// Records a known latest version, for example right after an upgrade, so
/// the next run does not print a stale notice.
pub fn remember_latest(context: AppContext, latest: &str) {
    let cache = CheckCache {
        checked_at: Some(Utc::now()),
        latest: Some(latest.to_string()),
    };
    let _ = save_cache(context, &cache);
}

/// Asks crates.io for the latest stable version of this product's crate.
pub fn fetch_latest(context: AppContext, timeout: std::time::Duration) -> Result<String> {
    #[derive(Deserialize)]
    struct Response {
        #[serde(rename = "crate")]
        krate: CrateInfo,
    }
    #[derive(Deserialize)]
    struct CrateInfo {
        #[serde(default)]
        max_stable_version: Option<String>,
        #[serde(default)]
        max_version: Option<String>,
    }

    let url = format!("{CRATES_IO_API}/{}", context.package());
    // crates.io asks API clients to identify themselves in the User-Agent.
    let user_agent = format!(
        "{}/{} (update check; {})",
        context.command,
        installed_version(context),
        env!("CARGO_PKG_REPOSITORY")
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(async {
        let client = reqwest::Client::builder()
            .https_only(true)
            .user_agent(user_agent)
            .timeout(timeout)
            .build()?;
        let response = client.get(&url).send().await?.error_for_status()?;
        anyhow::Ok(response.json::<Response>().await?)
    });
    // A hung DNS lookup sits on a blocking thread that a plain drop would
    // wait for; let it go instead.
    runtime.shutdown_background();
    let response: Response = result?;
    response
        .krate
        .max_stable_version
        .or(response.krate.max_version)
        .filter(|version| Version::parse(version).is_some())
        .ok_or_else(|| anyhow::anyhow!("crates.io returned no version for {url}"))
}

/// Commands that end with the update notice. `upgrade` reports versions
/// itself, and `event-stream` output is meant for other programs.
pub fn wants_notice(command: &crate::cli::Commands) -> bool {
    use crate::cli::Commands;
    !matches!(command, Commands::Upgrade(_) | Commands::EventStream(_))
}

/// A check running in the background while the command does its work.
pub struct UpdateCheck {
    receiver: Option<Receiver<Option<String>>>,
}

impl UpdateCheck {
    pub const fn disabled() -> Self {
        Self { receiver: None }
    }

    /// Starts the check unless `wanted` is false, the person turned it off,
    /// this runs in CI, or stderr is not a terminal (scheduled runs, hooks,
    /// pipes). Reading the cache and asking the registry happen on a thread.
    pub fn start(context: AppContext, wanted: bool) -> Self {
        let in_ci = std::env::var_os("CI").is_some_and(|value| !value.is_empty());
        if !wanted || in_ci || disabled_by_env(context) || !std::io::stderr().is_terminal() {
            return Self::disabled();
        }
        let (sender, receiver) = mpsc::channel();
        let spawned = std::thread::Builder::new()
            .name("update-check".into())
            .spawn(move || {
                let mut cache = load_cache(context);
                let timeout = std::time::Duration::from_secs(CHECK_TIMEOUT_SECS);
                if cache.refresh(Utc::now(), || fetch_latest(context, timeout)) {
                    let _ = save_cache(context, &cache);
                }
                let line = notice(
                    context.command,
                    installed_version(context),
                    cache.latest.as_deref(),
                );
                let _ = sender.send(line);
            });
        Self {
            receiver: spawned.ok().map(|_| receiver),
        }
    }

    /// Waits at most `CHECK_TIMEOUT_SECS` for the check and prints the notice.
    /// A check that is still running is left behind and prints nothing.
    pub fn finish(self) {
        if let Some(line) = self
            .receiver
            .and_then(|receiver| wait_for_notice(&receiver))
        {
            eprintln!("\n{line}");
        }
    }
}

fn wait_for_notice(receiver: &Receiver<Option<String>>) -> Option<String> {
    receiver
        .recv_timeout(std::time::Duration::from_secs(CHECK_TIMEOUT_SECS))
        .ok()
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn at(hour: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 23, hour, 0, 0).unwrap()
    }

    #[test]
    fn compares_versions_by_core_then_release() {
        assert!(is_newer("0.4.0", "0.2.5"));
        assert!(is_newer("0.10.0", "0.9.9"));
        assert!(is_newer("1.0.0", "0.99.0"));
        assert!(is_newer("0.5.0", "0.5.0-beta.1"));
        assert!(is_newer(
            "v0.4.1",
            "0.4.0 (abc123def456 clean, 2026-12-01T00:00:00Z)"
        ));
        assert!(!is_newer("0.4.0", "0.4.0"));
        assert!(!is_newer("0.3.9", "0.4.0"));
        assert!(!is_newer("garbage", "0.4.0"));
        assert!(!is_newer("0.5.0", "unknown"));
        assert!(!is_newer("0.5.0-beta;rm", "0.4.0"));
        assert!(!is_newer("0.5.0-", "0.4.0"));
        assert!(is_newer("0.5.0-rc.1-a", "0.4.0"));
    }

    #[test]
    fn newer_version_available_prints_one_line_with_the_upgrade_command() {
        let mut cache = CheckCache::default();
        assert!(cache.refresh(at(9), || Ok("0.5.0".into())));
        let line = notice("paceflow", "0.4.0 (abc clean, x)", cache.latest.as_deref()).unwrap();
        assert_eq!(
            line,
            "paceflow 0.5.0 is available (you have 0.4.0). Upgrade: paceflow upgrade"
        );
        assert_eq!(line.lines().count(), 1);
    }

    #[test]
    fn same_version_prints_nothing() {
        let mut cache = CheckCache::default();
        cache.refresh(at(9), || Ok("0.4.0".into()));
        assert_eq!(cache.latest.as_deref(), Some("0.4.0"));
        assert_eq!(notice("vca", "0.4.0", cache.latest.as_deref()), None);
    }

    #[test]
    fn failed_check_prints_nothing_and_waits_a_day_before_retrying() {
        let mut cache = CheckCache::default();
        assert!(cache.refresh(at(9), || anyhow::bail!("offline")));
        assert_eq!(cache.latest, None);
        assert_eq!(cache.checked_at, Some(at(9)));
        assert_eq!(notice("paceflow", "0.4.0", cache.latest.as_deref()), None);

        // Later the same day: no second request.
        let asked = std::cell::Cell::new(false);
        assert!(!cache.refresh(at(20), || {
            asked.set(true);
            Ok("0.5.0".into())
        }));
        assert!(!asked.get());
    }

    #[test]
    fn failed_check_keeps_the_last_known_version() {
        let mut cache = CheckCache {
            checked_at: Some(at(0) - Duration::days(2)),
            latest: Some("0.5.0".into()),
        };
        assert!(cache.refresh(at(9), || anyhow::bail!("timed out")));
        assert_eq!(cache.latest.as_deref(), Some("0.5.0"));
        assert!(notice("paceflow", "0.4.0", cache.latest.as_deref()).is_some());
    }

    #[test]
    fn finish_gives_up_on_a_check_that_hangs() {
        let (sender, receiver) = mpsc::channel::<Option<String>>();
        let started = std::time::Instant::now();
        assert_eq!(wait_for_notice(&receiver), None);
        assert!(started.elapsed() < std::time::Duration::from_secs(CHECK_TIMEOUT_SECS + 2));
        drop(sender);
        let (sender, receiver) = mpsc::channel();
        sender.send(Some("line".to_string())).unwrap();
        assert_eq!(wait_for_notice(&receiver).as_deref(), Some("line"));
    }

    #[test]
    fn checks_at_most_once_a_day() {
        let mut cache = CheckCache::default();
        cache.refresh(at(1), || Ok("0.4.0".into()));
        assert!(!cache.is_due(at(23)));
        assert!(cache.is_due(at(1) + Duration::hours(CHECK_INTERVAL_HOURS)));
        // A clock that went backwards does not block checks forever.
        assert!(cache.is_due(at(0)));
    }

    #[test]
    fn env_var_turns_the_check_off() {
        let _guard = crate::test_support::lock_env();
        let paceflow = AppContext {
            command: "paceflow",
            env_prefix: "PACEFLOW",
            ..AppContext::VCA
        };
        let _clear_vca = crate::test_support::ScopedEnvVar::set("VCA_NO_UPDATE_CHECK", "");
        {
            let _off = crate::test_support::ScopedEnvVar::set("PACEFLOW_NO_UPDATE_CHECK", "1");
            assert!(disabled_by_env(paceflow));
            assert!(!disabled_by_env(AppContext::VCA));
        }
        {
            let _on = crate::test_support::ScopedEnvVar::set("PACEFLOW_NO_UPDATE_CHECK", "0");
            assert!(!disabled_by_env(paceflow));
        }
        let _shared = crate::test_support::ScopedEnvVar::set("VCA_NO_UPDATE_CHECK", "true");
        assert!(disabled_by_env(AppContext::VCA));
    }

    #[test]
    fn cache_round_trips_through_the_data_directory() {
        let _guard = crate::test_support::lock_env();
        let home = tempfile::tempdir().unwrap();
        let _home = crate::test_support::ScopedEnvVar::set("VCA_HOME", home.path());
        assert_eq!(load_cache(AppContext::VCA), CheckCache::default());
        remember_latest(AppContext::VCA, "0.5.0");
        assert_eq!(load_cache(AppContext::VCA).latest.as_deref(), Some("0.5.0"));
        assert!(home.path().join(".vca/update-check-vca.json").exists());
    }
}
