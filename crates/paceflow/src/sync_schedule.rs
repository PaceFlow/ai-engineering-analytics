use anyhow::{Context, Result, anyhow, bail};
use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use vca::classify::automatic::{self, ScheduledReport, ScheduledResult};
use vca::classify::config::ClassifierConfig;

pub const SCHEDULE_INTERVAL_SECONDS: u64 = 6 * 60 * 60;
pub const SCHEDULE_ARGS: [&str; 3] = ["sync", "schedule", "run"];
pub const MACOS_LABEL: &str = "dev.paceflow.sync";
pub const LINUX_SYSTEMD_SERVICE: &str = "paceflow-sync.service";
pub const LINUX_SYSTEMD_TIMER: &str = "paceflow-sync.timer";
pub const LINUX_CRON_MARKER: &str = "# PACEFLOW_MANAGED_SYNC_SCHEDULE";
pub const WINDOWS_TASK_NAME: &str = "Paceflow Sync";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleBackendKind {
    MacOsLaunchd,
    LinuxSystemd,
    LinuxCron,
    WindowsTaskScheduler,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleDefinition {
    pub backend: ScheduleBackendKind,
    pub exe: PathBuf,
    pub args: Vec<String>,
    pub interval_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleState {
    Missing,
    Installed(ScheduleDefinition),
    NonPaceflowArtifact,
}

pub trait ScheduleBackend {
    fn kind(&self) -> ScheduleBackendKind;
    fn state(&self) -> Result<ScheduleState>;
    fn install(&mut self, expected: &ScheduleDefinition) -> Result<()>;
    fn uninstall(&mut self) -> Result<()>;
    /// Starts one scheduled run in the background right after an install, so
    /// the first upload does not wait for the 6-hour interval.
    fn start_now(&mut self, expected: &ScheduleDefinition) -> Result<()>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleInstallOutcome {
    Installed,
    Updated,
    AlreadyInstalled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleStatus {
    pub backend: ScheduleBackendKind,
    pub state: ScheduleState,
}

pub fn expected_definition(backend: ScheduleBackendKind) -> Result<ScheduleDefinition> {
    let exe = env::current_exe().context("failed to locate current paceflow executable")?;
    Ok(expected_definition_with_exe(backend, exe))
}

pub fn expected_definition_with_exe(
    backend: ScheduleBackendKind,
    exe: PathBuf,
) -> ScheduleDefinition {
    ScheduleDefinition {
        backend,
        exe,
        args: SCHEDULE_ARGS.iter().map(|arg| (*arg).to_string()).collect(),
        interval_seconds: SCHEDULE_INTERVAL_SECONDS,
    }
}

pub fn install_or_update_schedule(
    backend: &mut dyn ScheduleBackend,
) -> Result<ScheduleInstallOutcome> {
    let expected = expected_definition(backend.kind())?;
    match backend.state()? {
        ScheduleState::Missing => {
            backend.install(&expected)?;
            start_first_run(backend, &expected);
            Ok(ScheduleInstallOutcome::Installed)
        }
        ScheduleState::Installed(current) if current == expected => {
            Ok(ScheduleInstallOutcome::AlreadyInstalled)
        }
        ScheduleState::Installed(_) => {
            backend.install(&expected)?;
            start_first_run(backend, &expected);
            Ok(ScheduleInstallOutcome::Updated)
        }
        ScheduleState::NonPaceflowArtifact => {
            anyhow::bail!("refusing to modify non-Paceflow sync schedule")
        }
    }
}

/// A failed kick-off is not a failed install: the schedule still runs at the
/// next interval, so only warn.
fn start_first_run(backend: &mut dyn ScheduleBackend, expected: &ScheduleDefinition) {
    if let Err(err) = backend.start_now(expected) {
        eprintln!(
            "Warning: could not start the first scheduled sync now ({err}); it runs at the next interval. Run `paceflow sync schedule run` to sync now."
        );
    }
}

pub fn uninstall_schedule(backend: &mut dyn ScheduleBackend) -> Result<bool> {
    match backend.state()? {
        ScheduleState::Missing => Ok(false),
        ScheduleState::Installed(_) => {
            backend.uninstall()?;
            Ok(true)
        }
        ScheduleState::NonPaceflowArtifact => {
            anyhow::bail!("refusing to remove non-Paceflow sync schedule")
        }
    }
}

pub fn current_backend() -> Box<dyn ScheduleBackend> {
    let home = paceflow_home_dir().unwrap_or_else(|_| PathBuf::from("."));
    current_backend_with_home(home)
}

#[cfg(target_os = "macos")]
pub fn current_backend_with_home(home: PathBuf) -> Box<dyn ScheduleBackend> {
    Box::new(LaunchdBackend::new(home))
}

#[cfg(target_os = "windows")]
pub fn current_backend_with_home(_home: PathBuf) -> Box<dyn ScheduleBackend> {
    Box::new(WindowsTaskBackend::new())
}

#[cfg(all(unix, not(target_os = "macos")))]
pub fn current_backend_with_home(home: PathBuf) -> Box<dyn ScheduleBackend> {
    if systemd_user_available() {
        Box::new(SystemdBackend::new(home))
    } else {
        Box::new(CronBackend::new())
    }
}

#[cfg(not(any(unix, target_os = "windows")))]
pub fn current_backend_with_home(_home: PathBuf) -> Box<dyn ScheduleBackend> {
    Box::new(CronBackend::new())
}

pub fn schedule_status(backend: &dyn ScheduleBackend) -> Result<ScheduleStatus> {
    Ok(ScheduleStatus {
        backend: backend.kind(),
        state: backend.state()?,
    })
}

pub trait ScheduledJobRunner {
    /// Ingest without the classification that normally follows it; the
    /// classify step does that within the scheduled request cap.
    fn ingest(&mut self) -> Result<()>;
    /// Classify new goals, or `None` when the person has not turned the
    /// classifier on.
    fn classify(&mut self) -> Result<Option<ScheduledReport>>;
    fn push_all_projects(&mut self) -> Result<()>;
}

pub struct CommandScheduledJobRunner;

impl ScheduledJobRunner for CommandScheduledJobRunner {
    fn ingest(&mut self) -> Result<()> {
        run_paceflow_command("ingest", ["ingest", "--no-auto-classify"])
    }

    fn classify(&mut self) -> Result<Option<ScheduledReport>> {
        if !ClassifierConfig::load()?.enabled {
            return Ok(None);
        }
        let conn = crate::db::open()?;
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| automatic::scheduled(&conn)))
            .map(Some)
            .map_err(|_| anyhow!("the goal classifier crashed"))
    }

    fn push_all_projects(&mut self) -> Result<()> {
        run_paceflow_command("push", ["sync", "push", "--all-projects"])
    }
}

pub fn run_scheduled_sync() -> Result<()> {
    run_scheduled_sync_with_runner(&mut CommandScheduledJobRunner)
}

pub fn run_scheduled_sync_with_runner(runner: &mut dyn ScheduledJobRunner) -> Result<()> {
    run_scheduled_sync_with(runner, &lock_holder_is_running)
}

fn run_scheduled_sync_with(
    runner: &mut dyn ScheduledJobRunner,
    holder_is_running: &dyn Fn(u32) -> bool,
) -> Result<()> {
    let paths = ScheduleRuntimePaths::new()?;
    fs::create_dir_all(&paths.app_dir)?;
    fs::create_dir_all(&paths.log_dir)?;

    let lock = match acquire_lock(&paths.lock_path, holder_is_running)? {
        LockOutcome::Acquired { file, replaced } => {
            if let Some(stale) = replaced {
                append_log(
                    &paths.log_path,
                    &format!("Removed stale lock ({stale}); taking over"),
                )?;
            }
            file
        }
        LockOutcome::Held(holder) => {
            let message = format!("another scheduled sync is already running ({holder})");
            append_log(&paths.log_path, &format!("Skipped: {message}"))?;
            record_run(
                &paths.last_run_path,
                ScheduleRunResult::Skipped,
                Some(&message),
            )?;
            println!("Another Paceflow scheduled sync is already running ({holder}); skipping.");
            return Ok(());
        }
    };

    append_log(&paths.log_path, "Started scheduled sync")?;
    let result = runner.ingest().and_then(|()| {
        classify_step(runner, &paths);
        runner.push_all_projects()
    });
    match &result {
        Ok(()) => {
            append_log(&paths.log_path, "Finished scheduled sync")?;
            record_run(&paths.last_run_path, ScheduleRunResult::Succeeded, None)?;
        }
        Err(err) => {
            append_log(&paths.log_path, &format!("Scheduled sync failed: {err}"))?;
            record_run(
                &paths.last_run_path,
                ScheduleRunResult::Failed,
                Some(&err.to_string()),
            )?;
        }
    }
    drop(lock);
    let _ = fs::remove_file(&paths.lock_path);
    result
}

/// Runs the classify step. Whatever happens here, the sync goes on: failures
/// are logged and recorded, never returned.
fn classify_step(runner: &mut dyn ScheduledJobRunner, paths: &ScheduleRuntimePaths) {
    let report = match runner.classify() {
        Ok(None) => return,
        Ok(Some(report)) => report,
        Err(err) => ScheduledReport::new(
            &ClassifierConfig::default(),
            ScheduledResult::Failed,
            Some(format!("{err:#}")),
        ),
    };
    let _ = append_log(
        &paths.log_path,
        &format!("Goal classifier {}", report.describe()),
    );
    let record = ClassifyRunRecord {
        at: now_rfc3339(),
        report,
    };
    if let Ok(text) = serde_json::to_string_pretty(&record) {
        let _ = fs::write(&paths.last_classify_path, text);
    }
}

/// The classify step of the most recent scheduled run that had the classifier on.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ClassifyRunRecord {
    pub at: String,
    #[serde(flatten)]
    pub report: ScheduledReport,
}

/// How long a lock file without a readable pid may sit before it is treated as abandoned.
const UNREADABLE_LOCK_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleRunResult {
    Succeeded,
    Failed,
    Skipped,
}

impl std::fmt::Display for ScheduleRunResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
        })
    }
}

/// Outcome of the most recent `paceflow sync schedule run`, persisted so that
/// `paceflow sync schedule status` can show whether the schedule actually does anything.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ScheduleRunRecord {
    pub last_run_at: String,
    pub last_result: ScheduleRunResult,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_success_at: Option<String>,
}

/// Current state of the scheduled sync lock file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleLockState {
    Free,
    Running(String),
    Stale(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleRunInfo {
    pub log_path: PathBuf,
    pub last_run: Option<ScheduleRunRecord>,
    pub last_classify: Option<ClassifyRunRecord>,
    pub lock: ScheduleLockState,
}

pub fn schedule_run_info() -> Result<ScheduleRunInfo> {
    let paths = ScheduleRuntimePaths::new()?;
    let last_run = read_run_record(&paths.last_run_path)?;
    let lock = match inspect_lock(&paths.lock_path, &lock_holder_is_running)? {
        None => ScheduleLockState::Free,
        Some((holder, true)) => ScheduleLockState::Stale(holder),
        Some((holder, false)) => ScheduleLockState::Running(holder),
    };
    let last_classify = fs::read_to_string(&paths.last_classify_path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok());
    Ok(ScheduleRunInfo {
        log_path: paths.log_path,
        last_run,
        last_classify,
        lock,
    })
}

struct ScheduleRuntimePaths {
    app_dir: PathBuf,
    log_dir: PathBuf,
    lock_path: PathBuf,
    log_path: PathBuf,
    last_run_path: PathBuf,
    last_classify_path: PathBuf,
}

impl ScheduleRuntimePaths {
    fn new() -> Result<Self> {
        let app_dir = paceflow_home_dir()?.join(".paceflow");
        let log_dir = app_dir.join("logs");
        Ok(Self {
            lock_path: app_dir.join("sync_schedule.lock"),
            last_run_path: app_dir.join("sync_schedule_last_run.json"),
            last_classify_path: app_dir.join("sync_schedule_last_classify.json"),
            log_path: log_dir.join("sync-schedule.log"),
            app_dir,
            log_dir,
        })
    }
}

fn read_run_record(path: &Path) -> Result<Option<ScheduleRunRecord>> {
    match fs::read_to_string(path) {
        Ok(contents) => Ok(serde_json::from_str(&contents).ok()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("failed to read {}", path.display())),
    }
}

fn record_run(path: &Path, result: ScheduleRunResult, message: Option<&str>) -> Result<()> {
    let now = now_rfc3339();
    let previous_success = read_run_record(path)?.and_then(|record| record.last_success_at);
    let record = ScheduleRunRecord {
        last_run_at: now.clone(),
        last_result: result,
        last_message: message.map(str::to_string),
        last_success_at: if result == ScheduleRunResult::Succeeded {
            Some(now)
        } else {
            previous_success
        },
    };
    fs::write(path, serde_json::to_string_pretty(&record)?)
        .with_context(|| format!("failed to write {}", path.display()))
}

fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

enum LockOutcome {
    Acquired {
        file: fs::File,
        /// Description of the stale lock that was removed to take the lock, if any.
        replaced: Option<String>,
    },
    Held(String),
}

fn acquire_lock(path: &Path, holder_is_running: &dyn Fn(u32) -> bool) -> Result<LockOutcome> {
    if let Some(file) = try_create_lock(path)? {
        return Ok(LockOutcome::Acquired {
            file,
            replaced: None,
        });
    }
    match inspect_lock(path, holder_is_running)? {
        // The holder finished between our create attempt and the inspection.
        None => {}
        Some((holder, false)) => return Ok(LockOutcome::Held(holder)),
        Some((holder, true)) => {
            remove_if_exists(path)?;
            return Ok(match try_create_lock(path)? {
                Some(file) => LockOutcome::Acquired {
                    file,
                    replaced: Some(holder),
                },
                // Another run took the lock over first.
                None => LockOutcome::Held("another run took over a stale lock".to_string()),
            });
        }
    }
    Ok(match try_create_lock(path)? {
        Some(file) => LockOutcome::Acquired {
            file,
            replaced: None,
        },
        None => LockOutcome::Held("lock re-created by another run".to_string()),
    })
}

fn try_create_lock(path: &Path) -> Result<Option<fs::File>> {
    match OpenOptions::new().write(true).create_new(true).open(path) {
        Ok(mut file) => {
            writeln!(file, "pid={}", std::process::id())?;
            Ok(Some(file))
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(None),
        Err(err) => Err(err).with_context(|| format!("failed to create {}", path.display())),
    }
}

/// Returns `None` when no lock file exists, otherwise a description of the holder and whether
/// the lock is stale (its process is gone, or it has no readable pid and is old).
fn inspect_lock(
    path: &Path,
    holder_is_running: &dyn Fn(u32) -> bool,
) -> Result<Option<(String, bool)>> {
    let contents = match fs::read_to_string(path) {
        Ok(contents) => contents,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to read {}", path.display()));
        }
    };
    if let Some(pid) = parse_lock_pid(&contents) {
        return Ok(Some((format!("pid {pid}"), !holder_is_running(pid))));
    }
    let age = fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| modified.elapsed().ok());
    let stale = age.is_some_and(|age| age > UNREADABLE_LOCK_MAX_AGE);
    Ok(Some(("unknown pid".to_string(), stale)))
}

fn parse_lock_pid(contents: &str) -> Option<u32> {
    contents
        .lines()
        .find_map(|line| line.trim().strip_prefix("pid="))
        .and_then(|pid| pid.trim().parse().ok())
}

/// True when `pid` is a live process that could be a Paceflow scheduled run. A pid that is gone,
/// or that was reused by an unrelated program, means the lock was left behind by a run that died.
/// If the process table cannot be queried, assume the holder is alive so two syncs never overlap.
fn lock_holder_is_running(pid: u32) -> bool {
    if pid == std::process::id() {
        return true;
    }
    match process_name(pid) {
        Ok(Some(name)) => name.to_ascii_lowercase().contains("paceflow"),
        Ok(None) => false,
        Err(_) => true,
    }
}

#[cfg(unix)]
fn process_name(pid: u32) -> Result<Option<String>> {
    let output = Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "comm="])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .context("failed to run ps")?;
    let name = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !output.status.success() || name.is_empty() {
        return Ok(None);
    }
    Ok(Some(name))
}

#[cfg(windows)]
fn process_name(pid: u32) -> Result<Option<String>> {
    let output = Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/FO", "CSV", "/NH"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .context("failed to run tasklist")?;
    if !output.status.success() {
        bail!("tasklist failed with {}", output.status);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let pid_field = format!("\"{pid}\"");
    Ok(stdout
        .lines()
        .find(|line| line.contains(&pid_field))
        .and_then(|line| line.split(',').next())
        .map(|name| name.trim_matches('"').to_string()))
}

#[cfg(not(any(unix, windows)))]
fn process_name(_pid: u32) -> Result<Option<String>> {
    bail!("process lookup is not supported on this platform")
}

fn append_log(path: &Path, message: &str) -> Result<()> {
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    writeln!(file, "[{}] {message}", now_rfc3339())?;
    Ok(())
}

/// Runs one step of a scheduled pass. From a terminal (`paceflow sync schedule
/// run` by hand) the output goes straight to the screen. Otherwise (launchd,
/// systemd, cron, Task Scheduler, an agent's shell) it is passed through and
/// also copied to the schedule log, one timestamped line at a time, so the log
/// shows when each step said what.
fn run_paceflow_command<const N: usize>(step: &str, args: [&str; N]) -> Result<()> {
    use std::io::IsTerminal;
    let exe = env::current_exe().context("failed to locate current paceflow executable")?;
    let mut command = Command::new(exe);
    command.args(args).stdin(Stdio::null());
    let status = if std::io::stdout().is_terminal() {
        command
            .status()
            .context("failed to run paceflow scheduled command")?
    } else {
        let log_path = ScheduleRuntimePaths::new()?.log_path;
        run_with_timestamped_log(command, step, &log_path)?
    };
    if !status.success() {
        bail!("paceflow {step} failed with {status}");
    }
    Ok(())
}

fn run_with_timestamped_log(
    mut command: Command,
    step: &str,
    log_path: &Path,
) -> Result<std::process::ExitStatus> {
    use std::io::{BufRead, BufReader};
    use std::sync::{Arc, Mutex};

    let log = Arc::new(Mutex::new(
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_path)?,
    ));
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("failed to run paceflow scheduled command")?;
    // Each line goes to the log with a timestamp and also, unchanged, to this
    // process's stdout or stderr, so a caller (an agent, a test, launchd's
    // out/err files) still sees the step's own output.
    let readers: Vec<(Box<dyn std::io::Read + Send>, String, bool)> = [
        child.stdout.take().map(|out| {
            (
                Box::new(out) as Box<dyn std::io::Read + Send>,
                step.to_string(),
                false,
            )
        }),
        child.stderr.take().map(|err| {
            (
                Box::new(err) as Box<dyn std::io::Read + Send>,
                format!("{step} stderr"),
                true,
            )
        }),
    ]
    .into_iter()
    .flatten()
    .collect();
    let threads: Vec<_> = readers
        .into_iter()
        .map(|(reader, tag, is_stderr)| {
            let log = Arc::clone(&log);
            std::thread::spawn(move || {
                let mut reader = BufReader::new(reader);
                let mut line = Vec::new();
                while reader.read_until(b'\n', &mut line).unwrap_or(0) > 0 {
                    if is_stderr {
                        let _ = std::io::stderr().write_all(&line);
                    } else {
                        let _ = std::io::stdout().write_all(&line);
                    }
                    let text = String::from_utf8_lossy(&line);
                    let text = text.trim_end_matches(['\r', '\n']);
                    if !text.trim().is_empty()
                        && let Ok(mut file) = log.lock()
                    {
                        let _ = writeln!(file, "[{}] [{tag}] {text}", now_rfc3339());
                    }
                    line.clear();
                }
            })
        })
        .collect();
    let status = child.wait()?;
    for thread in threads {
        let _ = thread.join();
    }
    Ok(status)
}

fn paceflow_home_dir() -> Result<PathBuf> {
    env::var_os("PACEFLOW_HOME")
        .map(PathBuf::from)
        .or_else(dirs::home_dir)
        .ok_or_else(|| anyhow!("Home directory not found"))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn systemd_user_available() -> bool {
    Command::new("systemctl")
        .args(["--user", "is-system-running"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok()
}

#[cfg(target_os = "macos")]
#[derive(Debug)]
struct LaunchdBackend {
    home: PathBuf,
}

#[cfg(target_os = "macos")]
impl LaunchdBackend {
    fn new(home: PathBuf) -> Self {
        Self { home }
    }

    fn plist_path(&self) -> PathBuf {
        self.home
            .join("Library/LaunchAgents")
            .join(format!("{MACOS_LABEL}.plist"))
    }
}

#[cfg(target_os = "macos")]
impl ScheduleBackend for LaunchdBackend {
    fn kind(&self) -> ScheduleBackendKind {
        ScheduleBackendKind::MacOsLaunchd
    }

    fn state(&self) -> Result<ScheduleState> {
        read_managed_file_state(&self.plist_path(), parse_launchd_definition)
    }

    fn install(&mut self, expected: &ScheduleDefinition) -> Result<()> {
        let path = self.plist_path();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        // Unload any previous registration before rewriting the file. We don't care if this fails
        // (e.g. the agent was never loaded, or `launchctl unload` returns a spurious error 5 on
        // modern macOS) — the subsequent load is what actually matters. Silence stderr/stdout so
        // diagnostic warnings don't surface to the user.
        let _ = Command::new("launchctl")
            .arg("unload")
            .arg(&path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        fs::write(&path, launchd_plist(expected))?;
        let status = Command::new("launchctl")
            .arg("load")
            .arg(&path)
            .status()
            .context("failed to run launchctl load")?;
        if !status.success() {
            bail!("launchctl load failed for {}", path.display());
        }
        Ok(())
    }

    fn uninstall(&mut self) -> Result<()> {
        let path = self.plist_path();
        let _ = Command::new("launchctl")
            .arg("unload")
            .arg(&path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        remove_if_exists(&path)
    }

    fn start_now(&mut self, _expected: &ScheduleDefinition) -> Result<()> {
        // The plist sets RunAtLoad, so the `launchctl load` in `install` already
        // started the first run.
        Ok(())
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
#[derive(Debug)]
struct SystemdBackend {
    home: PathBuf,
}

#[cfg(all(unix, not(target_os = "macos")))]
impl SystemdBackend {
    fn new(home: PathBuf) -> Self {
        Self { home }
    }

    fn unit_dir(&self) -> PathBuf {
        self.home.join(".config/systemd/user")
    }

    fn service_path(&self) -> PathBuf {
        self.unit_dir().join(LINUX_SYSTEMD_SERVICE)
    }

    fn timer_path(&self) -> PathBuf {
        self.unit_dir().join(LINUX_SYSTEMD_TIMER)
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
impl ScheduleBackend for SystemdBackend {
    fn kind(&self) -> ScheduleBackendKind {
        ScheduleBackendKind::LinuxSystemd
    }

    fn state(&self) -> Result<ScheduleState> {
        let service_state =
            read_managed_file_state(&self.service_path(), parse_systemd_definition)?;
        let timer_state = read_managed_file_state(&self.timer_path(), |_| ScheduleDefinition {
            backend: ScheduleBackendKind::LinuxSystemd,
            exe: PathBuf::from("(timer)"),
            args: Vec::new(),
            interval_seconds: SCHEDULE_INTERVAL_SECONDS,
        })?;
        match (service_state, timer_state) {
            (ScheduleState::Missing, ScheduleState::Missing) => Ok(ScheduleState::Missing),
            (ScheduleState::NonPaceflowArtifact, _) | (_, ScheduleState::NonPaceflowArtifact) => {
                Ok(ScheduleState::NonPaceflowArtifact)
            }
            (ScheduleState::Installed(service), ScheduleState::Installed(_)) => {
                Ok(ScheduleState::Installed(service))
            }
            _ => Ok(ScheduleState::Installed(ScheduleDefinition {
                backend: ScheduleBackendKind::LinuxSystemd,
                exe: PathBuf::from("stale"),
                args: Vec::new(),
                interval_seconds: 0,
            })),
        }
    }

    fn install(&mut self, expected: &ScheduleDefinition) -> Result<()> {
        fs::create_dir_all(self.unit_dir())?;
        fs::write(self.service_path(), systemd_service(expected))?;
        fs::write(self.timer_path(), systemd_timer(expected))?;
        run_systemctl(["daemon-reload"])?;
        run_systemctl(["enable", "--now", LINUX_SYSTEMD_TIMER])?;
        Ok(())
    }

    fn uninstall(&mut self) -> Result<()> {
        let _ = run_systemctl(["disable", "--now", LINUX_SYSTEMD_TIMER]);
        remove_if_exists(&self.service_path())?;
        remove_if_exists(&self.timer_path())?;
        let _ = run_systemctl(["daemon-reload"]);
        Ok(())
    }

    fn start_now(&mut self, _expected: &ScheduleDefinition) -> Result<()> {
        run_systemctl(["start", "--no-block", LINUX_SYSTEMD_SERVICE])
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
#[derive(Debug)]
struct CronBackend;

#[cfg(all(unix, not(target_os = "macos")))]
impl CronBackend {
    fn new() -> Self {
        Self
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
impl ScheduleBackend for CronBackend {
    fn kind(&self) -> ScheduleBackendKind {
        ScheduleBackendKind::LinuxCron
    }

    fn state(&self) -> Result<ScheduleState> {
        let crontab = read_crontab().unwrap_or_default();
        if !crontab.contains(LINUX_CRON_MARKER) {
            return Ok(ScheduleState::Missing);
        }
        Ok(ScheduleState::Installed(parse_cron_definition(&crontab)))
    }

    fn install(&mut self, expected: &ScheduleDefinition) -> Result<()> {
        let crontab = read_crontab().unwrap_or_default();
        let cleaned = remove_managed_cron_block(&crontab);
        let next = format!(
            "{}{}\n{}\n0 */6 * * * {}\n{}\n",
            cleaned,
            if cleaned.trim().is_empty() { "" } else { "\n" },
            LINUX_CRON_MARKER,
            shell_quote_command(expected),
            LINUX_CRON_MARKER
        );
        write_crontab(&next)
    }

    fn uninstall(&mut self) -> Result<()> {
        let crontab = read_crontab().unwrap_or_default();
        write_crontab(&remove_managed_cron_block(&crontab))
    }

    fn start_now(&mut self, expected: &ScheduleDefinition) -> Result<()> {
        // cron has no "run now"; start the same command detached. The schedule
        // lock keeps it from overlapping a cron-started run.
        Command::new(&expected.exe)
            .args(&expected.args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("failed to start paceflow sync schedule run")?;
        Ok(())
    }
}

#[cfg(target_os = "windows")]
#[derive(Debug)]
struct WindowsTaskBackend;

#[cfg(target_os = "windows")]
impl WindowsTaskBackend {
    fn new() -> Self {
        Self
    }
}

#[cfg(target_os = "windows")]
impl ScheduleBackend for WindowsTaskBackend {
    fn kind(&self) -> ScheduleBackendKind {
        ScheduleBackendKind::WindowsTaskScheduler
    }

    fn state(&self) -> Result<ScheduleState> {
        let output = Command::new("schtasks")
            .args(["/Query", "/TN", WINDOWS_TASK_NAME, "/XML"])
            .output();
        let Ok(output) = output else {
            return Ok(ScheduleState::Missing);
        };
        if !output.status.success() {
            return Ok(ScheduleState::Missing);
        }
        // schtasks /Query /XML emits UTF-16 LE with a BOM; fall back to a lossy UTF-8
        // decode for robustness against other output paths.
        let xml = decode_schtasks_xml(&output.stdout);
        if !xml.contains("PACEFLOW_MANAGED_SYNC_SCHEDULE") {
            return Ok(ScheduleState::NonPaceflowArtifact);
        }
        Ok(ScheduleState::Installed(parse_windows_task_definition(
            &xml,
        )))
    }

    fn install(&mut self, expected: &ScheduleDefinition) -> Result<()> {
        let vbs_path = windows_vbs_path()?;
        if let Some(parent) = vbs_path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create directory {}", parent.display()))?;
        }
        fs::write(&vbs_path, render_paceflow_sync_vbs(expected))
            .with_context(|| format!("failed to write {}", vbs_path.display()))?;

        let xml_path = env::temp_dir().join("paceflow-sync-task.xml");
        // schtasks /Create /XML rejects UTF-8 bytes whose prolog declares any encoding
        // (it expects UTF-16 LE with a BOM and bails with
        // "(1,40)::ERROR: unable to switch the encoding" otherwise).
        fs::write(&xml_path, windows_task_xml_bytes(expected, &vbs_path))?;
        let status = Command::new("schtasks")
            .args([
                "/Create",
                "/F",
                "/TN",
                WINDOWS_TASK_NAME,
                "/XML",
                &xml_path.to_string_lossy(),
            ])
            .status()
            .context("failed to run schtasks /Create")?;
        let _ = fs::remove_file(xml_path);
        if !status.success() {
            bail!("schtasks /Create failed");
        }
        Ok(())
    }

    fn uninstall(&mut self) -> Result<()> {
        let status = Command::new("schtasks")
            .args(["/Delete", "/F", "/TN", WINDOWS_TASK_NAME])
            .status()
            .context("failed to run schtasks /Delete")?;
        if !status.success() {
            bail!("schtasks /Delete failed");
        }
        if let Ok(vbs_path) = windows_vbs_path() {
            let _ = fs::remove_file(vbs_path);
        }
        Ok(())
    }

    fn start_now(&mut self, _expected: &ScheduleDefinition) -> Result<()> {
        let status = Command::new("schtasks")
            .args(["/Run", "/TN", WINDOWS_TASK_NAME])
            .stdout(Stdio::null())
            .status()
            .context("failed to run schtasks /Run")?;
        if !status.success() {
            bail!("schtasks /Run failed");
        }
        Ok(())
    }
}

#[cfg(any(target_os = "macos", all(unix, not(target_os = "macos"))))]
fn read_managed_file_state(
    path: &Path,
    parse: fn(&str) -> ScheduleDefinition,
) -> Result<ScheduleState> {
    let contents = match fs::read_to_string(path) {
        Ok(contents) => contents,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ScheduleState::Missing);
        }
        Err(err) => return Err(err.into()),
    };
    if !contents.contains("PACEFLOW_MANAGED_SYNC_SCHEDULE") {
        return Ok(ScheduleState::NonPaceflowArtifact);
    }
    Ok(ScheduleState::Installed(parse(&contents)))
}

#[cfg(target_os = "macos")]
fn parse_launchd_definition(contents: &str) -> ScheduleDefinition {
    let (exe, args) =
        split_exe_and_args(parse_launchd_program_arguments(contents).unwrap_or_default());
    // Plists written before RunAtLoad waited 6 hours for their first run. Report
    // them with no interval so `install` sees a stale definition and rewrites them.
    let interval_seconds = if contents.contains(LAUNCHD_RUN_AT_LOAD) {
        parse_launchd_start_interval(contents).unwrap_or(0)
    } else {
        0
    };
    ScheduleDefinition {
        backend: ScheduleBackendKind::MacOsLaunchd,
        exe,
        args,
        interval_seconds,
    }
}

#[cfg(target_os = "macos")]
fn parse_launchd_program_arguments(contents: &str) -> Option<Vec<String>> {
    use regex::Regex;
    let array_re = Regex::new(r"(?s)<array>(.*?)</array>").ok()?;
    let array_content = array_re.captures(contents)?.get(1)?.as_str();
    let string_re = Regex::new(r"<string>([^<]*)</string>").ok()?;
    Some(
        string_re
            .captures_iter(array_content)
            .map(|c| unescape_xml(&c[1]))
            .collect(),
    )
}

#[cfg(target_os = "macos")]
fn parse_launchd_start_interval(contents: &str) -> Option<u64> {
    use regex::Regex;
    let re = Regex::new(r"<key>StartInterval</key>\s*<integer>(\d+)</integer>").ok()?;
    re.captures(contents)?.get(1)?.as_str().parse().ok()
}

#[cfg(all(unix, not(target_os = "macos")))]
fn parse_systemd_definition(contents: &str) -> ScheduleDefinition {
    let exec_start = contents
        .lines()
        .find_map(|line| line.strip_prefix("ExecStart="))
        .unwrap_or_default();
    let (exe, args) = split_exe_and_args(shell_tokenize(exec_start));
    let interval_seconds = contents
        .lines()
        .find_map(|line| line.strip_prefix("# IntervalSeconds="))
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(0);
    ScheduleDefinition {
        backend: ScheduleBackendKind::LinuxSystemd,
        exe,
        args,
        interval_seconds,
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn parse_cron_definition(crontab: &str) -> ScheduleDefinition {
    let mut inside_managed_block = false;
    let mut command_line: Option<&str> = None;
    let mut six_hour_marker_found = false;
    for line in crontab.lines() {
        if line.trim() == LINUX_CRON_MARKER {
            inside_managed_block = !inside_managed_block;
            continue;
        }
        if !inside_managed_block {
            continue;
        }
        let trimmed = line.trim_start();
        if let Some(rest) = trimmed.strip_prefix("0 */6 * * *") {
            six_hour_marker_found = true;
            command_line = Some(rest.trim_start());
            break;
        }
    }
    let (exe, args) = split_exe_and_args(shell_tokenize(command_line.unwrap_or_default()));
    ScheduleDefinition {
        backend: ScheduleBackendKind::LinuxCron,
        exe,
        args,
        interval_seconds: if six_hour_marker_found {
            SCHEDULE_INTERVAL_SECONDS
        } else {
            0
        },
    }
}

#[cfg(any(target_os = "windows", test))]
fn parse_windows_task_definition(xml: &str) -> ScheduleDefinition {
    use regex::Regex;
    let command = Regex::new(r"(?s)<Command>(.*?)</Command>")
        .ok()
        .and_then(|re| re.captures(xml))
        .and_then(|caps| caps.get(1))
        .map(|m| unescape_xml(m.as_str()))
        .unwrap_or_default();
    let arguments = Regex::new(r"(?s)<Arguments>(.*?)</Arguments>")
        .ok()
        .and_then(|re| re.captures(xml))
        .and_then(|caps| caps.get(1))
        .map(|m| unescape_xml(m.as_str()))
        .unwrap_or_default();
    let (exe, args) = if command.eq_ignore_ascii_case("wscript.exe") {
        parse_windows_wscript_action(&arguments, xml)
            .unwrap_or_else(|| (PathBuf::from("stale"), Vec::new()))
    } else {
        let args = if arguments.trim().is_empty() {
            Vec::new()
        } else {
            arguments
                .split_whitespace()
                .map(|s| s.to_string())
                .collect()
        };
        (
            if command.is_empty() {
                PathBuf::from("stale")
            } else {
                PathBuf::from(command)
            },
            args,
        )
    };
    let interval_seconds = if xml.contains("<Interval>PT6H</Interval>") {
        SCHEDULE_INTERVAL_SECONDS
    } else {
        0
    };
    ScheduleDefinition {
        backend: ScheduleBackendKind::WindowsTaskScheduler,
        exe,
        args,
        interval_seconds,
    }
}

#[cfg(any(target_os = "windows", test))]
fn parse_windows_wscript_action(arguments: &str, xml: &str) -> Option<(PathBuf, Vec<String>)> {
    if let Some(vbs_path) = parse_double_quoted_path(arguments)
        && let Ok(vbs) = fs::read_to_string(&vbs_path)
        && vbs.contains("PACEFLOW_MANAGED_SYNC_SCHEDULE")
        && let Some(parsed) = parse_paceflow_sync_vbs(&vbs)
    {
        return Some(parsed);
    }
    parse_managed_xml_comment(xml)
}

#[cfg(any(target_os = "windows", test))]
fn parse_double_quoted_path(arguments: &str) -> Option<PathBuf> {
    let trimmed = arguments.trim();
    if trimmed.is_empty() {
        return None;
    }
    let inner = if let Some(stripped) = trimmed.strip_prefix('"').and_then(|s| s.strip_suffix('"'))
    {
        stripped.to_string()
    } else {
        trimmed.to_string()
    };
    Some(PathBuf::from(inner))
}

#[cfg(any(target_os = "windows", test))]
fn parse_paceflow_sync_vbs(vbs: &str) -> Option<(PathBuf, Vec<String>)> {
    let run_line = vbs
        .lines()
        .find(|line| line.trim_start().starts_with("sh.Run"))?;
    let body = run_line.trim_start().strip_prefix("sh.Run")?.trim_start();
    let literal = extract_first_vbs_string_literal(body)?;
    let tokens = tokenize_windows_command_line(&literal);
    let mut iter = tokens.into_iter();
    let exe = PathBuf::from(iter.next()?);
    Some((exe, iter.collect()))
}

#[cfg(any(target_os = "windows", test))]
fn extract_first_vbs_string_literal(input: &str) -> Option<String> {
    let mut chars = input.chars().peekable();
    if chars.next()? != '"' {
        return None;
    }
    let mut out = String::new();
    while let Some(c) = chars.next() {
        if c == '"' {
            if chars.peek() == Some(&'"') {
                chars.next();
                out.push('"');
            } else {
                return Some(out);
            }
        } else {
            out.push(c);
        }
    }
    None
}

#[cfg(any(target_os = "windows", test))]
fn parse_managed_xml_comment(xml: &str) -> Option<(PathBuf, Vec<String>)> {
    use regex::Regex;
    let re = Regex::new(r"<!--\s*(.+?)\s+every\s+\d+\s+seconds\s*-->").ok()?;
    let captured = re.captures(xml)?.get(1)?.as_str().trim().to_string();
    let tokens = tokenize_quoted_command_line(&captured);
    let mut iter = tokens.into_iter();
    let exe = PathBuf::from(iter.next()?);
    Some((exe, iter.collect()))
}

#[cfg(any(target_os = "windows", test))]
fn tokenize_windows_command_line(input: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_double = false;
    let mut started = false;
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if in_double {
            if c == '\\' && chars.peek() == Some(&'"') {
                chars.next();
                current.push('"');
            } else if c == '"' {
                in_double = false;
            } else {
                current.push(c);
            }
        } else if c == '"' {
            in_double = true;
            started = true;
        } else if c.is_whitespace() {
            if started {
                tokens.push(std::mem::take(&mut current));
                started = false;
            }
        } else {
            current.push(c);
            started = true;
        }
    }
    if started {
        tokens.push(current);
    }
    tokens
}

#[cfg(any(target_os = "windows", test))]
fn tokenize_quoted_command_line(input: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut started = false;
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if let Some(q) = quote {
            if q == '\'' && c == '\'' {
                let mut lookahead = chars.clone();
                if lookahead.next() == Some('\\')
                    && lookahead.next() == Some('\'')
                    && lookahead.next() == Some('\'')
                {
                    chars.next();
                    chars.next();
                    chars.next();
                    current.push('\'');
                    continue;
                }
                quote = None;
            } else if q == '"' && c == '\\' && chars.peek() == Some(&'"') {
                chars.next();
                current.push('"');
            } else if q == '"' && c == '"' {
                quote = None;
            } else {
                current.push(c);
            }
        } else if c == '\'' || c == '"' {
            quote = Some(c);
            started = true;
        } else if c.is_whitespace() {
            if started {
                tokens.push(std::mem::take(&mut current));
                started = false;
            }
        } else {
            current.push(c);
            started = true;
        }
    }
    if started {
        tokens.push(current);
    }
    tokens
}

#[cfg(any(target_os = "macos", target_os = "windows", test))]
fn unescape_xml(value: &str) -> String {
    value
        .replace("&apos;", "'")
        .replace("&quot;", "\"")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}

#[cfg(any(target_os = "macos", all(unix, not(target_os = "macos"))))]
fn split_exe_and_args(mut tokens: Vec<String>) -> (PathBuf, Vec<String>) {
    if tokens.is_empty() {
        return (PathBuf::from("stale"), Vec::new());
    }
    let exe = PathBuf::from(tokens.remove(0));
    (exe, tokens)
}

#[cfg(all(unix, not(target_os = "macos")))]
fn shell_tokenize(input: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_single = false;
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if in_single {
            if c == '\'' {
                let mut lookahead = chars.clone();
                if lookahead.next() == Some('\\')
                    && lookahead.next() == Some('\'')
                    && lookahead.next() == Some('\'')
                {
                    chars.next();
                    chars.next();
                    chars.next();
                    current.push('\'');
                } else {
                    in_single = false;
                }
            } else {
                current.push(c);
            }
        } else if c.is_whitespace() {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
        } else if c == '\'' {
            in_single = true;
        } else {
            current.push(c);
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

#[cfg(target_os = "macos")]
const LAUNCHD_RUN_AT_LOAD: &str = "<key>RunAtLoad</key><true/>";

#[cfg(target_os = "macos")]
fn launchd_plist(expected: &ScheduleDefinition) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN"
 "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
  <dict>
    <key>Label</key><string>{MACOS_LABEL}</string>
    <key>ProgramArguments</key>
    <array>
{}
    </array>
    <key>StartInterval</key><integer>{}</integer>
    {LAUNCHD_RUN_AT_LOAD}
    <key>StandardOutPath</key><string>{}/.paceflow/logs/sync-schedule.out.log</string>
    <key>StandardErrorPath</key><string>{}/.paceflow/logs/sync-schedule.err.log</string>
    <key>Comment</key><string>PACEFLOW_MANAGED_SYNC_SCHEDULE; {}</string>
  </dict>
</plist>
"#,
        render_launchd_args(expected),
        expected.interval_seconds,
        env::var("HOME").unwrap_or_else(|_| "$HOME".to_string()),
        env::var("HOME").unwrap_or_else(|_| "$HOME".to_string()),
        shell_quote_command(expected)
    )
}

#[cfg(all(unix, not(target_os = "macos")))]
fn systemd_service(expected: &ScheduleDefinition) -> String {
    format!(
        "[Unit]\nDescription=Paceflow periodic sync\n# PACEFLOW_MANAGED_SYNC_SCHEDULE\n# IntervalSeconds={}\n\n[Service]\nType=oneshot\nExecStart={}\n",
        expected.interval_seconds,
        shell_quote_command(expected)
    )
}

#[cfg(all(unix, not(target_os = "macos")))]
fn systemd_timer(_expected: &ScheduleDefinition) -> String {
    "[Unit]\nDescription=Run Paceflow periodic sync every 6 hours\n# PACEFLOW_MANAGED_SYNC_SCHEDULE\n\n[Timer]\nOnBootSec=5m\nOnUnitActiveSec=21600\nPersistent=true\n\n[Install]\nWantedBy=timers.target\n".to_string()
}

#[cfg(all(unix, not(target_os = "macos")))]
fn run_systemctl<const N: usize>(args: [&str; N]) -> Result<()> {
    let status = Command::new("systemctl")
        .arg("--user")
        .args(args)
        .status()
        .context("failed to run systemctl --user")?;
    if !status.success() {
        bail!("systemctl --user failed");
    }
    Ok(())
}

#[cfg(all(unix, not(target_os = "macos")))]
fn read_crontab() -> Result<String> {
    let output = Command::new("crontab").arg("-l").output()?;
    if !output.status.success() {
        return Ok(String::new());
    }
    Ok(String::from_utf8(output.stdout)?)
}

#[cfg(all(unix, not(target_os = "macos")))]
fn write_crontab(contents: &str) -> Result<()> {
    let mut child = Command::new("crontab")
        .arg("-")
        .stdin(Stdio::piped())
        .spawn()
        .context("failed to run crontab -")?;
    child
        .stdin
        .as_mut()
        .ok_or_else(|| anyhow!("failed to open crontab stdin"))?
        .write_all(contents.as_bytes())?;
    let status = child.wait()?;
    if !status.success() {
        bail!("crontab update failed");
    }
    Ok(())
}

#[cfg(all(unix, not(target_os = "macos")))]
fn remove_managed_cron_block(crontab: &str) -> String {
    let mut output = Vec::new();
    let mut in_managed_block = false;
    for line in crontab.lines() {
        if line.trim() == LINUX_CRON_MARKER {
            in_managed_block = !in_managed_block;
            continue;
        }
        if !in_managed_block {
            output.push(line);
        }
    }
    output.join("\n")
}

#[cfg(any(target_os = "windows", test))]
fn windows_vbs_path() -> Result<PathBuf> {
    Ok(paceflow_home_dir()?
        .join(".paceflow")
        .join("paceflow-sync.vbs"))
}

#[cfg(any(target_os = "windows", test))]
fn render_paceflow_sync_vbs(expected: &ScheduleDefinition) -> String {
    let runtime_command_line = build_windows_run_command_line(expected);
    let vbs_literal = vbs_string_literal(&runtime_command_line);
    format!(
        "' PACEFLOW_MANAGED_SYNC_SCHEDULE\r\nSet sh = CreateObject(\"WScript.Shell\")\r\nsh.Run {vbs_literal}, 0, True\r\n"
    )
}

#[cfg(any(target_os = "windows", test))]
fn build_windows_run_command_line(expected: &ScheduleDefinition) -> String {
    let exe = expected.exe.to_string_lossy().to_string();
    let mut parts = Vec::with_capacity(1 + expected.args.len());
    parts.push(double_quote_for_run(&exe));
    for arg in &expected.args {
        if arg.is_empty()
            || arg
                .chars()
                .any(|c| c.is_whitespace() || c == '"' || c == '\\')
        {
            parts.push(double_quote_for_run(arg));
        } else {
            parts.push(arg.clone());
        }
    }
    parts.join(" ")
}

#[cfg(any(target_os = "windows", test))]
fn double_quote_for_run(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\\\""))
}

#[cfg(any(target_os = "windows", test))]
fn vbs_string_literal(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

#[cfg(any(target_os = "windows", test))]
fn windows_task_xml(expected: &ScheduleDefinition, vbs_path: &Path) -> String {
    let arguments = format!("\"{}\"", vbs_path.to_string_lossy());
    format!(
        r#"<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.4" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>PACEFLOW_MANAGED_SYNC_SCHEDULE</Description>
  </RegistrationInfo>
  <Triggers>
    <CalendarTrigger>
      <StartBoundary>2026-01-01T00:00:00</StartBoundary>
      <Enabled>true</Enabled>
      <ScheduleByDay><DaysInterval>1</DaysInterval></ScheduleByDay>
      <Repetition>
        <Interval>PT6H</Interval>
        <StopAtDurationEnd>false</StopAtDurationEnd>
      </Repetition>
    </CalendarTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author"><LogonType>InteractiveToken</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <Enabled>true</Enabled>
  </Settings>
    <Actions Context="Author">
    <Exec>
      <Command>{}</Command>
      <Arguments>{}</Arguments>
    </Exec>
  </Actions>
  <!-- {} every {} seconds -->
</Task>
"#,
        escape_xml("wscript.exe"),
        escape_xml(&arguments),
        shell_quote_command(expected),
        expected.interval_seconds
    )
}

#[cfg(any(target_os = "windows", test))]
fn windows_task_xml_bytes(expected: &ScheduleDefinition, vbs_path: &Path) -> Vec<u8> {
    encode_utf16_le_with_bom(&windows_task_xml(expected, vbs_path))
}

#[cfg(any(target_os = "windows", test))]
fn encode_utf16_le_with_bom(s: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(2 + s.len() * 2);
    bytes.extend_from_slice(&[0xFF, 0xFE]);
    for unit in s.encode_utf16() {
        bytes.extend_from_slice(&unit.to_le_bytes());
    }
    bytes
}

#[cfg(any(target_os = "windows", test))]
fn decode_schtasks_xml(bytes: &[u8]) -> String {
    if bytes.len() >= 2 && bytes[0] == 0xFF && bytes[1] == 0xFE {
        let payload = &bytes[2..];
        // Drop a trailing odd byte rather than failing — schtasks output is always
        // an even number of bytes after the BOM in practice, but be defensive.
        let unit_count = payload.len() / 2;
        let units: Vec<u16> = (0..unit_count)
            .map(|i| u16::from_le_bytes([payload[i * 2], payload[i * 2 + 1]]))
            .collect();
        String::from_utf16_lossy(&units)
    } else {
        String::from_utf8_lossy(bytes).into_owned()
    }
}

#[cfg(target_os = "macos")]
fn render_launchd_args(expected: &ScheduleDefinition) -> String {
    std::iter::once(expected.exe.to_string_lossy().to_string())
        .chain(expected.args.iter().cloned())
        .map(|arg| format!("      <string>{}</string>", escape_xml(&arg)))
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(any(
    target_os = "macos",
    target_os = "windows",
    all(unix, not(target_os = "macos"))
))]
fn shell_quote_command(expected: &ScheduleDefinition) -> String {
    std::iter::once(expected.exe.to_string_lossy().to_string())
        .chain(expected.args.iter().cloned())
        .map(|part| shell_quote(&part))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(any(target_os = "macos", all(unix, not(target_os = "macos"))))]
fn shell_quote(value: &str) -> String {
    if !value.is_empty() && value.chars().all(is_shell_safe_char) {
        return value.to_string();
    }
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(any(target_os = "macos", all(unix, not(target_os = "macos"))))]
fn is_shell_safe_char(c: char) -> bool {
    matches!(
        c,
        'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.' | '/' | '+' | '=' | ':' | ',' | '@'
    )
}

#[cfg(target_os = "windows")]
fn shell_quote(value: &str) -> String {
    if !value.is_empty()
        && !value
            .chars()
            .any(|c| c.is_whitespace() || c == '"' || c == '\\')
    {
        return value.to_string();
    }
    format!("\"{}\"", value.replace('"', "\\\""))
}

#[cfg(any(target_os = "macos", target_os = "windows", test))]
fn escape_xml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn remove_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{ScopedEnvVar, lock_env};
    use std::fs;
    use tempfile::tempdir;

    #[derive(Debug)]
    struct FakeBackend {
        kind: ScheduleBackendKind,
        state: ScheduleState,
        installs: Vec<ScheduleDefinition>,
        uninstall_count: usize,
        start_count: usize,
        fail_start: bool,
    }

    #[cfg(unix)]
    fn fake_exe() -> PathBuf {
        PathBuf::from("/tmp/paceflow test/bin/paceflow")
    }

    impl FakeBackend {
        fn new(state: ScheduleState) -> Self {
            Self {
                kind: ScheduleBackendKind::LinuxSystemd,
                state,
                installs: Vec::new(),
                uninstall_count: 0,
                start_count: 0,
                fail_start: false,
            }
        }
    }

    impl ScheduleBackend for FakeBackend {
        fn kind(&self) -> ScheduleBackendKind {
            self.kind
        }

        fn state(&self) -> Result<ScheduleState> {
            Ok(self.state.clone())
        }

        fn install(&mut self, expected: &ScheduleDefinition) -> Result<()> {
            self.state = ScheduleState::Installed(expected.clone());
            self.installs.push(expected.clone());
            Ok(())
        }

        fn uninstall(&mut self) -> Result<()> {
            self.state = ScheduleState::Missing;
            self.uninstall_count += 1;
            Ok(())
        }

        fn start_now(&mut self, _expected: &ScheduleDefinition) -> Result<()> {
            self.start_count += 1;
            if self.fail_start {
                bail!("start refused");
            }
            Ok(())
        }
    }

    #[test]
    fn install_missing_schedule_writes_expected_six_hour_command() -> Result<()> {
        let mut backend = FakeBackend::new(ScheduleState::Missing);

        let outcome = install_or_update_schedule(&mut backend)?;

        assert_eq!(outcome, ScheduleInstallOutcome::Installed);
        assert_eq!(
            backend.installs,
            vec![expected_definition(ScheduleBackendKind::LinuxSystemd)?]
        );
        assert_eq!(
            backend.start_count, 1,
            "first run starts right after install"
        );
        Ok(())
    }

    #[test]
    fn failed_first_run_kickoff_does_not_fail_the_install() -> Result<()> {
        let mut backend = FakeBackend::new(ScheduleState::Missing);
        backend.fail_start = true;

        let outcome = install_or_update_schedule(&mut backend)?;

        assert_eq!(outcome, ScheduleInstallOutcome::Installed);
        assert_eq!(backend.installs.len(), 1);
        assert_eq!(backend.start_count, 1);
        Ok(())
    }

    #[test]
    fn install_matching_schedule_is_noop() -> Result<()> {
        let expected = expected_definition(ScheduleBackendKind::LinuxSystemd)?;
        let mut backend = FakeBackend::new(ScheduleState::Installed(expected));

        let outcome = install_or_update_schedule(&mut backend)?;

        assert_eq!(outcome, ScheduleInstallOutcome::AlreadyInstalled);
        assert!(backend.installs.is_empty());
        assert_eq!(
            backend.start_count, 0,
            "a repeat install does not start a run"
        );
        Ok(())
    }

    #[test]
    fn install_stale_managed_schedule_updates_to_expected_definition() -> Result<()> {
        let mut stale = expected_definition(ScheduleBackendKind::LinuxSystemd)?;
        stale.interval_seconds = 60;
        let mut backend = FakeBackend::new(ScheduleState::Installed(stale));

        let outcome = install_or_update_schedule(&mut backend)?;

        assert_eq!(outcome, ScheduleInstallOutcome::Updated);
        assert_eq!(backend.installs, vec![expected_definition(backend.kind)?]);
        assert_eq!(backend.start_count, 1);
        Ok(())
    }

    #[test]
    fn install_refuses_non_paceflow_artifact() {
        let mut backend = FakeBackend::new(ScheduleState::NonPaceflowArtifact);

        let err = install_or_update_schedule(&mut backend).expect_err("should refuse");

        assert!(err.to_string().contains("non-Paceflow"));
        assert!(backend.installs.is_empty());
    }

    #[test]
    fn uninstall_removes_only_installed_paceflow_schedule() -> Result<()> {
        let expected = expected_definition(ScheduleBackendKind::LinuxSystemd)?;
        let mut backend = FakeBackend::new(ScheduleState::Installed(expected));

        assert!(uninstall_schedule(&mut backend)?);
        assert_eq!(backend.uninstall_count, 1);
        assert_eq!(backend.state, ScheduleState::Missing);
        Ok(())
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn launchd_plist_uses_absolute_executable_in_program_arguments() {
        let definition =
            expected_definition_with_exe(ScheduleBackendKind::MacOsLaunchd, fake_exe());

        let plist = launchd_plist(&definition);

        assert!(plist.contains("<string>/tmp/paceflow test/bin/paceflow</string>"));
        assert!(plist.contains("<string>sync</string>"));
        assert!(plist.contains("<string>schedule</string>"));
        assert!(plist.contains("<string>run</string>"));
        assert!(plist.contains("21600"));
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    #[test]
    fn systemd_service_quotes_absolute_executable_path() {
        let definition =
            expected_definition_with_exe(ScheduleBackendKind::LinuxSystemd, fake_exe());

        let service = systemd_service(&definition);

        assert!(service.contains("ExecStart='/tmp/paceflow test/bin/paceflow' sync schedule run"));
    }

    #[cfg(any(target_os = "windows", test))]
    #[test]
    fn windows_task_xml_runs_paceflow_through_wscript_vbs_wrapper() {
        let definition = expected_definition_with_exe(
            ScheduleBackendKind::WindowsTaskScheduler,
            PathBuf::from(r"C:\Program Files\Paceflow\paceflow.exe"),
        );
        let vbs_path = PathBuf::from(r"C:\Users\test\.paceflow\paceflow-sync.vbs");

        let xml = windows_task_xml(&definition, &vbs_path);

        assert!(xml.contains("<Command>wscript.exe</Command>"));
        assert!(xml.contains("paceflow-sync.vbs"));
        assert!(
            xml.contains("&quot;C:\\Users\\test\\.paceflow\\paceflow-sync.vbs&quot;"),
            "expected double-quoted .vbs path in escaped arguments: {xml}"
        );
        assert!(!xml.contains("powershell.exe"));
        assert!(!xml.contains("Start-Process"));
    }

    #[cfg(any(target_os = "windows", test))]
    #[test]
    fn windows_vbs_payload_runs_paceflow_hidden_and_waits() {
        let definition = expected_definition_with_exe(
            ScheduleBackendKind::WindowsTaskScheduler,
            PathBuf::from(r"C:\Program Files\Paceflow\paceflow.exe"),
        );

        let vbs = render_paceflow_sync_vbs(&definition);

        assert!(vbs.contains("PACEFLOW_MANAGED_SYNC_SCHEDULE"));
        assert!(vbs.contains("CreateObject(\"WScript.Shell\")"));
        assert!(vbs.contains("sh.Run "));
        assert!(
            vbs.contains(", 0, True"),
            "expected hidden + waited Run call: {vbs}"
        );
        assert!(
            vbs.contains("\"\"C:\\Program Files\\Paceflow\\paceflow.exe\"\""),
            "expected double-doubled exe path in VBS literal: {vbs}"
        );
        assert!(vbs.contains("sync"));
        assert!(vbs.contains("schedule"));
        assert!(vbs.contains("run"));

        let parsed = parse_paceflow_sync_vbs(&vbs).expect("vbs should round-trip");
        assert_eq!(
            parsed.0,
            PathBuf::from(r"C:\Program Files\Paceflow\paceflow.exe")
        );
        assert_eq!(parsed.1, vec!["sync", "schedule", "run"]);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn parse_launchd_definition_round_trips_through_rendered_plist() {
        let original = expected_definition_with_exe(ScheduleBackendKind::MacOsLaunchd, fake_exe());

        let plist = launchd_plist(&original);
        let parsed = parse_launchd_definition(&plist);

        assert_eq!(parsed, original);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn launchd_plist_runs_at_load_and_older_plists_count_as_stale() {
        let expected = expected_definition_with_exe(ScheduleBackendKind::MacOsLaunchd, fake_exe());
        let plist = launchd_plist(&expected);
        assert!(plist.contains("<key>RunAtLoad</key><true/>"));

        let without_run_at_load = plist.replace(LAUNCHD_RUN_AT_LOAD, "");
        assert_ne!(parse_launchd_definition(&without_run_at_load), expected);
    }

    #[cfg(unix)]
    #[test]
    fn scheduled_step_output_goes_to_the_log_with_timestamps() -> Result<()> {
        let tempdir = tempdir()?;
        let log_path = tempdir.path().join("sync-schedule.log");
        let mut command = Command::new("sh");
        command.args([
            "-c",
            "echo 'Stage: Sessions'; echo 'pricing: offline' >&2; exit 3",
        ]);

        let status = run_with_timestamped_log(command, "ingest", &log_path)?;

        assert_eq!(status.code(), Some(3));
        let log = fs::read_to_string(&log_path)?;
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 2, "{log}");
        for line in &lines {
            let stamp = line
                .strip_prefix('[')
                .and_then(|rest| rest.split_once(']'))
                .map(|(stamp, _)| stamp)
                .expect("timestamp prefix");
            chrono::DateTime::parse_from_rfc3339(stamp).expect("RFC 3339 timestamp");
        }
        assert!(log.contains("[ingest] Stage: Sessions"));
        assert!(log.contains("[ingest stderr] pricing: offline"));
        Ok(())
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn parse_launchd_definition_detects_stale_exe_so_install_can_update() {
        let stale = expected_definition_with_exe(
            ScheduleBackendKind::MacOsLaunchd,
            PathBuf::from("/old/paceflow/target/debug/paceflow"),
        );
        let plist = launchd_plist(&stale);

        let parsed = parse_launchd_definition(&plist);

        assert_eq!(
            parsed.exe,
            PathBuf::from("/old/paceflow/target/debug/paceflow")
        );
        let fresh = expected_definition_with_exe(
            ScheduleBackendKind::MacOsLaunchd,
            PathBuf::from("/Users/me/.cargo/bin/paceflow"),
        );
        assert_ne!(parsed, fresh);
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    #[test]
    fn parse_systemd_definition_round_trips_through_rendered_service() {
        let original = expected_definition_with_exe(ScheduleBackendKind::LinuxSystemd, fake_exe());

        let service = systemd_service(&original);
        let parsed = parse_systemd_definition(&service);

        assert_eq!(parsed, original);
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    #[test]
    fn parse_systemd_definition_detects_stale_exe_so_install_can_update() {
        let stale = expected_definition_with_exe(
            ScheduleBackendKind::LinuxSystemd,
            PathBuf::from("/old/paceflow/target/debug/paceflow"),
        );
        let service = systemd_service(&stale);

        let parsed = parse_systemd_definition(&service);

        assert_eq!(
            parsed.exe,
            PathBuf::from("/old/paceflow/target/debug/paceflow")
        );
        let fresh = expected_definition_with_exe(
            ScheduleBackendKind::LinuxSystemd,
            PathBuf::from("/home/me/.cargo/bin/paceflow"),
        );
        assert_ne!(parsed, fresh);
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    #[test]
    fn shell_tokenize_handles_quoted_paths_and_bare_args() {
        let tokens = shell_tokenize("'/tmp/paceflow test/bin/paceflow' sync schedule run");
        assert_eq!(
            tokens,
            vec![
                "/tmp/paceflow test/bin/paceflow".to_string(),
                "sync".to_string(),
                "schedule".to_string(),
                "run".to_string(),
            ]
        );
    }

    #[cfg(any(target_os = "windows", test))]
    #[test]
    fn windows_task_xml_bytes_are_utf16_le_with_bom() {
        let definition = expected_definition_with_exe(
            ScheduleBackendKind::WindowsTaskScheduler,
            PathBuf::from(r"C:\Program Files\Paceflow\paceflow.exe"),
        );
        let vbs_path = PathBuf::from(r"C:\Users\test\.paceflow\paceflow-sync.vbs");

        let bytes = windows_task_xml_bytes(&definition, &vbs_path);

        assert!(
            bytes.starts_with(&[0xFF, 0xFE]),
            "expected UTF-16 LE BOM, got {:?}",
            bytes.get(..2)
        );
        assert!(
            (bytes.len() - 2).is_multiple_of(2),
            "UTF-16 payload must be an even number of bytes"
        );

        let payload = &bytes[2..];
        let units: Vec<u16> = (0..payload.len() / 2)
            .map(|i| u16::from_le_bytes([payload[2 * i], payload[2 * i + 1]]))
            .collect();
        let decoded = String::from_utf16(&units).expect("payload should be valid UTF-16");

        assert!(
            decoded.starts_with(r#"<?xml version="1.0" encoding="UTF-16"?>"#),
            "prolog must declare encoding=\"UTF-16\" to match the file bytes: {decoded}"
        );
        assert!(decoded.contains("<Command>wscript.exe</Command>"));
        assert!(
            decoded.contains("paceflow-sync.vbs"),
            "decoded XML missing .vbs path: {decoded}"
        );
    }

    #[cfg(any(target_os = "windows", test))]
    #[test]
    fn decode_schtasks_xml_handles_utf16_le_bom_and_falls_back_to_utf8() {
        let original = "<Task>PACEFLOW_MANAGED_SYNC_SCHEDULE</Task>";
        let utf16_bytes = encode_utf16_le_with_bom(original);

        let decoded = decode_schtasks_xml(&utf16_bytes);

        assert_eq!(decoded, original);
        assert!(decoded.contains("PACEFLOW_MANAGED_SYNC_SCHEDULE"));

        let utf8_bytes = original.as_bytes();
        let decoded_utf8 = decode_schtasks_xml(utf8_bytes);
        assert_eq!(decoded_utf8, original);
    }

    #[cfg(any(target_os = "windows", test))]
    #[test]
    fn parse_windows_task_definition_round_trips_via_real_vbs_file() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());

        let original = expected_definition_with_exe(
            ScheduleBackendKind::WindowsTaskScheduler,
            PathBuf::from(r"C:\Program Files\Paceflow\paceflow.exe"),
        );
        let vbs_path = windows_vbs_path()?;
        if let Some(parent) = vbs_path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&vbs_path, render_paceflow_sync_vbs(&original))?;

        let utf16_bytes = windows_task_xml_bytes(&original, &vbs_path);
        let xml = decode_schtasks_xml(&utf16_bytes);

        assert!(xml.contains("PACEFLOW_MANAGED_SYNC_SCHEDULE"));
        let parsed = parse_windows_task_definition(&xml);
        assert_eq!(parsed, original);
        Ok(())
    }

    #[cfg(any(target_os = "windows", test))]
    #[test]
    fn parse_windows_task_definition_falls_back_to_xml_comment_when_vbs_is_missing() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());

        let original =
            expected_definition_with_exe(ScheduleBackendKind::WindowsTaskScheduler, fallback_exe());
        let vbs_path = windows_vbs_path()?;
        // Intentionally do NOT write the .vbs file: parser must fall back to
        // the trailing XML comment.

        let xml = windows_task_xml(&original, &vbs_path);
        let parsed = parse_windows_task_definition(&xml);

        assert_eq!(parsed, original);
        Ok(())
    }

    #[cfg(any(target_os = "windows", test))]
    #[test]
    fn parse_windows_task_definition_detects_stale_command_so_install_can_update() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());

        let stale =
            expected_definition_with_exe(ScheduleBackendKind::WindowsTaskScheduler, stale_exe());
        let vbs_path = windows_vbs_path()?;
        if let Some(parent) = vbs_path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&vbs_path, render_paceflow_sync_vbs(&stale))?;

        let xml = windows_task_xml(&stale, &vbs_path);
        let parsed = parse_windows_task_definition(&xml);

        assert_eq!(parsed.exe, stale_exe());
        assert_eq!(
            parsed.args,
            vec![
                "sync".to_string(),
                "schedule".to_string(),
                "run".to_string()
            ]
        );
        assert_eq!(parsed.interval_seconds, SCHEDULE_INTERVAL_SECONDS);
        Ok(())
    }

    #[cfg(any(target_os = "windows", test))]
    fn fallback_exe() -> PathBuf {
        if cfg!(windows) {
            PathBuf::from(r"C:\Program Files\Paceflow\paceflow.exe")
        } else {
            PathBuf::from("/opt/paceflow/bin/paceflow")
        }
    }

    #[cfg(any(target_os = "windows", test))]
    fn stale_exe() -> PathBuf {
        if cfg!(windows) {
            PathBuf::from(r"C:\old\paceflow\target\debug\paceflow.exe")
        } else {
            PathBuf::from("/old/paceflow/target/debug/paceflow")
        }
    }

    #[derive(Default)]
    struct FakeJobRunner {
        calls: Vec<&'static str>,
        /// `None`: the classifier is off.
        classify: Option<Result<ScheduledReport, String>>,
        fail_ingest: bool,
    }

    impl ScheduledJobRunner for FakeJobRunner {
        fn ingest(&mut self) -> Result<()> {
            self.calls.push("ingest");
            if self.fail_ingest {
                bail!("ingest broke");
            }
            Ok(())
        }

        fn classify(&mut self) -> Result<Option<ScheduledReport>> {
            let Some(outcome) = self.classify.clone() else {
                return Ok(None);
            };
            self.calls.push("classify");
            outcome.map(Some).map_err(|message| anyhow!(message))
        }

        fn push_all_projects(&mut self) -> Result<()> {
            self.calls.push("push_all_projects");
            Ok(())
        }
    }

    fn classified_report() -> ScheduledReport {
        let mut report = ScheduledReport::new(
            &ClassifierConfig::default(),
            ScheduledResult::Classified,
            Some("request limit reached (20)".into()),
        );
        report.requests = 20;
        report.classified = 3;
        report.waiting = 7;
        report
    }

    #[test]
    fn scheduled_run_with_classifier_off_only_ingests_and_pushes() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());
        let mut runner = FakeJobRunner::default();

        run_scheduled_sync_with_runner(&mut runner)?;

        assert_eq!(runner.calls, vec!["ingest", "push_all_projects"]);
        let log = fs::read_to_string(tempdir.path().join(".paceflow/logs/sync-schedule.log"))?;
        assert!(!log.contains("Goal classifier"), "{log}");
        assert!(schedule_run_info()?.last_classify.is_none());
        Ok(())
    }

    #[test]
    fn scheduled_run_classifies_between_ingest_and_push_and_records_it() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());
        let mut runner = FakeJobRunner {
            classify: Some(Ok(classified_report())),
            ..Default::default()
        };

        run_scheduled_sync_with_runner(&mut runner)?;

        assert_eq!(
            runner.calls,
            vec!["ingest", "classify", "push_all_projects"]
        );
        let log = fs::read_to_string(tempdir.path().join(".paceflow/logs/sync-schedule.log"))?;
        assert!(
            log.contains("Goal classifier classified: 3 conversation(s) classified, 7 waiting"),
            "{log}"
        );
        let info = schedule_run_info()?;
        let record = info.last_classify.expect("classify record");
        assert_eq!(record.report, classified_report());
        assert_eq!(
            info.last_run.expect("run record").last_result,
            ScheduleRunResult::Succeeded
        );
        Ok(())
    }

    #[test]
    fn classify_failure_never_blocks_the_push() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());
        let mut runner = FakeJobRunner {
            classify: Some(Err("database is busy".into())),
            ..Default::default()
        };

        run_scheduled_sync_with_runner(&mut runner)?;

        assert_eq!(
            runner.calls,
            vec!["ingest", "classify", "push_all_projects"]
        );
        let info = schedule_run_info()?;
        let record = info.last_classify.expect("classify record");
        assert_eq!(record.report.result, ScheduledResult::Failed);
        assert_eq!(record.report.reason.as_deref(), Some("database is busy"));
        assert_eq!(
            info.last_run.expect("run record").last_result,
            ScheduleRunResult::Succeeded
        );
        Ok(())
    }

    #[test]
    fn failed_ingest_skips_classify_and_push_as_before() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());
        let mut runner = FakeJobRunner {
            classify: Some(Ok(classified_report())),
            fail_ingest: true,
            ..Default::default()
        };

        assert!(run_scheduled_sync_with_runner(&mut runner).is_err());
        assert_eq!(runner.calls, vec!["ingest"]);
        Ok(())
    }

    #[test]
    fn scheduled_run_takes_lock_calls_ingest_then_push_and_writes_log() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());
        let mut runner = FakeJobRunner::default();

        run_scheduled_sync_with_runner(&mut runner)?;

        assert_eq!(runner.calls, vec!["ingest", "push_all_projects"]);
        let log = fs::read_to_string(tempdir.path().join(".paceflow/logs/sync-schedule.log"))?;
        assert!(log.contains("Started scheduled sync"));
        assert!(log.contains("Finished scheduled sync"));
        assert!(!tempdir.path().join(".paceflow/sync_schedule.lock").exists());
        Ok(())
    }

    #[test]
    fn scheduled_run_skips_when_lock_is_already_held() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());
        let app_dir = tempdir.path().join(".paceflow");
        fs::create_dir_all(&app_dir)?;
        fs::write(app_dir.join("sync_schedule.lock"), "locked")?;
        let mut runner = FakeJobRunner::default();

        run_scheduled_sync_with_runner(&mut runner)?;

        assert!(runner.calls.is_empty());
        let log = fs::read_to_string(tempdir.path().join(".paceflow/logs/sync-schedule.log"))?;
        assert!(log.contains("already running"));
        Ok(())
    }

    fn read_last_run(home: &Path) -> Result<ScheduleRunRecord> {
        let contents = fs::read_to_string(home.join(".paceflow/sync_schedule_last_run.json"))?;
        Ok(serde_json::from_str(&contents)?)
    }

    #[test]
    fn scheduled_run_takes_over_lock_left_by_dead_process() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());
        let app_dir = tempdir.path().join(".paceflow");
        fs::create_dir_all(&app_dir)?;
        fs::write(app_dir.join("sync_schedule.lock"), "pid=98756\n")?;
        let mut runner = FakeJobRunner::default();

        run_scheduled_sync_with(&mut runner, &|pid| pid != 98756)?;

        assert_eq!(runner.calls, vec!["ingest", "push_all_projects"]);
        let log = fs::read_to_string(app_dir.join("logs/sync-schedule.log"))?;
        assert!(log.contains("Removed stale lock (pid 98756)"));
        assert!(log.contains("Finished scheduled sync"));
        assert!(!app_dir.join("sync_schedule.lock").exists());
        let record = read_last_run(tempdir.path())?;
        assert_eq!(record.last_result, ScheduleRunResult::Succeeded);
        assert_eq!(
            record.last_success_at.as_deref(),
            Some(record.last_run_at.as_str())
        );
        Ok(())
    }

    #[test]
    fn scheduled_run_skips_when_lock_holder_is_alive_and_records_skip() -> Result<()> {
        let _guard = lock_env();
        let tempdir = tempdir()?;
        let _home = ScopedEnvVar::set("PACEFLOW_HOME", tempdir.path());
        let app_dir = tempdir.path().join(".paceflow");
        fs::create_dir_all(&app_dir)?;
        fs::write(
            app_dir.join("sync_schedule_last_run.json"),
            r#"{"last_run_at":"2026-01-01T00:00:00Z","last_result":"succeeded","last_success_at":"2026-01-01T00:00:00Z"}"#,
        )?;
        fs::write(app_dir.join("sync_schedule.lock"), "pid=4242\n")?;
        let mut runner = FakeJobRunner::default();

        run_scheduled_sync_with(&mut runner, &|_| true)?;

        assert!(runner.calls.is_empty());
        assert!(app_dir.join("sync_schedule.lock").exists());
        let record = read_last_run(tempdir.path())?;
        assert_eq!(record.last_result, ScheduleRunResult::Skipped);
        assert!(
            record
                .last_message
                .as_deref()
                .unwrap_or("")
                .contains("pid 4242")
        );
        assert_eq!(
            record.last_success_at.as_deref(),
            Some("2026-01-01T00:00:00Z")
        );
        Ok(())
    }

    #[test]
    fn lock_without_pid_is_stale_only_when_old() -> Result<()> {
        let tempdir = tempdir()?;
        let path = tempdir.path().join("sync_schedule.lock");
        fs::write(&path, "locked")?;
        assert_eq!(
            inspect_lock(&path, &|_| false)?,
            Some(("unknown pid".to_string(), false))
        );

        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(48 * 60 * 60);
        fs::File::options()
            .write(true)
            .open(&path)?
            .set_modified(old)?;
        assert_eq!(
            inspect_lock(&path, &|_| false)?,
            Some(("unknown pid".to_string(), true))
        );
        Ok(())
    }

    #[test]
    fn parse_lock_pid_reads_pid_line() {
        assert_eq!(parse_lock_pid("pid=98756\n"), Some(98756));
        assert_eq!(parse_lock_pid("locked"), None);
    }

    #[cfg(unix)]
    #[test]
    fn lock_holder_is_running_detects_exited_process() -> Result<()> {
        let mut child = Command::new("sh").args(["-c", "exit 0"]).spawn()?;
        let pid = child.id();
        child.wait()?;
        assert!(!lock_holder_is_running(pid));
        assert!(lock_holder_is_running(std::process::id()));
        Ok(())
    }
}
