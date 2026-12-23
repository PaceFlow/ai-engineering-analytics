//! `vca upgrade` / `paceflow upgrade`: install the latest release with the
//! method the running binary came from.
//!
//! The binary's own path tells the method apart:
//!
//! - `.../Cellar/<formula>/...` → Homebrew: `brew upgrade <formula>`.
//! - `$CARGO_HOME/bin` (default `~/.cargo/bin`) → cargo: `cargo binstall -y
//!   <crate>` when cargo-binstall exists, else `cargo install --locked <crate>`.
//! - anywhere else → a release archive (downloaded by hand or with curl): the
//!   archive for this platform is downloaded and the binary replaced in place.
//!
//! Every method keeps the binary at the same path and does not touch
//! `~/.vca` or `~/.paceflow`, so config, analytics data and a sync schedule
//! that points at the binary keep working.
use crate::app::AppContext;
use crate::update;
use anyhow::{Context, Result, bail};
use clap::Args;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::Duration;

const RELEASES_URL: &str = "https://github.com/PaceFlow/ai-engineering-analytics/releases/download";
const BUILD_TARGET: &str = env!("VCA_BUILD_TARGET");
/// Targets with a release archive; see `packaging/INSTALL.md`.
const ARCHIVE_TARGETS: &[&str] = &[
    "aarch64-apple-darwin",
    "x86_64-apple-darwin",
    "x86_64-unknown-linux-gnu",
    "x86_64-pc-windows-msvc",
];

#[derive(Args, Debug, Clone)]
pub struct UpgradeArgs {
    /// Only show the installed and latest version and what an upgrade would run
    #[arg(long)]
    pub check: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstallMethod {
    Homebrew { formula: String },
    Cargo,
    Archive,
}

impl InstallMethod {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Homebrew { .. } => "Homebrew",
            Self::Cargo => "cargo",
            Self::Archive => "release archive",
        }
    }
}

/// What `run` did, so `paceflow` can check its sync schedule afterwards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpgradeReport {
    pub upgraded: bool,
    /// The path the binary was run from (before resolving symlinks).
    pub exe: PathBuf,
}

/// Tells the install method from the canonical path of the running binary.
pub fn detect_install_method(exe: &Path, cargo_bin: Option<&Path>) -> InstallMethod {
    let mut components = exe.components();
    while let Some(component) = components.next() {
        if component == Component::Normal("Cellar".as_ref())
            && let Some(Component::Normal(formula)) = components.next()
        {
            return InstallMethod::Homebrew {
                formula: formula.to_string_lossy().into_owned(),
            };
        }
    }
    let in_cargo_bin = cargo_bin.is_some_and(|bin| {
        let bin = std::fs::canonicalize(bin).unwrap_or_else(|_| bin.to_path_buf());
        exe.parent() == Some(bin.as_path())
    });
    if in_cargo_bin {
        InstallMethod::Cargo
    } else {
        InstallMethod::Archive
    }
}

fn cargo_bin_dir() -> Option<PathBuf> {
    std::env::var_os("CARGO_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| dirs::home_dir().map(|home| home.join(".cargo")))
        .map(|home| home.join("bin"))
}

/// The command line an upgrade runs for a package manager install, as shown
/// to the person and as executed.
pub fn package_manager_command(
    method: &InstallMethod,
    package: &str,
    has_binstall: bool,
) -> Option<Vec<String>> {
    let words: Vec<&str> = match method {
        InstallMethod::Homebrew { formula } => {
            return Some(vec!["brew".into(), "upgrade".into(), formula.clone()]);
        }
        InstallMethod::Cargo if has_binstall => vec!["cargo", "binstall", "-y", package],
        InstallMethod::Cargo => vec!["cargo", "install", "--locked", package],
        InstallMethod::Archive => return None,
    };
    Some(words.into_iter().map(String::from).collect())
}

/// The release archive for `command` on `target`, e.g.
/// `paceflow-aarch64-apple-darwin.tar.gz`, or `None` without one.
pub fn archive_name(command: &str, target: &str) -> Option<String> {
    if !ARCHIVE_TARGETS.contains(&target) {
        return None;
    }
    let extension = if target.contains("windows") {
        "zip"
    } else {
        "tar.gz"
    };
    Some(format!("{command}-{target}.{extension}"))
}

pub fn archive_url(command: &str, target: &str, version: &str) -> Option<String> {
    archive_name(command, target).map(|name| format!("{RELEASES_URL}/v{version}/{name}"))
}

fn has_cargo_binstall() -> bool {
    Command::new("cargo")
        .args(["binstall", "--version"])
        .output()
        .is_ok_and(|output| output.status.success())
}

pub fn run(args: UpgradeArgs, context: AppContext) -> Result<UpgradeReport> {
    let exe = std::env::current_exe().context("failed to locate the running executable")?;
    let real_exe = std::fs::canonicalize(&exe).unwrap_or_else(|_| exe.clone());
    let method = detect_install_method(&real_exe, cargo_bin_dir().as_deref());
    let current = update::installed_version(context);
    let command = context.command;
    let package = context.package();

    let latest = update::fetch_latest(context, Duration::from_secs(15)).with_context(|| {
        format!("could not look up the latest {command} release on crates.io; check the network and retry")
    })?;
    update::remember_latest(context, &latest);

    println!("Installed: {command} {current} ({})", real_exe.display());
    println!("Latest:    {command} {latest}");
    println!("Installed with: {}", method.label());

    let report = UpgradeReport {
        upgraded: false,
        exe: exe.clone(),
    };
    if !update::is_newer(&latest, current) {
        println!("{command} is up to date.");
        return Ok(report);
    }

    let has_binstall = method == InstallMethod::Cargo && has_cargo_binstall();
    let plan = match package_manager_command(&method, package, has_binstall) {
        Some(words) => words.join(" "),
        None => match archive_url(command, BUILD_TARGET, &latest) {
            Some(url) => format!("download {url} and replace {}", real_exe.display()),
            None => bail!(
                "no release archive for {BUILD_TARGET}; upgrade with `cargo install --locked {package}`"
            ),
        },
    };
    if args.check {
        println!("Run `{command} upgrade` to upgrade. It will: {plan}");
        return Ok(report);
    }

    println!("Upgrading: {plan}");
    match package_manager_command(&method, package, has_binstall) {
        Some(words) => run_package_manager(&words, &real_exe)?,
        None => replace_from_archive(command, package, &latest, &real_exe)?,
    }

    let after = Command::new(&exe)
        .arg("--version")
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_string());
    match after {
        Some(version) => println!("Now running: {version}"),
        None => println!("Upgrade finished. Open a new terminal and run `{command} --version`."),
    }
    println!("Configuration and analytics data are unchanged.");
    Ok(UpgradeReport {
        upgraded: true,
        exe,
    })
}

fn run_package_manager(words: &[String], exe: &Path) -> Result<()> {
    // Windows cannot overwrite a running executable but can rename it, so
    // move this one aside first and put it back if the install fails.
    let parked = park_running_exe(exe)?;
    let status = Command::new(&words[0]).args(&words[1..]).status();
    let ok = matches!(&status, Ok(status) if status.success());
    if let Some(parked) = parked {
        if ok && exe.exists() {
            let _ = std::fs::remove_file(&parked);
        } else {
            let _ = std::fs::rename(&parked, exe);
        }
    }
    match status {
        Ok(status) if status.success() => Ok(()),
        Ok(status) => bail!("`{}` failed with {status}", words.join(" ")),
        Err(err) => bail!("could not run `{}`: {err}", words.join(" ")),
    }
}

#[cfg(windows)]
fn park_running_exe(exe: &Path) -> Result<Option<PathBuf>> {
    let parked = exe.with_extension("old.exe");
    let _ = std::fs::remove_file(&parked);
    std::fs::rename(exe, &parked)
        .with_context(|| format!("could not move {} aside", exe.display()))?;
    Ok(Some(parked))
}

#[cfg(not(windows))]
fn park_running_exe(_exe: &Path) -> Result<Option<PathBuf>> {
    Ok(None)
}

fn replace_from_archive(command: &str, package: &str, version: &str, exe: &Path) -> Result<()> {
    let url = archive_url(command, BUILD_TARGET, version)
        .ok_or_else(|| anyhow::anyhow!("no release archive for {BUILD_TARGET}"))?;
    let name = archive_name(command, BUILD_TARGET).expect("archive_url checked the target");
    let checksum_url = format!("{url}.sha256");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let downloaded = runtime.block_on(async {
        let client = reqwest::Client::builder()
            .https_only(true)
            .user_agent(format!("{command}/{version} (upgrade)"))
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(600))
            .build()?;
        let archive = download(&client, &url).await?;
        let checksum = match archive {
            Some(_) => download(&client, &checksum_url).await?,
            None => None,
        };
        anyhow::Ok((archive, checksum))
    });
    runtime.shutdown_background();
    let (archive_bytes, checksum) =
        downloaded.with_context(|| format!("failed to download {url}"))?;
    let Some(archive_bytes) = archive_bytes else {
        bail!(
            "release v{version} has no {name}{}; nothing was replaced. Upgrade with `cargo install --locked {package}` instead",
            if BUILD_TARGET == "x86_64-apple-darwin" {
                " (Intel Mac archives are optional and this release has none)"
            } else {
                ""
            }
        );
    };
    let Some(checksum) = checksum else {
        bail!(
            "release v{version} publishes no checksum for {name} ({checksum_url}); nothing was replaced"
        );
    };
    // Nothing from the download is written, unpacked or run before this.
    verify_sha256(&archive_bytes, &String::from_utf8_lossy(&checksum))
        .with_context(|| format!("{name} failed verification; nothing was replaced"))?;

    let work = tempfile::tempdir().context("failed to create a temporary directory")?;
    let archive = work.path().join(&name);
    std::fs::write(&archive, &archive_bytes)?;

    // `tar` ships with macOS, Linux and Windows 10+, and reads .zip on Windows.
    let status = Command::new("tar")
        .arg("-xf")
        .arg(&archive)
        .arg("-C")
        .arg(work.path())
        .status()
        .context("failed to run tar to unpack the release archive")?;
    if !status.success() {
        bail!("tar could not unpack {name}");
    }
    let binary_name = format!("{command}{}", std::env::consts::EXE_SUFFIX);
    let unpacked = work
        .path()
        .join(format!("{command}-{BUILD_TARGET}"))
        .join(&binary_name);
    if !unpacked.is_file() {
        bail!("{name} has no {binary_name}");
    }

    let output = Command::new(&unpacked)
        .arg("--version")
        .output()
        .context("the downloaded binary does not run")?;
    let reported = String::from_utf8_lossy(&output.stdout);
    if !output.status.success() || !reported.contains(version) {
        bail!(
            "the downloaded binary reports `{}`, expected {version}; nothing was replaced",
            reported.trim()
        );
    }
    replace_binary(&unpacked, exe)
}

/// GETs `url`; `None` when the release has no such asset (404).
async fn download(client: &reqwest::Client, url: &str) -> Result<Option<Vec<u8>>> {
    let response = client.get(url).send().await?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let response = response.error_for_status()?;
    Ok(Some(response.bytes().await?.to_vec()))
}

/// Checks `bytes` against a `.sha256` release file: `<hex digest>  <file name>`.
/// The release workflow writes lowercase hex on Unix and uppercase on Windows.
pub fn verify_sha256(bytes: &[u8], checksum_file: &str) -> Result<()> {
    use sha2::{Digest, Sha256};
    let expected = checksum_file
        .split_whitespace()
        .next()
        .filter(|token| token.len() == 64 && token.chars().all(|c| c.is_ascii_hexdigit()))
        .ok_or_else(|| anyhow::anyhow!("the checksum file has no SHA-256 digest"))?;
    let actual: String = Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    if !actual.eq_ignore_ascii_case(expected) {
        bail!("SHA-256 mismatch: expected {expected}, downloaded file has {actual}");
    }
    Ok(())
}

/// Moves `new` over `exe` without a moment where `exe` is missing: the copy
/// lands next to `exe` first and is renamed over it.
fn replace_binary(new: &Path, exe: &Path) -> Result<()> {
    let dir = exe
        .parent()
        .ok_or_else(|| anyhow::anyhow!("{} has no parent directory", exe.display()))?;
    let file_name = exe
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("{} has no file name", exe.display()))?
        .to_string_lossy();
    let staged = dir.join(format!(".{file_name}.upgrade"));
    let staged_result = std::fs::copy(new, &staged).and_then(|_| {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&staged, std::fs::Permissions::from_mode(0o755))?;
        }
        Ok(())
    });
    if let Err(err) = staged_result {
        let _ = std::fs::remove_file(&staged);
        return Err(err).with_context(|| {
            format!(
                "could not write to {}; re-run with permission to change that directory",
                dir.display()
            )
        });
    }
    let parked = park_running_exe(exe)?;
    if let Err(err) = std::fs::rename(&staged, exe) {
        if let Some(parked) = &parked {
            let _ = std::fs::rename(parked, exe);
        }
        let _ = std::fs::remove_file(&staged);
        return Err(err).with_context(|| format!("could not replace {}", exe.display()));
    }
    if let Some(parked) = parked {
        // Still running on Windows; removed on the next upgrade.
        let _ = std::fs::remove_file(parked);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_homebrew_from_the_cellar_path() {
        let exe = Path::new("/opt/homebrew/Cellar/paceflow/0.4.0/bin/paceflow");
        assert_eq!(
            detect_install_method(exe, Some(Path::new("/Users/me/.cargo/bin"))),
            InstallMethod::Homebrew {
                formula: "paceflow".into()
            }
        );
    }

    #[test]
    fn detects_cargo_from_the_cargo_bin_directory() {
        let dir = tempfile::tempdir().unwrap();
        let bin = std::fs::canonicalize(dir.path()).unwrap();
        assert_eq!(
            detect_install_method(&bin.join("paceflow"), Some(&bin)),
            InstallMethod::Cargo
        );
    }

    #[test]
    fn anything_else_is_a_release_archive() {
        assert_eq!(
            detect_install_method(
                Path::new("/Users/me/.local/bin/paceflow"),
                Some(Path::new("/Users/me/.cargo/bin"))
            ),
            InstallMethod::Archive
        );
        assert_eq!(
            detect_install_method(Path::new("/usr/local/bin/vca"), None),
            InstallMethod::Archive
        );
    }

    #[test]
    fn package_manager_commands_per_method() {
        let join = |words: Option<Vec<String>>| words.map(|w| w.join(" "));
        assert_eq!(
            join(package_manager_command(
                &InstallMethod::Cargo,
                "paceflow",
                true
            ))
            .as_deref(),
            Some("cargo binstall -y paceflow")
        );
        assert_eq!(
            join(package_manager_command(
                &InstallMethod::Cargo,
                "vibe-coding-analytics",
                false
            ))
            .as_deref(),
            Some("cargo install --locked vibe-coding-analytics")
        );
        assert_eq!(
            join(package_manager_command(
                &InstallMethod::Homebrew {
                    formula: "paceflow".into()
                },
                "paceflow",
                false
            ))
            .as_deref(),
            Some("brew upgrade paceflow")
        );
        assert_eq!(
            package_manager_command(&InstallMethod::Archive, "paceflow", true),
            None
        );
    }

    #[test]
    fn archive_urls_match_the_release_assets() {
        assert_eq!(
            archive_url("paceflow", "aarch64-apple-darwin", "0.5.0").as_deref(),
            Some(
                "https://github.com/PaceFlow/ai-engineering-analytics/releases/download/v0.5.0/paceflow-aarch64-apple-darwin.tar.gz"
            )
        );
        assert_eq!(
            archive_name("vca", "x86_64-pc-windows-msvc").as_deref(),
            Some("vca-x86_64-pc-windows-msvc.zip")
        );
        assert_eq!(archive_name("paceflow", "aarch64-unknown-linux-gnu"), None);
    }

    #[test]
    fn checksum_mismatch_is_rejected() {
        let archive = b"release archive bytes";
        let wrong = format!(
            "{}  dist/paceflow-aarch64-apple-darwin.tar.gz\n",
            "0".repeat(64)
        );
        let err = verify_sha256(archive, &wrong).unwrap_err().to_string();
        assert!(err.contains("SHA-256 mismatch"), "{err}");
        assert!(verify_sha256(archive, "").is_err());
        assert!(verify_sha256(archive, "not-a-digest  file").is_err());
    }

    #[test]
    fn checksum_match_is_accepted_in_either_case() {
        // sha256("abc")
        let digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        verify_sha256(b"abc", &format!("{digest}  dist/vca.tar.gz\n")).unwrap();
        verify_sha256(b"abc", &digest.to_uppercase()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn replace_binary_swaps_the_file_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("paceflow");
        let new = dir.path().join("new-paceflow");
        std::fs::write(&exe, "old").unwrap();
        std::fs::write(&new, "new").unwrap();
        replace_binary(&new, &exe).unwrap();
        assert_eq!(std::fs::read_to_string(&exe).unwrap(), "new");
        assert!(!dir.path().join(".paceflow.upgrade").exists());
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&exe).unwrap().permissions().mode();
        assert_eq!(mode & 0o111, 0o111);
    }
}
