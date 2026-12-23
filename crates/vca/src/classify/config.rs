//! Classifier settings from `<data home>/classifier.json` and the OpenRouter
//! key (env `OPENROUTER_API_KEY`, else a saved 0600 file).
//!
//! ```json
//! {"enabled": true, "default_level": "conversation", "monthly_budget_usd": 2.0,
//!  "deny_projects": ["*/client-*"], "provider": {"zdr": true, "allow_fallbacks": false}}
//! ```
//!
//! `"backend": "claude"` or `"codex"` asks the locally installed agent instead
//! of OpenRouter and needs no key.

use anyhow::{Context, Result, anyhow};
use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;

use crate::classify::state::Level;

pub const DEFAULT_MODEL: &str = "typesafe/jev-1.13";
pub const DEFAULT_ENDPOINT: &str = "https://openrouter.ai/api/alpha/decisions";
pub const KEY_ENV: &str = "OPENROUTER_API_KEY";
const CONFIG_FILE: &str = "classifier.json";
const KEY_FILE: &str = "openrouter_token";
/// Requests one run may send through a local agent unless told otherwise.
pub const DEFAULT_LOCAL_REQUESTS: usize = 50;
/// Requests one background run of `paceflow sync schedule run` may send.
pub const DEFAULT_SCHEDULED_REQUESTS: usize = 20;
/// Each local request is a separate agent process.
const MAX_LOCAL_PROCESSES: usize = 4;

/// Who answers the classifier's questions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Backend {
    /// TypeSafe's Jev model through OpenRouter (needs an API key)
    #[default]
    Openrouter,
    /// The Claude Code installed on this machine
    Claude,
    /// The Codex CLI installed on this machine
    Codex,
}

impl Backend {
    pub fn is_local(self) -> bool {
        self != Self::Openrouter
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Openrouter => "OpenRouter",
            Self::Claude => "Claude Code",
            Self::Codex => "Codex",
        }
    }

    /// Setting value, and the local agent's command name.
    pub fn command(self) -> &'static str {
        match self {
            Self::Openrouter => "openrouter",
            Self::Claude => "claude",
            Self::Codex => "codex",
        }
    }

    /// Model for the task outcome question when the user has not picked one.
    /// Claude asks it of Sonnet: in the PAC-102 trial Sonnet judged more goals
    /// right than Haiku and gave the same answer more often across two runs.
    fn default_outcome_model(self) -> Option<&'static str> {
        match self {
            Self::Claude => Some("claude-sonnet-5-5"),
            Self::Openrouter | Self::Codex => None,
        }
    }

    fn default_agent_model(self) -> &'static str {
        match self {
            Self::Openrouter => DEFAULT_MODEL,
            Self::Claude => "claude-haiku-5-5",
            Self::Codex => "gpt-6-luna",
        }
    }
}

/// Settings of one local agent.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct AgentPrefs {
    /// Full model id; unset uses the backend's small, fast default.
    pub model: Option<String>,
    /// Path of the executable; unset searches `PATH`.
    pub binary: Option<String>,
    /// Full model id that answers the task outcome question in its own request;
    /// `off` asks it with the other task labels. Unset uses the backend default.
    pub outcome_model: Option<String>,
}

/// `outcome_model` value that keeps the outcome question with the task labels.
pub const OUTCOME_MODEL_OFF: &str = "off";

/// Checks a model id and returns it trimmed. Claude Code's short aliases move
/// to newer models over time, which would mix answers of different models
/// under one name, so a Claude id must be a full one: `claude-…`, or the
/// Bedrock form `[region.]anthropic.claude-…`.
pub fn check_agent_model(backend: Backend, model: &str) -> Result<String> {
    let model = model.trim();
    let lower = model.to_ascii_lowercase();
    let full = match backend {
        Backend::Claude => {
            let id = lower
                .split_once("anthropic.")
                .filter(|(region, _)| !region.contains('/'))
                .map_or(lower.as_str(), |(_, id)| id);
            id.strip_prefix("claude-")
                .is_some_and(|rest| !rest.is_empty())
        }
        _ => !model.is_empty(),
    };
    if !full {
        return Err(anyhow!(
            "'{model}' is not a full model id; use one such as {}",
            backend.default_agent_model()
        ));
    }
    Ok(model.to_string())
}

/// What `classify config --outcome-model` sets: `None` for `default`, `off`,
/// or a checked model id. `off` and `default` match in any case.
pub fn outcome_model_setting(backend: Backend, input: &str) -> Result<Option<String>> {
    let input = input.trim();
    if input.eq_ignore_ascii_case("default") {
        Ok(None)
    } else if input.eq_ignore_ascii_case(OUTCOME_MODEL_OFF) {
        Ok(Some(OUTCOME_MODEL_OFF.into()))
    } else {
        check_agent_model(backend, input).map(Some)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ClassifierConfig {
    /// Global opt-in for automatic external classification of all ingested projects.
    pub enabled: bool,
    pub backend: Backend,
    /// OpenRouter model; local agents have their own.
    pub model: String,
    pub endpoint: String,
    pub default_level: String,
    pub monthly_budget_usd: f64,
    pub project_monthly_budget_usd: f64,
    pub max_run_usd: f64,
    /// Requests one run may send. Unset means no limit on OpenRouter, where the
    /// dollar caps apply, and `DEFAULT_LOCAL_REQUESTS` on a local agent.
    pub max_run_requests: Option<usize>,
    /// Requests one scheduled background sync may send, on any backend. Kept
    /// small so a subscription is never drained by the schedule.
    pub scheduled_max_requests: usize,
    pub backfill_days: u32,
    /// USD per million input tokens, used for estimates only; actual cost
    /// comes from each response's `usage.cost`.
    pub input_price_per_million: f64,
    pub allow_projects: Vec<String>,
    pub deny_projects: Vec<String>,
    pub concurrency: usize,
    pub automatic_dispatch_seconds: u64,
    pub provider: ProviderPrefs,
    pub claude: AgentPrefs,
    pub codex: AgentPrefs,
    /// One local request is given up after this long.
    pub agent_timeout_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProviderPrefs {
    pub zdr: bool,
    pub allow_fallbacks: bool,
}

impl Default for ProviderPrefs {
    fn default() -> Self {
        Self {
            zdr: true,
            allow_fallbacks: false,
        }
    }
}

impl Default for ClassifierConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            backend: Backend::Openrouter,
            model: DEFAULT_MODEL.into(),
            endpoint: DEFAULT_ENDPOINT.into(),
            default_level: Level::Conversation.as_str().into(),
            monthly_budget_usd: 2.0,
            project_monthly_budget_usd: 2.0,
            max_run_usd: 0.50,
            max_run_requests: None,
            scheduled_max_requests: DEFAULT_SCHEDULED_REQUESTS,
            backfill_days: 56,
            input_price_per_million: 0.042,
            allow_projects: Vec::new(),
            deny_projects: Vec::new(),
            concurrency: 4,
            automatic_dispatch_seconds: 60,
            provider: ProviderPrefs::default(),
            claude: AgentPrefs::default(),
            codex: AgentPrefs::default(),
            agent_timeout_seconds: 180,
        }
    }
}

impl ClassifierConfig {
    pub fn path() -> Result<PathBuf> {
        Ok(crate::data_home::directory()?.join(CONFIG_FILE))
    }

    pub fn load() -> Result<Self> {
        let path = Self::path()?;
        match fs::read_to_string(&path) {
            Ok(text) => {
                serde_json::from_str(&text).with_context(|| format!("invalid {}", path.display()))
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(err) => Err(err.into()),
        }
    }

    pub fn save(&self) -> Result<PathBuf> {
        let path = Self::path()?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&path, serde_json::to_string_pretty(self)? + "\n")?;
        Ok(path)
    }

    pub fn level(&self) -> Level {
        Level::parse(&self.default_level).unwrap_or(Level::Conversation)
    }

    /// The selected local agent's settings; `None` on OpenRouter.
    pub fn active_agent(&self) -> Option<&AgentPrefs> {
        match self.backend {
            Backend::Openrouter => None,
            Backend::Claude => Some(&self.claude),
            Backend::Codex => Some(&self.codex),
        }
    }

    pub fn active_agent_mut(&mut self) -> Option<&mut AgentPrefs> {
        match self.backend {
            Backend::Openrouter => None,
            Backend::Claude => Some(&mut self.claude),
            Backend::Codex => Some(&mut self.codex),
        }
    }

    /// The model the selected backend is asked for.
    pub fn active_model(&self) -> &str {
        match self.active_agent() {
            None => &self.model,
            Some(agent) => agent
                .model
                .as_deref()
                .unwrap_or(self.backend.default_agent_model()),
        }
    }

    /// Settings that answer the task outcome question in its own request, or
    /// `None` when it is asked with the other task labels (OpenRouter, `off`,
    /// or the same model as the labels).
    pub fn outcome_config(&self) -> Option<ClassifierConfig> {
        let agent = self.active_agent()?;
        let model = match agent.outcome_model.as_deref() {
            Some(OUTCOME_MODEL_OFF) => return None,
            Some(model) => model,
            None => self.backend.default_outcome_model()?,
        };
        if model == self.active_model() {
            return None;
        }
        let mut outcome = self.clone();
        let agent = outcome.active_agent_mut()?;
        agent.model = Some(model.to_string());
        agent.outcome_model = Some(OUTCOME_MODEL_OFF.into());
        Some(outcome)
    }

    /// Who answered, as stored with each result and mixed into cache keys. The
    /// OpenRouter form is the bare model name, so existing answers stay cached.
    pub fn model_name(&self) -> String {
        match self.backend {
            Backend::Openrouter => self.model.clone(),
            Backend::Claude => format!("claude-code/{}", self.active_model()),
            Backend::Codex => format!("codex/{}", self.active_model()),
        }
    }

    /// Where requests go, as stored with each run and job.
    pub fn endpoint_name(&self) -> String {
        match self.backend {
            Backend::Openrouter => self.endpoint.clone(),
            backend => format!("local:{}", backend.command()),
        }
    }

    /// Request limit of one run: the explicit one, else the configured one,
    /// else the local default. `None` is unlimited.
    pub fn request_limit(&self, explicit: Option<usize>) -> Option<usize> {
        explicit
            .or(self.max_run_requests)
            .or(self.backend.is_local().then_some(DEFAULT_LOCAL_REQUESTS))
    }

    /// Request limit of one scheduled background run: the scheduled cap, never
    /// more than the limit of a normal run.
    pub fn scheduled_request_limit(&self) -> usize {
        let scheduled = self.scheduled_max_requests.max(1);
        self.request_limit(None)
            .map_or(scheduled, |limit| limit.min(scheduled))
    }

    pub fn parallel_requests(&self) -> usize {
        self.concurrency.clamp(
            1,
            if self.backend.is_local() {
                MAX_LOCAL_PROCESSES
            } else {
                16
            },
        )
    }

    /// OpenRouter dollars for this many input tokens; a local agent spends none.
    pub fn estimate_usd(&self, tokens: usize) -> f64 {
        if self.backend.is_local() {
            return 0.0;
        }
        tokens as f64 * self.input_price_per_million / 1_000_000.0
    }

    /// Whether a project (repo root) may be sent. Deny wins; an empty allow
    /// list allows everything not denied.
    pub fn project_allowed(&self, repo_root: Option<&str>) -> bool {
        let root = repo_root.unwrap_or("");
        if self
            .deny_projects
            .iter()
            .any(|pattern| glob_match(pattern, root))
        {
            return false;
        }
        self.allow_projects.is_empty()
            || self
                .allow_projects
                .iter()
                .any(|pattern| glob_match(pattern, root))
    }
}

/// `*` matches any run of characters; everything else is literal.
pub fn glob_match(pattern: &str, value: &str) -> bool {
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return pattern == value;
    }
    let mut rest = value;
    for (index, part) in parts.iter().enumerate() {
        if index == 0 {
            match rest.strip_prefix(part) {
                Some(after) => rest = after,
                None => return false,
            }
        } else if index == parts.len() - 1 {
            return rest.ends_with(part);
        } else {
            match rest.find(part) {
                Some(position) => rest = &rest[position + part.len()..],
                None => return false,
            }
        }
    }
    true
}

// ── API key ──────────────────────────────────────────────────────────────

pub fn key_path() -> Result<PathBuf> {
    Ok(crate::data_home::directory()?.join(KEY_FILE))
}

pub fn api_key() -> Result<Option<String>> {
    if let Ok(value) = std::env::var(KEY_ENV)
        && !value.trim().is_empty()
    {
        return Ok(Some(value.trim().to_string()));
    }
    match fs::read_to_string(key_path()?) {
        Ok(text) if !text.trim().is_empty() => Ok(Some(text.trim().to_string())),
        Ok(_) => Ok(None),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub fn save_api_key(key: &str) -> Result<PathBuf> {
    let key = key.trim();
    if key.is_empty() {
        return Err(anyhow!("OpenRouter key cannot be empty"));
    }
    let path = key_path()?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut options = OpenOptions::new();
    options.create(true).truncate(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&path)?;
    writeln!(file, "{key}")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(path)
}

pub fn delete_api_key() -> Result<bool> {
    match fs::remove_file(key_path()?) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_globs_deny_before_allow() {
        let config = ClassifierConfig {
            allow_projects: vec!["/work/*".into()],
            deny_projects: vec!["*/secret-*".into()],
            ..ClassifierConfig::default()
        };
        assert!(config.project_allowed(Some("/work/vca")));
        assert!(!config.project_allowed(Some("/work/secret-client")));
        assert!(!config.project_allowed(Some("/home/other")));
        assert!(ClassifierConfig::default().project_allowed(None));
    }

    #[test]
    fn config_defaults_are_off_and_pinned() {
        let config: ClassifierConfig = serde_json::from_str("{}").unwrap();
        assert!(!config.enabled);
        assert_eq!(config.model, DEFAULT_MODEL);
        assert!(config.provider.zdr && !config.provider.allow_fallbacks);
        assert_eq!(config.backend, Backend::Openrouter);
        assert_eq!(config.model_name(), DEFAULT_MODEL);
        assert_eq!(config.endpoint_name(), DEFAULT_ENDPOINT);
        assert_eq!(config.request_limit(None), None);
    }

    #[test]
    fn outcome_model_is_a_separate_local_setting() {
        let mut config = ClassifierConfig::default();
        assert!(
            config.outcome_config().is_none(),
            "OpenRouter asks everything together"
        );
        config.backend = Backend::Claude;
        assert_eq!(
            config.outcome_config().unwrap().model_name(),
            "claude-code/claude-sonnet-5-5",
            "Claude asks the outcome of Sonnet by default"
        );
        config.backend = Backend::Codex;
        assert!(config.outcome_config().is_none(), "Codex has no default");
        config.backend = Backend::Claude;
        config.claude.outcome_model = Some("claude-sonnet-5-5".into());
        let outcome = config.outcome_config().unwrap();
        assert_eq!(outcome.model_name(), "claude-code/claude-sonnet-5-5");
        assert!(outcome.outcome_config().is_none());
        config.claude.outcome_model = Some(OUTCOME_MODEL_OFF.into());
        assert!(config.outcome_config().is_none());
        config.claude.outcome_model = Some("claude-haiku-5-5".into());
        assert!(
            config.outcome_config().is_none(),
            "same model needs no extra request"
        );
    }

    #[test]
    fn local_backends_have_their_own_model_limit_and_no_dollar_cost() {
        let mut config: ClassifierConfig =
            serde_json::from_str(r#"{"backend":"claude","codex":{"model":"gpt-x"}}"#).unwrap();
        assert_eq!(config.model_name(), "claude-code/claude-haiku-5-5");
        assert_eq!(config.request_limit(None), Some(DEFAULT_LOCAL_REQUESTS));
        assert_eq!(config.request_limit(Some(7)), Some(7));
        assert_eq!(config.estimate_usd(1_000_000), 0.0);
        config.backend = Backend::Codex;
        config.max_run_requests = Some(9);
        assert_eq!(config.model_name(), "codex/gpt-x");
        assert_eq!(config.request_limit(None), Some(9));
        assert!(check_agent_model(Backend::Claude, "haiku").is_err());
        assert!(check_agent_model(Backend::Claude, "claude-haiku-5-5").is_ok());
    }

    #[test]
    fn model_ids_are_trimmed_and_claude_ids_must_be_full() {
        let claude = |model| check_agent_model(Backend::Claude, model);
        assert_eq!(
            claude("  claude-sonnet-5-5\n").unwrap(),
            "claude-sonnet-5-5"
        );
        assert_eq!(
            claude("us.anthropic.claude-sonnet-5-5-v1:0").unwrap(),
            "us.anthropic.claude-sonnet-5-5-v1:0",
            "Bedrock ids name the same models"
        );
        for alias in [
            "sonnet",
            "haiku-5-5",
            "gpt-5-mini",
            "claude-",
            " ",
            "openrouter/claude-x",
        ] {
            assert!(claude(alias).is_err(), "{alias:?} is not a full Claude id");
        }
        assert!(check_agent_model(Backend::Codex, " gpt-x ").is_ok_and(|id| id == "gpt-x"));
        assert!(check_agent_model(Backend::Codex, "  ").is_err());

        let outcome = |input| outcome_model_setting(Backend::Claude, input);
        assert_eq!(outcome(" Default ").unwrap(), None);
        assert_eq!(outcome("OFF").unwrap().as_deref(), Some(OUTCOME_MODEL_OFF));
        assert_eq!(
            outcome(" claude-opus-5-5 ").unwrap().as_deref(),
            Some("claude-opus-5-5")
        );
        assert!(outcome("opus").is_err());
    }

    #[test]
    fn scheduled_runs_have_a_small_cap_never_above_the_run_limit() {
        let mut config: ClassifierConfig = serde_json::from_str(r#"{"backend":"claude"}"#).unwrap();
        assert_eq!(config.scheduled_request_limit(), DEFAULT_SCHEDULED_REQUESTS);
        config.max_run_requests = Some(5);
        assert_eq!(config.scheduled_request_limit(), 5);
        config.max_run_requests = None;
        config.scheduled_max_requests = 0;
        assert_eq!(config.scheduled_request_limit(), 1);
        let openrouter = ClassifierConfig::default();
        assert_eq!(
            openrouter.scheduled_request_limit(),
            DEFAULT_SCHEDULED_REQUESTS
        );
    }
}
