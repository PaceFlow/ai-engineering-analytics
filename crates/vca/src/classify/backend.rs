//! The one place that turns classifier settings into a client, so every entry
//! point (`classify run`, resume, ingest, the TUI) treats backends alike.

use anyhow::Result;

use crate::classify::agent::{self, AgentClient};
use crate::classify::client::{DecisionClient, OpenRouterClient};
use crate::classify::config::{self, Backend, ClassifierConfig};

/// Why the configured backend cannot classify, or `None` when it can. Checks
/// only what is visible locally: a key, or an installed agent.
pub fn blocked_reason(config: &ClassifierConfig) -> Result<Option<String>> {
    Ok(match config.backend {
        Backend::Openrouter => config::api_key()?.is_none().then(|| {
            format!(
                "No OpenRouter key: set {} or run `vca classify key set`",
                config::KEY_ENV
            )
        }),
        backend => {
            let outcome = config.outcome_config();
            let models = std::iter::once(config.active_model())
                .chain(outcome.as_ref().map(|outcome| outcome.active_model()));
            if let Some(error) = models
                .filter_map(|model| config::check_agent_model(backend, model).err())
                .next()
            {
                Some(error.to_string())
            } else {
                agent::find_binary(config)
                    .is_none()
                    .then(|| agent::missing_binary(backend))
            }
        }
    })
}

/// The client for the configured backend, or an error saying what is missing.
pub fn client(config: &ClassifierConfig) -> Result<Box<dyn DecisionClient>> {
    if let Some(reason) = blocked_reason(config)? {
        anyhow::bail!(reason);
    }
    Ok(match config.backend {
        Backend::Openrouter => {
            let key = config::api_key()?.unwrap_or_default();
            Box::new(OpenRouterClient::new(&config.endpoint, &key)?)
        }
        Backend::Claude | Backend::Codex => Box::new(AgentClient::new(config)?),
    })
}

/// Where the text goes, in one line (status, plan and the TUI).
/// The model that answers, plus the outcome model when it answers on its own.
pub fn models(config: &ClassifierConfig) -> String {
    let model = config.active_model();
    match config.outcome_config() {
        Some(outcome) => format!("{model}, outcome {}", outcome.active_model()),
        None => model.to_string(),
    }
}

pub fn destination(config: &ClassifierConfig) -> String {
    let model = models(config);
    match config.backend {
        Backend::Openrouter => format!(
            "OpenRouter → TypeSafe Jev ({model}) with zdr={} and fallbacks {}",
            config.provider.zdr,
            if config.provider.allow_fallbacks {
                "on"
            } else {
                "off"
            }
        ),
        Backend::Claude => {
            format!("Anthropic ({model}) through your local Claude Code login; no OpenRouter")
        }
        Backend::Codex => {
            format!("OpenAI ({model}) through your local Codex login; no OpenRouter")
        }
    }
}

/// The consent notice shown before anything is sent.
pub fn notice(config: &ClassifierConfig) -> String {
    let route = match config.backend {
        Backend::Openrouter => {
            "to OpenRouter, which routes them to TypeSafe's Jev model. Requests ask for zero data \
             retention (zdr=true) and fail if no such endpoint exists; check the provider's data \
             policy before use."
                .to_string()
        }
        backend => {
            let company = if backend == Backend::Claude {
                "Anthropic"
            } else {
                "OpenAI"
            };
            format!(
                "to {company} through the {} installed on this machine, with its current login and \
                 model {}. They do not go to OpenRouter. The calls count against that login's usage \
                 limits, or its API billing if it uses an API key, and its data settings apply: vca \
                 cannot ask for zero data retention here.",
                backend.label(),
                config.active_model()
            )
        }
    };
    format!(
        "Classification sends redacted conversation excerpts {route} Code blocks are stripped at \
         the default level; secrets, emails and home paths are redacted at every level."
    )
}
