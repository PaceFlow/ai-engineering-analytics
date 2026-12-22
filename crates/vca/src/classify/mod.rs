//! Optional conversation classification: local heuristics always, and the
//! model-based classifier (Jev on OpenRouter, or a local coding agent) when
//! the user opts in.
pub mod agent;
pub mod automatic;
pub mod backend;
pub mod client;
pub mod config;
pub mod heuristic;
pub mod issue;
pub mod overrides;
pub mod questions;
pub mod run;
pub mod state;

pub mod request;
