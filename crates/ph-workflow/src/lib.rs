//! A durable data-flow coordinator. The host registers executable blocks
//! and scoped connection providers. A definition can only select registered
//! blocks, never executable paths or environment variables.
mod blocks;
mod calls;
mod conditions;
mod connections;
mod dag;
mod dates;
mod definitions;
mod documents;
mod duty;
mod dynamic;
mod ecma;
mod egress;
mod engine;
mod erasure;
mod events;
mod graph;
mod history;
mod http;
mod index;
mod installed;
mod journal;
mod links;
mod manual;
pub mod oauth;
mod observe;
pub mod pieces;
mod pool;
mod redact;
mod references;
mod refused;
mod replay;
mod resting;
mod room;
#[cfg(test)]
mod rules;
mod sealed;
mod services;
mod sources;
mod subflows;
mod template;
mod triggers;
pub use triggers::{Schedule, WebhookVerification, redact_headers, webhooks};
mod runtime;
mod types;
mod unconfirmed;
mod variables;
mod versions;
mod waits;
mod watching;
pub use anyhow::Result;
pub use async_trait::async_trait;
pub use blocks::{
    Action, Call, Effect, Environment, Failure, NodeAction, Outcome, Secret, Secrets, SharedSecrets,
};
pub use definitions::unfinished_runs;
pub use duty::DUTY;
pub use engine::{Builder, Drive, Engine, Limits};
pub use history::Steps;
pub use installed::{Absent, PieceName};
pub use links::{Answer, CreatedWaitpoint, RunResponse, WaitRequest};
pub use observe::RunCounts;
pub use pieces::{Piece, PieceTrigger, TriggerCall};
pub use runtime::{RuntimeGraph, RuntimeOptions};
pub use serde_json::{Value, json};
pub use services::{Editing, File, Files, Services};
use sha2::{Digest, Sha256};
pub use template::{condition, resolve};
pub use types::*;
pub use unconfirmed::{Settled, Settlement};
pub use versions::VersionMatch;

pub const CORE: &str = "@powerhousedao/piece-core";
pub(crate) const SUBFLOWS: &str = "@activepieces/piece-subflows";
fn digest(v: &impl serde::Serialize) -> Result<String> {
    Ok(hex::encode(Sha256::digest(
        serde_json_canonicalizer::to_vec(v)?,
    )))
}
