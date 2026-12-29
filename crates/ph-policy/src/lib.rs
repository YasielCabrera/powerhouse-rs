//! Deterministic Powerhouse v1 policy evaluation. The caller supplies the
//! verified identity, scoped state and group evidence at the operation's position.
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

mod auth;
mod condition;
mod grants;
mod reads;

pub use auth::{
    PolicyError, apply_auth, default_auth, is_document_creator, resolve_snapshot_auth,
    verify_duplicated_policy,
};
pub use condition::{MAX_CONDITION_DEPTH, MAX_CONDITION_NODES, evaluate_condition};
pub use grants::{
    Evaluator, MAX_AUTH_GRANTS, MAX_CAPABILITY_OPERATIONS, evaluate, grant_problem,
    managed_only_by, mentioned_group_ids, referenced_group_ids, validate_grant,
    validate_initial_grants,
};
pub use reads::{
    GroupReferences, ReadGate, always_readable, domain_scopes, reads_document, reads_on_state,
    unheld_scopes_read_on_state,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const GROUP_DOCUMENT_TYPE: &str = "powerhouse/reactor-group";
pub const AUTH_ACTION_TYPES: [&str; 4] =
    ["INITIALIZE_AUTH", "SET_GRANT", "MOVE_GRANT", "REMOVE_GRANT"];

/// Each value holds the group's global state on the group's main branch.
pub type Groups = BTreeMap<String, Value>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Subject {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

impl Subject {
    /// The host must already have checked both the action signature and
    /// the signer's authority to represent this account.
    pub fn from_verified_action(action: &Value) -> Self {
        let signer = &action["context"]["signer"];
        Self {
            address: signer["user"]["address"].as_str().map(str::to_owned),
            key: signer["app"]["key"].as_str().map(str::to_owned),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request<'a> {
    Read { scope: &'a str },
    Execute { scope: &'a str, operation: &'a str },
}

impl<'a> Request<'a> {
    pub const fn read(scope: &'a str) -> Self {
        Self::Read { scope }
    }

    pub const fn execute(scope: &'a str, operation: &'a str) -> Self {
        Self::Execute { scope, operation }
    }

    pub const fn scope(self) -> &'a str {
        match self {
            Self::Read { scope } | Self::Execute { scope, .. } => scope,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Conditions<'a> {
    pub scope_state: &'a Value,
    pub action_input: Option<&'a Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Refusal {
    VersionUnsupported,
    NoApplicableGrant,
    DeniedByGrant,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "lowercase")]
pub enum Decision {
    Allow,
    Deny {
        refusal: Refusal,
        #[serde(rename = "grantId", skip_serializing_if = "Option::is_none")]
        grant_id: Option<String>,
    },
}

impl Decision {
    pub const fn allowed(&self) -> bool {
        matches!(self, Self::Allow)
    }

    /// Exact persisted denial strings shared with the TypeScript decision model.
    pub const fn denied_reason(&self) -> Option<&'static str> {
        match self {
            Self::Allow => None,
            Self::Deny { refusal, .. } => Some(match refusal {
                Refusal::VersionUnsupported => "auth policy version unsupported",
                Refusal::NoApplicableGrant => "no grant permits this operation",
                Refusal::DeniedByGrant => "denied by grant",
            }),
        }
    }
}

/// Per-process clock for locally authored auth actions. Admission separately
/// rejects a timestamp that does not exceed the stored stream head.
#[derive(Clone, Copy, Debug, Default)]
pub struct AuthClock {
    last_clock: i64,
    last_stamp: i64,
}

impl AuthClock {
    pub fn next(&mut self, now_ms: i64) -> i64 {
        self.last_stamp = if now_ms < self.last_clock || now_ms > self.last_stamp {
            now_ms
        } else {
            self.last_stamp.saturating_add(1)
        };
        self.last_clock = now_ms;
        self.last_stamp
    }
}
