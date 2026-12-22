//! One document on one channel. Persist signed actions and derive global state
//! from them after a restart. Physical indexes and rewind counts are peer-local.
use crate::{
    Action, Model, Operation, operation_id,
    signing::{self, Identity},
    state_hash,
};
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, SecondsFormat};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashSet;
use uuid::Uuid;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Record {
    // Assigned only to changes this peer authored. Never use a server ordinal here.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_ordinal: Option<u32>,
    pub operation: Operation,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Replica {
    pub(crate) channel: String,
    pub(crate) drive: String,
    pub(crate) document: String,
    pub(crate) model: String,
    version: u32,
    pub(crate) received: u32,
    pub(crate) acknowledged: u32,
    pub(crate) journal: Vec<Record>,
}

fn protocols() -> Value {
    json!({"base-reducer": 3, "signature": 2})
}

fn hash_descriptor() -> Value {
    json!({"algorithm": "sha1", "encoding": "base64"})
}

fn derived_id(model: &str, stamp: &str, nonce: &str) -> Result<String> {
    signing::digest(&json!({
        "documentType":model, "createdAtUtcIso":stamp, "nonce":nonce, "protocolVersions":protocols(),
    }))
}

impl Replica {
    /// Start empty and request this document's history from the drive.
    pub fn follow(drive: &str, document: &str, model: &Model) -> Result<Self> {
        ensure!(
            !drive.is_empty() && !drive.contains('.'),
            "drive id must be nonempty and dot-free"
        );
        ensure!(!document.is_empty(), "missing document id");
        ensure!(
            !model.id.is_empty() && model.version > 0 && model.initial.is_object(),
            "expected a versioned model with object state"
        );
        Ok(Self {
            channel: Uuid::new_v4().to_string(),
            drive: drive.into(),
            document: document.into(),
            model: model.id.clone(),
            version: model.version,
            received: 0,
            acknowledged: 0,
            journal: Vec::new(),
        })
    }

    /// Author the two document-scope rows, ready for an ordinary sync push.
    pub fn create(drive: &str, model: &Model, signer: &Identity) -> Result<Self> {
        let mut create = Action::new("CREATE_DOCUMENT", Value::Null);
        let nonce = Uuid::new_v4().to_string();
        let id = derived_id(&model.id, &create.timestamp_utc_ms, &nonce)?;
        let mut replica = Self::follow(drive, &id, model)?;
        create.input = json!({
            "model": model.id, "version": 0, "documentId": id,
            "name":"", "slug":"", "branch":"main", "meta":{},
            "protocolVersions": protocols(),
            "signing": {
                "nonce":nonce, "publicKey":{}, "signature":id,
                "documentType":model.id, "createdAtUtcIso":create.timestamp_utc_ms,
            },
        });
        let mut upgrade = Action::new(
            "UPGRADE_DOCUMENT",
            json!({
                "model":model.id, "documentId":id, "fromVersion":0, "toVersion":model.version,
                "initialState": {
                    "global":model.initial, "local":model.initial_local, "auth":{"version":0, "grants":[]},
                    "document":{"version":model.version, "hash":hash_descriptor()},
                },
            }),
        );
        upgrade
            .timestamp_utc_ms
            .clone_from(&create.timestamp_utc_ms);
        for mut action in [create, upgrade] {
            action.scope = "document".into();
            signer.sign(&id, &mut action, "")?;
            replica.append_local(action, String::new())?;
        }
        Ok(replica)
    }

    pub fn document_id(&self) -> &str {
        &self.document
    }

    pub fn model_id(&self) -> &str {
        &self.model
    }

    pub fn operations(&self) -> impl Iterator<Item = &Operation> {
        self.journal.iter().map(|r| &r.operation)
    }

    pub(crate) fn local_head(&self) -> u32 {
        self.journal
            .iter()
            .rev()
            .find_map(|row| row.local_ordinal)
            .unwrap_or(0)
    }

    pub fn pending(&self) -> u32 {
        self.local_head() - self.acknowledged
    }

    pub fn is_ready(&self) -> bool {
        self.operations()
            .any(|op| op.action.kind == "UPGRADE_DOCUMENT" && op.action.scope == "document")
    }

    /// Re-check a persisted journal before using it. The cursor file is local
    /// trusted storage, while each action carries its own signature.
    pub fn validate(&self, model: &mut Model) -> Result<()> {
        ensure!(
            self.acknowledged <= self.local_head(),
            "acknowledgement exceeds local history"
        );
        let mut local = 0;
        let mut ids = HashSet::new();
        for row in &self.journal {
            if let Some(ordinal) = row.local_ordinal {
                local += 1;
                ensure!(ordinal == local, "local ordinal gap");
            }
            self.check(&row.operation)?;
            ensure!(
                ids.insert(&row.operation.id),
                "duplicate operation in journal"
            );
        }
        self.replay(model)?;
        Ok(())
    }

    fn check(&self, op: &Operation) -> Result<()> {
        let a = &op.action;
        ensure!(
            op.denied_reason.is_none() && op.error.is_none(),
            "refusing denied or failed operation {}",
            op.id
        );
        ensure!(
            matches!(a.scope.as_str(), "global" | "document"),
            "unsupported scope {}",
            a.scope
        );
        ensure!(
            !a.id.is_empty() && a.id.is_ascii() && a.input.is_object(),
            "invalid action identity or input"
        );
        ensure!(
            op.timestamp_utc_ms == a.timestamp_utc_ms,
            "timestamp mismatch"
        );
        let parsed = DateTime::parse_from_rfc3339(&a.timestamp_utc_ms)?;
        ensure!(
            parsed.to_rfc3339_opts(SecondsFormat::Millis, true) == a.timestamp_utc_ms
                && a.timestamp_utc_ms.ends_with('Z'),
            "expected UTC ISO milliseconds"
        );
        ensure!(
            op.id == operation_id(&self.document, &a.scope, "main", &a.id),
            "operation id mismatch"
        );
        signing::verify(&self.document, a).with_context(|| format!("{} signature", a.kind))
    }

    pub(crate) fn receive(&mut self, operation: Operation) -> Result<()> {
        self.check(&operation)?;
        if let Some(existing) = self.operations().find(|op| op.id == operation.id) {
            // A reshuffle can re-append the same action with a different index,
            // skip and hash. It must never change what was signed.
            ensure!(
                existing.action == operation.action,
                "conflicting duplicate operation"
            );
            return Ok(());
        }
        self.journal.push(Record {
            operation,
            local_ordinal: None,
        });
        Ok(())
    }

    fn append_local(&mut self, action: Action, hash: String) -> Result<()> {
        let index = self
            .operations()
            .filter(|op| op.action.scope == action.scope)
            .count()
            .try_into()?;
        let op = Operation {
            id: operation_id(&self.document, &action.scope, "main", &action.id),
            timestamp_utc_ms: action.timestamp_utc_ms.clone(),
            action,
            index,
            hash,
            skip: 0,
            denied_reason: None,
            error: None,
            error_code: None,
            error_name: None,
        };
        self.check(&op)?;
        ensure!(
            !self.operations().any(|old| old.id == op.id),
            "action already recorded"
        );
        let ordinal = self
            .local_head()
            .checked_add(1)
            .context("local ordinal overflow")?;
        self.journal.push(Record {
            operation: op,
            local_ordinal: Some(ordinal),
        });
        Ok(())
    }

    /// Queue a signed offline edit. Invalid edits leave both state and outbox untouched.
    pub fn edit(&mut self, model: &mut Model, mut action: Action, signer: &Identity) -> Result<()> {
        ensure!(action.scope == "global", "only global edits are supported");
        let before = self.state(model)?;
        signer.sign(&self.document, &mut action, &state_hash(&before)?)?;
        let mut draft = self.clone();
        draft.append_local(action, String::new())?;
        let hash = state_hash(&draft.state(model)?)?;
        draft.journal.last_mut().unwrap().operation.hash = hash;
        *self = draft;
        Ok(())
    }

    pub fn state(&self, model: &mut Model) -> Result<Value> {
        self.replay(model)?.context("document not initialized yet")
    }

    fn genesis(&self) -> Result<Option<Value>> {
        let mut rows = self.operations().filter(|op| op.action.scope == "document");
        let Some(create) = rows.next() else {
            return Ok(None);
        };
        let input = &create.action.input;
        ensure!(
            create.action.kind == "CREATE_DOCUMENT"
                && input["documentId"] == self.document
                && input["model"] == self.model
                && input["branch"] == "main"
                && input["version"] == 0,
            "invalid creation for this document"
        );
        ensure!(
            input["protocolVersions"] == protocols(),
            "requires base-reducer 3 and signature 2 only"
        );
        let signing = &input["signing"];
        let nonce = signing["nonce"]
            .as_str()
            .context("missing creation nonce")?;
        let stamp = signing["createdAtUtcIso"]
            .as_str()
            .context("missing creation time")?;
        ensure!(
            signing["signature"] == self.document
                && signing["documentType"] == self.model
                && derived_id(&self.model, stamp, nonce)? == self.document,
            "invalid derived document id"
        );

        let Some(upgrade) = rows.next() else {
            return Ok(None);
        };
        ensure!(
            rows.next().is_none(),
            "only initial create and upgrade are supported"
        );
        let input = &upgrade.action.input;
        ensure!(
            upgrade.action.kind == "UPGRADE_DOCUMENT"
                && input["documentId"] == self.document
                && input["model"] == self.model
                && input["fromVersion"] == 0
                && input["toVersion"] == self.version,
            "unsupported upgrade"
        );
        let state = &input["initialState"];
        ensure!(
            state["document"]["version"] == self.version
                && state["document"]["hash"] == hash_descriptor()
                && state["global"].is_object()
                && state["auth"] == json!({"version":0,"grants":[]}),
            "unsupported initial state"
        );
        Ok(Some(state["global"].clone()))
    }

    pub(crate) fn replay(&self, model: &mut Model) -> Result<Option<Value>> {
        ensure!(
            model.id == self.model && model.version == self.version,
            "model or version mismatch"
        );
        let mut global: Vec<_> = self
            .operations()
            .map(|op| &op.action)
            .filter(|a| a.scope == "global")
            .collect();
        let Some(mut state) = self.genesis()? else {
            ensure!(
                global.is_empty(),
                "missing create or upgrade before global history"
            );
            return Ok(None);
        };
        // ISO UTC milliseconds and ASCII ids make this the v3 canonical order.
        // Operation id cannot break a further tie: it is derived from the action id.
        global.sort_by_key(|a| (&a.timestamp_utc_ms, &a.id));
        let mut earlier: HashSet<&str> = global.iter().map(|a| a.id.as_str()).collect();
        let mut retracted = HashSet::new();
        for action in global.iter().rev() {
            earlier.remove(action.id.as_str());
            if action.kind == "RETRACT" {
                let target = action.input["target"]
                    .as_str()
                    .context("missing retraction target")?;
                ensure!(
                    earlier.contains(target),
                    "only backward retractions are supported"
                );
                if !retracted.contains(action.id.as_str()) {
                    retracted.insert(target);
                }
            }
        }
        for a in global {
            if retracted.contains(a.id.as_str()) {
                continue;
            }
            match a.kind.as_str() {
                "RETRACT" | "NOOP" => continue,
                "UNDO" | "REDO" => bail!("v3 records RETRACT, not {}", a.kind),
                _ => {
                    state = model
                        .reduce(&state, a)
                        .with_context(|| format!("replay {}", a.kind))?
                }
            }
        }
        Ok(Some(state))
    }
}
