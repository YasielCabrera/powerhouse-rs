use crate::{Action, Creation, DocumentKey, HEAD, Job, Reactor, Row, Subject, WriteHandle};
use anyhow::{Context, Result, ensure};
use ph_history::SubjectBindings;
use ph_signing::verify_for;
use ph_wire::{AUTH, DOCUMENT, GLOBAL, LOCAL, millis_iso, parse_millis};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Implementations look up independent evidence, not an address asserted by
/// the signer. Failure in strict mode blocks admission before any mutation.
#[async_trait::async_trait]
pub trait SignerTrust: Send + Sync {
    async fn authorize(&self, action: &Action) -> Result<Option<String>>;
}
#[async_trait::async_trait]
impl<F> SignerTrust for F
where
    F: Fn(&Action) -> Result<Option<String>> + Send + Sync,
{
    async fn authorize(&self, action: &Action) -> Result<Option<String>> {
        self(action)
    }
}

#[derive(Clone, Debug)]
pub enum Admission {
    /// Trusted host code may ask the local signing key to author an action.
    Local,
    /// A direct request carries the caller's signed actions.
    Client(Subject),
    /// A peer forwards historical edits by independent signers.
    Peer {
        channel: String,
        document_type: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Input {
    pub key: DocumentKey,
    pub actions: Vec<Action>,
    pub bindings: SubjectBindings,
    pub source_peer: Option<String>,
    pub document_type: Option<String>,
    pub parents: Vec<String>,
    /// Document queues to wake at a terminal dependency boundary.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub successors: Vec<DocumentKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_version: Option<ph_model::ModelVersion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creation: Option<NewDocument>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct NewDocument {
    pub receipt: Option<Value>,
}

impl Input {
    pub(crate) fn queues(&self) -> std::collections::BTreeSet<DocumentKey> {
        std::iter::once(self.key.clone())
            .chain(self.actions.iter().map(|a| a.write_key(&self.key)))
            .collect()
    }
}

pub fn check_signature(
    key: &DocumentKey,
    action: &Action,
    environment: Option<&str>,
) -> Result<Option<String>> {
    let count = action
        .context
        .as_ref()
        .and_then(|v| v["signer"]["signatures"].as_array())
        .map(Vec::len);
    if count == Some(2) {
        ph_signing::verify_delegated_tuple(&key.document_id, &key.branch, action)?;
        let delegation = ph_identity::verify_delegated_action(&json!(action), environment)?
            .context("missing delegation")?;
        ensure!(
            delegation.resource == key.document_id
                || delegation
                    .resource
                    .strip_prefix(&key.document_id)
                    .and_then(|s| s.strip_prefix("/workflow:"))
                    .is_some_and(|id| !id.is_empty()
                        && !id.contains('/')
                        && action.input["workflowId"]
                            .as_str()
                            .is_none_or(|target| target == id)),
            "delegated resource mismatch"
        );
        return Ok(Some(delegation.person));
    }
    verify_for(&key.document_id, &key.branch, action)?;
    ph_identity::verify_delegated_action(&json!(action), None)?;
    Ok(None)
}

impl Reactor {
    /// Direct submissions fail as a unit. During a peer load, the channel
    /// drops the refused action and may still process independently valid rows.
    /// Do not attach inputs, signature material or credentials to the event.
    pub fn verify_submission(
        &self,
        key: &DocumentKey,
        action: &Action,
        peer: bool,
    ) -> Result<Option<String>> {
        let environment = (!peer).then_some(self.identity().did());
        check_signature(key, action, environment)
            .inspect_err(|err| {
                let code = match err.to_string().as_str() {
                    "signed action hash mismatch" => "HASH_MISMATCH",
                    "unsigned v2 action" => "UNSIGNED",
                    "mismatched signing key" => "SIGNER_MISMATCH",
                    _ => "INVALID_SIGNATURE",
                };
                self.emit(crate::Event::SignatureRefused {
                    key: key.clone(),
                    scope: action.scope.clone(),
                    action_id: action.id.clone(),
                    path: if peer { "load" } else { "mutation" },
                    code,
                });
            })
            .context("InvalidSignatureError")
    }

    pub async fn create(&self, model: &str, creation: Creation) -> Result<WriteHandle> {
        self.create_at(model, None, creation).await
    }
    /// Resolve an explicit version without silently upgrading during a rollout.
    pub async fn create_at(
        &self,
        model: &str,
        version: Option<u32>,
        creation: Creation,
    ) -> Result<WriteHandle> {
        let registry = self.registry();
        let descriptor = match version {
            Some(v) => registry
                .get(model, v)
                .with_context(|| format!("ModelUnavailable: {model} v{v}"))?,
            None => registry
                .latest(model)
                .with_context(|| format!("ModelUnavailable: {model}"))?,
        };
        let created = creation.prepare(descriptor, self.identity())?;
        self.submit(&created.key, created.actions).await
    }
    pub async fn execute(&self, key: &DocumentKey, actions: Vec<Action>) -> Result<Job> {
        self.submit(key, actions).await?.readable().await
    }

    pub async fn submit(&self, key: &DocumentKey, actions: Vec<Action>) -> Result<WriteHandle> {
        self.submit_as(key, actions, Admission::Local).await
    }
    /// An explicit create of a user-supplied draft is never an idempotent
    /// history replay. Reject known IDs early and guard the durable write
    /// against concurrent creates of the same document.
    pub async fn submit_creation(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
    ) -> Result<WriteHandle> {
        ensure!(
            !self.is_document_id_taken(&key.document_id).await?,
            "DocumentAlreadyExistsError"
        );
        let handle = self
            .accept_creation(key, actions, Admission::Local, None)
            .await?;
        self.start(key.clone());
        Ok(handle)
    }
    /// A typed application must not send a command under a different version
    /// if an upgrade wins the race before the durable job executes.
    pub async fn submit_bound(
        &self,
        key: &DocumentKey,
        expected: ph_model::ModelVersion,
        actions: Vec<Action>,
    ) -> Result<WriteHandle> {
        let handle = self.accept_bound(key, expected, actions).await?;
        self.start(key.clone());
        Ok(handle)
    }
    pub async fn accept_bound(
        &self,
        key: &DocumentKey,
        expected: ph_model::ModelVersion,
        actions: Vec<Action>,
    ) -> Result<WriteHandle> {
        let registry = self.registry();
        let model = expected.resolve(&registry)?;
        for action in &actions {
            let op = model
                .operation(&action.kind)
                .context("unknown bound command")?;
            ensure!(
                op["scope"] == action.scope,
                "unexpected scope in bound command"
            );
        }
        let mut input = self.prepare_input(key, actions, Admission::Local).await?;
        input.model_version = Some(expected);
        self.enqueue(vec![input], None)
            .await?
            .pop()
            .context("missing write handle")
    }
    pub async fn submit_as(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
    ) -> Result<WriteHandle> {
        let handle = self.accept(key, actions, admission).await?;
        self.start(key.clone());
        Ok(handle)
    }
    /// Commit the durable input only. An external executor may call `run` or
    /// `recover` later, even from a new process.
    pub async fn accept(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
    ) -> Result<WriteHandle> {
        let input = self.prepare_input(key, actions, admission).await?;
        self.enqueue(vec![input], None)
            .await?
            .pop()
            .context("missing write handle")
    }

    /// Atomically require a fresh document at execution and, on success,
    /// persist a local receipt with its operations. This distinguishes API
    /// creation from idempotent replay. Scheduling works like `accept`.
    pub async fn accept_creation(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
        receipt: Option<Value>,
    ) -> Result<WriteHandle> {
        ensure!(
            !matches!(admission, Admission::Peer { .. }),
            "creation requires a direct submission"
        );
        ensure!(
            actions.first().is_some_and(|a| a.scope == DOCUMENT
                && a.kind == "CREATE_DOCUMENT"
                && a.write_key(key) == *key)
                && !actions.iter().skip(1).any(|a| a.kind == "CREATE_DOCUMENT"),
            "invalid creation job"
        );
        if let Some(value) = &receipt {
            ensure!(
                value.is_object()
                    && serde_json::to_vec(value)?.len() <= self.config().max_job_bytes,
                "invalid creation receipt"
            );
        }
        let mut input = self.prepare_input(key, actions, admission).await?;
        input.creation = Some(NewDocument { receipt });
        self.enqueue(vec![input], None)
            .await?
            .pop()
            .context("missing write handle")
    }

    pub async fn ingest(&self, peer: &str, rows: &[Row]) -> Result<Job> {
        ph_wire::validate_name(peer)?;
        let first = rows.first().context("missing incoming operations")?;
        let key = first.context.key();
        let kind = &first.context.document_type;
        let mut actions = Vec::with_capacity(rows.len());
        for r in rows {
            r.check()?;
            ensure!(
                r.context.key() == key && r.context.document_type == *kind,
                "mixed document in ingest"
            );
            actions.push(r.operation.action.clone());
        }
        let handle = self
            .submit_as(
                &key,
                actions,
                Admission::Peer {
                    channel: peer.into(),
                    document_type: kind.clone(),
                },
            )
            .await?;
        handle.written().await
    }
    pub(crate) async fn prepare_input(
        &self,
        key: &DocumentKey,
        mut actions: Vec<Action>,
        admission: Admission,
    ) -> Result<Input> {
        key.validate()?;
        ensure!(
            !actions.is_empty() && actions.len() <= self.config().max_actions,
            "invalid action count"
        );
        ensure!(
            serde_json::to_vec(&actions)?.len() <= self.config().max_job_bytes,
            "job size limit exceeded"
        );
        ensure!(
            !self.store().is_purged(&key.document_id).await?,
            "DocumentPurgedError"
        );
        let mut bindings = SubjectBindings::new();
        let local = matches!(admission, Admission::Local);
        if local {
            self.check_author()?;
        }
        let caller = match &admission {
            Admission::Local => self.subject(),
            Admission::Client(s) => s.clone(),
            Admission::Peer { .. } => Subject::default(),
        };
        let stored = if local {
            self.store()
                .get(HEAD, &key.storage_key())
                .await?
                .value
                .unwrap_or_default()
        } else {
            Value::Null
        };
        let mut auth_stamp = stored["lastAuth"].as_i64().unwrap_or_default();
        for action in &mut actions {
            action.validate()?;
            let target = action.write_key(key);
            target.validate()?;
            let redirected = target != *key;
            ensure!(
                target == *key || !matches!(admission, Admission::Peer { .. }),
                "InvalidSignatureError: peer operation target mismatch"
            );
            let key = &target;
            ensure!(
                matches!(
                    action.scope.as_str(),
                    DOCUMENT | AUTH | GLOBAL | LOCAL | ph_wire::HEADER
                ),
                "unknown scope"
            );
            if action.scope == ph_wire::HEADER {
                ensure!(
                    matches!(action.kind.as_str(), "SET_SLUG" | "SET_PREFERRED_EDITOR"),
                    "invalid header action"
                );
            }
            if local
                && action
                    .context
                    .as_ref()
                    .is_none_or(|c| c.get("signer").is_none_or(Value::is_null))
            {
                if action.scope == AUTH {
                    auth_stamp =
                        parse_millis(&action.timestamp_utc_ms)?.max(auth_stamp.saturating_add(1));
                    action.timestamp_utc_ms = millis_iso(auth_stamp)?;
                }
                let foreign;
                let current = if redirected {
                    foreign = self
                        .store()
                        .get(HEAD, &key.storage_key())
                        .await?
                        .value
                        .unwrap_or_default();
                    &foreign
                } else {
                    &stored
                };
                let previous = current["document"]["hashes"][&action.scope]
                    .as_str()
                    .unwrap_or_default();
                self.identity()
                    .sign_for(&key.document_id, &key.branch, action, previous)?;
            }
            let delegated =
                self.verify_submission(key, action, matches!(admission, Admission::Peer { .. }))?;
            if action.kind == "CREATE_DOCUMENT" {
                ph_wire::check_genesis(key, action)?;
            }
            let signer = Subject::from_verified_action(&json!(action));
            if matches!(admission, Admission::Client(_)) && caller.key.is_some() {
                ensure!(
                    caller.key == signer.key,
                    "caller does not match action signer"
                );
            }
            let address = if delegated.is_some() {
                delegated
            } else if caller.key.is_some() && caller.key == signer.key && caller.address.is_some() {
                ensure!(
                    caller
                        .address
                        .as_ref()
                        .zip(signer.address.as_ref())
                        .is_some_and(|(a, b)| a.eq_ignore_ascii_case(b)),
                    "account does not match action signer"
                );
                caller.address.clone()
            } else if let Some(trust) = &self.0.trust {
                trust.authorize(action).await?
            } else {
                None
            };
            if let Some(verified) = address {
                bindings.insert(action.operation_id(key), verified);
            }
        }
        let (source_peer, document_type) = match admission {
            Admission::Peer {
                channel,
                document_type,
            } => (Some(channel), Some(document_type)),
            _ => (None, None),
        };
        Ok(Input {
            key: key.clone(),
            actions,
            bindings,
            source_peer,
            document_type,
            parents: vec![],
            successors: vec![],
            model_version: None,
            creation: None,
        })
    }
}
