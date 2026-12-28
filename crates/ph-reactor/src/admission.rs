use crate::{
    Action, Creation, DocumentKey, HEAD, Job, Reactor, Row, Subject, WriteHandle, exceeded,
};
use anyhow::{Context, Result, ensure};
use ph_history::SubjectBindings;
use ph_identity::IdentityError;
use ph_rt::time::Instant;
use ph_signing::{RefusalCode, SignatureError};
use ph_wire::Fault;
use ph_wire::{AUTH, DOCUMENT, GLOBAL, LOCAL, Weight, parse_millis};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Implementations look up independent evidence, not an address asserted by
/// the signer. Failure in strict mode blocks admission before any mutation.
#[async_trait::async_trait]
pub trait SignerTrust: Send + Sync {
    async fn authorize(&self, action: &Action) -> Result<Option<String>>;
    /// Whether the host calls [`Reactor::name_signers`] for the documents in
    /// [`Reactor::unnamed`]. Then the reactor asks only about documents with a
    /// permission policy, and lists those with a signer that has no account. An
    /// answer that is missing now counts as no account until the next question.
    fn asks_again(&self) -> bool {
        false
    }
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
    /// The same for a request of this caller, who can then follow the job.
    LocalFor(Subject),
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
    /// The account that asked for the job. The receipt keeps it.
    #[serde(skip)]
    pub submitter: Option<String>,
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

/// Verify the last signature and any delegation that the action carries. The
/// result is the person that a valid delegation lets the key sign for.
pub fn check_signature(
    key: &DocumentKey,
    action: &Action,
    environment: Option<&str>,
) -> Result<Option<String>, SignatureError> {
    ph_signing::verify_for(&key.document_id, &key.branch, action)?;
    let delegation = ph_identity::verify_delegated_action(&json!(action), environment)
        .map_err(|error| unauthorized(key, action, format!("cannot be delegated: {error}")))?;
    let Some(delegation) = delegation else {
        return Ok(None);
    };
    if !delegation.covers(&key.document_id, action.input["workflowId"].as_str()) {
        let reason = "has a delegation for another resource";
        return Err(unauthorized(key, action, reason));
    }
    Ok(Some(delegation.person))
}

fn unauthorized(
    key: &DocumentKey,
    action: &Action,
    reason: impl std::fmt::Display,
) -> SignatureError {
    let code = RefusalCode::SignerUnauthorized;
    SignatureError::new(&key.document_id, &action.id, code, reason)
}

/// The id of a new document is a digest of its content, so a different id
/// could take over another document.
fn check_created_id(key: &DocumentKey, action: &Action) -> Result<(), SignatureError> {
    let input = &action.input;
    if action.kind != "CREATE_DOCUMENT" || input["protocolVersions"]["signature"] != 2 {
        return Ok(());
    }
    let signing = &input["signing"];
    let derived = match (
        input["model"].as_str(),
        signing["createdAtUtcIso"].as_str(),
        signing["nonce"].as_str(),
    ) {
        (Some(model), Some(created), Some(nonce)) => {
            ph_wire::document_id(model, created, nonce, &input["protocolVersions"]).ok()
        }
        _ => None,
    };
    if derived.is_some_and(|id| input["documentId"] == id) {
        return Ok(());
    }
    Err(SignatureError::new(
        &key.document_id,
        &action.id,
        RefusalCode::IdMismatch,
        "creates a document with an id that does not follow from its content",
    ))
}

/// What this server already accepted for a document. A peer can send it again,
/// for example to a server that was restored from a backup, long after the
/// signer's credential ended. Storing it again changes nothing, so the host is
/// not asked twice.
struct Stored(crate::execution::Log);
/// What the trust checks of one request already used.
#[derive(Default)]
struct Checks {
    /// The caller tries again by itself, so each signer gets one question.
    once: bool,
    stored: Option<Stored>,
    /// The time that failed attempts and the pauses after them took.
    lost: std::time::Duration,
}
const FIRST_TRUST_PAUSE: u32 = 100;

/// Nobody could tell the account of this signer. [`Reactor::ingest`] adds it to
/// a [`Fault::TRUST_UNAVAILABLE`]. Another document of the same signer has the
/// same value, which names no key and no account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnknownSigner(pub String);
impl std::fmt::Display for UnknownSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("no answer about the signer")
    }
}
impl UnknownSigner {
    fn about(action: &Action) -> Result<Self> {
        let signer = action.context.as_ref().map(|context| &context["signer"]);
        let user = signer.map(|signer| &signer["user"]);
        Ok(Self(ph_wire::digest(&json!([action.signer_key(), user]))?))
    }
}
/// The signers whose last question had no answer, and when that was.
pub(crate) type Silent = std::sync::Mutex<std::collections::BTreeMap<String, Instant>>;

impl Stored {
    fn accepted(&self, key: &DocumentKey, action: &Action) -> Option<Option<String>> {
        let id = action.operation_id(key);
        let mut rows = self.0.history.stream(&action.scope).iter();
        let row = rows.find(|row| row.id == id)?;
        row.action
            .same_signed_payload(action)
            .then(|| self.0.accounts.get(&id).cloned())
    }
}

impl Reactor {
    /// Direct submissions fail as a unit. During a peer load, the channel
    /// drops the refused action and may still process independently valid rows.
    fn verify_submission(
        &self,
        key: &DocumentKey,
        action: &Action,
        peer: bool,
    ) -> Result<Option<String>> {
        check_created_id(key, action)
            .and_then(|()| match peer {
                true => self.check_admitted(key, action),
                false => check_signature(key, action, Some(self.identity().did())),
            })
            .map_err(|error| self.refuse_signature(key, action, peer, error))
    }

    /// Check an operation that a peer sent. An error refuses only this one.
    pub fn verify_received(&self, row: &Row) -> Result<Option<String>> {
        self.check_time(row)?;
        let (key, action) = (row.context.key(), &row.operation.action);
        check_created_id(&key, action)
            .and_then(|()| self.check_received(&key, action))
            .map_err(|error| self.refuse_signature(&key, action, true, error))
    }

    fn check_time(&self, row: &Row) -> Result<()> {
        let Row { context, operation } = row;
        if operation.has_action_time()? {
            return Ok(());
        }
        let action = &operation.action;
        let refused = SignatureError::new(
            &context.document_id,
            &action.id,
            RefusalCode::TimestampMismatch,
            format!(
                "is stamped {} but its operation {}",
                action.timestamp_utc_ms, operation.timestamp_utc_ms
            ),
        );
        Err(self.refuse_signature(&context.key(), action, true, refused))
    }

    /// Report a refusal and give it the class that clients match. Do not
    /// attach inputs, signature material or credentials to the event.
    pub(crate) fn refuse_signature(
        &self,
        key: &DocumentKey,
        action: &Action,
        peer: bool,
        error: SignatureError,
    ) -> anyhow::Error {
        self.emit(crate::Event::SignatureRefused {
            key: key.clone(),
            scope: action.scope.clone(),
            action_id: error.action_id.clone(),
            path: if peer { "load" } else { "mutation" },
            code: error.code.as_str(),
            scheme: ph_signing::scheme(action),
        });
        anyhow::Error::new(error).context(Fault::INVALID_SIGNATURE)
    }

    /// Ask the host whether a key may sign as the account it names. A host that
    /// cannot answer now is not a refusal. Ask it again for a short time, and
    /// then let the caller try again. Nothing is accepted without an answer.
    async fn authorize(
        &self,
        key: &DocumentKey,
        action: &Action,
        peer: bool,
        checks: &mut Checks,
    ) -> Result<Option<String>> {
        let Some(trust) = &self.0.trust else {
            return Ok(None);
        };
        let known = |stored: &Option<Stored>| stored.as_ref()?.accepted(key, action);
        // After the first signer that the host does not know, a page of old
        // operations needs no further requests.
        if let Some(address) = known(&checks.stored) {
            return Ok(address);
        }
        // A host that asks again by itself also knows whom to ask about.
        let once = checks.once && !trust.asks_again();
        let signer = once.then(|| UnknownSigner::about(action)).transpose()?;
        let mut pause = FIRST_TRUST_PAUSE;
        loop {
            let started = Instant::now();
            let silent = signer.as_ref().is_some_and(|signer| self.is_silent(signer));
            let answer = match silent {
                true => Err(IdentityError::Unavailable.into()),
                false => trust.authorize(action).await,
            };
            let error = match answer {
                Ok(address) => return Ok(address),
                Err(error) => error,
            };
            let unanswered = matches!(
                error.downcast_ref(),
                None | Some(IdentityError::Unavailable)
            );
            if let Some(signer) = &signer
                && unanswered
                && !silent
            {
                self.note_silent(signer);
            }
            if peer && checks.stored.is_none() {
                checks.stored = Some(self.stored(key).await?);
                if let Some(address) = known(&checks.stored) {
                    return Ok(address);
                }
            }
            if !unanswered {
                let reason = "has a key that may not sign as its account";
                let refused = unauthorized(key, action, reason);
                return Err(self.refuse_signature(key, action, peer, refused));
            }
            if trust.asks_again() {
                // The operation is stored without an account, and the host asks
                // again. One signer must not hold up the rest of a drive.
                tracing::debug!(document = key.document_id, "{error:#}");
                return Ok(None);
            }
            checks.lost += started.elapsed();
            if signer.is_some() || checks.lost >= self.config().trust_retry {
                // One line is enough for all documents of a signer.
                if !silent {
                    tracing::warn!(
                        document = key.document_id,
                        "the signer of a write cannot be checked: {error:#}"
                    );
                }
                let error = match signer {
                    Some(signer) => error.context(signer),
                    None => error,
                };
                let text = "The server cannot check the signer now. Try again later.";
                return Err(error.context(Fault::TRUST_UNAVAILABLE.because(text)));
            }
            let started = Instant::now();
            crate::wait(pause).await;
            checks.lost += started.elapsed();
            pause = pause.saturating_mul(2);
        }
    }

    /// Whether somebody just asked about this signer for another document.
    fn is_silent(&self, UnknownSigner(signer): &UnknownSigner) -> bool {
        let silent = self.0.silent.lock();
        let silent = silent.unwrap_or_else(std::sync::PoisonError::into_inner);
        let asked = silent.get(signer);
        asked.is_some_and(|asked| asked.elapsed() < self.config().trust_retry)
    }
    fn note_silent(&self, UnknownSigner(signer): &UnknownSigner) {
        let limit = self.config().trust_retry;
        let silent = self.0.silent.lock();
        let mut silent = silent.unwrap_or_else(std::sync::PoisonError::into_inner);
        silent.retain(|_, asked| asked.elapsed() < limit);
        silent.insert(signer.clone(), Instant::now());
    }

    async fn stored(&self, key: &DocumentKey) -> Result<Stored> {
        let (_, head) = self.head(key).await?;
        Ok(Stored(self.log(key, head.as_ref()).await?))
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
                .with_context(|| Fault::MODEL_UNAVAILABLE.because(format!("{model} v{v}")))?,
            None => registry
                .latest(model)
                .with_context(|| Fault::MODEL_UNAVAILABLE.because(model))?,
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
            Fault::DOCUMENT_ALREADY_EXISTS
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
            ensure!(value.is_object(), "invalid creation receipt");
            let (size, most) = (Weight::measure(value)?.bytes(), self.config().max_job_bytes);
            let what = || format!("a creation receipt has {size} bytes");
            ensure!(size <= most, exceeded(what(), "maxJobBytes", most));
        }
        let mut input = self.prepare_input(key, actions, admission).await?;
        input.creation = Some(NewDocument { receipt });
        self.enqueue(vec![input], None)
            .await?
            .pop()
            .context("missing write handle")
    }

    /// Apply operations that a peer sent. Without an answer about a signer this
    /// fails at once with [`UnknownSigner`], because the peer or its channel tries
    /// again. For a moment, no other call asks about the same signer.
    pub async fn ingest(&self, peer: &str, rows: &[Row]) -> Result<Job> {
        ph_wire::validate_name(peer)?;
        let first = rows.first().context("missing incoming operations")?;
        let key = first.context.key();
        let kind = &first.context.document_type;
        let mut actions = Vec::with_capacity(rows.len());
        for r in rows {
            let action = &r.operation.action;
            self.check_time(r)?;
            r.check()?;
            ensure!(
                r.context.key() == key && r.context.document_type == *kind,
                "mixed document in ingest"
            );
            actions.push(action.clone());
        }
        let admission = Admission::Peer {
            channel: peer.into(),
            document_type: kind.clone(),
        };
        let checks = Checks {
            once: true,
            ..Checks::default()
        };
        let input = self.prepare_with(&key, actions, admission, checks).await?;
        let mut handles = self.enqueue(vec![input], None).await?;
        self.start(key);
        let handle = handles.pop().context("missing write handle")?;
        handle.written().await
    }
    pub(crate) async fn prepare_input(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
    ) -> Result<Input> {
        let checks = Checks::default();
        self.prepare_with(key, actions, admission, checks).await
    }
    async fn prepare_with(
        &self,
        key: &DocumentKey,
        mut actions: Vec<Action>,
        admission: Admission,
        mut checks: Checks,
    ) -> Result<Input> {
        key.validate()?;
        ensure!(
            !actions.is_empty(),
            "invalid action count: a job needs an action"
        );
        let most = self.config().max_actions;
        ensure!(
            actions.len() <= most,
            exceeded(
                format!("invalid action count: a job has {} actions", actions.len()),
                "maxActions",
                most
            )
        );
        if !matches!(admission, Admission::Peer { .. }) {
            actions.iter().try_for_each(crate::refusal::check_new)?;
        }
        let (size, most) = (
            Weight::measure(&actions)?.bytes(),
            self.config().max_job_bytes,
        );
        ensure!(
            size <= most,
            exceeded(format!("a job has {size} bytes"), "maxJobBytes", most)
        );
        ensure!(
            !self.store().is_purged(&key.document_id).await?,
            Fault::purged(&key.document_id)
        );
        self.check_space(key, &actions).await?;
        self.confirm_named(key, &actions).await?;
        let mut bindings = SubjectBindings::new();
        let local = matches!(admission, Admission::Local | Admission::LocalFor(_));
        let peer = matches!(admission, Admission::Peer { .. });
        self.reserve_names(key, &actions, peer).await?;
        if local {
            self.check_author()?;
        }
        let caller = match &admission {
            Admission::Local | Admission::LocalFor(_) => self.subject(),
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
        let named = local || self.needs_names(key, &actions).await?;
        let mut auth_stamp = stored["lastAuth"].as_i64().unwrap_or_default();
        for action in &mut actions {
            action.validate()?;
            let target = action.write_key(key);
            target.validate()?;
            let redirected = target != *key;
            ensure!(
                target == *key || !matches!(admission, Admission::Peer { .. }),
                Fault::INVALID_SIGNATURE.because("peer operation target mismatch")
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
            let unsigned = local
                && action
                    .context
                    .as_ref()
                    .is_none_or(|c| c.get("signer").is_none_or(Value::is_null));
            if unsigned {
                if action.scope == AUTH {
                    let time = parse_millis(&action.timestamp_utc_ms)?;
                    let own = action.own_time().is_some();
                    auth_stamp = time.max(auth_stamp.saturating_add(1));
                    action.set_own_time(auth_stamp)?;
                    if !own {
                        action.keep_time();
                    }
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
            } else {
                action.keep_time();
            }
            // Nobody needs a proof of the signature that was just made here. It
            // is the only one, so there is no delegation either.
            let delegated = match unsigned {
                true => check_created_id(key, action)
                    .map(|()| None)
                    .map_err(|error| self.refuse_signature(key, action, peer, error))?,
                false => self.verify_submission(key, action, peer)?,
            };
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
            } else if named || redirected {
                self.authorize(key, action, peer, &mut checks).await?
            } else {
                None
            };
            if let Some(verified) = address {
                bindings.insert(action.operation_id(key), verified);
            }
        }
        let (source_peer, document_type, submitter) = match admission {
            Admission::Peer {
                channel,
                document_type,
            } => (Some(channel), Some(document_type), None),
            Admission::Client(caller) | Admission::LocalFor(caller) => (None, None, caller.address),
            Admission::Local => (None, None, None),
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
            submitter,
        })
    }
}
