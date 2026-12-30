use crate::{
    Action, Arrival, Boxed, Creation, DocumentKey, Job, Reactor, Row, Subject, WriteHandle,
    execution::Head,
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
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

/// Implementations look up independent evidence, not an address asserted by
/// the signer. Failure in strict mode blocks admission before any mutation.
#[async_trait::async_trait]
pub trait SignerTrust: Send + Sync {
    async fn authorize(&self, action: &Action) -> Result<Option<String>>;
    /// The same answer, if the host has it without a question to a service.
    fn known(&self, _action: &Action) -> Option<Result<Option<String>>> {
        None
    }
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

/// The head of a document and its revision.
pub(crate) type Seen = Option<(u64, Arc<Head>)>;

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
    /// The receipt keeps this too.
    #[serde(skip)]
    pub arrived: Option<Arrival>,
    /// What the admission read, if it needed it. Only a job that runs at once
    /// has it, and does not read it again. The guard of the revision refuses its
    /// commit if somebody else was faster. That job then decided once for
    /// nothing, which costs less than a look at the revision for every job. An
    /// error has no such guard, see `has_old_head`.
    #[serde(skip)]
    pub head: Seen,
    /// Only [`Reactor::import_history`] sets this. Such an input is never in a
    /// queue.
    #[serde(skip)]
    pub import: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct NewDocument {
    pub receipt: Option<Value>,
}

/// A job with more actions than this can keep an executor busy for many
/// seconds, whatever its document has.
const MANY: usize = 100;
/// The same for the operations of a peer. A page has this many, and comes again
/// if it does not end, so it can run at once like a small edit.
const PAGE: usize = 128;

impl Input {
    /// See `Scheduler::large`. A few actions are also large on a large state,
    /// but only the executor reads that, see `Reactor::check_room`.
    pub(crate) fn is_large(&self) -> bool {
        let most = match self.source_peer {
            Some(_) => PAGE,
            None => MANY,
        };
        self.actions.len() > most
    }
    pub(crate) fn queues(&self) -> std::collections::BTreeSet<DocumentKey> {
        std::iter::once(self.key.clone())
            .chain(self.actions.iter().map(|a| a.write_key(&self.key)))
            .collect()
    }
}

/// The part of an action that names its signer and any delegation. The input
/// can be large, and nobody looks for them there.
fn signer_part(action: &Action) -> Value {
    json!({"type": action.kind, "context": action.context})
}

/// Verify the last signature and any delegation that the action carries. The
/// result is the person that a valid delegation lets the key sign for.
pub fn check_signature(
    key: &DocumentKey,
    action: &Action,
    environment: Option<&str>,
) -> Result<Option<String>, SignatureError> {
    ph_signing::verify_for(&key.document_id, &key.branch, action)?;
    let delegation = ph_identity::verify_delegated_action(&signer_part(action), environment)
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
pub(crate) struct Checks<'a> {
    /// The caller tries again by itself, so each signer gets one question.
    once: bool,
    /// The only answers that such a caller wants to use.
    answers: Option<&'a Answers>,
    stored: Option<Stored>,
    /// See [`Input::import`].
    import: bool,
    /// The time that failed attempts and the pauses after them took.
    lost: std::time::Duration,
}
impl Checks<'_> {
    /// See [`Input::import`].
    pub fn of_an_import() -> Self {
        Self {
            import: true,
            ..Self::default()
        }
    }
}
const FIRST_TRUST_PAUSE: u32 = 100;

/// Nobody could tell the account of this signer. [`Reactor::ingest`] adds it to
/// a [`Fault::TRUST_UNAVAILABLE`]. Another document of the same signer has the
/// same value, which names no key and no account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnknownSigner {
    pub signer: String,
    /// False if nobody asked, because another signer had no answer.
    pub asked: bool,
}
impl std::fmt::Display for UnknownSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("no answer about the signer")
    }
}
fn signer_of(action: &Action) -> Result<String> {
    let signer = action.context.as_ref().map(|context| &context["signer"]);
    let user = signer.map(|signer| &signer["user"]);
    ph_wire::digest(&json!([action.signer_key(), user]))
}
/// Whether the host could not answer now. Any other error is a refusal.
fn is_unanswered(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref(),
        None | Some(IdentityError::Unavailable)
    )
}

/// The signers that [`Reactor::ask`] asks about.
#[derive(Debug, Default)]
pub struct Questions(BTreeMap<String, Action>);
impl Questions {
    /// Returns the signer of this action, as in [`UnknownSigner`]. `None` if
    /// the action has a delegation, because nobody has to ask then.
    pub fn add(&mut self, action: &Action) -> Result<Option<String>> {
        let delegation = ph_identity::verify_delegated_action(&signer_part(action), None);
        if matches!(delegation, Ok(Some(_))) {
            return Ok(None);
        }
        let signer = signer_of(action)?;
        let known = self.0.entry(signer.clone());
        known.or_insert_with(|| action.clone());
        Ok(Some(signer))
    }
}
/// What the host said about some signers.
#[derive(Debug, Default)]
pub struct Answers(BTreeMap<String, Answer>);
#[derive(Debug)]
enum Answer {
    Account(Option<String>),
    Refused,
    Silent,
}
impl Answers {
    /// Whether the host could not answer about this signer. `None` if nobody
    /// asked.
    pub fn is_silent(&self, signer: &str) -> Option<bool> {
        let answer = self.0.get(signer)?;
        Some(matches!(answer, Answer::Silent))
    }
    /// Whether there was a signer about whom the host could not answer. Others
    /// can have no question because of it.
    pub fn has_silence(&self) -> bool {
        let mut answers = self.0.values();
        answers.any(|answer| matches!(answer, Answer::Silent))
    }
    fn get(&self, signer: &str) -> Option<Result<Option<String>>> {
        Some(match self.0.get(signer)? {
            Answer::Account(account) => Ok(account.clone()),
            Answer::Refused => Err(IdentityError::NotAdmitted.into()),
            Answer::Silent => Err(IdentityError::Unavailable.into()),
        })
    }
}
/// How many questions [`Reactor::ask`] has open at the same time.
const SIDE_BY_SIDE: usize = 16;
/// How often `trust_retry` fits into the time in which [`Reactor::ingest`] asks
/// nobody after a question without an answer.
const QUIET: u32 = 15;
/// The signers whose last question had no answer, and when that was.
pub(crate) type Silent = Mutex<BTreeMap<String, Instant>>;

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

    /// The same question for the marker of an erasure, which is no edit.
    pub(crate) async fn check_marker_signer(&self, id: &str, action: &Action) -> Result<()> {
        let key = DocumentKey::main(id);
        let mut checks = Checks::default();
        self.authorize(&key, action, true, &mut checks).await?;
        Ok(())
    }
    /// Ask the host whether a key may sign as the account it names. A host that
    /// cannot answer now is not a refusal. Ask it again for a short time, and
    /// then let the caller try again. Nothing is accepted without an answer.
    async fn authorize(
        &self,
        key: &DocumentKey,
        action: &Action,
        peer: bool,
        checks: &mut Checks<'_>,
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
        let signer = once.then(|| signer_of(action)).transpose()?;
        let mut pause = FIRST_TRUST_PAUSE;
        loop {
            let started = Instant::now();
            let answer = match &signer {
                Some(signer) => self.ask_once(action, signer, checks.answers).await,
                None => Some(trust.authorize(action).await),
            };
            let asked = answer.is_some();
            let error = match answer {
                Some(Ok(address)) => return Ok(address),
                Some(Err(error)) => error,
                None => IdentityError::Unavailable.into(),
            };
            if peer && checks.stored.is_none() {
                checks.stored = Some(self.stored(key).await?);
                if let Some(address) = known(&checks.stored) {
                    return Ok(address);
                }
            }
            if !is_unanswered(&error) {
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
                let error = match signer {
                    Some(signer) => error.context(UnknownSigner { signer, asked }),
                    None => {
                        tracing::warn!(
                            document = key.document_id,
                            "the signer of a write cannot be checked: {error:#}"
                        );
                        error
                    }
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

    /// The answer for a caller that tries again by itself, or `None` if nobody
    /// asked. Such a caller can hold up others, so it waits for a service that
    /// is away only once, and not for each signer.
    async fn ask_once(
        &self,
        action: &Action,
        signer: &str,
        answers: Option<&Answers>,
    ) -> Option<Result<Option<String>>> {
        let trust = self.0.trust.as_ref()?;
        if let Some(known) = trust.known(action) {
            return Some(known);
        }
        if let Some(answers) = answers {
            return answers.get(signer);
        }
        match self.last_silence(signer) {
            Some(true) => return Some(Err(IdentityError::Unavailable.into())),
            Some(false) => return None,
            None => {}
        }
        let answer = trust.authorize(action).await;
        if let Err(error) = &answer
            && is_unanswered(error)
        {
            self.note_silence(signer, error);
        }
        Some(answer)
    }
    /// Ask about these signers in their order, some of them at the same time,
    /// for [`Reactor::ingest_with`]. After a question without an answer no
    /// others begin, so a service that is away holds this up only once. Each
    /// question leaves `questions`, so nobody asks it twice.
    pub async fn ask(&self, signers: &[String], questions: &mut Questions, answers: &mut Answers) {
        let Some(trust) = &self.0.trust else {
            return;
        };
        let mut signers = signers.iter();
        loop {
            let next = signers.by_ref();
            let next = next.filter_map(|signer| questions.0.remove_entry(signer));
            let next: Vec<_> = next.take(SIDE_BY_SIDE).collect();
            if next.is_empty() {
                return;
            }
            let mut round = vec![];
            for (signer, action) in next {
                let (trust, recent) = (trust.clone(), self.is_silent(&signer));
                round.push(async move {
                    let answer = match trust.known(&action) {
                        Some(known) => Some(known),
                        None if recent => None,
                        None => Some(trust.authorize(&action).await),
                    };
                    (signer, answer)
                });
            }
            let mut silent = false;
            for (signer, answer) in futures::future::join_all(round).await {
                let answer = match answer {
                    Some(Ok(account)) => Answer::Account(account),
                    Some(Err(error)) if is_unanswered(&error) => {
                        self.note_silence(&signer, &error);
                        Answer::Silent
                    }
                    Some(Err(_)) => Answer::Refused,
                    None => Answer::Silent,
                };
                silent |= matches!(answer, Answer::Silent);
                answers.0.insert(signer, answer);
            }
            if silent {
                return;
            }
            // The service is back.
            self.silences().clear();
        }
    }
    fn silences(&self) -> MutexGuard<'_, BTreeMap<String, Instant>> {
        let silences = self.0.silent.lock();
        silences.unwrap_or_else(PoisonError::into_inner)
    }
    /// Whether somebody just asked about this signer.
    fn is_silent(&self, signer: &str) -> bool {
        let limit = self.config().trust_retry;
        let silences = self.silences();
        silences.get(signer).is_some_and(|at| at.elapsed() < limit)
    }
    /// Whether the last question without an answer was about this signer. `None`
    /// if there was none for a while.
    fn last_silence(&self, signer: &str) -> Option<bool> {
        let limit = self.config().trust_retry.saturating_mul(QUIET);
        let mut silences = self.silences();
        silences.retain(|_, at| at.elapsed() < limit);
        (!silences.is_empty()).then(|| silences.contains_key(signer))
    }
    fn note_silence(&self, signer: &str, error: &anyhow::Error) {
        tracing::warn!("the signer of received operations cannot be checked: {error:#}");
        self.silences().insert(signer.to_owned(), Instant::now());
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
        let handle = self.submit_awaited(key, actions, Admission::Local).await?;
        handle.readable().await
    }

    /// Store a job and start it. The job can still come after its caller went
    /// away, so send an edit again with the same action IDs.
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
        let prepared = self.prepare_creation(key, actions, Admission::Local, None);
        self.submit_input(prepared.await?.0, None).await
    }
    /// A typed application must not send a command under a different version
    /// if an upgrade wins the race before the durable job executes.
    pub async fn submit_bound(
        &self,
        key: &DocumentKey,
        expected: ph_model::ModelVersion,
        actions: Vec<Action>,
    ) -> Result<WriteHandle> {
        let input = self.prepare_bound(key, expected, actions).await?;
        self.submit_input(input, None).await
    }
    pub async fn accept_bound(
        &self,
        key: &DocumentKey,
        expected: ph_model::ModelVersion,
        actions: Vec<Action>,
    ) -> Result<WriteHandle> {
        let input = self.prepare_bound(key, expected, actions).await?;
        self.enqueue_one(input, None).await
    }
    async fn prepare_bound(
        &self,
        key: &DocumentKey,
        expected: ph_model::ModelVersion,
        actions: Vec<Action>,
    ) -> Result<Input> {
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
        Ok(input)
    }
    pub async fn submit_as(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
    ) -> Result<WriteHandle> {
        let input = self.prepare_input(key, actions, admission).await?;
        self.submit_input(input, None).await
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
        self.enqueue_one(input, None).await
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
        let prepared = self.prepare_creation(key, actions, admission, receipt);
        self.enqueue_one(prepared.await?.0, None).await
    }
    /// Like [`Reactor::accept_creation`], for a caller that waits for the end of
    /// the job, see [`Reactor::submit_awaited`]. The document and its receipt
    /// then need one commit. After an error, see [`Reactor::unanswered`].
    pub async fn create_awaited(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
        receipt: Option<Value>,
    ) -> Result<WriteHandle> {
        let prepared = self.prepare_creation(key, actions, admission, receipt);
        let (input, seen) = prepared.await?;
        self.admit_awaited(key, input, seen, None).await
    }
    async fn prepare_creation(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
        receipt: Option<Value>,
    ) -> Result<(Input, Seen)> {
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
            ensure!(size <= most, self.exceeded(what(), "maxJobBytes", most));
        }
        let prepared = self.prepare_with(key, actions, admission, Checks::default());
        let (mut input, seen) = prepared.await?;
        input.creation = Some(NewDocument { receipt });
        Ok((input, seen))
    }

    /// Apply operations that a peer sent. Without an answer about a signer this
    /// fails at once with [`UnknownSigner`], because the peer or its channel tries
    /// again. For a while, no other call asks a question then.
    pub async fn ingest(&self, peer: &str, rows: &[Row]) -> Result<Job> {
        self.ingest_with(peer, rows, None, None).await
    }
    /// The same with the answers of [`Reactor::ask`], and then this asks nobody.
    /// `arrived` is for a change that came together with others.
    pub async fn ingest_with(
        &self,
        peer: &str,
        rows: &[Row],
        answers: Option<&Answers>,
        arrived: Option<Arrival>,
    ) -> Result<Job> {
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
            answers,
            ..Checks::default()
        };
        let prepared = self.prepare_with(&key, actions, admission, checks);
        let (mut input, seen) = prepared.await?;
        input.arrived = arrived;
        let handle = self.admit_awaited(&key, input, seen, None).await?;
        handle.written().await
    }
    pub(crate) async fn prepare_input(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
    ) -> Result<Input> {
        let checks = Checks::default();
        let prepared = self.prepare_with(key, actions, admission, checks);
        Ok(prepared.await?.0)
    }
    /// Also gives the head that it read. Only a job that runs at once can use
    /// it. A job that waits must not keep it: a batch has many, and each head has
    /// the whole state of a document.
    pub(crate) fn prepare_with<'a>(
        &'a self,
        key: &'a DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
        checks: Checks<'a>,
    ) -> Boxed<'a, (Input, Seen)> {
        Box::pin(self.check_input(key, actions, admission, checks))
    }
    async fn check_input(
        &self,
        key: &DocumentKey,
        mut actions: Vec<Action>,
        admission: Admission,
        mut checks: Checks<'_>,
    ) -> Result<(Input, Seen)> {
        key.validate()?;
        ensure!(
            !actions.is_empty(),
            "invalid action count: a job needs an action"
        );
        if !checks.import {
            self.check_action_count(actions.len())?;
        }
        if !matches!(admission, Admission::Peer { .. }) {
            actions.iter().try_for_each(crate::refusal::check_new)?;
        }
        // A peer gets the operations of an import in pages, but never a part of one.
        let (what, jobs) = match checks.import {
            true => ("an operation of the file", actions.chunks(1)),
            false => ("a job", actions.chunks(actions.len())),
        };
        let most = self.config().max_job_bytes;
        for job in jobs {
            let size = Weight::measure(&job)?.bytes();
            ensure!(
                size <= most,
                self.exceeded(format!("{what} has {size} bytes"), "maxJobBytes", most)
            );
        }
        ensure!(
            !self.store().is_purged(&key.document_id).await?,
            Fault::purged(&key.document_id)
        );
        self.check_space(key, &actions).await?;
        self.confirm_named(key, &actions).await?;
        let mut bindings = SubjectBindings::new();
        let local = matches!(admission, Admission::Local | Admission::LocalFor(_));
        let peer = matches!(admission, Admission::Peer { .. });
        if local {
            self.check_author()?;
        }
        let caller = match &admission {
            Admission::Local | Admission::LocalFor(_) => self.subject(),
            Admission::Client(s) => s.clone(),
            Admission::Peer { .. } => Subject::default(),
        };
        let stored = if local {
            let (revision, head) = self.head(key).await?;
            head.map(|head| (revision, Arc::new(head)))
        } else {
            None
        };
        let named = local || self.needs_names(key, &actions).await?;
        let last_auth = stored.as_ref().and_then(|(_, head)| head.last_auth);
        let mut auth_stamp = last_auth.unwrap_or_default();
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
                    foreign = self.head(key).await?.1;
                    foreign.as_ref()
                } else {
                    stored.as_ref().map(|(_, head)| head.as_ref())
                };
                let previous = current
                    .and_then(|head| head.document.hashes.get(&action.scope))
                    .map_or("", String::as_str);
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
            let signer = Subject::from_verified_action(&signer_part(action));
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
        // The other servers keep a name for a while, so nobody asks them for an
        // action that is refused here.
        self.reserve_names(key, &actions, peer).await?;
        let (source_peer, document_type, submitter) = match admission {
            Admission::Peer {
                channel,
                document_type,
            } => (Some(channel), Some(document_type), None),
            Admission::Client(caller) | Admission::LocalFor(caller) => (None, None, caller.address),
            Admission::Local => (None, None, None),
        };
        let input = Input {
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
            arrived: None,
            head: None,
            import: checks.import,
        };
        Ok((input, stored))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_input_of_an_action_is_not_copied_for_its_signer() -> Result<()> {
        let key = DocumentKey::main("document");
        let input = json!({"goal": "g".repeat(1 << 20)});
        let mut action = Action::new("SET_GOAL", input);
        let signer = ph_signing::Identity::ephemeral();
        signer.sign_for(&key.document_id, &key.branch, &mut action, "")?;
        let part = signer_part(&action);
        assert!(part.to_string().len() < 4096);
        let subject = Subject::from_verified_action(&part);
        assert_eq!(subject.key.as_deref(), Some(signer.did()));
        assert_eq!(check_signature(&key, &action, None)?, None);
        Ok(())
    }
}
