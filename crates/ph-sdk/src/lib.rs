//! Rust application surface over the embedded Reactor.
#![warn(missing_docs)]
pub mod access;
pub use access::{Grant, Principal, Roster, Sharing};
mod archive;
mod binding;
pub use binding::{BoundDocument, BoundState, Command, DocumentModel, Field, with_typename};
mod job_info;
pub use job_info::{graphql_job, job_info};
mod registry;
pub use registry::{
    ModelChange, ModelCheck, ModelPolicy, ModelReport, ModelSet, check_models, compare_models,
    model_set, used_models,
};
mod dispatch;
mod draft;
pub use dispatch::{DispatchOutcome, RejectedAction};
mod changes;
mod deletion;
mod drives;
mod relationships;
mod upgrades;
pub use upgrades::{Upgrade, UpgradeOptions, upgrade_with};
mod write_set;
pub use deletion::{deletion_plan, removal_plan};
pub use write_set::WriteSet;
pub mod rebuild;
pub mod seed;
mod subscriptions;
use anyhow::{Context, Result, ensure};
pub use archive::{Archive, Imported, MAX_ARCHIVE_BYTES};
pub use changes::{
    ChangeContext, ChangeFeed, ChangeSearch, DocumentChange, change_events, document_changes,
    project_change,
};
pub use drives::{Drive, DriveLayout, Unplaced, detach_file, listing, listing_for};
pub use ph_model::{self as model, DomainError, ModelBuilder, ModelType};
pub use ph_reactor::Propagation;
pub use ph_reactor::{
    self as reactor, Action, ActionCandidate, ActionEvaluations, Admission, Batch, Change,
    ConsistencyToken, Creation, Document, DocumentKey, DrivePages, Edge, Evaluation, Event,
    FeatureFlags, Filter, Job, JobStatus, LoadPlan, Operation, OperationFilter, Outcome, Page,
    Place, Plan, Protocol, Reactor, Registry, ReplayOptions, Subject, Summary,
    UndoRedoAvailability, View, Window, WriteHandle, WriteTargetDescription,
};
pub use ph_system_models as system_models;
pub use ph_wire::{AUTH, DOCUMENT, Fault, GLOBAL, HEADER, LOCAL, state_hash};
pub use relationships::Relationship;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::marker::PhantomData;
pub use subscriptions::{Subscription, Update, subscribe};
pub use tokio_util::sync::CancellationToken;

/// Reads and writes the documents of a Reactor in this process.
#[derive(Clone)]
pub struct Client {
    reactor: Reactor,
}

impl From<Reactor> for Client {
    fn from(reactor: Reactor) -> Self {
        Self { reactor }
    }
}
impl Client {
    /// A client of a Reactor.
    pub fn new(reactor: Reactor) -> Self {
        Self::from(reactor)
    }
    /// Preflight composite local writes against the configured policy. When
    /// document rules are off, the public evaluation API must still report
    /// AUTH_EVALUATION_UNSUPPORTED. All writes pass through normal admission.
    async fn actions_allowed(&self, key: &DocumentKey, actions: &[Action]) -> Result<bool> {
        if actions.is_empty() || !self.reactor.config().replay.auth_enforcement {
            return Ok(true);
        }
        let candidates = actions
            .iter()
            .map(|a| ActionCandidate::new(&a.scope, &a.kind, Some(a.input.clone())))
            .collect::<Vec<_>>();
        Ok(self
            .read()
            .evaluate_actions(key, &candidates)
            .await?
            .all_allowed)
    }
    /// The Reactor behind this client.
    pub fn reactor(&self) -> &Reactor {
        &self.reactor
    }
    /// Read as the owner of the store.
    pub fn read(&self) -> View {
        self.reactor.local()
    }
    /// Read as another subject, with its permissions.
    pub fn as_subject(&self, subject: Subject) -> View {
        self.reactor.view(subject)
    }
    /// The files and folders of a drive.
    pub fn drive(&self, key: &DocumentKey) -> Drive {
        Drive::new(self.clone(), key.clone())
    }
    /// Create a document with the latest version of a model.
    pub async fn create(&self, model: &str, options: Creation) -> Result<WriteHandle> {
        self.reactor.create(model, options).await
    }
    /// As [`Self::create`], with a version of the model.
    pub async fn create_at(
        &self,
        model: &str,
        version: Option<u32>,
        options: Creation,
    ) -> Result<WriteHandle> {
        self.reactor.create_at(model, version, options).await
    }
    /// Create a document with a name, and wait until it can be read.
    pub async fn create_named(&self, model: &str, name: &str) -> Result<Document> {
        self.create(
            model,
            Creation {
                name: name.into(),
                ..Default::default()
            },
        )
        .await?
        .document()
        .await
    }
    /// Send actions to a document as one job.
    pub async fn execute(&self, key: &DocumentKey, actions: Vec<Action>) -> Result<WriteHandle> {
        let key = self.reactor.resolve(key).await?;
        self.reactor.submit(&key, actions).await
    }
    /// Send several jobs, which can depend on each other.
    pub async fn execute_batch(&self, plans: Vec<Plan>) -> Result<Batch> {
        self.reactor.submit_batch(plans, Admission::Local).await
    }
    /// Store operations of a peer.
    pub async fn load_batch(
        &self,
        peer: &str,
        plans: Vec<LoadPlan>,
    ) -> Result<std::collections::BTreeMap<String, Job>> {
        self.reactor.load_batch(peer, plans).await
    }
    /// Whether a document has this ID, or had it before a deletion.
    pub async fn is_document_id_taken(&self, id: &str) -> Result<bool> {
        self.reactor.is_document_id_taken(id).await
    }
    /// The model for the type and the version of a document.
    pub fn model_for_document(&self, doc: &Document) -> Result<ph_model::Model> {
        self.reactor
            .registry()
            .get(&doc.header.document_type, doc.version())
            .cloned()
            .context("UnsupportedDocumentModelVersionError")
    }
    /// Send one action and wait until the result can be read.
    pub async fn apply(&self, key: &DocumentKey, action: Action) -> Result<Document> {
        self.execute(key, vec![action]).await?.document().await
    }

    /// Group user edits into one undo step without adding an unsigned field.
    pub async fn group(&self, key: &DocumentKey, mut actions: Vec<Action>) -> Result<WriteHandle> {
        let group = uuid::Uuid::new_v4();
        for a in &mut actions {
            ensure!(
                a.signer_key().is_none() && !a.id.contains("~ug:"),
                "group expects unsigned, ungrouped actions"
            );
            a.id.push_str(&format!("~ug:{group}"));
        }
        self.execute(key, actions).await
    }
    /// Undo the last edit of a scope that can be undone.
    pub async fn undo(&self, key: &DocumentKey, scope: &str) -> Result<Document> {
        self.retract(key, scope, false).await
    }
    /// Apply the last undone edit of a scope again.
    pub async fn redo(&self, key: &DocumentKey, scope: &str) -> Result<Document> {
        self.retract(key, scope, true).await
    }
    async fn retract(&self, key: &DocumentKey, scope: &str, redo: bool) -> Result<Document> {
        let targets = self.read().undo_group(key, scope, redo).await?;
        ensure!(!targets.is_empty(), "no applicable undo or redo target");
        let actions = targets
            .into_iter()
            .map(|target| Action::scoped(scope, "RETRACT", json!({"target":target})))
            .collect();
        self.execute(key, actions).await?.document().await
    }
    /// Rename a document.
    pub async fn rename(&self, key: &DocumentKey, name: &str) -> Result<Document> {
        self.apply(key, Action::new("SET_NAME", json!({"name":name})))
            .await
    }
    /// Change the slug.
    pub async fn slug(&self, key: &DocumentKey, slug: &str) -> Result<Document> {
        self.apply(key, Action::new("SET_SLUG", json!({"slug":slug})))
            .await
    }
    /// Choose the editor that opens the document.
    pub async fn editor(&self, key: &DocumentKey, editor: Option<&str>) -> Result<Document> {
        self.apply(
            key,
            Action::new("SET_PREFERRED_EDITOR", json!({"preferredEditor":editor})),
        )
        .await
    }
    /// Copy the current state to a new document. The history is not copied.
    pub async fn duplicate(&self, key: &DocumentKey, name: &str) -> Result<Document> {
        let (key, actions) = self.prepare_copy(key, name).await?;
        self.execute(&key, actions).await?.document().await
    }
    async fn prepare_copy(
        &self,
        key: &DocumentKey,
        name: &str,
    ) -> Result<(DocumentKey, Vec<Action>)> {
        let mut doc = self.read().require(key).await?;
        doc.initial_state = Value::Null;
        let options = Creation {
            name: name.into(),
            branch: doc.header.branch,
            meta: Some(doc.header.meta),
            ..Default::default()
        };
        self.prepare_state(
            &doc.header.id,
            &doc.header.document_type,
            doc.state,
            options,
        )
    }
    /// Whether this client can copy the document.
    async fn check_copy(&self, key: &DocumentKey) -> Result<()> {
        let doc = self.read().outline(key, false).await?;
        let doc = doc.with_context(|| Fault::not_found(&key.document_id))?;
        let registry = self.reactor.registry();
        copied_model(&registry, &doc.header.document_type, &doc.state)?;
        let policy = &doc.state[AUTH];
        ph_policy::verify_duplicated_policy(&doc.header.id, policy, policy)?;
        Ok(())
    }
    /// A new document with the state of the one with this ID.
    fn prepare_state(
        &self,
        id: &str,
        document_type: &str,
        state: Value,
        options: Creation,
    ) -> Result<(DocumentKey, Vec<Action>)> {
        let registry = self.reactor.registry();
        let current = copied_model(&registry, document_type, &state)?;
        let policy = state[AUTH].clone();
        let options = Creation {
            initial_state: Some(state),
            ..options
        };
        let prepared = options.prepare(current, self.reactor.identity())?;
        ph_policy::verify_duplicated_policy(
            id,
            &policy,
            &prepared.actions[1].input["initialState"][AUTH],
        )?;
        Ok((prepared.key, prepared.actions))
    }
    /// Open a document with a Rust type for its global state.
    pub async fn open<S: DeserializeOwned>(
        &self,
        key: &DocumentKey,
        model: &str,
    ) -> Result<Typed<S>> {
        let doc = self.read().require(key).await?;
        ensure!(
            doc.header.document_type == model,
            "unexpected document model"
        );
        let typed = Typed {
            client: self.clone(),
            key: doc.key(),
            model: model.into(),
            state: PhantomData,
        };
        typed.decode(doc)?;
        Ok(typed)
    }
    /// Create a document with a Rust type for its global state.
    pub async fn create_typed<S: DeserializeOwned>(
        &self,
        model: &str,
        name: &str,
    ) -> Result<Typed<S>> {
        let doc = self.create_named(model, name).await?;
        self.open(&doc.key(), model).await
    }
}

/// The model of a new document with this state.
fn copied_model<'a>(
    registry: &'a Registry,
    document_type: &str,
    state: &Value,
) -> Result<&'a ph_model::Model> {
    let version = state[DOCUMENT]["version"].as_u64().unwrap_or(0) as u32;
    let model = registry.get(document_type, version);
    let model = model.context(Fault::MODEL_UNAVAILABLE)?;
    ensure!(
        [GLOBAL, LOCAL, AUTH, DOCUMENT]
            .iter()
            .all(|scope| state.get(*scope).is_some()),
        "cannot duplicate a partial view"
    );
    Ok(model)
}

/// An open document with a Rust type for its global state.
pub struct Typed<S> {
    client: Client,
    /// The ID and the branch.
    pub key: DocumentKey,
    /// The document type.
    pub model: String,
    state: PhantomData<fn() -> S>,
}
impl<S: DeserializeOwned> Typed<S> {
    fn decode(&self, mut doc: Document) -> Result<S> {
        ensure!(
            doc.header.document_type == self.model,
            "document type changed"
        );
        Ok(serde_json::from_value(doc.state[GLOBAL].take())?)
    }
    /// Read the current state.
    pub async fn state(&self) -> Result<S> {
        self.decode(self.client.read().require(&self.key).await?)
    }
    /// Send one action by its type, and read the state after it.
    pub async fn send<I: Serialize>(&self, kind: &str, input: I) -> Result<S> {
        self.decode(
            self.client
                .apply(&self.key, Action::new(kind, serde_json::to_value(input)?))
                .await?,
        )
    }
    /// Accept a serializable tagged Rust enum (`type` and `input`).
    pub async fn command<C: Serialize>(&self, command: C) -> Result<S> {
        let value: Value = serde_json::to_value(command)?;
        self.send(
            value["type"].as_str().context("missing action type")?,
            &value["input"],
        )
        .await
    }
}
