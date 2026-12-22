//! Rust application surface over the embedded Reactor.
pub mod access;
pub use access::{Grant, Principal, Roster, Sharing};
mod archive;
mod binding;
pub use binding::{BoundDocument, BoundState, Command, DocumentModel, Field};
mod job_info;
pub use job_info::{graphql_job, job_info};
mod registry;
pub use registry::{
    ModelChange, ModelPolicy, ModelReport, ModelSet, check_models, compare_models, model_set,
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
    ChangeContext, ChangeFeed, ChangeSearch, DocumentChange, document_changes, project_change,
};
pub use drives::{Drive, DriveLayout, detach_file, listing, listing_for};
pub use ph_model::{self as model, DomainError, ModelBuilder, ModelType};
pub use ph_reactor::Propagation;
pub use ph_reactor::{
    self as reactor, Action, ActionCandidate, ActionEvaluations, Admission, Batch, Change,
    ConsistencyToken, Creation, Document, DocumentKey, Edge, Evaluation, Event, FeatureFlags,
    Filter, Job, JobStatus, LoadPlan, Operation, OperationFilter, Outcome, Plan, Protocol, Reactor,
    Registry, ReplayOptions, Subject, UndoRedoAvailability, View, WriteHandle,
    WriteTargetDescription,
};
pub use ph_system_models as system_models;
pub use ph_wire::{AUTH, DOCUMENT, Fault, GLOBAL, HEADER, LOCAL, state_hash};
pub use relationships::Relationship;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::marker::PhantomData;
pub use subscriptions::{Subscription, Update, subscribe};
pub use tokio_util::sync::CancellationToken;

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
    pub fn reactor(&self) -> &Reactor {
        &self.reactor
    }
    pub fn read(&self) -> View {
        self.reactor.local()
    }
    pub fn as_subject(&self, subject: Subject) -> View {
        self.reactor.view(subject)
    }
    pub fn drive(&self, key: &DocumentKey) -> Drive {
        Drive::new(self.clone(), key.clone())
    }
    pub async fn create(&self, model: &str, options: Creation) -> Result<WriteHandle> {
        self.reactor.create(model, options).await
    }
    pub async fn create_at(
        &self,
        model: &str,
        version: Option<u32>,
        options: Creation,
    ) -> Result<WriteHandle> {
        self.reactor.create_at(model, version, options).await
    }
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
    pub async fn execute(&self, key: &DocumentKey, actions: Vec<Action>) -> Result<WriteHandle> {
        let key = self.reactor.resolve(key).await?;
        self.reactor.submit(&key, actions).await
    }
    pub async fn execute_batch(&self, plans: Vec<Plan>) -> Result<Batch> {
        self.reactor.submit_batch(plans, Admission::Local).await
    }
    pub async fn load_batch(
        &self,
        peer: &str,
        plans: Vec<LoadPlan>,
    ) -> Result<std::collections::BTreeMap<String, Job>> {
        self.reactor.load_batch(peer, plans).await
    }
    pub async fn is_document_id_taken(&self, id: &str) -> Result<bool> {
        self.reactor.is_document_id_taken(id).await
    }
    pub fn model_for_document(&self, doc: &Document) -> Result<ph_model::Model> {
        self.reactor
            .registry()
            .get(&doc.header.document_type, doc.version())
            .cloned()
            .context("UnsupportedDocumentModelVersionError")
    }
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
    pub async fn undo(&self, key: &DocumentKey, scope: &str) -> Result<Document> {
        self.retract(key, scope, false).await
    }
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
    pub async fn rename(&self, key: &DocumentKey, name: &str) -> Result<Document> {
        self.apply(key, Action::new("SET_NAME", json!({"name":name})))
            .await
    }
    pub async fn slug(&self, key: &DocumentKey, slug: &str) -> Result<Document> {
        self.apply(key, Action::new("SET_SLUG", json!({"slug":slug})))
            .await
    }
    pub async fn editor(&self, key: &DocumentKey, editor: Option<&str>) -> Result<Document> {
        self.apply(
            key,
            Action::new("SET_PREFERRED_EDITOR", json!({"preferredEditor":editor})),
        )
        .await
    }
    pub async fn duplicate(&self, key: &DocumentKey, name: &str) -> Result<Document> {
        let (key, actions) = self.prepare_copy(key, name).await?;
        self.execute(&key, actions).await?.document().await
    }
    async fn prepare_copy(
        &self,
        key: &DocumentKey,
        name: &str,
    ) -> Result<(DocumentKey, Vec<Action>)> {
        let doc = self.read().require(key).await?;
        let registry = self.reactor.registry();
        let current = registry
            .get(&doc.header.document_type, doc.version())
            .context(Fault::MODEL_UNAVAILABLE)?;
        ensure!(
            [GLOBAL, LOCAL, AUTH, DOCUMENT]
                .iter()
                .all(|scope| doc.state.get(*scope).is_some()),
            "cannot duplicate a partial view"
        );
        let options = Creation {
            name: name.into(),
            branch: doc.header.branch.clone(),
            meta: Some(doc.header.meta.clone()),
            initial_state: Some(doc.state.clone()),
            ..Default::default()
        };
        let prepared = options.prepare(current, self.reactor.identity())?;
        ph_policy::verify_duplicated_policy(
            &doc.header.id,
            &doc.state[AUTH],
            &prepared.actions[1].input["initialState"][AUTH],
        )?;
        Ok((prepared.key, prepared.actions))
    }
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
    pub async fn create_typed<S: DeserializeOwned>(
        &self,
        model: &str,
        name: &str,
    ) -> Result<Typed<S>> {
        let doc = self.create_named(model, name).await?;
        self.open(&doc.key(), model).await
    }
}

pub struct Typed<S> {
    client: Client,
    pub key: DocumentKey,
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
    pub async fn state(&self) -> Result<S> {
        self.decode(self.client.read().require(&self.key).await?)
    }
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
