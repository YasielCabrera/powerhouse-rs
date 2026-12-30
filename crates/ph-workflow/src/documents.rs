//! Workflows that are documents. The Reactor store is their only source, so a
//! new start and a server that takes over know the same workflows. A server
//! reads all of them once and then follows the log.
use crate::{Definition, Engine, Policy, Result, Run, Value, Workflow, digest, json};
use anyhow::{Context, bail, ensure};
use ph_api::{Host, RequestContext};
use ph_rt::{duty::Changes, time::Instant};
use ph_sdk::{
    Action, Document, DocumentKey, Filter, GLOBAL, Subject,
    reactor::{event_row, is_replay},
    system_models::{connection, workflow},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::Mutex;

/// As in TypeScript. Nobody vouches for such a version.
const UNSIGNED: &str = "The workflow was published unsigned or by the Switchboard itself, so it gets no reactor access while auth enforcement is on; publish it signed in";
/// Permissions, groups and the rules of a document can change without an
/// event that this server looks at.
pub(crate) const RECHECK: Duration = Duration::from_secs(60);
/// The longest time for a record of the server on a document.
const RECORD: Duration = Duration::from_secs(10);
pub(crate) const UNBOUND: &str = "This step needs reactor access; bind a reactor connection";
const CONFIGURED: &str =
    "a workflow of the settings has this ID, and only that one runs. Give one of them another ID";

/// One workflow document, as of the last event that this server read.
pub(crate) struct Entry {
    pub id: String,
    pub name: String,
    /// None after the deletion of the document.
    pub status: Option<workflow::Status>,
    /// The published version. A draft never runs.
    pub flow: Option<Arc<Workflow>>,
    /// The signer of that version. Its runs have the access of this person,
    /// and no more.
    pub publisher: Subject,
    /// Another value after each publication and each time it was enabled.
    pub generation: String,
    /// The operation that enabled the workflow, and where it entered the log.
    pub enabled: Option<(String, u64)>,
    /// Why this server cannot run the published version.
    problem: Option<String>,
}
impl Entry {
    fn missing(id: &str) -> Self {
        Self {
            id: id.to_owned(),
            name: String::new(),
            status: None,
            flow: None,
            publisher: Subject::default(),
            generation: String::new(),
            enabled: None,
            problem: None,
        }
    }
    fn status_text(&self) -> String {
        let status = self.status.map(|status| json!(status));
        let status = status.as_ref().and_then(Value::as_str);
        status.unwrap_or("DELETED").to_owned()
    }
    pub fn enabled(&self) -> bool {
        self.status == Some(workflow::Status::Enabled)
    }
    /// The documents of the connections that the published version uses, and
    /// whether each gives access to the Reactor.
    fn connections(&self) -> BTreeSet<(bool, &str)> {
        let Some(flow) = &self.flow else {
            return BTreeSet::new();
        };
        connections(&flow.definition)
    }
}
fn connections(definition: &Definition) -> BTreeSet<(bool, &str)> {
    let steps = definition.steps.iter();
    let steps = steps.map(|s| (&s.connection_id, &s.reactor_connection_id));
    let trigger = definition.trigger.iter();
    let trigger = trigger.map(|t| (&t.connection_id, &t.reactor_connection_id));
    steps.chain(trigger).flat_map(|(c, r)| uses(c, r)).collect()
}
/// The connections of one block, and whether each gives access to the Reactor.
pub(crate) fn uses<'a>(
    connection: &'a Option<String>,
    reactor: &'a Option<String>,
) -> BTreeSet<(bool, &'a str)> {
    let connection = connection.as_deref().map(|id| (false, id));
    let reactor = reactor.as_deref().map(|id| (true, id));
    connection.into_iter().chain(reactor).collect()
}

#[derive(Default)]
struct Place {
    /// The last event of the log that was read. None before the first pass.
    through: Option<u64>,
    /// When the access of the publishers was last checked, and against which
    /// version of the permissions.
    checked: Option<(Instant, Option<u64>)>,
}
pub(crate) type Entries = BTreeMap<String, Arc<Entry>>;
struct Inner {
    host: Host,
    /// The IDs of the workflows in the settings.
    configured: BTreeSet<String>,
    entries: RwLock<Arc<Entries>>,
    /// Why a publisher may not use a connection of the workflow.
    denials: RwLock<BTreeMap<String, String>>,
    place: Mutex<Place>,
    /// The same as in `place`, for those who only look.
    through: AtomicU64,
    /// The pieces that changed. The workflows with them need another look.
    /// A name stays here until `Engine::follow` has stored that look, so an
    /// outage loses none.
    pieces: RwLock<Vec<String>>,
}
#[derive(Clone)]
pub(crate) struct Documents(Arc<Inner>);
fn poisoned<T>(error: std::sync::PoisonError<T>) -> T {
    error.into_inner()
}

impl Documents {
    pub fn new(host: Host, configured: BTreeSet<String>) -> Self {
        Self(Arc::new(Inner {
            host,
            configured,
            entries: Default::default(),
            denials: Default::default(),
            place: Default::default(),
            through: AtomicU64::new(u64::MAX),
            pieces: Default::default(),
        }))
    }
    /// Whether workflows with this ID are documents, also if none has it yet.
    pub fn covers(&self, id: &str) -> bool {
        !self.0.configured.contains(id)
    }
    /// Whether no document has this ID, also no deleted one.
    pub async fn is_absent(&self, id: &str) -> Result<bool> {
        Ok(!self.0.host.reactor.is_document_id_taken(id).await?)
    }
    /// The last event that `Engine::follow` has read. None before its first
    /// pass.
    pub fn through(&self) -> Option<u64> {
        let through = self.0.through.load(Ordering::Acquire);
        (through != u64::MAX).then_some(through)
    }
    /// These pieces changed, so other workflows can run now.
    pub fn recheck(&self, pieces: BTreeSet<String>) {
        let mut waiting = self.0.pieces.write().unwrap_or_else(poisoned);
        waiting.extend(pieces);
    }
    /// The workflows that have a block of a piece that changed, and how many
    /// names that took. `looked_again` forgets as many.
    fn affected(&self) -> (Vec<String>, usize) {
        let waiting = self.0.pieces.read().unwrap_or_else(poisoned).clone();
        let names = waiting.len();
        if names == 0 {
            return (vec![], 0);
        }
        let pieces = BTreeSet::from_iter(waiting);
        let entries = self.entries();
        let affected = entries.values().filter(|entry| {
            let flow = entry.flow.as_ref();
            flow.is_some_and(|flow| crate::installed::uses(&flow.definition, &pieces))
        });
        (affected.map(|entry| entry.id.clone()).collect(), names)
    }
    /// The first `names` are done. A piece that changed meanwhile is behind
    /// them, also if it was one of them.
    fn looked_again(&self, names: usize) {
        let mut waiting = self.0.pieces.write().unwrap_or_else(poisoned);
        waiting.drain(..names);
    }
    pub fn entries(&self) -> Arc<Entries> {
        self.0.entries.read().unwrap_or_else(poisoned).clone()
    }
    pub fn entry(&self, id: &str) -> Option<Arc<Entry>> {
        let entry = self.entries().get(id).cloned();
        entry.filter(|_| self.covers(id))
    }
    pub fn denial(&self, id: &str) -> Option<String> {
        let denials = self.0.denials.read().unwrap_or_else(poisoned);
        denials.get(id).cloned()
    }
    /// The version that runs, or why none does.
    pub fn armed(&self, entry: &Entry) -> Result<Arc<Workflow>> {
        ensure!(
            entry.enabled(),
            "Workflow is {}; only ENABLED workflows can fire",
            entry.status_text()
        );
        if let Some(problem) = &entry.problem {
            bail!("{problem}");
        }
        if let Some(denial) = self.denial(&entry.id) {
            bail!("{denial}");
        }
        entry.flow.clone().context("Publish the workflow first")
    }
    /// Tells when the documents of the workflows can have changed.
    pub fn changes(&self) -> &Changes {
        self.0.host.reactor.growth()
    }
    /// Nothing of an erased document may stay in memory.
    pub fn forget(&self, id: &str) {
        let mut entries = self.0.entries.write().unwrap_or_else(poisoned);
        if entries.contains_key(id) {
            Arc::make_mut(&mut entries).remove(id);
        }
    }
    fn trusted(&self) -> ph_sdk::reactor::View {
        self.0.host.reactor.view(Subject::default()).unrestricted()
    }
    pub fn registry(&self) -> Arc<ph_sdk::Registry> {
        self.0.host.reactor.registry()
    }
    /// The access of a person to the documents of this server.
    pub async fn acting_for(&self, subject: &Subject) -> Result<RequestContext> {
        // No request came before this that did the same.
        self.0.host.renew().await?;
        Ok(self.0.host.acting_for(subject.clone()))
    }
    /// The connection document, if this person may read it. Everybody else
    /// gets the same answer as for one that does not exist. Without a person
    /// it is for a trigger that the host takes down.
    pub async fn connection(&self, id: &str, subject: Option<&Subject>) -> Result<Document> {
        let key = DocumentKey::main(id);
        let doc = if let Some(subject) = subject {
            let who = subject.address.as_deref();
            let who = who.unwrap_or("The unknown publisher of this workflow");
            let context = self.acting_for(subject).await?;
            ensure!(
                context.can_open(id).await?,
                "{who} cannot read connection \"{id}\""
            );
            context.get_bare(&key).await?
        } else {
            self.trusted().get_bare(&key).await?
        };
        let doc = doc.filter(|doc| doc.header.document_type == connection::ID);
        let doc =
            doc.with_context(|| format!("Document \"{id}\" is not a powerhouse/connection"))?;
        // The vault and the sign-ins know the owner of a secret by its ID.
        ensure!(
            self.covers(&doc.header.id),
            "Connection \"{id}\" has the ID of a workflow of the settings"
        );
        Ok(doc)
    }
    /// The draft of a workflow document, if the caller may read it.
    pub async fn draft(&self, context: &RequestContext, id: &str) -> Result<Draft> {
        let doc = context.require_bare(&DocumentKey::main(id)).await?;
        ensure!(
            doc.header.document_type == workflow::ID,
            "Document \"{id}\" is not a powerhouse/workflow"
        );
        Draft::new(id, &doc.state[GLOBAL])
    }
    /// The server records something on a document, so it signs the action.
    pub async fn write(&self, id: &str, actions: Vec<Action>) -> Result<()> {
        let key = DocumentKey::main(id);
        let write = self.0.host.reactor.execute(&key, actions);
        let job = ph_rt::time::timeout(RECORD, write).await;
        job.context("the document did not take the change in time")??
            .ensure_applied()
    }
    /// What a step or trigger may do with the Reactor, and whether it may
    /// write.
    pub async fn reactor(
        &self,
        publisher: &Subject,
        connection: Option<&str>,
        write: bool,
    ) -> Result<(RequestContext, bool)> {
        let id = connection.context(UNBOUND)?;
        let address = publisher.address.as_deref().context(UNSIGNED)?;
        let context = self.acting_for(publisher).await?;
        ensure!(
            context.can_open(id).await?,
            "{address} cannot read reactor connection \"{id}\""
        );
        let doc = context.get_bare(&DocumentKey::main(id)).await?;
        let doc = doc.with_context(|| format!("Reactor connection \"{id}\" was not found"))?;
        let state = &doc.state[GLOBAL];
        ensure!(
            doc.header.document_type == connection::ID
                && state["authType"] == "REACTOR"
                && state["connectorId"] == connection::REACTOR_CONNECTOR,
            "Connection \"{id}\" is not a reactor connection"
        );
        ensure!(
            state["status"] != "REVOKED",
            "Reactor connection \"{id}\" is revoked"
        );
        let config = connection::reactor_config(&state["config"]);
        let config =
            config.map_err(|e| anyhow::anyhow!("Reactor connection \"{id}\" is invalid: {e}"))?;
        Ok((context, write && config["access"] != "read"))
    }
    /// Why this person may not use a connection of the definition.
    pub async fn refusal(
        &self,
        connections: &BTreeSet<(bool, &str)>,
        subject: &Subject,
    ) -> Result<Option<String>> {
        let context = self.acting_for(subject).await?;
        for (reactor, id) in connections {
            let what = if *reactor {
                "reactor connection"
            } else {
                "connection"
            };
            if *reactor && subject.address.is_none() {
                return Ok(Some(UNSIGNED.into()));
            }
            if !context.can_open(id).await? {
                return Ok(Some(match &subject.address {
                    Some(address) => format!("{address} cannot read {what} \"{id}\""),
                    None => format!(
                        "The workflow was published unsigned or by the Switchboard itself, so it cannot use connection \"{id}\"; publish it signed in"
                    ),
                }));
            }
        }
        Ok(None)
    }
    /// Why the publisher may not use a connection of the published version.
    pub async fn denial_of(&self, id: &str) -> Result<Option<String>> {
        match self.entry(id) {
            Some(entry) => self.refusal(&entry.connections(), &entry.publisher).await,
            None => Ok(None),
        }
    }
    /// The drives that have this document.
    pub async fn drives(&self, id: &str) -> Result<BTreeSet<String>> {
        let mut drives = BTreeSet::new();
        for link in self.trusted().sources(&DocumentKey::main(id), None).await? {
            if matches!(link.relationship_type.as_str(), "child" | "drive/child")
                && self.0.host.holds_drive(&link.source_id).await?
            {
                drives.insert(link.source_id);
            }
        }
        Ok(drives)
    }
    async fn check(&self, entry: &Entry) -> Result<Option<String>> {
        if !entry.enabled() || entry.flow.is_none() {
            return Ok(None);
        }
        self.refusal(&entry.connections(), &entry.publisher).await
    }
    /// Check now whether the publisher may still read the connections.
    pub async fn check_now(&self, entry: &Entry) -> Result<()> {
        let denial = self.check(entry).await?;
        self.record(entry, denial.clone());
        match denial {
            Some(denial) => bail!("{denial}"),
            None => Ok(()),
        }
    }
    /// The workflows that may not run now. That can change without news.
    pub fn denied(&self) -> BTreeSet<String> {
        let denials = self.0.denials.read().unwrap_or_else(poisoned);
        denials.keys().cloned().collect()
    }
    fn record(&self, entry: &Entry, denial: Option<String>) {
        let mut denials = self.0.denials.write().unwrap_or_else(poisoned);
        let before = match &denial {
            Some(denial) => denials.insert(entry.id.clone(), denial.clone()),
            None => denials.remove(&entry.id),
        };
        if before == denial {
            return;
        }
        match denial {
            Some(reason) => {
                tracing::warn!(
                    workflow = entry.id,
                    "a workflow document does not run: {reason}"
                );
            }
            None => tracing::info!(workflow = entry.id, "a workflow document can run again"),
        }
    }
}

/// Whether an event can change what runs. Every edit of the draft is one too,
/// and reading the document again for each of them would be slow.
fn matters(event: &ph_store::Event) -> Result<bool> {
    if event.stream.scope != GLOBAL || is_replay(event) {
        return Ok(true);
    }
    let op = event_row(event)?.operation;
    let kind = op.action.kind.as_str();
    let draft = [
        "TRIGGER",
        "STEP",
        "EDGE",
        "VARIABLE",
        "POLICY",
        "LAST_",
        "DESCRIPTION",
        "MANAGED_BY",
    ];
    Ok(op.skip > 0 || !draft.iter().any(|part| kind.contains(part)))
}
/// A whole number of the model can have a fraction, and there zero or less
/// means that no limit is set.
fn limit(value: &mut Value) {
    let number = value.as_f64().filter(|n| *n > 0.);
    *value = number.map_or(Value::Null, |n| json!(n.ceil() as u64));
}
fn published(id: &str, state: &Value) -> Result<Option<Workflow>> {
    let version = &state["published"];
    if version.is_null() {
        return Ok(None);
    }
    definition(id, version.clone()).map(Some)
}
/// The published version or the draft, as the engine reads it.
fn definition(id: &str, mut version: Value) -> Result<Workflow> {
    let policy = &mut version["policy"];
    if policy.is_null() {
        *policy = json!(Policy::default());
    }
    for name in ["maxParallelRuns", "runTimeoutSeconds", "maxSuspensionDays"] {
        limit(&mut policy[name]);
    }
    let whole = |retry: &mut Value| {
        if retry.is_object() {
            limit(&mut retry["maxAttempts"]);
            if retry["maxAttempts"].is_null() {
                retry["maxAttempts"] = json!(1);
            }
        }
    };
    whole(&mut policy["defaultRetry"]);
    for step in version["steps"].as_array_mut().into_iter().flatten() {
        limit(&mut step["timeoutSeconds"]);
        whole(&mut step["retry"]);
    }
    let number = version["version"].as_f64().filter(|n| *n >= 1.);
    let policy = serde_json::from_value(version["policy"].take())?;
    Ok(Workflow {
        id: id.to_owned(),
        // A document can move, and that is no new version.
        drive_id: None,
        version: number.map(|n| n as u32),
        definition: serde_json::from_value(version)?,
        policy,
    })
}

/// What the editor of a workflow document shows. It never starts a run, but
/// somebody can test one of its blocks.
pub(crate) struct Draft {
    pub flow: Workflow,
    /// Why a block cannot use the variables.
    pub problem: Option<String>,
    /// The run of the last test of each block, and its time.
    pub tests: BTreeMap<String, (String, String)>,
}
impl Draft {
    fn new(id: &str, state: &Value) -> Result<Self> {
        let parts = ["name", "version", "trigger", "steps", "edges", "variables"];
        let version = parts.map(|part| (part, state[part].clone()));
        let mut flow = definition(id, version.into_iter().collect())?;
        let problem = flow.definition.convert().err().map(|e| e.to_string());
        let steps = state["steps"].as_array().into_iter().flatten();
        let tests = steps.chain([&state["trigger"]]).filter_map(|block| {
            let text = |value: &Value| value.as_str().map(str::to_owned);
            let last = &block["lastTest"];
            Some((
                text(&block["id"])?,
                (text(&last["runId"])?, text(&last["testedAt"])?),
            ))
        });
        Ok(Self {
            problem,
            tests: tests.collect(),
            flow,
        })
    }
}

impl Engine {
    pub(crate) fn entry(&self, id: &str) -> Option<Arc<Entry>> {
        self.documents.as_ref()?.entry(id)
    }
    /// The workflow that starts new runs now.
    pub(crate) fn flow(&self, id: &str) -> Option<Arc<Workflow>> {
        self.workflow(id).ok()
    }
    /// All workflows that start new runs now.
    pub(crate) fn flows(&self) -> Vec<Arc<Workflow>> {
        let mut flows: Vec<_> = self.flows.values().cloned().collect();
        if let Some(docs) = &self.documents {
            let entries = docs.entries();
            let covered = entries.values().filter(|entry| docs.covers(&entry.id));
            flows.extend(covered.filter_map(|entry| docs.armed(entry).ok()));
        }
        flows
    }
    /// Also a published version that does not start runs, for example because
    /// its document is disabled.
    pub(crate) fn definition(&self, id: &str) -> Option<Arc<Workflow>> {
        let configured = self.flows.get(id).cloned();
        configured.or_else(|| self.entry(id)?.flow.clone())
    }
    pub(crate) fn is_document(&self, id: &str) -> bool {
        self.entry(id).is_some()
    }
    /// Whether runs of this workflow can go on, or have to be cancelled because
    /// its document is gone. A run of a removed workflow of the settings waits.
    pub(crate) async fn is_installed(&self, id: &str) -> Result<bool> {
        if self.is_known(id) {
            return Ok(true);
        }
        let docs = self.documents.as_ref().filter(|docs| docs.covers(id));
        match docs {
            Some(docs) => docs.0.host.reactor.is_document_id_taken(id).await,
            None => Ok(false),
        }
    }
    pub(crate) fn is_known(&self, id: &str) -> bool {
        self.flows.contains_key(id) || self.entry(id).is_some()
    }
    pub(crate) fn title(&self, flow: &Workflow) -> String {
        let document = self.entry(&flow.id).map(|entry| entry.name.clone());
        document
            .filter(|name| !name.is_empty())
            .or_else(|| flow.definition.name.clone())
            .unwrap_or_else(|| flow.id.clone())
    }
    /// What a parked workflow must change in to run again: its definition, or
    /// for a document also a new publication or another start.
    pub(crate) fn marker(&self, id: &str) -> Result<Option<String>> {
        if let Some(flow) = self.flows.get(id) {
            return digest(flow.as_ref()).map(Some);
        }
        Ok(self.entry(id).map(|entry| entry.generation.clone()))
    }
    /// The subject that the runs of this document act for.
    pub(crate) fn publisher(&self, id: &str) -> Option<Subject> {
        Some(self.entry(id)?.publisher.clone())
    }
    /// The workflow for a new run, and the person that the run acts for. This
    /// publisher must still have access to every connection.
    pub(crate) async fn ready(&self, id: &str) -> Result<(Arc<Workflow>, Option<Subject>)> {
        if let (Some(docs), Some(entry)) = (&self.documents, self.entry(id)) {
            docs.check_now(&entry).await?;
            return Ok((docs.armed(&entry)?, Some(entry.publisher.clone())));
        }
        Ok((self.workflow(id)?, None))
    }
    /// Enabled documents that do not start, with their trigger and the reason.
    pub(crate) fn refused(&self) -> Vec<(Arc<Workflow>, String)> {
        let Some(docs) = &self.documents else {
            return vec![];
        };
        let entries = docs.entries();
        let enabled = entries
            .values()
            .filter(|entry| docs.covers(&entry.id) && entry.enabled());
        enabled
            .filter_map(|entry| {
                let reason = docs.armed(entry).err()?.to_string();
                Some((entry.flow.clone()?, reason))
            })
            .collect()
    }
    /// The drives that a workflow is in.
    pub(crate) async fn drives(&self, id: &str) -> Result<BTreeSet<String>> {
        if let Some(flow) = self.flows.get(id) {
            return Ok(flow.drive_id.iter().cloned().collect());
        }
        match &self.documents {
            Some(docs) => docs.drives(id).await,
            None => Ok(BTreeSet::new()),
        }
    }
    /// Why a run of a document must not begin, or go on after a wait.
    pub(crate) async fn stopped(&self, run: &Run, started: bool) -> Result<Option<String>> {
        let id = run.workflow_id.as_str();
        let Some(docs) = self.documents.as_ref().filter(|docs| docs.covers(id)) else {
            return Ok(None);
        };
        let status = match docs.entry(id) {
            Some(entry) if entry.enabled() => {
                let version = entry.flow.as_ref().map(|flow| flow.version.unwrap_or(1));
                let former = !started && version.is_some_and(|v| v != run.workflow_version);
                return Ok(former.then(|| {
                    "Skipped: the workflow was re-published while this firing waited for its slot"
                        .into()
                }));
            }
            Some(entry) => entry.status_text(),
            // Deleted before this server started.
            None if docs.0.host.reactor.is_document_id_taken(id).await? => "DELETED".into(),
            None => return Ok(None),
        };
        Ok(Some(if started {
            format!("The workflow is {status}; a run waiting on it does not resume")
        } else {
            format!("Skipped: the workflow became {status} while this firing waited for its slot")
        }))
    }
    /// Like `follow`, but only if other servers write to the store. Otherwise
    /// the background work here has followed already.
    pub(crate) async fn follow_others(&self) -> Result<()> {
        match self.store.shared() {
            Some(_) => self.follow().await,
            None => Ok(()),
        }
    }
    /// Learn what happened to the documents of workflows since the last call.
    /// Work that starts a run calls this first, so that a workflow that
    /// somebody disabled a moment ago does not start.
    pub async fn follow(&self) -> Result<()> {
        let Some(docs) = &self.documents else {
            return Ok(());
        };
        let reactor = &docs.0.host.reactor;
        let mut place = docs.0.place.lock().await;
        let mut recheck = false;
        let (affected, names) = docs.affected();
        let mut changed = BTreeSet::from_iter(affected);
        let mut after = match place.through {
            Some(ordinal) => ordinal,
            None => {
                let head = self.store.head().await?;
                let filter = Filter {
                    branch: Some("main".into()),
                    document_type: Some(workflow::ID.into()),
                    ..Default::default()
                };
                // A missing one counts as deleted, which ends its runs.
                let found = docs.trusted().complete().find(&filter).await?;
                changed.extend(found.into_iter().map(|doc| doc.header.id));
                recheck = true;
                head
            }
        };
        loop {
            let page = self.store.feed(after, 256).await?;
            let done = page.len() < 256;
            for event in page {
                after = event.ordinal;
                if event.stream.branch != "main" {
                    continue;
                }
                match event.payload["documentType"].as_str() {
                    Some(workflow::ID) if matters(&event)? => {
                        changed.insert(event.stream.document_id);
                    }
                    Some(connection::ID) => recheck = true,
                    _ => {}
                }
            }
            if done {
                break;
            }
        }
        if !changed.is_empty() {
            let mut entries = docs.entries().as_ref().clone();
            for id in changed {
                let entry = match self.read_document(reactor, &id).await {
                    Ok(entry) => entry,
                    Err(error) if ph_sdk::reactor::is_outage(&error) => return Err(error),
                    // One broken document must not stop the others.
                    Err(error) => Entry {
                        problem: Some(format!("its document cannot be read: {error}")),
                        ..Entry::missing(&id)
                    },
                };
                let before = entries.get(&id);
                self.report(docs, before.map(Arc::as_ref), &entry);
                // The access of another person or to other connections.
                let denial = docs.check(&entry).await?;
                docs.record(&entry, denial);
                if entry.status.is_none() && entry.problem.is_none() && docs.covers(&id) {
                    self.forget_triggers(&id).await?;
                }
                entries.insert(id, Arc::new(entry));
            }
            *docs.0.entries.write().unwrap_or_else(poisoned) = Arc::new(entries);
            self.wake.notify_one();
            self.sources_wake.notify_one();
        }
        docs.looked_again(names);
        place.through = Some(after);
        docs.0.through.store(after, Ordering::Release);
        let version = docs.0.host.permission_version();
        let old = place
            .checked
            .is_none_or(|(at, seen)| at.elapsed() > RECHECK || seen != version);
        if recheck || old {
            let denied = docs.denied();
            let checked = async {
                for entry in docs.entries().values() {
                    if self.store.is_purged(&entry.id).await? {
                        docs.forget(&entry.id);
                        continue;
                    }
                    let denial = docs.check(entry).await?;
                    docs.record(entry, denial);
                }
                Ok::<_, anyhow::Error>(())
            }
            .await;
            // Also after an error, because the next check finds no difference.
            if docs.denied() != denied {
                self.wake.notify_one();
                self.sources_wake.notify_one();
            }
            checked?;
            place.checked = Some((Instant::now(), version));
        }
        Ok(())
    }
    fn report(&self, docs: &Documents, before: Option<&Entry>, now: &Entry) {
        if !docs.covers(&now.id) {
            if before.is_none() {
                tracing::warn!(
                    workflow = now.id,
                    "a workflow document does not run: {CONFIGURED}"
                );
            }
            return;
        }
        if before.is_some_and(|b| b.generation == now.generation && b.problem == now.problem) {
            return;
        }
        match &now.problem {
            Some(problem) if now.enabled() => {
                tracing::warn!(
                    workflow = now.id,
                    "a workflow document does not run: {problem}"
                );
            }
            _ if now.enabled() || before.is_some_and(Entry::enabled) => {
                tracing::info!(
                    workflow = now.id,
                    status = now.status_text(),
                    version = now.flow.as_ref().and_then(|flow| flow.version),
                    "a workflow document changed"
                );
            }
            _ => {}
        }
    }
    async fn read_document(&self, reactor: &ph_sdk::Reactor, id: &str) -> Result<Entry> {
        let key = DocumentKey::main(id);
        let mut entry = Entry::missing(id);
        if self.store.is_purged(id).await? {
            return Ok(entry);
        }
        let projection = reactor.replay(&key).await?;
        let doc = &projection.document;
        if doc.deleted() || doc.header.document_type != workflow::ID {
            return Ok(entry);
        }
        let state = &doc.state[GLOBAL];
        entry.name = state["name"].as_str().unwrap_or_default().trim().to_owned();
        if entry.name.is_empty() {
            entry.name.clone_from(&doc.header.name);
        }
        entry.status = Some(serde_json::from_value(state["status"].clone())?);
        let applied = projection
            .rows
            .iter()
            .filter(|op| op.action.scope == GLOBAL)
            .filter(|op| op.error.is_none() && op.denied_reason.is_none());
        let mut publication = None;
        let mut start = None;
        let mut enabled = false;
        for op in applied {
            match op.action.kind.as_str() {
                "PUBLISH_WORKFLOW" => publication = Some(op),
                "SET_WORKFLOW_STATUS" => {
                    let before = enabled;
                    enabled = op.action.input["status"] == "ENABLED";
                    // Doing it once more changes nothing.
                    if enabled && !before {
                        start = Some(op);
                    }
                }
                _ => {}
            }
        }
        if let Some(op) = publication {
            let evidence = reactor.signers(&key).await?;
            let signer = evidence.subject(op);
            // The host signs what a caller sent unsigned.
            if signer.key.as_deref() != Some(reactor.identity().did()) {
                entry.publisher = signer;
            }
        }
        if let Some(op) = start {
            let mut after = 0;
            // A merge can write the operation again later.
            while entry.enabled.is_none() {
                let page = self.store.document(id, "main", after, 1024).await?;
                let done = page.len() < 1024;
                after = page.last().map_or(after, |event| event.ordinal);
                let first = page.iter().find(|event| event.operation_id == op.id);
                entry.enabled = first.map(|event| (op.id.clone(), event.ordinal));
                if done {
                    break;
                }
            }
        }
        let ids = [publication, start].map(|op| op.map(|op| op.id.as_str()));
        match published(id, state) {
            Ok(None) => {}
            Ok(Some(mut flow)) => {
                let types = flow.definition.convert();
                entry.generation = digest(&(&ids, entry.status_text(), digest(&flow)?))?;
                entry.problem = types
                    .and_then(|()| self.check_flow(&flow))
                    .err()
                    .map(|e| e.to_string());
                entry.flow = Some(Arc::new(flow));
            }
            Err(error) => {
                entry.problem = Some(format!("its published version is invalid: {error}"))
            }
        }
        Ok(entry)
    }
}
