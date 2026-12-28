//! Request-scoped routing over embedded and remote GraphQL Reactors.
//! Create one router per principal. Route caches and streams must never
//! move between users or grant authority of their own.
#![warn(missing_docs)]
mod backend;
mod client;
mod dispatch;
mod drives;
mod fan;
mod table;
pub use anyhow::Result;
use anyhow::{Context, ensure};
pub use backend::{Backend, Endpoint, Facts, Requirements};
pub use drives::Drive;
pub use fan::{Cursor, Mode, Page, decode_cursor, encode_cursor};
pub use ph_remote::{self as remote, Identity as Signer, Propagation, Relationship};
pub use ph_sdk::{Action, DocumentKey, Filter, OperationFilter, Plan};
pub use ph_sync_graphql::{Changes, Graphql};
pub use ph_wire::bucket;
use serde::{Deserialize, Serialize};
pub use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use table::Table;
use tokio::sync::broadcast;

/// One GraphQL request.
#[derive(Clone)]
pub struct Request {
    /// The field whose value is the answer.
    pub field: String,
    /// The query or the mutation.
    pub query: String,
    /// The variables.
    pub variables: Value,
    /// The drive that the request is about, for a balancer in front of the
    /// backend.
    pub drive: Option<String>,
    /// How long the answer can take, in place of the limit of the connection.
    /// A late answer then does not count as a failure of the backend.
    pub timeout: Option<Duration>,
}
impl Request {
    /// A request that names no drive.
    pub fn new(field: &str, query: impl Into<String>, variables: Value) -> Self {
        Self {
            field: field.to_owned(),
            query: query.into(),
            variables,
            drive: None,
            timeout: None,
        }
    }
}

/// An endpoint may return this only *before* a resolver starts.
#[derive(Debug, Default, thiserror::Error)]
#[error("wrong-backend: operation not executed")]
pub struct Refused {
    /// The name of the backend that holds the document. A name that the router
    /// does not know changes nothing.
    pub owner_hint: Option<String>,
    /// The document that was refused, when a request names more than one.
    pub document: Option<String>,
}

/// Why the router could not run a request.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// No backend has this name.
    #[error("unknown backend {0}")]
    UnknownBackend(String),
    /// No backend meets the requirements of a drive.
    #[error("no eligible backend for {collection}: {reasons:?}")]
    NoEligible {
        /// The drive, with its branch.
        collection: String,
        /// The reason for each backend.
        reasons: Vec<String>,
    },
    /// Every backend that was asked refused the document.
    #[error("no backend accepted the request for {0}")]
    MisrouteUnresolved(String),
    /// No backend has the document, or you cannot read it.
    #[error("document unavailable")]
    Unavailable,
    /// The backend of a document has no model for it.
    #[error("backend {backend} has no document model for {types:?}")]
    ModelUnavailable {
        /// The name of the backend.
        backend: String,
        /// The document types without a model.
        types: Vec<String>,
    },
    /// The documents of a batch are on several backends.
    #[error("a batch cannot span Reactors")]
    CrossBackendBatch,
    /// The documents of a relationship are on different backends.
    #[error("a relationship cannot span Reactors")]
    CrossBackendRelationship,
    /// Some backends failed, with [`Mode::Strict`].
    #[error("incomplete backend results: {0:?}")]
    Partial(Vec<Failure>),
    /// The cursor is not from this router.
    #[error("invalid router cursor")]
    InvalidCursor,
}

/// A backend that failed.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Failure {
    /// The name of the backend.
    pub backend: String,
    /// The reason.
    pub reason: String,
}
/// How the router chooses a backend.
#[derive(Clone, Debug)]
pub struct Options {
    /// The backend for requests that are about no document. The default is the
    /// first one.
    pub primary_backend: Option<String>,
    /// The backend for a document that has no other rule.
    pub default_backend: Option<String>,
    /// The backend of each drive, by its ID or by the result of
    /// [`collection`].
    pub collections: BTreeMap<String, String>,
    /// The backend of single documents, by their ID.
    pub documents: BTreeMap<String, String>,
    /// What each drive needs from its backend.
    pub requirements: BTreeMap<String, Requirements>,
    /// What every other drive needs.
    pub default_requirements: Requirements,
    /// How long to wait for a backend that is asked whether it has a document.
    pub probe_timeout: Duration,
    /// How long to wait for a page of [`Router::find`] or [`Router::models`]
    /// from each backend. A late page fails the call, but the backend stays in
    /// use.
    pub list_timeout: Duration,
    /// How many backends to try in total, when one refuses.
    pub attempts: usize,
    /// How many documents the router remembers.
    pub document_capacity: usize,
    /// How many jobs the router remembers.
    pub job_capacity: usize,
    /// How many events a subscription remembers, so that it gives each one
    /// once.
    pub subscription_capacity: usize,
    /// How long the router uses a backend that it found while an earlier one
    /// in the list gave no answer or did not have the document.
    pub provisional_route: Duration,
    /// The first delay before a watch follows a failed backend again. It
    /// doubles up to 30 seconds.
    pub watch_retry: Duration,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            primary_backend: None,
            default_backend: None,
            collections: BTreeMap::new(),
            documents: BTreeMap::new(),
            requirements: BTreeMap::new(),
            default_requirements: Requirements::default(),
            probe_timeout: Duration::from_secs(3),
            list_timeout: Duration::from_secs(30),
            attempts: 3,
            document_capacity: 10_000,
            job_capacity: 2000,
            subscription_capacity: 2048,
            provisional_route: Duration::from_secs(30),
            watch_retry: Duration::from_millis(500),
        }
    }
}
/// Where a document goes, and why.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Route {
    /// The name of the backend.
    pub backend: String,
    /// What decided it.
    pub source: String,
    /// The backend in the options, if there is one.
    pub configured: Option<String>,
}
/// A route that is not valid any more.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Change {
    /// The document or the drive.
    pub key: String,
    /// What changed.
    pub reason: String,
}
/// Sends each request to the backend that has the document.
#[derive(Clone)]
pub struct Router {
    backends: Arc<Vec<Backend>>,
    options: Arc<Options>,
    table: Arc<Mutex<Table>>,
    changes: broadcast::Sender<Change>,
    /// Signs and predicts the edits of the operations that build them here.
    writer: ph_remote::Writer,
}

/// The name of a drive with its branch, as the routes use it.
pub fn collection(drive: &DocumentKey) -> Result<String> {
    drive.validate()?;
    ensure!(
        !drive.document_id.contains('.'),
        "dots are reserved in drive identifiers"
    );
    Ok(format!("drive.{}.{}", drive.branch, drive.document_id))
}
fn cap(n: usize) -> Result<NonZeroUsize> {
    NonZeroUsize::new(n).context("cache size must be positive")
}

impl Router {
    /// A router over these backends. A name in the options that no backend has
    /// is an error.
    pub fn new(backends: Vec<Backend>, options: Options) -> Result<Self> {
        ensure!(
            !backends.is_empty()
                && options.attempts > 0
                && !options.probe_timeout.is_zero()
                && !options.list_timeout.is_zero(),
            "invalid routing configuration"
        );
        let mut names = BTreeSet::new();
        for b in &backends {
            ph_wire::validate_name(&b.name)?;
            ensure!(names.insert(&b.name), "duplicate backend");
        }
        for value in options
            .primary_backend
            .iter()
            .chain(options.default_backend.iter())
            .chain(options.collections.values())
            .chain(options.documents.values())
        {
            if !names.contains(value) {
                return Err(Error::UnknownBackend(value.clone()).into());
            }
        }
        cap(options.subscription_capacity)?;
        let table = Table::new(&options)?;
        Ok(Self {
            backends: Arc::new(backends),
            options: Arc::new(options),
            table: Arc::new(Mutex::new(table)),
            changes: broadcast::channel(256).0,
            writer: ph_remote::Client::over(dispatch::Nowhere).writer(),
        })
    }
    /// Sign the edits of this router with the key of the caller. Without it, a
    /// server receives actions that have only the signatures of the caller.
    pub fn signed_by(mut self, signer: Signer) -> Self {
        self.writer = self.writer.signed_by(signer);
        self
    }
    /// The models that a signed write with more than one action needs.
    pub fn with_models(mut self, models: ph_sdk::Registry) -> Self {
        self.writer = self.writer.with_models(models);
        self
    }
    /// How long a write that waits for its job waits. 30 seconds by default.
    pub fn write_timeout(mut self, timeout: Duration) -> Self {
        self.writer = self.writer.timeout(timeout);
        self
    }
    fn table(&self) -> MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// Follow the routes that change.
    pub fn changes(&self) -> broadcast::Receiver<Change> {
        self.changes.subscribe()
    }
    fn notify(&self, key: &str, reason: &str) {
        let _ = self.changes.send(Change {
            key: key.into(),
            reason: reason.into(),
        });
    }
    /// Find a backend by its name.
    pub fn backend(&self, name: &str) -> Result<&Backend> {
        self.backends
            .iter()
            .find(|b| b.name == name)
            .ok_or_else(|| Error::UnknownBackend(name.to_owned()).into())
    }
    /// The backend for requests that are about no document.
    pub fn primary(&self) -> &Backend {
        self.options
            .primary_backend
            .as_deref()
            .and_then(|s| self.backend(s).ok())
            .unwrap_or(&self.backends[0])
    }
    /// The current routes as JSON, for a status page.
    pub fn snapshot(&self) -> Value {
        let configured = self.options.collections.keys().filter_map(|key| {
            let known = key.starts_with("drive.").then(|| key.clone());
            known.or_else(|| collection(&DocumentKey::main(key)).ok())
        });
        let keys: BTreeSet<_> = self
            .table()
            .collections()
            .into_iter()
            .chain(configured)
            .collect();
        let routes = keys.into_iter().filter_map(|key| {
            let drive = key.rsplit_once('.')?.1;
            let route = self.known(&key, drive, &BTreeSet::new())?;
            Some(json!({"collectionId":key,"backend":route.backend,"source":route.source,"configured":route.configured}))
        });
        let routes: Vec<_> = routes.collect();
        let table = self.table();
        json!({"backends":self.backends.iter().map(|b|&b.name).collect::<Vec<_>>(),
            "health":self.backends.iter().map(|b|json!({"backend":b.name,"health":if b.available(){"up"}else{"down"}})).collect::<Vec<_>>(),
            "collections":routes,
            "documents":table.documents().map(|(k,v)|json!({"identifier":k,"backend":v})).collect::<Vec<_>>(),
            "jobs":table.jobs.iter().map(|(k,v)|json!({"jobId":k,"backend":v})).collect::<Vec<_>>()})
    }
    fn required(&self, key: &str, drive: &str) -> &Requirements {
        self.options
            .requirements
            .get(key)
            .or_else(|| self.options.requirements.get(drive))
            .unwrap_or(&self.options.default_requirements)
    }
    /// Send this drive to this backend, whatever the options say. A refusal of
    /// the backend still corrects the route. When the drive has requirements,
    /// the facts must be known. Call [`Self::refresh_facts`] first.
    pub fn set_placement(&self, drive: &DocumentKey, backend: &str) -> Result<()> {
        let key = collection(drive)?;
        let b = self.backend(backend)?;
        if let Some(reason) = b.missing(self.required(&key, &drive.document_id)) {
            return Err(Error::NoEligible {
                collection: key,
                reasons: vec![reason],
            }
            .into());
        }
        self.table().place(&key, Some(&b.name), &self.options);
        self.notify(&key, "placement");
        Ok(())
    }
    /// Take back [`Self::set_placement`].
    pub fn clear_placement(&self, drive: &DocumentKey) -> Result<()> {
        let key = collection(drive)?;
        self.table().place(&key, None, &self.options);
        self.notify(&key, "placement");
        Ok(())
    }
    /// Forget where this document and its collection are, with a placement
    /// that [`Self::set_placement`] made.
    pub fn forget(&self, k: &DocumentKey) {
        let mut t = self.table();
        t.forget_document(&k.storage_key());
        if let Ok(key) = collection(k) {
            t.forget_collection(&key);
        }
        drop(t);
        self.notify(&k.document_id, "forgotten");
    }
    /// The backend that gets this drive when nobody is asked whether it has it.
    pub fn place(&self, drive: &DocumentKey) -> Result<&Backend> {
        self.place_without(drive, &BTreeSet::new())
    }
    fn place_without(&self, drive: &DocumentKey, excluded: &BTreeSet<String>) -> Result<&Backend> {
        let key = collection(drive)?;
        if let Some(route) = self.known(&key, &drive.document_id, excluded) {
            return self.backend(&route.backend);
        }
        let required = self.required(&key, &drive.document_id);
        let mut reasons = vec![];
        let mut choices = vec![];
        for b in self.backends.iter() {
            match b.missing(required) {
                _ if excluded.contains(&b.name) => reasons.push(format!("{} refused", b.name)),
                Some(reason) => reasons.push(format!("{} {reason}", b.name)),
                None => choices.push(b),
            }
        }
        if choices.is_empty() {
            return Err(Error::NoEligible {
                collection: key,
                reasons,
            }
            .into());
        }
        let default = self.options.default_backend.as_ref();
        match choices.iter().find(|b| Some(&b.name) == default) {
            Some(chosen) => Ok(chosen),
            None => Ok(choices[bucket(&key, choices.len())?]),
        }
    }
    /// The route that a refusal, an operator or an answer decided.
    fn known(&self, key: &str, drive: &str, excluded: &BTreeSet<String>) -> Option<Route> {
        let configured = self.options.collections.get(key);
        let configured = configured.or_else(|| self.options.collections.get(drive));
        let route = self.table().known(key, configured, excluded)?;
        Some(Route {
            configured: route.configured.or_else(|| configured.cloned()),
            ..route
        })
    }
    /// Ask every backend again what it can do.
    pub async fn refresh_facts(&self) {
        let asked = self.backends.iter().map(|b| async move {
            let answer = b.within(self.options.probe_timeout, b.refresh_facts());
            (b, answer.await)
        });
        for (b, answer) in futures::future::join_all(asked).await {
            if answer.is_err() {
                self.notify(&b.name, "facts unavailable");
            }
        }
    }
}
