//! Request-scoped routing over embedded and remote GraphQL Reactors.
//! Create one router per principal. Route caches and streams must never
//! move between users or grant authority of their own.
mod backend;
mod client;
mod fan;
pub use anyhow::Result;
use anyhow::{Context, bail, ensure};
pub use backend::{Backend, Endpoint, Facts, Requirements};
pub use fan::{Cursor, Mode, Page, decode_cursor, encode_cursor};
use futures::{StreamExt, stream};
use lru::LruCache;
pub use ph_sdk::{Action, DocumentKey, Filter, OperationFilter, Plan};
pub use ph_sync_graphql::{Changes, Graphql};
use serde::{Deserialize, Serialize};
pub use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::sync::broadcast;

#[derive(Clone)]
pub struct Request {
    pub field: String,
    pub query: String,
    pub variables: Value,
    pub drive: Option<String>,
}
impl Request {
    pub fn new(field: &str, query: impl Into<String>, variables: Value) -> Self {
        Self {
            field: field.to_owned(),
            query: query.into(),
            variables,
            drive: None,
        }
    }
}

/// An endpoint may return this only *before* a resolver starts.
#[derive(Debug, thiserror::Error)]
#[error("wrong-backend: operation not executed")]
pub struct Refused {
    pub owner_hint: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("unknown backend {0}")]
    UnknownBackend(String),
    #[error("no eligible backend for {collection}: {reasons:?}")]
    NoEligible {
        collection: String,
        reasons: Vec<String>,
    },
    #[error("no backend accepted the request for {0}")]
    MisrouteUnresolved(String),
    #[error("document unavailable")]
    Unavailable,
    #[error("a batch cannot span Reactors")]
    CrossBackendBatch,
    #[error("a relationship cannot span Reactors")]
    CrossBackendRelationship,
    #[error("incomplete backend results: {0:?}")]
    Partial(Vec<Failure>),
    #[error("invalid router cursor")]
    InvalidCursor,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Failure {
    pub backend: String,
    pub reason: String,
}
#[derive(Clone, Debug)]
pub struct Options {
    pub primary_backend: Option<String>,
    pub default_backend: Option<String>,
    pub collections: BTreeMap<String, String>,
    pub documents: BTreeMap<String, String>,
    pub requirements: BTreeMap<String, Requirements>,
    pub default_requirements: Requirements,
    pub probe_timeout: Duration,
    pub attempts: usize,
    pub document_capacity: usize,
    pub job_capacity: usize,
    pub subscription_capacity: usize,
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
            attempts: 3,
            document_capacity: 10_000,
            job_capacity: 2000,
            subscription_capacity: 2048,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Route {
    pub backend: String,
    pub source: String,
    pub configured: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Change {
    pub key: String,
    pub reason: String,
}
struct Table {
    collections: BTreeMap<String, Route>,
    documents: LruCache<String, String>,
    jobs: LruCache<String, String>,
}
#[derive(Clone)]
pub struct Router {
    backends: Arc<Vec<Backend>>,
    options: Arc<Options>,
    table: Arc<Mutex<Table>>,
    changes: broadcast::Sender<Change>,
}

/// JavaScript's charCodeAt walks UTF-16 units, including surrogate pairs.
pub fn bucket(key: &str, size: usize) -> Result<usize> {
    ensure!(size > 0, "empty placement pool");
    let hash = key.encode_utf16().fold(0x811c9dc5_u32, |h, c| {
        (h ^ u32::from(c)).wrapping_mul(0x01000193)
    });
    Ok(hash as usize % size)
}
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
    pub fn new(backends: Vec<Backend>, options: Options) -> Result<Self> {
        ensure!(
            !backends.is_empty() && options.attempts > 0 && !options.probe_timeout.is_zero(),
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
        let mut table = Table {
            jobs: LruCache::new(cap(options.job_capacity)?),
            documents: LruCache::new(cap(options.document_capacity)?),
            collections: Default::default(),
        };
        for (k, b) in &options.documents {
            table
                .documents
                .put(DocumentKey::main(k).storage_key(), b.clone());
        }
        Ok(Self {
            backends: Arc::new(backends),
            options: Arc::new(options),
            table: Arc::new(Mutex::new(table)),
            changes: broadcast::channel(256).0,
        })
    }
    fn table(&self) -> MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn changes(&self) -> broadcast::Receiver<Change> {
        self.changes.subscribe()
    }
    fn notify(&self, key: &str, reason: &str) {
        let _ = self.changes.send(Change {
            key: key.into(),
            reason: reason.into(),
        });
    }
    pub fn backend(&self, name: &str) -> Result<&Backend> {
        self.backends
            .iter()
            .find(|b| b.name == name)
            .ok_or_else(|| Error::UnknownBackend(name.to_owned()).into())
    }
    pub fn primary(&self) -> &Backend {
        self.options
            .primary_backend
            .as_deref()
            .and_then(|s| self.backend(s).ok())
            .unwrap_or(&self.backends[0])
    }
    pub fn snapshot(&self) -> Value {
        let table = self.table();
        json!({"backends":self.backends.iter().map(|b|&b.name).collect::<Vec<_>>(),
            "health":self.backends.iter().map(|b|json!({"backend":b.name,"health":if b.available(){"up"}else{"down"}})).collect::<Vec<_>>(),
            "collections":table.collections.iter().map(|(k,v)|json!({"collectionId":k,"backend":v.backend,"source":v.source,"configured":v.configured})).collect::<Vec<_>>(),
            "documents":table.documents.iter().map(|(k,v)|json!({"identifier":k,"backend":v})).collect::<Vec<_>>(),
            "jobs":table.jobs.iter().map(|(k,v)|json!({"jobId":k,"backend":v})).collect::<Vec<_>>()})
    }
    fn required(&self, key: &str, drive: &str) -> &Requirements {
        self.options
            .requirements
            .get(key)
            .or_else(|| self.options.requirements.get(drive))
            .unwrap_or(&self.options.default_requirements)
    }
    pub fn set_placement(&self, drive: &DocumentKey, backend: &str) -> Result<()> {
        let key = collection(drive)?;
        let b = self.backend(backend)?;
        if let Some(reason) = b.facts.missing(self.required(&key, &drive.document_id)) {
            return Err(Error::NoEligible {
                collection: key,
                reasons: vec![reason],
            }
            .into());
        }
        self.table().collections.insert(
            key.clone(),
            Route {
                backend: b.name.clone(),
                source: "override".into(),
                configured: Some(b.name.clone()),
            },
        );
        self.remember(drive, b);
        self.notify(&key, "placement");
        Ok(())
    }
    pub fn forget(&self, k: &DocumentKey) {
        let mut t = self.table();
        t.documents.pop(&k.storage_key());
        if let Ok(key) = collection(k) {
            t.collections.remove(&key);
        }
        drop(t);
        self.notify(&k.document_id, "forgotten");
    }
    pub fn place(&self, drive: &DocumentKey) -> Result<&Backend> {
        let id = &drive.document_id;
        let k = collection(drive)?;
        if let Some(cached) = self.table().collections.get(&k) {
            return self.backend(&cached.backend);
        }
        let req = self.required(&k, id);
        let pinned = self
            .options
            .collections
            .get(&k)
            .or_else(|| self.options.collections.get(id));
        let mut reasons = vec![];
        let mut choices = vec![];
        for b in self.backends.iter() {
            if let Some(reason) = b.facts.missing(req) {
                reasons.push(format!("{} {reason}", b.name));
            } else {
                choices.push(b)
            }
        }
        if choices.is_empty() {
            return Err(Error::NoEligible {
                collection: k,
                reasons,
            }
            .into());
        }
        let target = if let Some(name) = pinned.or(self.options.default_backend.as_ref())
            && let Some(eligible) = choices.iter().find(|b| &b.name == name)
        {
            *eligible
        } else {
            choices[bucket(&k, choices.len())?]
        };
        self.table().collections.insert(
            k.clone(),
            Route {
                backend: target.name.clone(),
                source: if pinned == Some(&target.name) {
                    "override"
                } else {
                    "placed"
                }
                .into(),
                configured: pinned.cloned(),
            },
        );
        self.notify(&k, "placement");
        Ok(target)
    }
    fn remember(&self, key: &DocumentKey, b: &Backend) {
        let previous = self
            .table()
            .documents
            .put(key.storage_key(), b.name.clone());
        if previous.as_ref() != Some(&b.name) {
            self.notify(
                &key.document_id,
                if previous.is_some() {
                    "corrected"
                } else {
                    "learned"
                },
            )
        }
    }
    fn cached(&self, key: &DocumentKey) -> Option<&Backend> {
        let name = self.table().documents.get(&key.storage_key()).cloned()?;
        self.backend(&name).ok()
    }
    async fn probes(
        &self,
        key: &DocumentKey,
        exclude: &BTreeSet<String>,
    ) -> Result<Option<&Backend>> {
        let request = Request::new(
            "documentServed",
            "query Probe($id:String!,$view:ViewFilterInput){documentServed(idOrSlug:$id,view:$view)}",
            json!({"id":key.document_id,"view":{"branch":key.branch}}),
        );
        let results = stream::iter(self.backends.iter().filter(|b| !exclude.contains(&b.name)))
            .map(|b| {
                let op = &request;
                async move {
                    let result = tokio::time::timeout(self.options.probe_timeout, b.execute(op))
                        .await
                        .context("probe timeout")
                        .and_then(|r| r);
                    (b, result)
                }
            })
            .buffered(self.backends.len())
            .collect::<Vec<_>>()
            .await;
        let mut failed = vec![];
        for (b, v) in results {
            match v {
                Ok(Value::Bool(true)) => {
                    self.remember(key, b);
                    return Ok(Some(b));
                }
                Ok(Value::Bool(false)) => {}
                other => failed.push(Failure {
                    backend: b.name.clone(),
                    reason: other
                        .err()
                        .map(|e| e.to_string())
                        .unwrap_or_else(|| "bad probe result".into()),
                }),
            }
        }
        if !failed.is_empty() {
            return Err(Error::Partial(failed).into());
        }
        Ok(None)
    }
    pub async fn has(&self, key: &DocumentKey) -> Result<bool> {
        key.validate()?;
        Ok(self.probes(key, &BTreeSet::new()).await?.is_some())
    }
    pub async fn locate(&self, key: &DocumentKey) -> Result<&Backend> {
        key.validate()?;
        if let Some(b) = self.cached(key) {
            return Ok(b);
        }
        self.probes(key, &BTreeSet::new())
            .await?
            .context(Error::Unavailable)
    }
    /// A mutation is attempted again only on an explicit pre-execution
    /// refusal. A timeout, transport error or GraphQL error is propagated.
    pub async fn dispatch(
        &self,
        key: &DocumentKey,
        drive: Option<&DocumentKey>,
        mut request: Request,
    ) -> Result<Value> {
        key.validate()?;
        let initial = if let Some(d) = drive {
            request.drive = Some(d.document_id.clone());
            self.place(d)?
        } else {
            self.locate(key).await?
        };
        let mut target = initial;
        let mut rejected = BTreeSet::new();
        for attempt in 0..self.options.attempts {
            let result = target.execute(&request).await;
            let refusal = match result {
                Ok(value) => {
                    self.remember(key, target);
                    if let Some(drive) = drive {
                        self.remember(drive, target);
                        if !rejected.is_empty() {
                            let k = collection(drive)?;
                            self.table().collections.insert(
                                k.clone(),
                                Route {
                                    backend: target.name.clone(),
                                    source: "corrected".into(),
                                    configured: Some(initial.name.clone()),
                                },
                            );
                            self.notify(&k, "corrected");
                        }
                    }
                    return Ok(value);
                }
                Err(e) => match e.downcast::<Refused>() {
                    Ok(r) => r,
                    Err(e) => return Err(e),
                },
            };
            rejected.insert(target.name.clone());
            if attempt + 1 == self.options.attempts {
                break;
            }
            target = if let Some(hint) = refusal.owner_hint.filter(|name| !rejected.contains(name))
            {
                self.backend(&hint)?
            } else if let Some(b) = self.probes(drive.unwrap_or(key), &rejected).await? {
                b
            } else {
                break;
            };
            if let Some(d) = drive
                && let Some(reason) = target
                    .facts
                    .missing(self.required(&collection(d)?, &d.document_id))
            {
                bail!(Error::NoEligible {
                    collection: collection(d)?,
                    reasons: vec![reason]
                })
            }
        }
        Err(Error::MisrouteUnresolved(key.document_id.clone()).into())
    }
}
