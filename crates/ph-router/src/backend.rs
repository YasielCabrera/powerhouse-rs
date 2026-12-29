use crate::{Refused, Request, Result, Value, ensure, json};
use async_graphql::{Variables, parser::types::OperationType};
use async_trait::async_trait;
use lru::LruCache;
use ph_api::{Api, Identity};
use ph_sync_graphql::{Changes, Graphql, WrongBackend, is_late, is_outage};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

/// Carries a request to one backend.
#[async_trait]
pub trait Endpoint: Send + Sync + 'static {
    /// Run a query or a mutation and give the value of its field.
    async fn call(&self, request: &Request) -> Result<Value>;
    /// The changes of a subscription. Without it, the backend has none.
    async fn subscribe(&self, _: &Request) -> Result<Changes> {
        anyhow::bail!("subscriptions are unsupported by this backend")
    }
    /// What the backend can do now, if it can tell. The router asks again
    /// before it refuses a placement or a document type.
    async fn facts(&self) -> Result<Option<Facts>> {
        Ok(None)
    }
}
#[async_trait]
impl Endpoint for Graphql {
    async fn call(&self, r: &Request) -> Result<Value> {
        let mut g = match &r.drive {
            Some(id) => self.for_drive(id)?,
            None => self.clone(),
        };
        if let Some(timeout) = r.timeout {
            g = g.within(timeout);
        }
        match g.request(&r.query, r.variables.clone(), &r.field).await {
            Err(e) if e.is::<WrongBackend>() => Err(Refused::default().into()),
            result => result,
        }
    }
    async fn facts(&self) -> Result<Option<Facts>> {
        let query = "query Facts{inspection{info{storage{durable} workflows syncChannels} documentModels{documentType} loadsModelsOnDemand}}";
        let mut found: Value = self.request(query, json!({}), "inspection").await?;
        let types = found["documentModels"].as_array().into_iter().flatten();
        let types = types.filter_map(|m| m["documentType"].as_str().map(str::to_owned));
        // A server that loads a model when it needs it accepts every type.
        let closed = found["loadsModelsOnDemand"] == false;
        let document_types = closed.then(|| types.collect());
        let info = &mut found["info"];
        Ok(Some(Facts {
            known: true,
            workflows: info["workflows"] == true,
            durable_storage: info["storage"]["durable"] == true,
            inspectable: true,
            sync_channels: serde_json::from_value(info["syncChannels"].take())?,
            document_types,
        }))
    }
    async fn subscribe(&self, r: &Request) -> Result<Changes> {
        let g = match &r.drive {
            Some(id) => self.for_drive(id)?,
            None => self.clone(),
        };
        g.subscribe(&r.query, r.variables.clone(), &r.field).await
    }
}

/// The first error as a remote backend words it, with its code.
fn accepted(response: &async_graphql::Response) -> Result<()> {
    let Some(error) = response.errors.first() else {
        return Ok(());
    };
    match error.extensions.as_ref().and_then(|e| e.get("code")) {
        Some(async_graphql::Value::String(code)) => anyhow::bail!("{code}: {}", error.message),
        _ => anyhow::bail!("{}", error.message),
    }
}

/// Bind a caller once. Credentials are rechecked by the same resolvers
/// used by the HTTP route on every operation and subscription delivery.
struct Embedded {
    api: Api,
    identity: Identity,
}
impl Embedded {
    fn request(&self, r: &Request) -> ph_api::Request {
        ph_api::Request::new(&r.query).variables(Variables::from_json(r.variables.clone()))
    }
    fn read_facts(&self) -> Facts {
        let registry = self.api.host.reactor.registry();
        Facts {
            known: true,
            inspectable: true,
            document_types: Some(registry.iter().map(|m| m.id().to_owned()).collect()),
            sync_channels: BTreeSet::from(["graphql".into()]),
            ..Default::default()
        }
    }
}
#[async_trait]
impl Endpoint for Embedded {
    async fn call(&self, r: &Request) -> Result<Value> {
        let ctx = self.api.host.request(self.identity.clone());
        ctx.valid()?;
        if let Some(drive) = &r.drive
            && r.created_drive() != Some(drive.as_str())
            && !self.api.host.holds_drive(drive).await?
        {
            return Err(Refused::default().into());
        }
        let response = self
            .api
            .execute("r", self.identity.clone(), self.request(r))
            .await?;
        accepted(&response)?;
        response
            .data
            .into_json()?
            .get(&r.field)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("missing GraphQL field {}", r.field))
    }
    async fn subscribe(&self, r: &Request) -> Result<Changes> {
        let request = self.request(r);
        let mut stream = (self.api)
            .subscribe("r", self.identity.clone(), request)
            .await?;
        let field = r.field.clone();
        Ok(Box::pin(async_stream::try_stream! {
            use futures::StreamExt;
            while let Some(response)=stream.next().await {
                accepted(&response)?;
                yield response.data.into_json()?[&field].clone();
            }
        }))
    }
    async fn facts(&self) -> Result<Option<Facts>> {
        Ok(Some(self.read_facts()))
    }
}

/// What a backend can do.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Facts {
    /// Whether the backend answered the question.
    pub known: bool,
    /// Whether it runs workflows.
    pub workflows: bool,
    /// Whether it keeps its documents after a stop.
    pub durable_storage: bool,
    /// Whether it has the inspection graph.
    pub inspectable: bool,
    /// The names of its channels to peers.
    pub sync_channels: BTreeSet<String>,
    /// The document types that it has models for. None if that is not known.
    pub document_types: Option<BTreeSet<String>>,
}

/// What a document needs from its backend.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Requirements {
    /// It must run workflows.
    pub workflows: bool,
    /// It must keep its documents after a stop.
    pub durable_storage: bool,
    /// It must have the inspection graph.
    pub inspectable: bool,
    /// It must have these channels to peers.
    pub sync_channels: Vec<String>,
}
impl Requirements {
    pub(crate) fn is_empty(&self) -> bool {
        !self.workflows
            && !self.durable_storage
            && !self.inspectable
            && self.sync_channels.is_empty()
    }
}
impl Facts {
    /// The first requirement that the backend does not meet.
    pub fn missing(&self, required: &Requirements) -> Option<String> {
        let mut missing = if required.workflows && !self.workflows {
            "workflows unavailable".into()
        } else if required.durable_storage && !self.durable_storage {
            "non-durable storage".into()
        } else if required.inspectable && !self.inspectable {
            "inspection unavailable".into()
        } else {
            let channel = required
                .sync_channels
                .iter()
                .find(|c| !self.sync_channels.contains(*c))?;
            format!("missing sync channel {channel}")
        };
        if !self.known {
            missing.push_str(" (facts unknown)")
        }
        Some(missing)
    }
}
/// Failures without an answer in a row before a backend gets a pause.
const FAILURES: u32 = 3;
const PAUSE: Duration = Duration::from_secs(30);
const KNOWN_DRIVES: NonZeroUsize = NonZeroUsize::new(1000).unwrap();

#[derive(Default)]
struct Health {
    failures: u32,
    /// Nothing is sent before this time.
    until: Option<Instant>,
}
struct Known {
    facts: Facts,
    /// Declared by the application, so an answer of the backend changes nothing.
    declared: bool,
}

/// One Reactor behind the router.
#[derive(Clone)]
pub struct Backend {
    /// The name in the options, routes and errors.
    pub name: String,
    pub(crate) endpoint: Arc<dyn Endpoint>,
    facts: Arc<Mutex<Known>>,
    live: Arc<AtomicBool>,
    health: Arc<Mutex<Health>>,
    pause: Duration,
    /// The IDs and slugs that this backend answered as drives, with the ID.
    drives: Arc<Mutex<LruCache<String, String>>>,
}
fn lock<T>(slot: &Mutex<T>) -> MutexGuard<'_, T> {
    slot.lock().unwrap_or_else(|e| e.into_inner())
}
fn is_drive(kind: &Value) -> bool {
    matches!(
        kind.as_str(),
        Some(ph_remote::drive::DRIVE | ph_remote::drive::document_drive::ID)
    )
}
impl Backend {
    /// A backend behind an endpoint of your own.
    pub fn new(name: impl Into<String>, endpoint: impl Endpoint) -> Self {
        Self {
            name: name.into(),
            facts: Arc::new(Mutex::new(Known {
                facts: Facts::default(),
                declared: false,
            })),
            endpoint: Arc::new(endpoint),
            live: Arc::new(AtomicBool::new(true)),
            health: Arc::default(),
            pause: PAUSE,
            drives: Arc::new(Mutex::new(LruCache::new(KNOWN_DRIVES))),
        }
    }
    /// A backend in this process, for one identity.
    pub fn embedded(name: impl Into<String>, api: Api, identity: Identity) -> Self {
        let endpoint = Embedded { api, identity };
        let facts = endpoint.read_facts();
        let backend = Self::new(name, endpoint);
        lock(&backend.facts).facts = facts;
        backend
    }
    /// Declare what this backend can do. The router then does not ask it.
    pub fn facts(self, facts: Facts) -> Self {
        *lock(&self.facts) = Known {
            facts,
            declared: true,
        };
        self
    }
    /// What the router knows about this backend now.
    pub fn current_facts(&self) -> Facts {
        lock(&self.facts).facts.clone()
    }
    /// Ask the backend what it can do. A failure keeps the earlier answer.
    pub async fn refresh_facts(&self) -> Result<()> {
        if lock(&self.facts).declared {
            return Ok(());
        }
        self.admit()?;
        let answer = self.endpoint.facts().await;
        self.note(&answer);
        if let Some(facts) = answer? {
            lock(&self.facts).facts = facts;
        }
        Ok(())
    }
    /// Whether the backend could still tell what it can do.
    pub(crate) fn is_unread(&self) -> bool {
        let known = lock(&self.facts);
        !known.declared && !known.facts.known
    }
    pub(crate) fn missing(&self, required: &Requirements) -> Option<String> {
        lock(&self.facts).facts.missing(required)
    }
    /// The types that this backend certainly cannot create.
    pub(crate) fn lacking(&self, types: &[String]) -> Vec<String> {
        let known = lock(&self.facts);
        let Some(served) = &known.facts.document_types else {
            return vec![];
        };
        let lacking = types.iter().filter(|ty| !served.contains(*ty));
        lacking.cloned().collect()
    }

    /// How long a backend without answers gets no request. 30 seconds by
    /// default. After that, one request finds out whether it is back.
    pub fn pause(mut self, pause: Duration) -> Self {
        self.pause = pause;
        self
    }
    /// Take the backend out of use, or put it back.
    pub fn set_available(&self, up: bool) {
        self.live.store(up, Ordering::Release)
    }
    /// Whether the router sends requests to the backend now.
    pub fn available(&self) -> bool {
        self.live.load(Ordering::Acquire)
            && lock(&self.health).until.is_none_or(|t| Instant::now() >= t)
    }
    /// Let a request through. After a pause, only the first one gets through
    /// until it has its answer.
    fn admit(&self) -> Result<()> {
        let mut health = lock(&self.health);
        let now = Instant::now();
        ensure!(
            self.live.load(Ordering::Acquire) && health.until.is_none_or(|t| now >= t),
            "backend {} down",
            self.name
        );
        if health.until.is_some() {
            health.until = Some(now + self.pause);
        }
        Ok(())
    }
    fn missed(&self) {
        let mut health = lock(&self.health);
        health.failures = health.failures.saturating_add(1);
        if health.failures >= FAILURES {
            health.until = Some(Instant::now() + self.pause);
        }
    }
    /// A watch has delays of its own, so the pause does not hold it back. A
    /// server that accepts it is up again.
    pub(crate) async fn subscribe(&self, request: &Request) -> Result<Changes> {
        ensure!(
            self.live.load(Ordering::Acquire),
            "backend {} down",
            self.name
        );
        let changes = self.endpoint.subscribe(request).await?;
        self.answered();
        Ok(changes)
    }
    fn note<T>(&self, result: &Result<T>) {
        match result {
            Err(error) if is_outage(error) => self.missed(),
            _ => self.answered(),
        }
    }
    /// Wait for an answer until the deadline. A late one counts as none.
    pub(crate) async fn within<T>(
        &self,
        deadline: Duration,
        asked: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        match tokio::time::timeout(deadline, asked).await {
            Ok(answer) => answer,
            Err(_) => {
                self.missed();
                anyhow::bail!("no answer in {deadline:?}")
            }
        }
    }
    fn answered(&self) {
        *lock(&self.health) = Health::default();
    }
    /// Send a request to this backend alone, if it is in use.
    pub async fn execute(&self, request: &Request) -> Result<Value> {
        self.admit()?;
        let result = self.endpoint.call(request).await;
        // A list can take long on a server that answers all the rest.
        let late = result.as_ref().is_err_and(is_late);
        if !(late && request.timeout.is_some()) {
            self.note(&result);
        }
        result
    }

    /// The drive that this request is for, if this backend proved to hold it.
    /// The `Drive-Id` header lets the server refuse a request that belongs to
    /// another one before anything runs.
    pub(crate) fn drive_of(&self, request: &Request) -> Option<String> {
        let vars = &request.variables;
        let mut drives = lock(&self.drives);
        let mut known = |id: &Value| drives.get(id.as_str()?).cloned();
        match request.field.as_str() {
            "execute" | "executeAsync" | "deleteDocument" => known(&vars["id"]),
            "createEmptyDocument" => known(&vars["parent"]),
            "createDocument" => {
                known(&vars["parent"]).or_else(|| request.created_drive().map(str::to_owned))
            }
            "findDocuments" => known(&vars["search"]["parentId"]),
            "deleteDocuments" => vars["ids"].as_array()?.iter().find_map(known),
            "executeBatch" => {
                let mut plans = vars["plans"].as_array()?.iter();
                plans.find_map(|plan| known(&plan["documentIdOrSlug"]))
            }
            _ => None,
        }
    }
    /// Remember the drives among the documents of an answer.
    pub(crate) fn learn(&self, answer: &Value) {
        let pages = ["items", "documents"].map(|list| answer[list].as_array());
        let single = ["document", "source", "target"].map(|name| &answer[name]);
        let listed = pages.into_iter().flatten().flatten();
        for document in listed.chain(single).chain([answer]) {
            if !is_drive(&document["documentType"]) {
                continue;
            }
            let Some(id) = document["id"].as_str().filter(|id| nameable(id)) else {
                continue;
            };
            let mut drives = lock(&self.drives);
            drives.put(id.into(), id.into());
            if let Some(slug) = document["slug"].as_str().filter(|slug| !slug.is_empty()) {
                drives.put(slug.into(), id.into());
            }
        }
    }
    pub(crate) fn forget_drive(&self, id: &str) {
        let mut drives = lock(&self.drives);
        let names = drives.iter().filter(|(_, drive)| *drive == id);
        for name in names.map(|(name, _)| name.clone()).collect::<Vec<_>>() {
            drives.pop(&name);
        }
    }
}
/// Whether a header can name this drive.
fn nameable(id: &str) -> bool {
    id.is_ascii() && !id.contains('.') && ph_wire::validate_name(id).is_ok()
}
impl Request {
    /// A request that nobody can read counts as a write, which never repeats.
    pub(crate) fn is_mutation(&self) -> bool {
        if !self.query.contains("mutation") {
            return false;
        }
        let Ok(document) = ph_api::parse_query(&self.query) else {
            return true;
        };
        let mut operations = document.operations.iter();
        operations.any(|(_, operation)| operation.node.ty == OperationType::Mutation)
    }
    /// The drive that this request creates without a parent. Its server cannot
    /// hold it yet, and accepts the request all the same.
    pub(crate) fn created_drive(&self) -> Option<&str> {
        let header = &self.variables["doc"]["header"];
        let creates = self.field == "createDocument"
            && self.variables["parent"].is_null()
            && is_drive(&header["documentType"]);
        let id = creates.then(|| header["id"].as_str()).flatten();
        id.filter(|id| nameable(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use ph_api::Host;
    use ph_sdk::{Action, Client, Reactor};

    #[test]
    fn a_text_that_is_too_deep_to_read_counts_as_a_write() {
        let request = |query: String| Request::new("mutation", query, Value::Null);
        let nested = |levels: usize| {
            let (open, close) = ("[".repeat(levels), "]".repeat(levels));
            request(format!("{{mutation(a:{open}1{close})}}"))
        };
        assert!(!nested(10).is_mutation());
        for levels in [200, 2_000, 1_000_000] {
            assert!(nested(levels).is_mutation());
        }
    }

    #[tokio::test]
    async fn an_event_of_an_embedded_backend_can_need_too_much() -> Result<()> {
        let client = Client::new(Reactor::memory(ph_examples::registry()?)?);
        let api = Api::new(Host::open(client.reactor().clone()))?;
        let backend = Backend::embedded("a", api, Identity::default());
        let key = client.create_named(ph_examples::SPRINT, "Plan").await?;
        // Each name needs memory again in each of 1,024 copies.
        let name = "n".repeat(2_000);
        let names: String = (0..16).map(|n| format!("{name}{n}:id ")).collect();
        let large = (1..=10).fold(format!("fragment a0 on PHDocument{{{names}}}"), |all, n| {
            let below = n - 1;
            format!("{all}fragment a{n} on PHDocument{{...a{below} ...a{below}}}")
        });
        for (part, rest, fits) in [("id", "", true), ("...a10", &*large, false)] {
            let query = format!(
                "subscription{{documentChanges(search:{{}}){{documents{{{part}}}}}}}{rest}"
            );
            let request = Request::new("documentChanges", query, serde_json::json!({}));
            let mut changes = backend.subscribe(&request).await?;
            // The backend listens when the first event is asked for.
            let edit = async {
                tokio::task::yield_now().await;
                let goal = Action::new("SET_GOAL", serde_json::json!({"goal": part}));
                client.apply(&key.key(), goal).await
            };
            let (event, edited) = tokio::join!(changes.next(), edit);
            edited?;
            assert_eq!(event.expect("an event").is_ok(), fits, "{part:.10}");
        }
        Ok(())
    }
}
