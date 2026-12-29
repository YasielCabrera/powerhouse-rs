//! The clients of the load test. `scripts/load.mjs` starts this program and the
//! server, and reads the results. See `docs/operations.md`.
//!
//! Each client has its own account, key, HTTP connections, WebSocket and
//! replica. The commands come as JSON lines on standard input, and each answer
//! is one JSON line.
use anyhow::{Context, Result, anyhow, bail, ensure};
use futures::{StreamExt, TryStreamExt, future::try_join_all, stream};
use ph_identity::{AppKey, Claims, Credentials};
use ph_sdk::{
    Action, CancellationToken, Client as Local, DocumentKey, GLOBAL, Reactor, system_models,
};
use ph_signing::{Identity, User};
use ph_store_sqlite::SqliteStore;
use ph_sync::{Remote, SyncManager};
use ph_sync_graphql::{Changes, Graphql, Refused};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io::{BufRead, ErrorKind, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex as AsyncMutex, RwLock, RwLockReadGuard, Semaphore, mpsc::UnboundedReceiver},
    task::JoinSet,
    time::MissedTickBehavior,
};

// As in the server.
#[global_allocator]
static MEMORY: ph_switchboard::Memory = ph_switchboard::Memory;

/// The accepted edits that the end of the run looks for on the server.
const KEPT_EDITS: usize = 20_000;
/// The most texts of errors that a run keeps. An endless list of different
/// ones would be a leak of its own.
const TEXTS: usize = 100;
/// The server does not tell when a subscription starts. After this time, no
/// change can get lost between it and an answer.
const STARTS: Duration = Duration::from_secs(1);
/// An event that comes later than this counts as lost.
const LATE: Duration = Duration::from_secs(30);
/// After a restart, a subscriber can still report the time without a server.
const GRACE: Duration = Duration::from_secs(3);
/// A replica that does not agree with the server after this time differs.
const SETTLE: Duration = Duration::from_secs(120);

/// The sizes and rates of a run. Each rate counts all clients together.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Plan {
    clients: usize,
    /// How many of the clients also have a replica, with its store on the disk.
    replicas: usize,
    /// More subscribers, which take their events slower than they come.
    slow: usize,
    /// How long the token of a client is valid.
    token_seconds: u64,
    /// For the stores of the replicas.
    folder: PathBuf,
    drives: usize,
    documents: usize,
    seed: u64,
    /// Seconds between two exchanges of a replica.
    sync_every: f64,
    /// Seconds until a client signs off, and a new one takes its place.
    session: f64,
    edits_per_second: f64,
    local_edits_per_second: f64,
    reads_per_second: f64,
    lists_per_second: f64,
    history_per_second: f64,
    workflow_runs_per_second: f64,
    uploads_per_second: f64,
    creates_per_second: f64,
    upload_bytes: usize,
    /// The type of a drive.
    drive_model: String,
}
impl Plan {
    /// Edits per second, on the server and in replicas.
    fn edits(&self) -> f64 {
        (self.edits_per_second + self.local_edits_per_second).max(1.)
    }
}

// Results

/// Latencies in steps of 2%, so that a long run needs no more memory.
#[derive(Clone, Default)]
struct Histogram(BTreeMap<u16, u64>);
impl Histogram {
    const STEP: f64 = 1.02;
    fn add(&mut self, spent: Duration) {
        let micros = (spent.as_micros() as f64).max(1.);
        *self
            .0
            .entry(micros.log(Self::STEP).round() as u16)
            .or_default() += 1;
    }
    fn count(&self) -> u64 {
        self.0.values().sum()
    }
    /// The latency in milliseconds that this share of the requests stayed below.
    fn quantile(&self, share: f64) -> f64 {
        let rank = (self.count() as f64 * share).ceil() as u64;
        let mut seen = 0;
        for (step, count) in &self.0 {
            seen += count;
            if seen >= rank {
                return (Self::STEP.powi((*step).into()) / 10.).round() / 100.;
            }
        }
        0.
    }
    fn report(&self) -> Value {
        json!({"count":self.count(),"p50":self.quantile(0.5),"p95":self.quantile(0.95),
        "p99":self.quantile(0.99),"max":self.quantile(1.)})
    }
}
#[derive(Default)]
struct Results {
    /// Since the start of the phase, and since the last report.
    total: BTreeMap<&'static str, Histogram>,
    recent: BTreeMap<&'static str, Histogram>,
    errors: BTreeMap<&'static str, u64>,
    messages: BTreeMap<String, u64>,
    /// Why the server ended subscriptions that the client then opened again.
    ends: BTreeMap<String, u64>,
}
#[derive(Clone, Default)]
struct Meter(Arc<Mutex<Results>>);
impl Meter {
    fn add(&self, kind: &'static str, spent: Duration) {
        let mut results = self.0.lock().unwrap();
        results.total.entry(kind).or_default().add(spent);
        results.recent.entry(kind).or_default().add(spent);
    }
    /// Count an error, and tell the first one of each text at once.
    fn fail(&self, kind: &'static str, error: &anyhow::Error) {
        let mut results = self.0.lock().unwrap();
        *results.errors.entry(kind).or_default() += 1;
        let text = format!("{kind}: {error:#}");
        if let Some(count) = results.messages.get_mut(&text) {
            *count += 1;
        } else if results.messages.len() < TEXTS {
            let _ = say(json!({"error":{"kind":kind,"code":code(error),"text":text}}));
            results.messages.insert(text, 1);
        }
    }
    fn end(&self, reason: String) {
        *self.0.lock().unwrap().ends.entry(reason).or_default() += 1;
    }
    /// Time a request from the moment that it was due. A request that had to
    /// wait for a slow one before it counts with the time of its wait.
    async fn time<T>(
        &self,
        kind: &'static str,
        due: Instant,
        work: impl Future<Output = Result<T>>,
    ) -> Option<T> {
        match work.await {
            Ok(value) => {
                self.add(kind, due.elapsed());
                Some(value)
            }
            Err(error) => {
                self.fail(kind, &error);
                None
            }
        }
    }
    fn report(&self, seconds: f64, whole: bool) -> Value {
        let mut results = self.0.lock().unwrap();
        let recent = std::mem::take(&mut results.recent);
        let from = if whole { &results.total } else { &recent };
        let requests: BTreeMap<_, _> = from
            .iter()
            .map(|(kind, histogram)| {
                let mut line = histogram.report();
                line["perSecond"] =
                    json!((histogram.count() as f64 / seconds * 100.).round() / 100.);
                (kind, line)
            })
            .collect();
        json!({"seconds":(seconds * 10.).round() / 10.,"requests":requests,
            "errors":results.errors,"messages":results.messages,"ends":results.ends})
    }
}

/// The code that the server gave to an error.
fn code(error: &anyhow::Error) -> Option<&str> {
    error.downcast_ref::<Refused>()?.code.as_deref()
}
/// Whether the server said that it ends a subscription, and why. Without its
/// word the connection broke, which is an error.
fn announced(error: &anyhow::Error) -> Option<&str> {
    code(error).filter(|code| {
        [
            "UNAUTHENTICATED",
            "credential-revoked",
            "SUBSCRIPTION_LAGGED",
            "SERVER_SHUTDOWN",
            "shutdown",
        ]
        .contains(code)
    })
}

/// A repeatable choice. The load needs no good randomness.
#[derive(Clone)]
struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, limit: usize) -> usize {
        (self.next() % limit.max(1) as u64) as usize
    }
}

// Clients

struct Account {
    key: AppKey,
    address: String,
}
impl Account {
    fn new(number: usize) -> Self {
        Self {
            key: AppKey::generate(),
            address: format!("0x{:040x}", number + 1),
        }
    }
    fn claims(&self) -> Claims {
        Claims {
            address: self.address.clone(),
            app_key: self.key.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        }
    }
    fn signer(&self) -> Identity {
        let user = User {
            address: self.address.clone(),
            network_id: "eip155".into(),
            chain_id: 1,
        };
        Identity::from_key(self.key.signing_key(), "Load test", user)
    }
    fn bearer(&self, seconds: u64) -> Result<String> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let key = &self.key;
        Ok(key.bearer(&self.address, "eip155", 1, now, seconds, None)?)
    }
    /// A token for each request, made again before it ends.
    fn tokens(
        self: &Arc<Self>,
        seconds: u64,
    ) -> impl Fn() -> Result<String> + Send + Sync + 'static {
        let account = self.clone();
        let last: Mutex<Option<(Instant, String)>> = Mutex::default();
        move || {
            let mut last = last.lock().unwrap();
            if let Some((made, token)) = &*last
                && made.elapsed().as_secs() < seconds / 2
            {
                return Ok(token.clone());
            }
            let token = account.bearer(seconds)?;
            *last = Some((Instant::now(), token.clone()));
            Ok(token)
        }
    }
}

/// An edit that the server or a replica accepted.
#[derive(Clone)]
struct Edit {
    document: String,
    action: String,
}
/// A fair sample of the accepted edits.
struct Kept {
    seen: usize,
    edits: Vec<Edit>,
    random: Random,
}
impl Kept {
    fn add(&mut self, edit: Edit) {
        self.seen += 1;
        if self.edits.len() < KEPT_EDITS {
            self.edits.push(edit);
            return;
        }
        let place = self.random.below(self.seen);
        if let Some(old) = self.edits.get_mut(place) {
            *old = edit;
        }
    }
}

/// The number of edits of each document.
type State = Arc<[(usize, u32)]>;

/// A drive and its documents.
#[derive(Clone, Debug)]
struct Drive {
    id: String,
    documents: Vec<String>,
}

struct Load {
    plan: Plan,
    /// The address of the server, without a path.
    url: String,
    accounts: Vec<Arc<Account>>,
    drives: Vec<Drive>,
    meter: Meter,
    kept: Mutex<Kept>,
    /// The documents that clients added to a drive during the run.
    added: Mutex<HashMap<String, Vec<String>>>,
    /// When each goal was sent, for the time until a subscriber hears of it.
    sent: Mutex<HashMap<String, Instant>>,
    sessions: AtomicU64,
    /// A number for each document, to keep what subscribers heard small.
    numbers: Mutex<HashMap<String, usize>>,
    /// The documents that somebody edited during the run.
    edited: Mutex<HashSet<usize>>,
    /// The last read of all documents, and when it started.
    state: AsyncMutex<(Option<Instant>, State)>,
    /// What each subscriber knows, for the comparison at the end.
    subscribers: Mutex<Vec<Arc<Heard>>>,
    /// Each request holds it to read. The run takes it to write while the
    /// server starts again.
    gate: RwLock<()>,
    restarting: AtomicBool,
    /// The slow subscribers catch up at the end of the run.
    hurry: AtomicBool,
    /// The place in `drives` of the drive that each client works with.
    homes: Vec<AtomicUsize>,
    http: reqwest::Client,
}

fn request(kind: &str) -> &str {
    match kind {
        "edit" => {
            "mutation($id:String!,$actions:[ActionInput!]!){execute(documentIdOrSlug:$id,actions:$actions){id revisionsList{scope revision}}}"
        }
        "read" => "query($id:String!){document(idOrSlug:$id){document{id name state}}}",
        "list" => {
            "query($parent:String!){findDocuments(search:{parentId:$parent},paging:{limit:50}){items{id name documentType lastModifiedAtUtcIso} hasNextPage}}"
        }
        "history" => {
            "query($id:String!){documentOperations(filter:{documentIdOrSlug:$id,scopes:[\"global\"]},paging:{limit:100}){items{id index action{id type input}}}}"
        }
        "create" => {
            "mutation($type:String!,$parent:String){createEmptyDocument(documentType:$type,parentIdOrSlug:$parent){id}}"
        }
        "workflow" => {
            "mutation($id:String!){workflowRuntime{fire(workflowId:$id,payload:{ready:true}){runId status error}}}"
        }
        "workflowList" => {
            "query($id:String!){workflowRuntime{runsPage(workflowId:$id,paging:{limit:25}){items{id status}}}}"
        }
        "changes" => {
            "subscription{documentChanges(search:{type:\"lab/sprint\"}){type documents{id state revisionsList{scope revision}}}}"
        }
        "revisions" => {
            "query($parent:String!,$cursor:String){findDocuments(search:{type:\"lab/sprint\",parentId:$parent},paging:{limit:500,cursor:$cursor}){items{id revisionsList{scope revision}} hasNextPage cursor}}"
        }
        _ => unreachable!("unknown request"),
    }
}

impl Load {
    /// The connection of one client. Each has a pool of its own.
    fn connect(&self, client: usize) -> Result<Graphql> {
        self.connect_to(&self.url, client)
    }
    fn connect_to(&self, server: &str, client: usize) -> Result<Graphql> {
        let url = format!("{server}/graphql/r");
        let peer = Graphql::with_timeout(&url, Duration::from_secs(60))?;
        Ok(peer.authenticated(self.accounts[client].tokens(self.plan.token_seconds)))
    }
    async fn ask(&self, peer: &Graphql, kind: &str, input: Value, field: &str) -> Result<Value> {
        peer.request(request(kind), input, field).await
    }
    /// The drive that a client works with. Four clients share a drive, and so
    /// edit the same documents. The next session of each moves to another drive,
    /// so that no drive gets all edits of a long run. A replica needs longer to
    /// open the longer the history of its drive is.
    fn home(&self, client: usize) -> &Drive {
        &self.drives[self.homes[client].load(Ordering::Relaxed)]
    }
    fn move_on(&self, client: usize, sessions: usize) {
        let groups = self.plan.clients.div_ceil(4);
        let home = (client / 4 + sessions * groups) % self.drives.len();
        self.homes[client].store(home, Ordering::Relaxed);
    }
    /// The documents of a drive, with those that clients added.
    fn documents(&self, drive: &Drive) -> Vec<String> {
        let added = self.added.lock().unwrap().get(&drive.id).cloned();
        [drive.documents.clone(), added.unwrap_or_default()].concat()
    }
    /// Four of five requests stay in the drive of the client.
    fn pick(&self, client: usize, random: &mut Random) -> (&str, &str) {
        let drive = if random.below(5) == 0 {
            &self.drives[random.below(self.drives.len())]
        } else {
            self.home(client)
        };
        let document = &drive.documents[random.below(drive.documents.len())];
        (&drive.id, document)
    }

    async fn create(&self, peer: &Graphql, model: &str, parent: Option<&str>) -> Result<String> {
        let input = json!({"type":model,"parent":parent});
        let made = self.ask(peer, "create", input, "createEmptyDocument");
        let made = made.await?;
        Ok(made["id"].as_str().context("missing id")?.to_owned())
    }
    /// Create the drives and documents through the server.
    async fn fill(&self) -> Result<Vec<Drive>> {
        // A home for the documents of all drives, in equal parts.
        let share = |n: usize| {
            let Plan {
                documents, drives, ..
            } = self.plan;
            documents / drives + usize::from(n < documents % drives)
        };
        let peers = (0..self.plan.clients)
            .map(|n| self.connect(n))
            .collect::<Result<Vec<_>>>()?;
        let peers = &peers;
        let model = self.plan.drive_model.as_str();
        // As many drives at a time as clients, and one after the other in a
        // drive, as one person would add documents.
        let made: Vec<Result<(usize, Drive)>> = stream::iter(0..self.plan.drives)
            .map(|n| async move {
                let peer = &peers[n % peers.len()];
                let create = async |model, parent| {
                    let due = Instant::now();
                    let id = self.create(peer, model, parent).await?;
                    self.meter.add("create", due.elapsed());
                    anyhow::Ok(id)
                };
                let id = create(model, None).await?;
                let mut documents = vec![];
                for _ in 0..share(n) {
                    documents.push(create(ph_examples::SPRINT, Some(id.as_str())).await?);
                }
                Ok((n, Drive { id, documents }))
            })
            .buffer_unordered(self.plan.clients.clamp(1, 16))
            .collect()
            .await;
        let mut made = made.into_iter().collect::<Result<Vec<_>>>()?;
        made.sort_by_key(|(n, _)| *n);
        Ok(made.into_iter().map(|(_, drive)| drive).collect())
    }

    fn goal(&self, client: usize, random: &mut Random) -> (String, Action) {
        let goal = format!("Client {client} plans step {:016x}", random.next());
        let action = Action::new("SET_GOAL", json!({"goal":goal}));
        (goal, action)
    }
    fn number(&self, document: &str) -> usize {
        let mut numbers = self.numbers.lock().unwrap();
        let next = numbers.len();
        match numbers.get(document) {
            Some(number) => *number,
            None => *numbers.entry(document.into()).or_insert(next),
        }
    }
    /// The documents of all drives with their number of edits.
    async fn revisions(&self, peer: &Graphql) -> Result<Vec<(usize, u32)>> {
        let drives = stream::iter(0..self.drives.len())
            .map(|drive| self.revisions_of(peer, &self.drives[drive].id));
        let drives: Vec<Vec<_>> = drives.buffer_unordered(4).try_collect().await?;
        Ok(drives.concat())
    }
    async fn revisions_of(&self, peer: &Graphql, drive: &str) -> Result<Vec<(usize, u32)>> {
        let (mut found, mut cursor) = (vec![], Value::Null);
        loop {
            let input = json!({"parent":drive,"cursor":cursor});
            let page = self.ask(peer, "revisions", input, "findDocuments").await?;
            for document in page["items"].as_array().into_iter().flatten() {
                let id = document["id"].as_str().context("missing id")?;
                found.push((self.number(id), revision(document)));
            }
            if page["hasNextPage"] != true {
                return Ok(found);
            }
            cursor = page["cursor"].clone();
        }
    }
    /// Wait while the server starts again. True if the caller waited.
    async fn pass(&self) -> (RwLockReadGuard<'_, ()>, bool) {
        match self.gate.try_read() {
            Ok(pass) => (pass, false),
            Err(_) => (self.gate.read().await, true),
        }
    }
    fn keep(&self, document: &str, action: &str) {
        let number = self.number(document);
        self.edited.lock().unwrap().insert(number);
        self.kept.lock().unwrap().add(Edit {
            document: document.into(),
            action: action.into(),
        });
    }
    async fn edit(
        &self,
        peer: &Graphql,
        client: usize,
        document: &str,
        random: &mut Random,
    ) -> Result<()> {
        let (goal, mut action) = self.goal(client, random);
        let signer = self.accounts[client].signer();
        signer.sign_for(document, "main", &mut action, "")?;
        {
            let mut sent = self.sent.lock().unwrap();
            if sent.len() > 10_000 {
                sent.retain(|_, at| at.elapsed() < Duration::from_secs(60));
            }
            sent.insert(goal, Instant::now());
        }
        let input = json!({"id":document,"actions":[action]});
        self.ask(peer, "edit", input, "execute").await?;
        self.keep(document, &action.id);
        Ok(())
    }
    async fn upload(&self, client: usize, random: &mut Random) -> Result<()> {
        let account = &self.accounts[client];
        let mut bytes = vec![0; self.plan.upload_bytes];
        for part in bytes.chunks_mut(8) {
            part.copy_from_slice(&random.next().to_le_bytes()[..part.len()]);
        }
        let token = account.bearer(self.plan.token_seconds)?;
        let url = format!("{}/attachments/reservations", self.url);
        let named = json!({"fileName":"load.bin","mimeType":"application/octet-stream"});
        let request = self.http.post(&url).header("authorization", &token);
        let reserved: Value = accepted(request.json(&named)).await?.json().await?;
        let id = reserved["reservationId"].as_str().context("reservation")?;
        let hash = hex::encode(Sha256::digest(&bytes));
        let request = self
            .http
            .put(format!("{url}/{id}"))
            .header("authorization", &token);
        let stored: Value = accepted(request.body(bytes)).await?.json().await?;
        ensure!(stored["hash"] == hash, "the server has other bytes");
        Ok(())
    }
}
/// The number of edits of a document.
fn revision(document: &Value) -> u32 {
    let scopes = document["revisionsList"].as_array();
    let global = scopes
        .into_iter()
        .flatten()
        .find(|row| row["scope"] == GLOBAL);
    global
        .and_then(|row| row["revision"].as_u64())
        .unwrap_or_default() as u32
}
async fn accepted(request: reqwest::RequestBuilder) -> Result<reqwest::Response> {
    let response = request.send().await?;
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    bail!("HTTP {status}: {}", response.text().await?)
}

/// The replica of a client, which a process on another computer would have. Its
/// store is on the disk, as in a native app. In memory, the replicas of a long
/// run would keep the history of all drives many times.
struct Replica {
    store: SqliteStore,
    file: PathBuf,
    client: usize,
    drive: Drive,
    remote: Remote,
    local: Local,
    manager: SyncManager,
    transport: Graphql,
}
impl Replica {
    async fn open(load: &Load, client: usize) -> Result<Self> {
        let mut registry = ph_examples::registry()?;
        system_models::register(&mut registry)?;
        let session = load.sessions.fetch_add(1, Ordering::Relaxed);
        let id = format!("load-{client}-{session}");
        let file = load.plan.folder.join(format!("{id}.sqlite3"));
        let store = SqliteStore::open(&file).await?;
        let reactor = Reactor::builder(registry)
            .identity(load.accounts[client].signer())
            .store(Arc::new(store.clone()))
            .build()?;
        let drive = load.home(client).clone();
        Ok(Self {
            store,
            file,
            client,
            remote: Remote::drive(&id, &drive.id),
            drive,
            local: Local::new(reactor.clone()),
            manager: SyncManager::new(reactor),
            transport: load.connect(client)?,
        })
    }
    async fn exchange(&self) -> Result<ph_sync::Exchange> {
        let limit = Duration::from_secs(60);
        let done = self.manager.sync(&self.remote, &self.transport, limit);
        let done = done.await?;
        ensure!(
            done.dead_letters == 0 && done.rejected == 0 && done.held == 0,
            "refused operations: {done:?}"
        );
        Ok(done)
    }
    async fn edit(&self, load: &Load, random: &mut Random) -> Result<()> {
        let documents = &self.drive.documents;
        let key = DocumentKey::main(&documents[random.below(documents.len())]);
        let (_, action) = load.goal(self.client, random);
        let id = action.id.clone();
        self.local.apply(&key, action).await?;
        load.keep(&key.document_id, &id);
        Ok(())
    }
    /// The client goes away, with everything that it had.
    async fn close(self) -> Result<()> {
        self.store.close().await;
        for end in ["", "-wal", "-shm"] {
            let mut file = self.file.clone().into_os_string();
            file.push(end);
            match std::fs::remove_file(file) {
                Err(error) if error.kind() != ErrorKind::NotFound => return Err(error.into()),
                _ => (),
            }
        }
        Ok(())
    }
    /// Exchange until the server has every edit of this replica. Others go on,
    /// so there can always be news from them.
    async fn deliver(&self) -> Result<()> {
        let start = Instant::now();
        while self.exchange().await?.pending > 0 {
            ensure!(start.elapsed() < SETTLE, "the edits do not arrive");
        }
        Ok(())
    }
    /// Exchange until neither side has more, when nobody edits.
    async fn settle(&self) -> Result<()> {
        let start = Instant::now();
        loop {
            let done = self.exchange().await?;
            if done.received == 0 && done.pushed == 0 && done.pending == 0 {
                return Ok(());
            }
            ensure!(start.elapsed() < SETTLE, "the replica does not catch up");
        }
    }
    /// The documents that this replica and the server have in another state.
    async fn differences(&self, load: &Load) -> Result<Vec<String>> {
        let mut different = vec![];
        for id in &load.documents(&self.drive) {
            let input = json!({"id":id});
            let read = load.ask(&self.transport, "read", input, "document");
            let server = &read.await?["document"]["state"][GLOBAL];
            let own = self.local.read().get(&DocumentKey::main(id)).await?;
            if own.is_none_or(|own| own.state[GLOBAL] != *server) {
                different.push(id.clone());
            }
        }
        Ok(different)
    }
}

// The run

/// Something that does one kind of request after the other.
trait Actor: Sync {
    fn act(
        &self,
        load: &Load,
        kind: &'static str,
        random: &mut Random,
    ) -> impl Future<Output = Result<()>> + Send;
}
impl Actor for Replica {
    async fn act(&self, load: &Load, kind: &'static str, random: &mut Random) -> Result<()> {
        match kind {
            "sync" => self.exchange().await.map(drop),
            _ => self.edit(load, random).await,
        }
    }
}
/// Do one kind of request at a steady rate until the run stops.
async fn every(
    load: &Load,
    stop: &CancellationToken,
    kind: &'static str,
    seconds: f64,
    seed: u64,
    actor: &impl Actor,
) {
    // A rate of 0 per second.
    if !seconds.is_finite() {
        return;
    }
    let mut random = Random(seed);
    let period = Duration::from_secs_f64(seconds);
    let phase = period.mul_f64(random.below(1000) as f64 / 1000.);
    let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + phase, period);
    timer.set_missed_tick_behavior(MissedTickBehavior::Burst);
    while let Some(due) = stop.run_until_cancelled(timer.tick()).await {
        let (_pass, waited) = load.pass().await;
        let mut due = due.into_std();
        if waited {
            // The time without a server does not count.
            due = Instant::now();
            // Without a new phase, all clients would send at the same time.
            timer.reset_after(period.mul_f64(random.below(1000) as f64 / 1000.));
        }
        let work = actor.act(load, kind, &mut random);
        load.meter.time(kind, due, work).await;
    }
}

/// Replace the replica of a client after each session. Returns the one that is
/// open at the end of the run.
async fn replicate(
    load: &Load,
    client: usize,
    stop: &CancellationToken,
    mut random: Random,
) -> Option<Replica> {
    let edits = load.plan.replicas as f64 / load.plan.local_edits_per_second;
    // The first sessions have different lengths, so that they do not all end at
    // the same time.
    let mut length = load.plan.session * (random.below(1000) + 1) as f64 / 1000.;
    let mut sessions = 0;
    while !stop.is_cancelled() {
        load.move_on(client, sessions);
        let opened = async {
            let (_pass, _) = load.pass().await;
            let start = Instant::now();
            let opened = async {
                let replica = Replica::open(load, client).await?;
                replica.exchange().await?;
                Ok(replica)
            };
            load.meter.time("open", start, opened).await
        };
        let Some(replica) = opened.await else {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        };
        let ended = stop.child_token();
        let (syncs, writes) = (random.next(), random.next());
        let limit = async {
            let sleep = tokio::time::sleep(Duration::from_secs_f64(length));
            ended.run_until_cancelled(sleep).await;
            ended.cancel();
        };
        tokio::join!(
            limit,
            every(load, &ended, "sync", load.plan.sync_every, syncs, &replica),
            every(load, &ended, "localEdit", edits, writes, &replica),
        );
        if stop.is_cancelled() {
            return Some(replica);
        }
        // The server has every edit before the replica goes away.
        let (_pass, _) = load.pass().await;
        let last = async {
            replica.deliver().await?;
            replica.close().await
        };
        load.meter.time("close", Instant::now(), last).await;
        length = load.plan.session;
        sessions += 1;
    }
    None
}

/// What a subscriber does about the end of its token.
#[derive(Clone, Copy, PartialEq)]
enum Habit {
    /// It subscribes again in time, and ends the old subscription after that.
    Renews,
    /// The server ends the subscription, and then it subscribes again.
    Forgets,
    /// It takes its events slowly, until the server ends the subscription.
    Slow,
}
/// What one subscriber knows: the number of edits of each document.
struct Heard {
    name: String,
    revisions: Mutex<Vec<u32>>,
}
impl Heard {
    fn hear(&self, document: usize, revision: u32) {
        let mut known = self.revisions.lock().unwrap();
        if known.len() <= document {
            known.resize(document + 1, 0);
        }
        // An answer can be older than an event that came before it.
        known[document] = known[document].max(revision);
    }
    /// How many of these documents have changes that it did not hear of.
    fn behind(&self, state: &[(usize, u32)]) -> usize {
        let known = self.revisions.lock().unwrap();
        let has = |document: usize| known.get(document).copied().unwrap_or_default();
        state.iter().filter(|(id, last)| has(*id) < *last).count()
    }
}
struct Subscriber<'a> {
    load: &'a Load,
    client: usize,
    habit: Habit,
    heard: Arc<Heard>,
}
impl Subscriber<'_> {
    fn note(&self, event: &Value) {
        for document in event["documents"].as_array().into_iter().flatten() {
            if let Some(id) = document["id"].as_str() {
                self.heard.hear(self.load.number(id), revision(document));
            }
            // The time of a slow one says nothing about the server.
            let goal = document["state"][GLOBAL]["goal"].as_str();
            let goal = goal.filter(|_| self.habit != Habit::Slow);
            let sent = goal.and_then(|goal| self.load.sent.lock().unwrap().get(goal).copied());
            if let Some(sent) = sent {
                self.load.meter.add("event", sent.elapsed());
            }
        }
    }
    /// A subscription, and when to replace it.
    async fn open(&self) -> Result<(Changes, tokio::time::Instant)> {
        let life = match self.habit {
            // Otherwise its token would end before it is far enough behind.
            Habit::Slow => self.load.plan.token_seconds.max(3600),
            _ => self.load.plan.token_seconds,
        };
        let account = self.load.accounts[self.client].clone();
        let url = format!("{}/graphql/r", self.load.url);
        let peer = Graphql::with_timeout(&url, Duration::from_secs(60))?;
        let peer = peer.authenticated(move || account.bearer(life));
        let mut query = request("changes").to_owned();
        if self.habit == Habit::Slow {
            // Megabytes wait on the way to a slow client. If they need more
            // than 10 seconds, the server takes the client for a lost one and
            // cannot say why it ends the connection. So the client takes about
            // 3 MB per second, also when there are few edits.
            let copies = (25_000. / self.load.plan.edits()).clamp(250., 2500.) as usize;
            let copies: String = (0..copies).map(|n| format!("copy{n}:state ")).collect();
            query = query.replace("{id state", &format!("{{{copies} id state"));
        }
        // Not all at once.
        let early = Duration::from_secs(life).mul_f64(0.2 + 0.2 * (self.client % 10) as f64 / 10.);
        let renew = tokio::time::Instant::now() + Duration::from_secs(life) - early;
        let events = peer.subscribe(&query, json!({}), "documentChanges").await?;
        Ok((events, renew))
    }
    /// The state of all documents, some time after a new subscription. After a
    /// restart all subscribers need it at once, and the same one is good for
    /// each that asked before the read started.
    async fn state(&self) -> Result<State> {
        tokio::time::sleep(STARTS).await;
        let asked = Instant::now();
        let mut last = self.load.state.lock().await;
        if last.0.is_none_or(|started| started < asked) {
            let started = Instant::now();
            let peer = self.load.connect(self.client)?;
            *last = (Some(started), self.load.revisions(&peer).await?.into());
        }
        Ok(last.1.clone())
    }
    /// The subscription was open all the time, so its own events have to bring
    /// this state. The number of documents for which they did not.
    async fn wait_for(&self, state: &[(usize, u32)], events: &mut Changes) -> Result<usize> {
        let limit = tokio::time::Instant::now() + LATE;
        loop {
            let behind = self.heard.behind(state);
            if behind == 0 {
                return Ok(0);
            }
            match tokio::time::timeout_at(limit, events.next()).await {
                Ok(event) => self.note(&event.context("the subscription ended without a reason")??),
                Err(_) => return Ok(behind),
            }
        }
    }
    /// Follow the changes until the server ends the subscription. `ended` is
    /// the end of the one before, and `ready` waits for the first one.
    async fn follow(
        &self,
        ended: &mut Option<Instant>,
        ready: &mut Option<Arc<Semaphore>>,
    ) -> Result<()> {
        let (mut events, mut renew) = self.open().await?;
        if let Some(ready) = ready.take() {
            // Nobody edits before all subscribers are ready.
            tokio::time::sleep(STARTS).await;
            ready.add_permits(1);
        } else {
            // Everything that changed while there was no subscription.
            for &(document, revision) in self.state().await?.iter() {
                self.heard.hear(document, revision);
            }
            if let Some(since) = ended.take() {
                self.load.meter.add("resume", since.elapsed());
            }
        }
        let accepted = || self.load.kept.lock().unwrap().seen;
        let (before, mut taken) = (accepted(), 0);
        loop {
            let due = tokio::time::sleep_until(renew);
            let event = tokio::select! {
                event = events.next() => event,
                () = due, if self.habit == Habit::Renews => {
                    // Until here the old subscription is still open.
                    let since = Instant::now();
                    let (next, later) = self.open().await?;
                    let state = self.state().await?;
                    self.load.meter.add("renew", since.elapsed());
                    let missed = self.wait_for(&state, &mut events).await?;
                    if missed > 0 {
                        let error = anyhow!("a subscription left out changes of {missed} documents");
                        self.load.meter.fail("event", &error);
                    }
                    for &(document, revision) in state.iter() {
                        self.heard.hear(document, revision);
                    }
                    (events, renew) = (next, later);
                    continue;
                }
            };
            self.note(&event.context("the subscription ended without a reason")??);
            taken += 1;
            // Half as fast as the edits. A client that takes even less loses
            // its connection before the server can say why.
            while self.habit == Habit::Slow
                && !self.load.hurry.load(Ordering::Relaxed)
                && accepted() - before < 2 * taken
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
}
async fn listen(
    load: &Load,
    client: usize,
    habit: Habit,
    ready: Arc<Semaphore>,
    stop: &CancellationToken,
) {
    let name = match habit {
        Habit::Slow => format!("slow subscriber {client}"),
        _ => format!("subscriber {client}"),
    };
    let heard = Arc::new(Heard {
        name,
        revisions: Mutex::default(),
    });
    load.subscribers.lock().unwrap().push(heard.clone());
    let subscriber = Subscriber {
        load,
        client,
        habit,
        heard,
    };
    let (mut ended, mut ready) = (None, Some(ready));
    while !stop.is_cancelled() {
        let follow = Box::pin(subscriber.follow(&mut ended, &mut ready));
        let Some(result) = stop.run_until_cancelled(follow).await else {
            return;
        };
        let Err(error) = result else { continue };
        let restarting = load.restarting.load(Ordering::Relaxed);
        match announced(&error) {
            Some(reason) => load.meter.end(reason.into()),
            // The server is away. The next attempt or a later one finds it.
            None if restarting => {}
            None if habit == Habit::Slow && error.downcast_ref::<Refused>().is_none() => {
                load.meter.end("connection lost".into());
            }
            None => {
                let who = match habit {
                    Habit::Slow => "a slow subscriber",
                    _ => "a subscriber",
                };
                load.meter.fail("event", &error.context(who));
            }
        }
        ended.get_or_insert_with(Instant::now);
        if let Some(ready) = ready.take() {
            // The run already failed, and the others must not wait for it.
            ready.add_permits(1);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The requests of a client that has no replica.
struct Online {
    client: usize,
    peer: Graphql,
    /// Only an administrator starts workflows, and the first client is one.
    runtime: Graphql,
}
impl Actor for Online {
    async fn act(&self, load: &Load, kind: &'static str, random: &mut Random) -> Result<()> {
        let peer = &self.peer;
        let (parent, id) = load.pick(self.client, random);
        match kind {
            "edit" => load.edit(peer, self.client, id, random).await?,
            "read" => {
                let read = load.ask(peer, kind, json!({"id":id}), "document").await?;
                ensure!(read["document"]["id"] == id, "another document");
            }
            "list" => {
                let input = json!({"parent":parent});
                let listed = load.ask(peer, kind, input, "findDocuments").await?;
                let drive = load.drives.iter().find(|drive| drive.id == parent);
                let expected = drive.context("unknown drive")?.documents.len().min(50);
                let found = listed["items"].as_array().map_or(0, Vec::len);
                ensure!(found >= expected, "{found} documents of {expected}");
            }
            "history" => {
                let input = json!({"id":id});
                load.ask(peer, kind, input, "documentOperations").await?;
            }
            "create" => {
                let drive = &load.drives[random.below(load.drives.len())].id;
                let made = load.create(peer, ph_examples::SPRINT, Some(drive));
                let made = made.await?;
                let mut added = load.added.lock().unwrap();
                added.entry(drive.clone()).or_default().push(made);
            }
            "upload" => load.upload(self.client, random).await?,
            "workflow" => {
                let input = json!({"id":"load"});
                let run = load.ask(&self.runtime, kind, input, "workflowRuntime");
                let run = &run.await?["fire"];
                ensure!(run["status"] == "SUCCEEDED", "the run ended with {run}");
            }
            _ => {
                let input = json!({"id":"load"});
                load.ask(&self.runtime, kind, input, "workflowRuntime")
                    .await?;
            }
        }
        Ok(())
    }
}
async fn online(load: &Load, client: usize, stop: &CancellationToken, mut random: Random) {
    let open = || {
        let runtime = format!("{}/graphql/workflow-runtime", load.url);
        let runtime = Graphql::with_timeout(&runtime, Duration::from_secs(60))?;
        anyhow::Ok(Online {
            client,
            peer: load.connect(client)?,
            runtime: runtime.authenticated(load.accounts[0].tokens(load.plan.token_seconds)),
        })
    };
    let actor = match open() {
        Ok(actor) => actor,
        Err(error) => return load.meter.fail("connect", &error),
    };
    let plan = &load.plan;
    let rates = [
        ("edit", plan.edits_per_second),
        ("read", plan.reads_per_second),
        ("list", plan.lists_per_second),
        ("history", plan.history_per_second),
        ("upload", plan.uploads_per_second),
        ("create", plan.creates_per_second),
        ("workflow", plan.workflow_runs_per_second),
        ("workflowList", plan.workflow_runs_per_second),
    ];
    let work = rates.map(|(kind, rate)| {
        let seconds = plan.clients as f64 / rate;
        every(load, stop, kind, seconds, random.next(), &actor)
    });
    // The sessions of a replica move a client that has one.
    let sessions = async {
        if client < plan.replicas {
            std::future::pending::<()>().await;
        }
        let mut sessions = 0;
        loop {
            load.move_on(client, sessions);
            sessions += 1;
            tokio::time::sleep(Duration::from_secs_f64(plan.session)).await;
        }
    };
    tokio::select! {
        _ = futures::future::join_all(work) => {}
        () = sessions => {}
    }
}

/// Look for the kept edits in the histories of a server.
async fn missing(load: &Load, server: &str) -> Result<(usize, Vec<String>)> {
    const PAGE: &str = "query($id:String!,$cursor:String){documentOperations(filter:{documentIdOrSlug:$id,scopes:[\"global\"]},paging:{limit:500,cursor:$cursor}){items{action{id}} hasNextPage cursor}}";
    let mut wanted: BTreeMap<String, HashSet<String>> = BTreeMap::new();
    for edit in load.kept.lock().unwrap().edits.clone() {
        wanted.entry(edit.document).or_default().insert(edit.action);
    }
    let checked = wanted.values().map(HashSet::len).sum();
    let peer = &load.connect_to(server, 0)?;
    let left: Vec<Result<Vec<String>>> = stream::iter(wanted)
        .map(async |(document, mut actions)| {
            let mut cursor = Value::Null;
            loop {
                let input = json!({"id":document,"cursor":cursor});
                let page: Value = peer.request(PAGE, input, "documentOperations").await?;
                for operation in page["items"].as_array().into_iter().flatten() {
                    actions.remove(operation["action"]["id"].as_str().unwrap_or_default());
                }
                if actions.is_empty() || page["hasNextPage"] != true {
                    return Ok(actions.into_iter().collect());
                }
                cursor = page["cursor"].clone();
            }
        })
        .buffer_unordered(4)
        .collect()
        .await;
    let left: Vec<Vec<_>> = left.into_iter().collect::<Result<_>>()?;
    Ok((checked, left.concat()))
}

fn say(value: Value) -> Result<()> {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{value}")?;
    Ok(out.flush()?)
}

/// Hold all requests back while `scripts/load.mjs` starts the server again.
async fn pause(load: &Load, turns: &mut UnboundedReceiver<bool>) -> Result<()> {
    while let Some(paused) = turns.recv().await {
        if !paused {
            continue;
        }
        load.restarting.store(true, Ordering::Relaxed);
        let closed = load.gate.write().await;
        say(json!({"event":"paused"}))?;
        while turns.recv().await == Some(true) {}
        drop(closed);
        tokio::time::sleep(GRACE).await;
        load.restarting.store(false, Ordering::Relaxed);
    }
    Ok(())
}

/// What is still open after the last edit.
#[derive(Default)]
struct Open {
    replicas: Vec<Replica>,
    listeners: JoinSet<()>,
    /// Ends the listeners.
    quiet: CancellationToken,
}
async fn run(
    load: &Arc<Load>,
    seconds: f64,
    report: f64,
    stop: &CancellationToken,
) -> Result<Open> {
    let mut random = Random(load.plan.seed);
    let mut open = Open::default();
    let (mut replicas, mut others) = (JoinSet::new(), JoinSet::new());
    let ready = Arc::new(Semaphore::new(0));
    let Plan { clients, slow, .. } = load.plan;
    for client in 0..clients + slow {
        let habit = match client {
            _ if client >= clients => Habit::Slow,
            // One of ten, and one of a small number.
            _ if client % 10 == 9 || clients < 10 && client + 1 == clients => Habit::Forgets,
            _ => Habit::Renews,
        };
        let (own, ready, end) = (load.clone(), ready.clone(), open.quiet.clone());
        let account = client % clients;
        open.listeners.spawn(async move {
            Box::pin(listen(&own, account, habit, ready, &end)).await;
        });
    }
    let _ = ready.acquire_many((clients + slow) as u32).await?;
    for client in 0..clients {
        let mut fork = || Random(random.next());
        let (own, end, seed) = (load.clone(), stop.clone(), fork());
        if client < load.plan.replicas {
            replicas.spawn(async move { Box::pin(replicate(&own, client, &end, seed)).await });
        }
        let (own, end, seed) = (load.clone(), stop.clone(), fork());
        others.spawn(async move { Box::pin(online(&own, client, &end, seed)).await });
    }
    let start = Instant::now();
    let mut last = start;
    while !stop.is_cancelled() {
        let left = seconds - start.elapsed().as_secs_f64();
        if left <= 0. {
            stop.cancel();
            break;
        }
        let pause = Duration::from_secs_f64(left.min(report));
        stop.run_until_cancelled(tokio::time::sleep(pause)).await;
        let mut sample = load.meter.report(last.elapsed().as_secs_f64(), false);
        sample["at"] = json!(start.elapsed().as_secs_f64().round());
        sample["used"] = json!(ph_switchboard::Memory::used());
        last = Instant::now();
        say(json!({"sample":sample}))?;
    }
    while let Some(done) = others.join_next().await {
        done?;
    }
    while let Some(replica) = replicas.join_next().await {
        open.replicas.extend(replica?);
    }
    Ok(open)
}

/// The changes that a subscriber did not hear of, after some time to do so.
async fn unheard(load: &Load) -> Result<Vec<String>> {
    // Nobody edits now, so these numbers are the last ones.
    let mut last = load.revisions(&load.connect(0)?).await?;
    let edited = load.edited.lock().unwrap().clone();
    last.retain(|(document, _)| edited.contains(document));
    let start = Instant::now();
    loop {
        let mut behind = vec![];
        for subscriber in load.subscribers.lock().unwrap().iter() {
            let missed = subscriber.behind(&last);
            if missed > 0 {
                behind.push(format!("{}: {missed} documents", subscriber.name));
            }
        }
        if behind.is_empty() || start.elapsed() > SETTLE {
            return Ok(behind);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Compare every replica and every subscriber with the server after the last
/// edit.
async fn check(load: &Load, open: &mut Open) -> Result<Value> {
    let replicas = &open.replicas;
    // The first round sends the last edits, and the second one gets those of
    // the other clients.
    for _ in 0..2 {
        try_join_all(replicas.iter().map(Replica::settle)).await?;
    }
    load.hurry.store(true, Ordering::Relaxed);
    let unheard = unheard(load).await?;
    open.quiet.cancel();
    while let Some(done) = open.listeners.join_next().await {
        done?;
    }
    let mut different = HashSet::new();
    for replica in replicas {
        different.extend(replica.differences(load).await?);
    }
    let documents: HashSet<_> = replicas
        .iter()
        .flat_map(|replica| load.documents(&replica.drive))
        .collect();
    let (edits, missing) = missing(load, &load.url).await?;
    let subscribers = load.subscribers.lock().unwrap().len();
    // An error can still come after the last edit.
    let late = load.meter.report(1., true);
    Ok(
        json!({"replicas":replicas.len(),"documents":documents.len(),"different":different,
        "subscribers":subscribers,"unheard":unheard,
        "errors":late["errors"],"messages":late["messages"],"ends":late["ends"],
        "acceptedEdits":load.kept.lock().unwrap().seen,"checkedEdits":edits,"missingEdits":missing}),
    )
}

/// Repeat one request while nothing else happens, so that the store can tell
/// what it reads.
async fn probe(load: &Load, replica: &Replica, kind: &str, times: usize) -> Result<Value> {
    let mut spent = Histogram::default();
    for _ in 0..times {
        let start = Instant::now();
        match kind {
            "poll" => {
                let done = replica.exchange().await?;
                ensure!(done.received == 0 && done.pushed == 0, "not idle: {done:?}");
            }
            "list" => {
                let input = json!({"parent":replica.drive.id});
                load.ask(&replica.transport, "list", input, "findDocuments")
                    .await?;
            }
            _ => bail!("unknown probe {kind}"),
        }
        spent.add(start.elapsed());
    }
    Ok(spent.report())
}

#[tokio::main]
async fn main() -> Result<()> {
    let plan: Plan = serde_json::from_str(&std::env::args().nth(1).context("missing plan")?)?;
    ensure!(
        plan.clients > 0 && plan.drives > 0 && plan.documents >= plan.drives,
        "expected clients, drives and at least one document for each drive"
    );
    ensure!(
        (1..=plan.clients).contains(&plan.replicas) && plan.token_seconds > 0,
        "expected one or more replicas, not more than clients, and a life of the tokens"
    );
    let accounts: Vec<_> = (0..plan.clients)
        .map(|n| Arc::new(Account::new(n)))
        .collect();
    let mut load = Load {
        url: String::new(),
        accounts,
        drives: vec![],
        meter: Meter::default(),
        kept: Mutex::new(Kept {
            seen: 0,
            edits: vec![],
            random: Random(plan.seed ^ 1),
        }),
        added: Mutex::default(),
        sent: Mutex::default(),
        sessions: AtomicU64::default(),
        numbers: Mutex::default(),
        edited: Mutex::default(),
        state: AsyncMutex::default(),
        subscribers: Mutex::default(),
        gate: RwLock::default(),
        restarting: AtomicBool::default(),
        hurry: AtomicBool::default(),
        homes: (0..plan.clients).map(|_| AtomicUsize::new(0)).collect(),
        http: reqwest::Client::builder().no_proxy().build()?,
        plan,
    };
    let (sender, mut commands) = tokio::sync::mpsc::unbounded_channel();
    let (turn, mut turns) = tokio::sync::mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let ended = stop.clone();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            let Ok(command) = line
                .map_err(anyhow::Error::from)
                .and_then(|line| Ok(serde_json::from_str::<Value>(&line)?))
            else {
                break;
            };
            // These must also reach a run that is in progress.
            let taken = match command["op"].as_str() {
                Some("stop") => {
                    ended.cancel();
                    true
                }
                Some("pause") => turn.send(true).is_ok(),
                Some("resume") => turn.send(false).is_ok(),
                _ => sender.send(command).is_ok(),
            };
            if !taken {
                break;
            }
        }
        ended.cancel();
    });
    let command = commands.recv().await.context("no command")?;
    let file = PathBuf::from(command["accounts"].as_str().context("missing file")?);
    let credentials = Credentials::open_or_create(file)?;
    for account in &load.accounts {
        credentials.grant(&account.claims(), None)?;
    }
    say(json!({"done":{"administrator":load.accounts[0].address}}))?;

    let command = commands.recv().await.context("no command")?;
    load.url = command["fill"].as_str().context("missing url")?.into();
    let start = Instant::now();
    load.drives = load.fill().await?;
    let filled = load.meter.report(start.elapsed().as_secs_f64(), true);
    load.meter = Meter::default();
    say(json!({"done":filled}))?;

    let load = Arc::new(load);
    let own = load.clone();
    tokio::spawn(async move { pause(&own, &mut turns).await });
    let mut open = Open::default();
    while let Some(command) = commands.recv().await {
        let number = |name: &str| command[name].as_f64().context("missing number");
        let done = match command["op"].as_str().unwrap_or_default() {
            "run" => {
                let (seconds, report) = (number("seconds")?, number("report")?);
                let start = Instant::now();
                open = Box::pin(run(&load, seconds, report, &stop)).await?;
                let mut total = load.meter.report(start.elapsed().as_secs_f64(), true);
                total["sessions"] = json!(load.sessions.load(Ordering::Relaxed));
                total
            }
            "check" => Box::pin(check(&load, &mut open)).await?,
            "memory" => json!({"used":ph_switchboard::Memory::used()}),
            "restarted" => {
                let url = command["url"].as_str().context("missing url")?;
                let (edits, missing) = missing(&load, url).await?;
                json!({"checkedEdits":edits,"missingEdits":missing})
            }
            "probe" => {
                let kind = command["kind"].as_str().unwrap_or_default();
                let replica = open.replicas.first().context("no replica")?;
                probe(&load, replica, kind, number("times")? as usize).await?
            }
            op => bail!("unknown command {op}"),
        };
        say(json!({"done":done}))?;
    }
    Ok(())
}
