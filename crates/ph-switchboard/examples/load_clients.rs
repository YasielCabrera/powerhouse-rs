//! The clients of the load test. `scripts/load.mjs` starts this program and the
//! server, and reads the results. See `docs/operations.md`.
//!
//! Each client has its own account, key, HTTP connections, WebSocket and
//! replica. The commands come as JSON lines on standard input, and each answer
//! is one JSON line.
use anyhow::{Context, Result, bail, ensure};
use futures::{StreamExt, future::try_join_all, stream};
use ph_identity::{AppKey, Claims, Credentials};
use ph_sdk::{
    Action, CancellationToken, Client as Local, DocumentKey, GLOBAL, Reactor, system_models,
};
use ph_signing::{Identity, User};
use ph_sync::{Remote, SyncManager};
use ph_sync_graphql::Graphql;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io::{BufRead, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{task::JoinSet, time::MissedTickBehavior};

// As in the server.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[global_allocator]
static MEMORY: mimalloc::MiMalloc = mimalloc::MiMalloc;

const TOKEN_SECONDS: u64 = 3600;
/// The accepted edits that the end of the run looks for on the server.
const KEPT_EDITS: usize = 20_000;
/// A replica that does not agree with the server after this time differs.
const SETTLE: Duration = Duration::from_secs(120);

/// The sizes and rates of a run. Each rate counts all clients together.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Plan {
    clients: usize,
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
}
#[derive(Clone, Default)]
struct Meter(Arc<Mutex<Results>>);
impl Meter {
    fn add(&self, kind: &'static str, spent: Duration) {
        let mut results = self.0.lock().unwrap();
        results.total.entry(kind).or_default().add(spent);
        results.recent.entry(kind).or_default().add(spent);
    }
    fn fail(&self, kind: &'static str, error: &anyhow::Error) {
        let mut results = self.0.lock().unwrap();
        *results.errors.entry(kind).or_default() += 1;
        // An endless list of different texts would be a leak of its own.
        let text = format!("{kind}: {error:#}");
        if results.messages.len() < 100 || results.messages.contains_key(&text) {
            *results.messages.entry(text).or_default() += 1;
        }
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
            "errors":results.errors,"messages":results.messages})
    }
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
    fn bearer(&self) -> Result<String> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let key = &self.key;
        Ok(key.bearer(&self.address, "eip155", 1, now, TOKEN_SECONDS, None)?)
    }
    /// A token for each request, made again before it ends.
    fn tokens(self: &Arc<Self>) -> impl Fn() -> Result<String> + Send + Sync + 'static {
        let account = self.clone();
        let last: Mutex<Option<(Instant, String)>> = Mutex::default();
        move || {
            let mut last = last.lock().unwrap();
            if let Some((made, token)) = &*last
                && made.elapsed().as_secs() < TOKEN_SECONDS / 2
            {
                return Ok(token.clone());
            }
            let token = account.bearer()?;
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
            "subscription{documentChanges(search:{type:\"lab/sprint\"}){type documents{id state}}}"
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
        Ok(peer.authenticated(self.accounts[client].tokens()))
    }
    async fn ask(&self, peer: &Graphql, kind: &str, input: Value, field: &str) -> Result<Value> {
        peer.request(request(kind), input, field).await
    }
    /// The drive that a client works with. Four clients share a drive, and so
    /// edit the same documents. The next session of each moves to another drive,
    /// so that no document gets all edits of a long run.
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
    fn keep(&self, document: &str, action: &str) {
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
        let token = account.bearer()?;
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
async fn accepted(request: reqwest::RequestBuilder) -> Result<reqwest::Response> {
    let response = request.send().await?;
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    bail!("HTTP {status}: {}", response.text().await?)
}

/// The replica of a client, which a process on another computer would have.
struct Replica {
    client: usize,
    drive: Drive,
    remote: Remote,
    local: Local,
    manager: SyncManager,
    transport: Graphql,
}
impl Replica {
    fn new(load: &Load, client: usize) -> Result<Self> {
        let mut registry = ph_examples::registry()?;
        system_models::register(&mut registry)?;
        let reactor = Reactor::builder(registry)
            .identity(load.accounts[client].signer())
            .build()?;
        let session = load.sessions.fetch_add(1, Ordering::Relaxed);
        let id = format!("load-{client}-{session}");
        let drive = load.home(client).clone();
        Ok(Self {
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
    /// Exchange until neither side has more.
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
        let work = actor.act(load, kind, &mut random);
        load.meter.time(kind, due.into_std(), work).await;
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
    let edits = load.plan.clients as f64 / load.plan.local_edits_per_second;
    // The first sessions have different lengths, so that they do not all end at
    // the same time.
    let mut length = load.plan.session * (random.below(1000) + 1) as f64 / 1000.;
    let mut sessions = 0;
    while !stop.is_cancelled() {
        load.move_on(client, sessions);
        let opened = async {
            let replica = Replica::new(load, client)?;
            replica.exchange().await?;
            Ok(replica)
        };
        let Some(replica) = load.meter.time("open", Instant::now(), opened).await else {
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
        let last = replica.settle();
        load.meter.time("close", Instant::now(), last).await;
        length = load.plan.session;
        sessions += 1;
    }
    None
}

async fn listen(load: &Load, client: usize, stop: &CancellationToken) {
    while !stop.is_cancelled() {
        let events = async {
            let peer = load.connect(client)?;
            let opened = peer.subscribe(request("changes"), json!({}), "documentChanges");
            let mut events = opened.await?;
            while let Some(event) = events.next().await {
                let event = event?;
                for document in event["documents"].as_array().into_iter().flatten() {
                    let goal = document["state"][GLOBAL]["goal"].as_str();
                    let sent = goal.and_then(|goal| load.sent.lock().unwrap().get(goal).copied());
                    if let Some(sent) = sent {
                        load.meter.add("event", sent.elapsed());
                    }
                }
            }
            bail!("the subscription ended")
        };
        if let Some(Err::<(), _>(error)) = stop.run_until_cancelled(events).await {
            load.meter.fail("event", &error);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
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
            runtime: runtime.authenticated(load.accounts[0].tokens()),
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
    futures::future::join_all(work).await;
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

async fn run(
    load: &Arc<Load>,
    seconds: f64,
    report: f64,
    stop: &CancellationToken,
) -> Result<Vec<Replica>> {
    let mut random = Random(load.plan.seed);
    let mut replicas = JoinSet::new();
    let mut others = JoinSet::new();
    for client in 0..load.plan.clients {
        let mut fork = || Random(random.next());
        let (own, end, seed) = (load.clone(), stop.clone(), fork());
        replicas.spawn(async move { Box::pin(replicate(&own, client, &end, seed)).await });
        let (own, end) = (load.clone(), stop.clone());
        others.spawn(async move { Box::pin(listen(&own, client, &end)).await });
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
        last = Instant::now();
        say(json!({"sample":sample}))?;
    }
    while let Some(done) = others.join_next().await {
        done?;
    }
    let mut open = vec![];
    while let Some(replica) = replicas.join_next().await {
        open.extend(replica?);
    }
    Ok(open)
}

/// Compare every replica with the server after the last edit.
async fn check(load: &Load, replicas: &[Replica]) -> Result<Value> {
    // The first round sends the last edits, and the second one gets those of
    // the other clients.
    for _ in 0..2 {
        try_join_all(replicas.iter().map(Replica::settle)).await?;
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
    Ok(
        json!({"replicas":replicas.len(),"documents":documents.len(),"different":different,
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
        homes: (0..plan.clients).map(|_| AtomicUsize::new(0)).collect(),
        http: reqwest::Client::builder().no_proxy().build()?,
        plan,
    };
    let (sender, mut commands) = tokio::sync::mpsc::unbounded_channel();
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
            // It must also reach a run that is in progress.
            if command["op"] == "stop" {
                ended.cancel();
            } else if sender.send(command).is_err() {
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
    let mut replicas = vec![];
    while let Some(command) = commands.recv().await {
        let number = |name: &str| command[name].as_f64().context("missing number");
        let done = match command["op"].as_str().unwrap_or_default() {
            "run" => {
                let (seconds, report) = (number("seconds")?, number("report")?);
                let start = Instant::now();
                replicas = run(&load, seconds, report, &stop).await?;
                let mut total = load.meter.report(start.elapsed().as_secs_f64(), true);
                total["sessions"] = json!(load.sessions.load(Ordering::Relaxed));
                total
            }
            "check" => check(&load, &replicas).await?,
            "restarted" => {
                let url = command["url"].as_str().context("missing url")?;
                let (edits, missing) = missing(&load, url).await?;
                json!({"checkedEdits":edits,"missingEdits":missing})
            }
            "probe" => {
                let kind = command["kind"].as_str().unwrap_or_default();
                let replica = replicas.first().context("no replica")?;
                probe(&load, replica, kind, number("times")? as usize).await?
            }
            op => bail!("unknown command {op}"),
        };
        say(json!({"done":done}))?;
    }
    Ok(())
}
