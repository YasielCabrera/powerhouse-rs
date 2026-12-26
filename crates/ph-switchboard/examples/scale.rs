//! Measure the work that must not grow with the size of a server: children of
//! a drive (also eight at once), pages of a drive, documents, history, drives
//! and live operations of a processor, polls, accounts and analytics rows.
//! Each case runs on SQLite, over the same calls that a client uses.
//!
//!     cargo run --release -p ph-switchboard --example scale -- children 5000
//!
//! Without arguments every case runs with the sizes in `docs/qualification.md`.
use anyhow::{Context, Result, ensure};
use futures::{StreamExt, TryStreamExt};
use ph_analytics::{Analytics, Series};
use ph_api::{
    Api, ApiBuilder, DriveGraph, Host, Identity, ModelGraph, Request, Value, async_trait, json,
};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_processors::{
    CancellationToken, Commit, Delivery, DriveFactory, FactoryHost, Processor, Runner,
};
use ph_sdk::{Action, Client, Document, DocumentKey, Reactor, Subject, system_models};
use ph_store::Store;
use ph_store_sqlite::SqliteStore;
use ph_sync::{Remote, SyncManager};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
use watched::Watched;

const OWNER: &str = "0x000000000000000000000000000000000000aaaa";

fn registry() -> Result<ph_sdk::Registry> {
    // The other examples have a type with the name of the document-drive.
    let mut registry = ph_sdk::Registry::new();
    registry.register(ph_examples::sprint()?)?;
    system_models::register(&mut registry)?;
    if registry.latest(system_models::document_drive::ID).is_none() {
        registry.register(system_models::document_drive::model()?)?;
    }
    Ok(registry)
}
/// Fill a store in memory, because a disk needs milliseconds for each commit.
async fn seed(drives: usize, children: usize) -> Result<(Client, Vec<Document>)> {
    seed_named(drives, children, |n, i| format!("File {n}.{i}")).await
}
async fn seed_named(
    drives: usize,
    children: usize,
    name: impl Fn(usize, usize) -> String,
) -> Result<(Client, Vec<Document>)> {
    let client = Client::new(Reactor::memory(registry()?)?);
    let mut created = Vec::new();
    for n in 0..drives {
        let drive = client
            .create_named(system_models::DRIVE, &format!("Drive {n}"))
            .await?;
        let files = client.drive(&drive.key());
        for i in 0..children {
            files.create(ph_examples::SPRINT, &name(n, i), None).await?;
        }
        created.push(drive);
    }
    Ok((client, created))
}
async fn on_disk(source: &Client, dir: &Path) -> Result<Reactor> {
    let store = Arc::new(SqliteStore::open(dir.join("scale.sqlite")).await?);
    store
        .restore(source.reactor().store().export().await?)
        .await?;
    Reactor::builder(registry()?).store(store).build()
}
fn open(reactor: Reactor) -> Result<Api> {
    Api::new(Host::open(reactor))
}
async fn ask(api: &Api, who: &Identity, query: &str) -> Result<Value> {
    let response = api
        .execute("r", who.clone(), Request::new(query.to_owned()))
        .await?;
    ensure!(response.errors.is_empty(), "{:?}", response.errors);
    Ok(response.data.into_json()?)
}
fn ms(elapsed: Duration) -> f64 {
    (elapsed.as_micros() as f64 / 10.0).round() / 100.0
}
/// The median of several rounds. The first round warms the caches.
async fn median(mut run: impl AsyncFnMut() -> Result<()>) -> Result<f64> {
    run().await?;
    let mut times = Vec::new();
    for _ in 0..15 {
        let start = Instant::now();
        run().await?;
        times.push(start.elapsed());
    }
    times.sort();
    Ok(ms(times[times.len() / 2]))
}
fn report(value: Value) {
    println!("{value}");
}

const DRIVES: [&str; 2] = [system_models::DRIVE, system_models::document_drive::ID];

/// A server on SQLite that counts what it reads and writes, and one empty drive.
struct Counted {
    _dir: tempfile::TempDir,
    store: Arc<Watched>,
    api: Api,
    client: Client,
    drive: Document,
}
impl Counted {
    async fn new(kind: &str) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let store = SqliteStore::open(dir.path().join("scale.sqlite")).await?;
        let store = Watched::new(Arc::new(store));
        let reactor = Reactor::builder(registry()?).store(store.clone()).build()?;
        let models = registry()?;
        let sprint = models.latest(ph_examples::SPRINT).context("no model")?;
        let api = ApiBuilder::new(Host::open(reactor.clone()));
        let api = api.graph(ModelGraph::new(sprint)?)?.build()?;
        let client = Client::new(reactor);
        let drive = client.create_named(kind, "Imports").await?;
        Ok(Self {
            _dir: dir,
            store,
            api,
            client,
            drive,
        })
    }
    /// Create documents in the drive, one after the other. The milliseconds
    /// and the work of each.
    async fn create(&self, count: usize) -> Result<Value> {
        let who = Identity::default();
        self.store.take();
        self.store.take_heads();
        self.store.take_documents();
        let start = Instant::now();
        for n in 0..count {
            let query = format!(
                r#"mutation{{Sprint{{createDocument(name:"File {n}",parentIdOrSlug:"{}"){{id}}}}}}"#,
                self.drive.header.id
            );
            // The typed mutations are in the graph of the complete server.
            let request = Request::new(query);
            let response = self.api.execute("", who.clone(), request).await?;
            ensure!(response.errors.is_empty(), "{:?}", response.errors);
        }
        let each = |n: usize| (n as f64 / count as f64 * 10.0).round() / 10.0;
        let time = ms(start.elapsed() / count as u32);
        let work = self.store.take();
        let name = self.drive.key().storage_key();
        let drive = |keys: Vec<String>| keys.into_iter().filter(|key| *key == name).count();
        Ok(
            json!({"ms":time,"reads":each(work.read),"writes":each(work.written),
            "bytes":each(work.bytes),"driveHeadReads":each(drive(self.store.take_heads())),
            "driveViewReads":each(drive(self.store.take_documents()))}),
        )
    }
}
fn ratio(first: &Value, last: &Value) -> Option<f64> {
    Some((last.as_f64()? / first.as_f64()? * 100.0).round() / 100.0)
}

async fn children(count: usize) -> Result<()> {
    for kind in DRIVES {
        let server = Counted::new(kind).await?;
        let mut groups = Vec::new();
        for _ in 0..count / 100 {
            groups.push(server.create(100).await?);
        }
        let mut sizes = BTreeMap::new();
        for namespace in ["reactor.head", "reactor.view"] {
            let key = server.drive.key().storage_key();
            let record = server.store.get(namespace, &key).await?;
            let value = record.value.context("missing drive record")?;
            sizes.insert(namespace, value.to_string().len());
        }
        let (first, last) = (&groups[0], &groups[groups.len() - 1]);
        let sampled = groups.iter().step_by((groups.len() / 10).max(1));
        let sampled: Vec<_> = sampled.map(|group| &group["ms"]).collect();
        report(
            json!({"case":"children","drive":kind,"count":count,"first100":first,"last100":last,
            "ratio":ratio(&first["ms"], &last["ms"]),"msPer100":sampled,"driveBytes":sizes}),
        );
    }
    Ok(())
}

/// The drive reaches another server for the first time. The milliseconds, and
/// the bytes that this server writes.
async fn arrival(from: &Counted) -> Result<(f64, usize)> {
    let dir = tempfile::tempdir()?;
    let store = SqliteStore::open(dir.path().join("scale.sqlite")).await?;
    let store = Watched::new(Arc::new(store));
    let to = Reactor::builder(registry()?).store(store.clone()).build()?;
    let peer = SyncManager::new(from.client.reactor().clone()).peer(Subject::default());
    let channel = Remote::drive("scale", &from.drive.header.id);
    let start = Instant::now();
    let sync = SyncManager::new(to.clone());
    sync.sync(&channel, &peer, Duration::from_secs(600)).await?;
    let spent = ms(start.elapsed());
    let key = from.drive.key();
    let here = from.client.read().require(&key).await?;
    let there = to.local().require(&key).await?;
    ensure!(
        here.hashes == there.hashes,
        "the peers have different states"
    );
    Ok((spent, store.take().bytes))
}
/// Files that enter a drive in jobs of 250, then their first sync to another
/// server, and then 20 new documents.
async fn import(files: usize) -> Result<()> {
    for kind in DRIVES {
        let server = Counted::new(kind).await?;
        let key = server.drive.key();
        let pages = server.client.read();
        let pages = pages
            .drive_pages(&key, |_| true)
            .await?
            .context("no drive")?;
        let layout = pages.layout(&[], None).await?;
        server.store.take();
        let start = Instant::now();
        let mut left = files;
        while left > 0 {
            let mut actions = vec![];
            for n in 0..left.min(250) {
                let id = uuid::Uuid::new_v4().to_string();
                let name = format!("File {}", left - n);
                actions.extend(layout.attach(&id, &name, ph_examples::SPRINT, None)?);
            }
            left -= left.min(250);
            let job = server.client.execute(&key, actions).await?;
            job.readable().await?.ensure_applied()?;
        }
        let spent = ms(start.elapsed());
        let bytes = server.store.take().bytes;
        let (synced, received) = arrival(&server).await?;
        let after = server.create(20).await?;
        report(
            json!({"case":"import","drive":kind,"files":files,"ms":spent,
            "bytesPerFile":bytes / files,"msSync":synced,"syncBytesPerFile":received / files,
            "next":after}),
        );
    }
    Ok(())
}

/// The processor time of this process, where the system tells it.
fn cpu() -> Option<f64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let fields: Vec<_> = stat.rsplit_once(") ")?.1.split(' ').collect();
    let ticks = fields.get(11)?.parse::<f64>().ok()? + fields.get(12)?.parse::<f64>().ok()?;
    Some(ticks * 10.0)
}
/// Many clients that create documents in one drive. Each creation also edits
/// the drive, and these edits must not replay its history.
async fn parallel(count: usize) -> Result<()> {
    for kind in DRIVES {
        parallel_in(kind, count).await?;
    }
    Ok(())
}
async fn parallel_in(kind: &str, count: usize) -> Result<()> {
    const AT_ONCE: usize = 8;
    const SAMPLE: usize = 200;
    let dir = tempfile::tempdir()?;
    let store = Arc::new(SqliteStore::open(dir.path().join("scale.sqlite")).await?);
    let reactor = Reactor::builder(registry()?).store(store.clone()).build()?;
    let api = open(reactor.clone())?;
    let drive = Client::new(reactor.clone())
        .create_named(kind, "Imports")
        .await?;
    let create = format!(
        r#"mutation{{createEmptyDocument(documentType:"{}",parentIdOrSlug:"{}"){{id}}}}"#,
        ph_examples::SPRINT,
        drive.header.id
    );
    // The middle time of a creation, and the processor time for each one.
    let run = async |documents: usize, clients: usize| -> Result<(Vec<f64>, Option<f64>)> {
        let before = cpu();
        let one = async |_| {
            let start = Instant::now();
            ask(&api, &Identity::default(), &create).await?;
            anyhow::Ok(ms(start.elapsed()))
        };
        let all = futures::stream::iter(0..documents).map(one);
        let times = all.buffered(clients).try_collect().await?;
        let used = cpu().zip(before).map(|(now, before)| now - before);
        let each = used.map(|used| (used / documents as f64 * 100.0).round() / 100.0);
        Ok((times, each))
    };
    let (times, _) = run(count, AT_ONCE).await?;
    let middle = |times: &[f64]| {
        let mut times = times.to_vec();
        times.sort_by(f64::total_cmp);
        times[times.len() / 2]
    };
    let groups: Vec<_> = times.chunks(100).map(middle).collect();
    let (first, last) = (groups[0], groups[groups.len() - 1]);
    let (_, one) = run(SAMPLE, 1).await?;
    let (_, eight) = run(SAMPLE, AT_ONCE).await?;
    let (mut seen, mut replays) = (BTreeSet::new(), 0);
    let mut after = 0;
    loop {
        let rows = store
            .document(&drive.header.id, "main", after, 1024)
            .await?;
        let Some(end) = rows.last() else { break };
        after = end.ordinal;
        // A replay appends the operations that it moves once more.
        for row in rows {
            replays += usize::from(!seen.insert(row.operation_id));
        }
    }
    let ratio = |a: f64, b: f64| (a / b * 100.0).round() / 100.0;
    report(
        json!({"case":"parallel","drive":kind,"count":count,"msFirst100":first,"msLast100":last,
        "ratio":ratio(last, first),"cpuMsOneAtATime":one,"cpuMsEightAtOnce":eight,
        "cpuRatio":eight.zip(one).map(|(eight, one)| ratio(eight, one)),"replayedRows":replays}),
    );
    Ok(())
}

async fn list(documents: usize) -> Result<()> {
    let (source, drives) = seed(documents / 50, 50).await?;
    let dir = tempfile::tempdir()?;
    let api = open(on_disk(&source, dir.path()).await?)?;
    let who = Identity::default();
    let id = &drives[0].header.id;
    let file = source
        .read()
        .edges(&drives[0].key(), false, None)
        .await?
        .first()
        .context("missing child")?
        .target_id
        .clone();
    let queries = [
        (
            "children",
            format!(r#"{{findDocuments(search:{{parentId:"{id}"}}){{items{{id}}}}}}"#),
            50,
        ),
        (
            "drives",
            format!(
                r#"{{findDocuments(search:{{type:"{}"}},paging:{{limit:1000}}){{items{{id}}}}}}"#,
                system_models::DRIVE
            ),
            drives.len(),
        ),
        (
            "parents",
            format!(
                r#"{{findDocuments:documentIncomingRelationships(targetIdOrSlug:"{file}",relationshipType:"{}"){{items{{id}}}}}}"#,
                ph_drive::CHILD
            ),
            1,
        ),
    ];
    let mut times = BTreeMap::new();
    for (name, query, expected) in &queries {
        let spent = median(async || {
            let found = ask(&api, &who, query).await?;
            let count = found["findDocuments"]["items"].as_array().map(Vec::len);
            ensure!(count == Some(*expected), "{name}: {found}");
            Ok(())
        })
        .await?;
        times.insert(*name, spent);
    }
    report(json!({"case":"list","documents":documents,"ms":times}));
    Ok(())
}

/// The page of a drive whose files all have one name.
async fn names(files: usize) -> Result<()> {
    let mut times = BTreeMap::new();
    for equal in [false, true] {
        let name = |_, i| {
            if equal {
                "File".into()
            } else {
                format!("File {i}")
            }
        };
        let (source, drives) = seed_named(1, files, name).await?;
        let dir = tempfile::tempdir()?;
        let api = open(on_disk(&source, dir.path()).await?)?;
        let query = format!(
            r#"{{found:driveNodes(driveId:"{}",paging:{{limit:50}}){{results{{... on DriveFileNode{{id name}}}}}}}}"#,
            drives[0].header.id
        );
        let who = Identity::default();
        let spent = median(async || {
            let found = ask(&api, &who, &query).await?;
            let last = &found["found"]["results"][49]["name"];
            let expected = if equal { "File (50)" } else { "File 49" };
            ensure!(last == expected, "{last}");
            Ok(())
        });
        times.insert(if equal { "equal" } else { "different" }, spent.await?);
    }
    report(json!({"case":"names","files":files,"ms":times}));
    Ok(())
}

/// Pages of one drive with this number of files.
async fn pages(files: usize) -> Result<()> {
    let (source, drives) = seed(1, files).await?;
    let dir = tempfile::tempdir()?;
    let reactor = on_disk(&source, dir.path()).await?;
    let mut api = ApiBuilder::new(Host::open(reactor));
    api.mount(Arc::new(DriveGraph))?;
    let models = registry()?;
    let sprint = models.latest(ph_examples::SPRINT).context("no model")?;
    let api = api.graph(ModelGraph::new(sprint)?)?.build()?;
    let who = Identity::default();
    let id = &drives[0].header.id;
    let edges = source.read().edges(&drives[0].key(), false, None).await?;
    let file = &edges.last().context("missing child")?.target_id;
    let (kind, child) = (ph_examples::SPRINT, ph_drive::CHILD);
    let node = "... on DriveFileNode{id name}";
    let item = "items{id name}";
    let mut times = BTreeMap::new();
    for (name, graph, query, rows, path) in [
        (
            "driveNode",
            "r",
            format!(r#"{{found:driveNode(driveId:"{id}",id:"{file}"){{{node}}}}}"#),
            0,
            "/found/id",
        ),
        (
            "driveNodes",
            "r",
            format!(
                r#"{{found:driveNodes(driveId:"{id}",paging:{{limit:50}}){{results{{{node}}}}}}}"#
            ),
            50,
            "/found/results",
        ),
        (
            "rootNodes",
            "reactor-drive-nodes",
            format!(
                r#"{{found:reactorDrive(id:"{id}"){{rootNodes(paging:{{limit:50}}){{results{{... on ReactorDriveFileNode{{id name}}}}}}}}}}"#
            ),
            50,
            "/found/rootNodes/results",
        ),
        (
            "findByType",
            "r",
            format!(
                r#"{{found:findDocuments(search:{{type:"{kind}"}},paging:{{limit:10}}){{{item}}}}}"#
            ),
            10,
            "/found/items",
        ),
        (
            "findByParent",
            "r",
            format!(
                r#"{{found:findDocuments(search:{{parentId:"{id}"}},paging:{{limit:10}}){{{item}}}}}"#
            ),
            10,
            "/found/items",
        ),
        (
            "typedDocuments",
            "",
            format!(r#"{{found:Sprint{{documents(paging:{{limit:10}}){{{item}}}}}}}"#),
            10,
            "/found/documents/items",
        ),
        (
            "outgoing",
            "r",
            format!(
                r#"{{found:documentOutgoingRelationships(sourceIdOrSlug:"{id}",relationshipType:"{child}",paging:{{limit:10}}){{{item}}}}}"#
            ),
            10,
            "/found/items",
        ),
    ] {
        let spent = median(async || {
            let request = Request::new(query.clone());
            let answer = api.execute(graph, who.clone(), request).await?;
            ensure!(answer.errors.is_empty(), "{name}: {:?}", answer.errors);
            let answer = answer.data.into_json()?;
            let found = answer.pointer(path).context("no result")?;
            let count = found.as_array().map_or(0, Vec::len);
            ensure!(count == rows && !found.is_null(), "{name}: {answer}");
            Ok(())
        })
        .await?;
        times.insert(name, spent);
    }
    let start = Instant::now();
    let (mut cursor, mut count) = (String::new(), 0);
    loop {
        let page = format!(
            r#"{{page:driveNodes(driveId:"{id}",paging:{{limit:100,cursor:"{cursor}"}}){{nextCursor results{{{node}}}}}}}"#
        );
        let page = ask(&api, &who, &page).await?;
        count += page["page"]["results"].as_array().map_or(0, Vec::len);
        match page["page"]["nextCursor"].as_str() {
            Some(next) => next.clone_into(&mut cursor),
            None => break,
        }
    }
    ensure!(count == files, "{count} nodes");
    let all = ms(start.elapsed());
    // What the store keeps beside the operations.
    let records = source.reactor().store().export().await?.records;
    let size = records.iter().map(|record| {
        let value = record.value.as_ref().map(Value::to_string);
        record.namespace.len() + record.key.len() + value.map_or(0, |value| value.len())
    });
    let size: usize = size.sum();
    report(
        json!({"case":"pages","files":files,"ms":times,"msAllNodes":all,
        "recordsPerFile":records.len() / files,"recordBytesPerFile":size / files}),
    );
    Ok(())
}

async fn operations(count: usize) -> Result<()> {
    let client = Client::new(Reactor::memory(registry()?)?);
    let doc = client.create_named(ph_examples::SPRINT, "Log").await?;
    for from in (0..count).step_by(500) {
        // Two edits of one millisecond can change places in the log.
        tokio::time::sleep(Duration::from_millis(2)).await;
        let edits = (from..from + 500)
            .map(|n| Action::new("SET_GOAL", json!({"goal":format!("Goal {n}")})));
        let written = client.execute(&doc.key(), edits.collect()).await?;
        written.document().await?;
    }
    let dir = tempfile::tempdir()?;
    let api = open(on_disk(&client, dir.path()).await?)?;
    let who = Identity::default();
    let mut times = BTreeMap::new();
    for (name, since) in [("first", 0), ("last", count - 100)] {
        let query = format!(
            r#"{{documentOperations(filter:{{documentIdOrSlug:"{}",scopes:["global"],sinceRevision:{since}}},paging:{{limit:100}}){{items{{index}}}}}}"#,
            doc.header.id
        );
        let spent = median(async || {
            let page = ask(&api, &who, &query).await?;
            let items = &page["documentOperations"]["items"];
            ensure!(items.as_array().is_some_and(|v| v.len() == 100) && items[0]["index"] == since);
            Ok(())
        })
        .await?;
        times.insert(name, spent);
    }
    report(json!({"case":"operations","history":count,"ms":times}));
    Ok(())
}

/// A native factory with one processor per drive that takes every operation.
struct Every {
    reactor: Reactor,
    driver: DriveFactory,
    /// Read the state of each operation, as a package does.
    states: bool,
}
#[async_trait]
impl Processor for Every {
    fn name(&self) -> &str {
        "every"
    }
    fn initial(&self) -> Value {
        self.driver.initial()
    }
    async fn process(&self, _: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
        anyhow::bail!("a factory delivers per drive")
    }
    fn factory(&self) -> Result<Option<Box<dyn FactoryHost + '_>>> {
        Ok(Some(Box::new(Guest(self))))
    }
}
struct Guest<'a>(&'a Every);
#[async_trait]
impl FactoryHost for Guest<'_> {
    fn factory(&self) -> &DriveFactory {
        &self.0.driver
    }
    fn describe(&self) -> Result<Value> {
        Ok(json!({}))
    }
    async fn request(&self, payload: Value, _: Duration) -> Result<Value> {
        Ok(match payload["method"].as_str() {
            Some("openDrive") => json!({"records":[{"slot":"0","index":0,"clearable":true}]}),
            // A package asks for the state of each operation that is not replayed.
            Some("deliver") if self.0.states => {
                let view = self.0.reactor.local().unrestricted();
                for row in payload["rows"].as_array().context("missing rows")? {
                    let context = &row["context"];
                    let key = DocumentKey::main(context["documentId"].as_str().unwrap_or_default());
                    let at = context["ordinal"].as_u64();
                    let document = view.processor_state(&key, at).await?;
                    let document = document.context("missing state")?;
                    std::hint::black_box(document.state_text()?);
                }
                json!({})
            }
            _ => json!({}),
        })
    }
}

const DOCUMENTS: usize = 1_000;
/// Each drive has its own processor, and every one of them gets the edit.
async fn processors(drives: usize) -> Result<()> {
    let (source, created) = seed(drives, DOCUMENTS / drives).await?;
    let dir = tempfile::tempdir()?;
    let reactor = on_disk(&source, dir.path()).await?;
    let client = Client::new(reactor.clone());
    let edge = client.read().edges(&created[0].key(), false, None).await?;
    let file = DocumentKey::main(&edge.first().context("missing child")?.target_id);
    let every = Every {
        reactor: reactor.clone(),
        driver: DriveFactory::new(&Value::Null)?,
        states: false,
    };
    let runner = Runner::new(reactor, every)?;
    let start = Instant::now();
    runner.catch_up().await?;
    let backfill = ms(start.elapsed());
    let mut times = Vec::new();
    for n in 0..15 {
        let edit = Action::new("SET_GOAL", json!({"goal":format!("Goal {n}")}));
        client.apply(&file, edit).await?;
        let start = Instant::now();
        let sent = runner.step().await?;
        ensure!(
            sent == drives,
            "{sent} deliveries instead of {drives}: {:?}",
            runner.records().await?.first()
        );
        times.push(start.elapsed());
    }
    times.sort();
    report(
        json!({"case":"processors","drives":drives,"documents":DOCUMENTS,
        "msPerEdit":ms(times[7]),"msPerDelivery":ms(times[7] / drives as u32),"msBackfill":backfill}),
    );
    Ok(())
}

const LINKS: usize = 20;
/// An empty processor runs while one drive gets many documents.
async fn live(documents: usize) -> Result<()> {
    for kind in DRIVES {
        let dir = tempfile::tempdir()?;
        let store = Arc::new(SqliteStore::open(dir.path().join("scale.sqlite")).await?);
        let reactor = Reactor::builder(registry()?).store(store.clone()).build()?;
        let every = Every {
            reactor: reactor.clone(),
            driver: DriveFactory::new(&Value::Null)?,
            states: true,
        };
        let runner = Runner::new(reactor.clone(), every)?;
        let stop = CancellationToken::new();
        let running = tokio::spawn({
            let (runner, stop) = (runner.clone(), stop.clone());
            async move { runner.run(stop).await }
        });
        let client = Client::new(reactor);
        let drive = client.create_named(kind, "Imports").await?;
        let start = Instant::now();
        // As an import does. The processor needs the state between the links of
        // one job, which the writer does not have.
        for from in (0..documents).step_by(LINKS) {
            let layout = ph_sdk::DriveLayout::read(&drive)?;
            let mut links = Vec::new();
            for n in from..from + LINKS {
                let name = format!("File {n}");
                let file = client.create_named(ph_examples::SPRINT, &name).await?;
                links.extend(layout.attach(&file.header.id, &name, ph_examples::SPRINT, None)?);
            }
            let written = client.execute(&drive.key(), links).await?;
            written.document().await?;
        }
        let writes = start.elapsed();
        let head = store.head().await?;
        let start = Instant::now();
        while runner.checkpoint().await?.ordinal < head {
            ensure!(!running.is_finished(), "the processor stopped");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let behind = start.elapsed();
        ensure!(behind < Duration::from_secs(2), "{behind:?} behind");
        stop.cancel();
        running.await??;
        report(json!({"case":"live","drive":kind,"documents":documents,
            "msPerDocument":ms(writes / documents as u32),"msBehind":ms(behind)}));
    }
    Ok(())
}

async fn poll(members: usize) -> Result<()> {
    let (source, drives) = seed(1, members).await?;
    let dir = tempfile::tempdir()?;
    let host = on_disk(&source, dir.path()).await?;
    let server = SyncManager::new(host).peer(Subject::default());
    let client = SyncManager::new(Reactor::memory(registry()?)?);
    let channel = Remote::drive("scale", &drives[0].header.id);
    let limit = Duration::from_secs(120);
    let start = Instant::now();
    client.sync(&channel, &server, limit).await?;
    let bootstrap = ms(start.elapsed());
    let spent = median(async || {
        let round = client.sync(&channel, &server, limit).await?;
        ensure!(round.received == 0 && round.pushed == 0, "{round:?}");
        Ok(())
    })
    .await?;
    report(json!({"case":"poll","members":members,"msIdle":spent,"msBootstrap":bootstrap}));
    Ok(())
}

async fn accounts(count: usize) -> Result<()> {
    let (source, _) = seed(4, 50).await?;
    let dir = tempfile::tempdir()?;
    let reactor = on_disk(&source, dir.path()).await?;
    let file = dir.path().join("credentials.json");
    let credentials = Credentials::open_or_create(&file)?;
    let claims = |app: &AppKey, address: String| Claims {
        address,
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    let app = AppKey::generate();
    credentials.grant(&claims(&app, OWNER.into()), None)?;
    // One grant per account rewrites the file each time, so repeat the entry.
    let mut stored: Value = serde_json::from_slice(&std::fs::read(&file)?)?;
    let grants = stored["grants"].as_array_mut().context("missing grants")?;
    for n in 1..=count {
        let mut grant = grants[0].clone();
        grant["address"] = json!(format!("0x{n:040x}"));
        grants.push(grant);
    }
    std::fs::write(&file, stored.to_string())?;
    let policy = Authorization::new(AuthorizationPolicy::Open, [], false);
    let api = Api::new(Host::new(reactor, policy, credentials))?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let bearer = app.bearer(OWNER, "eip155", 1, now, 600, None)?;
    let owner = api.host.authenticate(Some(&bearer))?;
    let query = format!(
        r#"{{findDocuments(search:{{type:"{}"}},paging:{{limit:200}}){{items{{id}}}}}}"#,
        ph_examples::SPRINT
    );
    let mut times = BTreeMap::new();
    for (name, who) in [("anonymous", Identity::default()), ("signedIn", owner)] {
        let spent = median(async || {
            let found = ask(&api, &who, &query).await?;
            let count = found["findDocuments"]["items"].as_array().map(Vec::len);
            ensure!(count == Some(200), "{name}: {found}");
            Ok(())
        })
        .await?;
        times.insert(name, spent);
    }
    report(json!({"case":"accounts","accounts":count,"documents":200,"ms":times}));
    Ok(())
}

/// Analytics rows of one source, with one row for each hour.
async fn analytics(rows: usize) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(SqliteStore::open(dir.path().join("scale.sqlite")).await?);
    let reactor = Reactor::builder(registry()?).store(store).build()?;
    let analytics = Analytics::new(reactor);
    let hour = |n: usize| -> Result<String> {
        let start = ph_analytics::parse("2015-01-01")?;
        Ok((start + chrono::Duration::hours(n as i64)).to_rfc3339())
    };
    let row = |source: &str, n: usize| -> Result<Series> {
        let team = ["dev/web", "dev/mobile", "ops"][n % 3];
        Ok(Series::single(source, hour(n)?, "Budget", 1.).dimension("team", team))
    };
    let start = Instant::now();
    for first in (0..rows).step_by(5000) {
        let page = first..rows.min(first + 5000);
        let page = page.map(|n| row("events", n)).collect::<Result<Vec<_>>>()?;
        analytics.add_series_values(&page).await?;
    }
    let seconds = start.elapsed().as_secs_f64().round();
    let mut n = rows;
    let add = median(async || {
        n += 1;
        analytics.add_series_values(&[row("events", n)?]).await
    })
    .await?;
    let day = ph_analytics::Filter {
        start: Some(hour(rows - 24)?),
        end: Some(hour(rows)?),
        metrics: vec!["Budget".into()],
        dimensions: vec![ph_analytics::Selection::new("team", "*", 1)],
        ..Default::default()
    };
    let query = median(async || {
        let periods = analytics.local_series(&day).await?;
        let sum: f64 = periods[0].rows.iter().map(|row| row.sum).sum();
        ensure!(sum == rows as f64, "wrong balance {sum}");
        Ok(())
    })
    .await?;
    report(
        json!({"case":"analytics","rows":rows,"secondsToFill":seconds,
        "msAddOne":add,"msOneDay":query}),
    );
    Ok(())
}

async fn run(case: &str, size: usize) -> Result<()> {
    match case {
        "children" => children(size).await,
        "parallel" => parallel(size).await,
        "import" => import(size).await,
        "list" => list(size).await,
        "pages" => pages(size).await,
        "names" => names(size).await,
        "operations" => operations(size).await,
        "processors" => processors(size).await,
        "live" => live(size).await,
        "poll" => poll(size).await,
        "accounts" => accounts(size).await,
        "analytics" => analytics(size).await,
        _ => anyhow::bail!("unknown case {case}"),
    }
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [case, sizes @ ..] = args.as_slice() {
        ensure!(!sizes.is_empty(), "give one or more sizes");
        for size in sizes {
            run(case, size.parse()?).await?;
        }
        return Ok(());
    }
    for (case, sizes) in [
        ("children", &[5_000][..]),
        ("parallel", &[1_000, 5_000, 10_000]),
        ("import", &[500, 5_000]),
        ("list", &[1_000, 10_000]),
        ("pages", &[500, 2_000]),
        ("names", &[100, 500]),
        ("operations", &[1_000, 20_000]),
        ("processors", &[20, 200]),
        ("live", &[100, 1_000]),
        ("poll", &[100, 1_000]),
        ("accounts", &[0, 2_000]),
        ("analytics", &[100, 100_000]),
    ] {
        for size in sizes {
            run(case, *size).await?;
        }
    }
    Ok(())
}
