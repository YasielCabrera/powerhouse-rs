//! A factory keeps what it knows about the drives between two events. It must
//! deliver the same as one that reads every drive again for each event.
use ph_processors::{
    Commit, Delivery, DriveFactory, FactoryHost, Processor, Result, Runner, Value, async_trait,
    json,
};
use ph_sdk::{
    Action, Client, DOCUMENT, Document, DocumentKey, Filter, OperationFilter, Reactor,
    Relationship,
    reactor::{MemoryStore, Row},
    system_models::DRIVE,
};
use ph_store::Store;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
use watched::Watched;

const FILE: &str = ph_examples::SPRINT;

/// One processor per drive. It writes down what it gets.
struct Every {
    name: &'static str,
    reactor: Reactor,
    driver: DriveFactory,
    log: Arc<Mutex<Vec<Value>>>,
}
#[async_trait]
impl Processor for Every {
    fn name(&self) -> &str {
        self.name
    }
    fn initial(&self) -> Value {
        self.driver.initial()
    }
    async fn process(&self, _: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
        unreachable!("a factory delivers per drive")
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
    async fn find(&self, filter: &Filter) -> Result<Vec<Document>> {
        self.0.reactor.local().unrestricted().find(filter).await
    }
    async fn get(&self, key: &DocumentKey) -> Result<Option<Document>> {
        self.0.reactor.local().unrestricted().get(key).await
    }
    async fn operations(&self, key: &DocumentKey, filter: &OperationFilter) -> Result<Vec<Row>> {
        let view = self.0.reactor.local().unrestricted();
        view.operations(key, filter).await
    }
    async fn request(&self, payload: Value, _: Duration) -> Result<Value> {
        if payload["method"] == "openDrive" {
            return Ok(json!({"records":[{"slot":"0","index":0,"clearable":true}]}));
        }
        let rows = payload["rows"].as_array().into_iter().flatten();
        let rows: Vec<_> = rows
            .map(|row| {
                json!([
                    row["context"]["documentId"],
                    row["operation"]["action"]["id"]
                ])
            })
            .collect();
        let drive = &payload["drive"];
        self.0.log.lock().unwrap().push(json!({
            "method":payload["method"],"drive":drive["id"],"name":drive["name"],
            "revision":drive["revision"],"purged":payload["purged"],"rows":rows,
        }));
        Ok(json!({}))
    }
}
type Log = Arc<Mutex<Vec<Value>>>;
fn runner(name: &'static str, reactor: &Reactor, log: &Log) -> Result<Runner> {
    let every = Every {
        name,
        reactor: reactor.clone(),
        driver: DriveFactory::new(&Value::Null)?,
        log: log.clone(),
    };
    Runner::new(reactor.clone(), every)
}
fn client(store: Arc<Watched>) -> Result<Client> {
    let mut registry = ph_examples::registry()?;
    ph_sdk::system_models::register(&mut registry)?;
    let reactor = Reactor::builder(registry).store(store).build()?;
    Ok(Client::new(reactor))
}
fn link(kind: &str, from: &DocumentKey, to: &DocumentKey) -> Action {
    let edge = Relationship::new(from, &to.document_id, ph_drive::CHILD);
    edge.action(&format!("{kind}_RELATIONSHIP"))
}

#[tokio::test]
async fn known_drives_deliver_the_same_as_drives_read_again() -> Result<()> {
    let client = client(Watched::new(Arc::new(MemoryStore::default())))?;
    let reactor = client.reactor().clone();
    let mut keys = vec![];
    for (kind, name) in [
        (DRIVE, "outer"),
        (DRIVE, "inner"),
        (DRIVE, "other"),
        (FILE, "a"),
        (FILE, "b"),
    ] {
        keys.push(client.create_named(kind, name).await?.key());
    }
    let [outer, inner, other, a, b] = keys.try_into().unwrap();
    let (kept, fresh) = (Log::default(), Log::default());
    let keeping = runner("kept", &reactor, &kept)?;
    keeping.catch_up().await?;
    runner("fresh", &reactor, &fresh)?.catch_up().await?;
    let goal = |goal: &str| Action::new("SET_GOAL", json!({"goal":goal}));
    let name = |name: &str| Action::new("SET_NAME", json!({"name":name}));
    let delete = |key: &DocumentKey| {
        let input = json!({"documentId":key.document_id});
        Action::scoped(DOCUMENT, "DELETE_DOCUMENT", input)
    };
    let steps = [
        (&inner, link("ADD", &inner, &a)),
        (&outer, link("ADD", &outer, &inner)),
        (&a, goal("through two drives")),
        (&other, link("ADD", &other, &a)),
        (&a, goal("and a third")),
        (&inner, link("ADD", &inner, &b)),
        (&b, goal("a new file of a nested drive")),
        // The outer drive also reaches this file directly.
        (&outer, link("ADD", &outer, &b)),
        (&inner, link("REMOVE", &inner, &b)),
        (&b, goal("one way is left")),
        (&outer, link("REMOVE", &outer, &inner)),
        (&a, goal("not in the outer drive")),
        (&outer, name("Renamed")),
        (&outer, link("ADD", &outer, &inner)),
        (&a, goal("again in the outer drive")),
        (&inner, delete(&inner)),
        (&a, goal("only in the other drive")),
        (&a, delete(&a)),
        (&other, delete(&other)),
        (&b, goal("the end")),
    ];
    for (n, (key, action)) in steps.into_iter().enumerate() {
        reactor.execute(key, vec![action]).await?.ensure_applied()?;
        if n % 5 == 4 {
            // Not a new event, and the documents are the same.
            reactor.rebuild(&outer).await?;
        }
        keeping.catch_up().await?;
        // Another process, which knows nothing yet.
        runner("fresh", &reactor, &fresh)?.catch_up().await?;
        assert_eq!(*kept.lock().unwrap(), *fresh.lock().unwrap(), "step {n}");
    }
    for gone in [&a, &other] {
        reactor.purge(&gone.document_id).await?;
    }
    client.apply(&b, goal("after a purge")).await?;
    keeping.catch_up().await?;
    runner("fresh", &reactor, &fresh)?.catch_up().await?;
    assert_eq!(*kept.lock().unwrap(), *fresh.lock().unwrap());
    let kept = kept.lock().unwrap();
    assert!(kept.iter().any(|entry| entry["method"] == "closeDrive"));
    assert!(kept.iter().any(|entry| entry["name"] == "Renamed"));
    Ok(())
}

#[tokio::test]
async fn an_event_reads_only_its_own_drives() -> Result<()> {
    let mut work = vec![];
    for count in [3, 40] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let client = client(store.clone())?;
        let mut file = None;
        for n in 0..count {
            let drive = client.create_named(DRIVE, &format!("Drive {n}")).await?;
            let doc = client.create_named(FILE, "File").await?;
            let edge = link("ADD", &drive.key(), &doc.key());
            client.apply(&drive.key(), edge).await?;
            file.get_or_insert((drive.key(), doc.key()));
        }
        let (drive, file) = file.unwrap();
        let log = Log::default();
        let runner = runner("every", client.reactor(), &log)?;
        runner.catch_up().await?;
        let edits = [
            (&file, Action::new("SET_GOAL", json!({"goal":"Ship"}))),
            (&drive, Action::new("SET_NAME", json!({"name":"Named"}))),
            (&drive, link("REMOVE", &drive, &file)),
            (&drive, link("ADD", &drive, &file)),
        ];
        let mut steps = vec![];
        for (key, edit) in edits {
            client.apply(key, edit).await?;
            store.take();
            assert!(runner.step().await? > 0);
            let spent = store.take();
            steps.push((spent.read, spent.written));
        }
        work.push(steps);
    }
    assert_eq!(work[0], work[1]);
    Ok(())
}

/// One write sends several events. Only one of them brings something new.
#[tokio::test]
async fn a_running_processor_takes_its_lease_once_for_a_write() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let file = client.create_named(FILE, "File").await?.key();
    let log = Log::default();
    let runner = runner("every", client.reactor(), &log)?;
    runner.catch_up().await?;
    let stop = ph_processors::CancellationToken::new();
    let (running, done) = (runner.clone(), stop.clone());
    let task = tokio::spawn(async move { running.run(done).await });
    // The fence of a lease counts how often the lease was taken and given back.
    let fence = async || {
        store
            .get("$ph/lease", "processor/every")
            .await
            .map(|r| r.revision)
    };
    let start = std::time::Instant::now();
    let before = fence().await?;
    const WRITES: u64 = 20;
    for n in 0..WRITES {
        let edit = Action::new("SET_GOAL", json!({"goal":n.to_string()}));
        client.apply(&file, edit).await?;
        let head = store.head().await?;
        assert!(runner.wait_through(head, Duration::from_secs(20)).await?);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.cancel();
    task.await??;
    // It also looks every two seconds.
    let ticks = start.elapsed().as_secs() / 2 + 2;
    let steps = (fence().await? - before) / 2;
    assert!(steps <= WRITES + ticks, "{steps} steps for {WRITES} writes");
    Ok(())
}
