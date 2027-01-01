//! How much memory an edit of a large document needs, a query that asks for the
//! same many times, and a copy of a folder.
use anyhow::{Result, ensure};
use async_graphql::Variables;
use ph_api::{Api, Host, Identity, Request, Value, json};
use ph_sdk::{
    Action, Client, Creation, Reactor, Subject,
    reactor::{Admission, Plan},
};
use ph_store_sqlite::SqliteStore;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

/// All bytes that were ever reserved, those in use, and the most of these.
static ALL: AtomicUsize = AtomicUsize::new(0);
static NOW: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);
struct Counting;
// SAFETY: all work is that of the system allocator.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALL.fetch_add(layout.size(), Relaxed);
        let now = NOW.fetch_add(layout.size(), Relaxed) + layout.size();
        MOST.fetch_max(now, Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        NOW.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(at, layout) }
    }
}
#[global_allocator]
static MEMORY: Counting = Counting;

const SIZE: usize = 10_000_000;
/// The memory is that of the process, so one test runs at a time.
static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn edit(api: &Api, id: &str, kind: &str, input: Value) -> Result<()> {
    let query = "mutation($id:String!,$actions:[JSONObject!]!){
        mutateDocument(documentIdentifier:$id,actions:$actions){id}}";
    let variables = json!({"id":id,"actions":[Action::new(kind, input)]});
    let request = Request::new(query).variables(Variables::from_json(variables));
    let answer = api.execute("", Identity::default(), request).await?;
    ensure!(answer.errors.is_empty(), "{:?}", answer.errors);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_edit_of_a_large_document_makes_few_copies() -> Result<()> {
    let _alone = ALONE.lock().await;
    let folder = tempfile::tempdir()?;
    let store = SqliteStore::open(folder.path().join("server.sqlite")).await?;
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(store))
        .build()?;
    let api = Api::new(Host::open(reactor))?;
    let made = api
        .host
        .reactor
        .create(ph_examples::SPRINT, Creation::default());
    let id = made.await?.document().await?.header.id;
    let task = json!({"id":"t","title":"x".repeat(SIZE)});
    edit(&api, &id, "ADD_TASK", task).await?;
    edit(&api, &id, "SET_GOAL", json!({"goal":"first"})).await?;

    let before = ALL.load(Relaxed);
    MOST.store(NOW.load(Relaxed), Relaxed);
    for n in 0..4 {
        edit(&api, &id, "SET_GOAL", json!({"goal":n.to_string()})).await?;
    }
    // An edit needs about 23, and each needless clone adds one to three.
    let copies = (ALL.load(Relaxed) - before) / 4 / SIZE;
    assert!(copies <= 40, "an edit reserves {copies} times the size");
    // It is about 12, with the caches and the text of the request.
    let peak = MOST.load(Relaxed) / SIZE;
    assert!(peak <= 16, "the peak is {peak} times the size");

    // The jobs of a batch wait together, and none of them has the state. The
    // peak is about 15, and 40 more with a state for each job.
    MOST.store(NOW.load(Relaxed), Relaxed);
    let plans = (0..40).map(|n| Plan {
        key: n.to_string(),
        document_id_or_slug: id.clone(),
        branch: None,
        scope: "global".into(),
        actions: vec![Action::new("SET_GOAL", json!({"goal":n.to_string()}))],
        depends_on: vec![],
    });
    let batch = api
        .host
        .reactor
        .submit_batch(plans.collect(), Admission::Local);
    for (_, job) in batch.await?.wait().await? {
        job.ensure_applied()?;
    }
    let peak = MOST.load(Relaxed) / SIZE;
    assert!(peak <= 24, "the peak of a batch is {peak} times the size");

    // A list moves its documents into the answer. The name of the large one is
    // small, and the server reads all of it: its text and its values.
    let list = "{findDocuments(search:{type:\"lab/sprint\"}){items{id name}}}";
    let read = async || {
        let answer = api.execute("", Identity::default(), Request::new(list));
        let answer = answer.await?;
        ensure!(answer.errors.is_empty(), "{:?}", answer.errors);
        Ok(())
    };
    read().await?;
    let before = ALL.load(Relaxed);
    read().await?;
    let copies = (ALL.load(Relaxed) - before) * 10 / SIZE;
    assert!(copies <= 30, "a list reserves {copies} tenths of the size");
    Ok(())
}

/// The fields that the clients of a reactor ask for.
const DOCUMENT: &str = "id slug name documentType meta protocolVersions state
    revisionsList { scope revision } createdAtUtcIso lastModifiedAtUtcIso";
const OPERATIONS: &str = "items { index timestampUtcMs hash skip error deniedReason id
    action { id type timestampUtcMs input scope context { signer {
        user { address networkId chainId } app { name key } signatures } } } }
    hasNextPage hasPreviousPage cursor";

/// The whole result, and the most memory that it needed.
async fn measured(api: &Api, query: &str) -> Result<(Value, usize)> {
    let before = NOW.load(Relaxed);
    MOST.store(before, Relaxed);
    let answer = api.execute("", Identity::default(), query).await?;
    let answer = serde_json::to_value(&answer)?;
    Ok((answer, MOST.load(Relaxed).saturating_sub(before)))
}
fn aliases(count: usize, field: &str) -> String {
    let all: Vec<_> = (0..count).map(|n| format!("a{n}:{field}")).collect();
    all.join(" ")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_query_cannot_use_all_memory() -> Result<()> {
    const MB: usize = 1_000_000;
    let _alone = ALONE.lock().await;
    let client = Client::new(Reactor::memory(ph_examples::registry()?)?);
    for _ in 0..100 {
        let made = client
            .create_named(ph_examples::SPRINT, "Sprint")
            .await?
            .key();
        let goal = Action::new("SET_GOAL", json!({"goal": "g".repeat(1_000)}));
        client.apply(&made, goal).await?;
    }
    let api = Api::new(Host::open(client.reactor().clone()))?;
    let list = |limit: usize, of: &str, rest: &str| {
        let found = format!(r#"search:{{type:"lab/sprint"}},paging:{{limit:{limit}}}"#);
        format!("{{findDocuments({found}){{{of}}}}}{rest}")
    };

    // A list of 100 documents, as a client asks for it.
    let page =
        format!("items {{ {DOCUMENT} operations(paging:{{limit:100}}) {{ {OPERATIONS} }} }}");
    let (answer, _) = measured(&api, &list(100, &page, "")).await?;
    ensure!(answer["errors"].is_null(), "{answer:.300}");
    let items = answer["data"]["findDocuments"]["items"].as_array();
    assert_eq!(items.map(Vec::len), Some(100));

    // The same list 60 times, with 100 copies of each state. The answer would
    // have 700 MB, and need 2.8 GB.
    let copies = format!(
        "fragment i on PHDocumentResultPage{{{}}}fragment s on PHDocument{{{}}}",
        aliases(60, "items{...s}"),
        aliases(100, "state"),
    );
    let values = list(100, "...i", &copies);
    assert!(values.len() < 2_100, "{}", values.len());
    // 16,384 times one field. Each row holds all of them while it reads its
    // operations.
    let double = |on: &str, field: &str, levels: usize| {
        let first = format!("fragment a0 on {on}{{{}}}", field.repeat(16));
        let more = (1..=levels).map(|n| {
            let below = n - 1;
            format!("fragment a{n} on {on}{{...a{below} ...a{below}}}")
        });
        first + &more.collect::<String>()
    };
    let copies = double("PHDocument", "id ", 10);
    let fields = list(45, "items{operations{cursor} ...a10}", &copies);
    // The resolver of each row gets its selection.
    let copies = double("ReactorOperationResultPage", "cursor ", 10);
    let selections = "items{operations(paging:{limit:1}){...a10}}";
    let selections = list(10, selections, &copies);
    // All resolvers of a large document share it.
    let made = client.create_named(ph_examples::SPRINT, "Large").await?;
    let goal = Action::new("SET_GOAL", json!({"goal": "g".repeat(MB)}));
    client.apply(&made.key(), goal).await?;
    let id = &made.header.id;
    let copies = aliases(30, "operations(paging:{limit:1}){cursor}");
    let shared = format!(r#"{{document(idOrSlug:"{id}"){{document{{{copies}}}}}}}"#);
    let (answer, most) = measured(&api, &shared).await?;
    ensure!(answer["errors"].is_null(), "{answer:.300}");
    // With a copy for each of them it needs more than 30 MB.
    assert!(most < 20 * MB, "it needs {} MB", most / MB);

    for query in [values, fields, selections] {
        let (answer, most) = measured(&api, &query).await?;
        let code = &answer["errors"][0]["extensions"]["code"];
        assert_eq!(code, "ANSWER_TOO_LARGE", "{query:.200}: {answer:.300}");
        assert!(most < 100 * MB, "{query:.200} needs {} MB", most / MB);
    }
    Ok(())
}

/// The documents of a folder can be larger than the memory together.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_of_a_folder_has_one_document_in_memory() -> Result<()> {
    const TEXT: usize = 1_000_000;
    // The peak of a single copy is not the same each time.
    const FEW: usize = 4;
    const MANY: usize = 24;
    let _alone = ALONE.lock().await;
    for package in [false, true] {
        let mut peaks = vec![];
        for count in [FEW, MANY] {
            let folder = tempfile::tempdir()?;
            let store = SqliteStore::open(folder.path().join("server.sqlite")).await?;
            let reactor = Reactor::builder(ph_examples::registry()?)
                .store(Arc::new(store))
                .build()?;
            let client = Client::new(reactor.clone());
            let made = client.create_named(ph_examples::DRIVE, "Drive").await?;
            let drive = client.drive(&made.key());
            let source = drive.mkdir("Source", None).await?;
            let mut files = vec![];
            for n in 0..count {
                let place = Some(source.id.as_str());
                let name = n.to_string();
                let file = drive.create(ph_examples::SPRINT, &name, place).await?;
                let goal = Action::new("SET_GOAL", json!({"goal": "x".repeat(TEXT)}));
                client.apply(&file.key(), goal).await?;
                files.push(file.key());
            }
            // Without what the caches got from the preparation.
            drop((client, drive));
            let before = NOW.load(Relaxed);
            MOST.store(before, Relaxed);
            let copied = if package {
                let ctx = Host::open(reactor.clone()).request(Identity::default());
                let layout = ph_sdk::DriveLayout::read(&ctx.require(&made.key()).await?)?;
                let (mut changes, mut copies) = (vec![], vec![]);
                for file in &files {
                    let copy = ctx.plan_copy(file).await?;
                    changes.extend(layout.attach(copy.id(), "Copy", &copy.document_type, None)?);
                    copies.push(copy);
                }
                let (_, made) = ctx.link_copies(&made.key(), None, changes, copies).await?;
                made.iter().map(|child| child.key.clone()).collect()
            } else {
                let drive = Client::new(reactor.clone()).drive(&made.key());
                let copy = drive.copy(&source.id, None, Some("Copy")).await?;
                let nodes = drive.listing().await?;
                let nodes = nodes.descendants(&copy.id).into_iter().skip(1);
                nodes
                    .map(|node| ph_sdk::DocumentKey::main(&node.id))
                    .collect::<Vec<_>>()
            };
            peaks.push(MOST.load(Relaxed) - before);
            assert_eq!(copied.len(), count);
            for key in copied {
                let copy = reactor.view(Subject::default()).require(&key).await?;
                let goal = copy.state["global"]["goal"].as_str().unwrap_or_default();
                assert_eq!(goal.len(), TEXT);
            }
        }
        println!("package: {package}, peaks: {peaks:?}");
        let more = peaks[1].saturating_sub(peaks[0]);
        assert!(more < 3 * TEXT, "{MANY} documents need {peaks:?}");
    }
    Ok(())
}
