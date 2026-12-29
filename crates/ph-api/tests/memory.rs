//! How much memory an edit of a large document needs.
use anyhow::{Result, ensure};
use async_graphql::Variables;
use ph_api::{Api, Host, Identity, Request, Value, json};
use ph_sdk::{
    Action, Creation, Reactor,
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
