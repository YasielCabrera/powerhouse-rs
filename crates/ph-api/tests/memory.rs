//! How much memory an edit of a large document needs.
use anyhow::{Result, ensure};
use async_graphql::Variables;
use ph_api::{Api, Host, Identity, Request, Value, json};
use ph_sdk::{Action, Creation, Reactor};
use ph_store_sqlite::SqliteStore;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

/// All bytes that were ever reserved.
static ALL: AtomicUsize = AtomicUsize::new(0);
struct Counting;
// SAFETY: all work is that of the system allocator.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALL.fetch_add(layout.size(), Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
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
    for n in 0..4 {
        edit(&api, &id, "SET_GOAL", json!({"goal":n.to_string()})).await?;
    }
    // An edit needs about 23, and each needless clone adds one to three.
    let copies = (ALL.load(Relaxed) - before) / 4 / SIZE;
    assert!(copies <= 40, "an edit reserves {copies} times the size");
    Ok(())
}
