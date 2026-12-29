//! How much memory a server needs for a large push.
use anyhow::Result;
use ph_reactor::{MemoryStore, Store};
use ph_sdk::{Action, Client, Reactor, Subject};
use ph_store_sqlite::SqliteStore;
use ph_sync::{Envelope, Remote, Role, SyncManager};
use serde_json::json;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

/// The memory now, and the most since the last reset.
static NOW: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    /// All memory that this thread ever asked for.
    static ASKED: Cell<usize> = const { Cell::new(0) };
}
/// The two tests share the numbers of the program.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
struct Counting;
// SAFETY: all work is that of the system allocator.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let now = NOW.fetch_add(layout.size(), Relaxed) + layout.size();
        ASKED.with(|asked| asked.set(asked.get() + layout.size()));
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

const CHANNEL: &str = "offline";

#[tokio::test(flavor = "multi_thread")]
async fn a_large_push_is_not_in_memory_several_times() -> Result<()> {
    let _turn = TURN.lock().await;
    let folder = tempfile::tempdir()?;
    let store = SqliteStore::open(folder.path().join("server.sqlite")).await?;
    let host = Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(store))
        .build()?;
    let server = SyncManager::new(host.clone());
    let host = Client::from(host);
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let remote = Remote::drive(CHANNEL, &drive.header.id);
    let app = Reactor::memory(ph_examples::registry()?)?;
    let peer = server.peer(Subject::default());
    let time = Duration::from_secs(60);
    SyncManager::new(app.clone())
        .sync(&remote, &peer, time)
        .await?;

    // 5 MiB of text in 5,000 operations.
    let app = Client::from(app);
    let (mut envelopes, mut ordinal) = (vec![], 0);
    for document in 0..10 {
        let key = app.create_named(ph_examples::SPRINT, "S").await?.key();
        for part in 0..5 {
            let goal = |n| {
                let text = format!("{document}-{part}-{n} {}", "x".repeat(1024));
                Action::new("SET_GOAL", json!({"goal":text}))
            };
            let goals = (0..100).map(goal).collect();
            app.execute(&key, goals).await?.written().await?;
        }
        let mut rows = app.read().operations(&key, &Default::default()).await?;
        for row in &mut rows {
            ordinal += 1;
            row.context.ordinal = ordinal;
        }
        let name = document.to_string();
        envelopes.push(Envelope::operations(CHANNEL, name, vec![], rows));
    }
    let text = serde_json::to_vec(&envelopes)?;
    drop((envelopes, app));

    let before = NOW.load(Relaxed);
    let push: Vec<Envelope> = serde_json::from_slice(&text)?;
    let size = NOW.load(Relaxed) - before;
    assert!(size > 5 << 20);
    MOST.store(NOW.load(Relaxed), Relaxed);
    assert!(server.push(&Subject::default(), push, None).await?);
    let most = MOST.load(Relaxed) - before;
    let channel = server.load(Role::Serve, CHANNEL).await?;
    assert_eq!(channel.progress.processed, ordinal);
    let factor = most as f64 / size as f64;
    println!("{most} bytes for a push of {size}: {factor:.2}");
    assert!(factor < 2.5, "{most} bytes for a push of {size}");
    Ok(())
}

/// A peer looks at every document of its drive after a new one. It needs the
/// permissions and the links, and not the content.
#[tokio::test]
async fn a_look_at_the_documents_of_a_drive_leaves_out_their_content() -> Result<()> {
    const SIZE: usize = 100 << 10;
    const COUNT: usize = 20;
    let _turn = TURN.lock().await;
    let folder = tempfile::tempdir()?;
    let file = Arc::new(SqliteStore::open(folder.path().join("a.sqlite")).await?);
    let stores: [Arc<dyn Store>; 2] = [Arc::new(MemoryStore::default()), file];
    for store in stores {
        let reactor = Reactor::builder(ph_examples::registry()?).store(store);
        let host = Client::from(reactor.build()?);
        let mut keys = vec![];
        for n in 0..COUNT {
            let key = host.create_named(ph_examples::SPRINT, "S").await?.key();
            let text = format!("{n} {}", "x".repeat(SIZE));
            let goal = Action::new("SET_GOAL", json!({"goal":text}));
            host.apply(&key, goal).await?;
            keys.push(key);
        }
        let before = ASKED.get();
        let found = host.read().replication_bases(&keys).await?;
        let asked = ASKED.get() - before;
        assert_eq!(found.len(), COUNT);
        assert!(asked < COUNT * SIZE / 10, "{asked} bytes");
    }
    Ok(())
}
