//! A backup and a restore need the same memory for every size of the store.
//! This program has only this test, because it counts everything.
use ph_store::{
    Append, Commit, Store, Stream,
    archive::{Header, Reader, Writer, write},
    transfer::copy,
};
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

/// The memory now, and the most since the last reset.
static NOW: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);
struct Counting;
// SAFETY: all work is that of the system allocator.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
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

async fn measured(work: impl Future<Output = ()>) -> usize {
    let before = NOW.load(Relaxed);
    MOST.store(before, Relaxed);
    work.await;
    MOST.load(Relaxed) - before
}

/// The most memory of a backup and of a restore, in bytes.
async fn move_a_store(events: u64) -> [usize; 2] {
    let folder = tempfile::tempdir().unwrap();
    let source = SqliteStore::open(folder.path().join("a.sqlite"))
        .await
        .unwrap();
    for from in (0..events).step_by(500) {
        let mut batch = Commit::default();
        for index in from..from + 500 {
            batch.append(Append {
                stream: Stream::new(format!("doc-{}", from / 1000), "main", "global"),
                index: index - from / 1000 * 1000,
                operation_id: format!("{index}"),
                payload: json!({"text": "x".repeat(1500), "index": index}),
                source_peer: None,
            });
            batch.put("records", index.to_string(), json!("y".repeat(1500)));
        }
        source.commit(batch).await.unwrap();
    }
    let file = folder.path().join("archive");
    let backup = measured(async {
        let out = std::fs::File::create(&file).unwrap();
        let archive = Writer::new(out, &Header::new(None)).unwrap();
        let mut export = source.begin_export().await.unwrap();
        write(export.as_mut(), archive).await.unwrap();
    })
    .await;
    let target = SqliteStore::open(folder.path().join("b.sqlite"))
        .await
        .unwrap();
    let restore = measured(async {
        let mut archive = Reader::new(std::fs::File::open(&file).unwrap()).unwrap();
        assert_eq!(copy(&mut archive, &target).await.unwrap(), events);
    })
    .await;
    source.close().await;
    target.close().await;
    [backup, restore]
}

#[tokio::test]
async fn the_memory_does_not_grow_with_the_store() {
    let small = move_a_store(2_000).await;
    let large = move_a_store(16_000).await;
    for (small, large) in small.into_iter().zip(large) {
        // The larger store has about 50 MB.
        assert!(large < 20_000_000, "{small} and {large} bytes");
        assert!(large < small + small / 2, "{small} and {large} bytes");
    }
}
