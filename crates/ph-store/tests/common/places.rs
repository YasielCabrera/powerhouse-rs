//! How the work of a server shares the connections of a store. Each adapter
//! runs this against a database of its own.
use ph_store::{Commit, Keys, Result, Share, Store};
use serde_json::json;
use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{task::JoinSet, time::timeout};

/// Far more than any of this needs on a slow computer.
const LONG: Duration = Duration::from_secs(20);

/// Reads that keep their connections until the test ends them.
#[derive(Default)]
struct Slow {
    open: AtomicUsize,
    done: Mutex<bool>,
    changed: Condvar,
}
impl Slow {
    async fn read(&self, store: &dyn Store) -> Result<()> {
        let all = [Keys {
            namespace: "place",
            start: "a".into(),
            end: "b".into(),
        }];
        let mut each = |_, _| {
            self.open.fetch_add(1, SeqCst);
            tokio::task::block_in_place(|| {
                let mut done = self.done.lock().unwrap();
                while !*done {
                    done = self.changed.wait(done).unwrap();
                }
            });
        };
        store.visit(&all, &mut each).await
    }
    fn end(&self) {
        *self.done.lock().unwrap() = true;
        self.changed.notify_all();
    }
}
/// The threads of these reads must go on when an assertion fails.
struct End(Arc<Slow>);
impl Drop for End {
    fn drop(&mut self) {
        self.0.end();
    }
}

async fn fill(store: &dyn Store) -> Result<()> {
    let mut batch = Commit::default();
    batch.put("place", "a", json!(1));
    store.commit(batch).await.map(|_| ())
}

/// The runtime needs a thread for each connection of the store, and some more.
pub async fn many_reads_of_a_caller_leave_room(store: Arc<dyn Store>) -> anyhow::Result<()> {
    fill(store.as_ref()).await?;
    let lease = store.acquire_lease("writer", "me", 60_000).await?;
    let slow = Arc::new(Slow::default());
    let _end = End(slow.clone());
    let mut reads = JoinSet::new();
    for _ in 0..50 {
        let (store, slow) = (store.clone(), slow.clone());
        let read = async move { slow.read(store.as_ref()).await };
        reads.spawn(Share::reads("a").hold(read));
    }
    // Nobody waits for more of them than the store lets in.
    let mut open = 0;
    while open == 0 || slow.open.load(SeqCst) > open {
        open = slow.open.load(SeqCst);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let get = || store.get("place", "a");
    timeout(LONG, Share::reads("b").hold(get())).await??;
    timeout(LONG, get()).await??;
    let edit = async {
        get().await?;
        let mut batch = Commit::default();
        batch.fence(&lease).put("place", "b", json!(1));
        store.commit(batch).await
    };
    timeout(LONG, Share::edits("b").hold(edit)).await??;
    let lease = timeout(LONG, store.renew_lease(&lease, 60_000)).await??;
    timeout(LONG, store.release_lease(&lease)).await??;
    slow.end();
    while let Some(read) = reads.join_next().await {
        read??;
    }
    Ok(())
}

/// All kinds of work at once, also in a pool with one connection. Many callers
/// go away in the middle.
pub async fn everybody_gets_a_place(store: Arc<dyn Store>) -> anyhow::Result<()> {
    fill(store.as_ref()).await?;
    let work = async |n: usize, store: Arc<dyn Store>| -> Result<()> {
        for step in 0..4 {
            store.get("place", "a").await?;
            match n % 4 {
                0 => {
                    let mut batch = Commit::default();
                    batch.put("place", format!("c{n}"), json!(step));
                    store.commit(batch).await?;
                }
                1 => drop(store.scan("place", "", None, 100).await?),
                2 => {
                    let lease = store.acquire_lease(&format!("{n}"), "me", 60_000).await?;
                    let lease = store.renew_lease(&lease, 60_000).await?;
                    store.release_lease(&lease).await?;
                }
                _ => {
                    let mut export = store.begin_export().await?;
                    while export.next().await?.head.is_none() {}
                }
            }
        }
        Ok(())
    };
    let mut tasks = JoinSet::new();
    for n in 0..60 {
        let share = match n % 3 {
            0 => Share::reads(["a", "b"][n % 2]),
            1 => Share::edits("a"),
            _ => Share::default(),
        };
        let work = share.hold(work(n, store.clone()));
        tasks.spawn(async move {
            // These callers do not wait for their answers.
            if n % 5 == 0 {
                let _ = timeout(Duration::from_millis(n as u64), work).await;
                return Ok(());
            }
            work.await
        });
    }
    let all = async {
        while let Some(task) = tasks.join_next().await {
            task??;
        }
        anyhow::Ok(())
    };
    timeout(LONG * 2, all).await??;
    // Whatever still ran for a caller that went away has given its place back.
    let slow = Slow::default();
    slow.end();
    let reads = (0..30).map(|_| slow.read(store.as_ref()));
    timeout(LONG, futures::future::try_join_all(reads)).await??;
    Ok(())
}
