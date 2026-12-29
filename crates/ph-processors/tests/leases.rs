//! A processor keeps its lease between two edits, and a position without an
//! accepted event only in memory. Both go to the store some seconds later.
use crate::every::{FILE, Log, client, goal, runner_with};
use crate::watched::Watched;
use ph_processors::{
    CancellationToken, Checkpoint, Commit, Delivery, Processor, Result, Runner, Value, json,
};
use ph_sdk::{Client, DocumentKey, reactor::MemoryStore, system_models::DRIVE};
use ph_store::{Store, StoreError};
use std::{
    sync::{Arc, Mutex, atomic::Ordering::SeqCst},
    time::Duration,
};

/// It wants only the goals of sprints, and writes down each delivery.
#[derive(Clone, Default)]
struct Goals {
    keys: Arc<Mutex<Vec<(String, String)>>>,
}
#[ph_processors::async_trait]
impl Processor for Goals {
    fn name(&self) -> &str {
        "goals"
    }
    fn accepts(&self, document_type: &str, scope: &str) -> bool {
        document_type == FILE && scope == "global"
    }
    async fn process(&self, delivery: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
        let goal = delivery.event.as_ref().map(|event| {
            let input = &event.payload["operation"]["action"]["input"];
            input["goal"].as_str().unwrap_or_default().to_owned()
        });
        let entry = (delivery.idempotency_key.clone(), goal.unwrap_or_default());
        self.keys.lock().unwrap().push(entry);
        Ok(())
    }
}

const PLENTY: usize = usize::MAX;
/// The commits since the last call.
fn commits(store: &Watched) -> usize {
    PLENTY - store.commits.swap(PLENTY, SeqCst)
}
async fn stored(store: &Watched, name: &str) -> Result<Checkpoint> {
    let row = store.get("processor.checkpoint", name).await?.value;
    Ok(serde_json::from_value(row.unwrap())?)
}
async fn caught_up(runner: &Runner, client: &Client) -> Result<()> {
    let head = client.reactor().store().head().await?;
    assert!(runner.wait_through(head, Duration::from_secs(20)).await?);
    // The commit of a lease that goes back would come right after this.
    tokio::time::sleep(Duration::from_millis(300)).await;
    Ok(())
}
struct Running {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<Result<()>>,
}
fn run(runner: &Runner) -> Running {
    let stop = CancellationToken::new();
    let task = tokio::spawn({
        let (runner, stop) = (runner.clone(), stop.clone());
        async move { runner.run(stop).await }
    });
    Running { stop, task }
}
async fn new_file(client: &Client) -> Result<DocumentKey> {
    client.create_named(DRIVE, "Drive").await?;
    Ok(client.create_named(FILE, "File").await?.key())
}
/// A processor without a factory and one with a factory. Both get the goals.
fn both(client: &Client) -> Result<[Runner; 2]> {
    let filter = json!({"filter":{"documentType":[FILE],"scope":["global"]}});
    Ok([
        Runner::new(client.reactor().clone(), Goals::default())?,
        runner_with("every", client.reactor(), &Log::default(), filter)?,
    ])
}

#[tokio::test(start_paused = true)]
async fn a_hundred_edits_in_a_minute_use_one_lease() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let file = new_file(&client).await?;
    commits(&store);
    client.apply(&file, goal("alone")).await?;
    let alone = commits(&store);
    for runner in both(&client)? {
        let name = format!("processor/{}", runner.name());
        let running = run(&runner);
        client.apply(&file, goal("first")).await?;
        caught_up(&runner, &client).await?;
        let owner = store.lease(&name).await?.unwrap().owner;
        commits(&store);
        for n in 0..100 {
            client.apply(&file, goal(n)).await?;
            caught_up(&runner, &client).await?;
            tokio::time::sleep(Duration::from_millis(300)).await;
            let lease = store.lease(&name).await?.unwrap();
            assert_eq!(lease.owner, owner, "{name} took a new lease for {n}");
            assert!(lease.expires_at_ms > store.now_ms().await?);
        }
        // Each edit needs one commit for its delivery, and no other one.
        assert_eq!(commits(&store), 100 * (alone + 1), "{name}");
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert_eq!(store.lease(&name).await?, None, "{name} is idle");
        assert_eq!(commits(&store), 1);
        running.stop.cancel();
        running.task.await??;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_edit_that_a_processor_does_not_want_makes_no_commit() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let file = new_file(&client).await?;
    let drive = client.create_named(DRIVE, "Other").await?.key();
    let rename = |name: &str| ph_sdk::Action::new("SET_DRIVE_NAME", json!({"name":name}));
    commits(&store);
    client.apply(&drive, rename("alone")).await?;
    let alone = commits(&store);
    for runner in both(&client)? {
        let name = runner.name().to_owned();
        let running = run(&runner);
        client.apply(&file, goal("wanted")).await?;
        caught_up(&runner, &client).await?;
        tokio::time::sleep(Duration::from_secs(8)).await;
        for last in ["idle", "stopped"] {
            commits(&store);
            let before = stored(&store, &name).await?.ordinal;
            client.apply(&drive, rename(last)).await?;
            caught_up(&runner, &client).await?;
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(commits(&store), alone, "{name}, {last}");
            assert_eq!(stored(&store, &name).await?.ordinal, before);
            // Everybody who asks this process sees the new position.
            let head = store.head().await?;
            assert_eq!(runner.checkpoint().await?.ordinal, head);
            assert_eq!(runner.lag().await?, 0);
            if last == "stopped" {
                break;
            }
            tokio::time::sleep(Duration::from_secs(8)).await;
            assert_eq!(stored(&store, &name).await?.ordinal, head);
        }
        // The stop does not leave the position behind.
        running.stop.cancel();
        running.task.await??;
        assert_eq!(stored(&store, &name).await?.ordinal, store.head().await?);
        assert_eq!(store.lease(&format!("processor/{name}")).await?, None);
    }
    Ok(())
}

/// Without this, one side of a drive that gets many edits could move the
/// position only in memory, and a crash would read all of them again.
#[tokio::test(start_paused = true)]
async fn a_position_in_memory_is_never_much_newer_than_the_stored_one() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let drive = client.create_named(DRIVE, "Drive").await?.key();
    for runner in both(&client)? {
        let name = runner.name().to_owned();
        let running = run(&runner);
        caught_up(&runner, &client).await?;
        let mut heads = vec![];
        for n in 0..40 {
            let action = ph_sdk::Action::new("SET_DRIVE_NAME", json!({"name":n.to_string()}));
            client.apply(&drive, action).await?;
            caught_up(&runner, &client).await?;
            heads.push(store.head().await?);
            tokio::time::sleep(Duration::from_millis(700)).await;
            if let Some(old) = heads.len().checked_sub(8) {
                assert!(stored(&store, &name).await?.ordinal >= heads[old], "{name}");
            }
        }
        running.stop.cancel();
        running.task.await??;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_crash_repeats_a_delivery_with_the_same_key() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let file = new_file(&client).await?;
    let drive = client.create_named(DRIVE, "Other").await?.key();
    let goals = Goals::default();
    let runner = Runner::new(client.reactor().clone(), goals.clone())?;
    let running = run(&runner);
    client.apply(&file, goal("first")).await?;
    caught_up(&runner, &client).await?;
    // This position is only in memory when the process ends.
    let rename = ph_sdk::Action::new("SET_DRIVE_NAME", json!({"name":"unwanted"}));
    client.apply(&drive, rename).await?;
    caught_up(&runner, &client).await?;
    client.apply(&file, goal("second")).await?;
    // The handler runs, and the commit of its position does not come.
    store.commits.store(0, SeqCst);
    while goals.keys.lock().unwrap().last().unwrap().1 != "second" {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    running.task.abort();
    let _ = running.task.await;
    drop(runner);
    store.commits.store(PLENTY, SeqCst);
    let before = std::mem::take(&mut *goals.keys.lock().unwrap());

    let runner = Runner::new(client.reactor().clone(), goals.clone())?;
    // The lease of the first one does not hold this one up.
    runner.catch_up().await?;
    let after = goals.keys.lock().unwrap().clone();
    assert_eq!(after.len(), 1, "{after:?}");
    assert_eq!(before.last(), after.last());
    Ok(())
}

/// A handler can still run in the other process.
#[tokio::test]
async fn a_pass_waits_for_the_lease_of_another_process() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    new_file(&client).await?;
    for shared in [false, true] {
        store.shares.store(shared, SeqCst);
        let goals = Goals::default();
        let runner = Runner::new(client.reactor().clone(), goals.clone())?;
        let other = store.acquire_lease("processor/goals", "other", 60_000);
        let other = other.await?;
        let error = runner.step().await.unwrap_err();
        let error = error.downcast_ref::<StoreError>();
        assert!(error.is_some_and(StoreError::is_conflict), "{error:?}");
        assert!(goals.keys.lock().unwrap().is_empty());
        store.release_lease(&other).await?;
        runner.step().await?;
        runner.rewind(0).await?;
    }
    Ok(())
}

/// Until it has the lease, another server can install a new build or run a
/// command. So a pass knows nothing about its position before that.
#[tokio::test]
async fn a_pass_on_a_shared_store_begins_with_the_lease() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    store.shares.store(true, SeqCst);
    let client = client(store.clone())?;
    // Nobody wants this document, so no handler needs the lease.
    client.create_named(DRIVE, "Drive").await?;
    let other = store.acquire_lease("processor/goals", "other", 60_000);
    let other = other.await?;
    let runner = Runner::new(client.reactor().clone(), Goals::default())?;
    let error = runner.step().await.unwrap_err();
    let error = error.downcast_ref::<StoreError>();
    assert!(error.is_some_and(StoreError::is_conflict), "{error:?}");
    store.release_lease(&other).await?;
    runner.step().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_shared_store_gets_the_lease_back_after_each_pass() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    store.shares.store(true, SeqCst);
    let client = client(store.clone())?;
    let file = new_file(&client).await?;
    for runner in both(&client)? {
        let running = run(&runner);
        client.apply(&file, goal("one")).await?;
        caught_up(&runner, &client).await?;
        let name = format!("processor/{}", runner.name());
        assert_eq!(store.lease(&name).await?, None);
        let position = stored(&store, runner.name()).await?.ordinal;
        assert_eq!(position, store.head().await?);
        running.stop.cancel();
        running.task.await??;
    }
    Ok(())
}

/// As after a crash of the other process, which can give nothing back.
#[tokio::test]
async fn a_running_processor_goes_on_when_the_lease_of_another_process_ends() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let file = new_file(&client).await?;
    for (shared, ahead) in [(false, 0), (true, 0), (false, 86_400_000)] {
        store.shares.store(shared, SeqCst);
        let goals = Goals::default();
        let runner = Runner::new(client.reactor().clone(), goals.clone())?;
        let other = store.acquire_lease("processor/goals", "other", 1000);
        let other = other.await?;
        let end = other.expires_at_ms;
        // The clock of the other process was a day ahead, and then right again.
        let mut wrong = Commit::default();
        wrong.renew(&other, end + ahead);
        store.commit(wrong).await?;
        let running = run(&runner);
        client.apply(&file, goal("waits")).await?;
        while goals.keys.lock().unwrap().is_empty() {
            assert!(!running.task.is_finished(), "the wait is no failure");
            assert_eq!(runner.last_error(), None);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let now = store.now_ms().await?;
        assert!(
            (end..end + 60_000).contains(&now),
            "{now} is not after {end}"
        );
        running.stop.cancel();
        running.task.await??;
    }
    Ok(())
}

#[tokio::test]
async fn a_lease_without_an_answer_does_not_hold_up_its_own_process() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    new_file(&client).await?;
    let runner = Runner::new(client.reactor().clone(), Goals::default())?;
    *store.unanswered.lock().unwrap() = Some("$ph/lease");
    assert!(runner.step().await.is_err());
    assert!(store.lease("processor/goals").await?.is_some());
    runner.step().await?;
    assert_eq!(store.lease("processor/goals").await?, None);
    Ok(())
}

/// After a crash, the next process would wait for the end of such a lease.
#[tokio::test(start_paused = true)]
async fn an_idle_processor_keeps_no_long_lease() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let file = new_file(&client).await?;
    for mut runner in both(&client)? {
        runner.timeout = Duration::from_secs(3600);
        let running = run(&runner);
        client.apply(&file, goal("one")).await?;
        caught_up(&runner, &client).await?;
        let name = format!("processor/{}", runner.name());
        assert_eq!(store.lease(&name).await?, None);
        running.stop.cancel();
        running.task.await??;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_run_that_fails_gives_the_lease_back() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let file = new_file(&client).await?;
    for runner in both(&client)? {
        let name = format!("processor/{}", runner.name());
        let running = run(&runner);
        client.apply(&file, goal("one")).await?;
        caught_up(&runner, &client).await?;
        assert!(store.lease(&name).await?.is_some());
        // No pass can read this, so none begins.
        let mut batch = Commit::default();
        batch.put("processor.checkpoint", runner.name(), json!("damaged"));
        store.commit(batch).await?;
        client.apply(&file, goal("two")).await?;
        assert!(running.task.await?.is_err());
        assert_eq!(store.lease(&name).await?, None);
    }
    Ok(())
}
