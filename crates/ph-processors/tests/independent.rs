//! The processors of one factory do not wait for each other.
use crate::every::{FILE, client, delete, goal};
use crate::watched::Watched;
use ph_processors::{
    CancellationToken, Commit, Delivery, DriveFactory, FactoryHost, GuestEnded, Priority,
    Processor, RecordStatus, Result, Runner, Value, async_trait, json,
};
use ph_rt::duty::{Budget, Duty, Next};
use ph_sdk::{Client, DocumentKey, reactor::MemoryStore, system_models::DRIVE};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Mutex as Turn, watch},
    task::JoinHandle,
    time::{Instant, sleep},
};

/// How long each delivery takes.
const WORK: Duration = Duration::from_millis(10);
/// How long a handler that hangs still runs after its deadline.
const END: Duration = Duration::from_millis(750);

/// What the processor of a drive does with a delivery, if it does not take it.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    Hangs,
    Throws,
    Crashes,
    /// It works, but only after `State::open`.
    Waits,
    /// It works, but takes so much longer.
    Slow(Duration),
}
#[derive(Default)]
struct State {
    faults: Mutex<BTreeMap<String, Fault>>,
    /// The operations that the processor of each drive took, in their order.
    got: Mutex<BTreeMap<String, Vec<u64>>>,
    /// The drives with a delivery that runs, and the most of them at once.
    running: Mutex<BTreeSet<String>>,
    most: Mutex<usize>,
    begun: Mutex<usize>,
    /// How often the guest ended.
    crashes: watch::Sender<usize>,
    open: watch::Sender<bool>,
    /// The drives share one processor object, which does one thing at a time.
    one_object: bool,
    /// Each drive still has a name of its own for that object.
    own_names: bool,
    /// The name in the delivery that the object works for, and when that ends if
    /// nobody waits for it any more.
    engaged: Mutex<Option<(String, Option<Instant>)>>,
    /// The deliveries that came, and those that met a busy object.
    asked: Mutex<usize>,
    refused: Mutex<usize>,
    /// Every delivery needs the only session of a database.
    one_session: bool,
    session: Turn<()>,
    places: Option<usize>,
}
struct Guest(Arc<State>, DriveFactory);
#[async_trait]
impl Processor for Guest {
    fn name(&self) -> &str {
        "guest"
    }
    fn initial(&self) -> Value {
        self.1.initial()
    }
    async fn process(&self, _: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
        unreachable!("a factory delivers per drive")
    }
    fn factory(&self) -> Result<Option<Box<dyn FactoryHost + '_>>> {
        Ok(Some(Box::new(Host(self))))
    }
}
struct Host<'a>(&'a Guest);
/// A delivery that runs until it ends or nobody waits for it any more.
struct Running<'a>(&'a State, String);
impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.running.lock().unwrap().remove(&self.1);
        let faults = self.0.faults.lock().unwrap();
        let hangs = faults.get(&self.1) == Some(&Fault::Hangs);
        let mut engaged = self.0.engaged.lock().unwrap();
        *engaged = engaged.take().filter(|_| hangs);
        if let Some((_, end)) = &mut *engaged {
            *end = Some(Instant::now() + END);
        }
    }
}
#[async_trait]
impl FactoryHost for Host<'_> {
    fn factory(&self) -> &DriveFactory {
        &self.0.1
    }
    fn describe(&self) -> Result<Value> {
        Ok(json!({}))
    }
    fn places(&self) -> usize {
        self.0.0.places.unwrap_or(4)
    }
    async fn answers(&self) -> bool {
        !self.0.0.one_session
    }
    async fn request(&self, payload: Value, _: Duration) -> Result<Value> {
        let state = &*self.0.0;
        match payload["method"].as_str() {
            Some("openDrive") => {
                let object = match state.one_object && !state.own_names {
                    true => json!("the object"),
                    false => payload["drive"]["id"].clone(),
                };
                let record = json!({"slot":"0","clearable":true,"shares":["0"],"object":object});
                return Ok(json!({"records":[record]}));
            }
            Some("deliver") => {}
            _ => return Ok(json!({})),
        }
        let drive = payload["drive"]["id"].as_str().unwrap().to_owned();
        let mut crashes = state.crashes.subscribe();
        *state.asked.lock().unwrap() += 1;
        let _running = {
            if state.one_object {
                let mut engaged = state.engaged.lock().unwrap();
                let works = |end: &Option<Instant>| end.is_none_or(|end| Instant::now() < end);
                if let Some((name, _)) = engaged.as_ref().filter(|(_, end)| works(end)) {
                    *state.refused.lock().unwrap() += 1;
                    return Ok(json!({"error":"it still works","busy":name}));
                }
                let name = payload["object"].as_str();
                *engaged = name.map(|name| (name.to_owned(), None));
            }
            let mut running = state.running.lock().unwrap();
            assert!(running.insert(drive.clone()), "two calls of one processor");
            let mut most = state.most.lock().unwrap();
            *most = running.len().max(*most);
            *state.begun.lock().unwrap() += 1;
            Running(state, drive.clone())
        };
        let fault = state.faults.lock().unwrap().get(&drive).copied();
        let work = async {
            let _session = match state.one_session {
                true => Some(state.session.lock().await),
                false => None,
            };
            sleep(WORK).await;
            match fault {
                Some(Fault::Hangs) => std::future::pending().await,
                Some(Fault::Crashes) => state.crashes.send_modify(|count| *count += 1),
                Some(Fault::Waits) => {
                    let mut open = state.open.subscribe();
                    open.wait_for(|open| *open).await.unwrap();
                }
                Some(Fault::Slow(time)) => sleep(time).await,
                Some(Fault::Throws) | None => {}
            }
        };
        tokio::select! {
            biased;
            _ = crashes.changed() => {
                return Err(GuestEnded("the guest ended".into()).into());
            }
            () = work => {}
        }
        match fault {
            Some(Fault::Throws) => return Ok(json!({"error":"it is broken"})),
            Some(Fault::Crashes) => return Err(GuestEnded("the guest ended".into()).into()),
            _ => {}
        }
        let rows = payload["rows"].as_array().unwrap().iter();
        let rows = rows.map(|row| row["context"]["ordinal"].as_u64().unwrap());
        let mut got = state.got.lock().unwrap();
        got.entry(drive).or_default().extend(rows);
        Ok(json!({}))
    }
}
impl State {
    fn set(&self, drive: &DocumentKey, fault: Option<Fault>) {
        let mut faults = self.faults.lock().unwrap();
        faults.remove(&drive.document_id);
        faults.extend(fault.map(|fault| (drive.document_id.clone(), fault)));
    }
    fn got(&self, drive: &DocumentKey) -> Vec<u64> {
        let got = self.got.lock().unwrap();
        got.get(&drive.document_id).cloned().unwrap_or_default()
    }
}
fn runner(client: &Client, state: &Arc<State>) -> Result<Runner> {
    let guest = Guest(state.clone(), DriveFactory::new(&Value::Null)?);
    Runner::new(client.reactor().clone(), guest)
}
async fn drives(client: &Client, count: usize) -> Result<Vec<DocumentKey>> {
    let mut drives = Vec::new();
    for n in 0..count {
        drives.push(
            client
                .create_named(DRIVE, &format!("Drive {n}"))
                .await?
                .key(),
        );
    }
    Ok(drives)
}
fn run(runner: &Runner) -> (CancellationToken, JoinHandle<Result<()>>) {
    let stop = CancellationToken::new();
    let task = tokio::spawn({
        let (runner, stop) = (runner.clone(), stop.clone());
        async move { runner.run(stop).await }
    });
    (stop, task)
}
/// Wait on the clock of the test, which stands still while anything works.
async fn within(limit: u64, done: impl Fn() -> bool) {
    let wait = async {
        while !done() {
            sleep(WORK).await;
        }
    };
    let limit = Duration::from_secs(limit);
    tokio::time::timeout(limit, wait).await.expect("too late");
}
async fn record(runner: &Runner, drive: &DocumentKey) -> Result<RecordStatus> {
    let records = runner.records().await?;
    let mut own = records.into_iter();
    let own = own.find(|record| record.drive_id == drive.document_id);
    Ok(own.expect("a processor of this drive"))
}
async fn parked(runner: &Runner, drive: &DocumentKey) -> Result<RecordStatus> {
    for _ in 0..10_000 {
        let record = record(runner, drive).await?;
        if record.error.is_some() {
            return Ok(record);
        }
        sleep(WORK).await;
    }
    anyhow::bail!("the processor of {} did not stop", drive.document_id)
}

#[tokio::test(start_paused = true)]
async fn a_processor_that_never_answers_holds_up_no_other_drive() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let drives = drives(&client, 2).await?;
    let file = client.create_named(FILE, "File").await?.key();
    let state = Arc::<State>::default();
    let runner = runner(&client, &state)?;
    runner.catch_up().await?;
    let store = client.reactor().store();
    let before = store.head().await?;
    let (stop, task) = run(&runner);

    state.set(&drives[0], Some(Fault::Hangs));
    // The deadline of the first one is only after 20 seconds.
    for n in 0..3 {
        client.apply(&file, goal(n)).await?;
        let head = store.head().await?;
        within(2, || state.got(&drives[1]).last() == Some(&head)).await;
    }
    assert_eq!(state.got(&drives[0]).last(), Some(&before));
    assert_eq!(record(&runner, &drives[0]).await?.ordinal, before);
    let head = store.head().await?;
    // Whoever waits for all processors also waits for this one.
    assert!(!runner.wait_through(head, Duration::from_secs(1)).await?);

    let record = parked(&runner, &drives[0]).await?;
    assert!(record.error.unwrap().contains("deadline"));
    assert_eq!(record.ordinal, before);
    assert!(runner.wait_through(head, Duration::from_secs(1)).await?);
    state.set(&drives[0], None);
    runner.retry(&record.processor_id).await?;
    within(5, || state.got(&drives[0]).last() == Some(&head)).await;
    assert_eq!(state.got(&drives[0]), state.got(&drives[1]));
    stop.cancel();
    task.await?
}

#[tokio::test(start_paused = true)]
async fn each_processor_keeps_its_order_and_its_position() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    // More than can work at once.
    let drives = drives(&client, 9).await?;
    let file = client.create_named(FILE, "File").await?.key();
    let state = Arc::<State>::default();
    let runner = runner(&client, &state)?;
    let (stop, task) = run(&runner);
    let store = client.reactor().store();
    let faults = [Fault::Hangs, Fault::Throws, Fault::Hangs, Fault::Throws];
    let mut places = Vec::new();
    for (n, fault) in faults.into_iter().enumerate() {
        let head = store.head().await?;
        let healthy = &drives[n..];
        within(60, || {
            healthy.iter().all(|d| state.got(d).last() == Some(&head))
        })
        .await;
        places.push(head);
        state.set(&drives[n], Some(fault));
        client.apply(&file, goal(n)).await?;
    }
    for (drive, place) in drives.iter().zip(places) {
        assert_eq!(parked(&runner, drive).await?.ordinal, place);
        assert_eq!(state.got(drive).last(), Some(&place));
        state.set(drive, None);
    }
    runner.retry(runner.name()).await?;
    let head = store.head().await?;
    let all: Vec<_> = (1..=head).collect();
    within(60, || drives.iter().all(|drive| state.got(drive) == all)).await;
    let most = *state.most.lock().unwrap();
    assert!((2..=4).contains(&most), "{most} at once");
    for drive in &drives {
        assert!(record(&runner, drive).await?.error.is_none());
    }
    stop.cancel();
    task.await?
}

/// Those that are up to date share each page.
#[tokio::test(start_paused = true)]
async fn an_edit_costs_the_same_reads_with_many_drives() -> Result<()> {
    let mut reads = Vec::new();
    for count in [1, 40] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let client = client(store.clone())?;
        let drives = drives(&client, count).await?;
        let file = client.create_named(FILE, "File").await?.key();
        let state = Arc::<State>::default();
        let runner = runner(&client, &state)?;
        runner.catch_up().await?;
        client.apply(&file, goal("one")).await?;
        let head = client.reactor().store().head().await?;
        store.take_reads();
        while runner.pass(&Budget::unlimited()).await? == Next::Now {}
        reads.push(store.take_reads());
        assert!(drives.iter().all(|d| state.got(d).last() == Some(&head)));
    }
    assert_eq!(reads[0], reads[1]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_stop_waits_for_the_processors_that_run() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let drives = drives(&client, 3).await?;
    let file = client.create_named(FILE, "File").await?.key();
    let state = Arc::<State>::default();
    let first = runner(&client, &state)?;
    first.catch_up().await?;
    for drive in &drives[..2] {
        state.set(drive, Some(Fault::Waits));
    }
    let (stop, task) = run(&first);
    client.apply(&file, goal("one")).await?;
    let head = client.reactor().store().head().await?;
    within(2, || state.got(&drives[2]).last() == Some(&head)).await;
    stop.cancel();
    client.apply(&file, goal("two")).await?;
    let begun = *state.begun.lock().unwrap();
    sleep(Duration::from_secs(2)).await;
    assert!(!task.is_finished());
    state.open.send_replace(true);
    task.await??;
    assert_eq!(*state.begun.lock().unwrap(), begun);
    for drive in &drives {
        assert_eq!(state.got(drive).last(), Some(&head));
        assert_eq!(record(&first, drive).await?.ordinal, head);
    }
    // The next process goes on behind what each of them has.
    runner(&client, &state)?.catch_up().await?;
    let all: Vec<_> = (1..=head + 1).collect();
    assert!(drives.iter().all(|drive| state.got(drive) == all));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn only_the_processor_that_ends_the_guest_stops() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let drives = drives(&client, 4).await?;
    let file = client.create_named(FILE, "File").await?.key();
    let state = Arc::<State>::default();
    let runner = runner(&client, &state)?;
    runner.catch_up().await?;
    let before = client.reactor().store().head().await?;
    state.set(&drives[1], Some(Fault::Crashes));
    client.apply(&file, goal("one")).await?;
    runner.catch_up().await?;
    // Once together with the others, and once alone.
    assert_eq!(*state.crashes.borrow(), 2);
    for (n, drive) in drives.iter().enumerate() {
        let record = record(&runner, drive).await?;
        assert_eq!(record.error.is_some(), n == 1);
        assert_eq!(record.ordinal, before + u64::from(n != 1));
        let all: Vec<_> = (1..=record.ordinal).collect();
        assert_eq!(state.got(drive), all);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn drives_with_one_processor_object_take_turns() -> Result<()> {
    for own_names in [false, true] {
        let client = client(Arc::new(MemoryStore::default()))?;
        let drives = drives(&client, 40).await?;
        let file = client.create_named(FILE, "File").await?.key();
        let state = Arc::new(State {
            one_object: true,
            own_names,
            ..Default::default()
        });
        let runner = runner(&client, &state)?;
        runner.catch_up().await?;
        // Each drive learns the name of the object once.
        let refused = std::mem::take(&mut *state.refused.lock().unwrap());
        assert!(refused < if own_names { drives.len() } else { 1 });
        *state.asked.lock().unwrap() = 0;
        client.apply(&file, goal("one")).await?;
        runner.catch_up().await?;
        assert_eq!(*state.asked.lock().unwrap(), drives.len());
        assert_eq!(*state.refused.lock().unwrap(), 0);
        let head = client.reactor().store().head().await?;
        let all: Vec<_> = (1..=head).collect();
        for drive in &drives {
            assert_eq!(state.got(drive), all);
            assert!(record(&runner, drive).await?.error.is_none());
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_object_that_hangs_stops_only_one_of_its_drives() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let mut drives = drives(&client, 2).await?;
    // The one that hangs is first.
    drives.sort_by(|a, b| a.document_id.cmp(&b.document_id));
    let file = client.create_named(FILE, "File").await?.key();
    let state = Arc::new(State {
        one_object: true,
        ..Default::default()
    });
    let runner = runner(&client, &state)?;
    runner.catch_up().await?;
    state.set(&drives[0], Some(Fault::Hangs));
    client.apply(&file, goal("one")).await?;
    let head = client.reactor().store().head().await?;
    let (stop, task) = run(&runner);
    parked(&runner, &drives[0]).await?;
    within(5, || state.got(&drives[1]).last() == Some(&head)).await;
    // It came while the handler of the other drive still ran.
    assert_eq!(*state.refused.lock().unwrap(), 1);
    assert!(record(&runner, &drives[1]).await?.error.is_none());
    stop.cancel();
    task.await?
}

#[tokio::test(start_paused = true)]
async fn slow_processors_take_turns() -> Result<()> {
    for places in [4, 2, 1] {
        let client = client(Arc::new(MemoryStore::default()))?;
        let drives = drives(&client, 5).await?;
        let file = client.create_named(FILE, "File").await?.key();
        let state = Arc::new(State {
            places: Some(places),
            ..Default::default()
        });
        runner(&client, &state)?.catch_up().await?;
        for drive in &drives {
            state.set(drive, Some(Fault::Slow(Duration::from_secs(3))));
        }
        let counts = || -> Vec<_> { drives.iter().map(|d| state.got(d).len()).collect() };
        // The second process does not know which of them are slow.
        for process in 1..=2 {
            let (stop, task) = run(&runner(&client, &state)?);
            let before = counts();
            for n in 0..40 {
                client.apply(&file, goal(n)).await?;
                sleep(Duration::from_secs(1)).await;
            }
            let after = counts();
            let moved = before.iter().zip(&after).all(|(old, new)| new > old);
            assert!(
                moved,
                "{before:?} and {after:?} with {places} places in process {process}"
            );
            stop.cancel();
            task.await??;
        }
        assert!(*state.most.lock().unwrap() <= places);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_new_drive_gets_its_history_beside_a_slow_one() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let mut drives = drives(&client, 1).await?;
    let file = client.create_named(FILE, "File").await?.key();
    let state = Arc::new(State {
        places: Some(2),
        ..Default::default()
    });
    let priority = Priority::default();
    let runner = runner(&client, &state)?.controlled_by(priority.clone());
    runner.catch_up().await?;
    state.set(&drives[0], Some(Fault::Slow(Duration::from_secs(3))));
    let (stop, task) = run(&runner);
    // While nobody can replay, the slow one does not leave its place empty.
    for (level, moves) in [(0, false), (4, true)] {
        priority.set("fixed", Some(level))?;
        let before = state.got(&drives[0]).len();
        for n in 0..15 {
            client.apply(&file, goal(n)).await?;
            sleep(Duration::from_secs(1)).await;
            if drives.len() == 1 {
                drives.push(client.create_named(DRIVE, "New").await?.key());
            }
        }
        assert!(state.got(&drives[0]).len() > before);
        assert_eq!(!state.got(&drives[1]).is_empty(), moves);
    }
    let all: Vec<_> = (1..=client.reactor().store().head().await?).collect();
    within(60, || drives.iter().all(|drive| state.got(drive) == all)).await;
    stop.cancel();
    task.await?
}

#[tokio::test(start_paused = true)]
async fn an_edit_does_not_wait_for_a_replay_without_a_place() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let log = client.reactor().store();
    let mut drives = drives(&client, 4).await?;
    let file = client.create_named(FILE, "File").await?.key();
    let state = Arc::<State>::default();
    let runner = runner(&client, &state)?;
    runner.catch_up().await?;
    for drive in &drives[..3] {
        state.set(drive, Some(Fault::Waits));
    }
    let (stop, task) = run(&runner);
    client.apply(&file, goal("one")).await?;
    let head = log.head().await?;
    within(2, || state.got(&drives[3]).last() == Some(&head)).await;
    // It begins with the whole history, and only the last place is free.
    drives.push(client.create_named(DRIVE, "New").await?.key());
    for n in 0..3 {
        client.apply(&file, goal(n)).await?;
        let head = log.head().await?;
        within(1, || state.got(&drives[3]).last() == Some(&head)).await;
    }
    store.take_reads();
    sleep(Duration::from_secs(5)).await;
    let reads = store.take_reads();
    assert!(reads < 100, "{reads} reads without news");
    assert!(state.got(&drives[4]).is_empty());
    state.open.send_replace(true);
    let all: Vec<_> = (1..=log.head().await?).collect();
    within(5, || drives.iter().all(|drive| state.got(drive) == all)).await;
    stop.cancel();
    task.await?
}

#[tokio::test(start_paused = true)]
async fn a_wait_for_the_only_session_stops_no_processor() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let drives = drives(&client, 4).await?;
    let file = client.create_named(FILE, "File").await?.key();
    let state = Arc::new(State {
        one_session: true,
        ..Default::default()
    });
    let runner = runner(&client, &state)?;
    runner.catch_up().await?;
    // Four operations have 80 seconds, and the last drive waits for longer.
    for (n, drive) in drives.iter().enumerate() {
        state.set(drive, Some(Fault::Slow(Duration::from_secs(25))));
        client.apply(&file, goal(n)).await?;
    }
    let store = client.reactor().store();
    let (stop, task) = run(&runner);
    let all: Vec<_> = (1..=store.head().await?).collect();
    within(600, || drives.iter().all(|drive| state.got(drive) == all)).await;
    for drive in &drives {
        assert!(record(&runner, drive).await?.error.is_none());
        state.set(drive, None);
    }
    // One that never gives the session back is found.
    state.set(&drives[0], Some(Fault::Hangs));
    client.apply(&file, goal("last")).await?;
    let head = store.head().await?;
    parked(&runner, &drives[0]).await?;
    let others = &drives[1..];
    within(60, || {
        others.iter().all(|d| state.got(d).last() == Some(&head))
    })
    .await;
    for drive in others {
        assert!(record(&runner, drive).await?.error.is_none());
    }
    stop.cancel();
    task.await?
}

/// One processor works until `State::open`, and the other one is done.
async fn one_works(
    client: &Client,
    state: &Arc<State>,
    runner: &Runner,
    drives: &[DocumentKey],
) -> Result<(u64, DocumentKey)> {
    let file = client.create_named(FILE, "File").await?.key();
    runner.catch_up().await?;
    state.set(&drives[0], Some(Fault::Waits));
    client.apply(&file, goal("one")).await?;
    let head = client.reactor().store().head().await?;
    Ok((head, file))
}
/// Wait until the stored positions of these drives are here.
async fn stored(runner: &Runner, drives: &[DocumentKey], ordinal: u64) -> Result<()> {
    for drive in drives {
        for n in 0.. {
            if record(runner, drive).await?.ordinal == ordinal {
                break;
            }
            assert!(n < 10_000, "too late");
            sleep(WORK).await;
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_lost_lease_loses_no_operation() -> Result<()> {
    // The renewal of the lease comes after 10 seconds.
    for wait in [0, 12].map(Duration::from_secs) {
        let client = client(Arc::new(MemoryStore::default()))?;
        let drives = drives(&client, 2).await?;
        let state = Arc::<State>::default();
        let runner = runner(&client, &state)?;
        let (head, _) = one_works(&client, &state, &runner, &drives).await?;
        let stop = CancellationToken::new();
        let task = tokio::spawn({
            let (runner, stop) = (runner.clone(), stop.clone());
            async move {
                // As a server does it, which starts the work again after an error.
                while !stop.is_cancelled() {
                    let _ = runner.run(stop.clone()).await;
                    sleep(WORK).await;
                }
            }
        });
        stored(&runner, &drives[1..], head).await?;
        let store = client.reactor().store();
        let lease = store.lease("processor/guest").await?;
        store.release_lease(&lease.expect("a call is open")).await?;
        let other = store.acquire_lease("processor/guest", "other", 600_000);
        let other = other.await?;
        sleep(wait).await;
        state.open.send_replace(true);
        sleep(Duration::from_secs(5)).await;
        assert_eq!(state.got(&drives[0]).last(), Some(&head));
        // Without the lease, the answer does not count.
        assert_eq!(record(&runner, &drives[0]).await?.ordinal, head - 1);
        store.release_lease(&other).await?;
        stored(&runner, &drives, head).await?;
        let all: Vec<_> = (1..=head).collect();
        for drive in &drives {
            let mut got = state.got(drive);
            got.dedup();
            assert_eq!(got, all);
        }
        stop.cancel();
        task.await?;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_purge_during_a_call_comes_after_it() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let drives = drives(&client, 2).await?;
    let state = Arc::<State>::default();
    let runner = runner(&client, &state)?;
    let (head, file) = one_works(&client, &state, &runner, &drives).await?;
    let (stop, task) = run(&runner);
    within(2, || state.got(&drives[1]).last() == Some(&head)).await;
    // Only a deleted document can be purged.
    delete(&client, &file).await?;
    let deleted = client.reactor().store().head().await?;
    within(2, || state.got(&drives[1]).last() == Some(&deleted)).await;
    client.reactor().purge(&file.document_id).await?;
    within(2, || state.got(&drives[1]).last() > Some(&deleted)).await;
    let quick = state.got(&drives[1]);
    let purge = quick[quick.len() - 1];
    let all: Vec<_> = (1..=deleted).chain([purge]).collect();
    assert_eq!(quick, all);
    // The other call is still open, so its drive has neither of them.
    let before: Vec<_> = (1..head).collect();
    assert_eq!(state.got(&drives[0]), before);
    state.open.send_replace(true);
    // The purge follows the call. It took the deletion out of the log.
    let all: Vec<_> = (1..=head).chain([purge]).collect();
    within(5, || state.got(&drives[0]).last() == Some(&purge)).await;
    assert_eq!(state.got(&drives[0]), all);
    stop.cancel();
    task.await?
}

#[tokio::test(start_paused = true)]
async fn a_rewind_waits_for_the_processors_that_run() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let drives = drives(&client, 2).await?;
    let state = Arc::<State>::default();
    let runner = runner(&client, &state)?;
    let (head, file) = one_works(&client, &state, &runner, &drives).await?;
    let (stop, task) = run(&runner);
    within(2, || state.got(&drives[1]).last() == Some(&head)).await;
    let rewind = tokio::spawn({
        let runner = runner.clone();
        async move { runner.rewind(0).await }
    });
    sleep(WORK).await;
    // Nothing else begins before the rewind.
    client.apply(&file, goal("two")).await?;
    sleep(Duration::from_secs(1)).await;
    assert!(!rewind.is_finished());
    assert_eq!(state.got(&drives[1]).last(), Some(&head));
    state.open.send_replace(true);
    rewind.await??;
    let twice: Vec<_> = (1..=head).chain(1..=head + 1).collect();
    within(5, || drives.iter().all(|drive| state.got(drive) == twice)).await;
    stop.cancel();
    task.await?
}
