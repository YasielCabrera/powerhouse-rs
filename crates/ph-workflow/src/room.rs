//! The memory that the step records of all running runs share. A run says what
//! it has and what its next step can add, and waits while the others leave no
//! room for that. If all of them wait, the one that came first goes on, and its
//! end makes room for the others.
use crate::{Engine, Result};
use ph_extensions::CancellationToken;
use ph_store::Lease;
use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::sync::{Notify, futures::Notified};

/// How often a run that waits looks for a cancellation or an erasure.
const LOOK: Duration = Duration::from_secs(1);

#[derive(Clone, Default)]
pub(crate) struct Room(Arc<Shared>);
#[derive(Default)]
struct Shared {
    shares: Mutex<Shares>,
    freed: Notify,
}
#[derive(Default)]
struct Shares {
    next: u64,
    /// The run that came first is first.
    list: Vec<Holder>,
}
struct Holder {
    id: u64,
    bytes: usize,
    waits: bool,
    /// Whether it had room at any time.
    began: bool,
}
/// What one run has. It gives it back when this is dropped.
pub(crate) struct Share {
    room: Room,
    id: u64,
}
impl Room {
    fn lock(&self) -> MutexGuard<'_, Shares> {
        self.0.shares.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub fn enter(&self) -> Share {
        let mut shares = self.lock();
        let id = shares.next;
        shares.next += 1;
        shares.list.push(Holder {
            id,
            bytes: 0,
            waits: false,
            began: false,
        });
        Share {
            room: self.clone(),
            id,
        }
    }
    #[cfg(test)]
    pub fn taken(&self) -> usize {
        self.lock().list.iter().map(|run| run.bytes).sum()
    }
}
impl Share {
    /// The run has `bytes` and wants `more`. Without room for that it keeps
    /// only what it has, and has to wait.
    fn grow(&self, bytes: usize, more: usize, limit: usize) -> bool {
        let list = &mut self.room.lock().list;
        let Some(at) = list.iter().position(|run| run.id == self.id) else {
            return true;
        };
        let (older, younger) = (&list[..at], &list[at + 1..]);
        let others = older.iter().chain(younger).map(|run| run.bytes);
        let others = others.fold(0, usize::saturating_add);
        let wanted = bytes.saturating_add(more);
        // A run that did not begin lets the older ones go first, or a large one
        // could wait as long as small ones come.
        let began = list[at].began;
        let yields = !began && older.iter().any(|run| run.waits);
        let stuck = older.is_empty() && younger.iter().all(|run| run.waits);
        let fits = stuck || (!yields && others.saturating_add(wanted) <= limit);
        let now = Holder {
            id: self.id,
            bytes: if fits { wanted } else { bytes },
            waits: !fits,
            began: began || fits,
        };
        let begins = now.waits && !list[at].waits;
        let before = std::mem::replace(&mut list[at], now).bytes;
        // The first one can go on now, if nobody else can.
        if list[at].bytes < before || (begins && list.iter().all(|run| run.waits)) {
            self.room.0.freed.notify_waiters();
        }
        fits
    }
    fn freed(&self) -> Notified<'_> {
        self.room.0.freed.notified()
    }
}
impl Drop for Share {
    fn drop(&mut self) {
        self.room.lock().list.retain(|run| run.id != self.id);
        self.room.0.freed.notify_waiters();
    }
}
impl Engine {
    /// Wait until the run can have `more`. False when it must not go on:
    /// the server stops, somebody cancelled the run, or its deadline passed. An
    /// error if the run was erased.
    pub(crate) async fn make_room(
        &self,
        run: &str,
        share: &Share,
        (bytes, more): (usize, usize),
        deadline: Option<u64>,
        lease: &mut Lease,
        stop: &CancellationToken,
    ) -> Result<bool> {
        loop {
            if share.grow(bytes, more, self.limits.record_bytes) {
                return Ok(true);
            }
            if stop.is_cancelled() || self.cancelled(run).await? {
                return Ok(false);
            }
            self.state(run).await?;
            let now = self.store.now_ms().await?;
            if deadline.is_some_and(|deadline| now >= deadline) {
                return Ok(false);
            }
            self.renew(lease).await?;
            let look = LOOK.min(Duration::from_millis(self.limits.lease_ms / 3));
            let mut pause = std::pin::pin!(ph_rt::time::sleep(look));
            // Others free some memory often. That needs no look at the store.
            loop {
                let mut freed = std::pin::pin!(share.freed());
                // It must hear of a run that ends after this try.
                freed.as_mut().enable();
                if share.grow(bytes, more, self.limits.record_bytes) {
                    return Ok(true);
                }
                tokio::select! {
                    () = freed => {}
                    () = stop.cancelled() => break,
                    () = &mut pause => break,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Action, Builder, CORE, Call, Effect, Failure, Limits, Outcome, Run, Status, Value,
        Workflow, async_trait, json,
    };
    use anyhow::{Context, ensure};
    use ph_store::{MemoryStore, Store};
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use tokio::{sync::Semaphore, task::JoinHandle, time::Instant};

    const OUTPUT: usize = 20_000;

    /// Returns a long text, or waits until the test lets it end.
    #[derive(Clone)]
    struct Work {
        room: Arc<Mutex<Option<Room>>>,
        most: Arc<AtomicUsize>,
        gate: Arc<Semaphore>,
    }
    #[async_trait]
    impl Action for Work {
        fn effect(&self) -> Effect {
            Effect::Idempotent
        }
        async fn execute(&self, call: Call<'_>) -> std::result::Result<Outcome, Failure> {
            if let Some(room) = &*self.room.lock().unwrap() {
                self.most.fetch_max(room.taken(), SeqCst);
            }
            if call.input["hold"] == true {
                let pass = self.gate.acquire().await;
                pass.map_err(|error| Failure::new("Closed", error.to_string()))?
                    .forget();
            }
            Ok(Outcome::next(json!("x".repeat(OUTPUT))))
        }
    }
    struct Bench {
        store: Arc<dyn Store>,
        work: Work,
    }
    impl Bench {
        fn new() -> Self {
            Self {
                store: Arc::new(MemoryStore::default()),
                work: Work {
                    room: Default::default(),
                    most: Default::default(),
                    gate: Arc::new(Semaphore::new(0)),
                },
            }
        }
        /// `loop` works once for each number of the payload. `hold` works, waits
        /// at the gate and works again.
        fn engine(&self, record_bytes: usize, journal_bytes: usize) -> Result<Engine> {
            let step = |id: &str, piece: &str, action: &str, config: Value| json!({"id":id,"key":id,"pieceName":piece,"pieceVersion":"1","actionName":action,"config":config});
            let edge = |from: &str, port: &str, to: &str| json!({"id":format!("{from}-{to}"),"from":from,"to":to,"port":port});
            let flow = |id: &str, steps: Value, edges: Value| -> Result<Workflow> {
                Ok(serde_json::from_value(json!({"id":id,"definition":{
                    "trigger":{"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"manual"},
                    "steps":steps,"edges":edges}}))?)
            };
            let work = |id| step(id, "example", "work", json!({}));
            let items = json!({"items":"{{trigger.payload}}"});
            let looping = flow(
                "loop",
                json!([step("each", CORE, "loop", items), work("work")]),
                json!([edge("start", "next", "each"), edge("each", "each", "work")]),
            )?;
            let holding = flow(
                "hold",
                json!([
                    work("first"),
                    step("gate", "example", "work", json!({"hold":true})),
                    work("last")
                ]),
                json!([
                    edge("start", "next", "first"),
                    edge("first", "next", "gate"),
                    edge("gate", "next", "last")
                ]),
            )?;
            let engine = Builder::new(self.store.clone())
                .limits(Limits {
                    record_bytes,
                    journal_bytes,
                    output_bytes: OUTPUT + 1000,
                    ..Limits::default()
                })
                .action("example", "1", "work", self.work.clone())?
                .workflow(looping)?
                .workflow(holding)?
                .build()?;
            *self.work.room.lock().unwrap() = Some(engine.room.clone());
            Ok(engine)
        }
    }
    type Driven = JoinHandle<Result<Status>>;
    async fn start(
        engine: &Engine,
        flow: &str,
        delivery: &str,
        payload: Value,
    ) -> Result<(String, CancellationToken, Driven)> {
        let id = engine.fire(flow, delivery, payload).await?.id;
        let (stop, task) = drive(engine, &id);
        Ok((id, stop, task))
    }
    fn drive(engine: &Engine, id: &str) -> (CancellationToken, Driven) {
        let stop = CancellationToken::new();
        let (engine, id, ends) = (engine.clone(), id.to_owned(), stop.clone());
        let task = tokio::spawn(async move { engine.drive_until(&id, &ends).await });
        (stop, task)
    }
    /// Wait until so many runs wait for room.
    async fn waiting(engine: &Engine, count: usize) -> Result<()> {
        let limit = Instant::now() + Duration::from_secs(12);
        loop {
            let list = &engine.room;
            let waits = list.lock().list.iter().filter(|run| run.waits).count();
            if waits == count {
                return Ok(());
            }
            ensure!(Instant::now() < limit, "{waits} runs wait for room");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    fn outputs(run: &Run) -> usize {
        let long = |step: &&crate::StepRecord| step.output.as_str().map(str::len) == Some(OUTPUT);
        run.steps.iter().filter(long).count()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn many_loops_with_large_outputs_stay_below_the_limit() -> Result<()> {
        const RUNS: usize = 16;
        const ITEMS: usize = 8;
        // Not enough for a step of each run at once, and a fifth of all outputs.
        const LIMIT: usize = RUNS * ITEMS * OUTPUT / 5;
        let bench = Bench::new();
        let engine = bench.engine(LIMIT, usize::MAX)?;
        let items = json!((0..ITEMS).collect::<Vec<_>>());
        let mut runs = vec![];
        for n in 0..RUNS {
            runs.push(start(&engine, "loop", &n.to_string(), items.clone()).await?);
        }
        for (id, _, task) in runs {
            assert_eq!(task.await??, Status::Succeeded);
            // The history has all that the memory did not keep.
            assert_eq!(outputs(&engine.get(&id).await?), ITEMS);
        }
        let most = bench.work.most.load(SeqCst);
        assert!((OUTPUT..=LIMIT).contains(&most), "{most} of {LIMIT}");
        assert_eq!(engine.room.taken(), 0);
        Ok(())
    }
    #[tokio::test]
    async fn one_run_alone_reaches_its_own_limit() -> Result<()> {
        let engine = Bench::new().engine(1, 5 * OUTPUT)?;
        let items = json!((0..20).collect::<Vec<_>>());
        let run = engine.run("loop", "one", items).await?;
        assert_eq!(run.status, Status::Failed);
        assert_eq!(outputs(&run), 5);
        let error = run.steps[0].error.as_deref().context("error")?;
        assert!(error.contains("journalBytes"), "{error}");
        Ok(())
    }
    #[tokio::test]
    async fn a_run_waits_for_room_until_another_ends_or_it_has_to_end() -> Result<()> {
        let bench = Bench::new();
        let engine = bench.engine(2 * OUTPUT, usize::MAX)?;
        let (_, _, first) = start(&engine, "hold", "first", Value::Null).await?;
        let taken = async || {
            while engine.room.taken() <= OUTPUT {
                tokio::task::yield_now().await
            }
        };
        tokio::time::timeout(Duration::from_secs(12), taken()).await?;

        let (stopped, stop, stops) = start(&engine, "hold", "stopped", Value::Null).await?;
        let (cancelled, _, cancels) = start(&engine, "hold", "cancelled", Value::Null).await?;
        let (erased, _, erases) = start(&engine, "hold", "erased", Value::Null).await?;
        let (_, _, last) = start(&engine, "hold", "last", Value::Null).await?;
        waiting(&engine, 4).await?;
        stop.cancel();
        assert_eq!(stops.await??, Status::Running);
        engine.cancel(&cancelled).await?;
        assert_eq!(cancels.await??, Status::Cancelled);
        assert!(engine.get(&cancelled).await?.steps.is_empty());
        let row = engine.store.get(crate::journal::RUNS, &erased).await?;
        let job = crate::history::Listed::decode(row.value.context("run")?, row.revision)?;
        let mut batch = ph_store::Commit::default();
        Engine::remove_run(&mut batch, &job)?;
        engine.store.commit(batch).await?;
        assert!(erases.await?.is_err());

        assert!(!first.is_finished() && !last.is_finished());
        bench.work.gate.add_permits(3);
        assert_eq!(first.await??, Status::Succeeded);
        assert_eq!(last.await??, Status::Succeeded);
        assert_eq!(drive(&engine, &stopped).1.await??, Status::Succeeded);
        Ok(())
    }
    #[tokio::test]
    async fn a_run_waits_for_room_to_read_its_history() -> Result<()> {
        let bench = Bench::new();
        let engine = bench.engine(usize::MAX, usize::MAX)?;
        let mut ids = vec![];
        for name in ["goes on", "is cancelled"] {
            ids.push(stopped(&bench, &engine, name).await?);
        }
        let before = engine.get(&ids[1]).await?;

        let engine = bench.engine(2 * OUTPUT, usize::MAX)?;
        let (_, _, first) = start(&engine, "hold", "first", Value::Null).await?;
        let taken = async || {
            while engine.room.taken() <= OUTPUT {
                tokio::task::yield_now().await
            }
        };
        tokio::time::timeout(Duration::from_secs(12), taken()).await?;
        let (_, goes_on) = drive(&engine, &ids[0]);
        let (_, cancels) = drive(&engine, &ids[1]);
        waiting(&engine, 2).await?;
        engine.cancel(&ids[1]).await?;
        assert_eq!(cancels.await??, Status::Cancelled);
        // Its end did not read them, and the history still has them.
        let after = engine.get(&ids[1]).await?;
        assert_eq!(json!(after.steps), json!(before.steps));
        assert_eq!(outputs(&after), 2);

        bench.work.gate.add_permits(1);
        assert_eq!(first.await??, Status::Succeeded);
        assert_eq!(goes_on.await??, Status::Succeeded);
        assert_eq!(outputs(&engine.get(&ids[0]).await?), 3);
        Ok(())
    }
    /// A run of `hold` whose server stopped at the gate.
    async fn stopped(bench: &Bench, engine: &Engine, name: &str) -> Result<String> {
        let (id, stop, task) = start(engine, "hold", name, Value::Null).await?;
        while engine.recorded_bytes(&id).await? < OUTPUT {
            tokio::task::yield_now().await;
        }
        stop.cancel();
        bench.work.gate.add_permits(1);
        assert_eq!(task.await??, Status::Running);
        Ok(id)
    }
    /// An earlier version had a run and all of its steps in one row.
    #[tokio::test]
    async fn a_run_of_an_earlier_version_keeps_its_outputs() -> Result<()> {
        let bench = Bench::new();
        let engine = bench.engine(usize::MAX, usize::MAX)?;
        let id = stopped(&bench, &engine, "old").await?;
        let store = &bench.store;
        let steps = store.scan("workflow.steps", "", None, 10).await?;
        let steps: Vec<_> = steps.into_iter().map(|row| row.value).collect();
        assert_eq!(steps.len(), 2);
        let progress = store.get("workflow.progress", &id).await?;
        let mut fields = progress.value.context("progress")?;
        let fields = fields.as_object_mut().context("progress")?;
        fields.remove("kept");
        fields.remove("sealed");
        let row = store.get(crate::journal::RUNS, &id).await?;
        let mut row = row.value.context("run")?;
        row["run"]["steps"] = json!(steps);
        row["run"]["waitpoints"] = json!([]);
        row.as_object_mut().context("run")?.append(fields);
        let mut batch = ph_store::Commit::default();
        batch.put(crate::journal::RUNS, &id, row);
        for name in ["workflow.definitions", "workflow.scheduler"] {
            for row in store.scan(name, "", None, 10).await? {
                batch.put(name, row.key, row.value);
            }
        }
        // That version had no other rows of a run.
        let bench = Bench::new();
        bench.store.commit(batch).await?;
        bench.work.gate.add_permits(1);

        let engine = bench.engine(usize::MAX, usize::MAX)?;
        assert_eq!(engine.drive(&id).await?.status, Status::Succeeded);
        assert_eq!(outputs(&engine.get(&id).await?), 3);
        Ok(())
    }
    /// Also while the run waits to read its history.
    #[tokio::test]
    async fn the_deadline_of_a_run_ends_its_wait_for_room() -> Result<()> {
        let bench = Bench::new();
        let engine = bench.engine(usize::MAX, usize::MAX)?;
        let id = stopped(&bench, &engine, "late").await?;
        let row = bench.store.get(crate::journal::RUNS, &id).await?;
        let mut row = row.value.context("run")?;
        row["run"]["deadline"] = json!(1);
        let mut batch = ph_store::Commit::default();
        batch.put(crate::journal::RUNS, &id, row);
        bench.store.commit(batch).await?;

        let engine = bench.engine(2 * OUTPUT, usize::MAX)?;
        let (_, _, first) = start(&engine, "hold", "first", Value::Null).await?;
        let taken = async || {
            while engine.room.taken() <= OUTPUT {
                tokio::task::yield_now().await
            }
        };
        tokio::time::timeout(Duration::from_secs(12), taken()).await?;
        let (_, late) = drive(&engine, &id);
        let late = tokio::time::timeout(Duration::from_secs(12), late).await;
        assert_eq!(late.context("it still waits")???, Status::Cancelled);
        let run = engine.get(&id).await?;
        assert_eq!(run.error_name.as_deref(), Some("RunDeadlineExceeded"));
        assert_eq!(outputs(&run), 2);
        bench.work.gate.add_permits(1);
        assert_eq!(first.await??, Status::Succeeded);
        Ok(())
    }
    #[tokio::test]
    async fn the_payload_of_a_run_needs_room_too() -> Result<()> {
        let bench = Bench::new();
        let engine = bench.engine(usize::MAX, usize::MAX)?;
        let payload = json!("x".repeat(10 * OUTPUT));
        let (id, _, task) = start(&engine, "hold", "large", payload).await?;
        while engine.recorded_bytes(&id).await? < OUTPUT {
            tokio::task::yield_now().await;
        }
        bench.work.gate.add_permits(1);
        assert_eq!(task.await??, Status::Succeeded);
        let most = bench.work.most.load(SeqCst);
        assert!(most > 10 * OUTPUT, "{most}");
        Ok(())
    }
    /// The older one waits to read its history, so it has nothing yet.
    #[tokio::test]
    async fn a_new_run_does_not_pass_an_older_one_that_waits() -> Result<()> {
        let bench = Bench::new();
        let engine = bench.engine(usize::MAX, usize::MAX)?;
        let older = stopped(&bench, &engine, "older").await?;

        // Enough for the first one and the new one, but not for the older one.
        let engine = bench.engine(7 * OUTPUT / 2, usize::MAX)?;
        let (_, _, first) = start(&engine, "hold", "first", Value::Null).await?;
        let taken = async || {
            while engine.room.taken() <= 2 * OUTPUT {
                tokio::task::yield_now().await
            }
        };
        tokio::time::timeout(Duration::from_secs(12), taken()).await?;
        let (_, older) = drive(&engine, &older);
        waiting(&engine, 1).await?;
        let (id, _, new) = start(&engine, "hold", "new", Value::Null).await?;
        waiting(&engine, 2).await?;
        assert!(engine.get(&id).await?.steps.is_empty());
        bench.work.gate.add_permits(2);
        for task in [first, older, new] {
            assert_eq!(task.await??, Status::Succeeded);
        }
        Ok(())
    }
}
