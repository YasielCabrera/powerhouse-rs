//! A job that ends the whole program. A run here ends in the middle of its
//! work, as the platform ends an object, and the next one has only the store.
use anyhow::{Context, Result};
use ph_model::{Model, Registry};
use ph_reactor::{
    Action, Creation, DocumentKey, Ending, Job, JobStatus, MemoryStore, Reactor, Restarts,
};
use serde_json::json;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::Notify;

const BAD: &str = "ends the program";
const WAITS: &str = "takes long";

struct Host {
    last: Ending,
    flushes: AtomicUsize,
    current: Arc<Mutex<Option<String>>>,
    /// The last one that was not empty.
    latest: Mutex<Option<String>>,
    /// The program ended, so nothing of it runs again.
    ended: AtomicBool,
    news: Notify,
}
impl Host {
    fn end(&self) {
        self.ended.store(true, SeqCst);
        self.news.notify_one();
    }
    /// A reducer ends the program. Here it has a thread of its own, but on a
    /// host with one thread it runs inside its job.
    fn end_in_reducer(&self) {
        let mut current = self.current.lock().unwrap();
        self.ended.store(true, SeqCst);
        *current = self.latest.lock().unwrap().clone();
        drop(current);
        // The next run reads what this one was busy with.
        self.news.notify_one();
    }
}
#[async_trait::async_trait]
impl Restarts for Host {
    fn last(&self) -> Ending {
        self.last.clone()
    }
    async fn flush(&self) -> Result<()> {
        self.flushes.fetch_add(1, SeqCst);
        Ok(())
    }
    fn runs(&self, work: Option<&str>) {
        let mut current = self.current.lock().unwrap();
        if !self.ended.load(SeqCst) {
            if work.is_some() {
                *self.latest.lock().unwrap() = work.map(str::to_owned);
            }
            *current = work.map(str::to_owned);
        }
    }
}
/// The runs of one server on one store.
#[derive(Clone, Default)]
struct Server {
    store: Arc<MemoryStore>,
    /// The goals that reducers began with, in all runs.
    began: Arc<Mutex<Vec<String>>>,
    /// The work that the last program was busy with.
    current: Arc<Mutex<Option<String>>>,
}
struct Run {
    reactor: Reactor,
    host: Arc<Host>,
}
impl Server {
    fn start(&self, last: Ending) -> Result<Run> {
        let host = Arc::new(Host {
            last,
            flushes: AtomicUsize::new(0),
            current: self.current.clone(),
            latest: Mutex::default(),
            ended: AtomicBool::new(false),
            news: Notify::new(),
        });
        let sprint = ph_examples::sprint()?;
        let (crash, began) = (host.clone(), self.began.clone());
        let mut registry = Registry::new();
        registry.register(Model::new(
            sprint.definition().clone(),
            sprint.version(),
            move |state, action, context| {
                let goal = action["input"]["goal"].as_str().unwrap_or_default();
                began.lock().unwrap().push(goal.to_owned());
                if [BAD, WAITS].contains(&goal) {
                    // Nothing of this program runs again.
                    crash.end_in_reducer();
                    loop {
                        std::thread::park();
                    }
                }
                sprint.reduce(state, action, context)
            },
        )?)?;
        let reactor = Reactor::builder(registry)
            .store(self.store.clone())
            .restarts(host.clone())
            .build()?;
        Ok(Run { reactor, host })
    }
    /// One run of the program: start, and then `work`. The answer is absent if
    /// the program ended in the middle.
    fn run<T>(&self, last: Ending, work: impl AsyncFnOnce(&Run) -> Result<T>) -> Result<Option<T>> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let run = self.start(last)?;
        let answer = runtime.block_on(async {
            tokio::select! {
                answer = async {
                    run.reactor.recover().await?;
                    work(&run).await
                } => answer.map(Some),
                () = run.host.news.notified() => Ok(None),
            }
        });
        runtime.shutdown_background();
        answer
    }
    /// The last program failed.
    fn crash(&self) -> Ending {
        Ending::Crash {
            reason: "the model panicked".into(),
            work: self.current.lock().unwrap().take(),
        }
    }
    fn goals(&self) -> Vec<String> {
        std::mem::take(&mut self.began.lock().unwrap())
    }
}
async fn create(run: &Run) -> Result<DocumentKey> {
    let handle = run.reactor.create(ph_examples::SPRINT, Creation::default());
    Ok(handle.await?.document().await?.key())
}
async fn submit(run: &Run, key: &DocumentKey, goal: &str) -> Result<String> {
    let action = Action::new("SET_GOAL", json!({ "goal": goal }));
    let handle = run.reactor.submit(key, vec![action]).await?;
    Ok(handle.id)
}
async fn job(run: &Run, id: &str) -> Result<Job> {
    let job = run.reactor.job(id).await?;
    job.context("no such job")
}
async fn edit(run: &Run, key: &DocumentKey, goal: &str) -> Result<()> {
    let id = submit(run, key, goal).await?;
    let ended = async {
        while !job(run, &id).await?.status.finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(20), ended).await??;
    assert_ne!(job(run, &id).await?.status, JobStatus::Failed);
    Ok(())
}
/// A job has its result shortly before the reactor notes that it left. A host
/// calls `settled` after each round of its work.
async fn settle(run: &Run) -> Result<()> {
    let settled = async {
        run.reactor.settled().await?;
        while run.reactor.is_careful() {
            tokio::time::sleep(Duration::from_millis(5)).await;
            run.reactor.settled().await?;
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(20), settled).await?
}
/// Two documents, and a job of the first one that ends the program with `goal`.
fn begin(server: &Server, goal: &str) -> Result<(DocumentKey, DocumentKey, String)> {
    let ids = Mutex::new(None);
    let ended = server.run(Ending::Quiet, async |run| {
        let (bad, good) = (create(run).await?, create(run).await?);
        edit(run, &good, "fine").await?;
        let id = submit(run, &bad, goal).await?;
        *ids.lock().unwrap() = Some((bad, good, id));
        std::future::pending::<Result<()>>().await
    })?;
    assert!(ended.is_none());
    server.goals();
    ids.into_inner()?.context("the jobs were not stored")
}

#[test]
fn a_job_that_always_ends_the_program_fails_at_the_fifth_start() -> Result<()> {
    let server = Server::default();
    let (bad, good, id) = begin(&server, BAD)?;
    let mut starts = 1;
    let answer = loop {
        starts += 1;
        assert!(starts <= 5, "it still runs after five starts");
        let answer = server.run(server.crash(), async |run| {
            let job = job(run, &id).await?;
            assert_eq!(job.status, JobStatus::Failed);
            assert_eq!(job.error_name.as_deref(), Some("EXECUTOR_CRASHED"));
            let error = job.error.unwrap_or_default();
            assert!(error.contains("the model panicked"), "{error}");
            let crashes = run.reactor.crashes().context("nothing watches")?;
            assert_eq!(crashes.set_aside.len(), 1);
            let aside = &crashes.set_aside[0];
            assert_eq!((aside.kind.as_str(), &aside.name), ("job", &id));
            assert_eq!(aside.document_id.as_ref(), Some(&bad.document_id));
            assert_eq!(aside.reason, "the model panicked");
            // Both documents take writes again.
            edit(run, &good, "still fine").await?;
            edit(run, &bad, "fine again").await?;
            settle(run).await
        })?;
        if answer.is_some() {
            break starts;
        }
    };
    assert_eq!(answer, 5);
    // The operator can still read why, and nothing counts any more.
    server.run(Ending::Quiet, async |run| {
        let crashes = run.reactor.crashes().context("nothing watches")?;
        assert_eq!((crashes.starts, crashes.careful), (0, false));
        assert_eq!(crashes.set_aside.len(), 1);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn a_host_that_ends_for_another_reason_blames_no_job() -> Result<()> {
    let server = Server::default();
    let (key, _, id) = begin(&server, WAITS)?;
    // A new version, a move or a kill comes each time while the job runs.
    for _ in 0..9 {
        assert!(server.run(Ending::Quiet, async |_| Ok(()))?.is_none());
    }
    // One crash of something else does not change that.
    assert!(server.run(server.crash(), async |_| Ok(()))?.is_none());
    let run = server.start(Ending::Quiet)?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        assert_eq!(job(&run, &id).await?.document_id, key.document_id);
        assert!(!job(&run, &id).await?.status.finished());
        anyhow::Ok(())
    })
}

#[test]
fn a_program_that_ends_without_a_word_is_stopped_later() -> Result<()> {
    let server = Server::default();
    let (_, _, id) = begin(&server, BAD)?;
    let mut starts = 1;
    while server.run(Ending::Quiet, async |_| Ok(()))?.is_none() {
        starts += 1;
        assert!(starts < 20, "it never ends");
    }
    assert_eq!(starts, 12);
    server.run(Ending::Quiet, async |run| {
        let job = job(run, &id).await?;
        assert_eq!(job.error_name.as_deref(), Some("EXECUTOR_CRASHED"));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn the_good_jobs_of_a_careful_start_run_and_each_is_written_down() -> Result<()> {
    let server = Server::default();
    let keys = Mutex::new(vec![]);
    server.run(Ending::Quiet, async |run| {
        let mut all = vec![];
        for _ in 0..3 {
            all.push(create(run).await?);
        }
        run.reactor.pause_queue();
        for key in &all {
            submit(run, key, "waits").await?;
        }
        *keys.lock().unwrap() = all;
        Ok(())
    })?;
    // This start ends before it did anything, and the next one is careful.
    let ended = server.start(Ending::Quiet)?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        ended.reactor.pause_queue();
        ended.reactor.recover().await
    })?;
    server.run(Ending::Quiet, async |run| {
        assert!(run.reactor.is_careful());
        // Once for the count, and once for each job.
        assert_eq!(run.host.flushes.load(SeqCst), 4);
        let all = std::mem::take(&mut *keys.lock().unwrap());
        for key in &all {
            let state = run.reactor.local().require(key).await?.state;
            assert_eq!(state["global"]["goal"], "waits");
        }
        Ok(())
    })?;
    Ok(())
}

/// Run a duty that ends the program.
async fn end_in_duty(run: &Run, name: &str) -> Result<()> {
    let pass = async {
        run.host.end();
        std::future::pending::<()>().await
    };
    run.reactor.watch_duty(name, pass).await
}
#[test]
fn a_duty_that_ends_the_program_is_set_aside() -> Result<()> {
    let server = Server::default();
    for _ in 0..3 {
        let ended = server.run(server.crash(), async |run| {
            assert!(run.reactor.take_set_aside().is_empty());
            end_in_duty(run, "lab/broken").await
        })?;
        assert!(ended.is_none());
    }
    server.run(server.crash(), async |run| {
        assert_eq!(run.reactor.take_set_aside(), ["lab/broken"]);
        assert!(run.reactor.take_set_aside().is_empty());
        let crashes = run.reactor.crashes().context("nothing watches")?;
        let aside = &crashes.set_aside[0];
        assert_eq!(aside.kind, "duty");
        assert_eq!(aside.document_id, None);
        Ok(())
    })?;
    Ok(())
}

/// The first starts of a server that ends each time, until it is careful.
fn careful(server: &Server) -> Result<()> {
    for _ in 0..2 {
        server.run(server.crash(), async |_| Ok(()))?;
    }
    Ok(())
}

#[test]
fn a_job_inside_a_duty_takes_the_blame_alone() -> Result<()> {
    let server = Server::default();
    let key = Mutex::new(None);
    server.run(Ending::Quiet, async |run| {
        *key.lock().unwrap() = Some(create(run).await?);
        Ok(())
    })?;
    let key = key.into_inner()?.context("no document")?;
    careful(&server)?;
    // The duty submits the job and waits for it, so both began.
    let ended = server.run(server.crash(), async |run| {
        let pass = async {
            submit(run, &key, BAD).await?;
            std::future::pending::<Result<()>>().await
        };
        run.reactor.watch_duty("lab/submits", pass).await?
    })?;
    assert!(ended.is_none());
    for _ in 0..5 {
        let crashes = server.run(server.crash(), async |run| {
            run.reactor.crashes().context("nothing watches")
        })?;
        if let Some(crashes) = crashes {
            let kinds: Vec<_> = crashes.set_aside.iter().map(|aside| &aside.kind).collect();
            assert_eq!(kinds, ["job"]);
            return Ok(());
        }
    }
    anyhow::bail!("the job still ends the program")
}

#[test]
fn work_that_waits_is_not_to_blame_for_a_request() -> Result<()> {
    let server = Server::default();
    careful(&server)?;
    for _ in 0..5 {
        let ended = server.run(server.crash(), async |run| {
            assert!(run.reactor.crashes().unwrap().set_aside.is_empty());
            // It asks another server, and meanwhile a request fails.
            let request = async {
                tokio::task::yield_now().await;
                run.host.end();
                std::future::pending::<Result<()>>().await
            };
            let pass = run
                .reactor
                .watch_duty("lab/asks", std::future::pending::<()>());
            tokio::try_join!(pass, request).map(drop)
        })?;
        assert!(ended.is_none());
    }
    Ok(())
}

#[test]
fn a_healthy_start_writes_nothing() -> Result<()> {
    let server = Server::default();
    server.run(Ending::Quiet, async |run| {
        let head = ph_store::Store::get(&*server.store, "runtime.boot", "state").await?;
        assert_eq!((head.revision, head.value), (0, None));
        assert_eq!(run.host.flushes.load(SeqCst), 0);
        Ok(())
    })?;
    Ok(())
}
