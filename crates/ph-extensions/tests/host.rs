//! Packages on a host that has no processes, and that calls the work itself.
use anyhow::{Context, Result, bail, ensure};
use ph_api::{ApiBuilder, Events, Host, Identity, RequestContext, SubscriptionPlace};
use ph_extensions::{
    Background, ByteStream, CallScope, CancellationToken, Code, Duties, HttpReply, NodeGraph,
    NodeOptions, NodeTask, PackageEntry, PackageHost, Passes, Supervisor, Value, async_trait, json,
};
use ph_rt::duty::{Budget, Duty, Next};
use ph_sdk::{Client, Reactor};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex, Semaphore},
    task::JoinHandle,
};

/// Code that is a part of the test.
#[derive(Default)]
struct Isolates {
    started: AtomicUsize,
    closed: AtomicUsize,
    ticks: AtomicUsize,
    /// The ticks that may end.
    release: Option<Semaphore>,
}
struct Isolate(Arc<Isolates>, Value);
struct InProcess(Arc<Isolates>);

#[async_trait]
impl PackageHost for InProcess {
    async fn start(
        &self,
        entry: &PackageEntry,
        _: &NodeOptions,
        _: Option<&Host>,
    ) -> Result<Arc<dyn Code>> {
        // A platform loads the code before it can run it.
        tokio::task::yield_now().await;
        self.0.started.fetch_add(1, SeqCst);
        let description = match entry.kind() {
            "subgraph" => json!({"name":"notes","fields":["Query.title"],
                "sdl":"type Query { title(id: String!): String! }"}),
            "job" => json!({"name":"notes/clean"}),
            kind => bail!("no code for a {kind}"),
        };
        Ok(Arc::new(Isolate(self.0.clone(), description)))
    }
}
#[async_trait]
impl Code for Isolate {
    fn description(&self) -> &Value {
        &self.1
    }
    async fn call(&self, request: Value, scope: CallScope<'_>, _: Duration) -> Result<Value> {
        match request["method"].as_str() {
            Some("resolve") => {
                let services = scope.services(&request);
                ensure!(services.access()?["caller"].is_object());
                let mut args = json!({"id": request["field"]["arguments"]["id"]});
                let found = services.serve(None, "get", &mut args).await?;
                Ok(found["header"]["name"].clone())
            }
            Some("tick") => {
                if let Some(release) = &self.0.release {
                    release.acquire().await?.forget();
                }
                self.0.ticks.fetch_add(1, SeqCst);
                Ok(Value::Null)
            }
            method => bail!("unexpected request {method:?}"),
        }
    }
    async fn http(
        &self,
        _: Value,
        _: RequestContext,
        _: bool,
        _: Option<ByteStream>,
    ) -> Result<HttpReply> {
        bail!("this package has no route")
    }
    async fn subscribe(&self, _: Value, _: RequestContext, _: SubscriptionPlace) -> Result<Events> {
        bail!("this package has no subscription")
    }
    async fn close(&self) -> Result<()> {
        self.0.closed.fetch_add(1, SeqCst);
        Ok(())
    }
}
fn entry(isolates: &Arc<Isolates>, kind: &str) -> PackageEntry {
    let options = json!({"intervalMs": 60_000});
    PackageEntry::trusted("notes", kind, kind, options).on(Arc::new(InProcess(isolates.clone())))
}

#[tokio::test]
async fn a_subgraph_runs_without_a_process_and_reads_with_the_rights_of_its_caller() -> Result<()> {
    let isolates = Arc::new(Isolates::default());
    let graph = NodeGraph::open(entry(&isolates, "subgraph"), NodeOptions::default()).await?;
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let client = Client::new(reactor.clone());
    let note = client.create_named(ph_examples::SPRINT, "First").await?;
    let api = ApiBuilder::new(Host::open(reactor))
        .graph(graph.clone())?
        .build()?;
    let query = format!(r#"{{title(id:"{}")}}"#, note.key().document_id);
    let answer = api.execute("notes", Identity::default(), query).await?;
    assert_eq!(answer.errors.len(), 0, "{:?}", answer.errors);
    assert_eq!(answer.data.into_json()?, json!({"title":"First"}));
    graph.close().await?;
    assert_eq!(isolates.started.load(SeqCst), 1);
    assert_eq!(isolates.closed.load(SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn a_host_learns_about_the_work_of_a_package_that_comes_and_goes() -> Result<()> {
    let isolates = Arc::new(Isolates::default());
    let passes = Passes::default();
    let mut news = passes.changes().listen();
    let mut tasks = Supervisor::on(Background::Host(passes.clone()));
    assert_eq!(passes.duties().len(), 0);

    tasks.start(NodeTask::open(entry(&isolates, "job"), NodeOptions::default()).await?)?;
    assert!(news.has_changed()?);
    news.mark_unchanged();
    let [duty] = <[Arc<dyn Duty>; 1]>::try_from(passes.duties())
        .ok()
        .context("one duty")?;
    assert_eq!(duty.name(), "notes/clean");
    // Nothing runs until the host calls it.
    assert_eq!(isolates.ticks.load(SeqCst), 0);
    let next = duty.pass(&Budget::new(10, 10)).await?;
    assert!(matches!(next, Next::At(_)), "{next:?}");
    // The job is not due yet.
    duty.pass(&Budget::new(10, 10)).await?;
    let status = &tasks.status()["notes/clean"];
    assert_eq!((status.running, status.attempts), (true, 1));

    tasks.remove("notes/clean", Duration::from_secs(5)).await?;
    assert!(news.has_changed()?);
    assert_eq!(passes.duties().len(), 0);
    assert_eq!(isolates.closed.load(SeqCst), 1);
    // The host can still have it for a moment.
    assert_eq!(duty.pass(&Budget::new(10, 10)).await?, Next::Change(None));
    duty.close().await?;
    assert_eq!(isolates.ticks.load(SeqCst), 1);
    assert_eq!(isolates.closed.load(SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn the_end_of_a_package_waits_for_its_pass() -> Result<()> {
    let isolates = Arc::new(Isolates {
        release: Some(Semaphore::new(0)),
        ..Default::default()
    });
    let passes = Passes::default();
    let mut tasks = Supervisor::on(Background::Host(passes.clone()));
    tasks.start(NodeTask::open(entry(&isolates, "job"), NodeOptions::default()).await?)?;
    let duty = passes.duties().pop().context("one duty")?;
    let stop = CancellationToken::new();
    let budget = Budget::new(10, 10).stopped_by(stop.clone());
    let pass = tokio::spawn(async move { duty.pass(&budget).await });
    while !tasks.status()["notes/clean"].running {
        tokio::task::yield_now().await;
    }
    let removed = tokio::spawn(async move {
        let limit = Duration::from_secs(20);
        tasks.remove("notes/clean", limit).await
    });
    while !passes.duties().is_empty() {
        tokio::task::yield_now().await;
    }
    assert_eq!(isolates.closed.load(SeqCst), 0);
    isolates.release.as_ref().context("a gate")?.add_permits(1);
    pass.await??;
    removed.await??;
    assert_eq!(isolates.closed.load(SeqCst), 1);
    // The host itself did not stop.
    assert!(!stop.is_cancelled());
    Ok(())
}

/// Work that goes on after its pass, like the run of a workflow.
#[derive(Default)]
struct Runs {
    run: Mutex<Option<JoinHandle<()>>>,
    idle: AtomicBool,
}
#[ph_rt::async_trait]
impl Duty for Runs {
    fn name(&self) -> &str {
        "runs"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let stop = budget.stop().clone();
        let run = tokio::spawn(async move { stop.cancelled().await });
        *self.run.lock().await = Some(run);
        Ok(Next::Change(None))
    }
    fn idle(&self) {
        self.idle.store(true, SeqCst);
    }
    async fn close(&self) -> Result<()> {
        if let Some(run) = self.run.lock().await.take() {
            run.await?;
        }
        Ok(())
    }
}
#[tokio::test]
async fn the_end_stops_work_that_goes_on_after_its_pass() -> Result<()> {
    let passes = Passes::default();
    let mut tasks = Supervisor::on(Background::Host(passes.clone()));
    let runs = Arc::new(Runs::default());
    let duties = vec![runs.clone() as _];
    tasks.start(Duties::new("runs", &Default::default(), duties))?;
    let duty = passes.duties().pop().context("one duty")?;
    duty.pass(&Budget::new(10, 10)).await?;
    // It hears of a pause of the host too.
    assert!(!runs.idle.load(SeqCst));
    duty.idle();
    assert!(runs.idle.load(SeqCst));
    tasks.stop(Duration::from_secs(20)).await
}

#[tokio::test]
async fn a_pass_that_takes_too_long_does_nothing_after_the_removal() -> Result<()> {
    let isolates = Arc::new(Isolates {
        release: Some(Semaphore::new(0)),
        ..Default::default()
    });
    let passes = Passes::default();
    let mut tasks = Supervisor::on(Background::Host(passes.clone()));
    tasks.start(NodeTask::open(entry(&isolates, "job"), NodeOptions::default()).await?)?;
    let duty = passes.duties().pop().context("one duty")?;
    let pass = tokio::spawn(async move { duty.pass(&Budget::new(10, 10)).await });
    while !tasks.status()["notes/clean"].running {
        tokio::task::yield_now().await;
    }
    let removed = tasks.remove("notes/clean", Duration::from_millis(50)).await;
    assert!(removed.is_err());
    // The code would now go on, and it does not.
    isolates.release.as_ref().context("a gate")?.add_permits(1);
    assert_eq!(pass.await??, Next::Change(None));
    assert_eq!(isolates.ticks.load(SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn held_work_begins_only_after_the_release() -> Result<()> {
    let isolates = Arc::new(Isolates::default());
    let open = || NodeTask::open(entry(&isolates, "job"), NodeOptions::default());
    let limit = Duration::from_secs(20);
    let passes = Passes::default();
    let news = passes.changes().listen();
    let mut tasks = Supervisor::on(Background::Host(passes.clone())).held();
    tasks.start(open().await?)?;
    assert_eq!((passes.duties().len(), news.has_changed()?), (0, false));
    tasks.release();
    assert_eq!((passes.duties().len(), news.has_changed()?), (1, true));
    tasks.stop(limit).await?;

    let mut tasks = Supervisor::default().held();
    tasks.start(open().await?)?;
    while !tasks.status()["notes/clean"].running {
        tokio::task::yield_now().await;
    }
    assert_eq!(isolates.ticks.load(SeqCst), 0);
    tasks.release();
    while isolates.ticks.load(SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    tasks.stop(limit).await
}
