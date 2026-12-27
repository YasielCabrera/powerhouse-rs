use super::*;
use ph_runtime::{Config, Runtime};
use std::sync::atomic::AtomicU64;

/// Counts to five in its place.
struct Count {
    name: &'static str,
    steps: Arc<AtomicU64>,
    /// Called with the place, and how many steps were there before.
    fault: fn(u64, u64) -> Result<()>,
}
fn away() -> Result<()> {
    Err(StoreError::Backend("the database is away".into()).into())
}
#[async_trait]
impl Kind for Count {
    fn name(&self) -> &'static str {
        self.name
    }
    async fn step(&self, work: &mut Work, _: &Budget) -> Result<Step> {
        let place: u64 = read(&work.place)?;
        let steps = self.steps.fetch_add(1, SeqCst);
        (self.fault)(place, steps)?;
        work.place = json!(place + 1);
        work.documents = place + 1;
        work.report = json!({"counted": place + 1});
        Ok(if place + 1 == 5 {
            Step::Done
        } else {
            Step::NOW
        })
    }
}
struct Test {
    runtime: Runtime,
    steps: Arc<AtomicU64>,
}
impl Test {
    async fn new() -> Result<Self> {
        let config = Config {
            memory: true,
            ..Config::default()
        };
        Ok(Self {
            runtime: Runtime::open(config).await?,
            steps: Arc::default(),
        })
    }
    /// A server that begins with this store.
    fn start(&self) -> Service {
        let kind = |name, fault| {
            let steps = self.steps.clone();
            Box::new(Count { name, steps, fault }) as Box<dyn Kind>
        };
        let kinds = vec![
            kind("count", |_, _| Ok(())),
            kind("stumble", |place, _| {
                anyhow::ensure!(place != 2, "no number {place}");
                Ok(())
            }),
            kind("panic", |place, _| {
                assert_ne!(place, 2);
                Ok(())
            }),
            kind("wait", |_, steps| if steps < 3 { away() } else { Ok(()) }),
            kind("away", |_, _| away()),
        ];
        Service::new(self.runtime.reactor().clone(), kinds, vec![])
    }
}
async fn pass(service: &Service) -> Result<Next> {
    service.pass(&Budget::unlimited()).await
}
async fn finish(service: &Service) -> Result<Value> {
    while matches!(pass(service).await?, Next::Now) {}
    service.current().await
}

#[tokio::test]
async fn a_run_goes_on_at_its_place_after_a_restart() -> Result<()> {
    let test = Test::new().await?;
    let first = test.start();
    assert_eq!(first.current().await?, Value::Null);
    let run = first.start("count").await?;
    assert_eq!(run["state"], "running");
    // A second call joins the run.
    assert_eq!(first.start("count").await?["id"], run["id"]);
    pass(&first).await?;
    pass(&first).await?;

    let second = test.start();
    let seen = second.current().await?;
    assert_eq!((&seen["id"], &seen["documents"]), (&run["id"], &json!(2)));
    let done = finish(&second).await?;
    assert_eq!(done["id"], run["id"]);
    assert_eq!(finished(&done)?, json!({"counted": 5}));
    // No step ran twice.
    assert_eq!(test.steps.load(SeqCst), 5);
    // The last run is still there, and a new one begins at the start.
    assert_eq!(test.start().current().await?, done);
    let again = second.start("count").await?;
    assert_ne!(again["id"], run["id"]);
    assert_eq!(again["documents"], 0);
    Ok(())
}

#[tokio::test]
async fn a_step_that_ends_the_server_each_time_stops_the_run() -> Result<()> {
    let test = Test::new().await?;
    let run = test.start().start("count").await?;
    for _ in 0..TRIES {
        // The process ends after the record of the try, before that of the step.
        let server = test.start();
        let (revision, stored) = server.load().await?;
        let mut stored = stored.context("no run")?;
        stored.tries += 1;
        server.save(revision, &stored).await?;
    }
    let ended = finish(&test.start()).await?;
    assert_eq!(ended["id"], run["id"]);
    assert_eq!(ended["state"], "failed");
    let error = finished(&ended).unwrap_err().to_string();
    assert!(error.contains("5 times in a row"), "{error}");
    assert_eq!(test.steps.load(SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn only_one_kind_runs_and_the_operator_can_stop_it() -> Result<()> {
    let test = Test::new().await?;
    let service = test.start();
    assert_eq!(service.cancel().await?, Value::Null);
    let error = service.start("unknown").await.unwrap_err().to_string();
    assert!(error.contains("count, stumble, panic"), "{error}");
    service.start("count").await?;
    pass(&service).await?;
    let error = service.start("stumble").await.unwrap_err().to_string();
    assert!(error.contains("the server does count now"), "{error}");

    let stopped = service.cancel().await?;
    assert_eq!(stopped["state"], "cancelled");
    assert_eq!(stopped["report"], json!({"counted": 1}));
    assert_eq!(finish(&service).await?, stopped);
    assert_eq!(test.steps.load(SeqCst), 1);
    assert!(finished(&stopped).is_err());

    service.start("stumble").await?;
    let failed = finish(&service).await?;
    assert_eq!(failed["state"], "failed");
    assert_eq!(failed["error"], "no number 2");
    Ok(())
}

#[tokio::test]
async fn a_server_without_work_does_not_read_the_store_again() -> Result<()> {
    let test = Test::new().await?;
    let service = test.start();
    // The first look after a start, and then only news.
    assert!(matches!(pass(&service).await?, Next::Change(None)));
    assert!(service.0.idle.load(SeqCst));
    service.start("count").await?;
    service.woken().await;
    assert_eq!(finish(&service).await?["state"], "done");
    assert!(matches!(pass(&service).await?, Next::Change(None)));
    Ok(())
}

#[tokio::test]
async fn a_step_that_panics_each_time_stops_the_run() -> Result<()> {
    let test = Test::new().await?;
    let service = test.start();
    service.start("panic").await?;
    // The supervisor begins again in the same process.
    let mut panics = 0;
    let ended = loop {
        let work = std::panic::AssertUnwindSafe(finish(&service));
        match futures::FutureExt::catch_unwind(work).await {
            Ok(ended) => break ended?,
            Err(_) => panics += 1,
        }
    };
    assert_eq!(ended["state"], "failed");
    assert_eq!(ended["documents"], 2);
    assert_eq!(panics, TRIES + 1);
    // The next run is not to blame.
    service.start("count").await?;
    assert_eq!(finish(&service).await?["state"], "done");
    Ok(())
}

#[tokio::test]
async fn a_run_waits_for_a_database_that_is_away() -> Result<()> {
    let test = Test::new().await?;
    let service = test.start();
    service.start("wait").await?;
    for _ in 0..3 {
        assert!(matches!(pass(&service).await?, Next::At(_)));
    }
    assert_eq!(service.current().await?["state"], "running");
    assert_eq!(finish(&service).await?["report"], json!({"counted": 5}));

    service.start("away").await?;
    for _ in 0..TRIES {
        assert!(matches!(pass(&service).await?, Next::At(_)));
    }
    let ended = finish(&service).await?;
    assert_eq!(ended["state"], "failed");
    let error = finished(&ended).unwrap_err().to_string();
    assert!(error.contains("the database is away"), "{error}");
    Ok(())
}

#[tokio::test]
async fn a_run_goes_on_after_its_record_could_not_be_read() -> Result<()> {
    let test = Test::new().await?;
    let service = test.start();
    service.start("count").await?;
    let store = test.runtime.reactor().store();
    let record = store.get(NAMESPACE, KEY).await?.value.context("no run")?;
    let put = async |value: Value| {
        let mut batch = Commit::default();
        batch.put(NAMESPACE, KEY, value);
        store.commit(batch).await.map(drop)
    };
    put(json!("no run")).await?;
    for _ in 0..2 {
        assert!(pass(&service).await.is_err());
    }
    put(record).await?;
    assert_eq!(finish(&service).await?["state"], "done");
    Ok(())
}

const LAYOUT: (&str, &str) = ("runtime.layout", "store");
async fn put(service: &Service, value: Value) -> Result<()> {
    let mut batch = Commit::default();
    batch.put(LAYOUT.0, LAYOUT.1, value);
    let store = service.0.reactor.store();
    Ok(store.commit(batch).await.map(drop)?)
}
fn layout(slow: &[&str], mixed: bool) -> Value {
    json!({"reads": 6, "program": "9.0.0", "slow": slow, "mixed": mixed})
}

/// Records of an earlier server can need each of the slow changes, also those
/// that were complete.
#[tokio::test]
async fn all_slow_changes_begin_again_after_an_earlier_server_wrote() -> Result<()> {
    let test = Test::new().await?;
    let kind = |name| {
        let steps = test.steps.clone();
        let fault = |_, _| Ok(());
        Arc::new(Count { name, steps, fault }) as Arc<dyn Kind>
    };
    let reactor = test.runtime.reactor().clone();
    let service = Service::new(reactor, vec![], vec![kind("one"), kind("two")]);
    put(&service, layout(&["one", "two"], false)).await?;
    // The first change is complete now, and the second one is in its middle.
    for _ in 0..8 {
        assert_eq!(pass(&service).await?, Next::Now);
    }
    let run = service.current().await?;
    assert_eq!(
        (&run["kind"], &run["state"]),
        (&json!("two"), &json!("running"))
    );
    put(&service, layout(&["two"], true)).await?;
    finish(&service).await?;
    assert_eq!(test.steps.load(SeqCst), 20);
    let (_, left) = Layout::read(service.0.reactor.store().as_ref()).await?;
    let left = left.context("no form")?;
    assert!(left.slow.is_empty() && !left.mixed);
    Ok(())
}

#[tokio::test]
async fn an_earlier_server_leaves_the_slow_change_of_a_later_one() -> Result<()> {
    let test = Test::new().await?;
    let service = test.start();
    put(&service, layout(&["later"], false)).await?;
    service.save(0, &Run::new("later")).await?;
    assert_ne!(pass(&service).await?, Next::Now);
    assert_eq!(service.current().await?["state"], "running");
    // No later server is there for this one.
    put(&service, layout(&[], false)).await?;
    pass(&service).await?;
    assert_eq!(service.current().await?["state"], "failed");
    Ok(())
}

#[tokio::test]
async fn a_slow_change_waits_until_the_store_answers() -> Result<()> {
    let test = Test::new().await?;
    let service = test.start();
    put(&service, json!("no form")).await?;
    for _ in 0..2 {
        assert!(pass(&service).await.is_err());
    }
    put(&service, layout(&[], false)).await?;
    assert_ne!(pass(&service).await?, Next::Now);
    Ok(())
}
