//! Several instances with `node.instances` "many" share one PostgreSQL.
use crate::outage;
use crate::pooler;
use crate::support;
use anyhow::{Result, ensure};
use futures::future::{join_all, try_join_all};
use outage::Outage;
use ph_reactor::{Event, JobStatus};
use ph_rt::duty::{self, Budget, CancellationToken, Duty, Next};
use ph_runtime::{AppKey, Builder, Config, IdentityStore, Instances, Runtime};
use ph_sdk::{Action, Admission};
use ph_store::{Commit, Store};
use ph_store_pg::{PgStore, PoolLimits, Source};
use pooler::Pooler;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};
use support::Cluster;
use tokio::time::{sleep, timeout};

const LIMIT: Duration = Duration::from_secs(60);
const DUTIES: &str = "runtime.duties";

fn config(folder: &Path, instances: Instances) -> Result<Config> {
    AppKey::open_or_create(folder.join("app-key.der"))?;
    let mut config = Config::at(folder);
    config.identity_store = IdentityStore::Store;
    config.instances = instances;
    Ok(config)
}
async fn store(url: &str) -> Result<Arc<dyn Store>> {
    Ok(Arc::new(connect(url).await?))
}
async fn connect(url: &str) -> Result<PgStore> {
    let limits = PoolLimits {
        max_connections: 6,
        acquire_timeout: Duration::from_secs(20),
    };
    Ok(Source::parse(url)?.open(limits).await?)
}
async fn open(folder: &Path, url: &str) -> Result<Runtime> {
    let builder = Builder::new(config(folder, Instances::Many)?);
    builder.store(store(url).await?).open().await
}
async fn until<F: Future<Output = Result<bool>>>(what: &str, mut done: impl FnMut() -> F) {
    let wait = async {
        while !done().await.unwrap() {
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(LIMIT, wait).await.expect(what);
}

/// Adds one to a number in the store in each pass, and notices company.
struct Count {
    store: Arc<dyn Store>,
    /// Shared by the instances of this test.
    inside: Arc<AtomicUsize>,
    passes: AtomicUsize,
    together: Arc<AtomicBool>,
}
#[ph_rt::async_trait]
impl Duty for Count {
    fn name(&self) -> &str {
        "test/count"
    }
    async fn pass(&self, _: &Budget) -> Result<Next> {
        if self.inside.fetch_add(1, SeqCst) > 0 {
            self.together.store(true, SeqCst);
        }
        sleep(Duration::from_millis(5)).await;
        self.inside.fetch_sub(1, SeqCst);
        let count = self.store.get("test", "count").await?;
        let mut batch = Commit::default();
        let next = count.value.and_then(|n| n.as_u64()).unwrap_or(0) + 1;
        batch.put("test", "count", json!(next));
        self.store.commit(batch).await?;
        self.passes.fetch_add(1, SeqCst);
        Ok(Next::after(Duration::from_millis(5)))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn three_instances_start_at_once_and_write_the_same_documents() -> Result<()> {
    let (pg, dir) = (Cluster::start(), tempfile::tempdir()?);
    let url = pg.url();
    // Nobody created the tables, the identity or the profile before.
    let nodes = try_join_all((0..3).map(|_| open(dir.path(), &url))).await?;
    let sprint = nodes[0].client.create_named(ph_examples::SPRINT, "Release");
    let key = sprint.await?.key();

    let edits = nodes.iter().enumerate().map(async |(n, node)| {
        for i in 0..20 {
            let edit = Action::new("SET_GOAL", json!({"goal": format!("{n}-{i}")}));
            let reactor = node.reactor();
            let job = reactor.submit(&key, vec![edit]).await?;
            let read = job.document().await?;
            // Every instance reads at least its own write.
            assert!(read.revisions["global"] as usize > i);
        }
        anyhow::Ok(())
    });
    timeout(LIMIT, try_join_all(edits)).await??;
    let documents = join_all(
        nodes
            .iter()
            .map(async |node| node.client.read().require(&key).await),
    );
    let documents: Vec<_> = documents.await.into_iter().collect::<Result<_>>()?;
    assert_eq!(documents[0].revisions["global"], 60);
    assert_eq!(documents[0], documents[1]);
    assert_eq!(documents[0], documents[2]);
    let rows = nodes[0].store().feed(0, 1000).await?;
    let goals: Vec<_> = rows
        .iter()
        .filter_map(|row| row.payload["operation"]["action"]["input"]["goal"].as_str())
        .collect();
    assert_eq!(goals.len(), 60);
    assert_eq!(goals.iter().collect::<BTreeSet<_>>().len(), 60);
    for node in nodes {
        timeout(LIMIT, node.close()).await??;
    }
    // Nobody holds the store any more.
    let one = Builder::new(config(dir.path(), Instances::One)?);
    let one = one.store(store(&url).await?).open().await?;
    assert_eq!(one.client.read().require(&key).await?, documents[0]);
    one.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn a_server_for_itself_and_a_group_exclude_each_other() -> Result<()> {
    let (pg, dir) = (Cluster::start(), tempfile::tempdir()?);
    let url = pg.url();
    let one = async || -> Result<Runtime> {
        let mut config = config(dir.path(), Instances::One)?;
        config.lease_ms = 5000;
        Builder::new(config).store(store(&url).await?).open().await
    };
    let alone = one().await?;
    let error = open(dir.path(), &url).await.err().unwrap();
    assert!(error.is::<ph_runtime::StoreInUse>(), "{error:#}");
    alone.close().await?;

    let first = open(dir.path(), &url).await?;
    let second = open(dir.path(), &url).await?;
    let error = one().await.err().unwrap();
    assert!(error.to_string().contains("node.instances"), "{error:#}");
    // One that stays keeps the store for the group.
    first.close().await?;
    let error = one().await.err().unwrap();
    assert!(error.is::<ph_runtime::StoreInUse>(), "{error:#}");
    second.close().await?;
    one().await?.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn a_duty_runs_in_one_instance_until_that_one_ends() -> Result<()> {
    let (pg, dir) = (Cluster::start(), tempfile::tempdir()?);
    let url = pg.url();
    let mut nodes = try_join_all((0..3).map(|_| open(dir.path(), &url))).await?;
    let (inside, together) = (Arc::default(), Arc::new(AtomicBool::new(false)));
    let mut running: Vec<_> = nodes
        .iter()
        .map(|node| {
            let count = Arc::new(Count {
                store: node.store().clone(),
                inside: Arc::clone(&inside),
                passes: AtomicUsize::new(0),
                together: together.clone(),
            });
            let (duty, stop) = (count.clone(), CancellationToken::new());
            let (changes, end) = (node.reactor().growth().clone(), stop.clone());
            let task = tokio::spawn(async move { duty::run(&*duty, &changes, &end).await });
            (count, stop, task)
        })
        .collect();
    let look = store(&url).await?;
    while !nodes.is_empty() {
        until("the duty runs somewhere", async || {
            Ok(running
                .iter()
                .any(|(count, _, _)| count.passes.load(SeqCst) > 3))
        })
        .await;
        let at = running
            .iter()
            .position(|(count, _, _)| count.passes.load(SeqCst) > 3);
        let at = at.unwrap();
        let record = look.get(DUTIES, "test/count").await?.value.unwrap();
        let leases = look.leases("runtime/instance/").await?;
        assert_eq!(leases.len(), nodes.len());
        assert!(leases.iter().any(|lease| record["instance"] == lease.name));
        for (n, (count, _, _)) in running.iter().enumerate() {
            assert_eq!(count.passes.load(SeqCst) > 0, n == at);
        }
        let (_, stop, task) = running.remove(at);
        stop.cancel();
        task.await??;
        let node = nodes.remove(at);
        node.close().await?;
    }
    assert!(!together.load(SeqCst));
    assert!(look.get(DUTIES, "test/count").await?.value.is_none());
    Ok(())
}

/// The computer of an instance loses the database, and gets it back when
/// another instance has all of its work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn an_instance_that_was_away_changes_nothing_of_a_duty_it_lost() -> Result<()> {
    let (pg, dir) = (Cluster::start(), tempfile::tempdir()?);
    let pooler = Pooler::start(&pg).await;
    let away = open(dir.path(), pooler.url()).await?;
    let term = away.store().shared();
    let key = away
        .client
        .create_named(ph_examples::SPRINT, "Release")
        .await?
        .key();

    /// Reads, waits for the end of the outage, and then writes.
    struct Slow(Arc<dyn Store>, tokio::sync::Semaphore, AtomicUsize);
    #[ph_rt::async_trait]
    impl Duty for Slow {
        fn name(&self) -> &str {
            "test/slow"
        }
        async fn pass(&self, _: &Budget) -> Result<Next> {
            self.2.fetch_add(1, SeqCst);
            self.1.acquire().await?.forget();
            let mut batch = Commit::default();
            batch.put("test", "slow", json!("late"));
            self.0.commit(batch).await?;
            Ok(Next::Change(None))
        }
    }
    let slow = Arc::new(Slow(
        away.store().clone(),
        tokio::sync::Semaphore::new(0),
        0.into(),
    ));
    let stop = CancellationToken::new();
    let running = tokio::spawn({
        let (slow, changes, stop) = (slow.clone(), away.reactor().growth().clone(), stop.clone());
        async move { duty::run(&*slow, &changes, &stop).await }
    });
    until("the duty starts", async || Ok(slow.2.load(SeqCst) > 0)).await;

    pooler.block();
    let stays = open(dir.path(), &pg.url()).await?;
    // Another program runs this duty now, and never writes this record.
    let inside = Arc::new(AtomicUsize::new(0));
    struct Next2(Arc<AtomicUsize>);
    #[ph_rt::async_trait]
    impl Duty for Next2 {
        fn name(&self) -> &str {
            "test/slow"
        }
        async fn pass(&self, _: &Budget) -> Result<Next> {
            self.0.fetch_add(1, SeqCst);
            Ok(Next::Change(None))
        }
    }
    let end = CancellationToken::new();
    let other = tokio::spawn({
        let (duty, end) = (Next2(inside.clone()), end.clone());
        let changes = stays.reactor().growth().clone();
        async move { duty::run(&duty, &changes, &end).await }
    });
    until("the other instance has the duty", async || {
        Ok(inside.load(SeqCst) > 0)
    })
    .await;
    assert!(!away.store().writable());

    pooler.unblock();
    until("the instance is back", async || Ok(away.store().writable())).await;
    assert_ne!(away.store().shared(), term);
    assert!(!away.lost().is_cancelled());
    slow.1.add_permits(1);
    // Its own requests work again, and the late commit of the duty did not.
    away.client.rename(&key, "Back").await?;
    assert_eq!(stays.client.read().require(&key).await?.header.name, "Back");
    sleep(Duration::from_millis(200)).await;
    assert!(stays.store().get("test", "slow").await?.value.is_none());
    for stop in [&stop, &end] {
        stop.cancel();
    }
    running.await??;
    other.await??;
    away.close().await?;
    stays.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn an_instance_reads_the_feed_only_for_its_subscribers() -> Result<()> {
    let (pg, dir) = (Cluster::start(), tempfile::tempdir()?);
    let writer = open(dir.path(), &pg.url()).await?;
    let watched = Outage::over(connect(&pg.url()).await?);
    let builder = Builder::new(config(dir.path(), Instances::Many)?);
    let reader = builder.store(watched.clone()).open().await?;
    let sprint = writer
        .client
        .create_named(ph_examples::SPRINT, "Team")
        .await?;
    let key = sprint.key();
    let edit = async |goal: &str| {
        let edit = Action::new("SET_GOAL", json!({"goal":goal}));
        let job = writer.reactor().accept(&key, vec![edit], Admission::Local);
        job.await?.document().await.map(drop)
    };
    let before = watched.feeds.load(SeqCst);
    for n in 0..3 {
        edit(&n.to_string()).await?;
        // Longer than an instance waits between two looks at a busy store.
        sleep(Duration::from_millis(400)).await;
    }
    assert_eq!(watched.feeds.load(SeqCst), before);
    let mut events = reader.reactor().subscribe();
    edit("heard").await?;
    let heard = async {
        while !matches!(events.recv().await?, Event::Job { .. }) {}
        anyhow::Ok(())
    };
    timeout(LIMIT, heard).await??;
    assert!(watched.feeds.load(SeqCst) > before);
    reader.close().await?;
    writer.close().await
}

async fn subscribers(url: &str, folder: &Path) -> Result<()> {
    const EDITS: usize = 300;
    let nodes = try_join_all((0..2).map(|_| open(folder, url))).await?;
    let create = nodes.iter().map(async |node| {
        let team = node
            .client
            .create_named(ph_examples::SPRINT, "Team")
            .await?;
        anyhow::Ok(team.key())
    });
    let keys = try_join_all(create).await?;
    let mut followed: Vec<_> = nodes.iter().map(|n| n.reactor().subscribe()).collect();
    // Events of the two new documents can still come, but not after this one.
    let last = Action::new("SET_GOAL", json!({"goal":"last"}));
    let first = nodes[0].reactor();
    let last = first.submit_as(&keys[0], vec![last], Admission::Local);
    let last = last.await?;
    last.written().await?;
    for events in &mut followed {
        let end = async {
            loop {
                if let Event::Job {
                    id,
                    status: JobStatus::ReadReady,
                    ..
                } = events.recv().await?
                    && id == last.id
                {
                    return anyhow::Ok(());
                }
            }
        };
        timeout(LIMIT, end).await??;
    }
    let listeners = nodes.iter().zip(followed).map(|(node, mut events)| {
        let node = node.reactor().clone();
        tokio::spawn(async move {
            let (mut seen, mut late) = (vec![], vec![]);
            while seen.len() < EDITS {
                match events.recv().await? {
                    Event::Job {
                        id,
                        status: JobStatus::ReadReady,
                        ..
                    } => {
                        // The change came before the end of its job.
                        let job = node.job(&id).await?.unwrap();
                        let done = ph_wire::parse_millis(job.completed_at.as_deref().unwrap())?;
                        late.push(ph_wire::parse_millis(&ph_wire::timestamp())? - done);
                        seen.push(id);
                    }
                    Event::Missed => anyhow::bail!("a gap"),
                    _ => {}
                }
            }
            anyhow::Ok((seen, late))
        })
    });
    let listeners: Vec<_> = listeners.collect();
    let start = nodes[0].store().head().await?;
    let edits = nodes.iter().enumerate().map(async |(n, node)| {
        for i in 0..EDITS / 2 {
            // Each instance writes both documents.
            let key = &keys[i % 2];
            let edit = Action::new("SET_GOAL", json!({"goal": format!("{n}-{i}")}));
            let job = node
                .reactor()
                .submit_as(key, vec![edit], Admission::Local)
                .await?;
            job.written().await?;
        }
        anyhow::Ok(())
    });
    let began = Instant::now();
    timeout(3 * LIMIT, try_join_all(edits)).await??;
    println!("{EDITS} edits in {:?}", began.elapsed());
    let mut logged: Vec<Value> = vec![];
    let mut at = start;
    loop {
        let rows = nodes[0].store().feed(at, 256).await?;
        let Some(last) = rows.last() else { break };
        at = last.ordinal;
        logged.extend(rows.into_iter().map(|row| row.payload["job"].clone()));
    }
    assert_eq!(logged.len(), EDITS);
    for listener in listeners {
        let (seen, mut late) = timeout(LIMIT, listener).await???;
        let seen: Vec<_> = seen.into_iter().map(Value::from).collect();
        let other = seen.iter().zip(&logged).position(|(a, b)| a != b);
        ensure!(
            other.is_none(),
            "the events differ from the log at {other:?}"
        );
        late.sort_unstable();
        println!(
            "median delay {} ms, longest {} ms",
            late[EDITS / 2],
            late[EDITS - 1]
        );
        assert!(late[EDITS / 2] < 500, "{}", late[EDITS / 2]);
    }
    for node in nodes {
        node.close().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn every_subscriber_gets_the_edits_of_both_instances_once_and_in_order() -> Result<()> {
    let (pg, dir) = (Cluster::start(), tempfile::tempdir()?);
    let started = Instant::now();
    subscribers(&pg.url(), dir.path()).await?;
    println!("without a pooler: {:?}", started.elapsed());
    pg.sql(
        "postgres",
        "DROP SCHEMA public CASCADE; CREATE SCHEMA public",
    );
    let pooler = Pooler::start(&pg).await;
    let started = Instant::now();
    subscribers(pooler.url(), dir.path()).await?;
    println!("through a pooler: {:?}", started.elapsed());
    Ok(())
}
