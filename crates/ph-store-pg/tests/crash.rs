//! Exercise the real SQLite and Postgres transaction paths. The parent
//! interrupts only a child executing this test binary on an isolated store.

use crate::groups::{Flush, Watched};
use crate::support;
use anyhow::{Context, Result, bail, ensure};
use futures::future::join_all;
use ph_reactor::{
    Action, Admission, Config, Creation, DocumentKey, Job, JobStatus, Reactor, Store,
};
use ph_signing::Identity;
use ph_store::{
    Commit,
    sql::{Backend, Dialect, Writers},
};
use ph_store_pg::PgStore;
use ph_store_sqlite::SqliteStore;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::Pool;
use std::{
    env, fs,
    path::PathBuf,
    process::{Command, ExitStatus},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use support::Cluster;

#[derive(Serialize, Deserialize)]
struct Case {
    target: String,
    /// Another worker publishes, so the operations and the view are apart.
    apart: bool,
    point: usize,
    signal: PathBuf,
    key: DocumentKey,
    actions: Vec<Action>,
}

#[derive(Clone)]
struct Observed<T> {
    inner: T,
    at: Arc<AtomicUsize>,
    case: Arc<Case>,
}
impl<T: Backend> Backend for Observed<T> {
    type Db = T::Db;
    const DIALECT: Dialect = T::DIALECT;
    const MIGRATIONS: &'static [ph_store::sql::Migration] = T::MIGRATIONS;
    fn pool(&self) -> &Pool<Self::Db> {
        self.inner.pool()
    }
    fn monitor(&self) -> &ph_store::sql::PoolMonitor {
        self.inner.monitor()
    }
    fn writers(&self) -> &Writers {
        self.inner.writers()
    }
    fn observe_commit(&self, committed: bool) {
        let n = self.at.fetch_add(1, Ordering::SeqCst);
        assert_eq!(n % 2 == 1, committed);
        if n == self.case.point {
            fs::write(&self.case.signal, b"paused").unwrap();
            std::thread::sleep(Duration::from_secs(45));
            panic!("parent never interrupted SQL writer");
        }
    }
}

#[tokio::test]
async fn crash_writer() -> Result<()> {
    let Some(file) = env::var_os("PH_TEST_WRITER_CASE") else {
        return Ok(());
    };
    let case: Arc<Case> = Arc::new(serde_json::from_slice(&fs::read(file)?)?);
    let store: Arc<dyn Store> = if case.target.starts_with("postgres://") {
        Arc::new(Observed {
            inner: PgStore::connect(&case.target).await?,
            at: Arc::default(),
            case: case.clone(),
        })
    } else {
        Arc::new(Observed {
            inner: SqliteStore::open(&case.target).await?,
            at: Arc::default(),
            case: case.clone(),
        })
    };
    if case.actions.is_empty() {
        // All of them wait before the first one can begin.
        let commits = (0..GROUP).map(|n| {
            let mut batch = Commit::default();
            batch.put("group", format!("{}-{n}", case.point), json!(n));
            store.commit(batch)
        });
        join_all(commits).await;
        bail!("missed the requested flush");
    }
    let r = Reactor::builder(ph_examples::registry()?)
        .config(Config {
            projection_worker: case.apart,
            ..Config::default()
        })
        .store(store)
        .build()?;
    let job = r
        .accept(&case.key, case.actions.clone(), Admission::Local)
        .await?;
    r.run(&case.key).await?;
    job.readable().await?;
    bail!("missed the requested crash point")
}

const GROUP: usize = 10;
async fn store(target: &str) -> Result<Arc<dyn Store>> {
    Ok(if target.starts_with("postgres://") {
        Arc::new(PgStore::connect(target).await?)
    } else {
        Arc::new(SqliteStore::open(target).await?)
    })
}
async fn open(target: &str) -> Result<Reactor> {
    Reactor::builder(ph_examples::registry()?)
        .store(store(target).await?)
        .build()
}

async fn interrupt(case: &Case) -> Result<()> {
    let input = case.signal.with_extension("json");
    fs::write(&input, serde_json::to_vec(case)?)?;
    let mut writer = Command::new(env::current_exe()?)
        .args(["--exact", "crash::crash_writer", "--nocapture"])
        .env("PH_TEST_WRITER_CASE", input)
        .spawn()?;
    let start = Instant::now();
    loop {
        if case.signal.exists() {
            break;
        }
        if let Some(s) = writer.try_wait()? {
            bail!("writer exited before crash point {} ({s})", case.point)
        }
        if start.elapsed() > Duration::from_secs(30) {
            writer.kill()?;
            writer.wait()?;
            bail!("writer timeout");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    writer.kill()?;
    ensure!(killed(writer.wait()?), "writer was not killed");
    Ok(())
}
/// A test that fails or panics ends in another way.
fn killed(status: ExitStatus) -> bool {
    #[cfg(unix)]
    return std::os::unix::process::ExitStatusExt::signal(&status) == Some(9);
    #[cfg(not(unix))]
    return status.code() == Some(1);
}

async fn exercise(cluster: Option<&Cluster>) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let target = cluster
        .map(Cluster::url)
        .unwrap_or_else(|| tmp.path().join("sprint.sqlite").display().to_string());
    // A group has everything or nothing after a stop, before and after its flush.
    for point in 0..2 {
        let case = Case {
            apart: false,
            point,
            key: DocumentKey::main("group"),
            actions: vec![],
            target: target.clone(),
            signal: tmp.path().join(format!("stop-group-{point}")),
        };
        interrupt(&case).await?;
        if let Some(cluster) = cluster {
            cluster.crash_and_restart();
        }
        let found = store(&target).await?;
        let found = found.scan("group", &format!("{point}-"), None, 100).await?;
        assert_eq!(found.len(), point * GROUP);
    }
    let mut head = 0;
    // Each commit has a point before it and one after it. A worker of its own
    // changes only what follows the operations. The last value is a store of an
    // earlier version, which also stored that a job runs.
    let together = (0..4).map(|point| (false, point, false));
    let apart = (3..6).map(|point| (true, point, false));
    let earlier = [(false, 2, true)];
    for (apart, point, runs) in together.chain(apart).chain(earlier) {
        let slug = format!("sprint-{apart}-{point}-{runs}");
        let input = Creation {
            slug: slug.clone(),
            ..Default::default()
        }
        .prepare(&ph_examples::sprint()?, &Identity::ephemeral())?;
        let case = Case {
            apart,
            point,
            key: input.key,
            actions: input.actions,
            target: target.clone(),
            signal: tmp.path().join(format!("stop-{slug}")),
        };
        interrupt(&case).await?;
        if let Some(cluster) = cluster {
            cluster.crash_and_restart();
        }
        let r = open(&target).await?;
        let stored = r.store().scan("reactor.job", "", None, 100).await?;
        let jobs = stored
            .into_iter()
            .map(|entry| serde_json::from_value::<Job>(entry.value))
            .collect::<Result<Vec<_>, _>>()?;
        let job = jobs.into_iter().find(|job| job.key() == case.key);
        let expected = match (point, apart) {
            (0, _) => None,
            (1 | 2, _) => Some(JobStatus::Pending),
            (3 | 4, true) => Some(JobStatus::WriteReady),
            _ => Some(JobStatus::ReadReady),
        };
        assert_eq!(job.as_ref().map(|j| j.status), expected);
        let rows = case.actions.len() as u64;
        assert_eq!(
            r.store().head().await?,
            head + if point >= 3 { rows } else { 0 }
        );
        let readable = expected == Some(JobStatus::ReadReady);
        assert_eq!(r.local().get(&case.key).await?.is_some(), readable);
        if runs {
            let mut job = job.clone().context("missing job")?;
            job.status = JobStatus::Running;
            let mut commit = Commit::default();
            commit.put("reactor.job", &job.id, serde_json::to_value(&job)?);
            r.store().commit(commit).await?;
        }
        r.recover().await?;
        if let Some(job) = job {
            let done = r.job(&job.id).await?.context("lost job")?;
            assert_eq!(done.status, JobStatus::ReadReady);
            assert!(r.consistent(&done.consistency_token).await?);
            assert!(
                r.local()
                    .at(&case.key, &done.consistency_token)
                    .await?
                    .is_some()
            );
        }
        // Lost response. The client deliberately retries the same signed input
        // even if the original job has become readable in the meantime.
        let retry = r.execute(&case.key, case.actions).await?;
        assert_eq!(
            retry.result.unwrap().duplicates,
            if point == 0 { 0 } else { rows as usize }
        );
        head += rows;
        assert_eq!(r.recover().await?, 0);
        assert_eq!(r.store().head().await?, head);
        assert_eq!(
            r.rebuild(&case.key).await?,
            r.local().require(&case.key).await?
        );
        assert_eq!(
            r.local()
                .require(&DocumentKey::main(slug.clone()))
                .await?
                .key(),
            case.key
        );
        for ns in ["reactor.queue", "reactor.input", "reactor.project"] {
            assert!(r.store().scan(ns, "", None, 10).await?.is_empty());
        }
    }
    Ok(())
}

#[tokio::test]
async fn sqlite_kill_matrix() -> Result<()> {
    exercise(None).await
}
#[tokio::test]
#[ignore = "needs PostgreSQL initdb and pg_ctl on PATH, only uses an isolated private cluster"]
async fn postgres_kill_matrix() -> Result<()> {
    exercise(Some(&Cluster::start())).await
}

/// The documents have nothing in common, so nobody waits for another edit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn edits_of_many_documents_share_their_flushes() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let store = SqliteStore::open(folder.path().join("many.sqlite")).await?;
    let store = Watched::new(store);
    // An executor waits for the flush of its edit.
    let r = Reactor::builder(ph_examples::registry()?)
        .config(Config {
            executors: 100,
            ..Config::default()
        })
        .store(Arc::new(store.clone()))
        .build()?;
    let new = (0..100).map(|_| async {
        let job = r.create(ph_examples::SPRINT, Creation::default()).await?;
        anyhow::Ok(job.document().await?.key())
    });
    let keys = join_all(new)
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    let before = (store.flushes(), r.store().head().await?);
    // Another commit stands at its flush until all edits wait. So the number
    // depends on the store and not on this computer.
    store.set(Flush::Hold);
    let mut first = Commit::default();
    first.put("other", "first", json!(1));
    let first = store.commit(first);
    let goal = || vec![Action::new("SET_GOAL", json!({"goal": "Share"}))];
    let edits = async {
        // It is there before them.
        store.held().await;
        join_all(keys.iter().map(|key| r.execute(key, goal()))).await
    };
    let all_wait = async {
        store.waiting(100).await;
        store.set(Flush::Go);
    };
    let (first, jobs, ()) = futures::join!(first, edits, all_wait);
    first?;
    for job in jobs {
        job?.ensure_applied()?;
    }
    let flushes = store.flushes() - before.0;
    assert!(flushes < 20, "{flushes}");
    assert_eq!(r.store().head().await?, before.1 + 100);
    for key in &keys {
        assert_eq!(r.local().require(key).await?.revision("global"), 1);
    }
    Ok(())
}
