//! What a start does before the first write: it refuses the store of a
//! TypeScript server, and it waits for another writer when it may.
use anyhow::Result;
use ph_runtime::{Builder, Config, Runtime};
use std::{
    fs,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::time::timeout;

#[derive(Clone, Default, serde::Serialize, serde::Deserialize, ph_model::ModelType)]
struct Own {
    url: String,
}

const WRITER: &str = "runtime/writer";
const LIMIT: Duration = Duration::from_secs(20);

fn pglite(folder: &Path) -> Result<()> {
    fs::create_dir_all(folder.join("base"))?;
    fs::write(folder.join("PG_VERSION"), "17\n")?;
    Ok(())
}
fn names(folder: &Path) -> Result<Vec<String>> {
    let entry = |entry: std::io::Result<fs::DirEntry>| {
        Ok(entry?.file_name().to_string_lossy().into_owned())
    };
    let mut names: Vec<_> = fs::read_dir(folder)?.map(entry).collect::<Result<_>>()?;
    names.sort();
    Ok(names)
}

#[tokio::test]
async fn a_pglite_folder_is_refused_and_stays_as_it_is() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("reactor-storage");
    pglite(&folder)?;
    let config = Config::at(&folder);
    let mut hypercore = Config::at(dir.path().join("data"));
    hypercore.hypercore = Some(folder.clone());
    // Neither an override nor an unusual way to the store opens it.
    let mut allowed = config.clone();
    allowed.allow_typescript_database = true;
    for error in [
        Runtime::open(config.clone()).await.err().unwrap(),
        Runtime::open(allowed).await.err().unwrap(),
        Runtime::open(hypercore).await.err().unwrap(),
        config.database().await.err().unwrap(),
        config.identity().err().unwrap(),
    ] {
        let error = format!("{error:#}");
        assert!(error.contains("PGlite folder"), "{error}");
        assert!(error.contains("docs/operations.md"), "{error}");
    }
    assert_eq!(names(&folder)?, ["PG_VERSION", "base"]);
    assert_eq!(names(dir.path())?, ["reactor-storage"]);
    Ok(())
}

#[tokio::test]
async fn a_folder_with_a_package_database_still_opens() -> Result<()> {
    let dir = tempfile::tempdir()?;
    Runtime::open(Config::at(dir.path())).await?.close().await?;
    pglite(&dir.path().join("package-databases/team"))?;
    Runtime::open(Config::at(dir.path())).await?.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_start_without_a_wait_names_the_store_and_the_time_left() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path());
    let other = config.database().await?;
    let owner = "Process 7 on db.example";
    other.acquire_lease(WRITER, owner, 60_000).await?;
    let error = Runtime::open(config).await.err().unwrap().to_string();
    assert!(error.contains("reactor.sqlite3"), "{error}");
    assert!(error.contains(owner), "{error}");
    let left = error.split("ends in ").nth(1).unwrap();
    let left: u64 = left.split(' ').next().unwrap().parse()?;
    assert!((1..=60).contains(&left), "{error}");
    Ok(())
}

#[tokio::test]
async fn one_start_succeeds_after_a_writer_that_crashed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path());
    // A process that is killed leaves its lease behind.
    let crashed = config.database().await?;
    let lease = crashed.acquire_lease(WRITER, "crashed", 4000).await?;
    let notices = Arc::new(AtomicUsize::new(0));
    let count = notices.clone();
    let start = Builder::new(config)
        .wait_for_store(LIMIT, move || {
            count.fetch_add(1, SeqCst);
        })
        .open();
    let node = timeout(LIMIT, start).await??;
    assert_eq!(notices.load(SeqCst), 1);
    assert!(crashed.now_ms().await? >= lease.expires_at_ms);
    node.close().await?;
    Ok(())
}

/// A writer signs the lock beside the database, and the system drops the lock
/// when it ends. These are the file systems that the tests run on.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn a_start_takes_only_the_lease_of_a_dead_writer_and_needs_its_lock() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path());
    let store = config.database().await?;
    store.acquire_lease(WRITER, "crashed", 600_000).await?;
    // Its handler, or a program that this one started, can still run.
    let handler = "processor/mail";
    store.acquire_lease(handler, "a pass", 600_000).await?;
    let path = dir.path().join("reactor.lock");
    let refused = async || {
        let error = Runtime::open(config.clone()).await.err().unwrap();
        assert!(error.to_string().contains("crashed has it"), "{error}");
    };
    // An earlier version or another computer has no lock.
    refused().await;
    fs::write(&path, "another writer")?;
    refused().await;
    assert_eq!(fs::read_to_string(&path)?, "another writer");
    // It still runs, however long it does not answer.
    fs::write(&path, "crashed")?;
    let running = fs::File::open(&path)?;
    running.lock()?;
    refused().await;

    // Another test can start a program now, which has a copy of the file until
    // it runs.
    running.unlock()?;
    let node = Runtime::open(config.clone()).await?;
    let writer = store.lease(WRITER).await?.unwrap().owner;
    assert_eq!(fs::read_to_string(&path)?, writer);
    let left = store.lease(handler).await?.unwrap();
    assert!(left.expires_at_ms > store.now_ms().await?);
    node.close().await?;
    assert_eq!(fs::read_to_string(&path)?, "");
    Ok(())
}

#[tokio::test]
async fn a_waiting_start_continues_when_the_other_writer_stops() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Config::at(dir.path());
    // Too long to end by itself during this test.
    config.lease_ms = 600_000;
    let first = Runtime::open(config.clone()).await?;
    let (notice, waiting) = tokio::sync::oneshot::channel();
    let second = Builder::new(config).wait_for_store(Duration::from_secs(600), || {
        let _ = notice.send(());
    });
    let second = tokio::spawn(second.open());
    timeout(LIMIT, waiting).await??;
    first.close().await?;
    timeout(LIMIT, second).await???.close().await?;
    Ok(())
}

#[test]
fn an_application_keeps_the_graphql_name_of_its_own_model() -> Result<()> {
    let named = |id: &str| -> Result<Vec<String>> {
        let own = ph_model::ModelBuilder::new(id, "Connection", 1, Own::default()).build()?;
        let catalog = Builder::new(Config::in_memory()).model(own)?.catalog()?;
        Ok(catalog.registry.iter().map(|m| m.id().into()).collect())
    };
    let has = |ids: &[String], id: &str| ids.iter().any(|other| other == id);
    let ids = named("app/connection")?;
    assert!(has(&ids, "app/connection") && has(&ids, "powerhouse/workflow"));
    assert!(!has(&ids, "powerhouse/connection"), "{ids:?}");
    // One with the same ID replaces the bundled model.
    assert_eq!(named("powerhouse/connection")?.len(), ids.len());
    Ok(())
}

/// Each part has a runtime of its own, as two processes have. The first one
/// ends as soon as the start is given up.
#[test]
fn a_start_that_ends_early_gives_the_store_back() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path().join("data"));
    let process = || tokio::runtime::Runtime::new();
    for stops in [true, false] {
        let started = process()?.block_on(async {
            let opened = tokio::sync::Notify::new();
            let start = async {
                let _runtime = Runtime::open(config.clone()).await?;
                opened.notify_one();
                if stops {
                    std::future::pending::<()>().await;
                }
                anyhow::bail!("the port is in use")
            };
            let mut stop = std::pin::pin!(async {
                if stops {
                    opened.notified().await;
                } else {
                    std::future::pending::<()>().await;
                }
                Ok(())
            });
            ph_runtime::unless_stopped::<()>(start, stop.as_mut()).await
        });
        match stops {
            true => assert!(started?.is_none()),
            false => assert_eq!(started.unwrap_err().to_string(), "the port is in use"),
        }
        // It does not wait for a lease.
        process()?.block_on(async { Runtime::open(config.clone()).await?.close().await })?;
    }
    Ok(())
}
