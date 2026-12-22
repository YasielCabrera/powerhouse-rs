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
