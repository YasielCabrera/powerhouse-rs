//! A new version changes the form of a large store while people use it.
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use ph_rt::duty::{Budget, Next};
use ph_runtime::{AppKey, Runtime};
use ph_store::{
    Commit, Layout, Store, StoreError,
    sql::{self, Backend, Dialect, Migration, SQLITE_MIGRATIONS, Writers},
};
use ph_store_sqlite::SqliteStore;
use ph_switchboard::{
    AccessMode, Config, Embedded, Parts, Services,
    maintenance::{Kind, Step, Work},
};
use serde_json::{Value, json};
use sqlx::{Sqlite, SqlitePool, sqlite::SqliteConnectOptions};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;
use tower::ServiceExt;

const ITEMS: &str = "test.items";
const COUNT: usize = 6;

/// The program after the present one, with a quick and a slow change.
#[derive(Clone)]
struct Later(SqlitePool, Arc<Writers>, Arc<sql::PoolMonitor>);
impl Backend for Later {
    type Db = Sqlite;
    const DIALECT: Dialect = SqliteStore::DIALECT;
    const MIGRATIONS: &'static [Migration] = &{
        let mut all = [SQLITE_MIGRATIONS[0]; SQLITE_MIGRATIONS.len() + 2];
        let mut at = 0;
        while at < SQLITE_MIGRATIONS.len() {
            all[at] = SQLITE_MIGRATIONS[at];
            at += 1;
        }
        all[at] = Migration::new("quick", "CREATE TABLE test_quick (id INTEGER PRIMARY KEY)");
        all[at + 1] = Migration::slow("slow", "CREATE TABLE test_slow (id INTEGER PRIMARY KEY)");
        all
    };
    fn pool(&self) -> &SqlitePool {
        &self.0
    }
    fn monitor(&self) -> &sql::PoolMonitor {
        &self.2
    }
    fn writers(&self) -> &Writers {
        &self.1
    }
}
async fn pool(file: &Path) -> Result<SqlitePool> {
    Ok(SqlitePool::connect_with(SqliteConnectOptions::new().filename(file)).await?)
}

/// Gives each item its new form, one in a step.
struct Slow {
    store: Arc<dyn Store>,
    seen: Mutex<Vec<String>>,
    /// Never comes back after this one, and tells the test.
    holds: Option<&'static str>,
    reached: Notify,
}
#[async_trait]
impl Kind for Slow {
    fn name(&self) -> &'static str {
        "slow"
    }
    async fn step(&self, work: &mut Work, _: &Budget) -> Result<Step> {
        let page = self.store.scan(ITEMS, "", work.place.as_str(), 1).await?;
        let Some(item) = page.into_iter().next() else {
            return Ok(Step::Done);
        };
        self.seen.lock().unwrap().push(item.key.clone());
        if let Some(text) = item.value.as_str() {
            let mut batch = Commit::default();
            batch.guard(ITEMS, &item.key, item.revision).put(
                ITEMS,
                &item.key,
                json!({"text": text}),
            );
            self.store.commit(batch).await?;
        }
        if self.holds == Some(&item.key) {
            self.reached.notify_one();
            std::future::pending().await
        }
        work.place = json!(item.key);
        work.documents += 1;
        Ok(Step::NOW)
    }
}
/// The new program reads both forms.
async fn items(store: &dyn Store) -> Result<(Vec<String>, usize)> {
    let mut old = 0;
    let mut texts = vec![];
    for item in store.scan(ITEMS, "", None, 100).await? {
        let text = item.value.as_str().inspect(|_| old += 1);
        let text = text.or(item.value["text"].as_str());
        texts.push(text.context("an unknown form")?.to_owned());
    }
    Ok((texts, old))
}

struct Program {
    runtime: Runtime,
    services: Embedded,
    slow: Arc<Slow>,
}
impl Program {
    async fn start(store: Arc<dyn Store>, holds: Option<&'static str>) -> Result<Self> {
        let mut config = Config::default();
        config.node.memory = true;
        config.node.examples = true;
        config.authorization.access.mode = AccessMode::Open;
        config.server.allow_public_open = true;
        let (key, node) = (AppKey::generate(), config.node.clone());
        let parts = ph_runtime::Parts::in_store(store.clone(), key, None, Default::default(), node);
        let runtime = Runtime::assemble(parts.await?).await?;
        let slow = Arc::new(Slow {
            store,
            seen: Mutex::default(),
            holds,
            reached: Notify::new(),
        });
        let mut parts = Parts::new(config, &runtime);
        parts.changes = Some(vec![slow.clone()]);
        let services = Services::build(parts).await?;
        Ok(Self {
            runtime,
            services,
            slow,
        })
    }
    /// The maintenance, until it has nothing to do.
    async fn work(&self) -> Result<()> {
        let duties = self.services.duties();
        let own = duties
            .iter()
            .find(|duty| duty.name() == "switchboard.maintenance");
        let own = own.context("no maintenance")?;
        while own.pass(&Budget::unlimited()).await? == Next::Now {}
        Ok(())
    }
    async fn query(&self, query: &str) -> Result<Value> {
        let request = Request::post("/graphql")
            .header("host", "localhost")
            .header("content-type", "application/json")
            .body(Body::from(json!({"query": query}).to_string()))?;
        let answer = self.services.router().oneshot(request).await?;
        let body: Value = serde_json::from_slice(&to_bytes(answer.into_body(), 1 << 20).await?)?;
        ensure!(body["errors"].is_null(), "{body}");
        Ok(body["data"].clone())
    }
    async fn create(&self, name: &str) -> Result<String> {
        let query =
            format!(r#"mutation {{ Sprint {{ createDocument(name: "{name}") {{ id }} }} }}"#);
        let id = self.query(&query).await?["Sprint"]["createDocument"]["id"].take();
        Ok(id.as_str().context("no document")?.to_owned())
    }
    async fn name(&self, id: &str) -> Result<Value> {
        let query = format!(r#"{{ document(identifier: "{id}") {{ document {{ name }} }} }}"#);
        Ok(self.query(&query).await?["document"]["document"]["name"].take())
    }
    fn seen(&self) -> Vec<String> {
        self.slow.seen.lock().unwrap().clone()
    }
    async fn slow(&self) -> Result<Vec<String>> {
        let (_, layout) = Layout::read(self.slow.store.as_ref()).await?;
        Ok(layout.context("no form")?.slow.into_iter().collect())
    }
}

#[tokio::test]
async fn a_store_changes_its_form_in_passes() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let file = folder.path().join("store.sqlite3");
    // The first release does not know that a store can say something about its
    // form.
    let store = Arc::new(SqliteStore::open(&file).await?);
    let first = Program::start(store.clone(), None).await?;
    let id = first.create("Release").await?;
    let mut batch = Commit::default();
    for n in 0..COUNT {
        batch.put(ITEMS, format!("item {n}"), json!(format!("text {n}")));
    }
    store.commit(batch).await?;
    first.work().await?;
    assert!(first.seen().is_empty());
    assert!(Layout::read(store.as_ref()).await?.1.is_none());
    first.services.close().await?;
    first.runtime.close().await?;
    store.close().await;

    // The new one answers while the change is in the middle, and then the
    // process ends.
    let next = Arc::new(Later(
        pool(&file).await?,
        Arc::default(),
        Default::default(),
    ));
    sql::migrate(next.as_ref()).await?;
    let second = Program::start(next.clone(), Some("item 3")).await?;
    let texts: Vec<_> = (0..COUNT).map(|n| format!("text {n}")).collect();
    let made = tokio::select! {
        end = second.work() => anyhow::bail!("the work ended: {end:?}"),
        made = async {
            second.slow.reached.notified().await;
            assert_eq!(items(next.as_ref()).await?, (texts.clone(), COUNT - 4));
            assert_eq!(second.name(&id).await?, "Release");
            second.create("During the change").await
        } => made?,
    };
    assert_eq!(second.slow().await?, ["slow"]);
    drop(second);

    // An older program refuses the store and changes nothing.
    let all = "SELECT (SELECT version || '/' || head FROM ph_store_clock) || (
        SELECT group_concat(namespace || entry_key || revision || coalesce(payload,''))
        FROM (SELECT * FROM ph_store_kv ORDER BY namespace, entry_key))";
    let dump = async || {
        sqlx::query_scalar::<_, String>(all)
            .fetch_one(&next.0)
            .await
    };
    let before = dump().await?;
    let refused = SqliteStore::open(&file).await.err();
    let refused = refused.context("an older program opened the store")?;
    assert!(matches!(&refused, StoreError::Newer(version) if version == env!("CARGO_PKG_VERSION")));
    assert!(refused.to_string().contains("Install version"), "{refused}");
    assert_eq!(dump().await?, before);
    next.0.close().await;

    // The work goes on at its position. The last step did not finish.
    let next = Arc::new(Later(
        pool(&file).await?,
        Arc::default(),
        Default::default(),
    ));
    sql::migrate(next.as_ref()).await?;
    let third = Program::start(next.clone(), None).await?;
    third.work().await?;
    assert_eq!(third.seen(), ["item 3", "item 4", "item 5"]);
    assert_eq!(items(next.as_ref()).await?, (texts, 0));
    assert!(third.slow().await?.is_empty());
    assert_eq!(third.name(&made).await?, "During the change");
    third.services.close().await?;
    third.runtime.close().await?;

    // Nothing is left for a later start.
    let last = Program::start(next, None).await?;
    last.work().await?;
    assert!(last.seen().is_empty());
    last.services.close().await?;
    last.runtime.close().await
}

/// A slow migration without its work would never end.
#[tokio::test]
async fn each_slow_change_has_its_work() -> Result<()> {
    let runtime = Runtime::open(ph_runtime::Config {
        memory: true,
        ..Default::default()
    })
    .await?;
    let work = ph_switchboard::maintenance::changes(runtime.reactor());
    let mut work: Vec<_> = work.iter().map(|kind| kind.name()).collect();
    work.sort_unstable();
    for all in [SQLITE_MIGRATIONS, ph_store_pg::PgStore::MIGRATIONS] {
        let slow = all.iter().filter(|change| change.slow);
        let mut slow: Vec<_> = slow.map(|change| change.name).collect();
        slow.sort_unstable();
        assert_eq!(slow, work);
    }
    runtime.close().await
}
