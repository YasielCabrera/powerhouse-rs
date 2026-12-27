//! New code for a processor that has a position already.
use crate::every::{Log, client, delete, goal, received, runner_with};
use anyhow::Result;
use ph_processors::{
    Commit, Delivery, Handover, Installation, Processor, Runner, Succession, Value, async_trait,
    json,
};
use ph_sdk::{Client, reactor::MemoryStore, system_models::DRIVE};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const FEED: &str = "processor.checkpoint";
const NO_TIME: Duration = Duration::ZERO;

fn kept(revision: &str) -> Value {
    json!({"revision":revision,"succession":"continue","positions":true})
}
fn declared(revision: &str) -> Value {
    json!({"revision":revision,"succession":"rebuild","positions":true})
}
/// What the last call of the log names as its run.
fn run(log: &Log) -> Value {
    let log = log.lock().unwrap();
    log.last().unwrap()["position"]["run"].clone()
}
fn clears(log: &Log) -> usize {
    let log = log.lock().unwrap();
    log.iter().filter(|call| call["method"] == "clear").count()
}
async fn setup() -> Result<(Client, ph_sdk::DocumentKey, ph_sdk::DocumentKey)> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let drive = client.create_named(DRIVE, "One").await?.key();
    let file = client.create_named(ph_examples::SPRINT, "File").await?;
    client.apply(&file.key(), goal("one")).await?;
    Ok((client, drive, file.key()))
}
/// Change the stored checkpoint as another program would have written it.
async fn rewrite(client: &Client, name: &str, change: impl FnOnce(&mut Value)) -> Result<()> {
    let store = client.reactor().store();
    let mut value = store.get(FEED, name).await?.value.unwrap();
    change(&mut value);
    let mut batch = Commit::default();
    batch.put(FEED, name, value);
    store.commit(batch).await?;
    Ok(())
}

#[tokio::test]
async fn code_without_a_revision_goes_on_after_the_last_operation() -> Result<()> {
    let (client, drive, file) = setup().await?;
    let (before, after) = (Log::default(), Log::default());
    let old = runner_with("every", client.reactor(), &before, kept("digest-1"))?;
    old.catch_up().await?;
    let head = client.reactor().store().head().await?;
    client.apply(&file, goal("two")).await?;
    let new = runner_with("every", client.reactor(), &after, kept("digest-2"))?;
    assert_eq!(new.checkpoint().await?.ordinal, head);
    new.catch_up().await?;
    let got = received(&after, &drive);
    assert_eq!(got, [json!([file.document_id, "SET_GOAL", 1])]);
    // Its tables count on from the same position.
    assert_eq!(run(&after), run(&before));
    assert_eq!(clears(&after), 0);
    Ok(())
}

#[tokio::test]
async fn another_revision_gets_everything_again_after_a_clear() -> Result<()> {
    let (client, drive, file) = setup().await?;
    let (before, after) = (Log::default(), Log::default());
    let old = runner_with("every", client.reactor(), &before, declared("1"))?;
    old.catch_up().await?;
    // The same revision goes on.
    client.apply(&file, goal("two")).await?;
    let same = runner_with("every", client.reactor(), &before, declared("1"))?;
    same.catch_up().await?;
    let all = received(&before, &drive);
    assert_eq!(clears(&before), 0);

    let mut stuck = declared("2");
    stuck["clear"] = json!("fails");
    let broken = runner_with("every", client.reactor(), &after, stuck)?;
    for _ in 0..2 {
        let error = broken.step().await.unwrap_err().to_string();
        assert_eq!(error, "the tables are locked");
    }
    assert!(received(&after, &drive).is_empty());
    let new = runner_with("every", client.reactor(), &after, declared("2"))?;
    new.catch_up().await?;
    assert_eq!(received(&after, &drive), all);
    assert_eq!(clears(&after), 3);
    assert_ne!(run(&after), run(&before));
    new.catch_up().await?;
    assert_eq!(clears(&after), 3);
    Ok(())
}

/// A clear while a drive has no processor would come too early for its rows.
#[tokio::test]
async fn a_rebuild_waits_until_every_drive_has_its_processors() -> Result<()> {
    let (client, drive, _) = setup().await?;
    let second = client.create_named(DRIVE, "Two").await?.key();
    let (before, after) = (Log::default(), Log::default());
    let old = runner_with("every", client.reactor(), &before, declared("1"))?;
    old.catch_up().await?;
    let mut options = declared("2");
    options["failsFor"] = json!(second.document_id);
    let broken = runner_with("every", client.reactor(), &after, options)?;
    for _ in 0..2 {
        let error = broken.step().await.unwrap_err().to_string();
        assert!(error.contains(&second.document_id), "{error}");
        assert!(error.ends_with("the factory threw"), "{error}");
    }
    assert!(after.lock().unwrap().is_empty());
    let new = runner_with("every", client.reactor(), &after, declared("2"))?;
    new.catch_up().await?;
    assert_eq!(clears(&after), 1);
    for drive in [&drive, &second] {
        assert_eq!(received(&after, drive), received(&before, drive));
    }
    Ok(())
}

#[tokio::test]
async fn a_host_processor_with_another_revision_does_not_run() -> Result<()> {
    let (client, ..) = setup().await?;
    let log = Log::default();
    let old = runner_with("every", client.reactor(), &log, json!({}))?;
    old.catch_up().await?;
    let other = json!({"revision":"2"});
    let new = runner_with("every", client.reactor(), &log, other)?;
    let error = new.check().await.unwrap_err().to_string();
    assert!(error.starts_with("processor revision changed"), "{error}");
    Ok(())
}

/// The build that the store of the server names.
#[derive(Clone, Default)]
struct Catalog(Arc<Mutex<String>>);
struct Build(Catalog, String);
#[async_trait]
impl Installation for Build {
    fn build(&self) -> &str {
        &self.1
    }
    async fn is_current(&self, _: &mut Commit) -> Result<bool> {
        Ok(*self.0.0.lock().unwrap() == self.1)
    }
}
impl Catalog {
    fn name(&self, build: &str) {
        build.clone_into(&mut self.0.lock().unwrap());
    }
    fn runner(&self, client: &Client, log: &Log, build: &str) -> Result<Runner> {
        // The author declares a revision, so only the build tells them apart.
        let runner = runner_with("every", client.reactor(), log, declared("1"))?;
        Ok(runner.installed_by(Arc::new(Build(self.clone(), build.into()))))
    }
}

#[tokio::test]
async fn the_old_code_delivers_until_the_commit_and_never_after_it() -> Result<()> {
    let (client, drive, file) = setup().await?;
    let store = client.reactor().store();
    let catalog = Catalog::default();
    catalog.name("a");
    let (before, after) = (Log::default(), Log::default());
    let old = catalog.runner(&client, &before, "a")?;
    // The same build on another server.
    let other = catalog.runner(&client, &before, "a")?;
    old.catch_up().await?;
    let first = received(&before, &drive).len();
    let new = catalog.runner(&client, &after, "b")?;
    let pair = || (std::slice::from_ref(&old), std::slice::from_ref(&new));

    // Without the commit the old build keeps its position.
    let mut handover = Handover::begin(pair().0, pair().1, NO_TIME).await?;
    assert!(other.step().await.is_err());
    handover.changes().await?;
    handover.end(false).await;
    client.apply(&file, goal("two")).await?;
    other.catch_up().await?;
    assert_eq!(received(&before, &drive).len(), first + 1);
    assert!(new.step().await.is_err());

    let mut handover = Handover::begin(pair().0, pair().1, NO_TIME).await?;
    store.commit(handover.changes().await?).await?;
    catalog.name("b");
    handover.end(true).await;
    client.apply(&file, goal("three")).await?;
    for old in [&old, &other] {
        let error = old.step().await.unwrap_err().to_string();
        assert!(error.contains("others are installed"), "{error}");
        assert!(old.retry("every").await.is_err());
    }
    new.catch_up().await?;
    let got = received(&after, &drive);
    assert_eq!(got, [json!([file.document_id, "SET_GOAL", 2])]);
    assert_eq!(received(&before, &drive).len(), first + 1);
    assert_eq!(clears(&after), 0);
    Ok(())
}

/// A delivery that takes too long does not hold an update up, and nobody
/// delivers beside it.
#[tokio::test]
async fn a_busy_processor_changes_its_code_after_the_delivery() -> Result<()> {
    let (client, drive, file) = setup().await?;
    let store = client.reactor().store();
    let catalog = Catalog::default();
    catalog.name("a");
    let (before, after) = (Log::default(), Log::default());
    let old = catalog.runner(&client, &before, "a")?;
    old.catch_up().await?;
    let new = catalog.runner(&client, &after, "b")?;
    let busy = store
        .acquire_lease("processor/every", "old", 60_000)
        .await?;
    let mut handover = Handover::begin(
        std::slice::from_ref(&old),
        std::slice::from_ref(&new),
        NO_TIME,
    )
    .await?;
    assert!(handover.changes().await?.changes.is_empty());
    // The checkpoint still names the old build, but the server knows better.
    handover.end(true).await;
    client.apply(&file, goal("two")).await?;
    assert!(new.step().await.is_err());
    store.release_lease(&busy).await?;
    let error = old.step().await.unwrap_err().to_string();
    assert!(error.contains("others are installed"), "{error}");
    catalog.name("b");
    new.catch_up().await?;
    let got = received(&after, &drive);
    assert_eq!(got, [json!([file.document_id, "SET_GOAL", 1])]);
    Ok(())
}

type Seen = Arc<Mutex<Vec<(String, bool)>>>;
/// A processor without a factory. It notes each key, and whether it is a purge.
struct Plain(Seen, &'static str, Succession);
#[async_trait]
impl Processor for Plain {
    fn name(&self) -> &str {
        "plain"
    }
    fn revision(&self) -> &str {
        self.1
    }
    fn succession(&self) -> Succession {
        self.2
    }
    async fn process(&self, delivery: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
        let purge = delivery.event.is_none();
        let key = delivery.idempotency_key.clone();
        self.0.lock().unwrap().push((key, purge));
        Ok(())
    }
}

/// A processor of the server, such as an index whose key changed.
#[tokio::test]
async fn a_reset_begins_the_new_revision_of_a_host_processor() -> Result<()> {
    let (client, ..) = setup().await?;
    let seen = Seen::default();
    let open = |revision| {
        let plain = Plain(seen.clone(), revision, Succession::Refuse);
        Runner::new(client.reactor().clone(), plain)
    };
    open("1")?.catch_up().await?;
    let first = std::mem::take(&mut *seen.lock().unwrap()).len();
    let new = open("2")?;
    assert!(new.catch_up().await.is_err());
    assert!(seen.lock().unwrap().is_empty());
    new.reset().await?;
    new.catch_up().await?;
    assert_eq!(seen.lock().unwrap().len(), first);
    Ok(())
}

/// An earlier program noted no build, and maybe each purge under the revision.
#[tokio::test]
async fn the_checkpoint_of_an_earlier_program_goes_on_with_its_keys() -> Result<()> {
    let (client, _, file) = setup().await?;
    let seen = Seen::default();
    let open = |digest| {
        let plain = Plain(seen.clone(), digest, Succession::Continue);
        Runner::new(client.reactor().clone(), plain)
    };
    open("digest-1")?.catch_up().await?;
    let gone = client.create_named(ph_examples::SPRINT, "Gone").await?;
    delete(&client, &gone.key()).await?;
    client.reactor().purge(&gone.header.id).await?;
    open("digest-1")?.catch_up().await?;
    let keys = seen.lock().unwrap().clone();
    let (ack, _) = keys.iter().find(|(_, purge)| *purge).unwrap().clone();
    rewrite(&client, "plain", |value| {
        value.as_object_mut().unwrap().remove("purgesThrough");
    })
    .await?;
    let mut batch = Commit::default();
    batch.put("processor.purge-acks", ack, json!(true));
    client.reactor().store().commit(batch).await?;
    open("digest-2")?.catch_up().await?;
    assert_eq!(*seen.lock().unwrap(), keys);

    // The next version goes on with the same keys, also after a reset.
    client.apply(&file, goal("two")).await?;
    open("digest-3")?.catch_up().await?;
    let all = seen.lock().unwrap().clone();
    assert_eq!(all.len(), keys.len() + 1);
    let last = open("digest-3")?;
    last.reset().await?;
    seen.lock().unwrap().clear();
    last.catch_up().await?;
    let again = seen.lock().unwrap().clone();
    assert!(!again.is_empty() && again.iter().all(|key| all.contains(key)));
    Ok(())
}
