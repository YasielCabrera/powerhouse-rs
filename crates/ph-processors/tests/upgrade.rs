//! A store of the version that delivered to a drive only its own documents. No
//! processor may lose, repeat or reorder an operation at the upgrade.
use ph_processors::{Result, Value, json};
use ph_sdk::{Client, DocumentKey, reactor::MemoryStore, system_models::DRIVE};
use ph_store::{Commit, Store};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering::SeqCst},
};
#[path = "common/every.rs"]
mod every;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
use every::{FILE, Log, client, delete, goal, link, received, runner, runner_with};
use watched::Watched;

struct Earlier {
    store: Arc<Watched>,
    client: Client,
    one: DocumentKey,
    two: DocumentKey,
    file: DocumentKey,
    /// They were in no drive.
    outside: DocumentKey,
    waiting: DocumentKey,
    /// More of them.
    others: Vec<DocumentKey>,
}
fn prefix() -> String {
    format!("{}/", hex::encode(Sha256::digest("every")))
}
impl Earlier {
    async fn new() -> Result<Self> {
        Self::with(0, 0).await
    }
    /// The second drive has a processor that failed after its creation.
    /// `edits` are more edits of `outside`.
    async fn with(edits: usize, others: usize) -> Result<Self> {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let client = client(store.clone())?;
        let two = client.create_named(DRIVE, "Two").await?.key();
        let parked = store.head().await?;
        let one = client.create_named(DRIVE, "One").await?.key();
        let mut files = vec![];
        for name in ["file", "outside", "waiting"] {
            let key = client.create_named(FILE, name).await?.key();
            client.apply(&key, goal(name)).await?;
            files.push(key);
        }
        let [file, outside, waiting] = files.try_into().unwrap();
        if edits > 0 {
            let edits = (0..edits).map(goal).collect();
            let job = client.reactor().execute(&outside, edits).await?;
            job.ensure_applied()?;
        }
        let mut more = vec![];
        for n in 0..others {
            let key = client.create_named(FILE, &n.to_string()).await?.key();
            more.push(key);
        }
        client.apply(&one, link("ADD", &one, &file)).await?;
        let at = store.head().await?;
        let mut batch = Commit::default();
        let row = |key: &DocumentKey, positions: Value, record: Value| {
            json!({"id":key.document_id,"branch":"main","documentType":DRIVE,
                "positions":positions,"joined":null,"failure":null,"removal":null,
                "owed":{},"records":{"0":record}})
        };
        let positions = json!({&one.document_id:at,&file.document_id:at});
        let record = json!({"index":0,"name":null,"cursor":null,"error":null,"floor":0,
            "runFrom":0,"owed":{}});
        let mut failed = record.clone();
        failed["cursor"] = json!({"ordinal":parked,"positions":{&two.document_id:parked}});
        failed["error"] = json!({"message":"broken","atMs":1});
        let rows = [
            (&one, row(&one, positions, record)),
            (&two, row(&two, json!({&two.document_id:at}), failed)),
        ];
        for (key, row) in rows {
            let name = format!("{}{}", prefix(), key.storage_key());
            batch.put("processor.drive", name, row);
        }
        batch.put(
            "processor.checkpoint",
            "every",
            json!({"revision":"1","ordinal":at,"state":{"installedAt":0},"processed":9,"purged":0}),
        );
        store.commit(batch).await?;
        Ok(Self {
            store,
            client,
            one,
            two,
            file,
            outside,
            waiting,
            others: more,
        })
    }
    /// The history of a document, as a processor gets it.
    async fn history(&self, key: &DocumentKey) -> Result<Vec<Value>> {
        let store = &self.store;
        let events = store.document(&key.document_id, "main", 0, 4096).await?;
        Ok(events
            .iter()
            .map(|event| {
                let operation = &event.payload["operation"];
                json!([
                    key.document_id,
                    operation["action"]["type"],
                    operation["index"]
                ])
            })
            .collect())
    }
    async fn progress(&self) -> Result<usize> {
        let rows = self.store.scan("processor.progress", "", None, 100);
        Ok(rows.await?.len())
    }
    async fn earlier_rows(&self) -> Result<Vec<Value>> {
        let rows = self.store.scan("processor.drive", "", None, 100).await?;
        Ok(rows.into_iter().map(|row| row.value).collect())
    }
}

#[tokio::test]
async fn a_processor_continues_and_gets_other_documents_whole() -> Result<()> {
    let e = Earlier::new().await?;
    let log = Log::default();
    let runner = runner("every", e.client.reactor(), &log)?;
    let before = runner.checkpoint().await?.ordinal;
    let listed = runner.records().await?;
    runner.catch_up().await?;
    assert_eq!(received(&log, &e.one), [json!(null); 0]);
    assert_eq!(runner.checkpoint().await?.ordinal, before);
    // A tool that reads the store before the first start shows the same.
    let now = runner.records().await?;
    assert_eq!(now.len(), 2);
    for (old, new) in listed.iter().zip(&now) {
        assert_eq!(old.processor_id, new.processor_id);
        assert_eq!((old.ordinal, &old.error), (new.ordinal, &new.error));
    }

    // A document of the drive goes on where it was.
    e.client.apply(&e.file, goal("next")).await?;
    runner.catch_up().await?;
    let mut expected = vec![e.history(&e.file).await?.pop().unwrap()];
    assert_eq!(received(&log, &e.one), expected);
    // Another document comes with everything that is older, but only once.
    for text in ["next", "last"] {
        e.client.apply(&e.outside, goal(text)).await?;
        runner.catch_up().await?;
    }
    expected.extend(e.history(&e.outside).await?);
    assert_eq!(received(&log, &e.one), expected);
    // So does one that somebody links, as before the upgrade.
    e.client
        .apply(&e.one, link("ADD", &e.one, &e.waiting))
        .await?;
    runner.catch_up().await?;
    expected.extend(e.history(&e.waiting).await?);
    expected.extend(e.history(&e.one).await?.pop());
    assert_eq!(received(&log, &e.one), expected);
    let new = e.client.create_named(FILE, "new").await?.key();
    e.client
        .apply(&e.one, link("REMOVE", &e.one, &e.waiting))
        .await?;
    e.client
        .apply(&e.one, link("ADD", &e.one, &e.waiting))
        .await?;
    runner.catch_up().await?;
    expected.extend(e.history(&new).await?);
    let own = e.history(&e.one).await?;
    expected.extend_from_slice(&own[own.len() - 2..]);
    assert_eq!(received(&log, &e.one), expected);

    // The processor that failed waits for its retry, and then misses nothing.
    assert!(received(&log, &e.two).is_empty());
    runner.retry("every").await?;
    runner.catch_up().await?;
    let got = received(&log, &e.two);
    let mut all = BTreeMap::<_, Vec<_>>::new();
    for row in &got {
        let id = row[0].as_str().unwrap().to_owned();
        all.entry(id).or_default().push(row.clone());
    }
    for key in [&e.one, &e.file, &e.outside, &e.waiting, &new] {
        assert_eq!(all.remove(&key.document_id), Some(e.history(key).await?));
    }
    assert!(all.is_empty(), "{all:?}");
    Ok(())
}

#[tokio::test]
async fn a_conversion_that_stops_loses_and_repeats_nothing() -> Result<()> {
    let e = Earlier::new().await?;
    e.client
        .apply(&e.outside, goal("while it was stopped"))
        .await?;
    let log = Log::default();
    let mut stops = 0;
    loop {
        // Every attempt is a new process, and it stops after some commits.
        let runner = runner("every", e.client.reactor(), &log)?;
        e.store.commits.store(1 + stops, SeqCst);
        let done = runner.catch_up().await;
        e.store.commits.store(usize::MAX, SeqCst);
        if done.is_ok() {
            break;
        }
        stops += 1;
        // The lease of a process that died ends after its time.
        let lease = e.store.get("$ph/lease", "processor/every").await?;
        let lease = serde_json::from_value(lease.value.unwrap())?;
        e.store.release_lease(&lease).await?;
        assert!(stops < 60);
    }
    // The rows, the checkpoint and the first delivery each need a commit.
    assert!(stops >= 3, "{stops}");
    let got = received(&log, &e.one);
    let mut expected = e.history(&e.outside).await?;
    // A handler can get a batch again if the write after it failed.
    assert!(got.len().is_multiple_of(expected.len()));
    let last = got[got.len() - expected.len()..].to_vec();
    assert_eq!(last, expected);
    e.client.apply(&e.outside, goal("more")).await?;
    runner("every", e.client.reactor(), &log)?
        .catch_up()
        .await?;
    expected = e.history(&e.outside).await?;
    assert_eq!(received(&log, &e.one).last(), expected.last());
    assert_eq!(received(&log, &e.one).len(), got.len() + 1);
    Ok(())
}

#[tokio::test]
async fn an_earlier_row_ends_with_its_use_and_names_nothing_erased() -> Result<()> {
    let e = Earlier::new().await?;
    // The processors of another branch, which have no place any more.
    let draft = DocumentKey::new(&e.one.document_id, "draft");
    let mut row = e.earlier_rows().await?;
    row.retain(|row| row["id"] == e.one.document_id);
    let mut row = row.pop().unwrap();
    row["branch"] = json!("draft");
    let mut batch = Commit::default();
    let name = format!("{}{}", prefix(), draft.storage_key());
    batch.put("processor.drive", name, row);
    e.store.commit(batch).await?;

    let log = Log::default();
    let runner = runner("every", e.client.reactor(), &log)?;
    runner.catch_up().await?;
    assert_eq!(e.earlier_rows().await?.len(), 2);
    e.client.apply(&e.outside, goal("next")).await?;
    runner.catch_up().await?;
    assert_eq!(e.progress().await?, 1);
    delete(&e.client, &e.outside).await?;
    e.client.reactor().purge(&e.outside.document_id).await?;
    e.client.apply(&e.waiting, goal("next")).await?;
    runner.catch_up().await?;
    assert_eq!(e.progress().await?, 1);
    delete(&e.client, &e.file).await?;
    e.client.reactor().purge(&e.file.document_id).await?;
    runner.catch_up().await?;
    let rows = json!(e.earlier_rows().await?).to_string();
    assert!(!rows.contains(&e.file.document_id));
    // The deletion of a drive takes its row away.
    delete(&e.client, &e.two).await?;
    runner.catch_up().await?;
    assert_eq!(e.earlier_rows().await?.len(), 1);
    // After a replay from the start nobody asks what came before the upgrade.
    let old = received(&log, &e.one).len();
    runner.rerun("every", 0, false).await?;
    runner.catch_up().await?;
    assert!(e.earlier_rows().await?.is_empty());
    assert_eq!(e.progress().await?, 0);
    let got = received(&log, &e.one);
    let ids = |rows: &[Value]| rows.iter().filter(|r| r[1] == "SET_GOAL").count();
    assert_eq!(ids(&got[old..]), 2);
    Ok(())
}

#[tokio::test]
async fn a_long_history_goes_on_where_it_stopped() -> Result<()> {
    let e = Earlier::with(1_200, 0).await?;
    let log = Log::default();
    let r = e.client.reactor();
    e.client.apply(&e.outside, goal("next")).await?;
    let failed = runner_with("every", r, &log, json!({"stopAt":2}))?;
    assert!(failed.catch_up().await.is_err());
    let history = e.history(&e.outside).await?;
    assert_eq!(received(&log, &e.one), history[..1_000]);
    runner("every", r, &log)?.catch_up().await?;
    assert_eq!(received(&log, &e.one), history);
    Ok(())
}

#[tokio::test]
async fn the_first_edit_of_an_old_document_costs_the_same_each_time() -> Result<()> {
    let e = Earlier::with(0, 40).await?;
    let log = Log::default();
    let runner = runner("every", e.client.reactor(), &log)?;
    // Both processors have an earlier row then.
    runner.retry("every").await?;
    runner.catch_up().await?;
    let mut costs = vec![];
    for key in &e.others {
        e.client.apply(key, goal("first")).await?;
        e.store.take();
        runner.step().await?;
        let work = e.store.take();
        costs.push((work.read, work.written, work.bytes / 100));
    }
    assert_eq!(costs[1], costs[39], "{costs:?}");
    Ok(())
}
