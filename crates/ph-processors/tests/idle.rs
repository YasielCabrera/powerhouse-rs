//! A processor without work costs nothing, also after many purges.
use ph_processors::{CancellationToken, Commit, Delivery, Processor, Result, Runner, Value, json};
use ph_rt::duty::{Budget, Duty, Next};
use ph_sdk::{Client, DocumentKey, reactor::MemoryStore, system_models::DRIVE};
use std::{
    sync::{Arc, Mutex, atomic::Ordering::SeqCst},
    time::Duration,
};
#[path = "common/every.rs"]
mod every;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
use every::{FILE, Log, client, delete, goal, received, runner};
use watched::{Watched, Work};

async fn erased(client: &Client) -> Result<DocumentKey> {
    let key = client.create_named(FILE, "Erased").await?.key();
    delete(client, &key).await?;
    client.reactor().purge(&key.document_id).await?;
    Ok(key)
}

#[tokio::test(start_paused = true)]
async fn an_idle_processor_leaves_the_store_alone() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    client.create_named(DRIVE, "Drive").await?;
    erased(&client).await?;
    let log = Log::default();
    let every = runner("every", client.reactor(), &log)?;
    let plain = Runner::new(client.reactor().clone(), Plain::default())?;
    for runner in [every, plain] {
        let stop = CancellationToken::new();
        let task = tokio::spawn({
            let (runner, stop) = (runner.clone(), stop.clone());
            async move { runner.run(stop).await }
        });
        let head = client.reactor().store().head().await?;
        assert!(runner.wait_through(head, Duration::from_secs(20)).await?);
        // It settles after the first step.
        tokio::time::sleep(Duration::from_secs(1)).await;
        store.take();
        store.take_reads();
        store.commits.store(0, SeqCst);
        tokio::time::sleep(Duration::from_secs(10)).await;
        let spent = store.take();
        let nothing = Work {
            read: 0,
            written: 0,
            bytes: 0,
        };
        assert_eq!(spent, nothing);
        assert_eq!(store.take_reads(), 0);
        store.commits.store(usize::MAX, SeqCst);
        // It still reacts at once.
        let file = client.create_named(FILE, "File").await?.key();
        client.apply(&file, goal("awake")).await?;
        let head = client.reactor().store().head().await?;
        assert!(runner.wait_through(head, Duration::from_secs(1)).await?);
        stop.cancel();
        task.await??;
    }
    Ok(())
}

#[tokio::test]
async fn erased_documents_cost_nothing_in_a_step() -> Result<()> {
    let mut work = Vec::<[Work; 4]>::new();
    for count in [0, 1_000] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let client = client(store.clone())?;
        client.create_named(DRIVE, "Drive").await?;
        let file = client.create_named(FILE, "File").await?.key();
        for _ in 0..count {
            erased(&client).await?;
        }
        let log = Log::default();
        let every = runner("every", client.reactor(), &log)?;
        let plain = Runner::new(client.reactor().clone(), Plain::default())?;
        every.catch_up().await?;
        plain.catch_up().await?;
        store.take();
        let mut spent = Vec::new();
        for edit in [None, Some(goal("one more"))] {
            if let Some(edit) = edit {
                client.apply(&file, edit).await?;
            }
            for runner in [&every, &plain] {
                store.take();
                runner.step().await?;
                let work = store.take();
                spent.push(Work { bytes: 0, ..work });
            }
        }
        work.push(spent.try_into().unwrap());
    }
    assert_eq!(work[0], work[1]);
    Ok(())
}

#[tokio::test]
async fn a_purge_reaches_a_processor_once() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let client = client(store.clone())?;
    let drive = client.create_named(DRIVE, "Drive").await?.key();
    let early = erased(&client).await?;
    let (log, seen) = (Log::default(), Arc::default());
    let step = async || -> Result<()> {
        // Every round is a new process.
        runner("every", client.reactor(), &log)?.catch_up().await?;
        let plain = Plain(Arc::clone(&seen));
        let plain = Runner::new(client.reactor().clone(), plain)?;
        plain.catch_up().await?;
        Ok(())
    };
    step().await?;
    let file = client.create_named(FILE, "File").await?.key();
    // The server is stopped: a purge comes between other operations.
    client.apply(&file, goal("before")).await?;
    let late = erased(&client).await?;
    client.apply(&file, goal("after")).await?;
    step().await?;
    // This time the purge is the last thing that happened.
    let last = erased(&client).await?;
    step().await?;
    step().await?;
    let expected: Vec<_> = [early, late, last]
        .into_iter()
        .map(|key| key.document_id)
        .collect();
    let purged: Vec<_> = received(&log, &drive)
        .into_iter()
        .filter(|row| row[1] == "PURGE_DOCUMENT")
        .map(|row| row[0].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(purged, expected);
    assert_eq!(*seen.lock().unwrap(), expected);
    // A rebuild keeps what is erased, and a plain processor has nothing of it.
    let plain = Runner::new(client.reactor().clone(), Plain(Arc::clone(&seen)))?;
    plain.reset().await?;
    plain.catch_up().await?;
    assert_eq!(*seen.lock().unwrap(), expected);
    Ok(())
}

/// The acknowledgements of the version before are read once.
#[tokio::test]
async fn an_earlier_store_gets_only_the_purges_that_it_missed() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let reactor = client.reactor();
    let seen = Arc::<Mutex<Vec<String>>>::default();
    let open = || Runner::new(reactor.clone(), Plain(Arc::clone(&seen)));
    open()?.catch_up().await?;
    let (one, two) = (erased(&client).await?, erased(&client).await?);
    let store = reactor.store();
    let mut old = store.get("processor.checkpoint", "plain").await?;
    let mut value = old.value.take().unwrap();
    for field in ["purgesThrough", "layout"] {
        value.as_object_mut().unwrap().remove(field);
    }
    let identity = json!(["plain", "1", two.document_id, 0]).to_string();
    let ack = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(identity));
    let mut batch = Commit::default();
    batch
        .put("processor.checkpoint", "plain", value)
        .put("processor.purge-acks", ack, json!(true));
    store.commit(batch).await?;
    open()?.catch_up().await?;
    open()?.catch_up().await?;
    assert_eq!(*seen.lock().unwrap(), [one.document_id]);
    Ok(())
}

/// A processor of the host itself, without a factory.
#[derive(Default)]
struct Plain(Arc<Mutex<Vec<String>>>);
#[ph_processors::async_trait]
impl Processor for Plain {
    fn name(&self) -> &str {
        "plain"
    }
    async fn process(&self, delivery: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
        if delivery.event.is_none() {
            let id = delivery.key.document_id.clone();
            self.0.lock().unwrap().push(id);
        }
        Ok(())
    }
}

/// A purge that comes while a step looks for purges belongs to the next step.
#[tokio::test(start_paused = true)]
async fn a_purge_during_a_step_arrives_once() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let drive = client.create_named(DRIVE, "Drive").await?.key();
    let mut files = vec![];
    for n in 0..60 {
        let key = client.create_named(FILE, &n.to_string()).await?.key();
        delete(&client, &key).await?;
        files.push(key.document_id);
    }
    let log = Log::default();
    let runner = runner("every", client.reactor(), &log)?;
    runner.catch_up().await?;
    for (n, pair) in files.chunks(2).enumerate() {
        client.reactor().purge(&pair[0]).await?;
        // Each read takes a moment now, so the second purge comes at another
        // place of the step in each round.
        store.slow.store(true, SeqCst);
        let step = tokio::spawn({
            let runner = runner.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                runner.step().await
            }
        });
        tokio::time::sleep(Duration::from_millis(20 * n as u64 + 10)).await;
        client.reactor().purge(&pair[1]).await?;
        step.await??;
        store.slow.store(false, SeqCst);
        runner.catch_up().await?;
    }
    let purged: Vec<_> = received(&log, &drive)
        .into_iter()
        .filter(|row| row[1] == "PURGE_DOCUMENT")
        .map(|row| row[0].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(purged, files);
    Ok(())
}

/// A host can end between any two passes, so each round is a new process.
#[tokio::test]
async fn passes_of_one_row_deliver_the_same_as_the_endless_loop() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let one = client.create_named(DRIVE, "One").await?.key();
    let two = client.create_named(DRIVE, "Two").await?.key();
    let file = client.create_named(FILE, "File").await?.key();
    for n in 0..5 {
        client.apply(&file, goal(n)).await?;
    }
    erased(&client).await?;
    delete(&client, &two).await?;
    let (whole, parts) = (Log::default(), Log::default());
    runner("whole", client.reactor(), &whole)?
        .catch_up()
        .await?;
    let purged = Arc::<Mutex<Vec<String>>>::default();
    let mut rounds = 0;
    for name in ["every", "plain"] {
        loop {
            let runner = match name {
                "every" => runner("parts", client.reactor(), &parts)?,
                _ => Runner::new(client.reactor().clone(), Plain(purged.clone()))?,
            };
            rounds += 1;
            match Duty::pass(&runner, &Budget::new(1, 1)).await? {
                Next::Now => assert!(rounds < 200, "it does not end"),
                next => {
                    assert!(matches!(next, Next::Change(_)));
                    break;
                }
            }
        }
    }
    assert!(rounds > 20, "{rounds} rounds are no small passes");
    assert!(!received(&whole, &one).is_empty());
    for drive in [&one, &two] {
        assert_eq!(received(&parts, drive), received(&whole, drive));
    }
    assert_eq!(purged.lock().unwrap().len(), 1);
    Ok(())
}
