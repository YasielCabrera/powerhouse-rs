use anyhow::{Context, Result, ensure};
use ph_sdk::{
    Action, Admission, Archive, Client, DocumentKey, GLOBAL, Grant, OperationFilter, Principal,
    Reactor,
};
use ph_wire::Row;
use serde_json::json;

#[tokio::test]
async fn a_copy_of_an_archive_is_a_document_of_its_own() -> Result<()> {
    let client = Client::new(Reactor::memory(ph_examples::registry()?)?);
    let plan = client.create_named(ph_examples::SPRINT, "Plan").await?;
    let goal = |goal: &str| Action::new("SET_GOAL", json!({"goal": goal}));
    client.apply(&plan.key(), goal("Then")).await?;
    let file = client.export(&plan.key()).await?.encode()?;
    client.apply(&plan.key(), goal("Now")).await?;

    let copy = client
        .import_copy(Archive::decode(&file)?, "Earlier plan")
        .await?;
    assert_ne!(copy.key(), plan.key());
    assert_eq!(copy.header.name, "Earlier plan");
    assert_eq!(copy.state["global"]["goal"], "Then");
    let filter = OperationFilter::default();
    let rows = client.read().operations(&copy.key(), &filter).await?;
    assert!(
        rows.iter()
            .all(|row| row.operation.action.kind != "SET_GOAL")
    );
    // The document of the file stays as it is, and both can change.
    client.apply(&copy.key(), goal("Later")).await?;
    let plan = client.read().require(&plan.key()).await?;
    assert_eq!(plan.state["global"]["goal"], "Now");

    // Only the operations count.
    let other = json!({"global": {"goal": "Never"}});
    for state in [None, Some(other)] {
        let mut file = Archive::decode(&file)?;
        file.state = state;
        let copy = client.import_copy(file, "Plan").await?;
        assert_eq!(copy.state["global"]["goal"], "Then");
    }
    // A rule refused this one, and the store of the file knows why.
    let mut file = Archive::decode(&file)?;
    let last = file.operations.get_mut("global").unwrap().last_mut();
    last.unwrap().denied_reason = Some("missing grant".into());
    let copy = client.import_copy(file, "Plan").await?;
    assert_ne!(copy.state["global"]["goal"], "Then");
    Ok(())
}

fn client(change: impl FnOnce(&mut ph_reactor::Config)) -> Result<Client> {
    let mut config = ph_reactor::Config::default();
    change(&mut config);
    let reactor = Reactor::builder(ph_examples::registry()?).config(config);
    Ok(Client::new(reactor.build()?))
}
fn usual() -> Result<Client> {
    client(|_| {})
}
fn goal(goal: impl std::fmt::Display) -> Action {
    Action::new("SET_GOAL", json!({"goal": goal.to_string()}))
}
/// A new document with this many edits after its first two operations.
async fn plan(client: &Client, edits: usize) -> Result<DocumentKey> {
    let plan = client.create_named(ph_examples::SPRINT, "Plan").await?;
    let edits: Vec<_> = (0..edits).map(goal).collect();
    for edits in edits.chunks(4000) {
        client
            .reactor()
            .execute(&plan.key(), edits.to_vec())
            .await?;
    }
    Ok(plan.key())
}
async fn file(edits: usize) -> Result<Vec<u8>> {
    let client = usual()?;
    let key = plan(&client, edits).await?;
    client.export(&key).await?.encode()
}
/// Quick edits have times that are ahead of the clock, because each one is later
/// than the one before. An edit after this is later than all of the file.
async fn pass_the_times_of(file: &[u8]) -> Result<()> {
    let operations = Archive::decode(file)?.operations;
    let times = operations.values().flatten().map(|op| &op.timestamp_utc_ms);
    let last = times.max().context("an empty file")?.clone();
    while Action::new("NOOP", json!({})).timestamp_utc_ms <= last {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    Ok(())
}
async fn is_complete(client: &Client, file: &[u8]) -> Result<()> {
    let file = Archive::decode(file)?;
    let there = client.export(&file.key()?).await?;
    ensure!(there.operations == file.operations, "other operations");
    ensure!(there.state == file.state, "another state");
    Ok(())
}
/// The import fails, and the store is as before it, also without a job.
async fn refused(client: &Client, file: Archive) -> Result<String> {
    let before = client.reactor().store().export().await?;
    let error = client.import_archive(file).await.err();
    let after = client.reactor().store().export().await?;
    ensure!(json!(before) == json!(after), "it stored something");
    Ok(format!("{:#}", error.context("the file was imported")?))
}

#[tokio::test]
async fn a_history_that_is_longer_than_a_job_comes_back() -> Result<()> {
    let file = file(10_000).await?;
    let client = usual()?;
    let mut events = client.reactor().subscribe();
    let imported = client.import_bytes(&file).await?;
    assert_eq!(imported.document.state["global"]["goal"], "9999");
    is_complete(&client, &file).await?;
    // Nobody can see a part of it, because one job has all.
    let mut jobs = std::collections::BTreeSet::new();
    while let Ok(event) = events.try_recv() {
        if let ph_reactor::Event::Job { id, .. } = event {
            jobs.insert(id);
        }
    }
    assert_eq!(jobs.len(), 1);
    Ok(())
}

#[tokio::test]
async fn only_an_import_can_be_longer_than_a_job() -> Result<()> {
    let source = usual()?;
    let key = plan(&source, 12).await?;
    let file = source.export(&key).await?.encode()?;
    let filter = OperationFilter::default();
    let rows: Vec<Row> = source.read().operations(&key, &filter).await?;
    let actions: Vec<_> = rows
        .iter()
        .map(|row| row.operation.action.clone())
        .collect();
    let from = |channel: &str| Admission::Peer {
        channel: channel.into(),
        document_type: ph_examples::SPRINT.into(),
    };
    for (setting, small) in [("maxActions", true), ("maxJobBytes", false)] {
        let client = client(|config| match small {
            true => config.max_actions = 10,
            false => config.max_job_bytes = 4096,
        })?;
        let refuses = |error: Option<anyhow::Error>| {
            let error = format!("{:#}", error.context("it was stored")?);
            ensure!(error.contains(setting), "{error}");
            anyhow::Ok(())
        };
        let reactor = client.reactor();
        // The names that an import uses give a caller nothing.
        for peer in ["other", "archive"] {
            refuses(reactor.ingest(peer, &rows).await.err())?;
            let sent = reactor.submit_as(&key, actions.clone(), from(peer));
            refuses(sent.await.err())?;
        }
        let subject = source.reactor().subject();
        let sent = reactor.submit_as(&key, actions.clone(), Admission::Client(subject));
        refuses(sent.await.err())?;
        client.import_bytes(&file).await?;
        is_complete(&client, &file).await?;
    }
    Ok(())
}

#[tokio::test]
async fn undone_edits_and_permissions_come_back() -> Result<()> {
    let source = usual()?;
    let key = source
        .create_named(ph_examples::SPRINT, "Plan")
        .await?
        .key();
    let anyone = Grant::read("readers", Principal::Anyone, "*");
    let owner = source.owner_grant();
    source.apply(&key, goal("One")).await?;
    source.sharing(&key).initialize(vec![owner, anyone]).await?;
    for n in 0..4 {
        source.apply(&key, goal(n)).await?;
        source.undo(&key, GLOBAL).await?;
        source.rename(&key, &format!("Plan {n}")).await?;
        let more = Grant::read(&format!("more-{n}"), Principal::Anyone, GLOBAL);
        source.sharing(&key).set(more).await?;
    }
    source.redo(&key, GLOBAL).await?;
    let file = source.export(&key).await?.encode()?;
    let client = client(|config| config.max_actions = 10)?;
    let imported = client.import_bytes(&file).await?;
    assert_eq!(imported.rejected, 0);
    is_complete(&client, &file).await
}

#[tokio::test]
async fn a_refused_file_stores_nothing() -> Result<()> {
    let client = client(|config| {
        config.max_actions = 10;
        config.max_job_bytes = 16 << 10;
        config.max_state_bytes = Some(4096);
        config.max_import_bytes = 1 << 20;
    })?;
    let file = file(33).await?;
    let last = |file: &mut Archive| file.operations.get_mut("global").unwrap().pop().unwrap();
    let mut other = Archive::decode(&file)?;
    let mut row = last(&mut other);
    row.hash = "other".into();
    other.operations.get_mut("global").unwrap().push(row);
    let error = refused(&client, other).await?;
    assert!(error.starts_with("HashMismatchError"), "{error}");

    // The state is right, and the last edit has the signature of another one.
    let mut other = Archive::decode(&file)?;
    let mut row = last(&mut other);
    let rows = other.operations.get_mut("global").unwrap();
    row.action.context.clone_from(&rows[0].action.context);
    rows.push(row);
    let error = refused(&client, other).await?;
    assert!(error.contains("InvalidSignature"), "{error}");

    let long = usual()?;
    let key = plan(&long, 12).await?;
    long.apply(&key, goal("x".repeat(8192))).await?;
    let error = refused(&client, long.export(&key).await?).await?;
    let limit = "node.limits.maxStateBytes is 4096";
    assert!(error.contains(limit), "{error}");

    // No peer could take this operation.
    long.apply(&key, goal("x".repeat(16 << 10))).await?;
    let error = refused(&client, long.export(&key).await?).await?;
    let limit = "node.limits.maxJobBytes is 16384";
    assert!(error.contains(limit), "{error}");

    long.apply(&key, goal("x".repeat(1 << 20))).await?;
    let file = long.export(&key).await?.encode()?;
    let error = client.import_bytes(&file).await.err();
    let error = error.context("the file was imported")?.to_string();
    let limit = "node.limits.maxImportBytes is 1048576";
    assert!(error.contains(limit), "{error}");
    Ok(())
}

#[tokio::test]
async fn an_import_into_a_read_only_document_does_not_store_it_twice() -> Result<()> {
    #[derive(Default, serde::Serialize, serde::Deserialize, ph_sdk::ModelType)]
    struct Later {
        goal: String,
    }
    let file = file(33).await?;
    let client = usual()?;
    client.import_bytes(&file).await?;
    // This server only has a later version of the model.
    let next = ph_sdk::ModelBuilder::new(ph_examples::SPRINT, "Sprint", 9, Later::default());
    let mut registry = ph_sdk::Registry::new();
    registry.register(next.build()?)?;
    let builder = Reactor::builder(registry);
    let reactor = builder.store(client.reactor().store().clone()).build()?;
    let archive = Archive::decode(&file)?;
    let rows = archive.operations.values().flatten();
    let actions = rows.map(|row| row.action.clone()).collect();
    let kind = ph_examples::SPRINT.to_owned();
    let key = archive.key()?;
    let imported = reactor.import_history(&key, kind, actions).await?;
    assert_eq!(imported.rejected, 0);
    let jobs = reactor.store().get("reactor.job", &imported.handle.id);
    let result = &jobs.await?.value.context("no receipt")?["result"];
    assert_eq!(
        (&result["readOnly"], &result["duplicates"]),
        (&json!(true), &json!(35))
    );
    assert_eq!(
        (&result["operations"], &result["outcomes"]),
        (&json!([]), &json!({}))
    );
    Ok(())
}

#[tokio::test]
async fn a_refused_import_leaves_the_document_as_it_was() -> Result<()> {
    let source = usual()?;
    let key = plan(&source, 0).await?;
    let short = source.export(&key).await?.encode()?;
    let edits = (0..33).map(goal).collect();
    source.reactor().execute(&key, edits).await?;
    let long = source.export(&key).await?.encode()?;

    // The edits here are later than the ones of the file, and they are too many
    // to move.
    let client = client(|config| config.max_rewind = 3)?;
    client.import_bytes(&short).await?;
    pass_the_times_of(&long).await?;
    for n in 0..6 {
        client.apply(&key, goal(n)).await?;
    }
    let error = refused(&client, Archive::decode(&long)?).await?;
    assert!(error.starts_with("ExcessiveReshuffleError"), "{error}");
    Ok(())
}

#[tokio::test]
async fn an_import_keeps_later_edits_and_can_come_again() -> Result<()> {
    let source = usual()?;
    let key = plan(&source, 0).await?;
    let beginning = source.export(&key).await?.encode()?;
    source.apply(&key, goal("There")).await?;
    // A reducer refuses two of them.
    for _ in 0..2 {
        let missing = Action::new("COMPLETE_TASK", json!({"id": "missing"}));
        source.reactor().execute(&key, vec![missing]).await?;
        source.apply(&key, goal("There again")).await?;
    }
    let file = source.export(&key).await?.encode()?;
    pass_the_times_of(&file).await?;

    let client = usual()?;
    client.import_bytes(&beginning).await?;
    for n in 0..3 {
        client.apply(&key, goal(format!("here {n}"))).await?;
    }
    let mut stored = vec![];
    for _ in 0..2 {
        let imported = client.import_bytes(&file).await?;
        assert_eq!(imported.rejected, 2);
        assert_eq!(imported.document.state["global"]["goal"], "here 2");
        stored.push(client.export(&key).await?.operations);
    }
    assert!(stored[0] == stored[1]);
    // The next edit finds the document as the import left it.
    client.apply(&key, goal("Last")).await?;
    let document = client.read().require(&key).await?;
    assert_eq!(document.state["global"]["goal"], "Last");
    Ok(())
}
