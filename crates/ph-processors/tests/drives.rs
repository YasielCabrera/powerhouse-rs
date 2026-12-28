//! A factory has one processor for each drive, and each of them gets the
//! operations of the whole server that its filter selects.
use crate::every;
use crate::watched;
use every::{FILE, Log, client, delete, goal, link, received, runner, runner_with};
use ph_processors::{Result, Value, json};
use ph_sdk::{
    Action, DocumentKey,
    reactor::MemoryStore,
    system_models::{DRIVE, document_drive},
};
use ph_store::Store;
use std::{sync::Arc, time::Duration};
use watched::Watched;

#[tokio::test]
async fn every_drive_gets_what_its_filter_selects_on_the_whole_server() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let reactor = client.reactor().clone();
    let one = client.create_named(DRIVE, "One").await?.key();
    let two = client.create_named(DRIVE, "Two").await?.key();
    let file = client.create_named(FILE, "In a drive").await?.key();
    client.apply(&one, link("ADD", &one, &file)).await?;
    let (all, some) = (Log::default(), Log::default());
    let filter = json!({"filter":{"documentType":[FILE],"scope":["global"]}});
    let every = runner("every", &reactor, &all)?;
    let goals = runner_with("goals", &reactor, &some, filter)?;
    every.catch_up().await?;
    let outside = client.create_named(FILE, "In no drive").await?.key();
    client.apply(&outside, goal("alone")).await?;
    client.apply(&file, goal("together")).await?;
    every.catch_up().await?;
    goals.catch_up().await?;
    let got = received(&all, &one);
    assert_eq!(got.len() as u64, reactor.store().head().await?);
    assert_eq!(got, received(&all, &two));
    let expected = [&outside, &file].map(|key| json!([key.document_id, "SET_GOAL", 0]));
    assert_eq!(received(&some, &one), expected);
    assert_eq!(received(&some, &two), expected);

    // A new drive gets the history of the server, and a deleted one ends with
    // its deletion, whatever its filter selects.
    let three = client.create_named(DRIVE, "Three").await?.key();
    goals.catch_up().await?;
    assert_eq!(received(&some, &three), expected);
    delete(&client, &one).await?;
    client.apply(&file, goal("after the drive")).await?;
    goals.catch_up().await?;
    let last = json!([one.document_id, "DELETE_DOCUMENT", 3]);
    assert_eq!(received(&some, &one).last(), Some(&last));
    assert_eq!(received(&some, &one).len(), 3);
    assert_eq!(received(&some, &two).len(), 3);
    let calls = some.lock().unwrap();
    let mut own = calls.iter().filter(|call| call["drive"] == one.document_id);
    assert_eq!(own.next_back().unwrap()["method"], "closeDrive");
    Ok(())
}

#[tokio::test]
async fn a_processor_that_starts_now_begins_with_its_drive() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let file = client.create_named(FILE, "File").await?.key();
    let one = client.create_named(DRIVE, "One").await?.key();
    let log = Log::default();
    let runner = runner_with("now", client.reactor(), &log, json!({"current":true}))?;
    runner.catch_up().await?;
    client.apply(&file, goal("before")).await?;
    runner.catch_up().await?;
    let old = received(&log, &one).len();
    let two = client.create_named(DRIVE, "Two").await?.key();
    client.apply(&file, goal("after")).await?;
    runner.catch_up().await?;
    let got = received(&log, &two);
    assert_eq!(got.first().unwrap()[0], two.document_id);
    assert_eq!(got.last(), Some(&json!([file.document_id, "SET_GOAL", 1])));
    assert_eq!(received(&log, &one)[old..], got);
    Ok(())
}

/// The host waits after an error, and longer each time.
#[tokio::test]
async fn only_the_first_conflict_in_the_tables_is_tried_again_at_once() -> Result<()> {
    for conflicts in [1, 2] {
        let client = client(Arc::new(MemoryStore::default()))?;
        let drive = client.create_named(DRIVE, "Drive").await?.key();
        let (log, plain) = (Log::default(), Log::default());
        let options = json!({"positions":true,"conflicts":conflicts});
        let runner = runner_with("tables", client.reactor(), &log, options)?;
        assert_eq!(runner.step().await.is_ok(), conflicts == 1);
        let calls = log.lock().unwrap().clone();
        let tries = calls.iter().filter(|call| call["method"] == "conflict");
        assert_eq!(tries.count(), conflicts);
        runner.catch_up().await?;
        let other = every::runner("plain", client.reactor(), &plain)?;
        other.catch_up().await?;
        assert_eq!(received(&log, &drive), received(&plain, &drive));
    }
    Ok(())
}

/// A factory keeps what it knows about the drives between two events. It must
/// deliver the same as one that reads every drive again for each event.
/// The floor is the installation, and not the last start of the server.
#[tokio::test]
async fn a_clear_after_a_restart_delivers_the_same_again() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let old = client.create_named(DRIVE, "Old").await?.key();
    let log = Log::default();
    let open = || runner_with("now", client.reactor(), &log, json!({"current":true}));
    open()?.catch_up().await?;
    let new = client.create_named(DRIVE, "New").await?.key();
    let file = client.create_named(FILE, "File").await?.key();
    client.apply(&file, goal("one")).await?;
    open()?.catch_up().await?;
    let first = [&old, &new].map(|drive| received(&log, drive));
    assert!(!first[0].is_empty() && !first[1].is_empty());
    log.lock().unwrap().clear();
    let runner = open()?;
    runner.reset().await?;
    runner.catch_up().await?;
    assert_eq!([&old, &new].map(|drive| received(&log, drive)), first);
    Ok(())
}

/// A host that costs something while it runs stays off after a restart, until
/// there is something to deliver. Nothing gets lost.
#[tokio::test]
async fn a_host_on_demand_starts_only_for_work() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let drive = client.create_named(DRIVE, "Drive").await?.key();
    let file = client.create_named(FILE, "File").await?.key();
    let log = Log::default();
    let open = |code| runner_with("demand", client.reactor(), &log, json!({"onDemand":code}));
    let calls = || std::mem::take(&mut *log.lock().unwrap());
    let methods = |calls: &[Value]| {
        let methods = calls.iter().map(|call| call["method"].as_str());
        methods.map(|m| m.unwrap().to_owned()).collect::<Vec<_>>()
    };
    // The first start of a new factory has the history to deliver.
    open("one")?.catch_up().await?;
    assert_eq!(methods(&calls())[..2], ["openDrive", "deliver"]);
    let runner = open("one")?;
    for _ in 0..3 {
        runner.catch_up().await?;
    }
    assert_eq!(calls(), Vec::<Value>::new());
    client.apply(&file, goal("one")).await?;
    runner.catch_up().await?;
    let edit = calls();
    assert_eq!(methods(&edit), ["openDrive", "deliver"]);
    assert_eq!(edit[1]["rows"][0][0], file.document_id);
    // A new drive is found, also if no drive was open yet.
    let runner = open("one")?;
    runner.catch_up().await?;
    assert_eq!(calls(), Vec::<Value>::new());
    let second = client.create_named(DRIVE, "Second").await?.key();
    runner.catch_up().await?;
    let opened = calls();
    let opened = opened.iter().filter(|call| call["method"] == "openDrive");
    let opened: std::collections::BTreeSet<_> =
        opened.map(|call| call["drive"].as_str().unwrap()).collect();
    let both = [&drive, &second].map(|key| key.document_id.as_str());
    assert_eq!(opened, both.into());
    // The deletion of a drive is its last delivery, also in a new process.
    delete(&client, &second).await?;
    open("one")?.catch_up().await?;
    assert_eq!(methods(&calls()).last().unwrap(), "closeDrive");
    open("one")?.catch_up().await?;
    assert_eq!(calls(), Vec::<Value>::new());
    // Other code can have other processors, so it is asked once.
    for expected in [vec!["openDrive"], vec![]] {
        open("two")?.catch_up().await?;
        assert_eq!(methods(&calls()), expected);
    }
    // A guest that ended has to make its processors again before a clear.
    let runner = open("two")?;
    let one = runner.records().await?.remove(0);
    assert!(one.clearable);
    for _ in 0..2 {
        runner.rerun(&one.processor_id, 0, true).await?;
        runner.catch_up().await?;
        let cleared = methods(&calls());
        assert_eq!(cleared[..2], ["openDrive", "clearProcessor"]);
        assert_eq!(cleared.last().unwrap(), "deliver");
        runner.reset().await?;
        assert_eq!(methods(&calls()), ["openDrive"]);
        runner.catch_up().await?;
        assert_eq!(methods(&calls()).last().unwrap(), "deliver");
    }
    Ok(())
}

#[tokio::test]
async fn known_drives_deliver_the_same_as_drives_read_again() -> Result<()> {
    let client = client(Watched::new(Arc::new(MemoryStore::default())))?;
    let reactor = client.reactor().clone();
    let mut keys = vec![];
    for (kind, name) in [
        (DRIVE, "outer"),
        (DRIVE, "inner"),
        (DRIVE, "other"),
        (FILE, "a"),
        (FILE, "b"),
    ] {
        keys.push(client.create_named(kind, name).await?.key());
    }
    let [outer, inner, other, a, b] = keys.try_into().unwrap();
    let (kept, fresh) = (Log::default(), Log::default());
    let keeping = runner("kept", &reactor, &kept)?;
    keeping.catch_up().await?;
    runner("fresh", &reactor, &fresh)?.catch_up().await?;
    let steps = [
        (&inner, Some(link("ADD", &inner, &a))),
        (&outer, Some(link("ADD", &outer, &inner))),
        (&a, Some(goal("through two drives"))),
        (&b, Some(goal("in no drive"))),
        (&inner, Some(link("ADD", &inner, &b))),
        (&inner, Some(link("REMOVE", &inner, &b))),
        (&inner, Some(link("ADD", &inner, &b))),
        (
            &outer,
            Some(Action::new("SET_NAME", json!({"name":"Renamed"}))),
        ),
        (&inner, None),
        (&a, None),
        (&other, None),
        (&b, Some(goal("the end"))),
    ];
    let mut expected = received(&kept, &outer).len();
    for (n, (key, action)) in steps.into_iter().enumerate() {
        match action {
            Some(action) => {
                let job = reactor.execute(key, vec![action]).await?;
                job.ensure_applied()?;
            }
            None => delete(&client, key).await?,
        }
        if n % 5 == 4 {
            // Not a new event, and the documents are the same.
            reactor.rebuild(&outer).await?;
        }
        keeping.catch_up().await?;
        // Another process, which knows nothing yet.
        runner("fresh", &reactor, &fresh)?.catch_up().await?;
        assert_eq!(*kept.lock().unwrap(), *fresh.lock().unwrap(), "step {n}");
        // Links decide nothing, and no operation comes a second time.
        expected += 1;
        assert_eq!(received(&kept, &outer).len(), expected, "step {n}");
    }
    for gone in [&a, &other] {
        reactor.purge(&gone.document_id).await?;
    }
    client.apply(&b, goal("after a purge")).await?;
    keeping.catch_up().await?;
    runner("fresh", &reactor, &fresh)?.catch_up().await?;
    assert_eq!(*kept.lock().unwrap(), *fresh.lock().unwrap());
    Ok(())
}

/// The work for one edit depends on neither the documents nor the drives.
#[tokio::test]
async fn an_edit_changes_one_small_record() -> Result<()> {
    let mut work = vec![];
    for count in [10, 400] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let client = client(store.clone())?;
        let drive = client.create_named(DRIVE, "Drive").await?.key();
        let mut file = None;
        let mut links = vec![];
        for n in 0..count {
            let key = client.create_named(FILE, &format!("{n}")).await?.key();
            links.push(link("ADD", &drive, &key));
            file = Some(key);
        }
        let reactor = client.reactor();
        reactor.execute(&drive, links).await?.ensure_applied()?;
        for n in 0..count / 100 {
            client.create_named(DRIVE, &format!("Drive {n}")).await?;
        }
        let file = file.unwrap();
        let log = Log::default();
        let filter = json!({"filter":{"documentId":[file.document_id]}});
        let runner = runner_with("every", client.reactor(), &log, filter)?;
        runner.catch_up().await?;
        let mut steps = vec![];
        for edit in [goal("one"), goal("two")] {
            client.apply(&file, edit).await?;
            store.take();
            assert!(runner.step().await? > 0);
            let spent = store.take();
            steps.push(spent);
        }
        assert_eq!(steps[0], steps[1]);
        work.push(steps[0]);
    }
    let [small, large] = work.try_into().unwrap();
    assert_eq!((small.read, small.written), (large.read, large.written));
    // A position has more digits in the large store.
    assert!(large.bytes < small.bytes + 16, "{small:?} {large:?}");
    assert!(large.bytes < 400, "{large:?}");
    Ok(())
}

/// A file in a large drive costs the same reads as in a small one, for both
/// types of a drive.
#[tokio::test]
async fn a_new_file_costs_the_same_in_a_large_drive() -> Result<()> {
    for kind in [DRIVE, document_drive::ID] {
        let mut work = vec![];
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let client = client(store.clone())?;
        let drive = client.create_named(kind, "Drive").await?.key();
        let log = Log::default();
        let runner = runner("every", client.reactor(), &log)?;
        runner.catch_up().await?;
        let view = client.reactor().local().unrestricted();
        for count in [20, 200] {
            loop {
                let files = client.drive(&drive);
                files.create(FILE, "File", None).await?;
                let from = runner.checkpoint().await?.ordinal;
                let head = store.head().await?;
                store.take();
                runner.step().await?;
                // The guest asks for the state of each operation.
                for event in store.feed(from, 64).await? {
                    let stream = &event.stream;
                    let key = DocumentKey::new(&stream.document_id, &stream.branch);
                    let state = view.processor_state(&key, Some(event.ordinal)).await?;
                    assert!(state.is_some());
                }
                if head >= count * 3 {
                    work.push(store.take().read);
                    break;
                }
            }
        }
        assert_eq!(work[0], work[1], "{kind}");
    }
    Ok(())
}

/// One write sends several events. Only one of them brings something new.
#[tokio::test]
async fn a_running_processor_takes_its_lease_once_for_a_write() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let file = client.create_named(FILE, "File").await?.key();
    let log = Log::default();
    let runner = runner("every", client.reactor(), &log)?;
    runner.catch_up().await?;
    let stop = ph_processors::CancellationToken::new();
    let (running, done) = (runner.clone(), stop.clone());
    let task = tokio::spawn(async move { running.run(done).await });
    // The fence of a lease counts how often the lease was taken and given back.
    let fence = async || {
        store
            .get("$ph/lease", "processor/every")
            .await
            .map(|r| r.revision)
    };
    let start = std::time::Instant::now();
    let before = fence().await?;
    const WRITES: u64 = 20;
    for n in 0..WRITES {
        client.apply(&file, goal(n)).await?;
        let head = store.head().await?;
        assert!(runner.wait_through(head, Duration::from_secs(20)).await?);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.cancel();
    task.await??;
    // It also looks every two seconds.
    let ticks = start.elapsed().as_secs() / 2 + 2;
    let steps = (fence().await? - before) / 2;
    assert!(steps <= WRITES + ticks, "{steps} steps for {WRITES} writes");
    Ok(())
}

/// A guest that keeps its position beside its rows compares it only after a
/// start or a failure. A replay is another run, so an old position of the
/// guest hides nothing from it.
#[tokio::test]
async fn a_delivery_names_the_position_that_its_guest_keeps() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let drive = client.create_named(DRIVE, "Drive").await?.key();
    let file = client.create_named(FILE, "File").await?.key();
    let log = Log::default();
    let positions = |log: &Log| -> Vec<Value> {
        let mut log = log.lock().unwrap();
        log.drain(..).map(|call| call["position"].clone()).collect()
    };
    let filter = json!({"documentType":[FILE],"scope":["global"]});
    let record = json!({"positions":true,"onPurge":true,"filter":filter});
    let open = || runner_with("rows", client.reactor(), &log, record.clone());
    let mut runner = open()?;
    let edit = async |runner: &ph_processors::Runner, text: &str| -> Result<Value> {
        client.apply(&file, goal(text)).await?;
        runner.catch_up().await?;
        let mut all = positions(&log);
        assert_eq!(all.len(), 1, "{all:?}");
        Ok(all.remove(0))
    };
    let first = edit(&runner, "one").await?;
    let head = client.reactor().store().head().await?;
    assert_eq!(first["key"], format!("rows:{}:0", drive.document_id));
    assert_eq!(first["check"], true);
    assert_eq!(
        (&first["last"], &first["head"]),
        (&json!(head), &json!(head))
    );
    let second = edit(&runner, "two").await?;
    assert!(second["check"].is_null());
    assert_eq!(second["run"], first["run"]);
    runner = open()?;
    let third = edit(&runner, "three").await?;
    assert_eq!(third["check"], true);
    assert_eq!(third["run"], first["run"]);

    // Each way back begins a run that the guest does not know.
    let mut runs = vec![first["run"].clone()];
    for way in ["rewind", "reset", "rewind"] {
        match way {
            "reset" => runner.reset().await?,
            _ => runner.rewind(0).await?,
        }
        runner.catch_up().await?;
        let all = positions(&log);
        let run = all.last().expect("a delivery")["run"].clone();
        assert!(all.iter().all(|position| position["run"] == run));
        assert!(!runs.contains(&run), "{way}: {run} in {runs:?}");
        runs.push(run);
    }

    // A purge has a position of its own.
    delete(&client, &file).await?;
    client.reactor().purge(&file.document_id).await?;
    runner.catch_up().await?;
    let purge = positions(&log).pop().expect("the purge");
    let key = format!("rows:{}:0 purges", drive.document_id);
    assert_eq!(purge["key"], key);
    Ok(())
}
