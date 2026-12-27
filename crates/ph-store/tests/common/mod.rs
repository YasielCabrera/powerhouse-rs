use ph_store::{
    Append, Commit, Deleted, Keys, MAX_JSON_DEPTH, MAX_PAGE, MemoryStore, Record, Result, Snapshot,
    Store, StoreError, Stream,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Barrier;

pub fn append(doc: &str, branch: &str, scope: &str, index: u64) -> Append {
    Append {
        stream: Stream::new(doc, branch, scope),
        index,
        operation_id: format!("op-{index}"),
        payload: json!({"order":index, "nul":"\0", "text":"速度⚡"}),
        source_peer: Some("ts/connect".into()),
    }
}

/// A delete keeps the revision of a record for the guards, and `forget` does
/// not.
async fn forgotten_records_leave_nothing(a: Arc<dyn Store>, b: Arc<dyn Store>) -> Result<()> {
    let left = async |namespace: &str| -> Result<Vec<String>> {
        let rows = b.export().await?.records.into_iter();
        let rows = rows.filter(|row| row.namespace == namespace);
        Ok(rows.map(|row| row.key).collect())
    };
    let names: Vec<_> = (0..260).map(|n| format!("{n:03}")).collect();
    let mut batch = Commit::default();
    for name in &names {
        batch.put("done", name, json!("x".repeat(20)));
    }
    batch.put("done", "large", json!("x".repeat(1_500_000)));
    batch
        .put("done", "live", json!(1))
        .put("other", "000", json!(1));
    a.commit(batch).await?;
    let mut batch = Commit::default();
    for name in &names[..130] {
        batch.delete("done", name);
    }
    a.commit(batch).await?;

    // Each page looks at a limited number of records, also at live ones.
    let (mut gone, mut after, mut pages) = (Vec::new(), None, 0);
    loop {
        let page = b.deleted("done", after.as_deref(), 50).await?;
        assert!(page.keys.len() <= 50);
        gone.extend(page.keys);
        pages += 1;
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    assert_eq!(pages, 6);
    let expected = names[..130].iter().map(|name| (name.clone(), 2));
    assert!(gone.iter().cloned().eq(expected));
    assert_eq!(b.deleted("nobody", None, 5).await?, Deleted::default());
    assert!(b.deleted("done", None, 0).await.is_err());

    // A guard that fails keeps all of them.
    let mut batch = Commit::default();
    batch
        .guard("done", "001", 1)
        .forget("done", "001")
        .forget("done", "live");
    assert!(b.commit(batch).await.unwrap_err().is_conflict());
    assert_eq!(b.get("done", "001").await?.revision, 2);
    // Deleted ones, live ones, a missing one and one that is there twice.
    let mut batch = Commit::default();
    for name in &names {
        batch.forget("done", name);
    }
    batch
        .guard("done", "001", 2)
        .forget("done", "large")
        .forget("done", "missing")
        .forget("done", "001")
        .put("done", "new", json!(1));
    assert_eq!(a.commit(batch).await?.revisions, [1]);
    assert_eq!(left("done").await?, ["live", "new"]);
    assert_eq!(left("other").await?, ["000"]);
    assert_eq!(b.get("done", "001").await?, Record::default());
    assert_eq!(b.get("done", "live").await?.value, Some(json!(1)));
    assert!(b.lookup("done", &["001", "large"]).await?.is_empty());
    assert_eq!(b.scan("done", "", None, 9).await?.len(), 2);
    assert_eq!(b.deleted("done", None, 50).await?, Deleted::default());

    // The record begins again, for a guard too.
    let mut batch = Commit::default();
    batch.guard("done", "001", 0).put("done", "001", json!(2));
    assert_eq!(a.commit(batch).await?.revisions, [1]);
    let mut batch = Commit::default();
    batch.forget("done", "001").delete("done", "001");
    assert!(matches!(a.commit(batch).await, Err(StoreError::Invalid(_))));
    let mut batch = Commit::default();
    batch.forget("$ph/lease", "projector");
    assert!(matches!(a.commit(batch).await, Err(StoreError::Invalid(_))));
    let mut batch = Commit::default();
    for name in ["001", "live", "new"] {
        batch.forget("done", name);
    }
    batch.forget("other", "000");
    a.commit(batch).await?;
    assert!(left("done").await?.is_empty());

    // A name that nobody uses again goes away with its fence.
    let first = a.acquire_lease("instance/1", "one", 60_000).await?;
    let mut batch = Commit::default();
    batch.renew(&first, first.expires_at_ms + 1);
    b.commit(batch).await?;
    let mut batch = Commit::default();
    batch.retire(&first);
    assert!(a.commit(batch).await.is_err(), "somebody renewed it");
    let mut batch = Commit::default();
    batch.retire(&a.lease("instance/1").await?.unwrap());
    a.commit(batch).await?;
    assert_eq!(b.get("$ph/lease", "instance/1").await?.revision, 0);
    let mut batch = Commit::default();
    batch.renew(&first, first.expires_at_ms + 2);
    assert!(a.commit(batch).await.is_err(), "it began again");
    Ok(())
}

pub async fn contract(a: Arc<dyn Store>, b: Arc<dyn Store>) -> Result<()> {
    assert_eq!(a.get("jobs", "alpha").await?, Record::default());
    let mut batch = Commit::default();
    let mut late = append("one", "main", "global", 1);
    late.operation_id = "op-0".into();
    late.payload["skip"] = json!(1);
    late.source_peer = None;
    batch
        .guard("jobs", "alpha", 0)
        .put("jobs", "alpha", json!({"ready":true}))
        .put("jobs", "alpha", Value::Null)
        .put("jobs", "beta", json!(0))
        .delete("jobs", "beta")
        .append(append("one", "main", "global", 0))
        .append(append("two", "next", "auth", 0))
        .append(append("one", "main", "auth", 0))
        .append(append("one", "next", "global", 0))
        .append(late.clone());
    let r = a.commit(batch).await?;
    assert_eq!(r.head, 5);
    assert_eq!(r.revisions, [1, 2, 1, 2]);
    assert_eq!(r.ordinals, [1, 2, 3, 4, 5]);
    assert_eq!(b.head().await?, 5);
    let feed = a.feed(0, 5).await?;
    assert_eq!(
        b.collection(&["one", "one"], "main", 1, 5, 20).await?,
        [feed[2].clone(), feed[4].clone()]
    );
    assert_eq!(
        a.collection(&["one", "two"], "next", 0, 5, 1).await?,
        [feed[1].clone()]
    );
    assert!(a.collection(&[], "next", 0, 5, 1).await?.is_empty());
    assert!(a.collection(&["one"], "next", 4, 4, 1).await?.is_empty());
    assert!(b.collection(&["two"], "main", 0, 5, 1).await?.is_empty());
    assert!(b.collection(&["two"], "next", 0, 1, 1).await?.is_empty());
    assert!(a.collection(&[""], "next", 0, 2, 1).await.is_err());
    assert!(a.collection(&[], "next", 0, 5, 0).await.is_err());
    let names = (0..550).map(|n| format!("q{n}")).collect::<Vec<_>>();
    let mut selected = names.iter().map(String::as_str).collect::<Vec<_>>();
    selected.extend(["one", "two"]);
    selected.extend(["alpha", "alpha", "beta", "zulu"]);
    let live = b.lookup("jobs", &selected).await?;
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].key, "alpha");
    assert_eq!(live[0].value, Value::Null);
    assert_eq!(live[0].revision, 2);
    assert!(b.lookup("jobs", &[]).await?.is_empty());
    assert!(b.lookup("jobs", &[""]).await.is_err());
    assert_eq!(
        b.collection(&selected, "next", 0, 5, 1).await?,
        [feed[1].clone()]
    );
    assert_eq!(b.events_at(&[7, 3, 2, 2, 1]).await?, feed[..3]);
    assert_eq!(
        a.events_at(&(1..=576).rev().collect::<Vec<_>>()).await?,
        feed
    );
    assert!(a.events_at(&[]).await?.is_empty());
    assert!(a.events_at(&[0]).await.is_err());
    assert!(a.events_at(&[u64::MAX]).await.is_err());
    let mut probe = vec!["absent".to_owned(); 257];
    assert!(!b.has_operations("one", "main", &probe).await?);
    probe.push("op-0".into());
    assert!(b.has_operations("one", "main", &probe).await?);
    assert!(!b.has_operations("two", "main", &probe).await?);
    assert!(!b.has_operations("one", "main", &[]).await?);
    assert_eq!(
        b.document("one", "main", 1, 5)
            .await?
            .iter()
            .map(|r| r.ordinal)
            .collect::<Vec<_>>(),
        [3, 5]
    );
    assert_eq!(b.stream(&late.stream, 1, 10).await?, [late.at(5)]);
    assert_eq!(
        a.feed(2, 1).await?,
        [append("one", "main", "auth", 0).at(3)]
    );
    assert_eq!(
        b.get("jobs", "alpha").await?,
        Record {
            revision: 2,
            value: Some(Value::Null)
        }
    );
    assert_eq!(
        b.get("jobs", "beta").await?,
        Record {
            revision: 2,
            value: None
        }
    );
    assert_eq!(b.scan("jobs", "", None, 5).await?.len(), 1);
    let snapshot = a.export().await?;
    let snapshot_bytes = serde_json::to_vec(&snapshot).unwrap();
    assert_eq!(
        snapshot,
        serde_json::from_slice::<Snapshot>(&snapshot_bytes).unwrap()
    );

    let mut stale = Commit::default();
    stale
        .guard("jobs", "beta", 0)
        .append(append("one", "main", "global", 2))
        .delete("jobs", "alpha");
    assert!(b.commit(stale).await.unwrap_err().is_conflict());
    let mut stale = Commit::default();
    stale
        .expect_stream(Stream::new("one", "main", "auth"), 0)
        .delete("jobs", "alpha")
        .append(append("one", "main", "global", 2));
    assert!(a.commit(stale).await.unwrap_err().is_conflict());
    let mut stale = Commit::default();
    stale
        .append(append("three", "main", "global", 0))
        .append(append("one", "main", "global", 0))
        .delete("jobs", "alpha");
    assert!(a.commit(stale).await.unwrap_err().is_conflict());
    assert_eq!(snapshot, b.export().await?);
    assert!(a.restore(snapshot.clone()).await.unwrap_err().is_conflict());
    let mut bad = snapshot.clone();
    bad.events[0].index = 4;
    assert!(MemoryStore::default().restore(bad).await.is_err());
    let mut bad = snapshot.clone();
    bad.events.swap(0, 1);
    assert!(bad.validate().is_err());
    let mut bad = snapshot.clone();
    bad.purged.push("one".to_owned());
    assert!(bad.validate().is_err());
    let mut bad = snapshot.clone();
    bad.head += 1;
    assert!(bad.validate().is_err());
    let mut bad = snapshot.clone();
    bad.records.push(bad.records[0].clone());
    assert!(bad.validate().is_err());

    let mut keys = Commit::default();
    for key in [
        "a/1",
        "a/2",
        "A/3",
        "aZZ",
        "a%_x",
        "a%_y",
        "a/🦀",
        "a/Ξ",
        "a/",
        "a/É",
        "a/α",
        "a/𐀀",
        "\u{d7ff}a",
        "\u{e000}a",
        "\u{10FFFF}",
        "\u{10FFFF}β",
        "a' OR TRUE",
    ] {
        keys.put("order", key, json!(key));
    }
    a.commit(keys).await?;
    let mut page = Vec::<String>::new();
    loop {
        let part = b
            .scan("order", "a/", page.last().map(String::as_str), 2)
            .await?;
        if part.is_empty() {
            break;
        }
        page.extend(part.into_iter().map(|e| e.key));
        assert!(page.len() < 20);
    }
    assert_eq!(
        page,
        ["a/", "a/1", "a/2", "a/É", "a/Ξ", "a/α", "a/𐀀", "a/🦀"]
    );
    assert_eq!(b.scan("order", "a%_", None, 100).await?.len(), 2);
    assert_eq!(b.scan("order", "a%_", Some("b"), 100).await?.len(), 0);
    assert_eq!(b.scan("order", "\u{10FFFF}", None, 100).await?.len(), 2);
    assert_eq!(b.scan("order", "\u{d7ff}", None, 100).await?.len(), 1);
    assert!(b.scan("order", "", None, 0).await.is_err());
    let keys = |namespace, start: &str, end: &str| Keys {
        namespace,
        start: start.into(),
        end: end.into(),
    };
    let mut seen = Vec::new();
    let ranges = [
        keys("order", "a/É", "a/𐀀"),
        keys("order", "z", "a"),
        keys("missing", "", "z"),
        keys("order", "", "a/1"),
    ];
    b.visit(&ranges, &mut |range, entry| seen.push((range, entry.key)))
        .await?;
    let text = seen.iter().map(|(n, key)| (*n, key.as_str()));
    let expected = [(0, "a/É"), (0, "a/Ξ"), (0, "a/α")];
    let (first, rest) = seen.split_at(3.min(seen.len()));
    assert!(text.take(3).eq(expected), "{first:?}");
    assert!(rest.iter().all(|(n, key)| *n == 3 && key.as_str() < "a/1"));
    assert!(rest.iter().any(|(_, key)| key == "a/"));
    assert!(
        b.visit(&[keys("order", "", "")], &mut |_, _| {})
            .await
            .is_err()
    );
    visit_shows_one_commit(a.clone(), b.clone()).await?;
    forgotten_records_leave_nothing(a.clone(), b.clone()).await?;
    assert!(b.feed(0, MAX_PAGE + 1).await.is_err());
    assert!(a.feed(u64::MAX, 1).await.is_err());
    assert!(b.get("jobs", "bad\0key").await.is_err());
    assert!(a.get("jobs", &"x".repeat(2049)).await.is_err());
    let mut batch = Commit::default();
    batch
        .put("order", "x", Value::Null)
        .append(append("", "main", "global", 0));
    assert!(b.commit(batch).await.is_err());
    assert_eq!(a.get("order", "x").await?, Record::default());
    let mut deep = json!(1);
    for _ in 0..MAX_JSON_DEPTH {
        deep = Value::Array(vec![deep]);
    }
    let mut values = Commit::default();
    let precise = json!([1.2345678901234567, f64::MAX, f64::MIN_POSITIVE, u64::MAX]);
    values
        .put("numbers", "roundtrip", precise.clone())
        .put("depth", "allowed", deep.clone());
    a.commit(values).await?;
    assert_eq!(b.get("numbers", "roundtrip").await?.value, Some(precise));
    assert_eq!(b.get("depth", "allowed").await?.value, Some(deep.clone()));
    let bytes = serde_json::to_vec(&a.export().await?).unwrap();
    serde_json::from_slice::<Snapshot>(&bytes)
        .unwrap()
        .validate()?;
    let mut values = Commit::default();
    values.put("depth", "denied", Value::Array(vec![deep]));
    assert!(matches!(
        a.commit(values).await,
        Err(StoreError::Invalid(_))
    ));
    assert_eq!(b.get("depth", "denied").await?, Record::default());

    let lease = a.acquire_lease("projector", "a", 60_000).await?;
    let mut invalid = Commit::default();
    invalid.delete("$ph/lease", "projector");
    assert!(matches!(
        b.commit(invalid).await,
        Err(StoreError::LeaseLost(_))
    ));
    let mut forged = lease.clone();
    forged.fence += 1;
    forged.owner = "b".into();
    let mut invalid = Commit::default();
    invalid.guard("$ph/lease", "projector", lease.fence).put(
        "$ph/lease",
        "projector",
        json!(forged),
    );
    assert!(b.commit(invalid).await.unwrap_err().is_conflict());
    assert!(
        b.acquire_lease("projector", "a", 60_000)
            .await
            .unwrap_err()
            .is_conflict()
    );
    let next = b.renew_lease(&lease, 60_000).await?;
    assert!(next.fence > lease.fence);
    let mut stale = Commit::default();
    stale
        .fence(&lease)
        .put("stats", "unauthorized", json!(true));
    assert!(matches!(
        a.commit(stale).await,
        Err(StoreError::LeaseLost(_))
    ));
    let active = a.export().await?;
    let restored = MemoryStore::default();
    restored.restore(active).await?;
    let mut stale = Commit::default();
    stale.fence(&next);
    assert!(matches!(
        restored.commit(stale).await,
        Err(StoreError::LeaseLost(_))
    ));
    let replacement = restored.acquire_lease("projector", "b", 60_000).await?;
    assert!(replacement.fence > next.fence);
    let mut valid = Commit::default();
    valid.fence(&next).put("stats", "valid", json!(true));
    a.commit(valid).await?;
    b.release_lease(&next).await?;
    assert!(a.renew_lease(&next, 60_000).await.is_err());
    let lease = b.acquire_lease("projector", "b", 200).await?;
    ph_rt::time::sleep(std::time::Duration::from_millis(220)).await;
    let mut stale = Commit::default();
    stale
        .fence(&lease)
        .put("stats", "unauthorized", json!(true));
    assert!(matches!(
        a.commit(stale).await,
        Err(StoreError::LeaseLost(_))
    ));
    assert_eq!(b.get("stats", "unauthorized").await?, Record::default());
    // The same owner can continue a lease that has ended, but only once.
    let resumed = b.resume_lease(&lease, 60_000).await?;
    assert_eq!(resumed.fence, lease.fence + 1);
    assert!(
        a.resume_lease(&lease, 60_000)
            .await
            .unwrap_err()
            .is_conflict()
    );
    assert!(
        a.resume_lease(&resumed, 60_000)
            .await
            .unwrap_err()
            .is_conflict()
    );
    let lease = b.renew_lease(&resumed, 200).await?;
    ph_rt::time::sleep(std::time::Duration::from_millis(220)).await;
    let replacement = a.acquire_lease("projector", "a", 60_000).await?;
    assert!(replacement.fence > lease.fence);
    a.release_lease(&replacement).await?;
    // The other process has already left, and that changes nothing.
    assert!(
        b.resume_lease(&lease, 60_000)
            .await
            .unwrap_err()
            .is_conflict()
    );

    let mut purge = Commit::default();
    purge.purge("one").delete("jobs", "alpha");
    a.commit(purge.clone()).await?;
    b.commit(purge).await?;
    assert!(b.is_purged("one").await?);
    assert!(!b.has_operations("one", "main", &["op-0".into()]).await?);
    assert!(a.document("one", "next", 0, 100).await?.is_empty());
    assert_eq!(
        b.feed(0, 10)
            .await?
            .iter()
            .map(|r| r.ordinal)
            .collect::<Vec<_>>(),
        [2]
    );
    assert_eq!(a.head().await?, 5);
    let mut stale = Commit::default();
    stale
        .append(append("one", "brand-new", "global", 0))
        .put("jobs", "alpha", json!("oops"));
    assert!(matches!(b.commit(stale).await, Err(StoreError::Purged(_))));
    assert!(a.get("jobs", "alpha").await?.value.is_none());
    let mut valid = Commit::default();
    valid.append(append("two", "next", "auth", 1));
    assert_eq!(a.commit(valid).await?.ordinals, [6]);
    let current = a.export().await?;
    let restored = MemoryStore::default();
    restored.restore(current.clone()).await?;
    assert_eq!(current, restored.export().await?);
    race(a.clone(), b.clone()).await?;
    fenced_races(a.clone(), b.clone()).await?;
    consistent_snapshots(a.clone(), b.clone()).await?;
    large_batch(a.as_ref(), b.as_ref()).await?;
    a_long_history_is_gone_at_once(a, b).await
}

async fn race(a: Arc<dyn Store>, b: Arc<dyn Store>) -> Result<()> {
    let gate = Arc::new(Barrier::new(3));
    let mut attempts = Vec::new();
    for (i, db) in [a.clone(), b.clone()].into_iter().enumerate() {
        let gate = gate.clone();
        attempts.push(ph_rt::spawn(async move {
            let row = db.get("pointer", "root").await?;
            let mut job = Commit::default();
            job.guard("pointer", "root", row.revision)
                .append(append(&format!("winner-{i}"), "main", "global", 0))
                .put("pointer", "root", json!(i));
            gate.wait().await;
            db.commit(job).await
        }));
    }
    gate.wait().await;
    let mut success = 0;
    for t in attempts {
        match t.await.unwrap() {
            Ok(_) => success += 1,
            Err(e) => assert!(e.is_conflict(), "{e}"),
        }
    }
    assert_eq!(success, 1);
    let pointer = a.get("pointer", "root").await?.value.unwrap();
    assert_eq!(
        b.feed(6, 100).await?,
        [append(&format!("winner-{pointer}"), "main", "global", 0).at(7)]
    );

    let mut workers = vec![];
    for i in 0..12 {
        let db = if i % 2 == 0 { a.clone() } else { b.clone() };
        workers.push(ph_rt::spawn(async move {
            for j in 0..4 {
                let mut batch = Commit::default();
                batch.append(append(&format!("writer-{i}"), "main", "global", j));
                let receipt = db.commit(batch).await?;
                let page = db.feed(7, 100).await?;
                assert_eq!(page.last().unwrap().ordinal, page.len() as u64 + 7);
                assert!(page.last().unwrap().ordinal >= receipt.head);
            }
            Ok::<_, StoreError>(())
        }));
    }
    for w in workers {
        w.await.unwrap()?;
    }
    assert_eq!(a.head().await?, 55);
    assert_eq!(a.export().await?, b.export().await?);
    Ok(())
}

async fn fenced_races(a: Arc<dyn Store>, b: Arc<dyn Store>) -> Result<()> {
    let (x, y) = tokio::join!(
        a.acquire_lease("shared", "process-a", 60_000),
        b.acquire_lease("shared", "process-b", 60_000),
    );
    let winner = match (x, y) {
        (Ok(lease), Err(e)) | (Err(e), Ok(lease)) if e.is_conflict() => lease,
        result => panic!("expected one lease holder, got {result:?}"),
    };
    let mut stale = Commit::default();
    stale.fence(&winner).put("delivery", "cursor", json!(1));
    a.release_lease(&winner).await?;
    let next = b.acquire_lease("shared", &winner.owner, 60_000).await?;
    assert!(next.fence > winner.fence);
    assert!(matches!(
        b.commit(stale).await,
        Err(StoreError::LeaseLost(_))
    ));
    assert_eq!(a.get("delivery", "cursor").await?, Record::default());
    a.release_lease(&next).await?;

    let mut purge = Commit::default();
    purge.purge("purge-race");
    let mut write = Commit::default();
    write.append(append("purge-race", "main", "global", 0));
    let (deleted, appended) = tokio::join!(a.commit(purge), b.commit(write.clone()));
    deleted?;
    assert!(matches!(appended, Ok(_) | Err(StoreError::Purged(_))));
    assert!(b.is_purged("purge-race").await?);
    assert!(a.document("purge-race", "main", 0, 100).await?.is_empty());
    assert!(matches!(a.commit(write).await, Err(StoreError::Purged(_))));
    Ok(())
}

async fn consistent_snapshots(a: Arc<dyn Store>, b: Arc<dyn Store>) -> Result<()> {
    let gate = Arc::new(Barrier::new(2));
    let writer = gate.clone();
    let task = ph_rt::spawn(async move {
        writer.wait().await;
        for index in 0..16 {
            let mut change = Commit::default();
            change
                .guard("snapshot", "count", index)
                .put("snapshot", "count", json!(index + 1))
                .append(append("snapshot-doc", "main", "global", index));
            a.commit(change).await?;
            ph_rt::yield_now().await;
        }
        Result::Ok(())
    });
    gate.wait().await;
    for _ in 0..16 {
        let image = b.export().await?;
        image.validate()?;
        let count = image
            .events
            .iter()
            .filter(|e| e.stream.document_id == "snapshot-doc")
            .count() as u64;
        let record = image
            .records
            .iter()
            .find(|r| r.namespace == "snapshot" && r.key == "count");
        assert_eq!(record.map_or(0, |r| r.revision), count);
        if let Some(record) = record {
            assert_eq!(record.value, Some(json!(count)));
        }
        ph_rt::yield_now().await;
    }
    task.await.unwrap()?;
    assert_eq!(b.get("snapshot", "count").await?.revision, 16);
    Ok(())
}

/// Cross multiple read and write chunks, including a stale guard in the
/// last chunk. A single commit may contain new and existing keys and streams.
async fn large_batch(a: &dyn Store, b: &dyn Store) -> Result<()> {
    let mut seed = Commit::default();
    let mut batch = Commit::default();
    let mut expected_revisions = Vec::new();
    let mut events = Vec::new();
    for i in (0..257).rev() {
        let key = format!("bulk-{i:03}");
        let first = u64::from(i % 3 == 0);
        if first != 0 {
            seed.put("bulk", &key, json!(i))
                .append(append(&key, "main", "global", 0));
        }
        let row = append(&key, "main", "global", first);
        batch
            .guard("bulk", &key, first)
            .put("bulk", &key, json!({"i": i}))
            .expect_stream(row.stream.clone(), first)
            .append(row.clone());
        expected_revisions.push(first + 1);
        events.push(row);
        if i % 11 == 0 {
            batch.delete("bulk", &key);
            expected_revisions.push(first + 2);
        }
    }
    let before = a.commit(seed).await?.head;
    let saved = b.export().await?;
    let mut wrong = batch.clone();
    wrong.guards[0].2 += 1;
    assert!(b.commit(wrong).await.unwrap_err().is_conflict());
    let mut wrong = batch.clone();
    wrong.streams[0].1 += 1;
    assert!(b.commit(wrong).await.unwrap_err().is_conflict());
    assert_eq!(saved, b.export().await?);

    let receipt = a.commit(batch).await?;
    assert_eq!(receipt.revisions, expected_revisions);
    assert_eq!(
        receipt.ordinals,
        (before + 1..=before + 257).collect::<Vec<_>>()
    );
    let rows = events
        .into_iter()
        .zip(&receipt.ordinals)
        .map(|(e, &n)| e.at(n))
        .collect::<Vec<_>>();
    assert_eq!(b.feed(before, 300).await?, rows);
    assert_eq!(b.scan("bulk", "", None, 300).await?.len(), 257 - 24);
    let mut purge = Commit::default();
    for i in 0..257 {
        purge.purge(format!("unused-{i}"));
    }
    purge.purge("bulk-256").purge("bulk-256");
    assert_eq!(b.commit(purge).await?.head, receipt.head);
    assert!(a.is_purged("unused-256").await?);
    let mut stale = Commit::default();
    for event in &rows {
        stale.expect_stream(event.stream.clone(), event.index + 1);
    }
    stale.put("bulk", "unexpected", json!(true));
    assert!(matches!(a.commit(stale).await, Err(StoreError::Purged(_))));
    assert_eq!(b.get("bulk", "unexpected").await?, Record::default());
    let image = b.export().await?;
    image.validate()?;
    assert_eq!(a.export().await?, image);
    Ok(())
}

/// A store may delete the rows of a purge later, and nobody sees that.
async fn a_long_history_is_gone_at_once(a: Arc<dyn Store>, b: Arc<dyn Store>) -> Result<()> {
    let mut write = Commit::default();
    for index in 0..600 {
        write.append(append("long", "main", "global", index));
        write.append(append("long", "draft", "global", index));
    }
    write.append(append("short", "main", "global", 0));
    let ordinals = a.commit(write).await?.ordinals;
    let (first, last) = (ordinals[0], ordinals[1200]);
    let hidden = async |store: &dyn Store| -> Result<()> {
        let left = store.feed(first - 1, 10).await?;
        let left = left.iter().map(|event| event.ordinal);
        assert!(left.eq([last]));
        let both = ["long", "short"];
        let found = store.collection(&both, "main", first - 1, last, 10).await?;
        assert_eq!(found.len(), 1);
        assert_eq!(store.events_at(&[last - 1, last]).await?.len(), 1);
        assert!(store.document("long", "draft", 0, 10).await?.is_empty());
        let stream = Stream::new("long", "main", "global");
        assert!(store.stream(&stream, 0, 10).await?.is_empty());
        Ok(())
    };
    let mut purge = Commit::default();
    a.commit(purge.purge("long").clone()).await?;
    hidden(b.as_ref()).await?;
    let image = b.export().await?;
    image.validate()?;
    let mut write = Commit::default();
    write.append(append("long", "main", "global", 600));
    assert!(matches!(b.commit(write).await, Err(StoreError::Purged(_))));

    // Another process goes on with it.
    let mut pages = 0;
    while b.purge_rest().await? {
        hidden(a.as_ref()).await?;
        pages += 1;
        assert!(pages < 9, "it does not end");
    }
    assert!(!a.purge_rest().await?);
    assert_eq!(a.export().await?, image);
    Ok(())
}

/// A value moves between two ranges, and a third one is longer than a page.
/// No visit may see the value twice, or not at all.
async fn visit_shows_one_commit(a: Arc<dyn Store>, b: Arc<dyn Store>) -> Result<()> {
    let mut many = Commit::default();
    for n in 0..1500 {
        many.put("moves", format!("b/{n:04}"), json!(n));
    }
    a.commit(many.put("moves", "a/value", json!(0)).clone())
        .await?;
    let range = |start: &str| Keys {
        namespace: "moves",
        start: format!("{start}/"),
        end: format!("{start}0"),
    };
    let ranges = [range("a"), range("b"), range("c")];
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = done.clone();
    let writer = ph_rt::spawn(async move {
        let mut sides = ["a/value", "c/value"];
        while !stop.load(std::sync::atomic::Ordering::SeqCst) {
            let mut change = Commit::default();
            change
                .delete("moves", sides[0])
                .put("moves", sides[1], json!(1));
            a.commit(change).await?;
            sides.reverse();
            ph_rt::yield_now().await;
        }
        Result::Ok(())
    });
    for _ in 0..20 {
        let mut counts = [0; 3];
        b.visit(&ranges, &mut |range, _| counts[range] += 1).await?;
        assert_eq!((counts[0] + counts[2], counts[1]), (1, 1500));
    }
    done.store(true, std::sync::atomic::Ordering::SeqCst);
    writer.await.expect("the writer")
}
