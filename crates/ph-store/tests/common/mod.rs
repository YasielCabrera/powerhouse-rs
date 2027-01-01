use ph_store::{
    Append, Commit, Deleted, Keys, Lease, MAX_JSON_DEPTH, MAX_PAGE, MemoryStore, Moved, Record,
    Result, Scan, Snapshot, Store, StoreError, Stream,
    transfer::{Line, Page, copy},
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};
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

/// The owner of a lease crashed while the clock was a day ahead. `length` is the
/// time that it asked for, which an earlier version does not tell.
pub async fn take_with_a_wrong_clock(
    store: &dyn Store,
    name: &str,
    length: Option<u64>,
) -> Result<Lease> {
    // Each owner has a name of its own, also in tests at the same time.
    static OWNERS: AtomicU64 = AtomicU64::new(0);
    let owner = format!("gone {}", OWNERS.fetch_add(1, Relaxed));
    let (revision, _) = ph_store::stored_lease(store, name).await?;
    let lease = Lease {
        name: name.into(),
        owner,
        fence: revision + 1,
        expires_at_ms: store.now_ms().await? + 86_400_000,
    };
    let mut batch = Commit::default();
    batch.acquire(&lease);
    if let Some(length) = length {
        batch.lease_length(&lease, length);
    }
    store.commit(batch).await?;
    Ok(lease)
}
async fn a_wrong_clock_costs_one_lease(store: &dyn Store) -> Result<()> {
    const LENGTH: u64 = 200;
    let take = || store.acquire_lease("clock", "new", 60_000);
    let refused = async || matches!(take().await, Err(StoreError::Conflict(_)));
    let wait = async || ph_rt::time::sleep(std::time::Duration::from_millis(LENGTH)).await;
    let late = take_with_a_wrong_clock(store, "clock", Some(LENGTH)).await?;
    assert!(refused().await);
    wait().await;
    assert!(store.lease_left(&late).await?.is_zero());
    // The owner lives after all.
    let mut renewal = Commit::default();
    renewal
        .renew(&late, late.expires_at_ms)
        .lease_length(&late, LENGTH);
    store.commit(renewal).await?;
    assert!(refused().await);
    wait().await;
    let taken = take().await?;
    assert_eq!((&*taken.owner, taken.fence), ("new", late.fence + 3));
    // Its right end counts, with the time that it asked for.
    assert!(refused().await);
    assert!(store.lease_left(&taken).await?.as_secs() > 50);
    // An earlier version reads the record. It knows only these fields.
    let record = store.get("$ph/lease", "clock").await?.value.unwrap();
    let fields: Vec<_> = record.as_object().unwrap().keys().collect();
    assert_eq!(fields, ["expiresAtMs", "fence", "name", "owner"]);
    store.release_lease(&taken).await?;
    assert_eq!(store.get("$ph/lease-length", "clock").await?.revision, 0);

    // And it writes one without the length.
    let old = take_with_a_wrong_clock(store, "clock", None).await?;
    assert!(refused().await);
    wait().await;
    assert!(refused().await);
    store.release_lease(&old).await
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
    let named = [
        ("jobs", "beta"),
        ("jobs", "zulu"),
        ("jobs", "alpha"),
        ("other", "alpha"),
        ("jobs", "beta"),
    ];
    let (records, purged) = b.records(&named, &["one", "nobody"]).await?;
    let record = |revision, value| Record { revision, value };
    assert_eq!(
        records,
        [
            record(2, None),
            record(0, None),
            record(2, Some(Value::Null)),
            record(0, None),
            record(2, None)
        ]
    );
    assert_eq!(purged, [false, false]);
    let many: Vec<_> = names.iter().map(|name| ("jobs", name.as_str())).collect();
    assert_eq!(b.records(&many, &[]).await?.0.len(), many.len());
    assert!(b.records(&[("jobs", "")], &[]).await.is_err());
    let mut texts = vec![];
    let mut each = |key: &str, revision: u64, text: &str| {
        texts.push((key.to_owned(), revision, text.to_owned()));
    };
    b.lookup_text("jobs", &selected, &mut each).await?;
    assert_eq!(texts, [("alpha".to_owned(), 2, "null".to_owned())]);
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
    several_scans_equal_each_of_them(b.as_ref()).await?;
    short_ranges_equal_a_visit(b.as_ref()).await?;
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
    a_wrong_clock_costs_one_lease(a.as_ref()).await?;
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
    let (_, purged) = b.records(&[], &["nobody", "one"]).await?;
    assert_eq!(purged, [false, true]);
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
    a_moved_store_only_reads(a.as_ref(), b.as_ref()).await?;
    race(a.clone(), b.clone()).await?;
    fenced_races(a.clone(), b.clone()).await?;
    consistent_snapshots(a.clone(), b.clone()).await?;
    large_batch(a.as_ref(), b.as_ref()).await?;
    a_long_history_is_gone_at_once(a, b).await
}

/// The mark is in the store, so `b` sees it as well as `a`.
async fn a_moved_store_only_reads(a: &dyn Store, b: &dyn Store) -> Result<()> {
    let mark = Moved {
        to: "https://new.example".into(),
        id: "move-1".into(),
        at: 1,
        target: None,
    };
    let before = a.export().await?;
    let mut close = Commit::default();
    close.close(&mark);
    a.commit(close.clone()).await?;
    assert_eq!(Moved::read(b).await?.as_ref(), Some(&mark));
    assert!(a.commit(close).await.unwrap_err().is_conflict());

    let head = b.head().await?;
    let mut writes: [Commit; 5] = Default::default();
    writes[0].put("jobs", "late", json!(1));
    writes[1].append(append("late", "main", "global", 0));
    writes[2].purge("one");
    writes[3].forget("jobs", "alpha");
    // One allowed change does not open the door for another one.
    writes[4]
        .put("runtime.duties", "x", json!(1))
        .put("jobs", "late", json!(1));
    for write in writes {
        for store in [a, b] {
            let refused = store.commit(write.clone()).await.unwrap_err();
            assert!(matches!(&refused, StoreError::Moved(to) if *to == mark.to));
        }
    }
    // What a server notes about itself is no data of the store.
    let mut note = Commit::default();
    note.put("runtime.duties", "x", json!(1));
    b.commit(note).await?;
    let mut note = Commit::default();
    note.forget("runtime.duties", "x");
    b.commit(note).await?;
    assert_eq!(b.head().await?, head);
    // The copy is not closed.
    assert_eq!(b.export().await?, before);
    // And each server of it keeps its lease.
    let lease = b.acquire_lease("moved", "server", 5000).await?;
    let lease = b.renew_lease(&lease, 5000).await?;
    b.release_lease(&lease).await?;

    let mut open = Commit::default();
    open.reopen();
    b.commit(open.clone()).await?;
    assert!(a.commit(open).await.unwrap_err().is_conflict());
    assert_eq!(Moved::read(a).await?, None);
    let mut write = Commit::default();
    write.put("jobs", "late", json!(1));
    a.commit(write).await?;
    let mut write = Commit::default();
    write.forget("jobs", "late");
    b.commit(write).await.map(drop)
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

async fn several_scans_equal_each_of_them(store: &dyn Store) -> Result<()> {
    let scan = |namespace, prefix, after| Scan {
        namespace,
        prefix,
        after,
    };
    let scans = [
        scan("order", "a/", None),
        scan("order", "a/", Some("a/É")),
        // A key before the prefix, one behind it, and one that nobody has.
        scan("order", "a%_", Some("A")),
        scan("order", "a%_", Some("b")),
        scan("order", "a/", Some("a/3")),
        scan("missing", "a/", None),
        scan("jobs", "a", None),
        scan("order", "a' OR TRUE", None),
        scan("order", "\u{d7ff}", None),
        // These have no first key behind them.
        scan("order", "\u{10FFFF}", None),
        scan("order", "", Some("a/")),
    ];
    for limit in [1, 2, 100] {
        let mut expected = vec![];
        for scan in &scans {
            let page = store.scan(scan.namespace, scan.prefix, scan.after, limit);
            expected.push(page.await?);
        }
        for count in [0, 1, 2, 9, scans.len()] {
            let found = store.scans(&scans[..count], limit).await?;
            assert_eq!(found, expected[..count], "{count} scans for {limit}");
        }
    }
    assert_eq!(store.scans(&scans[..1], 100).await?[0].len(), 8);
    assert!(store.scans(&scans, 0).await.is_err());
    assert!(
        store
            .scans(&[scans[0], scan("a\0", "a", None)], 1)
            .await
            .is_err()
    );
    Ok(())
}

/// The ranges overlap, come in another order than their keys and can be empty.
async fn short_ranges_equal_a_visit(store: &dyn Store) -> Result<()> {
    let range = |namespace, start: &str, end: &str| Keys {
        namespace,
        start: start.into(),
        end: end.into(),
    };
    let ranges = [
        range("order", "a/", "a0"),
        range("order", "a", "b"),
        range("missing", "a", "b"),
        range("order", "", "\u{10FFFF}"),
        range("order", "a/2", "a/É"),
    ];
    for count in 0..=ranges.len() {
        let (mut found, mut expected) = (vec![], vec![]);
        let ranges = &ranges[..count];
        store
            .visit_short(ranges, &mut |range, entry| found.push((range, entry)))
            .await?;
        store
            .visit(ranges, &mut |range, entry| expected.push((range, entry)))
            .await?;
        assert_eq!(found, expected, "{count} ranges");
        assert_eq!(found.is_empty(), count == 0);
    }
    let invalid = [range("a\0", "a", "b")];
    assert!(store.visit_short(&invalid, &mut |_, _| {}).await.is_err());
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
        // A store can answer short ranges in another way, also if one is long.
        for short in [&[range("c"), range("a")][..], &ranges] {
            let (mut found, mut all) = (vec![], vec![]);
            b.visit_short(short, &mut |range, entry| found.push((range, entry)))
                .await?;
            b.visit(short, &mut |range, entry| all.push((range, entry)))
                .await?;
            let moved = |rows: &[(usize, ph_store::Entry)]| {
                let rows = rows.iter().filter(|(_, row)| row.key.ends_with("value"));
                rows.count()
            };
            assert_eq!((moved(&found), moved(&all)), (1, 1));
            for rows in [&mut found, &mut all] {
                rows.retain(|(_, row)| !row.key.ends_with("value"));
            }
            assert_eq!(found, all);
        }
    }
    done.store(true, std::sync::atomic::Ordering::SeqCst);
    writer.await.expect("the writer")
}

/// Commits come between the pages of an export. Each of them is complete in
/// it, or absent.
pub async fn an_export_shows_one_moment(a: Arc<dyn Store>) -> Result<()> {
    let many = |n: u64| format!("many-{n:05}");
    let mut batch = Commit::default();
    batch.put("export", "count", json!(0));
    for n in 0..1300 {
        batch.put("export.many", many(n), json!(n));
    }
    for n in 0..4 {
        let mut large = append("export-large", "main", "global", n);
        large.payload = json!("x".repeat(700_000));
        batch
            .append(large)
            .append(append("export-purged", "main", "global", n))
            .put("export.large", n.to_string(), json!("x".repeat(700_000)));
    }
    batch.put("export.purged", "export-purged", json!(1));
    a.commit(batch).await?;

    let mut export = a.begin_export().await?;
    let (mut pages, mut commits) = (Vec::<Page>::new(), 0);
    while pages.last().is_none_or(|page| page.head.is_none()) {
        let page = match export.next().await {
            // A store that shows its first moment does not know the purge.
            Err(error) if error.is_conflict() && commits > 5 => {
                drop(export);
                export = a.begin_export().await?;
                pages.clear();
                continue;
            }
            page => page?,
        };
        let size: usize = page.lines.iter().map(Line::size).sum();
        assert!(page.lines.len() == 1 || size < 17_000_000, "{size}");
        pages.push(page);
        // A store that shows its last moment must also come to an end.
        if commits < 40 {
            let mut batch = Commit::default();
            // The value moves from one end of the store to the other.
            let [from, to] = [["export.a", "export.z"], ["export.z", "export.a"]][commits % 2];
            batch
                .put(to, "value", json!(commits))
                .put("export", "count", json!(commits + 1))
                .put("export.large", "0", json!(commits))
                .append(append("export-doc", "main", "global", commits as u64));
            if commits > 0 {
                batch.forget(from, "value");
            }
            if commits == 5 {
                batch
                    .purge("export-purged")
                    .delete("export.purged", "export-purged");
            }
            a.commit(batch).await?;
            commits += 1;
            // A purge that the store refuses changes nothing.
            let mut refused = Commit::default();
            refused
                .guard("export", "count", 0)
                .purge("export-large")
                .delete("export.large", "1");
            assert!(a.commit(refused).await.is_err_and(|e| e.is_conflict()));
        }
    }
    assert!(pages.len() > 4, "{} pages", pages.len());
    drop(export);

    let copied = MemoryStore::default();
    let mut import = copied.begin_import().await?;
    for page in pages {
        import.add(page.lines).await?;
        if let Some(head) = page.head {
            import.finish(head).await?;
            break;
        }
    }
    let count = copied.get("export", "count").await?.value.unwrap();
    let events = |id: &'static str| {
        let stream = Stream::new(id, "main", "global");
        let copied = copied.clone();
        async move { copied.stream(&stream, 0, 100).await.map(|rows| rows.len()) }
    };
    assert_eq!(json!(events("export-doc").await?), count);
    let count = count.as_u64().unwrap();
    let large = copied.get("export.large", "0").await?;
    let moved = [
        copied.get("export.a", "value").await?,
        copied.get("export.z", "value").await?,
    ];
    let moved = moved.iter().filter_map(|record| record.value.clone());
    let moved: Vec<_> = moved.collect();
    assert_eq!((large.revision, moved), (count + 1, vec![json!(count - 1)]));
    // The purge came during the export.
    let purged = copied.is_purged("export-purged").await?;
    assert!(purged && count > 5);
    assert_eq!(events("export-purged").await?, 0);
    assert_eq!(events("export-large").await?, 4);
    let record = copied.get("export.purged", "export-purged").await?;
    assert_eq!(record.value, None);
    assert_eq!(
        copied.scan("export.many", "", None, 2000).await?.len(),
        1300
    );

    // Without changes the copy is exact, to the text of a value.
    let again = MemoryStore::default();
    copy(a.begin_export().await?.as_mut(), &again).await?;
    let mut image = a.export().await?;
    for record in &mut image.records {
        if record.namespace == "$ph/lease" && record.value.take().is_some() {
            record.revision += 1;
        }
    }
    assert_eq!(again.export().await?, image);
    an_export_leaves_out_a_purge(a.as_ref()).await
}

/// A purge hides a document at once, but a store can delete its rows later. An
/// export has neither these rows nor the list of the store about them.
async fn an_export_leaves_out_a_purge(a: &dyn Store) -> Result<()> {
    let mut batch = Commit::default();
    for n in 0..1200 {
        batch.append(append("export-hidden", "main", "global", n));
    }
    batch.append(append("export-shown", "main", "global", 0));
    a.commit(batch).await?;
    let mut purge = Commit::default();
    a.commit(purge.purge("export-hidden").clone()).await?;

    let mut image = a.export().await?;
    let read = async |during: bool| -> Result<Vec<String>> {
        let mut export = a.begin_export().await?;
        let mut lines = Vec::new();
        loop {
            let page = export.next().await?;
            lines.extend(page.lines);
            if page.head.is_some() {
                break;
            }
            // The store can go on with the purge.
            if during {
                a.purge_rest().await?;
            }
        }
        let lines = lines
            .iter()
            .map(|line| serde_json::to_string(line).unwrap());
        Ok(lines.collect())
    };
    let before = read(false).await?;
    let hidden: Vec<_> = before
        .iter()
        .filter(|line| line.contains("export-hidden"))
        .collect();
    assert_eq!(hidden, [r#"{"purged":"export-hidden"}"#]);
    assert!(!before.iter().any(|line| line.contains("store.purges")));
    assert_eq!(read(true).await?, before);
    while a.purge_rest().await? {}
    assert_eq!(read(false).await?, before);

    let copied = MemoryStore::default();
    copy(a.begin_export().await?.as_mut(), &copied).await?;
    for record in &mut image.records {
        if record.namespace == "$ph/lease" && record.value.take().is_some() {
            record.revision += 1;
        }
    }
    assert_eq!(copied.export().await?, image);
    Ok(())
}

/// An import that fails or stops leaves nothing, and the next one can begin.
/// The store must be empty.
pub async fn an_import_is_complete_or_absent(store: &dyn Store) -> Result<()> {
    let source = MemoryStore::default();
    let mut batch = Commit::default();
    for n in 0..300 {
        batch
            .append(append("doc", "main", "global", n))
            .append(append(&format!("doc-{n}"), "main", "global", 0))
            .put("records", format!("{n:03}"), json!({"n": n}));
    }
    batch.put("records", "long", json!("速".repeat(500_000)));
    for n in 0..1200 {
        batch.append(append("late", "main", "global", n));
    }
    source.commit(batch).await?;
    source.acquire_lease("job", "somebody", 60_000).await?;
    let mut batch = Commit::default();
    batch.purge("doc-7").delete("records", "007");
    source.commit(batch).await?;
    let lines = async || -> Result<Vec<Line>> {
        let mut export = source.begin_export().await?;
        let mut lines = Vec::new();
        loop {
            let page = export.next().await?;
            lines.extend(page.lines);
            if page.head.is_some() {
                return Ok(lines);
            }
        }
    };
    let line = |value: Value| -> Line { serde_json::from_str(&value.to_string()).unwrap() };
    let event = |ordinal: u64, index: u64, document: &str| {
        line(json!({"event": append(document, "main", "global", index).at(ordinal)}))
    };

    // It stops after a part of the lines.
    let mut import = store.begin_import().await?;
    import.add(lines().await?.drain(..400).collect()).await?;
    drop(import);
    // Each of these is wrong.
    let deep = (0..200).fold(json!(1), |value, _| json!([value]));
    let deep = serde_json::value::to_raw_value(&deep).unwrap();
    let deep = format!(r#"{{"record":{{"namespace":"n","key":"k","revision":1,"value":{deep}}}}}"#);
    let wrong: [(Vec<Line>, u64); 10] = [
        (vec![event(1, 0, "a"), event(1, 1, "a")], 1),
        (vec![event(1, 0, "a"), event(2, 2, "a")], 2),
        (vec![event(1, 0, "a"), event(3, 1, "a")], 3),
        (vec![event(1, 0, "a")], 2),
        (vec![event(1, 0, "a"), event(2, 1, "a")], 1),
        (vec![line(json!({"purged": "a"})), event(1, 0, "a")], 1),
        (vec![line(json!({"purged": ""}))], 0),
        (
            vec![line(
                json!({"record": {"namespace": "n", "key": "k", "revision": 0}}),
            )],
            0,
        ),
        (vec![serde_json::from_str(&deep).unwrap()], 0),
        // It would hide the operations of a document.
        (
            vec![line(
                json!({"record": {"namespace": "store.purges", "key": "a", "revision": 1, "value": true}}),
            )],
            0,
        ),
    ];
    for (n, (lines, head)) in wrong.into_iter().enumerate() {
        let mut import = store.begin_import().await?;
        let result = match import.add(lines).await {
            Ok(()) => import.finish(head).await,
            Err(error) => Err(error),
        };
        assert!(result.is_err(), "lines {n}");
    }

    // The last line of a record counts, also within one part.
    let mut all = lines().await?;
    let earlier = |key: &str| {
        line(json!({"record": {"namespace": "records", "key": key, "revision": 9, "value": 0}}))
    };
    all.insert(0, earlier("001"));
    all.insert(1, earlier("gone"));
    all.push(line(
        json!({"forgotten": {"namespace": "records", "key": "gone"}}),
    ));
    // The purge came after an export read all operations of the document.
    all.push(line(json!({"purged": "late"})));
    let mut purge = Commit::default();
    source.commit(purge.purge("late").clone()).await?;
    let mut import = store.begin_import().await?;
    let mut all = all.into_iter();
    loop {
        let part: Vec<_> = all.by_ref().take(250).collect();
        if part.is_empty() {
            break;
        }
        import.add(part).await?;
    }
    import.finish(source.head().await?).await?;
    assert_eq!(store.lease("job").await?, None);
    let mut expected = source.export().await?;
    for record in &mut expected.records {
        if record.namespace == "$ph/lease" {
            record.value = None;
            record.revision += 1;
        }
    }
    assert_eq!(store.export().await?, expected);
    assert!(store.scan("store.purges", "", None, 1).await?.is_empty());
    // The store works, and nobody can fill it again.
    let mut batch = Commit::default();
    batch.append(append("doc", "main", "global", 300));
    assert_eq!(store.commit(batch).await?.head, 1801);
    assert!(
        store
            .begin_import()
            .await
            .is_err_and(|error| error.is_conflict())
    );
    Ok(())
}
