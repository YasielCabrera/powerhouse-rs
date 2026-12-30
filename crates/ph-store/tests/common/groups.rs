//! Commits that wait for one database share a flush. Each adapter runs this
//! against a database of its own.
use super::common::append;
use futures::{FutureExt, future::join_all};
use ph_store::{
    Commit, Moved, Receipt, Result, Store, StoreError,
    sql::{Backend, Dialect, Migration, PoolMonitor, Writers},
};
use serde_json::json;
use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

/// What happens to a flush. It stands between the last statement and the end of
/// the transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flush {
    Go,
    Hold,
    Panic,
}
struct Gate {
    next: Mutex<(Flush, bool)>,
    changed: Condvar,
}
/// A store whose flushes a test counts and stops.
#[derive(Clone)]
pub struct Watched<B> {
    inner: B,
    flushes: Arc<AtomicUsize>,
    gate: Arc<Gate>,
}
impl<B> Watched<B> {
    pub fn new(inner: B) -> Self {
        let gate = Gate {
            next: Mutex::new((Flush::Go, false)),
            changed: Condvar::new(),
        };
        Self {
            inner,
            flushes: Arc::default(),
            gate: Arc::new(gate),
        }
    }
    pub fn flushes(&self) -> usize {
        self.flushes.load(SeqCst)
    }
    pub fn set(&self, flush: Flush) {
        *self.gate.next.lock().unwrap() = (flush, false);
        self.gate.changed.notify_all();
    }
    /// Wait until so many commits stand behind the one at the gate.
    #[allow(dead_code, reason = "each test file uses its own part")]
    pub async fn waiting(&self, commits: usize)
    where
        B: Backend,
    {
        self.held().await;
        while self.writers().waiting_now() < commits {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    /// Wait until a flush stands at the gate.
    pub async fn held(&self) {
        while !self.gate.next.lock().unwrap().1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}
impl<B: Backend> Backend for Watched<B> {
    type Db = B::Db;
    const DIALECT: Dialect = B::DIALECT;
    const MIGRATIONS: &'static [Migration] = B::MIGRATIONS;
    fn pool(&self) -> &sqlx::Pool<Self::Db> {
        self.inner.pool()
    }
    fn writers(&self) -> &Writers {
        self.inner.writers()
    }
    fn monitor(&self) -> &PoolMonitor {
        self.inner.monitor()
    }
    fn pooled(&self) -> bool {
        self.inner.pooled()
    }
    fn observe_commit(&self, committed: bool) {
        if committed {
            self.flushes.fetch_add(1, SeqCst);
            return;
        }
        let mut next = self.gate.next.lock().unwrap();
        if next.0 == Flush::Panic {
            next.0 = Flush::Go;
            drop(next);
            panic!("a test stops this flush");
        }
        // The other tasks of this thread go on elsewhere, and so do the timers.
        tokio::task::block_in_place(|| {
            while next.0 == Flush::Hold {
                next.1 = true;
                next = self.gate.changed.wait(next).unwrap();
            }
        });
    }
}

pub type Answers = Vec<Result<Receipt>>;
/// Commits that all wait before one of them can begin. `then` happens to their
/// flush.
pub async fn queued<'a, B: Backend>(
    store: &'a Watched<B>,
    batches: Vec<Commit>,
    then: Flush,
) -> Vec<impl Future<Output = Result<Receipt>> + 'a>
where
    Watched<B>: Store,
{
    store.set(Flush::Hold);
    let mut first = Commit::default();
    first.put("first", "first", json!(1));
    let mut first = Box::pin(store.commit(first));
    assert!((&mut first).now_or_never().is_none());
    store.held().await;
    let mut commits = Vec::new();
    for batch in batches {
        let mut commit = Box::pin(store.commit(batch));
        assert!((&mut commit).now_or_never().is_none());
        commits.push(commit);
    }
    store.set(then);
    first.await.unwrap();
    commits
}
async fn together<B: Backend>(store: &Watched<B>, batches: Vec<Commit>) -> Answers
where
    Watched<B>: Store,
{
    join_all(queued(store, batches, Flush::Go).await).await
}
fn put(key: &str) -> Commit {
    let mut batch = Commit::default();
    batch.put("group", key, json!(key));
    batch
}
fn edit(doc: &str, index: u64) -> Commit {
    let mut batch = put(doc);
    batch.append(append(doc, "main", "global", index));
    batch
}

/// What a database does with the records of some keys.
pub struct Faults {
    /// It refuses a record with the key `refused`.
    pub refuses: &'static str,
    /// It refuses the end of a transaction with the key `broken`.
    pub breaks: &'static str,
    /// Whether it then says that it has nothing. The others then get another
    /// attempt.
    pub known: bool,
    /// It ends the whole transaction at the key `ends`.
    pub ends: &'static str,
    /// What its error for that says.
    pub cause: &'static str,
}
pub async fn contract<B: Backend>(
    a: Watched<B>,
    b: Watched<B>,
    faults: Faults,
) -> anyhow::Result<()>
where
    Watched<B>: Store,
    for<'a> &'a mut <B::Db as sqlx::Database>::Connection: sqlx::Executor<'a, Database = B::Db>,
{
    let is_there = async |key: &str| b.get("group", key).await.unwrap().value.is_some();
    // The same of an edit, which has an event too.
    let is_edited = async |key: &str| {
        let events = b.feed(0, 1000).await.unwrap();
        let event = events.iter().any(|event| event.stream.document_id == key);
        assert_eq!(event, is_there(key).await);
        event
    };

    // Many edits need few flushes, and keep their order.
    let before = (a.flushes(), a.head().await?);
    let edits = (0..100).map(|n| edit(&format!("doc-{n}"), 0)).collect();
    let answers = together(&a, edits).await;
    for (n, answer) in answers.into_iter().enumerate() {
        let at = before.1 + n as u64 + 1;
        let answer = answer?;
        assert_eq!((answer.ordinals, answer.head), (vec![at], at));
    }
    assert_eq!(b.feed(before.1, 200).await?.len(), 100);
    // One is the commit before them. A slow computer needs more groups.
    let flushes = a.flushes() - before.0;
    assert!((3..20).contains(&flushes), "{flushes}");

    // Each one sees those before it. One that fails changes nothing.
    let head = a.head().await?;
    let mut late = edit("late", 0);
    late.guard("group", "one", 0);
    let mut next = edit("one", 1);
    next.guard("group", "one", 1);
    let answers = together(&a, vec![edit("one", 0), late, next, edit("one", 1)]).await;
    assert_eq!(answers[0].as_ref().unwrap().ordinals, [head + 1]);
    assert!(matches!(answers[1], Err(StoreError::Conflict(_))));
    let next = answers[2].as_ref().unwrap();
    assert_eq!(
        (&next.ordinals[..], &next.revisions[..]),
        (&[head + 2][..], &[2][..])
    );
    assert!(matches!(answers[3], Err(StoreError::Conflict(_))));
    assert!(!is_there("late").await);
    assert_eq!(a.head().await?, head + 2);

    // The database refuses one of them.
    sqlx::raw_sql(faults.refuses).execute(a.pool()).await?;
    let mut refused = edit("refused", 0);
    refused.put("group", "beside", json!(1));
    let answers = together(&a, vec![edit("two", 0), refused, edit("three", 0)]).await;
    assert!(
        matches!(answers[1], Err(StoreError::Unwritten(_))),
        "{answers:?}"
    );
    assert_eq!(answers[2].as_ref().unwrap().ordinals, [head + 4]);
    assert!(is_edited("two").await && is_edited("three").await);
    assert!(!is_edited("refused").await && !is_there("beside").await);

    // The common end fails, so nobody may believe that its own part is there.
    sqlx::raw_sql(faults.breaks).execute(a.pool()).await?;
    let mut late = put("late");
    late.guard("group", "four", 0);
    let answers = together(&a, vec![put("four"), late, put("broken"), put("five")]).await;
    let conflict = |answer: &Result<Receipt>| matches!(answer, Err(StoreError::Conflict(_)));
    let unwritten = |answer: &Result<Receipt>| matches!(answer, Err(StoreError::Unwritten(_)));
    let unknown = |answer: &Result<Receipt>| matches!(answer, Err(StoreError::Backend(_)));
    let expected = match faults.known {
        true => {
            let others = answers[0].is_ok() && answers[3].is_ok();
            others && conflict(&answers[1]) && unwritten(&answers[2])
        }
        // A refusal can come from a record that is not there now.
        false => [0, 2, 3].iter().all(|n| unknown(&answers[*n])) && unwritten(&answers[1]),
    };
    assert!(expected, "{answers:?}");
    for key in ["four", "late", "broken", "five"] {
        let written = faults.known && ["four", "five"].contains(&key);
        assert_eq!(is_there(key).await, written, "{key}");
    }

    // Some errors end the whole transaction, for example when the disk is full
    // or the connection ends. The others of the group then get another attempt,
    // and the one with the error hears the reason.
    sqlx::raw_sql(faults.ends).execute(a.pool()).await?;
    let mut twice = edit("before", 1);
    twice.guard("group", "before", 1);
    let batches = vec![edit("before", 0), twice, edit("ends", 0), edit("behind", 0)];
    let head = a.head().await?;
    let answers = together(&a, batches).await;
    let told = |why: &str| why.contains(faults.cause);
    let ended = matches!(&answers[2], Err(StoreError::Unwritten(why)) if told(why));
    assert!(ended, "{answers:?}");
    for (at, n) in [0, 1, 3].into_iter().enumerate() {
        let answer = answers[n].as_ref().unwrap();
        assert_eq!(answer.ordinals, [head + 1 + at as u64]);
    }
    assert!(is_edited("before").await && is_edited("behind").await);
    assert!(!is_edited("ends").await);

    // Large commits do not wait for each other.
    let large = |key: &str, megabytes: usize| {
        let mut batch = Commit::default();
        batch.put("group", key, json!("x".repeat(megabytes << 20)));
        batch
    };
    let before = a.flushes();
    let batches = vec![
        large("3", 3),
        large("3 more", 3),
        put("small"),
        large("5", 5),
        put("last"),
    ];
    for answer in together(&a, batches).await {
        answer?;
    }
    assert!(a.flushes() - before >= 5);

    // A caller that goes away takes its commit along while it waits.
    let batches = vec![put("six"), edit("gone", 0), put("seven")];
    let mut commits = queued(&a, batches, Flush::Go).await;
    // Whether it began by now is open. It is there completely or not at all.
    drop(commits.remove(1));
    for answer in join_all(commits).await {
        answer?;
    }
    is_edited("gone").await;
    assert!(is_there("six").await && is_there("seven").await);

    // Nobody hears of a commit before the flush, and its end needs no caller.
    a.set(Flush::Hold);
    let mut stays = Box::pin(a.commit(edit("stays", 0)));
    assert!((&mut stays).now_or_never().is_none());
    a.held().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!((&mut stays).now_or_never().is_none());
    assert!(!is_there("stays").await);
    drop(stays);
    a.set(Flush::Go);
    a.commit(put("after")).await?;
    assert!(is_edited("stays").await);

    // A panic leaves nobody without an answer, and the next group works.
    let commits = queued(&a, vec![put("eight"), put("nine")], Flush::Panic).await;
    let answers = join_all(commits).await;
    assert!(
        answers
            .iter()
            .all(|one| matches!(one, Err(StoreError::Unwritten(_))))
    );
    a.commit(put("ten")).await?;
    assert!(!is_there("eight").await && !is_there("nine").await);

    leases(&a).await?;
    a_steady_load(&a).await?;
    several_writers(&a, &b).await?;

    // One closes the store. Those after it learn where it went.
    let mark = Moved {
        to: "https://new.example".into(),
        id: "move".into(),
        at: 1,
        target: None,
    };
    let mut close = Commit::default();
    close.close(&mark);
    let mut reopen = Commit::default();
    reopen.reopen();
    let answers = together(&a, vec![put("11"), close, put("12"), reopen, put("13")]).await;
    let there: Vec<_> = answers.iter().map(Result::is_ok).collect();
    assert_eq!(there, [true, true, false, true, true]);
    assert!(matches!(&answers[2], Err(StoreError::Moved(to)) if *to == mark.to));
    assert!(is_there("13").await && !is_there("12").await);
    Ok(())
}

/// The time counts for each commit, and not once for all of them.
async fn leases<B: Backend>(a: &Watched<B>) -> Result<()>
where
    Watched<B>: Store,
{
    let held = a.acquire_lease("held", "me", 60_000).await?;
    let ended = a.acquire_lease("ended", "me", 200).await?;
    while a.now_ms().await? < ended.expires_at_ms {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let fenced = |key: &str, lease: &ph_store::Lease| {
        let mut batch = put(key);
        batch.fence(lease);
        batch
    };
    let mut renew = Commit::default();
    renew.renew(&held, held.expires_at_ms + 1);
    let batches = vec![
        fenced("held", &held),
        fenced("ended", &ended),
        renew,
        fenced("renewed", &held),
    ];
    let answers = together(a, batches).await;
    let there: Vec<_> = answers.iter().map(Result::is_ok).collect();
    assert_eq!(there, [true, false, true, false]);
    for (n, name) in [(1, "ended"), (3, "held")] {
        assert!(matches!(&answers[n], Err(StoreError::LeaseLost(lost)) if lost == name));
    }
    // This one has no time to wait for the others, which keep their order. On a
    // slow computer it can also end before its turn.
    for place in [0, 1, 4] {
        let name = format!("short {place}");
        loop {
            let short = a.acquire_lease(&name, "me", 990).await?;
            let before = a.flushes();
            let batches = (0..8).map(|n| {
                let mut batch = edit(&format!("{place} {} {n}", short.fence), 0);
                if n == place {
                    batch.fence(&short);
                }
                batch
            });
            let answers = together(a, batches.collect()).await;
            if matches!(&answers[place], Err(StoreError::LeaseLost(_))) {
                continue;
            }
            let answers = answers.into_iter().collect::<Result<Vec<_>>>()?;
            let ordinals: Vec<_> = answers.iter().map(|answer| answer.ordinals[0]).collect();
            assert!(ordinals.is_sorted(), "{ordinals:?}");
            assert!(a.flushes() - before >= 3);
            break;
        }
    }
    Ok(())
}

/// While somebody always waits, the commits before leave nothing behind.
async fn a_steady_load<B: Backend>(a: &Watched<B>) -> Result<()>
where
    Watched<B>: Store,
{
    let tasks = tokio::runtime::Handle::current().metrics();
    let before = tasks.num_alive_tasks();
    let callers = (0..16).map(async |caller| {
        let mut most = 0;
        for n in 0..12 {
            a.commit(put(&format!("steady-{caller}-{n}"))).await?;
            most = most.max(tasks.num_alive_tasks());
        }
        Result::Ok(most)
    });
    for most in join_all(callers).await {
        let most = most?;
        assert!(most < before + 16, "{most} tasks, and {before} before");
    }
    Ok(())
}

/// Servers with one database write one log without gaps, and lose nothing.
async fn several_writers<B: Backend>(a: &Watched<B>, b: &Watched<B>) -> Result<()>
where
    Watched<B>: Store,
{
    // With SQLite, one store can wait until the other one has all of its rounds.
    // It gives up after 15 seconds, and each round needs a flush.
    const EACH: u64 = 20;
    let head = a.head().await?;
    let work = [a, b].into_iter().enumerate().flat_map(|(server, store)| {
        (0..EACH).map(move |n| async move {
            let doc = format!("several-{server}-{n}");
            // All of them also count in one record.
            loop {
                let count = store.get("group", "count").await?;
                let mut batch = edit(&doc, 0);
                let next = count.value.and_then(|n| n.as_u64()).unwrap_or(0) + 1;
                batch
                    .guard("group", "count", count.revision)
                    .put("group", "count", json!(next));
                match store.commit(batch).await {
                    Err(error) if error.is_conflict() => {}
                    answer => return answer.map(|answer| answer.ordinals[0]),
                }
            }
        })
    });
    let mut ordinals = join_all(work)
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    ordinals.sort_unstable();
    assert_eq!(ordinals, (head + 1..=head + 2 * EACH).collect::<Vec<_>>());
    assert_eq!(a.get("group", "count").await?.value, Some(json!(2 * EACH)));
    assert_eq!(b.feed(head, 1000).await?.len() as u64, 2 * EACH);
    Ok(())
}

struct Dice(u64);
impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % sides
    }
}
/// Random commits have the same results in one group as one after the other.
/// They share a few records and documents, so many need what another commit of
/// the group did, and others are refused because of it.
pub async fn random<B: Backend>(alone: Watched<B>, grouped: Watched<B>) -> anyhow::Result<()>
where
    Watched<B>: Store,
{
    let mut leases = vec![];
    for store in [&alone, &grouped] {
        leases.push(store.acquire_lease("held", "me", 600_000).await?);
    }
    let (mut written, mut refused) = (0, 0);
    for seed in 1..=30 {
        let mut dice = Dice(seed << 32 | 0x7F4A_7C15);
        // A purge ends the part of a group that shares a read. So a later group
        // also uses the documents.
        let docs = seed / 3;
        let mut first = Commit::default();
        first.put("first", "first", json!(1));
        alone.commit(first).await?;
        let (mut expected, mut batches) = (vec![], vec![]);
        for n in 0..24 {
            let mut batch = Commit::default();
            for _ in 0..dice.roll(4) {
                let key = format!("key {}", dice.roll(6));
                let found = alone.get("random", &key).await?.revision;
                let is_kept = !batch.forgotten.iter().any(|(_, name)| *name == key);
                let is_new = is_kept && !batch.changes.iter().any(|(_, name, _)| *name == key);
                let value = json!([seed, n, batch.changes.len()]);
                if dice.roll(3) > 0 {
                    // Some know another revision.
                    batch.guard("random", &key, found + u64::from(dice.roll(12) == 0));
                }
                match dice.roll(8) {
                    0 if is_new => drop(batch.forget("random", &key)),
                    1 if is_new => drop(batch.delete("random", &key)),
                    2..7 if is_kept => drop(batch.put("random", &key, value)),
                    _ => {}
                }
            }
            for _ in 0..dice.roll(3) {
                let doc = format!("{docs}, doc {}", dice.roll(5));
                let stream = append(&doc, "main", "global", 0).stream;
                let own = batch.appends.iter().filter(|row| row.stream == stream);
                let next = alone.stream(&stream, 0, 1000).await?.len() + own.count();
                if dice.roll(6) == 0 {
                    batch.streams.push((stream, next as u64));
                } else {
                    let index = next as u64 + u64::from(dice.roll(12) == 0);
                    batch.append(append(&doc, "main", "global", index));
                }
            }
            // This one needs a savepoint.
            if dice.roll(40) == 0 && batch.appends.is_empty() {
                batch.purge(format!("{docs}, doc {}", dice.roll(5)));
            }
            let mut both = [batch.clone(), batch];
            if dice.roll(3) == 0 {
                let is_lost = dice.roll(6) == 0;
                for (batch, lease) in both.iter_mut().zip(&leases) {
                    let mut lease = lease.clone();
                    lease.fence += u64::from(is_lost);
                    batch.fence(&lease);
                }
            }
            let [one, same] = both;
            expected.push(alone.commit(one).await);
            batches.push(same);
        }
        let answers = together(&grouped, batches).await;
        for (n, (answer, expected)) in answers.iter().zip(&expected).enumerate() {
            let same = match (answer, expected) {
                (Ok(answer), Ok(expected)) => answer == expected,
                (Err(answer), Err(expected)) => answer.to_string() == expected.to_string(),
                _ => false,
            };
            assert!(
                same,
                "seed {seed}, commit {n}: {answer:?}, not {expected:?}"
            );
            match expected {
                Ok(_) => written += 1,
                Err(_) => refused += 1,
            }
        }
        let mut images = [alone.export().await?, grouped.export().await?];
        for image in &mut images {
            // The two leases end at different times.
            let records = &mut image.records;
            records.retain(|record| !record.namespace.starts_with("$ph/lease"));
        }
        assert_eq!(images[0], images[1], "seed {seed}");
    }
    assert!(written > 200 && refused > 100, "{written} and {refused}");
    Ok(())
}
