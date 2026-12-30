//! The commits of this process that wait for its database share one flush.
use super::{Backend, Connected, Taken, Writer, is_refused, writer};
use crate::{
    Commit, Receipt, Result, StoreError,
    engine::{self, Dialect, Session},
};
use serde_json::Value;
use sqlx::{ColumnIndex, Database, Decode, Encode, Executor, IntoArguments, Type};
use std::{
    collections::VecDeque,
    iter::{from_fn, once},
    pin::pin,
    sync::{Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

/// Commits that share one flush.
const GROUP: usize = 64;
/// About the bytes of their values. A larger commit has a flush of its own.
const GROUP_BYTES: usize = 4 << 20;
/// How long a group takes more commits, from the lock on. Every other server
/// waits for the lock. An instance renews its lease of 5 seconds when 3.3 of
/// them are left, and waits 2.5 for the answer. With three busy servers, two
/// groups of each can stand before it: the one that runs, and the next one.
const GROUP_TIME: Duration = Duration::from_millis(250);
/// A lease that ends sooner than this does not wait for the commits of others.
const LEASE_ROOM: Duration = Duration::from_secs(1);
/// The first commits of a group show how long the database needs for each, and
/// the time of the group then tells how many can follow together.
const FIRST: usize = 2;
/// PostgreSQL ends the transaction of a writer that stands still. After this
/// time the next writer of this process tries it on another connection. That
/// one gets twice the time, and so on.
pub(super) const PATIENCE: Duration = Duration::from_secs(4);
/// How many others follow a writer that stands still. The remaining connections
/// belong to those who read. The last writer refuses what waits too long.
const FOLLOWERS: u32 = 2;

/// The commits of this process that wait for its database, in their order.
///
/// One task writes them, a group with one flush after the other, until none
/// waits. With a task for each commit, those of a busy store would stand in the
/// line for the turn long after their commits. It runs in the runtime of the
/// commit that started it, so a program uses a store in one runtime only.
#[derive(Debug, Default)]
pub struct Writers {
    /// SQLite has one writer at a time, and those that find it busy only ask
    /// again after a pause, which gets longer. PostgreSQL has one too, and each
    /// that waits there needs a connection. No caller may hold this in its own
    /// future, because nobody knows whether that goes on.
    turn: tokio::sync::Mutex<()>,
    waiting: Mutex<Waiting>,
}
#[derive(Debug, Default)]
struct Waiting {
    line: VecDeque<Queued>,
    /// How many ever came.
    count: u64,
    /// Whether a task writes them, or begins to.
    is_written: bool,
}
impl Waiting {
    fn refuse(&mut self, reason: &str) {
        for one in self.line.drain(..) {
            let _ = one.answer.send(Err(StoreError::Unwritten(reason.into())));
        }
    }
}
#[derive(Debug)]
struct Queued {
    number: u64,
    batch: Commit,
    bytes: usize,
    answer: oneshot::Sender<Result<Receipt>>,
}
impl Queued {
    /// How much of the time of a group it needs, compared with others. Each row
    /// that the database looks up or changes costs something without any value.
    fn weight(&self) -> usize {
        let one = &self.batch;
        let read = one.guards.len() + one.streams.len();
        let changed = one.changes.len() + one.forgotten.len() + one.appends.len();
        self.bytes + 1024 + 128 * (read + changed)
    }
}
impl Writers {
    pub(super) async fn turn(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.turn.lock().await
    }
    /// Add a commit, whose result comes later. If the second value is true, the
    /// caller has to start the task that writes.
    pub(super) fn queue(&self, batch: Commit) -> (oneshot::Receiver<Result<Receipt>>, bool) {
        let changes = batch
            .changes
            .iter()
            .filter_map(|(.., value)| value.as_ref());
        let values = changes.chain(batch.appends.iter().map(|row| &row.payload));
        let bytes = values.map(bytes).sum();
        let (answer, result) = oneshot::channel();
        let mut waiting = self.waiting();
        waiting.count += 1;
        let number = waiting.count;
        waiting.line.push_back(Queued {
            number,
            batch,
            bytes,
            answer,
        });
        let starts = !std::mem::replace(&mut waiting.is_written, true);
        (result, starts)
    }
    /// The number of the first one that waits. If there is none, the task that
    /// writes ends, and the next commit starts another one.
    fn goes_on(&self) -> Option<u64> {
        let mut waiting = self.waiting();
        let first = waiting.line.front().map(|one| one.number);
        waiting.is_written = first.is_some();
        first
    }
    /// The task that writes ended early, when `first` was the first one. Whether
    /// another task can go on. If not, nobody writes those that wait.
    fn goes_on_after(&self, first: Option<u64>) -> bool {
        let mut waiting = self.waiting();
        let now = waiting.line.front().map(|one| one.number);
        // It ended before it took one, and the next task would do the same.
        let goes_on = first.is_some() && now != first;
        if !goes_on {
            waiting.is_written = false;
            waiting.refuse(STOPPED);
        }
        goes_on
    }
    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// The number of the last one that waits now. The others leave without a
    /// trace, because their callers went away.
    fn last(&self) -> Option<u64> {
        let mut waiting = self.waiting();
        waiting.line.retain(|one| !one.answer.is_closed());
        waiting.line.back().map(|one| one.number)
    }
    /// How many of them fit into one group.
    fn group(&self) -> usize {
        let mut bytes = 0;
        let fits = |one: &&Queued| {
            bytes += one.bytes;
            bytes <= GROUP_BYTES || bytes == one.bytes
        };
        let waiting = self.waiting();
        waiting.line.iter().take(GROUP).take_while(fits).count()
    }
    fn next(&self) -> Option<Queued> {
        self.waiting().line.pop_front()
    }
    /// The next ones up to this number and weight, until one needs a savepoint.
    /// The first one can have any weight.
    fn next_plain(&self, most: usize, weight: usize) -> Vec<Queued> {
        let mut waiting = self.waiting();
        let mut before = 0;
        let next = from_fn(|| {
            let next = waiting.line.pop_front_if(|one| {
                one.batch.is_plain() && (before == 0 || before + one.weight() <= weight)
            })?;
            before += next.weight();
            Some(next)
        });
        next.take(most).collect()
    }
    /// The next one, if it was there when `last` was the last one.
    fn next_until(&self, last: u64) -> Option<Queued> {
        let next = |one: &mut Queued| one.number <= last;
        self.waiting().line.pop_front_if(next)
    }
    /// How many commits wait.
    #[cfg(feature = "test-hooks")]
    pub fn waiting_now(&self) -> usize {
        self.waiting().line.len()
    }
}
/// About the bytes of a value as JSON.
fn bytes(value: &Value) -> usize {
    match value {
        Value::String(text) => text.len(),
        Value::Array(items) => items.iter().map(bytes).sum::<usize>() + items.len(),
        Value::Object(fields) => fields.iter().map(|(k, v)| k.len() + bytes(v) + 4).sum(),
        _ => 8,
    }
}

/// Work as the only writer of this process. If it takes longer than `patience`,
/// others can write beside it. `late` is called then, and again after each
/// further time of this length.
pub(super) async fn in_turn<B: Backend, T>(
    backend: &B,
    work: impl Future<Output = T>,
    patience: Duration,
    mut late: impl FnMut(),
) -> T {
    let mut turn = Some(backend.writers().turn().await);
    if !matches!(B::DIALECT, Dialect::Postgres) {
        return work.await;
    }
    let mut work = pin!(work);
    loop {
        // The network can also drop the connection without a word.
        if let Ok(done) = tokio::time::timeout(patience, &mut work).await {
            return done;
        }
        turn.take();
        late();
    }
}

/// The task that writes the commits of a store. However it ends, another one
/// goes on with those that still wait.
struct Writing<B: Backend> {
    /// None if it has nothing to do any more.
    backend: Option<B>,
    /// The first commit that waited at its last look. None before that.
    first: Option<u64>,
    again: fn(B, u32),
}
impl<B: Backend> Writing<B> {
    fn end(mut self) {
        self.backend = None;
    }
}
impl<B: Backend> Drop for Writing<B> {
    fn drop(&mut self) {
        let Some(backend) = self.backend.take() else {
            return;
        };
        // A runtime that ends takes no new task, and drops it at once.
        let runs = tokio::runtime::Handle::try_current().is_ok();
        let first = self.first.filter(|_| runs);
        if backend.writers().goes_on_after(first) {
            (self.again)(backend, 0);
        }
    }
}
/// Start the task that writes until no commit waits. Before it, `followed`
/// others in a row stood still.
pub(super) fn write_all<B: Backend<Db = DB> + Clone + 'static, DB: Database>(
    backend: B,
    mut followed: u32,
) where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    let mut writing = Writing {
        backend: Some(backend.clone()),
        first: None,
        again: write_all::<B, DB>,
    };
    tokio::spawn(async move {
        while writing.backend.is_some() {
            writing.first = backend.writers().goes_on();
            if writing.first.is_none() {
                break;
            }
            let late = || {
                if followed == FOLLOWERS {
                    backend.writers().waiting().refuse(BLOCKED);
                } else if let Some(backend) = writing.backend.take() {
                    write_all(backend, followed + 1);
                }
            };
            // Others who wait for the turn get it between two groups.
            let patience = PATIENCE * 2_u32.pow(followed);
            in_turn(&backend, write_waiting(&backend), patience, late).await;
            followed = 0;
        }
        writing.end();
    });
}

/// The commits of a group and their results. Each caller gets an answer,
/// however the work ends.
struct Group {
    members: VecDeque<(Queued, Result<Receipt>)>,
    /// What the callers hear if nobody tells them the results.
    otherwise: StoreError,
}
const STOPPED: &str = "the work on a commit stopped";
const BLOCKED: &str = "the database did not take a commit in time";
impl Group {
    fn new() -> Self {
        Self {
            members: VecDeque::new(),
            otherwise: StoreError::Unwritten(STOPPED.into()),
        }
    }
    fn tell(mut self) {
        for (one, result) in self.members.drain(..) {
            // A caller that went away needs none.
            let _ = one.answer.send(result);
        }
    }
    /// The database took back all of it, and certainly has nothing. One alone
    /// gets the error. Of several, the others can do without that one.
    fn undone(mut self, error: StoreError) -> Option<Self> {
        self.otherwise = error.unwritten();
        (self.members.len() > 1).then_some(self)
    }
}
impl Drop for Group {
    fn drop(&mut self) {
        for (one, result) in self.members.drain(..) {
            let error = self.otherwise.clone();
            let _ = one.answer.send(Err(match result {
                Ok(_) => error,
                // The reason can be a record of the group that does not exist.
                // But this one certainly wrote nothing.
                Err(_) => error.unwritten(),
            }));
        }
    }
}

/// Write the commits that wait now. The caller has the turn.
pub(super) async fn write_waiting<B: Backend<Db = DB>, DB: Database>(backend: &B)
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    let writers = backend.writers();
    let Some(last) = writers.last() else {
        return;
    };
    let begun = match writer(backend).await {
        Ok(begun) => begun,
        Err(error) => {
            let error = error.unwritten();
            // Those who came later get an attempt of their own.
            for one in from_fn(|| writers.next_until(last)) {
                let _ = one.answer.send(Err(error.clone()));
            }
            return;
        }
    };
    let size = writers.group();
    let is_plain = || {
        writers
            .waiting()
            .line
            .front()
            .is_some_and(|one| one.batch.is_plain())
    };
    // SQLite answers in this process, so many statements cost it no time.
    let joins = matches!(B::DIALECT, Dialect::Postgres)
        && size > 1
        && begun.1.is_usual::<Connected<'_, B>>()
        && is_plain();
    let undone = if joins {
        write_plain(backend, begun, size).await
    } else {
        let group = from_fn(|| writers.next()).take(size);
        write_group(backend, begun, group, size).await
    };
    let Some(mut undone) = undone else {
        return;
    };
    // A full disk, for example, can still have room for the small ones.
    while let Some((one, result)) = undone.members.pop_front() {
        match writer(backend).await {
            Ok(begun) => drop(write_group(backend, begun, once(one), 1).await),
            Err(error) => {
                undone.members.push_front((one, result));
                undone.otherwise = error.unwritten();
                return;
            }
        }
    }
}
/// Write the next plain commits, up to this number, and flush once. A database on
/// another computer answers three times for many of them, and not for each one.
/// The result is that of [`write_group`].
async fn write_plain<B: Backend<Db = DB>, DB: Database>(
    backend: &B,
    (mut tx, mut head): Writer<DB>,
    mut size: usize,
) -> Option<Group>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    let writers = backend.writers();
    let mut group = Group::new();
    let mut start = Instant::now();
    let mut end = start + GROUP_TIME;
    // How many commits come next, and their weight.
    let mut next = (FIRST, usize::MAX);
    // They cannot go back into the line, because another writer may have seen it
    // empty and ended. So each gets an attempt of its own.
    let mut rest = Group::new();
    while size > 0 && start < end {
        let mut taken = writers.next_plain(next.0.min(size), next.1);
        if taken.is_empty() {
            break;
        }
        size -= taken.len();
        taken.retain(|one| !one.answer.is_closed());
        if taken.is_empty() {
            continue;
        }
        let weight: usize = taken.iter().map(Queued::weight).sum();
        let before = group.members.len();
        let stopped = |one| (one, Err(StoreError::Unwritten(STOPPED.into())));
        group.members.extend(taken.into_iter().map(stopped));
        let batches = group.members.range(before..);
        let batches: Vec<_> = batches.map(|(one, _)| &one.batch).collect();
        let mut session = Connected::<B>(&mut tx);
        let room = LEASE_ROOM.as_millis() as u64;
        let written = match engine::write_together(&mut session, &batches, head, room).await {
            Ok(written) => written,
            Err(error) => return group.undone(error),
        };
        head = written.head;
        rest.members = group.members.split_off(before + written.results.len());
        let members = group.members.range_mut(before..);
        for ((one, result), decided) in members.zip(written.results) {
            if let (true, Some(left)) = (decided.is_ok(), one.batch.held_for(written.now)) {
                let left = Duration::from_millis(left).saturating_sub(LEASE_ROOM);
                end = end.min(start + left);
            }
            *result = decided.map_err(StoreError::unwritten);
        }
        if !rest.members.is_empty() {
            break;
        }
        // The same weight for each millisecond fits into the rest of the time.
        let done = Instant::now();
        let left = end.saturating_duration_since(done).as_nanos();
        let fits = weight as u128 * left / (done - start).as_nanos().max(1);
        next = (GROUP, fits as usize);
        start = done;
    }
    let undone = flush(backend, tx, group).await;
    match undone {
        Some(mut undone) => {
            undone.members.append(&mut rest.members);
            Some(undone)
        }
        None => (!rest.members.is_empty()).then_some(rest),
    }
}
/// Write these commits and flush once. Nobody hears of a result before that,
/// also not of a refusal, because it can come from the others. The result has
/// the commits of a group that need an attempt of their own.
async fn write_group<B: Backend<Db = DB>, DB: Database>(
    backend: &B,
    (mut tx, mut head): Writer<DB>,
    commits: impl Iterator<Item = Queued>,
    size: usize,
) -> Option<Group>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    let mut group = Group::new();
    // Until then the leases of the group have room, and those of other servers.
    let mut end = Instant::now() + GROUP_TIME;
    for one in commits {
        if !one.answer.is_closed() {
            let first = group.members.is_empty();
            group
                .members
                .push_back((one, Err(StoreError::Unwritten(STOPPED.into()))));
            let (one, result) = group.members.back_mut()?;
            let mut session = Connected::<B>(&mut tx);
            // Alone it needs none, because the end of the transaction does the same.
            if size > 1 {
                let savepoint = match first {
                    true => "SAVEPOINT ph_commit",
                    false => "RELEASE SAVEPOINT ph_commit; SAVEPOINT ph_commit",
                };
                if let Err(error) = session.script(savepoint).await {
                    return group.undone(error);
                }
            }
            *result = match write_one(&mut session, &one.batch, head).await {
                Ok((receipt, next, until)) => {
                    head = next;
                    end = until.map_or(end, |until| end.min(until));
                    Ok(receipt)
                }
                Err(error) => {
                    let error = error.unwritten();
                    // After some errors SQLite has taken back the transaction,
                    // and what follows would be outside of one. Then this fails.
                    if size > 1
                        && let Err(after) = session.script("ROLLBACK TO SAVEPOINT ph_commit").await
                    {
                        return group.undone(match error {
                            StoreError::Unwritten(_) => error,
                            // A refusal of one commit is no reason for the others.
                            _ => after,
                        });
                    }
                    Err(error)
                }
            };
        }
        if Instant::now() >= end {
            break;
        }
    }
    flush(backend, tx, group).await
}
/// End the transaction of a group, and tell its members the results.
async fn flush<B: Backend<Db = DB>, DB: Database>(
    #[cfg_attr(not(feature = "test-hooks"), expect(unused_variables))] backend: &B,
    tx: Taken<DB>,
    mut group: Group,
) -> Option<Group> {
    if group.members.iter().all(|(_, result)| result.is_err()) {
        group.tell();
        let _ = tx.rollback().await;
        return None;
    }
    #[cfg(feature = "test-hooks")]
    backend.observe_commit(false);
    // From here on nobody knows, until the database answers.
    group.otherwise = StoreError::Backend("the database did not answer a commit".into());
    if let Err(error) = tx.commit().await {
        if is_refused(&error) {
            return group.undone(error.into());
        }
        group.otherwise = error.into();
        return None;
    }
    #[cfg(feature = "test-hooks")]
    backend.observe_commit(true);
    group.tell();
    None
}
/// One commit of a group, with the place of the next one, and how long the group
/// can still take others without a doubt about the leases of this one.
async fn write_one<S: Session>(
    s: &mut S,
    batch: &Commit,
    head: engine::Head,
) -> Result<(Receipt, engine::Head, Option<Instant>)> {
    let start = Instant::now();
    let (receipt, now) = engine::decide(s, batch, batch.inputs()?, head).await?;
    let until = batch.held_for(now).and_then(|left| {
        let left = Duration::from_millis(left).saturating_sub(LEASE_ROOM);
        start.checked_add(left)
    });
    let next = engine::write(s, batch, &receipt, head).await?;
    Ok((receipt, next, until))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_late_error_refuses_only_those_who_waited_for_it() {
        let writers = Writers::default();
        assert_eq!(writers.last(), None);
        let seen = [Commit::default(), Commit::default()].map(|one| writers.queue(one));
        // Only the first one starts the task.
        assert_eq!([seen[0].1, seen[1].1], [true, false]);
        let last = writers.last().unwrap();
        // Another writer took the first one meanwhile, and more came.
        assert!(writers.next().is_some());
        let _late = writers.queue(Commit::default());
        assert_eq!(from_fn(|| writers.next_until(last)).count(), 1);
        assert_eq!(writers.group(), 1);
        let first = writers.goes_on();
        assert_eq!(first, Some(3));
        drop(seen);
        // A task that took one can have a successor. One that took none cannot.
        assert!(writers.goes_on_after(Some(2)));
        assert!(!writers.goes_on_after(first));
        assert_eq!(writers.goes_on(), None);
        assert!(writers.queue(Commit::default()).1);
        assert!(!writers.goes_on_after(None));
        assert!(writers.queue(Commit::default()).1);
    }
}
