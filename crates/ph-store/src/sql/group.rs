//! The commits of this process that wait for its database share one flush.
use super::{Backend, Connected, Writer, is_refused, writer};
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
/// PostgreSQL ends the transaction of a writer that stands still. After this
/// time the next writer of this process tries it on another connection.
const PATIENCE: Duration = Duration::from_secs(4);

/// The commits of this process that wait for its database, in their order.
///
/// The one that gets the turn writes all that wait by then, and flushes once.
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
}
#[derive(Debug)]
struct Queued {
    number: u64,
    batch: Commit,
    bytes: usize,
    answer: oneshot::Sender<Result<Receipt>>,
}
impl Writers {
    pub(super) async fn turn(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.turn.lock().await
    }
    /// Add a commit, whose result comes later.
    pub(super) fn queue(&self, batch: Commit) -> oneshot::Receiver<Result<Receipt>> {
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
        result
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

/// Work as the only writer of this process.
pub(super) async fn in_turn<B: Backend, T>(backend: &B, work: impl Future<Output = T>) -> T {
    let turn = backend.writers().turn().await;
    let mut work = pin!(work);
    if matches!(B::DIALECT, Dialect::Postgres) {
        // The network can also drop the connection without a word.
        if let Ok(done) = tokio::time::timeout(PATIENCE, &mut work).await {
            return done;
        }
        drop(turn);
    }
    work.await
}

/// The commits of a group and their results. Each caller gets an answer,
/// however the work ends.
struct Group {
    members: VecDeque<(Queued, Result<Receipt>)>,
    /// What the callers hear if nobody tells them the results.
    otherwise: StoreError,
}
const STOPPED: &str = "the work on a commit stopped";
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
    let group = from_fn(|| writers.next()).take(size);
    let Some(mut undone) = write_group(backend, begun, group, size).await else {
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
/// Write these commits and flush once. Nobody hears of a result before that,
/// also not of a refusal, because it can come from the others. The result has
/// the commits of a group that need an attempt of their own.
async fn write_group<B: Backend<Db = DB>, DB: Database>(
    #[cfg_attr(not(feature = "test-hooks"), expect(unused_variables))] backend: &B,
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
        let last = writers.last().unwrap();
        // Another writer took the first one meanwhile, and more came.
        assert!(writers.next().is_some());
        let _late = writers.queue(Commit::default());
        assert_eq!(from_fn(|| writers.next_until(last)).count(), 1);
        assert_eq!(writers.group(), 1);
        drop(seen);
    }
}
