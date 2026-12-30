//! A store on a SQLite database that is a function and not a connection, such
//! as the one inside a Durable Object.
//!
//! The SQL, the guards and the migrations are those of `ph-store-sqlite`, except
//! that this store keeps the index of the live keys. This module adds what such a
//! host needs:
//!
//! - A row can have only a few megabytes there. A longer JSON text lies in
//!   parts in a table of its own, and nobody above the store sees that.
//! - No call waits for the database, so nothing else in the program would ever
//!   get a turn. The store therefore gives one away after a fixed amount of
//!   work. It never decides this by time, because the clock of a Worker stands
//!   still while code runs.
//! - An export takes many turns, so the store notes what others change
//!   meanwhile. Only the commits of the same [`EmbeddedStore`] count, so a
//!   database can have only one.
//! - A cursor has no stable view after a wait. [`Sql::run`] therefore returns
//!   all rows, and a call never waits between two of its statements.
//! - Old operations can lie in files, see [`crate::segments`]. The module `old`
//!   has the reads that wait for them.

mod old;

pub use crate::engine::Param;
use crate::{
    AtOnce, Commit, Deleted, Entry, Event, Export, Import, Keys, Moved, Moves, Receipt, Record,
    Result, Space, Store, StoreError, Stream, TextVisitor, Visitor, at_once,
    engine::{self, Dialect, EMBEDDED_MIGRATIONS, Migration, Reading, Row, Session, Statement},
    segments::{Files, Segments},
    transfer::{Checks, Line, Page},
    validation,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, Weak,
    atomic::{AtomicU32, Ordering::Relaxed},
};

/// A value of an answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cell {
    Int(i64),
    Text(String),
    Null,
}

/// The database of the host. All calls return at once. A read of a long value
/// takes two calls, so on a host with threads no other thread may change the
/// database in between.
pub trait Sql: Send + Sync + 'static {
    /// Run one statement and return all of its rows. The parameters are `$1`,
    /// `$2` and so on, at most 100 of them. A text without parameters can also
    /// be several statements, and their rows do not matter then.
    fn run(&self, text: &str, params: &[Param<'_>]) -> Result<Vec<Vec<Cell>>>;
    /// Call `work` once in a transaction, and undo its statements if it fails.
    /// No statement of another caller may run in between.
    fn transaction(&self, work: &mut dyn FnMut() -> Result<()>) -> Result<()>;
    /// Milliseconds since 1970. Leases compare it.
    fn now_ms(&self) -> u64;
    /// The changes of the form. Only a test has others.
    const MIGRATIONS: &'static [Migration] = EMBEDDED_MIGRATIONS;
    /// The size of the database, if the host limits it. It is asked often, so
    /// it must cost nothing.
    fn space(&self) -> Option<Space> {
        None
    }
}

/// Bytes of one part of a long JSON text. A row can have 8 MB in production,
/// and 2 MB in some versions of the local runtime.
const PART: usize = 1_000_000;
/// JSON never begins with this character, so a text that does names the first
/// and the last part of a longer one, such as `!7-9`.
const LONG: char = '!';
/// No version of the store can have these tables without the others, so they
/// need no number of their own. The parts go away with their owner.
const PARTS: &str = "
CREATE TABLE IF NOT EXISTS ph_store_parts (
    id INTEGER PRIMARY KEY,
    payload TEXT NOT NULL
) STRICT;
CREATE TRIGGER IF NOT EXISTS ph_store_kv_parts AFTER UPDATE ON ph_store_kv
WHEN substr(old.payload, 1, 1) = '!' BEGIN
    DELETE FROM ph_store_parts WHERE id
    BETWEEN CAST(substr(old.payload, 2) AS INTEGER)
    AND CAST(substr(old.payload, instr(old.payload, '-') + 1) AS INTEGER);
END;
CREATE TRIGGER IF NOT EXISTS ph_store_forgotten_parts AFTER DELETE ON ph_store_kv
WHEN substr(old.payload, 1, 1) = '!' BEGIN
    DELETE FROM ph_store_parts WHERE id
    BETWEEN CAST(substr(old.payload, 2) AS INTEGER)
    AND CAST(substr(old.payload, instr(old.payload, '-') + 1) AS INTEGER);
END;
CREATE TRIGGER IF NOT EXISTS ph_store_event_parts AFTER DELETE ON ph_store_events
WHEN substr(old.payload, 1, 1) = '!' BEGIN
    DELETE FROM ph_store_parts WHERE id
    BETWEEN CAST(substr(old.payload, 2) AS INTEGER)
    AND CAST(substr(old.payload, instr(old.payload, '-') + 1) AS INTEGER);
END;
";

/// Work before others get a turn. A statement is 1, or more if it returns more
/// rows, and so are 4 KB of text. Each turn also makes the host write to its
/// disk, so a turn after each commit makes an edit several times slower.
const TURN: u32 = 1024;
/// So that a turn has at most 16 commits.
const COMMIT: u32 = TURN / 16;

/// The highest counter that a number of JavaScript holds exactly.
const MAX_COUNTER: u64 = (1 << 53) - 1;

pub struct EmbeddedStore<S> {
    sql: S,
    /// The work since the last turn of others.
    work: AtomicU32,
    /// The number of these turns.
    turns: AtomicU32,
    /// The exports that run.
    exports: Mutex<Vec<Weak<Mutex<Reading>>>>,
    /// The number of imports that began. Only the last one may write.
    imports: AtomicU32,
    /// Where the segments are.
    files: Option<Arc<dyn Files>>,
    old: old::Old,
    /// Set in a store that moved.
    moved: Mutex<Option<Arc<str>>>,
}

/// Nothing fails while it has one of these locks.
fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<S: Sql> EmbeddedStore<S> {
    /// Create the tables, or bring those of an earlier version up to date. A
    /// store of a later version is refused, and nothing in it changes.
    pub fn open(sql: S) -> Result<Self> {
        let store = Self::new(sql);
        store.transaction(|| {
            at_once(engine::migrate(&mut Open(&store)))?;
            store.sql.run(PARTS, &[]).map(drop)
        })?;
        store.find_old()?;
        let (namespace, key) = crate::moved::RECORD;
        let mark = at_once(engine::get(&mut Open(&store), namespace, key))?;
        *lock(&store.moved) = Moved::of(mark.value)?.map(|mark| mark.to.into());
        Ok(store)
    }
    /// Keep old operations in these files. A store that has some there cannot
    /// read them without this.
    pub fn with_files(mut self, files: Arc<dyn Files>) -> Self {
        self.files = Some(files);
        self
    }
    /// Whether operations of this store are in files.
    pub fn has_segments(&self) -> bool {
        self.old_after(0)
    }
    /// Open a store in which an import did not end, see
    /// [`StoreError::Unfinished`]. Only [`Store::begin_import`] and
    /// [`Self::continue_import`] work.
    pub fn unfinished(sql: S) -> Self {
        Self::new(sql)
    }
    /// Close a store for everything except an import, if it has nothing but
    /// records in these namespaces, which the import deletes. Otherwise this is
    /// a conflict.
    pub async fn give_up(&self, namespaces: &[&str]) -> Result<()> {
        let mut session = self.session().await;
        self.transaction(|| at_once(engine::give_up(&mut session, namespaces)))
    }
    /// The last note of the import that did not end, if it left one.
    pub async fn import_note(&self) -> Result<Option<Value>> {
        let kept = at_once(engine::kept(&mut self.session().await))?;
        let kept = kept.map(serde_json::from_value::<Kept>).transpose();
        let kept = kept.map_err(|e| StoreError::Backend(format!("invalid place: {e}")))?;
        Ok(kept.map(|kept| kept.note))
    }
    /// Which moves this unfinished store takes. `None` if it is complete.
    pub async fn import_moves(&self) -> Result<Option<Moves>> {
        at_once(engine::moves(&mut self.session().await))
    }
    /// The end of the import turns the move that it waits for into
    /// [`crate::Moved::arrived`].
    pub async fn set_import_moves(&self, moves: &Moves) -> Result<()> {
        let mut session = self.session().await;
        self.transaction(|| at_once(engine::set_moves(&mut session, moves)))
    }
    /// Go on with the import that did not end, after the lines before its last
    /// note. No earlier [`Importing`] can write after this.
    pub async fn continue_import(&self) -> Result<Option<(Importing<'_, S>, Value)>> {
        let kept = at_once(engine::kept(&mut self.session().await))?;
        let Some(kept) = kept else {
            return Ok(None);
        };
        let kept: Kept = serde_json::from_value(kept)
            .map_err(|e| StoreError::Backend(format!("invalid place: {e}")))?;
        Ok(Some((self.importing(kept.checks), kept.note)))
    }
    /// Like [`Store::begin_import`], for an import that keeps notes.
    pub async fn start_import(&self) -> Result<Importing<'_, S>> {
        let mut session = self.session().await;
        self.transaction(|| at_once(engine::close(&mut session)))?;
        let import = self.importing(Checks::default());
        // An earlier import can have left these.
        loop {
            let mut session = import.session().await?;
            if !self.transaction(|| at_once(engine::clear(&mut session)))? {
                break;
            }
        }
        // It can also come from an earlier version of this program.
        let mut session = import.session().await?;
        self.transaction(|| at_once(engine::renew(&mut session)))?;
        Ok(import)
    }
    fn importing(&self, checks: Checks) -> Importing<'_, S> {
        Importing {
            store: self,
            number: self.imports.fetch_add(1, Relaxed).wrapping_add(1),
            checks,
        }
    }
    fn new(sql: S) -> Self {
        Self {
            sql,
            work: AtomicU32::new(0),
            turns: AtomicU32::new(0),
            exports: Mutex::default(),
            imports: AtomicU32::new(0),
            files: None,
            old: old::Old::default(),
            moved: Mutex::default(),
        }
    }
    /// The database of the host.
    pub fn sql(&self) -> &S {
        &self.sql
    }

    fn transaction<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        let (mut work, mut answer) = (Some(work), None);
        self.sql.transaction(&mut || {
            let work = work
                .take()
                .ok_or_else(|| wrong("ran a transaction twice"))?;
            answer = Some(work()?);
            Ok(())
        })?;
        answer.ok_or_else(|| wrong("did not run a transaction"))
    }

    /// Wait here before a call and not after it. If the caller goes away in
    /// the pause, nothing was done, and it misses no result.
    async fn session(&self) -> Open<'_, S> {
        if self.work.load(Relaxed) >= TURN {
            // Each caller waits for a timer of its own, and then goes on in any
            // case. Nobody waits for another caller, who may never be polled
            // again, and a crowd cannot overtake somebody forever.
            let turn = self.turns.load(Relaxed);
            ph_rt::yield_now().await;
            // The first one that comes back starts to count again.
            let next = turn.wrapping_add(1);
            let first = self.turns.compare_exchange(turn, next, Relaxed, Relaxed);
            if first.is_ok() {
                self.work.store(0, Relaxed);
            }
        }
        Open(self)
    }

    /// Tell the exports what this commit changes.
    fn note(&self, batch: &Commit) {
        let mut exports = lock(&self.exports);
        if exports.is_empty() {
            return;
        }
        let changed = batch.changes.iter().map(|(ns, key, _)| (ns, key));
        let forgotten = batch.forgotten.iter().map(|(ns, key)| (ns, key));
        let names = changed.chain(forgotten);
        let names = names.map(|(ns, key)| (ns.clone(), key.clone()));
        let names = names.collect::<Vec<_>>();
        exports.retain(|export| {
            let Some(export) = export.upgrade() else {
                return false;
            };
            lock(&export).note(&names, &batch.fenced());
            true
        });
    }

    fn query(&self, mut s: Statement<'_>) -> Result<Vec<Vec<Cell>>> {
        for param in &mut s.params {
            // Names and lists are shorter, so this is the JSON of a record or
            // of an event.
            if let Param::Text(text) = param
                && text.len() > PART
            {
                *param = self.split(text)?.into();
            }
        }
        let mut rows = self.run(&s.text, &s.params)?;
        if let Some(column) = s.payload {
            for row in &mut rows {
                if let Some(Cell::Text(text)) = row.get_mut(column)
                    && text.starts_with(LONG)
                {
                    *text = self.join(text)?;
                }
            }
        }
        Ok(rows)
    }
    fn run(&self, text: &str, params: &[Param<'_>]) -> Result<Vec<Vec<Cell>>> {
        let rows = self.sql.run(text, params)?;
        let given = params.iter().map(|param| match param {
            Param::Text(text) => text.len(),
            _ => 0,
        });
        let found = rows.iter().flatten().map(|cell| match cell {
            Cell::Text(text) => text.len(),
            _ => 0,
        });
        let work = rows.len().max(1) + given.chain(found).sum::<usize>() / 4096;
        let work = u32::try_from(work).unwrap_or(TURN).min(TURN);
        self.work.fetch_add(work, Relaxed);
        Ok(rows)
    }
    /// Store the parts of a text, and return the name for its place.
    fn split(&self, mut text: &str) -> Result<String> {
        let last = "SELECT COALESCE(MAX(id),0) FROM ph_store_parts";
        let last = self.run(last, &[])?.pop();
        let first = last.ok_or_else(|| wrong("gave no answer"))?.int(0)? + 1;
        let mut next = first;
        while !text.is_empty() {
            let (part, rest) = text.split_at(text.floor_char_boundary(PART));
            self.run(
                "INSERT INTO ph_store_parts(id,payload) VALUES($1,$2)",
                &[next.into(), part.into()],
            )?;
            (text, next) = (rest, next + 1);
        }
        Ok(format!("{LONG}{first}-{}", next - 1))
    }
    fn join(&self, name: &str) -> Result<String> {
        let broken = || StoreError::Backend(format!("a long value is not complete: {name}"));
        let (first, last) = name[1..].split_once('-').ok_or_else(broken)?;
        let first: i64 = first.parse().map_err(|_| broken())?;
        let last: i64 = last.parse().map_err(|_| broken())?;
        let parts = self.run(
            "SELECT payload FROM ph_store_parts WHERE id BETWEEN $1 AND $2 ORDER BY id",
            &[first.into(), last.into()],
        )?;
        if parts.len() as i64 != last - first + 1 {
            return Err(broken());
        }
        let mut text = String::new();
        for mut part in parts {
            text += &part.name(0)?;
        }
        Ok(text)
    }
}

fn wrong(what: &str) -> StoreError {
    StoreError::Backend(format!("the database of the host {what}"))
}

struct Open<'a, S>(&'a EmbeddedStore<S>);

impl<S: Sql> Session for Open<'_, S> {
    type Row = Vec<Cell>;
    const DIALECT: Dialect = Dialect::Embedded;
    const MIGRATIONS: &'static [Migration] = S::MIGRATIONS;

    async fn rows(&mut self, s: Statement<'_>) -> Result<Vec<Self::Row>> {
        self.0.query(s)
    }
    fn has_files(&self) -> bool {
        self.0.files.is_some()
    }
    async fn script(&mut self, text: &'static str) -> Result<()> {
        self.0.sql.run(text, &[]).map(drop)
    }
    async fn now_ms(&mut self) -> Result<u64> {
        Ok(self.0.sql.now_ms())
    }
}

impl Row for Vec<Cell> {
    fn int(&mut self, column: usize) -> Result<i64> {
        match self.get(column) {
            Some(Cell::Int(n)) => Ok(*n),
            _ => Err(wrong("gave no number")),
        }
    }
    fn text(&mut self, column: usize) -> Result<Option<String>> {
        match self.get_mut(column) {
            Some(Cell::Text(text)) => Ok(Some(std::mem::take(text))),
            Some(Cell::Null) => Ok(None),
            _ => Err(wrong("gave no text")),
        }
    }
}

/// These count as work, so the next call that can wait gives others a turn.
impl<S: Sql> AtOnce for EmbeddedStore<S> {
    fn lookup_now(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        at_once(engine::lookup(&mut Open(self), ns, keys))
    }
    fn scan_now(
        &self,
        ns: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        at_once(engine::scan(&mut Open(self), ns, prefix, after, limit))
    }
}

#[async_trait]
impl<S: Sql> Store for EmbeddedStore<S> {
    fn at_once(&self) -> Option<&dyn AtOnce> {
        Some(self)
    }
    fn space(&self) -> Option<Space> {
        self.sql.space()
    }
    fn moved_to(&self) -> Option<Arc<str>> {
        lock(&self.moved).clone()
    }
    fn segments(&self) -> Option<&dyn Segments> {
        self.files.is_some().then_some(self as &dyn Segments)
    }
    async fn get(&self, ns: &str, key: &str) -> Result<Record> {
        engine::get(&mut self.session().await, ns, key).await
    }
    async fn records(
        &self,
        names: &[(&str, &str)],
        purges: &[&str],
    ) -> Result<(Vec<Record>, Vec<bool>)> {
        engine::records_of(&mut self.session().await, names, purges).await
    }
    async fn lookup(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        engine::lookup(&mut self.session().await, ns, keys).await
    }
    async fn lookup_text(&self, ns: &str, keys: &[&str], each: TextVisitor<'_>) -> Result<()> {
        engine::lookup_text(&mut self.session().await, ns, keys, each).await
    }
    async fn scan(
        &self,
        ns: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        engine::scan(&mut self.session().await, ns, prefix, after, limit).await
    }
    async fn deleted(&self, ns: &str, after: Option<&str>, limit: u32) -> Result<Deleted> {
        engine::deleted(&mut self.session().await, ns, after, limit).await
    }
    /// All pages belong to one commit, so nobody else gets a turn before the
    /// end. Ask for ranges that are not long.
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        validation::ranges(ranges)?;
        let mut session = self.session().await;
        self.transaction(|| at_once(engine::visit(&mut session, ranges, each)))
    }
    async fn stream(&self, stream: &Stream, from_index: u64, limit: u32) -> Result<Vec<Event>> {
        self.old_stream(stream, from_index, limit).await
    }
    async fn place(&self, stream: &Stream, index: u64, id: &str) -> Result<Option<u64>> {
        self.old_place(stream, index, id).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Result<Vec<Event>> {
        let mut session = self.session().await;
        if !self.old_after(after) {
            let found = engine::document(&mut session, id, branch, after, limit).await?;
            // On a host with threads, a move can have ended before the statement.
            if !self.old_after(after) {
                return Ok(found);
            }
        }
        validation::selected(&[id], branch, after, old::END, limit)?;
        self.old_between(Some((&[id], branch)), (after, old::END), limit)
            .await
    }
    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Result<bool> {
        self.old_operations(id, branch, ids).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Result<Vec<Event>> {
        let mut session = self.session().await;
        if !self.old_after(after) {
            let found = engine::feed(&mut session, after, limit).await?;
            if !self.old_after(after) {
                return Ok(found);
            }
        }
        validation::page(after, limit)?;
        self.old_between(None, (after, old::END), limit).await
    }
    async fn collection(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        let mut session = self.session().await;
        if !self.old_after(after) {
            let found = engine::collection(&mut session, ids, branch, after, through, limit);
            let found = found.await?;
            if !self.old_after(after) {
                return Ok(found);
            }
        }
        let names = validation::selected(ids, branch, after, through, limit)?;
        let names: Vec<_> = names.into_iter().collect();
        if after >= through || names.is_empty() {
            return Ok(Vec::new());
        }
        self.old_between(Some((&names, branch)), (after, through), limit)
            .await
    }
    async fn positions(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<u64>> {
        let names = validation::selected(ids, branch, after, through, limit)?;
        let names: Vec<_> = names.into_iter().collect();
        if after >= through || names.is_empty() {
            return Ok(Vec::new());
        }
        self.old_positions(Some((&names, branch)), (after, through), limit)
            .await
    }
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        self.old_at(ordinals).await
    }
    async fn head(&self) -> Result<u64> {
        engine::head(&mut self.session().await).await
    }
    async fn is_purged(&self, id: &str) -> Result<bool> {
        engine::is_purged(&mut self.session().await, id).await
    }
    async fn commit(&self, batch: Commit) -> Result<Receipt> {
        batch.inputs()?;
        let mut session = self.session().await;
        self.work.fetch_add(COMMIT, Relaxed);
        // Also if the commit fails, because an export reads what is there.
        self.note(&batch);
        let moved = batch.moves()?;
        let receipt = self.transaction(|| {
            if !(batch.purges.is_empty() && batch.removals.is_empty()) {
                self.old.forget();
            }
            at_once(async {
                let head = engine::locked_head(&mut session).await?;
                let (receipt, _) =
                    engine::decide(&mut session, &batch, batch.inputs()?, head).await?;
                engine::write(&mut session, &batch, &receipt, head).await?;
                Ok(receipt)
            })
        });
        // The host takes everything back after an error.
        let receipt = receipt.map_err(StoreError::unwritten)?;
        if let Some(moved) = moved {
            *lock(&self.moved) = moved;
        }
        Ok(receipt)
    }
    async fn purge_rest(&self) -> Result<bool> {
        let (mut after, mut failed) = (String::new(), None);
        loop {
            let mut session = self.session().await;
            self.work.fetch_add(COMMIT, Relaxed);
            let left = self.transaction(|| at_once(engine::purge_rest(&mut session, &after)))?;
            match left {
                Some((id, engine::Left::Files)) => match self.purge_files(&id).await {
                    Ok(()) => return Ok(true),
                    // The files of one document must not hold up the others.
                    Err(error) => {
                        failed.get_or_insert(error);
                        after = id;
                    }
                },
                Some(_) => return Ok(true),
                None => return failed.map_or(Ok(false), Err),
            }
        }
    }
    async fn begin_export(&self) -> Result<Box<dyn Export + '_>> {
        let at = Arc::new(Mutex::new(Reading::default()));
        lock(&self.exports).push(Arc::downgrade(&at));
        Ok(Box::new(Exporting {
            store: self,
            at,
            held: Default::default(),
        }))
    }
    async fn begin_import(&self) -> Result<Box<dyn Import + '_>> {
        Ok(Box::new(self.start_import().await?))
    }
    async fn now_ms(&self) -> Result<u64> {
        Ok(self.sql.now_ms())
    }
}

struct Exporting<'a, S> {
    store: &'a EmbeddedStore<S>,
    at: Arc<Mutex<Reading>>,
    /// Operations of segments for the next page.
    held: old::Held,
}
#[async_trait]
impl<S: Sql> Export for Exporting<'_, S> {
    /// Nobody else gets a turn within a page.
    async fn next(&mut self) -> Result<Page> {
        self.next_page().await
    }
}

/// What the store has about an import that did not end.
#[derive(Serialize, Deserialize)]
struct Kept {
    checks: Checks,
    note: Value,
}

/// An import into this store. Each page is a transaction of its own, because
/// nobody can wait in one. The store stays closed until the last one.
pub struct Importing<'a, S> {
    store: &'a EmbeddedStore<S>,
    number: u32,
    checks: Checks,
}
impl<'a, S: Sql> Importing<'a, S> {
    async fn session(&self) -> Result<Open<'a, S>> {
        let session = self.store.session().await;
        if self.store.imports.load(Relaxed) != self.number {
            let text = "another import into this store began";
            return Err(StoreError::Conflict(text.into()));
        }
        Ok(session)
    }
    /// Add these lines, and store the note with them. A later program can then
    /// go on after them, see [`EmbeddedStore::continue_import`].
    pub async fn add_noted(&mut self, lines: Vec<Line>, note: Value) -> Result<()> {
        self.add_lines(lines, Some(note)).await
    }
    async fn add_lines(&mut self, lines: Vec<Line>, note: Option<Value>) -> Result<()> {
        for line in &lines {
            match line {
                Line::Event(event) => exact(event.ordinal.max(event.index))?,
                Line::Record(record) => exact(record.revision)?,
                Line::Forgotten { .. } | Line::Purged(_) => {}
            }
        }
        let mut session = self.session().await?;
        let mut checks = self.checks.clone();
        self.store.transaction(|| {
            at_once(async {
                engine::import(&mut session, &mut checks, lines).await?;
                if let Some(note) = note {
                    let kept = Kept {
                        checks: checks.clone(),
                        note,
                    };
                    let kept = serde_json::to_value(kept);
                    let kept = kept.map_err(|e| StoreError::Backend(e.to_string()))?;
                    engine::keep(&mut session, &kept).await?;
                }
                Ok(())
            })
        })?;
        self.checks = checks;
        Ok(())
    }
}
#[async_trait]
impl<S: Sql> Import for Importing<'_, S> {
    async fn add(&mut self, lines: Vec<Line>) -> Result<()> {
        self.add_lines(lines, None).await
    }
    async fn finish(self: Box<Self>, head: u64) -> Result<()> {
        exact(head)?;
        loop {
            self.session().await?;
            if !self.store.purge_rest().await? {
                break;
            }
        }
        let mut session = self.session().await?;
        let work = engine::finish(&mut session, &self.checks, head);
        self.store.transaction(|| at_once(work))
    }
}
fn exact(counter: u64) -> Result<()> {
    if counter > MAX_COUNTER {
        let text = "this store holds counters up to 2^53 - 1";
        return Err(StoreError::Invalid(text.into()));
    }
    Ok(())
}
