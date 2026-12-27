//! The operations of an [`EmbeddedStore`] that lie in files, see
//! [`crate::segments`].
//!
//! A file waits, and nobody can wait between two statements of an answer. So
//! each read looks in one turn at the rows of the database and at the ones of
//! the segments. If it needs an operation of a file that it does not have, it
//! waits for the file and then looks again. An ordinal always has the same
//! operation, so what it has stays right. The answer comes from the last turn,
//! which shows one moment: moves and purges are complete before or after it.
use super::{EmbeddedStore, Exporting, Open, Sql, lock};
use crate::{
    Event, Result, StoreError, Stream, at_once,
    engine::{self, Known, Names},
    segments::{Files, Found, Hashed, Recent, Segments, decode, encode, folder, name},
    transfer::{Page, Text},
    validation,
};
use async_trait::async_trait;
use futures::future::try_join_all;
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

/// The memory for the compressed blocks of segments, and for the rows of
/// segments. An export needs one block for each document that was edited in the
/// same time.
const BLOCKS: usize = 3_000_000;
const ROWS: usize = 2_000_000;
/// A document with more segments does not fit into that memory, so a read looks
/// only at the ones that it needs.
const MANY: u32 = 300;
/// Files that one read loads at once. The platform waits with the seventh call.
const AT_ONCE: usize = 5;
/// It loads fewer at once if they are larger together. An operation can have
/// several megabytes.
const TOGETHER: u64 = 1_000_000;
/// Rows of segments that a read looks at in one step.
const STEP: u32 = 16;
/// The next operations that an export looks for at once, and the bytes that it
/// holds for them.
const AHEAD: u32 = 4000;
const HELD: usize = 4_000_000;
/// After every ordinal.
pub(super) const END: u64 = u64::MAX >> 1;
/// Each time, somebody moved operations while the read waited.
const TRIES: usize = 100;
/// After this time in milliseconds, no upload of an earlier program arrives any
/// more. No call of the platform can last so long.
const LATE: u64 = 60 * 60 * 1000;

type Bytes = Arc<Vec<u8>>;
/// The segments of one document and branch.
type Segmented = Arc<Vec<Arc<Known>>>;
/// Operations of files, by their ordinals.
pub(super) type Held = BTreeMap<u64, Event<Text>>;
/// Where the wanted operations are.
type Places = BTreeMap<u64, Arc<Known>>;

pub(super) struct Old {
    /// The last ordinal in a segment, or 0. Every read after it needs no file.
    last: AtomicU64,
    /// By the name of the file and the number of the block.
    blocks: Mutex<Recent<(String, usize), Bytes>>,
    /// By document and branch.
    rows: Mutex<Recent<(String, String), Segmented>>,
    /// How often `forget` ran. What a read loaded before it stays out of the
    /// memory.
    purges: AtomicU64,
    /// One move or purge at a time. So a purge finds the files of all moves.
    moving: futures::lock::Mutex<()>,
}
impl Default for Old {
    fn default() -> Self {
        Self {
            last: AtomicU64::new(0),
            blocks: Mutex::new(Recent::new(BLOCKS)),
            rows: Mutex::new(Recent::new(ROWS)),
            purges: AtomicU64::new(0),
            moving: Default::default(),
        }
    }
}
impl Old {
    /// Nothing about a purged document may stay in memory.
    pub fn forget(&self) {
        let mut blocks = lock(&self.blocks);
        self.purges.fetch_add(1, Relaxed);
        blocks.clear();
        lock(&self.rows).clear();
    }
}

fn restless() -> StoreError {
    StoreError::Backend("old operations moved again and again during a read".into())
}
fn whole(event: Event<Text>) -> Result<Event> {
    let payload = serde_json::from_str(event.payload.get());
    let payload = payload.map_err(|e| StoreError::Backend(format!("invalid stored JSON: {e}")))?;
    Ok(event.with(payload))
}
/// What a read finds in one moment.
enum Look<T> {
    Done(T),
    /// It needs these first.
    Wait(Places),
}
/// Leave the first `limit` places.
fn cut(places: &mut Places, limit: usize) {
    while places.len() > limit {
        places.pop_last();
    }
}

impl<S: Sql> EmbeddedStore<S> {
    pub(super) fn find_old(&self) -> Result<()> {
        let last = at_once(engine::last_archived(&mut Open(self)))?;
        self.old.last.store(last, Relaxed);
        Ok(())
    }
    /// Whether a segment can have an operation after this position.
    pub(super) fn old_after(&self, after: u64) -> bool {
        self.old.last.load(Relaxed) > after
    }
    /// Look at the rows and the segments of one moment. Also on a host with
    /// threads, no commit can happen in between.
    fn moment<T>(&self, look: impl FnOnce(&mut Open<'_, S>) -> Result<T>) -> Result<T> {
        self.transaction(|| look(&mut Open(self)))
    }
    fn files(&self) -> Result<&dyn Files> {
        let text = "old operations are in files, and this server does not have the place of them";
        let files = self.files.as_deref();
        files.ok_or_else(|| StoreError::Backend(text.into()))
    }

    /// The segments of one document and branch.
    fn known(&self, s: &mut Open<'_, S>, id: &str, branch: &str) -> Result<Segmented> {
        let key = (id.to_owned(), branch.to_owned());
        if let Some(known) = lock(&self.old.rows).get(&key) {
            return Ok(known);
        }
        let known = at_once(engine::segments_of(s, id, branch))?;
        let known = Arc::new(known.into_iter().map(Arc::new).collect::<Vec<_>>());
        if !known.is_empty() {
            let size = known.iter().map(|known| known.contents.size() + 200).sum();
            lock(&self.old.rows).put(key, known.clone(), size);
        }
        Ok(known)
    }
    /// The bytes of these blocks, from the memory or after a wait. Those that
    /// follow each other come with one call.
    async fn blocks(&self, known: &Known, blocks: Range<usize>) -> Result<Vec<(usize, Bytes)>> {
        let kept: Vec<_> = {
            let mut recent = lock(&self.old.blocks);
            let kept = |number| recent.get(&(known.name.clone(), number));
            blocks.clone().map(kept).collect()
        };
        if let Some(kept) = kept.into_iter().collect::<Option<Vec<_>>>() {
            return Ok(blocks.zip(kept).collect());
        }
        let purges = self.old.purges.load(Relaxed);
        let part = known.contents.part(&blocks);
        let name = &known.name;
        let bytes = self.files()?.read(name, part.clone()).await?;
        let bytes = bytes.ok_or_else(|| {
            StoreError::Backend(format!("the file {name} with old operations is missing"))
        })?;
        let mut recent = lock(&self.old.blocks);
        let found = blocks.map(|number| {
            let own = known.contents.part(&(number..number + 1));
            let [begin, end] = [own.start, own.end].map(|at| (at - part.start) as usize);
            // A file that is too short has another digest.
            let own = Arc::new(bytes.get(begin..end).unwrap_or_default().to_vec());
            known.contents.check(name, number, &own)?;
            let size = own.len() + name.len() + 100;
            if self.old.purges.load(Relaxed) == purges {
                recent.put((name.clone(), number), own.clone(), size);
            }
            Ok((number, own))
        });
        found.collect()
    }
    /// Wait for the operations at these places. It stops early when it holds
    /// this number of bytes.
    async fn load(&self, places: &Places, held: &mut Held, most: usize) -> Result<()> {
        // The parts of files with something that is missing, in the order of the
        // first such operation.
        let mut parts = Vec::<(&Known, Range<usize>)>::new();
        for (ordinal, known) in places {
            if held.contains_key(ordinal) {
                continue;
            }
            let number = known.contents.block(*ordinal);
            let last = parts.iter_mut().rev().find(|(of, _)| of.name == known.name);
            match last {
                Some((_, blocks)) if blocks.contains(&number) => {}
                Some((_, blocks)) if blocks.end == number => blocks.end += 1,
                _ => parts.push((known, number..number + 1)),
            }
        }
        let mut size: usize = held.values().map(|event| event.payload.get().len()).sum();
        let mut left = &parts[..];
        while !left.is_empty() {
            let mut together = 0;
            let fits = |(known, blocks): &&(&Known, Range<usize>)| {
                let part = known.contents.part(blocks);
                let first = together == 0;
                together += part.end - part.start;
                first || together <= TOGETHER
            };
            let count = left.iter().take(AT_ONCE).take_while(fits).count();
            let (parts, rest) = left.split_at(count);
            left = rest;
            let loads = parts
                .iter()
                .map(|(known, blocks)| self.blocks(known, blocks.clone()));
            for (blocks, (known, _)) in try_join_all(loads).await?.into_iter().zip(parts) {
                for (number, bytes) in blocks {
                    for event in decode(&bytes)? {
                        let place = places.get(&event.ordinal);
                        if place.is_some_and(|place| place.name == known.name) {
                            size += event.payload.get().len();
                            held.insert(event.ordinal, event);
                        }
                    }
                    let end = known.contents.block_end(number);
                    let own = places.range(known.contents.block_first(number)..end);
                    let mut own = own.filter(|(_, place)| place.name == known.name);
                    if let Some((ordinal, _)) = own.find(|(n, _)| !held.contains_key(n)) {
                        return Err(StoreError::Backend(format!(
                            "the file {} does not have the operation {ordinal}",
                            known.name
                        )));
                    }
                }
            }
            // The first ones are always new, so each call gets further.
            if size > most {
                break;
            }
        }
        Ok(())
    }

    /// The first positions in this part of the log, without their operations.
    pub(super) async fn old_positions(
        &self,
        names: Names<'_>,
        range: (u64, u64),
        limit: u32,
    ) -> Result<Vec<u64>> {
        self.session().await;
        self.moment(|s| {
            let old = self.places(s, names, range, limit as usize, |_| true)?;
            let mut found: BTreeSet<_> = old.into_keys().collect();
            for names in engine::lists::<Open<'_, S>>(names) {
                found.extend(at_once(engine::ordinals(s, names, range, (0, limit)))?);
            }
            Ok(found.into_iter().take(limit as usize).collect())
        })
    }

    /// The first places of segments in this part of the log.
    fn places(
        &self,
        s: &mut Open<'_, S>,
        names: Names<'_>,
        (after, through): (u64, u64),
        limit: usize,
        wanted: impl Fn(u64) -> bool,
    ) -> Result<Places> {
        let mut places = Places::new();
        let add = |places: &mut Places, known: &Arc<Known>| {
            let ordinals = known.contents.ordinals();
            let ordinals = ordinals.filter(|n| (after + 1..=through).contains(n) && wanted(*n));
            places.extend(ordinals.map(|n| (n, known.clone())));
            cut(places, limit);
        };
        // No later segment has one of the first places.
        let end = |places: &Places| match places.last_key_value() {
            Some((last, _)) if places.len() == limit => *last,
            _ => through,
        };
        if let Some(([id], branch)) = names
            && at_once(engine::has_few_segments(s, id, branch, MANY))?
        {
            for known in self.known(s, id, branch)?.iter() {
                if known.first > end(&places) {
                    break;
                }
                if known.last > after {
                    add(&mut places, known);
                }
            }
            return Ok(places);
        }
        for names in engine::lists::<Open<'_, S>>(names) {
            let mut begin = 0;
            loop {
                let range = (after, end(&places));
                let page = engine::segments_between(s, names, range, begin, STEP);
                let page = at_once(page)?;
                let more = page.len() == STEP as usize;
                for known in page {
                    begin = known.first;
                    add(&mut places, &Arc::new(known));
                }
                if !more {
                    break;
                }
            }
        }
        Ok(places)
    }

    /// The first operations in this part of the log, from both places.
    pub(super) async fn old_between(
        &self,
        names: Names<'_>,
        (after, through): (u64, u64),
        limit: u32,
    ) -> Result<Vec<Event>> {
        let mut held = Held::new();
        for _ in 0..TRIES {
            self.session().await;
            let look = self.moment(|s| {
                // Nothing after the last row of a full page matters, and nothing
                // after the last place of a full one.
                let mut end = through;
                for names in engine::lists::<Open<'_, S>>(names) {
                    let last = at_once(engine::nth(s, names, (after, end), limit))?;
                    end = last.unwrap_or(end);
                }
                let places = self.places(s, names, (after, end), limit as usize, |_| true)?;
                if places.keys().any(|ordinal| !held.contains_key(ordinal)) {
                    return Ok(Look::Wait(places));
                }
                if let Some((last, _)) = places.last_key_value()
                    && places.len() == limit as usize
                {
                    end = *last;
                }
                let mut found = BTreeMap::new();
                for names in engine::lists::<Open<'_, S>>(names) {
                    let rows = at_once(engine::between(s, names, (after, end), limit))?;
                    found.extend(rows.into_iter().map(|event| (event.ordinal, event)));
                }
                for ordinal in places.into_keys() {
                    if let Some(event) = held.remove(&ordinal) {
                        found.insert(ordinal, whole(event)?);
                    }
                }
                Ok(Look::Done(
                    found.into_values().take(limit as usize).collect(),
                ))
            })?;
            match look {
                Look::Done(found) => return Ok(found),
                Look::Wait(places) => self.load(&places, &mut held, usize::MAX).await?,
            }
        }
        Err(restless())
    }

    pub(super) async fn old_stream(
        &self,
        stream: &Stream,
        from: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        let mut session = self.session().await;
        let rows = at_once(engine::stream(&mut session, stream, from, limit))?;
        // The segments have the beginning of a stream, and its last operation is
        // always a row. So nothing is missing without a row here.
        let first = rows.first().map(|event| event.index);
        if first.is_none_or(|first| first == from) || !self.old_after(0) {
            return Ok(rows);
        }
        let mut held = Held::new();
        for _ in 0..TRIES {
            self.session().await;
            let look = self.moment(|s| {
                let mut rows = at_once(engine::stream(s, stream, from, limit))?;
                let first = rows.first().map_or(from, |event| event.index);
                let missing = (first - from).min(limit.into()) as usize;
                let known = self.known(s, &stream.document_id, &stream.branch)?;
                if missing == 0 || known.is_empty() {
                    return Ok(Look::Done(rows));
                }
                let mut places = Places::new();
                for known in known.iter() {
                    let scope = known.contents.scope(&stream.scope);
                    let scope = scope.filter(|(index, _)| (from..first).contains(index));
                    places.extend(scope.map(|(_, ordinal)| (ordinal, known.clone())));
                    // The ordinals of a stream have the order of its indexes.
                    cut(&mut places, missing);
                }
                if places.len() != missing {
                    return Err(StoreError::Backend(format!(
                        "{stream:?} does not have all operations from {from}"
                    )));
                }
                if places.keys().any(|ordinal| !held.contains_key(ordinal)) {
                    return Ok(Look::Wait(places));
                }
                let old = places.into_keys().filter_map(|n| held.remove(&n));
                let mut found = old.map(whole).collect::<Result<Vec<_>>>()?;
                found.append(&mut rows);
                found.truncate(limit as usize);
                Ok(Look::Done(found))
            })?;
            match look {
                Look::Done(found) => return Ok(found),
                Look::Wait(places) => self.load(&places, &mut held, usize::MAX).await?,
            }
        }
        Err(restless())
    }

    /// The place of an operation. The rows of the segments are enough, so this
    /// never waits for a file. They have only a filter for the IDs, so a wrong
    /// ID can pass, but almost never.
    pub(super) async fn old_place(
        &self,
        stream: &Stream,
        index: u64,
        id: &str,
    ) -> Result<Option<u64>> {
        self.session().await;
        self.moment(|s| {
            let rows = at_once(engine::stream(s, stream, index, 1))?;
            if let Some(event) = rows.first().filter(|event| event.index == index) {
                return Ok((event.operation_id == id).then_some(event.ordinal));
            }
            if !self.old_after(0) {
                return Ok(None);
            }
            let hashed = Hashed::new(id);
            let known = self.known(s, &stream.document_id, &stream.branch)?;
            let mut found = known
                .iter()
                .filter(|known| known.contents.may_have(&hashed))
                .flat_map(|known| known.contents.scope(&stream.scope));
            let found = found.find(|(at, _)| *at == index);
            Ok(found.map(|(_, ordinal)| ordinal))
        })
    }

    pub(super) async fn old_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        let mut held = Held::new();
        for _ in 0..TRIES {
            let mut session = self.session().await;
            if !self.old_after(0) {
                let found = at_once(engine::events_at(&mut session, ordinals))?;
                if !self.old_after(0) {
                    return Ok(found);
                }
            }
            let look = self.moment(|s| {
                let mut found = at_once(engine::events_at(s, ordinals))?;
                let mut missing = BTreeSet::from_iter(ordinals.iter().copied());
                for event in &found {
                    missing.remove(&event.ordinal);
                }
                let (Some(first), Some(last)) = (missing.first(), missing.last()) else {
                    return Ok(Look::Done(found));
                };
                let range = (first.saturating_sub(1), *last);
                if !self.old_after(range.0) {
                    return Ok(Look::Done(found));
                }
                let wanted = |ordinal| missing.contains(&ordinal);
                let places = self.places(s, None, range, missing.len(), wanted)?;
                if places.keys().any(|ordinal| !held.contains_key(ordinal)) {
                    return Ok(Look::Wait(places));
                }
                for event in places.into_keys().filter_map(|n| held.remove(&n)) {
                    found.push(whole(event)?);
                }
                found.sort_unstable_by_key(|event| event.ordinal);
                Ok(Look::Done(found))
            })?;
            match look {
                Look::Done(found) => return Ok(found),
                Look::Wait(places) => self.load(&places, &mut held, usize::MAX).await?,
            }
        }
        Err(restless())
    }

    /// Almost every ID is new, and then the rows of the segments are enough.
    pub(super) async fn old_operations(
        &self,
        id: &str,
        branch: &str,
        ids: &[String],
    ) -> Result<bool> {
        let mut session = self.session().await;
        let found = at_once(engine::has_operations(&mut session, id, branch, ids))?;
        if found || !self.old_after(0) {
            return Ok(found);
        }
        let hashed: Vec<_> = ids.iter().map(|id| Hashed::new(id)).collect();
        let mut looked = BTreeSet::new();
        // Each turn looks at one more file, so this ends.
        loop {
            self.session().await;
            let next = self.moment(|s| {
                if at_once(engine::has_operations(s, id, branch, ids))? {
                    return Ok(Err(true));
                }
                let known = self.known(s, id, branch)?;
                let next = known.iter().find(|known| {
                    !looked.contains(&known.name)
                        && hashed.iter().any(|id| known.contents.may_have(id))
                });
                Ok(next.cloned().ok_or(false))
            })?;
            // One after the other, because the first one almost always has it.
            let next = match next {
                Ok(next) => next,
                Err(found) => return Ok(found),
            };
            let blocks = 0..next.contents.blocks();
            for (_, bytes) in self.blocks(&next, blocks).await? {
                let events = decode(&bytes)?;
                if events.iter().any(|event| ids.contains(&event.operation_id)) {
                    return Ok(true);
                }
            }
            looked.insert(next.name.clone());
        }
    }

    /// Delete the files of this purged document, and then the last rows of the
    /// purge. The rows hide the document until then, also after an error.
    pub(super) async fn purge_files(&self, id: &str) -> Result<()> {
        // A move of this document ends before this, or fails at its end.
        let _turn = self.old.moving.lock().await;
        self.old.forget();
        let files = self.files()?;
        loop {
            // The folder also has the files that no row knows, for example after
            // the platform took the database back to an earlier moment.
            let names = files.list(&folder(id)).await?;
            if names.is_empty() {
                break;
            }
            for name in names {
                files.remove(&name).await?;
            }
        }
        loop {
            let mut s = self.session().await;
            if self.transaction(|| at_once(engine::purge_segments(&mut s, id)))? {
                return Ok(());
            }
        }
    }
}

#[async_trait]
impl<S: Sql> Segments for EmbeddedStore<S> {
    async fn next_document(
        &self,
        after: Option<(&str, &str)>,
        through: u64,
        least: u32,
    ) -> Result<Option<Found>> {
        let mut s = self.session().await;
        let next = at_once(engine::next_document(&mut s, after, through, least))?;
        Ok(next.map(|(document_id, branch, enough)| Found {
            document_id,
            branch,
            enough,
        }))
    }
    async fn move_out(&self, id: &str, branch: &str, through: u64, least: u32) -> Result<u32> {
        validation::document(id)?;
        validation::branch(branch)?;
        let _turn = self.old.moving.lock().await;
        let files = self.files()?;
        let mut s = self.session().await;
        let events = at_once(engine::oldest(&mut s, id, branch, through, least))?;
        let Some(first) = events.first().map(|event| event.ordinal) else {
            return Ok(0);
        };
        let (bytes, contents) = encode(&events)?;
        let now = self.sql.now_ms();
        let name = name(id, first, now, &bytes);
        let mut s = self.session().await;
        let note = engine::note_segment(&mut s, &name, id, branch, now);
        let note = self.transaction(|| at_once(note))?;

        files.write(&name, bytes.clone()).await?;
        // The database forgets the operations after this, so nothing else than
        // the file itself can tell that it is good.
        let size = 0..bytes.len() as u64;
        let stored = files.read(&name, size).await?;
        let stored = stored.ok_or_else(|| {
            StoreError::Backend(format!("the file {name} is missing after its upload"))
        })?;
        let mut found = Vec::new();
        for number in 0..contents.blocks() {
            let part = contents.part(&(number..number + 1));
            let block = stored.get(part.start as usize..part.end as usize);
            let block = block.unwrap_or_default();
            contents.check(&name, number, block)?;
            found.extend(decode(block)?);
        }
        let text = |event: &Event<Text>| serde_json::to_string(event).ok();
        if stored != bytes || !found.iter().map(text).eq(events.iter().map(text)) {
            return Err(StoreError::Backend(format!(
                "the file {name} has other operations"
            )));
        }

        let ordinals: Vec<_> = events.iter().map(|event| event.ordinal as i64).collect();
        let last = ordinals.last().map_or(0, |last| *last as u64);
        self.session().await;
        let closed = self.moment(|s| {
            at_once(engine::close_segment(s, note, id, &ordinals, &contents))?;
            // A read that does not find the rows sees these.
            self.old.last.fetch_max(last, Relaxed);
            lock(&self.old.rows).clear();
            Ok(())
        });
        match closed {
            // The purge deletes the file.
            Err(StoreError::Purged(_)) => return Ok(0),
            result => result?,
        }
        Ok(events.len() as u32)
    }
    async fn clean(&self) -> Result<Option<u64>> {
        let _turn = self.old.moving.lock().await;
        loop {
            let mut s = self.session().await;
            let notes = at_once(engine::noted(&mut s, 100))?;
            let Some(first) = notes.first() else {
                return Ok(None);
            };
            let next = first.at + LATE;
            let files = self.files()?;
            for note in &notes {
                files.remove(&note.name).await?;
            }
            // The upload of an earlier program can still arrive after this.
            let now = self.sql.now_ms();
            let done = notes.iter().filter(|note| note.at + LATE <= now);
            let done: Vec<_> = done.map(|note| note.id).collect();
            if done.is_empty() {
                return Ok(Some(next));
            }
            let mut s = self.session().await;
            self.transaction(|| at_once(engine::forget_notes(&mut s, &done)))?;
        }
    }
}

impl<S: Sql> Exporting<'_, S> {
    /// The next page, if a segment can have an operation of it. Nobody else gets
    /// a turn between the last look at the database and the end of the page.
    pub(super) async fn next_page(&mut self) -> Result<Page> {
        let Self { store, at, held } = self;
        for _ in 0..TRIES {
            store.session().await;
            let look = store.moment(|s| {
                let mut at = lock(at);
                let after = at.event();
                if !store.old_after(after) {
                    held.clear();
                    return at_once(engine::export(s, &mut at)).map(Look::Done);
                }
                let limit = AHEAD as usize;
                let last = at_once(engine::nth(s, None, (after, END), AHEAD))?;
                // The last page of the segments also passes the places of purged
                // operations.
                let last = last.unwrap_or(store.old.last.load(Relaxed));
                let places = store.places(s, None, (after, last), limit, |_| true)?;
                let last = match places.last_key_value() {
                    Some((last, _)) if places.len() == limit => *last,
                    _ => last,
                };
                // Somebody can have purged the others.
                held.retain(|ordinal, _| places.contains_key(ordinal));
                let missing = places.keys().find(|ordinal| !held.contains_key(ordinal));
                let end = missing.map_or(last, |missing| missing - 1);
                // Rows alone are no reason for a short page.
                if missing.is_some() && held.first_key_value().is_none_or(|(n, _)| *n > end) {
                    return Ok(Look::Wait(places));
                }
                at_once(engine::export_old(s, &mut at, held, end, AHEAD)).map(Look::Done)
            })?;
            match look {
                Look::Done(page) => return Ok(page),
                Look::Wait(places) => store.load(&places, held, HELD).await?,
            }
        }
        Err(restless())
    }
}
