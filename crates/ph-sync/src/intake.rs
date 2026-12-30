//! A push that is too large for the memory. Its caller hands it over page by
//! page, and gives its rows again when they are stored. In between, a few bytes
//! for each row are enough. The checks, their order and the stored steps are
//! the ones of a push that arrives as a whole.
use crate::{
    Channel, Envelope, INBOX, Role, Row, SyncManager,
    inbox::{Admission, Part, Step, Stored, Weighed, ordered, steps},
    is_damage,
    moves::door,
    quarantine::{Crowds, NoRoom, temporary},
    received::pack,
};
use anyhow::{Result, ensure};
use async_trait::async_trait;
use ph_reactor::{Entering, Subject};
use ph_rt::time::{Duration, SystemTime};
use ph_store::Commit;
use ph_wire::{DocumentKey, Fault};
use serde_json::json;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};
use tokio::sync::{Notify, OwnedMutexGuard};

/// A row of a push: the number of its envelope, and its number in there.
pub type Place = (u32, u32);

/// Gives the rows of a push again.
#[async_trait]
pub trait Rows: Send + Sync {
    async fn read(&self, places: &[Place]) -> Result<Vec<Row>>;
}

/// The channels with records of a push that is not stored completely.
const STAGING: &str = "sync.staging";
/// The step of a server with little memory. One write of it fits in a record
/// of any store.
const STEP: (usize, usize) = (256, 1024 * 1024);
/// How long a channel waits for the repair of a record before the next attempt.
const REPAIR: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
struct Note {
    document: u32,
    size: u32,
    ordinal: u64,
    place: Place,
}
impl Weighed for Note {
    fn ordinal(&self) -> u64 {
        self.ordinal
    }
    fn size(&self) -> Result<usize> {
        Ok(self.size as usize)
    }
}

/// The channels with received steps that wait for [`SyncManager::apply_step`].
#[derive(Clone, Default)]
pub(crate) struct Waiting {
    channels: Arc<Mutex<VecDeque<Turn>>>,
    news: Arc<Notify>,
}
/// A channel that waits.
struct Turn {
    role: Role,
    id: String,
    /// This program checked the steps when they arrived. A later program
    /// checks them again.
    fresh: bool,
    /// Nobody can apply the steps before the repair of a record, so the next
    /// attempt is not before this time.
    after: Option<SystemTime>,
}
impl Waiting {
    fn channels(&self) -> MutexGuard<'_, VecDeque<Turn>> {
        self.channels.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Returns whether somebody has to look again. A new request does not wait
    /// for the end of a pause.
    fn add(&self, turn: Turn) -> bool {
        let mut channels = self.channels();
        let mut others = channels.iter_mut();
        match others.find(|other| other.role == turn.role && other.id == turn.id) {
            Some(known) => known.after.take().is_some(),
            None => {
                channels.push_back(turn);
                true
            }
        }
    }
    /// The first channel without a pause.
    fn next(&self) -> Option<Turn> {
        let mut channels = self.channels();
        let now = SystemTime::now();
        let is_due = |turn: &Turn| turn.after.is_none_or(|after| after <= now);
        let place = channels.iter().position(is_due)?;
        channels.remove(place)
    }
}

/// The checks of a push whose pages are still arriving. Nobody else uses its
/// channel until this is dropped, and then nothing of the push is left.
pub struct Intake {
    manager: SyncManager,
    channel: Channel,
    admission: Admission,
    /// The envelopes without their rows.
    envelopes: Vec<Envelope>,
    documents: BTreeMap<DocumentKey, u32>,
    notes: Vec<Note>,
    /// The refusal of the first row that has one.
    refusal: Option<anyhow::Error>,
    _guard: OwnedMutexGuard<()>,
    /// Its drive does not move before the end.
    _entering: Option<Entering>,
}
impl SyncManager {
    /// Leave the steps of received operations to calls of
    /// [`SyncManager::apply_step`], for a server that must not work long at
    /// once. Then a large push has its answer when all of it is stored.
    pub fn with_steps(mut self) -> Self {
        self.waiting = Some(Waiting::default());
        self
    }
    /// Go on with what is stored for a channel, unless `apply_step` does it.
    /// Returns whether something was applied. `fresh` steps passed the checks
    /// just now. What has no room stays, and that is no error.
    pub(crate) async fn settle(&self, state: &mut Channel, fresh: bool) -> Result<bool> {
        let key = state.storage_key();
        // Another server of this store can have applied the stored page.
        if state.parts == 0
            && self.crowds.has(&key)
            && self.reactor.store().get(INBOX, &key).await?.value.is_none()
        {
            self.crowds.forget(&key);
        }
        if self.crowds.rests(&key, state.quarantined.len()) {
            return Ok(false);
        }
        if let Some(waiting) = &self.waiting
            && state.parts > 1
        {
            let (role, id) = (state.role, state.id.clone());
            let turn = Turn {
                role,
                id,
                fresh,
                after: None,
            };
            if waiting.add(turn) {
                waiting.news.notify_one();
            }
            return Ok(false);
        }
        match self.resume_inbox(state, fresh).await {
            Err(error) if error.is::<NoRoom>() => Ok(false),
            resumed => resumed,
        }
    }
    /// The next page can only be stored after the one before it.
    pub(crate) fn settled(&self, state: &Channel) -> Result<()> {
        ensure!(!self.crowds.has(&state.storage_key()), Crowds::refusal());
        ensure!(
            state.parts == 0,
            Fault::SERVER_BUSY.because(
                "The server still works at the last operations of this channel. Try again later."
            )
        );
        Ok(())
    }
    /// Ends when `apply_step` has something new to do.
    pub async fn step_waits(&self) {
        match &self.waiting {
            Some(waiting) => waiting.news.notified().await,
            None => std::future::pending().await,
        }
    }
    /// When [`SyncManager::apply_step`] has something to do without a new
    /// request.
    pub fn next_step(&self) -> Option<SystemTime> {
        let channels = self.waiting.as_ref()?.channels();
        let times = channels.iter();
        times
            .map(|turn| turn.after.unwrap_or(SystemTime::UNIX_EPOCH))
            .min()
    }
    /// Apply one step of a channel that waits. Returns its number of rows, or
    /// `None` if nothing waits now. After a temporary error it waits again.
    pub async fn apply_step(&self) -> Result<Option<usize>> {
        let Some(waiting) = &self.waiting else {
            return Ok(None);
        };
        let Some(mut turn) = waiting.next() else {
            return Ok(None);
        };
        let _guard = self.lock(&turn.role.key(&turn.id)).await;
        match self.take_step(&turn).await {
            // The next push or poll begins with it again.
            Err(error) if error.is::<NoRoom>() => Ok(Some(0)),
            Ok((rows, more)) => {
                if more {
                    waiting.add(turn);
                }
                Ok(Some(rows))
            }
            // The others go on, and this one goes on by itself after the repair.
            Err(error) if is_damage(&error) => {
                self.tell_damage(&error);
                turn.after = Some(SystemTime::now() + REPAIR);
                waiting.add(turn);
                Ok(Some(0))
            }
            Err(error) if temporary(&error) => {
                waiting.add(turn);
                Err(error)
            }
            Err(error) => {
                tracing::error!(
                    id = turn.id,
                    role = ?turn.role,
                    "the channel waits, because its stored operations cannot be applied: {}",
                    ph_wire::reason(&error)
                );
                Ok(Some(0))
            }
        }
    }
    /// Returns the number of rows, and whether the channel has more steps.
    async fn take_step(&self, turn: &Turn) -> Result<(usize, bool)> {
        let (_, Some(mut state)) = self.maybe(turn.role, &turn.id).await? else {
            return Ok((0, false));
        };
        let receipt = &mut Default::default();
        let rows = self.resume_step(&mut state, turn.fresh, receipt).await?;
        Ok((rows.unwrap_or_default(), state.parts > 0))
    }

    /// Begin to receive a large push of this number of operations and
    /// envelopes. `id` is the channel of its first envelope.
    pub async fn begin_push(
        &self,
        subject: &Subject,
        id: &str,
        operations: usize,
        envelopes: usize,
    ) -> Result<Intake> {
        let guard = self.lock(&Role::Serve.key(id)).await;
        let mut channel = self.served(id, subject).await?;
        self.settle(&mut channel, false).await?;
        self.settled(&channel)?;
        self.check_count(operations, envelopes)?;
        let entering = self.reactor.enter([door(&channel.drive)])?;
        Ok(Intake {
            _entering: entering,
            manager: self.clone(),
            admission: Admission::new(&channel),
            channel,
            envelopes: Vec::with_capacity(envelopes),
            documents: BTreeMap::new(),
            notes: Vec::with_capacity(operations),
            refusal: None,
            _guard: guard,
        })
    }
}
impl Intake {
    /// Check the next rows. `first` is the place of the first one. An envelope
    /// can go on in the next call. An error waits for the end, because another
    /// one can come before it.
    pub async fn page(&mut self, first: Place, envelopes: Vec<Envelope>) {
        let (number, mut row) = first;
        for (number, mut envelope) in (number..).zip(envelopes) {
            if self.refusal.is_none()
                && let Err(error) = self.rows((number, row), &envelope).await
            {
                self.refusal = Some(error);
            }
            row = 0;
            if number as usize == self.envelopes.len() {
                // Only its key and what it depends on give the order.
                envelope.operations = None;
                envelope.cursor = None;
                envelope.channel_meta.id = String::new();
                self.envelopes.push(envelope);
            }
        }
    }
    async fn rows(&mut self, (number, first): Place, envelope: &Envelope) -> Result<()> {
        let (manager, state) = (&self.manager, &mut self.channel);
        let kept = manager.admit(state, &mut self.admission, envelope).await?;
        for ((row, given), kept) in (first..).zip(envelope.rows()).zip(kept) {
            if !kept {
                continue;
            }
            let next = u32::try_from(self.documents.len())?;
            let key = given.context.key();
            self.notes.push(Note {
                document: *self.documents.entry(key).or_insert(next),
                size: u32::try_from(given.size()?)?,
                ordinal: given.context.ordinal,
                place: (number, row),
            });
        }
        Ok(())
    }
    /// Store all of it, or refuse all of it. The answer of the push.
    pub async fn end(mut self, rows: &dyn Rows) -> Result<bool> {
        let order = ordered(&self.envelopes)?;
        if let Some(refusal) = self.refusal {
            return Err(refusal);
        }
        self.admission.end(&mut self.channel);
        let groups = groups(&self.notes, &order);
        drop((self.notes, self.envelopes, self.documents));
        let steps = steps(groups, self.admission.high, STEP)?;
        let (manager, mut state) = (self.manager, self.channel);
        let high = self.admission.high;
        manager.stage_steps(&mut state, steps, high, rows).await?;
        let page = state.inbox.clone();
        let applied = manager.settle(&mut state, true).await;
        manager.answer_push(&state, page, applied.map(drop)).await
    }
}
impl SyncManager {
    async fn stage_steps(
        &self,
        state: &mut Channel,
        steps: Vec<Step<Note>>,
        high: u64,
        rows: &dyn Rows,
    ) -> Result<()> {
        // A program that ends before the last commit leaves records that no
        // channel names. This mark tells the next program.
        let mut batch = Commit::default();
        batch.put(STAGING, state.storage_key(), json!(state.id));
        self.reactor.store().commit(batch).await?;
        self.clear_inbox(&state.storage_key(), state.revision, None)
            .await?;
        let page = Stored::new(state.revision);
        let last = steps.len().saturating_sub(1);
        let mut staged = 0;
        for (n, (documents, processed)) in steps.into_iter().enumerate() {
            let places: Vec<_> = documents.iter().flatten().map(|note| note.place).collect();
            let mut given = rows.read(&places).await?.into_iter();
            let mut step = Vec::with_capacity(documents.len());
            for notes in documents {
                let rows: Vec<_> = given.by_ref().take(notes.len()).collect();
                let same = rows.len() == notes.len()
                    && rows
                        .iter()
                        .zip(&notes)
                        .all(|(row, note)| row.ordinal() == note.ordinal);
                ensure!(same, "the rows of a push changed while it arrived");
                step.push(rows);
            }
            let part = Part::new(state.transport_id(), (step, processed));
            staged += part.envelopes.len();
            let mut batch = Commit::default();
            batch.put(INBOX, state.inbox_key(&page.name, n as u64), pack(&part)?);
            if n < last {
                self.reactor.store().commit(batch).await?;
                continue;
            }
            batch.delete(STAGING, state.storage_key());
            state.parts = n as u64 + 1;
            state.inbox = Some(page.clone());
            state.staged = staged;
            state.progress.seen = state.progress.seen.max(high);
            self.save(state, batch).await?;
        }
        Ok(())
    }
    /// Remove the steps of pushes whose last commit never came. A push that came
    /// after such a one has complete steps, and they stay.
    pub(crate) async fn forget_staging(&self) -> Result<()> {
        let store = self.reactor.store();
        loop {
            let marks = store.scan(STAGING, "", None, 64).await?;
            if marks.is_empty() {
                return Ok(());
            }
            for mark in marks {
                let _guard = self.lock(&mark.key).await;
                let found = store.get(STAGING, &mark.key).await?.value;
                if let Some(id) = found.as_ref().and_then(|id| id.as_str()) {
                    let (revision, channel) = self.maybe(Role::Serve, id).await?;
                    let parts = channel.as_ref().map_or(0, |channel| channel.parts);
                    let page = channel.and_then(|channel| channel.inbox);
                    // An earlier version stored steps without a name.
                    if parts == 0 || page.is_some() {
                        let named = page.as_ref().map(|page| page.name.as_str());
                        self.clear_inbox(&mark.key, revision, named).await?;
                    }
                    let mut batch = Commit::default();
                    batch.delete(STAGING, mark.key);
                    store.commit(batch).await?;
                }
            }
        }
    }
}

/// The rows of each document, in the order of a push that arrives as a whole.
fn groups(notes: &[Note], order: &[usize]) -> Vec<Vec<Note>> {
    let mut groups = Vec::<Vec<Note>>::new();
    let mut index = BTreeMap::new();
    for &envelope in order {
        let start = notes.partition_point(|note| (note.place.0 as usize) < envelope);
        let rows = notes[start..].iter();
        for note in rows.take_while(|note| note.place.0 as usize == envelope) {
            let group = *index.entry(note.document).or_insert_with(|| {
                groups.push(vec![]);
                groups.len() - 1
            });
            groups[group].push(*note);
        }
    }
    for rows in &mut groups {
        rows.sort_by_key(|note| note.ordinal);
    }
    groups
}
