//! The memory that all requests of a host use together, and on a small host
//! their answers too.
//!
//! Each request weighs the bytes of its text and something for each value in
//! it, and so does each answer. A host such as a Worker ends if they need too
//! much memory, so one that finds no room gets a refusal in place of the
//! others. A native server has more room. There a request waits for it, see
//! [`Room::enter`], and each answer has a limit of its own, see [`Own`]. What
//! the answers have above a free part comes from another room, see [`Answers`].
use super::{failure, later};
use crate::limits::Callers;
use axum::{
    body::{Body, BodyDataStream, Bytes, HttpBody},
    extract::Request,
    http::StatusCode,
    middleware::Next,
    response::Response,
};
use futures::{StreamExt, stream};
use ph_wire::{Fault, Weight};
use std::{
    fmt,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// What all requests can weigh together. The largest edit needs about 16 times
/// its size, and the program of a Worker can have about 100 MB.
pub(super) const ROOM: usize = 5 * 1024 * 1024;
/// An answer needs so many times less memory than an edit of its weight.
const SHARE: usize = 4;
/// What the values of one answer can weigh.
pub const MOST_ANSWER: usize = ROOM * SHARE;
/// So much of each answer is free on a host with more memory.
const FREE_ANSWER: usize = 4 * 1024 * 1024;
/// A larger answer takes its place in such steps, and not for each value.
const STEP: usize = 64 * 1024;
/// So much of each request is free, so that small ones always find room.
const FREE: usize = 64 * 1024;
/// An eighth of a room with callers is only for requests that need at most this,
/// so that they do not wait behind a large one.
const SMALL: usize = 1024 * 1024;
/// What the open subscriptions of one caller can weigh together. Callers behind
/// a proxy can share one name, so [`LIGHT`] of each subscription is free.
const KEPT: usize = 8 * 1024 * 1024;
/// More than a usual subscription weighs.
const LIGHT: usize = 4 * 1024;
/// The same for all callers. Only those that weigh more than [`FREE`] count, so
/// that a small one never fails because of others.
const ALL_KEPT: usize = 8 * KEPT;
/// The same for what every one of them weighs above [`LIGHT`].
const ALL_ABOVE: usize = 32 * KEPT;
/// How many subscriptions one caller can have open, also if they are small.
const MANY: usize = 16 * 1024;
/// The same for all callers.
const ALL_MANY: usize = 4 * MANY;
/// The first one in the line looks for its room so often.
const AGAIN: Duration = Duration::from_millis(20);
/// How long a request can wait for room.
const WAIT: Duration = Duration::from_secs(30);
/// How long a client with a place can send nothing before it loses the place.
const PAUSE: Duration = Duration::from_secs(10);
/// How long a refused client can go on sending before it gets its answer.
pub(super) const REST: Duration = Duration::from_secs(30);

/// Why a request has no place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Full {
    /// Others need the room now.
    Busy,
    /// The request alone weighs more than the limit.
    Never { weight: usize, limit: usize },
    /// The open subscriptions of this caller have too much already.
    Kept { limit: usize },
    /// This caller has so many open subscriptions already.
    Many { limit: usize },
}
impl fmt::Display for Full {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Busy => f.write_str("Other large requests and subscriptions have the memory of the server now. Try again later."),
            Self::Never { weight, limit } => write!(
                f,
                "The request needs too much memory. Its bytes, with 32 more for each value and 320 for each object, are {weight}, and the limit is {limit}."
            ),
            Self::Kept { limit } => write!(
                f,
                "The open subscriptions of one caller can have {limit} bytes, with 32 more for each value and 320 for each object. The first {LIGHT} of each do not count."
            ),
            Self::Many { limit } => write!(f, "One caller can have {limit} open subscriptions."),
        }
    }
}
impl Full {
    pub(super) fn code(self) -> &'static str {
        match self {
            Self::Busy => Fault::SERVER_BUSY.name(),
            Self::Never { .. } | Self::Kept { .. } | Self::Many { .. } => "PAYLOAD_TOO_LARGE",
        }
    }
    pub(super) fn answer(self) -> Response {
        let (code, text) = (self.code(), self.to_string());
        match self {
            Self::Busy => later(failure(StatusCode::SERVICE_UNAVAILABLE, code, &text)),
            Self::Never { .. } | Self::Kept { .. } | Self::Many { .. } => {
                let mut answer = failure(StatusCode::PAYLOAD_TOO_LARGE, code, &text);
                answer.extensions_mut().insert(self);
                answer
            }
        }
    }
}

/// What a request holds of the room. Dropping it gives it back.
#[derive(Debug, Default)]
pub struct Place {
    all: Option<OwnedSemaphorePermit>,
    /// The same of the part that one caller can have.
    own: Option<OwnedSemaphorePermit>,
    /// Of a subscription: of the number for this caller, of the number for all
    /// and of what all can weigh.
    _open: Option<[OwnedSemaphorePermit; 3]>,
    /// Of the whole request, if a caller entered with it.
    weight: usize,
}
impl Place {
    fn size(&self) -> usize {
        self.all.as_ref().map_or(0, |permit| permit.num_permits())
    }
    fn is_empty(&self) -> bool {
        self.all.is_none()
    }
    /// Give back what this weight does not need.
    fn shrink(&mut self, weight: usize) {
        self.give(self.size().saturating_sub(weight.saturating_sub(FREE)));
    }
    fn give(&mut self, more: usize) {
        for permit in [&mut self.all, &mut self.own].into_iter().flatten() {
            drop(permit.split(more));
        }
    }
}

fn join(held: &mut Option<OwnedSemaphorePermit>, more: OwnedSemaphorePermit) {
    match held {
        Some(held) => held.merge(more),
        none => *none = Some(more),
    }
}

/// Wait in a line. Only the first one looks for its room, and nobody holds a
/// part of it while they wait.
async fn wait_for(
    line: Arc<Semaphore>,
    free: &Arc<Semaphore>,
    needs: u32,
) -> Option<OwnedSemaphorePermit> {
    let _first = line.acquire_owned().await.ok()?;
    loop {
        if let Ok(permit) = free.clone().try_acquire_many_owned(needs) {
            return Some(permit);
        }
        ph_rt::time::sleep(AGAIN).await;
    }
}

/// A part of the room, and what each caller has of it.
#[derive(Clone)]
struct Part {
    free: Arc<Semaphore>,
    /// Those who wait for it.
    line: Arc<Semaphore>,
    /// The most for one caller.
    share: usize,
    callers: Callers,
    lines: Callers,
}
impl Part {
    fn new(size: usize, share: usize) -> Self {
        Self {
            free: Arc::new(Semaphore::new(size)),
            line: Arc::new(Semaphore::new(1)),
            share,
            callers: Callers::default(),
            lines: Callers::default(),
        }
    }
    /// A place, if there is one now.
    fn now(&self, caller: &str, needs: u32) -> Option<Place> {
        let own = self.callers.line(caller, self.share);
        let own = own.try_acquire_many_owned(needs).ok()?;
        let all = self.free.clone().try_acquire_many_owned(needs).ok()?;
        Some(Place {
            all: Some(all),
            own: Some(own),
            ..Place::default()
        })
    }
    /// A place, after those who came before.
    async fn enter(&self, caller: &str, needs: u32) -> Place {
        let own = self.callers.line(caller, self.share);
        Place {
            own: wait_for(self.lines.line(caller, 1), &own, needs).await,
            all: wait_for(self.line.clone(), &self.free, needs).await,
            ..Place::default()
        }
    }
}

#[derive(Clone)]
pub struct Room {
    size: usize,
    large: Part,
    /// For small requests of callers. Without callers it has nothing.
    small: Part,
    /// What the subscriptions of each caller keep. It is no part of the room,
    /// because they have no end.
    kept: Callers,
    /// What the large ones of all callers can keep.
    all_kept: Arc<Semaphore>,
    /// What all of them can keep above the free part of each.
    all_above: Arc<Semaphore>,
    /// How many each caller and all of them can still open.
    open: Callers,
    all_open: Arc<Semaphore>,
}
impl Default for Room {
    fn default() -> Self {
        Self::new(ROOM)
    }
}
impl Room {
    pub(crate) fn new(size: usize) -> Self {
        Self::divided(size, 0)
    }
    /// For [`Room::enter`].
    pub(crate) fn with_callers(size: usize) -> Self {
        Self::divided(size, size / 8)
    }
    fn divided(size: usize, small: usize) -> Self {
        let size = size.min(Semaphore::MAX_PERMITS);
        Self {
            size,
            large: Part::new(size - small, size / 2),
            small: Part::new(small, small / 2),
            kept: Callers::default(),
            all_kept: Arc::new(Semaphore::new(ALL_KEPT.min(size))),
            all_above: Arc::new(Semaphore::new(ALL_ABOVE.min(size))),
            open: Callers::default(),
            all_open: Arc::new(Semaphore::new(ALL_MANY)),
        }
    }
    /// The place for this text of a caller, after others left if they have to.
    /// One caller can have half of the room, so that others find a place too.
    pub(crate) async fn enter(&self, caller: &str, text: &[u8]) -> Result<Place, Full> {
        let weight = Weight::of(text).total();
        let mut place = match needed(weight, self.large.share)? {
            0 => Place::default(),
            needs => match self.small(caller, needs) {
                Some(place) => place,
                None => {
                    let place = self.large.enter(caller, needs);
                    let place = ph_rt::time::timeout(WAIT, place).await;
                    place.map_err(|_| Full::Busy)?
                }
            },
        };
        place.weight = weight;
        Ok(place)
    }
    /// A place that no large request can take.
    fn small(&self, caller: &str, needs: u32) -> Option<Place> {
        let is_small = needs as usize <= SMALL.min(self.size / 64);
        is_small.then(|| self.small.now(caller, needs)).flatten()
    }
    /// Make the place of a caller larger, if there is room now. It has values
    /// already, so it cannot wait for the others.
    pub(super) fn add(&self, caller: &str, place: &mut Place, weight: usize) -> Result<(), Full> {
        if weight == 0 {
            return Ok(());
        }
        let (limit, needs) = (self.large.share, weight.saturating_add(place.size()));
        if needs > limit {
            return Err(Full::Never {
                weight: weight.saturating_add(place.weight),
                limit,
            });
        }
        let whole = place.weight + weight;
        let in_large =
            |permit: &OwnedSemaphorePermit| Arc::ptr_eq(permit.semaphore(), &self.large.free);
        match place {
            Place {
                all: Some(all),
                own: Some(own),
                ..
            } if in_large(all) => {
                let more = self.large.now(caller, weight as u32).ok_or(Full::Busy)?;
                more.all.into_iter().for_each(|permit| all.merge(permit));
                more.own.into_iter().for_each(|permit| own.merge(permit));
            }
            _ => {
                let needs = needs as u32;
                let found = self.small(caller, needs);
                let found = found.or_else(|| self.large.now(caller, needs));
                *place = found.ok_or(Full::Busy)?;
            }
        }
        place.weight = whole;
        Ok(())
    }
    /// Move a subscription out of the room. It can stay open for days, and then
    /// others would find no place.
    pub(super) fn keep(&self, caller: &str, place: &mut Place) -> Result<(), Full> {
        let one = self.open.line(caller, MANY).try_acquire_owned();
        let one = one.map_err(|_| Full::Many { limit: MANY })?;
        let every = self.all_open.clone().try_acquire_owned();
        let every = every.map_err(|_| Full::Busy)?;
        let limit = KEPT.min(self.large.share);
        let needs = |weight| u32::try_from(weight).unwrap_or(u32::MAX);
        let line = self.kept.line(caller, limit);
        let above = needs(place.weight.saturating_sub(LIGHT));
        let own = line.try_acquire_many_owned(above);
        let own = own.map_err(|_| Full::Kept { limit })?;
        let part = self.all_above.clone().try_acquire_many_owned(above);
        let part = part.map_err(|_| Full::Busy)?;
        let all = (place.weight > FREE).then(|| {
            let all = self.all_kept.clone();
            all.try_acquire_many_owned(needs(place.weight))
        });
        *place = Place {
            all: all.transpose().map_err(|_| Full::Busy)?,
            own: Some(own),
            _open: Some([one, every, part]),
            weight: place.weight,
        };
        Ok(())
    }
    /// The place for this text, if there is room now.
    pub fn place(&self, text: &[u8]) -> Result<Place, Full> {
        let mut place = Place::default();
        self.grow(&mut place, Weight::of(text).total())?;
        Ok(place)
    }
    /// The place for this weight, after others left if they have to. Only for a
    /// request that needs no memory meanwhile.
    pub(super) async fn wait(&self, weight: usize) -> Result<Place, Full> {
        let needs = needed(weight, self.size)?;
        let permit = self.large.free.clone().acquire_many_owned(needs);
        match ph_rt::time::timeout(WAIT, permit).await {
            Ok(permit) => Ok(Place {
                all: permit.ok(),
                ..Place::default()
            }),
            Err(_) => Err(Full::Busy),
        }
    }
    /// Make a place larger, so that it is enough for this weight.
    pub(super) fn grow(&self, place: &mut Place, weight: usize) -> Result<(), Full> {
        let more = needed(weight, self.size)?.saturating_sub(place.size() as u32);
        if more == 0 {
            return Ok(());
        }
        let permit = self.large.free.clone().try_acquire_many_owned(more);
        let permit = permit.map_err(|_| Full::Busy)?;
        join(&mut place.all, permit);
        Ok(())
    }
    /// Answer a request, and count its body while it arrives. The place is held
    /// until the answer. The answer has a place of its own as [`Answer`] in its
    /// extensions, which the host keeps until the client has it.
    pub async fn answer(&self, request: Request, next: Next) -> Response {
        let reads = request.method().is_safe();
        let ticket = Ticket(Arc::new(Mutex::new(Arriving {
            room: self.clone(),
            place: Place::default(),
            weight: Weight::default(),
            counts: true,
            values: true,
            refused: None,
        })));
        let mut request = request.map(|body| ticket.follow(body));
        request.extensions_mut().insert(ticket.clone());
        let answer = next.run(request).await;
        // The handler only knows that the body ended early.
        let Some((refusal, rest)) = ticket.state().refused.take() else {
            drop(ticket);
            return self.counted(answer, reads);
        };
        // A client that still sends would miss the answer.
        let _ = ph_rt::time::timeout(REST, super::drain(rest)).await;
        refusal
    }
    /// An answer that is in the memory as a whole, with its place.
    fn counted(&self, mut answer: Response, reads: bool) -> Response {
        let size = answer.body().size_hint().exact().unwrap_or(0) as usize;
        if answer.extensions().get::<Answer>().is_some() || size <= FREE {
            return answer;
        }
        let own = Answer::new(self.clone());
        if !reads {
            own.changes();
        }
        match own.sends(size) {
            Ok(()) => {
                answer.extensions_mut().insert(own);
                answer
            }
            Err(refusal) => refusal.answer(),
        }
    }
}
/// What a request of this weight needs of a room with this limit.
fn needed(weight: usize, limit: usize) -> Result<u32, Full> {
    if weight > limit {
        return Err(Full::Never { weight, limit });
    }
    Ok(weight.saturating_sub(FREE) as u32)
}

const TOO_LARGE: &str = "ANSWER_TOO_LARGE";
/// Why an answer has no place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NoAnswer {
    full: Full,
    /// Something changed already, so nobody may just ask again.
    changed: bool,
}
impl NoAnswer {
    /// Whether this error is about the place of an answer. A resolver can fail
    /// with the same code.
    pub(crate) fn made(error: &async_graphql::ServerError) -> bool {
        error.source::<Self>().is_some()
    }
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self {
                full: Full::Busy,
                changed: false,
            } => Fault::SERVER_BUSY.name(),
            _ => TOO_LARGE,
        }
    }
    /// For one field, or for a whole operation.
    pub(crate) fn error(self) -> async_graphql::ServerError {
        let mut error = crate::weight::refusal(self.to_string(), self.code(), None);
        error.source = Some(Arc::new(self));
        error
    }
    fn answer(self) -> Response {
        if self.code() == Fault::SERVER_BUSY.name() {
            return self.full.answer();
        }
        let status = StatusCode::INTERNAL_SERVER_ERROR;
        failure(status, self.code(), &self.to_string())
    }
}
impl fmt::Display for NoAnswer {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.full {
            Full::Busy if !self.changed => self.full.fmt(f)?,
            Full::Busy => f.write_str(
                "The server works at other large requests, and has no memory for this answer.",
            )?,
            Full::Never { limit, .. } => write!(
                f,
                "The answer needs too much memory. Ask for less at once, and for each value only once. Its values can have {limit} bytes as JSON, with 32 more for each value and 320 for each object and for each field that runs."
            )?,
            Full::Kept { .. } | Full::Many { .. } => self.full.fmt(f)?,
        }
        if self.changed {
            f.write_str(
                " A change in this request can be done already. Read the document before you send it again.",
            )?;
        }
        Ok(())
    }
}

/// The place of one answer: the values that the server holds for it, and later
/// its text. It is held until the last clone is gone.
#[derive(Clone)]
pub struct Answer(Arc<Mutex<Growing>>);
struct Growing {
    within: Within,
    weight: usize,
    /// How much of the weight does not stay in the answer, as far as known.
    passing: usize,
    /// The refusals that let the others try. See [`Growing::fits_later`].
    spared: usize,
    changed: bool,
    /// A part had no place, so nobody looks at the size of the others.
    over: Option<Full>,
}
enum Within {
    /// The room of all requests, on a host with little memory.
    Room {
        room: Room,
        place: Place,
    },
    Own(Own),
}
/// What the answers of all callers can have together, above [`FREE_ANSWER`] of
/// each. One caller can have half of it.
#[derive(Clone)]
pub(crate) struct Answers(Part);
impl Answers {
    pub fn new(size: usize) -> Self {
        let size = size.min(Semaphore::MAX_PERMITS);
        Self(Part::new(size, size / 2))
    }
}
/// The limit of one answer on a host with more memory. The server has what the
/// resolvers return in any case, and a document can be large. So an answer can
/// have this and one copy of it. Only the rest is limited to [`MOST_ANSWER`]:
/// the names, what a query asks for again, and the fields that run.
struct Own {
    /// What the resolvers returned, also if it is gone.
    returned: usize,
    /// The largest of these values. A document that is here can be read.
    largest: usize,
    /// The most for all of it.
    most: usize,
    answers: Answers,
    /// What this caller can have of these.
    caller: Arc<Semaphore>,
    place: Place,
}
impl Own {
    fn set(&mut self, weight: usize) -> Result<(), Full> {
        let with = |size: usize| size.saturating_mul(2).saturating_add(MOST_ANSWER);
        let limit = with(self.returned).min(self.most.max(with(self.largest)));
        if weight > limit {
            return Err(Full::Never { weight, limit });
        }
        let above = weight.saturating_sub(FREE_ANSWER).next_multiple_of(STEP);
        // One document can be larger than the share, and then it has all of it.
        let (needs, has) = (above.min(self.answers.0.share), self.place.size());
        if needs <= has {
            self.place.give(has - needs);
            return Ok(());
        }
        let find = |free: &Arc<Semaphore>| {
            let found = free.clone().try_acquire_many_owned((needs - has) as u32);
            found.map_err(|_| Full::Busy)
        };
        let (own, all) = (find(&self.caller)?, find(&self.answers.0.free)?);
        join(&mut self.place.own, own);
        join(&mut self.place.all, all);
        Ok(())
    }
}
impl Within {
    fn set(&mut self, weight: usize) -> Result<(), Full> {
        match self {
            Self::Room { room, place } => {
                let limit = room.size * SHARE;
                if weight > limit {
                    return Err(Full::Never { weight, limit });
                }
                let needs = weight.div_ceil(SHARE);
                room.grow(place, needs)?;
                place.shrink(needs);
                Ok(())
            }
            Self::Own(own) => own.set(weight),
        }
    }
}
impl Growing {
    /// How many refusals leave a chance to other values. Each one can cost the
    /// time to weigh a large value again.
    const SPARED: usize = 8;
    /// Whether the value had a place without those that do not stay.
    fn fits_later(&mut self, weight: usize, full: Full) -> bool {
        let Full::Never { limit, .. } = full else {
            return false;
        };
        self.spared += 1;
        let stays = self.weight.saturating_sub(self.passing);
        self.spared <= Self::SPARED && stays.saturating_add(weight) <= limit
    }
    fn set(&mut self, weight: usize) -> Result<(), NoAnswer> {
        let changed = self.changed;
        let set = self.within.set(weight);
        set.map_err(|full| NoAnswer { full, changed })?;
        self.weight = weight;
        Ok(())
    }
}
impl Answer {
    pub(crate) fn new(room: Room) -> Self {
        let place = Place::default();
        Self::within(Within::Room { room, place })
    }
    /// With a limit of its own.
    pub(crate) fn of(caller: &str, answers: Answers, most: usize) -> Self {
        Self::within(Within::Own(Own {
            returned: 0,
            largest: 0,
            most,
            caller: answers.0.callers.line(caller, answers.0.share),
            answers,
            place: Place::default(),
        }))
    }
    fn within(within: Within) -> Self {
        Self(Arc::new(Mutex::new(Growing {
            within,
            weight: 0,
            passing: 0,
            spared: 0,
            changed: false,
            over: None,
        })))
    }
    fn state(&self) -> MutexGuard<'_, Growing> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// From now on, a refusal does not say that the client can ask again.
    pub(crate) fn changes(&self) {
        self.state().changed = true;
    }
    /// The next change begins. The one before it can have had no place for its
    /// answer, but most of that is gone.
    pub(crate) fn begins(&self) {
        let mut state = self.state();
        (state.over, state.spared) = (None, 0);
    }
    /// Count a value for as long as the result lives, or longer after
    /// [`Held::keep`]. After a refusal nobody weighs another one. But several
    /// documents can be here at once, and most of them are gone soon. Then
    /// other values can still fit.
    pub(crate) fn hold(&self, weigh: impl FnOnce() -> usize) -> Result<Held, NoAnswer> {
        let state = self.state();
        let (over, changed) = (state.over, state.changed);
        drop(state);
        if let Some(full) = over {
            return Err(NoAnswer { full, changed });
        }
        let weight = weigh();
        let held = self.held(weight);
        if let Err(refused) = &held {
            let mut state = self.state();
            if !state.fits_later(weight, refused.full) {
                state.over = Some(refused.full);
            }
        }
        held
    }
    /// The same for what a resolver returned. The server has it in any case, and
    /// the parts that the client asked for can be small.
    pub(crate) fn returned(&self, weight: usize) -> Result<Held, NoAnswer> {
        self.expect(weight);
        self.held(weight)
    }
    /// The server has so much of this answer in any case.
    pub(crate) fn expect(&self, weight: usize) {
        if let Within::Own(own) = &mut self.state().within {
            own.returned = own.returned.saturating_add(weight);
            own.largest = own.largest.max(weight);
        }
    }
    /// Count the fields of an object before one of them runs. All of them need
    /// memory until the last one is done, also those that ask for the same.
    pub(crate) fn runs(&self, fields: usize) -> Result<Held, NoAnswer> {
        self.hold(|| fields.saturating_mul(Weight::OBJECT))
    }
    /// The same for an object that changes something, so it runs without a
    /// place too.
    pub(crate) fn always_runs(&self, fields: usize) -> Option<Held> {
        self.held(fields.saturating_mul(Weight::OBJECT)).ok()
    }
    fn held(&self, weight: usize) -> Result<Held, NoAnswer> {
        let mut state = self.state();
        let all = state.weight.saturating_add(weight);
        state.set(all)?;
        state.passing += weight;
        Ok(Held {
            answer: self.clone(),
            weight,
            kept: AtomicBool::new(false),
        })
    }
    /// Count a part of the answer that is not a value of a resolver, such as the
    /// names of its fields.
    pub(crate) fn add(&self, weight: usize) -> Result<(), NoAnswer> {
        let mut state = self.state();
        let all = state.weight.saturating_add(weight);
        state.set(all)
    }
    /// The same for values that stay, or that [`Self::give`] gives back. A refusal
    /// changes nothing here, because the library then runs the same fields and
    /// gets it again.
    pub(crate) fn take(&self, weight: usize) -> Option<()> {
        let mut state = self.state();
        let all = state.weight.saturating_add(weight);
        state.over.is_none().then(|| state.set(all).ok()).flatten()
    }
    pub(crate) fn give(&self, weight: usize) {
        let mut state = self.state();
        let left = state.weight.saturating_sub(weight);
        // Less always fits.
        let _ = state.set(left);
    }
    /// [`Self::runs`], with such a refusal.
    pub(crate) fn try_runs(&self, fields: usize) -> Option<Held> {
        let over = self.state().over.is_some();
        self.always_runs(fields).filter(|_| !over)
    }
    /// Only this text of the answer is left. It needs no memory for values and
    /// no copies, and a small room has more for each byte of its size.
    pub(crate) fn sends(&self, bytes: usize) -> Result<(), NoAnswer> {
        let mut state = self.state();
        let weight = match state.within {
            Within::Room { .. } => bytes / 2,
            Within::Own(_) => bytes,
        };
        state.set(weight)
    }
    #[cfg(test)]
    pub(crate) fn weight(&self) -> usize {
        self.state().weight
    }
    /// The client has all of it, and the next event can come.
    pub(crate) fn clear(&self) {
        let mut state = self.state();
        (state.over, state.spared) = (None, 0);
        if let Within::Own(own) = &mut state.within {
            (own.returned, own.largest) = (0, 0);
        }
        let _ = state.set(0);
    }
}
pub(crate) fn weigh(value: &serde_json::Value) -> usize {
    let weight = Weight::of_value(value);
    #[cfg(test)]
    WEIGHED.set(WEIGHED.get() + weight.bytes());
    weight.total()
}
#[cfg(test)]
thread_local! {
    /// How many bytes this thread weighed.
    pub(crate) static WEIGHED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
/// A value that belongs to an [`Answer`].
pub(crate) struct Held {
    answer: Answer,
    weight: usize,
    kept: AtomicBool,
}
impl Held {
    /// The value goes into the answer.
    pub fn keep(&self) {
        if !self.kept.swap(true, Relaxed) {
            self.answer.state().passing -= self.weight;
        }
    }
}
impl Drop for Held {
    fn drop(&mut self) {
        if !self.kept.load(Relaxed) {
            let mut state = self.answer.state();
            state.passing -= self.weight;
            let left = state.weight.saturating_sub(self.weight);
            // Less always fits.
            let _ = state.set(left);
        }
    }
}

/// The place of a request whose body arrives. [`Room::answer`] adds it to the
/// request. It is held until the last clone is gone.
#[derive(Clone)]
pub struct Ticket(Arc<Mutex<Arriving>>);
struct Arriving {
    room: Room,
    place: Place,
    weight: Weight,
    counts: bool,
    /// Whether the end of the body counts its values.
    values: bool,
    /// The answer in place of the one of the handler, and what still arrives.
    refused: Option<(Response, BodyDataStream)>,
}
impl Arriving {
    /// The first bytes need no more than their own size. The values are only
    /// made at the end.
    fn block(&mut self, block: &Bytes) -> Result<(), Full> {
        self.weight.add(block);
        self.need(self.weight.bytes())
    }
    fn end(&mut self) -> Result<(), Full> {
        match self.values {
            true => self.need(self.weight.total()),
            false => Ok(()),
        }
    }
    fn need(&mut self, weight: usize) -> Result<(), Full> {
        match self.counts {
            true => self.room.grow(&mut self.place, weight),
            false => Ok(()),
        }
    }
}
impl Ticket {
    fn state(&self) -> MutexGuard<'_, Arriving> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// The rest of the body goes elsewhere, so the place does not grow.
    pub(super) fn stop(&self) {
        self.state().counts = false;
    }
    /// The body has no values, or somebody else counts them.
    pub fn count_bytes(&self) {
        self.state().values = false;
    }
    /// Count the values of a body that arrived.
    pub(super) fn weigh(&self) -> Result<(), Full> {
        let mut state = self.state();
        let weight = state.weight.total();
        state.need(weight)
    }
    /// For a message that has its place already.
    pub fn holding(room: Room, place: Place) -> Self {
        Self(Arc::new(Mutex::new(Arriving {
            room,
            place,
            weight: Weight::default(),
            counts: false,
            values: false,
            refused: None,
        })))
    }
    /// The request is a subscription, see [`Room::keep`].
    pub(super) fn keep(&self, caller: &str) -> Result<(), Full> {
        let Arriving { room, place, .. } = &mut *self.state();
        room.keep(caller, place)
    }
    /// The work is done, and only the values of the request are left. They need
    /// as much as those of an answer.
    pub(crate) fn ease(&self) {
        let mut state = self.state();
        let weight = state.place.size() + FREE;
        state.place.shrink(weight.div_ceil(SHARE));
    }
    /// The body does not stay in the memory, so it needs no place.
    pub fn release(&self) {
        let mut state = self.state();
        state.counts = false;
        state.place = Place::default();
    }
    fn follow(&self, body: Body) -> Body {
        let from = Some((body.into_data_stream(), self.clone()));
        let blocks = stream::unfold(from, async |from| {
            let (mut blocks, ticket) = from?;
            let holds = !ticket.state().place.is_empty();
            let next = blocks.next();
            let next = match holds {
                true => ph_rt::time::timeout(PAUSE, next).await.ok(),
                false => Some(next.await),
            };
            let refusal = match &next {
                Some(Some(Ok(block))) => ticket.state().block(block).err().map(Full::answer),
                Some(Some(Err(_))) => None,
                Some(None) => ticket.state().end().err().map(Full::answer),
                None => Some(failure(
                    StatusCode::GATEWAY_TIMEOUT,
                    "REQUEST_TIMEOUT",
                    &super::too_slow(PAUSE),
                )),
            };
            if let Some(refusal) = refusal {
                // `answer` sends it after the handler gave its memory back.
                let mut state = ticket.state();
                (state.counts, state.place) = (false, Place::default());
                state.refused = Some((refusal, blocks));
                let error = std::io::Error::other("the server refused the body");
                return Some((Err(axum::Error::new(error)), None));
            }
            let block = next.flatten()?;
            Some((block, Some((blocks, ticket))))
        });
        // A reader can ask again after the end.
        Body::from_stream(blocks.fuse())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Api, Host, Identity, Request as Query};
    use serde_json::json;

    /// 16 times a part of a selection, doubled so many times.
    fn copies(on: &str, part: &str, doubled: usize) -> String {
        let first = format!("fragment a0 on {on}{{{}}}", part.repeat(16));
        let more = (1..=doubled).map(|n| {
            let below = n - 1;
            format!("fragment a{n} on {on}{{...a{below} ...a{below}}}")
        });
        first + &more.collect::<String>()
    }

    #[tokio::test]
    async fn a_large_value_is_weighed_once() -> anyhow::Result<()> {
        const SIZE: usize = 200_000;
        let client = ph_sdk::Client::new(ph_sdk::Reactor::memory(ph_examples::registry()?)?);
        let made = client.create_named(ph_examples::SPRINT, "Plan").await?;
        let goal = ph_sdk::Action::new("SET_GOAL", json!({"goal": "g".repeat(SIZE)}));
        client.apply(&made.key(), goal).await?;
        let api = Api::new(Host::open(client.reactor().clone()))?;
        let id = &made.header.id;
        let state = copies("PHDocument", "state ", 8);
        let query = format!(r#"{{document(idOrSlug:"{id}"){{document{{...a8}}}}}}{state}"#);
        WEIGHED.set(0);
        let answer = api.execute("", Identity::default(), Query::new(query));
        let answer = serde_json::to_value(answer.await?)?;
        let code = &answer["errors"][0]["extensions"]["code"];
        assert_eq!(code, TOO_LARGE, "{answer:.300}");
        // The whole result, and the state in it.
        let weighed = WEIGHED.get();
        assert!(weighed < 3 * SIZE, "{} times", weighed / SIZE);
        Ok(())
    }

    #[test]
    fn after_a_refusal_nobody_weighs_a_value() {
        let answers = Answers::new(usize::MAX);
        let answer = Answer::of("", answers, 0);
        assert!(answer.hold(|| MOST_ANSWER + 1).is_err());
        assert!(answer.hold(|| unreachable!("it has no place")).is_err());
        answer.begins();
        assert!(answer.hold(|| 1).is_ok());
    }

    /// All fields of a query run at once, and each one has its whole document.
    #[test]
    fn documents_that_leave_again_do_not_refuse_every_value() {
        const DOCUMENT: usize = MOST_ANSWER / 6;
        let answer = Answer::new(Room::default());
        let wholes: Vec<_> = (0..8).map(|_| answer.returned(DOCUMENT)).collect();
        let wholes: Vec<_> = wholes.into_iter().flatten().collect();
        assert_eq!(wholes.len(), 6);
        let mut values = 0;
        for whole in wholes {
            if let Ok(part) = answer.hold(|| DOCUMENT) {
                part.keep();
                values += 1;
            }
            drop(whole);
        }
        assert_eq!(values, 5);
    }

    #[test]
    fn the_answers_of_all_callers_have_one_room() {
        const MB: usize = 1024 * 1024;
        let answers = Answers::new(64 * MB);
        let next = |caller: &str| Answer::of(caller, answers.clone(), 32 * MB);
        let held = |answer: &Answer, size: usize| {
            let held = answer.returned(size);
            held.map(|held| held.keep()).map_err(|refused| refused.full)
        };
        // One document can be larger than the share of its caller.
        let first = next("a");
        held(&first, 100 * MB).unwrap();
        let second = next("a");
        held(&second, FREE_ANSWER).unwrap();
        assert_eq!(held(&second, STEP), Err(Full::Busy));
        let other = next("b");
        held(&other, 20 * MB).unwrap();
        assert_eq!(held(&next("c"), 21 * MB), Err(Full::Busy));
        // Its text needs less than its values, and the next event starts again.
        first.sends(10 * MB).unwrap();
        held(&second, 20 * MB).unwrap();
        first.clear();
        drop((second, other));
        assert_eq!(answers.0.free.available_permits(), 64 * MB);
    }

    #[test]
    fn a_request_finds_room_after_others_left() {
        let room = Room::default();
        let text = |size: usize| vec![b'x'; size];
        assert_eq!(
            room.place(&text(ROOM + 1)).unwrap_err(),
            Full::Never {
                weight: ROOM + 1,
                limit: ROOM
            }
        );
        let first = room.place(&text(ROOM)).unwrap();
        assert_eq!(room.place(&text(ROOM / 2)).unwrap_err(), Full::Busy);
        // What is small enough is never refused.
        let _small = [(); 9].map(|()| room.place(&text(FREE)).unwrap());
        drop(first);
        room.place(&text(ROOM)).unwrap();
        // 200,000 numbers have less than half a megabyte as text.
        let numbers = [b"[1".as_slice(), &b",1".repeat(200_000), b"]"].concat();
        assert!(matches!(room.place(&numbers), Err(Full::Never { .. })));
    }

    #[tokio::test(start_paused = true)]
    async fn a_caller_leaves_room_for_others() {
        const SIZE: usize = 8 * 1024 * 1024;
        const HALF: usize = SIZE / 2;
        let room = Room::with_callers(SIZE);
        let free = || room.large.free.available_permits() + room.small.free.available_permits();
        let text = vec![b'x'; HALF];
        let first = room.enter("a", &text).await.unwrap();
        room.enter("a", &text[..FREE]).await.unwrap();
        assert_eq!(room.enter("a", &text).await.unwrap_err(), Full::Busy);
        let other = room.enter("b", &text[..HALF / 2]).await.unwrap();
        // A request waits for the ones before it.
        let waits = room.enter("a", &text);
        let leaves = async {
            tokio::time::sleep(WAIT / 2).await;
            drop(first);
        };
        let (second, ()) = tokio::join!(waits, leaves);
        let mut second = second.unwrap();
        // Both counts shrink, and both end with the place.
        second.shrink(HALF / 2);
        room.enter("a", &text[..HALF / 2]).await.unwrap();
        drop((second, other));
        assert_eq!(free(), SIZE);

        // A place can grow, and nobody waits for that. A small one moves.
        for start in [FREE, FREE + SIZE / 64, HALF / 4] {
            let mut place = room.enter("a", &text[..start]).await.unwrap();
            room.add("a", &mut place, 1000).unwrap();
            room.add("a", &mut place, HALF / 2).unwrap();
            assert_eq!(free(), SIZE - (start - FREE) - 1000 - HALF / 2);
            assert_eq!(place.weight, start + 1000 + HALF / 2);
            let more = room.add("a", &mut Place::default(), HALF / 2 - SIZE / 32);
            assert_eq!(more.is_err(), start == HALF / 4);
            let more = room.add("a", &mut place, HALF);
            assert!(matches!(more, Err(Full::Never { limit: HALF, .. })));
        }
        assert_eq!(free(), SIZE);
        let numbers = [b"[1".as_slice(), &b",1".repeat(HALF / 34), b"]"].concat();
        let refused = room.enter("a", &numbers).await.unwrap_err();
        assert!(matches!(refused, Full::Never { limit: HALF, .. }));
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_that_waits_holds_nothing() {
        const SIZE: usize = 8 * 1024 * 1024;
        const HALF: usize = SIZE / 2;
        let room = Room::with_callers(SIZE);
        let text = vec![b'x'; HALF];
        let small = &text[..FREE + SIZE / 64];
        let first = room.enter("a", &text).await.unwrap();
        let before = room.large.free.available_permits();
        let after = async |pause: Duration| tokio::time::sleep(pause).await;
        let waits = room.enter("b", &text);
        let behind = async {
            after(WAIT / 6).await;
            assert_eq!(room.large.free.available_permits(), before);
            // The query of a request that runs still finds room.
            room.add("c", &mut Place::default(), HALF / 4).unwrap();
            // Small ones pass, also if they are many.
            for _ in 0..3 {
                let started = tokio::time::Instant::now();
                let places = [room.enter("c", small).await, room.enter("b", small).await];
                assert!(places.iter().all(Result::is_ok));
                assert_eq!(started.elapsed(), Duration::ZERO);
            }
            // Others wait behind it, so that it has its turn.
            let started = tokio::time::Instant::now();
            let place = room.enter("c", &text[..HALF / 2]).await.unwrap();
            assert!(started.elapsed() >= WAIT / 3);
            drop(place);
        };
        let leaves = async {
            after(WAIT / 2).await;
            drop(first);
        };
        let waits = async { drop(waits.await.unwrap()) };
        tokio::join!(waits, behind, leaves);
    }

    #[tokio::test]
    async fn subscriptions_have_a_limit_and_leave_the_room() {
        let room = Room::with_callers(64 * 1024 * 1024);
        let free = || room.large.free.available_permits() + room.small.free.available_permits();
        let all = free();
        let text = vec![b'x'; KEPT / 2 + 1];
        let mut first = room.enter("a", &text).await.unwrap();
        room.keep("a", &mut first).unwrap();
        assert_eq!(free(), all);
        // Smaller ones count too, but not the usual ones.
        let mut second = room.enter("a", &text[..FREE]).await.unwrap();
        room.keep("a", &mut second).unwrap();
        let mut usual = vec![];
        for _ in 0..KEPT / LIGHT + 1 {
            let mut place = room.enter("a", &text[..LIGHT]).await.unwrap();
            room.keep("a", &mut place).unwrap();
            usual.push(place);
        }
        let mut third = room.enter("a", &text).await.unwrap();
        let full = Full::Kept { limit: KEPT };
        assert_eq!(room.keep("a", &mut third), Err(full));
        room.keep("b", &mut third).unwrap();
        drop(first);
        let mut third = room.enter("a", &text).await.unwrap();
        room.keep("a", &mut third).unwrap();
        // All callers together have a limit too, which counts only large ones.
        let mut others = vec![];
        let refused = loop {
            let caller = others.len().to_string();
            let mut place = room.enter(&caller, &text).await.unwrap();
            match room.keep(&caller, &mut place) {
                Ok(()) => others.push(place),
                Err(full) => break full,
            }
        };
        assert_eq!(refused, Full::Busy);
        assert_eq!(others.len(), ALL_KEPT / text.len() - 2);
        let mut small = room.enter("new", &text[..FREE]).await.unwrap();
        room.keep("new", &mut small).unwrap();
        others.pop();
        let mut place = room.enter("new", &text).await.unwrap();
        room.keep("new", &mut place).unwrap();
        assert_eq!(free(), all);
    }

    #[tokio::test]
    async fn small_subscriptions_have_a_common_limit_too() {
        let room = Room::with_callers(2 * ALL_ABOVE);
        let text = vec![b'x'; FREE];
        let open = async |caller: usize| {
            let caller = caller.to_string();
            let mut place = room.enter(&caller, &text).await.unwrap();
            room.keep(&caller, &mut place).map(|()| place)
        };
        // As many as each caller can have.
        let one = KEPT / (FREE - LIGHT);
        let all = ALL_ABOVE / (FREE - LIGHT);
        let mut places = vec![];
        for n in 0..all {
            places.push(open(n / one).await.unwrap());
        }
        assert_eq!(open(all).await.unwrap_err(), Full::Busy);
        // The usual ones need nothing of it.
        let mut usual = room.enter("new", &text[..LIGHT]).await.unwrap();
        room.keep("new", &mut usual).unwrap();
        places.pop();
        open(all).await.unwrap();
    }

    #[tokio::test]
    async fn the_number_of_subscriptions_has_a_limit() {
        let room = Room::with_callers(64 * 1024 * 1024);
        let open = async |caller: &str| {
            let mut place = room.enter(caller, b"{}").await.unwrap();
            room.keep(caller, &mut place).map(|()| place)
        };
        let mut places = vec![];
        for caller in 0..ALL_MANY / MANY {
            let caller = caller.to_string();
            for _ in 0..MANY {
                places.push(open(&caller).await.unwrap());
            }
            let full = Full::Many { limit: MANY };
            assert_eq!(open(&caller).await.unwrap_err(), full);
        }
        assert_eq!(open("new").await.unwrap_err(), Full::Busy);
        places.pop();
        open("new").await.unwrap();
    }

    #[test]
    fn an_answer_holds_its_values_and_then_its_text() {
        let room = Room::default();
        let free = || room.large.free.available_permits();
        let answer = Answer::new(room.clone());
        // A resolver has a value, and a part of it goes into the answer.
        let whole = answer.hold(|| MOST_ANSWER / 2).unwrap();
        let part = answer.hold(|| MOST_ANSWER / 4).unwrap();
        part.keep();
        drop(part);
        let more = answer.hold(|| MOST_ANSWER / 2).err().unwrap();
        assert_eq!(more.code(), "ANSWER_TOO_LARGE");
        assert!(more.to_string().contains(&MOST_ANSWER.to_string()));
        let before = free();
        drop(whole);
        assert!(free() >= before + ROOM / 2 - FREE);
        // Another one finds no place now.
        let other = Answer::new(room.clone());
        let large = || MOST_ANSWER - MOST_ANSWER / 8;
        let busy = other.hold(large).err().unwrap();
        assert_eq!(busy.code(), Fault::SERVER_BUSY.name());
        // Nobody may repeat a change because of its answer.
        other.changes();
        let done = other.hold(large).err().unwrap();
        assert_eq!(done.code(), "ANSWER_TOO_LARGE");
        answer.sends(MOST_ANSWER / 4).unwrap();
        other.begins();
        assert!(other.hold(large).is_ok());
        drop(answer);
        assert_eq!(free(), ROOM);
    }
}
