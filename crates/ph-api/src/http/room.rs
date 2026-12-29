//! The memory that all requests of a host use together, and on a small host
//! their answers too.
//!
//! Each request weighs the bytes of its text and something for each value in
//! it, and so does each answer. A host such as a Worker ends if they need too
//! much memory, so one that finds no room gets a refusal in place of the
//! others. A native server has more room. There a request waits for it, see
//! [`Room::enter`], and answers do not count.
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
/// So much of each request is free, so that small ones always find room.
const FREE: usize = 64 * 1024;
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
}
impl fmt::Display for Full {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Busy => f.write_str("The server works at other large requests. Try again later."),
            Self::Never { weight, limit } => write!(
                f,
                "The request needs too much memory. Its bytes, with 32 more for each value and 320 for each object, are {weight}, and the limit is {limit}."
            ),
        }
    }
}
impl Full {
    pub(super) fn answer(self) -> Response {
        let text = self.to_string();
        match self {
            Self::Busy => {
                let code = Fault::SERVER_BUSY.name();
                later(failure(StatusCode::SERVICE_UNAVAILABLE, code, &text))
            }
            Self::Never { .. } => {
                let code = "PAYLOAD_TOO_LARGE";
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
}
impl Place {
    fn size(&self) -> usize {
        self.all.as_ref().map_or(0, |permit| permit.num_permits())
    }
    pub(super) fn is_empty(&self) -> bool {
        self.all.is_none()
    }
    /// Give back what this weight does not need.
    fn shrink(&mut self, weight: usize) {
        let more = self.size().saturating_sub(weight.saturating_sub(FREE));
        for permit in [&mut self.all, &mut self.own].into_iter().flatten() {
            drop(permit.split(more));
        }
    }
}

#[derive(Clone)]
pub struct Room {
    all: Arc<Semaphore>,
    size: usize,
    /// What each caller has of the room.
    callers: Callers,
}
impl Default for Room {
    fn default() -> Self {
        Self::new(ROOM)
    }
}
impl Room {
    pub(crate) fn new(size: usize) -> Self {
        let size = size.min(Semaphore::MAX_PERMITS);
        Self {
            all: Arc::new(Semaphore::new(size)),
            size,
            callers: Callers::default(),
        }
    }
    /// The place for this text of a caller, after others left if they have to.
    /// One caller can have half of the room, so that others find a place too.
    pub(crate) async fn enter(&self, caller: &str, text: &[u8]) -> Result<Place, Full> {
        let share = self.size / 2;
        let needs = needed(Weight::of(text).total(), share)?;
        if needs == 0 {
            return Ok(Place::default());
        }
        let line = self.callers.line(caller, share);
        let place = async {
            let own = line.acquire_many_owned(needs).await.ok();
            let all = self.all.clone().acquire_many_owned(needs).await.ok();
            Place { all, own }
        };
        let place = ph_rt::time::timeout(WAIT, place).await;
        place.map_err(|_| Full::Busy)
    }
    /// Make the place of a caller larger, if there is room now. The caller has
    /// the first part of it, so it cannot wait for the others.
    pub(super) fn add(&self, caller: &str, place: &mut Place, weight: usize) -> Result<(), Full> {
        if weight == 0 {
            return Ok(());
        }
        let (limit, weight) = (self.size / 2, weight.saturating_add(place.size()));
        if weight > limit {
            return Err(Full::Never { weight, limit });
        }
        let more = (weight - place.size()) as u32;
        let line = self.callers.line(caller, limit);
        let own = line.try_acquire_many_owned(more);
        let all = self.all.clone().try_acquire_many_owned(more);
        let (Ok(own), Ok(all)) = (own, all) else {
            return Err(Full::Busy);
        };
        for (part, permit) in [(&mut place.own, own), (&mut place.all, all)] {
            match part {
                Some(part) => part.merge(permit),
                none => *none = Some(permit),
            }
        }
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
        let permit = self.all.clone().acquire_many_owned(needs);
        match ph_rt::time::timeout(WAIT, permit).await {
            Ok(permit) => Ok(Place {
                all: permit.ok(),
                own: None,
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
        let permit = self.all.clone().try_acquire_many_owned(more);
        let permit = permit.map_err(|_| Full::Busy)?;
        match &mut place.all {
            Some(all) => all.merge(permit),
            none => *none = Some(permit),
        }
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
    /// Whether this error is about the place of an answer.
    pub(crate) fn made(error: &async_graphql::ServerError) -> bool {
        let code = error.extensions.as_ref().and_then(|e| e.get("code"));
        [Fault::SERVER_BUSY.name(), TOO_LARGE]
            .iter()
            .any(|name| code.is_some_and(|code| *code == async_graphql::Value::from(*name)))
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
        crate::weight::refusal(self.to_string(), self.code(), None)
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
            Full::Never { .. } => write!(
                f,
                "The answer needs too much memory. Ask for less at once. Its values can have {MOST_ANSWER} bytes as JSON, with 32 more for each value and 320 for each object."
            )?,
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
    room: Room,
    place: Place,
    weight: usize,
    changed: bool,
}
impl Growing {
    fn set(&mut self, weight: usize) -> Result<(), NoAnswer> {
        let needs = weight.div_ceil(SHARE);
        let changed = self.changed;
        let grown = self.room.grow(&mut self.place, needs);
        grown.map_err(|full| NoAnswer { full, changed })?;
        self.place.shrink(needs);
        self.weight = weight;
        Ok(())
    }
}
impl Answer {
    pub(crate) fn new(room: Room) -> Self {
        Self(Arc::new(Mutex::new(Growing {
            room,
            place: Place::default(),
            weight: 0,
            changed: false,
        })))
    }
    fn state(&self) -> MutexGuard<'_, Growing> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// From now on, a refusal does not say that the client can ask again.
    pub(crate) fn changes(&self) {
        self.state().changed = true;
    }
    /// Count a value for as long as the result lives, or longer after
    /// [`Held::keep`].
    pub(crate) fn hold(&self, value: &serde_json::Value) -> Result<Held, NoAnswer> {
        // Writing a value into a counter cannot fail.
        let weight = Weight::measure(value).unwrap_or_default().total();
        let mut state = self.state();
        let all = state.weight + weight;
        state.set(all)?;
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
    /// Only this text of the answer is left. It needs no memory for values and
    /// no copies.
    pub(crate) fn sends(&self, bytes: usize) -> Result<(), NoAnswer> {
        self.state().set(bytes / 2)
    }
    /// The client has all of it, and the next event can come.
    pub(crate) fn clear(&self) {
        let _ = self.state().set(0);
    }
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
        self.kept.store(true, Relaxed);
    }
}
impl Drop for Held {
    fn drop(&mut self) {
        if !self.kept.load(Relaxed) {
            let mut state = self.answer.state();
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
        const HALF: usize = 1024 * 1024;
        let room = Room::new(2 * HALF);
        let text = vec![b'x'; HALF];
        // Small ones always find a place, whoever sends them.
        let first = room.enter("a", &text).await.unwrap();
        room.enter("a", &text[..FREE]).await.unwrap();
        assert_eq!(room.enter("a", &text).await.unwrap_err(), Full::Busy);
        let other = room.enter("b", &text).await.unwrap();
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
        assert_eq!(room.all.available_permits(), 2 * HALF);
        // A place can grow, and nobody waits for that.
        let mut place = room.enter("a", &text[..FREE]).await.unwrap();
        room.add("a", &mut place, HALF / 2).unwrap();
        room.add("a", &mut place, HALF / 4).unwrap();
        assert_eq!(room.add("b", &mut Place::default(), HALF), Ok(()));
        let other = room.enter("a", &text).await;
        assert_eq!(other.unwrap_err(), Full::Busy);
        assert_eq!(
            room.add("a", &mut Place::default(), HALF / 2),
            Err(Full::Busy)
        );
        let more = room.add("a", &mut place, HALF);
        assert!(matches!(more, Err(Full::Never { limit: HALF, .. })));
        drop(place);
        assert_eq!(room.all.available_permits(), 2 * HALF);
        let numbers = [b"[1".as_slice(), &b",1".repeat(HALF / 34), b"]"].concat();
        let refused = room.enter("a", &numbers).await.unwrap_err();
        assert!(matches!(refused, Full::Never { limit: HALF, .. }));
    }

    #[test]
    fn an_answer_holds_its_values_and_then_its_text() {
        let room = Room::default();
        let free = || room.all.available_permits();
        let text = |size: usize| serde_json::Value::String("x".repeat(size));
        let answer = Answer::new(room.clone());
        // A resolver has a value, and a part of it goes into the answer.
        let whole = answer.hold(&text(MOST_ANSWER / 2)).unwrap();
        let part = answer.hold(&text(MOST_ANSWER / 4)).unwrap();
        part.keep();
        drop(part);
        let more = answer.hold(&text(MOST_ANSWER / 2)).err().unwrap();
        assert_eq!(more.code(), "ANSWER_TOO_LARGE");
        assert!(more.to_string().contains(&MOST_ANSWER.to_string()));
        let before = free();
        drop(whole);
        assert!(free() >= before + ROOM / 2 - FREE);
        // Another one finds no place now.
        let other = Answer::new(room.clone());
        let large = text(MOST_ANSWER - MOST_ANSWER / 8);
        let busy = other.hold(&large).err().unwrap();
        assert_eq!(busy.code(), Fault::SERVER_BUSY.name());
        // Nobody may repeat a change because of its answer.
        other.changes();
        let done = other.hold(&large).err().unwrap();
        assert_eq!(done.code(), "ANSWER_TOO_LARGE");
        answer.sends(MOST_ANSWER / 4).unwrap();
        assert!(other.hold(&large).is_ok());
        drop(answer);
        assert_eq!(free(), ROOM);
    }
}
