//! Bodies that are too large for the memory of a small host, such as a Worker.
//!
//! The text goes through the program once and into storage of the host. A push
//! of a sync client is then read in pieces. Each piece is the request itself
//! with a part of its operations, and runs as any other request until its
//! operations are read. So a mistake has the answer that it has in a request
//! that arrives as a whole. Every other body has the usual limit.
use super::{
    Asked, Client, admission, answered, authenticate, failure, no_query,
    outline::{Item, List, Outline},
    room::{Full, REST, ROOM, Room, Ticket},
    too_large, too_slow,
};
use crate::{Api, Identity, Request};
use anyhow::{Context, Result, ensure};
use async_graphql::{Response as Answer, ServerError};
use async_graphql_parser::types::OperationType;
use async_trait::async_trait;
use axum::{
    body::Body,
    extract::{DefaultBodyLimit, FromRequest},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::Response,
};
use futures::StreamExt;
use ph_sync::{Envelope, Place, Row, Rows};
use ph_wire::{Fault, Weight};
use std::{
    collections::BTreeSet,
    ops::Range,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

/// Where a host keeps the texts of large bodies until their answer.
pub trait Bodies: Send + Sync {
    /// Storage for one body. Dropping it removes all of its parts.
    fn open(&self) -> Result<Box<dyn StoredBody>>;
}
/// The text of one body, in parts of about 1 MB.
pub trait StoredBody: Send + Sync {
    fn append(&mut self, part: &str) -> Result<()>;
    /// The part with this number, counted from 0.
    fn read(&self, part: usize) -> Result<String>;
}

/// Larger bodies go into the storage.
const INLINE: usize = 1024 * 1024;
const PART: usize = 1_000_000;
/// The text, the operations and the weight of one piece. Its values need many
/// times the size of the text.
const PIECE: (usize, usize, usize) = (256 * 1024, 256, 1536 * 1024);
/// What an envelope and all of them can have without their operations. A
/// TypeScript peer needs about 200 bytes for each.
const SHELL: (usize, usize) = (64 * 1024, 16 * 1024 * 1024);
/// So many bodies can be in the storage at the same time, and one of them for
/// each caller. The last place is for somebody with an account.
const PLACES: usize = 3;
/// How long a client can take for each part.
const PATIENCE: Duration = Duration::from_secs(60);
/// When a refused client should come back.
const LATER: HeaderValue = HeaderValue::from_static("5");

/// The host gives this to a request whose time counts from the last progress.
#[derive(Clone)]
pub struct Moves(pub Arc<dyn Fn() + Send + Sync>);
impl Moves {
    fn now(&self) {
        (self.0)();
    }
    /// The result of the work, which others hold up.
    async fn during<T>(&self, work: impl Future<Output = T>) -> T {
        tokio::pin!(work);
        loop {
            let pause = ph_rt::time::sleep(Duration::from_millis(500));
            tokio::select! {
                biased;
                result = &mut work => return result,
                () = pause => self.now(),
            }
        }
    }
}

/// Lets a host take large bodies.
#[derive(Clone)]
pub struct Large {
    bodies: Arc<dyn Bodies>,
    /// The callers that have a body in the storage.
    callers: Arc<Mutex<BTreeSet<String>>>,
    /// Only one of them is read at a time.
    reading: Arc<tokio::sync::Semaphore>,
    /// The memory for everything that is read as a whole.
    pub room: Room,
}
impl Large {
    pub fn new(bodies: Arc<dyn Bodies>) -> Self {
        Self {
            bodies,
            callers: Arc::default(),
            reading: Arc::new(tokio::sync::Semaphore::new(1)),
            room: Room::default(),
        }
    }
    fn enter(&self, caller: String, account: bool) -> Option<Entered> {
        let mut callers = self.callers.lock().unwrap_or_else(PoisonError::into_inner);
        let places = if account { PLACES } else { PLACES - 1 };
        (callers.len() < places && callers.insert(caller.clone())).then(|| Entered {
            callers: self.callers.clone(),
            caller,
        })
    }
}
struct Entered {
    callers: Arc<Mutex<BTreeSet<String>>>,
    caller: String,
}
impl Drop for Entered {
    fn drop(&mut self) {
        let mut callers = self.callers.lock().unwrap_or_else(PoisonError::into_inner);
        callers.remove(&self.caller);
    }
}

/// What the mutation for a push does in place of its work.
pub(crate) struct Handover {
    /// The place of the first operation in the whole push.
    pub first: Place,
    /// The variable with the operations.
    pub variable: String,
    step: Mutex<Step>,
}
enum Step {
    /// Hand over the operations of this piece.
    Take(Vec<Envelope>),
    /// Answer with the result of the push.
    Give(Option<Result<bool>>),
}
impl Handover {
    fn new(variable: &str, first: Place, step: Step) -> Arc<Self> {
        Arc::new(Self {
            first,
            variable: variable.into(),
            step: Mutex::new(step),
        })
    }
    pub fn meet(&self, envelopes: Vec<Envelope>) -> Result<bool> {
        let mut step = self.step.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *step {
            Step::Take(taken) => {
                *taken = envelopes;
                Ok(true)
            }
            Step::Give(result) => result.take().context("the push has its answer already")?,
        }
    }
    fn taken(&self) -> Vec<Envelope> {
        let mut step = self.step.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *step {
            Step::Take(taken) => std::mem::take(taken),
            Step::Give(_) => vec![],
        }
    }
}

/// The body of a request in the storage.
struct Text {
    stored: Box<dyn StoredBody>,
    /// The begin of each part, and the end of the last one.
    starts: Vec<usize>,
    /// The part that was read last. The next piece is usually there too.
    near: Mutex<(usize, Arc<str>)>,
    /// Each use of the text is progress of its request.
    moves: Moves,
}
impl Text {
    fn new(stored: Box<dyn StoredBody>, moves: Moves) -> Self {
        Self {
            stored,
            starts: vec![0],
            near: Mutex::new((usize::MAX, "".into())),
            moves,
        }
    }
    fn append(&mut self, part: &str) -> Result<()> {
        self.moves.now();
        self.stored.append(part)?;
        self.starts.push(self.length() + part.len());
        Ok(())
    }
    fn length(&self) -> usize {
        self.starts.last().copied().unwrap_or_default()
    }
    fn part(&self, number: usize) -> Result<Arc<str>> {
        let mut near = self.near.lock().unwrap_or_else(PoisonError::into_inner);
        if near.0 != number {
            // The old one goes away before the new one comes.
            *near = (usize::MAX, "".into());
            *near = (number, self.stored.read(number)?.into());
        }
        Ok(near.1.clone())
    }
    fn copy(&self, range: Range<usize>, text: &mut String) -> Result<()> {
        self.moves.now();
        let mut at = range.start;
        while at < range.end {
            let number = self.starts.partition_point(|start| *start <= at) - 1;
            let start = self.starts[number];
            let part = self.part(number)?;
            let end = range.end.min(start + part.len());
            let piece = part.get(at - start..end - start);
            text.push_str(piece.context("a request body lost a part")?);
            ensure!(end > at, "a request body lost a part");
            at = end;
        }
        Ok(())
    }
}

/// Answer a request whose body can be too large for the memory.
pub(super) async fn answer(
    api: Api,
    route: &str,
    client: Client,
    large: &Large,
    limits: Sizes,
    request: axum::extract::Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let ticket = parts.extensions.get::<Ticket>().cloned();
    let mut body = Arriving::new(body, ticket.clone());
    let headers = &parts.headers;
    let moves = parts.extensions.get::<Moves>().cloned();
    let moves = moves.unwrap_or_else(|| Moves(Arc::new(|| ())));
    match body.hold(INLINE.min(limits.usual)).await {
        // Until it is stored, a part of it is in the memory.
        Ok(true) => {
            if let Some(ticket) = &ticket {
                ticket.stop();
            }
        }
        Ok(false) => match ticket.as_ref().map_or(Ok(()), Ticket::weigh) {
            Ok(()) => {
                let mut request = whole(headers, body.held);
                if let Some(ticket) = ticket {
                    request.extensions_mut().insert(ticket);
                }
                return super::asked(api, route, client, request).await;
            }
            // A push with many values fits in pieces.
            Err(Full::Never(_)) => {}
            Err(full) => return full.answer(),
        },
        Err(refusal) => return refusal,
    }
    // The body of a caller who may not ask at all is never stored.
    let identity = match admission(&api, headers, route, "").await {
        Ok(identity) => identity,
        Err(refusal) => return body.refuse(refusal).await,
    };
    let account = identity.subject().address.is_some();
    let Some(place) = large.enter(client.caller(&identity), account) else {
        return body.refuse(Full::Busy.answer()).await;
    };
    let stored = match large.bodies.open() {
        Ok(stored) => stored,
        Err(error) => return body.refuse(broken(&error)).await,
    };
    let most = api.host.limits.max_push_operations;
    let mut text = Text::new(stored, moves.clone());
    let outline = match body.store(&mut text, most, limits.push).await {
        Ok(outline) => outline,
        Err(refusal) => {
            // The rest of the body needs no place.
            drop((text, place));
            return body.refuse(refusal).await;
        }
    };
    drop(body);
    if let Some(ticket) = ticket {
        ticket.release();
    }
    if !outline.is_whole() {
        return no_query();
    }
    let result = Pushed::new(api.clone(), route, headers, identity, text, outline, limits);
    let push = match Box::pin(result).await {
        Ok(push) => push,
        Err(Unusual::Refused(refusal)) => return *refusal,
        Err(Unusual::Other(text)) => {
            if text.length() > limits.usual {
                return too_large(limits.usual);
            }
            let mut place = match large.room.wait(text.length()).await {
                Ok(place) => place,
                Err(full) => return full.answer(),
            };
            let mut held = String::new();
            return match text.copy(0..text.length(), &mut held) {
                Ok(()) => {
                    drop(text);
                    let weight = Weight::of(held.as_bytes()).total();
                    if let Err(full) = large.room.grow(&mut place, weight) {
                        return full.answer();
                    }
                    let ticket = Ticket::holding(large.room.clone(), place);
                    let mut request = whole(headers, held.into_bytes());
                    request.extensions_mut().insert(ticket);
                    super::asked(api, route, client, request).await
                }
                Err(error) => broken(&error),
            };
        }
    };
    let _running = moves.during(client.enter(&api.host, &push.identity)).await;
    let _reading = moves.during(large.reading.acquire()).await;
    Box::pin(push.run()).await
}
/// A request with this text, which is in the memory already.
fn whole(headers: &HeaderMap, text: impl Into<Body>) -> axum::extract::Request {
    let mut request = axum::extract::Request::new(text.into());
    *request.headers_mut() = headers.clone();
    DefaultBodyLimit::disable().apply(&mut request);
    request
}
/// The limits of the bodies of one route.
#[derive(Clone, Copy)]
pub(super) struct Sizes {
    /// For everything that has to be in the memory at once.
    pub usual: usize,
    /// For the body of a push.
    pub push: usize,
}

pub(super) fn later(answer: &mut Response) {
    answer.headers_mut().insert(header::RETRY_AFTER, LATER);
}
fn broken(error: &anyhow::Error) -> Response {
    tracing::warn!("a large request body is not stored: {error:#}");
    let (status, code) = (StatusCode::SERVICE_UNAVAILABLE, Fault::SERVER_BUSY.name());
    let mut answer = failure(
        status,
        code,
        "The server could not store the request. Try again later.",
    );
    later(&mut answer);
    answer
}

/// A body whose bytes are still coming.
struct Arriving {
    blocks: axum::body::BodyDataStream,
    held: Vec<u8>,
    ticket: Option<Ticket>,
}
impl Arriving {
    fn new(body: Body, ticket: Option<Ticket>) -> Self {
        if let Some(ticket) = &ticket {
            ticket.count_bytes();
        }
        Self {
            blocks: body.into_data_stream(),
            held: vec![],
            ticket,
        }
    }
    /// Wait until more than this many bytes are held, or return false at the end.
    async fn hold(&mut self, size: usize) -> Result<bool, Response> {
        let blocks = async {
            while self.held.len() <= size {
                match self.blocks.next().await {
                    Some(Ok(block)) => self.held.extend_from_slice(&block),
                    Some(Err(_)) => {
                        let text = "The request body ended early.";
                        return Err(failure(StatusCode::BAD_REQUEST, "BAD_REQUEST", text));
                    }
                    None => return Ok(false),
                }
            }
            Ok(true)
        };
        // A sync client repeats its push only after a status from 500.
        ph_rt::time::timeout(PATIENCE, blocks)
            .await
            .unwrap_or_else(|_| {
                Err(failure(
                    StatusCode::GATEWAY_TIMEOUT,
                    "REQUEST_TIMEOUT",
                    &too_slow(PATIENCE),
                ))
            })
    }
    /// A client that still sends would miss the answer.
    async fn refuse(self, answer: Response) -> Response {
        // Others can have its place meanwhile.
        drop(self.held);
        if let Some(ticket) = self.ticket {
            ticket.release();
        }
        let _ = ph_rt::time::timeout(REST, super::drain(self.blocks)).await;
        answer
    }
    /// Move the body into the storage.
    async fn store(
        &mut self,
        text: &mut Text,
        most: usize,
        limit: usize,
    ) -> Result<Outline, Response> {
        let mut outline = Outline::new(most);
        loop {
            self.hold(PART).await?;
            if self.held.is_empty() {
                return Ok(outline);
            }
            if text.length() + self.held.len() > limit {
                return Err(too_large(limit));
            }
            let mut size = self.held.len().min(PART);
            // Never cut a character.
            while size > 0 && self.held.get(size).is_some_and(|byte| byte & 0xC0 == 0x80) {
                size -= 1;
            }
            // JSON cannot have a zero, and not every database keeps one.
            let part = std::str::from_utf8(&self.held[..size]).ok();
            let part = part.filter(|part| !part.is_empty() && !part.contains('\0'));
            let part = part.ok_or_else(no_query)?;
            outline.read(part.as_bytes());
            text.append(part).map_err(|error| broken(&error))?;
            self.held.drain(..size);
        }
    }
}

/// Why a body is not a push that can be read in pieces.
enum Unusual {
    Refused(Box<Response>),
    Other(Text),
}
/// A push in the storage.
struct Pushed {
    api: Api,
    route: String,
    identity: Identity,
    headers: crate::Headers,
    origin: Option<String>,
    limits: Sizes,
    room: Room,
    text: Text,
    /// The variable with the envelopes, and where they are.
    list: List,
    /// The request before and after them.
    around: (String, String),
    _visit: Option<crate::Visit>,
}
/// An envelope and the operations of it that belong to a piece.
struct Slice {
    envelope: usize,
    rows: Range<usize>,
}
impl Pushed {
    async fn new(
        api: Api,
        route: &str,
        headers: &HeaderMap,
        identity: Identity,
        text: Text,
        outline: Outline,
        limits: Sizes,
    ) -> Result<Self, Unusual> {
        let Some(list) = outline.list else {
            return Err(Unusual::Other(text));
        };
        let (before, after) = (0..list.inner.start, list.inner.end..outline.length);
        if before.len() + after.len() > limits.usual {
            return Err(Unusual::Other(text));
        }
        let refused = |refusal| Unusual::Refused(Box::new(refusal));
        let mut around = (String::new(), String::new());
        let read = text.copy(before, &mut around.0);
        let read = read.and_then(|()| text.copy(after, &mut around.1));
        read.map_err(|error| refused(broken(&error)))?;
        let mut weight = Weight::of(around.0.as_bytes());
        weight.add(around.1.as_bytes());
        // Every piece has this text too.
        if weight.total() + PIECE.2 > ROOM {
            return Err(Unusual::Other(text));
        }
        let request = whole(headers, around.0.clone() + &around.1);
        let Asked(mut request) = Asked::from_request(request, &()).await.map_err(refused)?;
        if !pushes(&mut request, &list.name) {
            return Err(Unusual::Other(text));
        }
        let identity = match authenticate(&api, headers, &mut request, route, "").await {
            Ok(_) => identity,
            Err(refusal) => return Err(refused(refusal)),
        };
        // Before the look at the channel.
        let objects = api.host.objects.as_ref();
        let visit = objects.map(|objects| objects.enter());
        let large = api.host.large.as_ref();
        let room = large.map(|large| large.room.clone()).unwrap_or_default();
        let push = Self {
            api,
            room,
            route: route.into(),
            identity,
            headers: crate::Headers::new(headers),
            origin: super::origin(headers),
            limits,
            text,
            list,
            around,
            _visit: visit,
        };
        let Some(lost) = push.is_elsewhere().await else {
            return Ok(push);
        };
        // The usual way gives the whole request to the other object.
        if push.text.length() > limits.usual {
            return Err(refused(lost.answer()));
        }
        Err(Unusual::Other(push.text))
    }
    /// Whether another object of this server can have the channel.
    async fn is_elsewhere(&self) -> Option<crate::objects::Lost> {
        self.api.host.objects.as_ref()?;
        let first = self.pieces().swap_remove(0);
        let (_, taken) = self.read(place(&first), &first).await.ok()?;
        let id = &taken.first()?.channel_meta.id;
        self.api.host.lacks_channel(id).await.ok()?
    }

    async fn run(self) -> Response {
        match self.receive().await {
            Ok(answer) => answered(answer),
            Err(refusal) => refusal,
        }
    }
    async fn receive(&self) -> Result<Answer, Response> {
        let (envelopes, operations) = self.list.counts;
        let all = envelopes.max(operations) <= self.api.host.limits.max_push_operations;
        if let Some(text) = self.excess(all) {
            let code = "PAYLOAD_TOO_LARGE";
            return Err(failure(StatusCode::PAYLOAD_TOO_LARGE, code, &text));
        }
        let mut intake = None;
        let (mut mistakes, mut refusal) = (Vec::<ServerError>::new(), None);
        for (number, piece) in self.pieces().into_iter().enumerate() {
            let first = place(&piece);
            let (answer, taken) = self.read(first, &piece).await?;
            if answer.errors.iter().any(|error| !error.path.is_empty()) {
                // A mistake in a later piece would have been found before it.
                refusal.get_or_insert(answer);
            } else if !answer.errors.is_empty() {
                let start = format!("Variable \"${}\" ", self.list.name);
                let own = |error: &ServerError| error.message.starts_with(&start);
                // Every piece has the mistakes that are not in the list.
                if mistakes.is_empty() && !answer.errors.iter().any(own) {
                    return Ok(answer);
                }
                let new = answer.errors.into_iter();
                mistakes.extend(new.filter(|error| number == 0 || own(error)));
                if mistakes.len() >= crate::variables::MAX_ERRORS {
                    break;
                }
            }
            if !mistakes.is_empty() || refusal.is_some() {
                intake = None;
                continue;
            }
            if intake.is_none()
                && let Some(envelope) = taken.first()
            {
                let (sync, id) = (&self.api.host.sync, &envelope.channel_meta.id);
                let subject = self.identity.subject();
                let begin = sync.begin_push(&subject, id, operations, envelopes);
                intake = Some(begin.await);
            }
            if let Some(Ok(intake)) = &mut intake {
                intake.page(first, taken).await;
            }
            if !all {
                // The number alone refuses the push.
                break;
            }
        }
        if !mistakes.is_empty() {
            // In the order of the variables.
            mistakes.sort_by_key(|error| error.locations.first().map(|at| (at.line, at.column)));
            mistakes.truncate(crate::variables::MAX_ERRORS);
            return Ok(Answer::from_errors(mistakes));
        }
        if let Some(refusal) = refusal {
            return Ok(refusal);
        }
        let result = match intake {
            Some(Ok(intake)) => intake.end(self).await,
            Some(Err(error)) => Err(error),
            None => Ok(true),
        };
        let give = Handover::new(&self.list.name, (0, 0), Step::Give(Some(result)));
        self.execute(&give, &[]).await
    }

    /// What is too large in this push, if anything is. A piece cannot cut it.
    /// The list does not have `all` operations if there are too many.
    fn excess(&self, all: bool) -> Option<String> {
        let (each, together) = SHELL;
        let usual = self.limits.usual;
        let row = self.list.rows.iter().map(|row| row.end - row.start).max();
        let shells = || self.list.items.iter().filter(|_| all).map(Item::shell);
        let (shell, sum) = (shells().max(), shells().sum::<usize>());
        let checks = [
            (
                "One operation of the push has",
                row.unwrap_or(0) as usize,
                usual,
            ),
            (
                "One envelope of the push has, without its operations,",
                shell.unwrap_or(0),
                each.min(usual),
            ),
            (
                "The envelopes of the push have, without their operations,",
                sum,
                together,
            ),
        ];
        let mut found = checks.into_iter().filter(|(_, size, limit)| size > limit);
        found.next().map(|(what, size, limit)| {
            format!("{what} {size} bytes, and the limit is {limit} bytes.")
        })
    }
    /// All envelopes in their order, cut into pieces.
    fn pieces(&self) -> Vec<Vec<Slice>> {
        let mut pieces = vec![];
        let mut piece = Piece::default();
        for (envelope, item) in self.list.items.iter().enumerate() {
            if item.rows.is_empty() {
                piece.add(&mut pieces, &self.list, envelope, None);
            }
            for row in 0..item.rows.len() {
                piece.add(&mut pieces, &self.list, envelope, Some(row));
            }
        }
        pieces.push(piece.slices);
        pieces
    }
    /// The text of the request with only these envelopes and operations.
    fn text(&self, piece: &[Slice]) -> Result<String> {
        let mut text = self.around.0.clone();
        for (n, slice) in piece.iter().enumerate() {
            if n > 0 {
                text.push(',');
            }
            let item = &self.list.items[slice.envelope];
            let Some(inner) = item.inner.clone().filter(|_| !slice.rows.is_empty()) else {
                self.text.copy(item.text.clone(), &mut text)?;
                continue;
            };
            self.text.copy(item.text.start..inner.start, &mut text)?;
            let rows = &self.list.rows[item.rows.clone()][slice.rows.clone()];
            if let [first, ..] = rows
                && let [.., last] = rows
            {
                let range = first.start as usize..last.end as usize;
                self.text.copy(range, &mut text)?;
            }
            self.text.copy(inner.end..item.text.end, &mut text)?;
        }
        text.push_str(&self.around.1);
        Ok(text)
    }
    /// Run the request with this part of the push.
    async fn execute(&self, handover: &Arc<Handover>, piece: &[Slice]) -> Result<Answer, Response> {
        let text = self.text(piece).map_err(|error| broken(&error))?;
        let place = self.room.wait(Weight::of(text.as_bytes()).total());
        let _place = self.text.moves.during(place).await.map_err(Full::answer)?;
        let request: Request = serde_json::from_str(&text).map_err(|_| no_query())?;
        drop(text);
        let request = request.data(self.headers.clone()).data(handover.clone());
        let (identity, origin) = (self.identity.clone(), self.origin.clone());
        let answer = self
            .api
            .execute_admitted(&self.route, identity, request, origin);
        answer.await.map_err(|_| super::no_route())
    }
    async fn read(
        &self,
        first: Place,
        piece: &[Slice],
    ) -> Result<(Answer, Vec<Envelope>), Response> {
        let handover = Handover::new(&self.list.name, first, Step::Take(vec![]));
        let answer = Box::pin(self.execute(&handover, piece)).await?;
        Ok((answer, handover.taken()))
    }
}
/// The place of the first operation in a piece.
fn place(piece: &[Slice]) -> Place {
    let first = piece.first();
    first.map_or((0, 0), |slice| {
        (slice.envelope as u32, slice.rows.start as u32)
    })
}
#[derive(Default)]
struct Piece {
    slices: Vec<Slice>,
    rows: usize,
    /// The text of its operations, with what is between them.
    bytes: usize,
    /// The text of its envelopes around them.
    shells: usize,
    /// What all of it weighs.
    weight: usize,
}
impl Piece {
    /// Add an operation of an envelope, or an envelope without any. It begins
    /// another piece if this one is full.
    fn add(
        &mut self,
        full: &mut Vec<Vec<Slice>>,
        list: &List,
        envelope: usize,
        row: Option<usize>,
    ) {
        let item = &list.items[envelope];
        let last = self.slices.last_mut();
        let last = last.filter(|last| last.envelope == envelope && Some(last.rows.end) == row);
        let (bytes, weight) = row.map_or((0, 0), |row| {
            let at = item.rows.start + row;
            let before = last.is_some().then(|| list.rows[at - 1].end);
            let row = &list.rows[at];
            let bytes = row.end - before.unwrap_or(row.start);
            (bytes as usize, row.weight as usize)
        });
        let (shell, around) = match last {
            Some(_) => (0, 0),
            None => (item.shell(), item.weight),
        };
        let weight = weight + around;
        let (most, rows, heaviest) = PIECE;
        let fits = self.rows < rows
            && self.bytes + bytes <= most
            && self.shells + shell <= most
            && self.weight + weight <= heaviest;
        if self.rows > 0 && !fits {
            full.push(std::mem::take(self).slices);
            return self.add(full, list, envelope, row);
        }
        self.rows += 1;
        self.bytes += bytes;
        self.shells += shell;
        self.weight += weight;
        match last {
            Some(last) => last.rows.end += 1,
            None => self.slices.push(Slice {
                envelope,
                rows: row.map_or(0..0, |row| row..row + 1),
            }),
        }
    }
}
#[async_trait]
impl Rows for Pushed {
    async fn read(&self, places: &[Place]) -> Result<Vec<Row>> {
        // The operations of a document can be in turn in several envelopes. In
        // this order, each envelope is read once.
        let mut order: Vec<_> = (0..places.len()).collect();
        order.sort_by_key(|&n| places[n]);
        let mut pieces = vec![];
        let mut piece = Piece::default();
        for &n in &order {
            let (envelope, row) = places[n];
            piece.add(
                &mut pieces,
                &self.list,
                envelope as usize,
                Some(row as usize),
            );
        }
        pieces.push(piece.slices);
        let mut rows = Vec::with_capacity(places.len());
        for piece in pieces {
            let read = self.read(place(&piece), &piece).await;
            let (answer, taken) = read.map_err(|_| Fault::SERVER_BUSY)?;
            ensure!(answer.errors.is_empty(), "a stored push changed");
            rows.extend(taken.into_iter().flat_map(|e| e.operations).flatten());
        }
        ensure!(rows.len() == places.len(), "a stored push changed");
        let mut rows: Vec<_> = order.into_iter().zip(rows).collect();
        rows.sort_by_key(|(n, _)| *n);
        Ok(rows.into_iter().map(|(_, row)| row).collect())
    }
}

/// Whether the request does nothing but push the envelopes in this variable.
fn pushes(request: &mut Request, variable: &str) -> bool {
    let list = request.variables.get(variable);
    if !matches!(list, Some(async_graphql::Value::List(list)) if list.is_empty()) {
        return false;
    }
    super::only_field(request, OperationType::Mutation).is_some_and(|field| {
        let given = field.get_argument("envelopes");
        let given = given.map(|value| &value.node);
        field.name.node == "pushSyncEnvelopes"
            && field.directives.is_empty()
            && matches!(given, Some(async_graphql_value::Value::Variable(name)) if name == variable)
    })
}
