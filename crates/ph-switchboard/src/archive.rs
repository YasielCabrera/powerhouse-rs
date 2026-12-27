//! `/operator/archive` has the whole store in the format of
//! [`ph_store::archive`]. `GET` reads the store of a running server. `PUT`
//! fills the store of a new server on a host without folders, in parts. Such a
//! host answers with [`filling`] until the store is complete.
//!
//! `ph-rs cloud move` names its move in each request. `POST` makes a new server
//! wait for one move, and `DELETE` takes that back for good. So nobody can fill
//! a new server after the old one works again.
use crate::uploads::{caller, refused};
use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Query, State, rejection::QueryRejection},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use futures::{SinkExt, StreamExt, channel::mpsc, stream};
use ph_api::{Host, RequestContext};
use ph_rt::{async_trait, time::timeout};
use ph_store::{
    Commit, Moved, StoreError,
    archive::{Header, Writer},
};
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(crate) const PATH: &str = "/operator/archive";
/// The place of the attachments, which are not in the archive.
const FILES: &str = "ph-attachments";
/// A client that takes nothing for this time gets no more. The archive keeps the
/// rows of its moment in the database, and nobody else can read one meanwhile.
const STALLED: Duration = Duration::from_secs(60);
/// The largest compressed part. It lies in memory, and a platform refuses larger
/// requests anyway.
const PART: usize = 32 * 1024 * 1024;

/// Ends a server that has nothing yet, so that its next start waits for an
/// archive. This is a conflict if the store has something.
pub type GiveUp = Arc<dyn Fn() -> futures::future::BoxFuture<'static, Result<()>> + Send + Sync>;

#[derive(Clone)]
struct Route {
    host: Host,
    /// The key that signs for this server.
    identity: String,
    turn: Arc<Semaphore>,
    platform: Option<Platform>,
}
/// What a host without folders does for its operator.
#[derive(Clone)]
pub struct Platform {
    pub give_up: GiveUp,
    /// Where the files of the attachments are, for a person who copies them.
    pub files: Option<String>,
}
pub(crate) fn router(host: Host, identity: &str, platform: Option<Platform>) -> Router {
    let route = Route {
        host,
        identity: identity.into(),
        turn: Arc::new(Semaphore::new(1)),
        platform,
    };
    Router::new()
        .route(
            PATH,
            get(download).put(replace).post(reserve).delete(cancel),
        )
        .with_state(route)
}
pub(crate) async fn operator(host: &Host, headers: &HeaderMap) -> Result<RequestContext> {
    let caller = caller(host, headers).await?;
    ensure!(caller.is_operator()?, Fault::FORBIDDEN);
    Ok(caller)
}
pub(crate) fn name(caller: &RequestContext) -> &str {
    caller.subject.address.as_deref().unwrap_or_default()
}

async fn download(State(route): State<Route>, method: Method, headers: HeaderMap) -> Response {
    let caller = match operator(&route.host, &headers).await {
        Ok(caller) => caller,
        Err(error) => return refused(&error),
    };
    let headers = [
        (header::CONTENT_TYPE, "application/gzip"),
        (
            header::CONTENT_DISPOSITION,
            "attachment; filename=\"store.jsonl.gz\"",
        ),
        (header::CACHE_CONTROL, "no-store"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ];
    let files = route.platform.as_ref().and_then(|p| p.files.clone());
    let files = files.map(|files| [(FILES, files)]);
    if method == Method::HEAD {
        return (headers, files, ()).into_response();
    }
    let Ok(turn) = route.turn.clone().try_acquire_owned() else {
        return ph_api::failure(
            StatusCode::SERVICE_UNAVAILABLE,
            Fault::SERVER_BUSY.name(),
            "Somebody reads an archive of this store now. Try again after its end.",
        );
    };
    tracing::info!(target: crate::LOG, account = name(&caller), "an administrator reads an archive of the whole store");
    let (out, mut blocks) = mpsc::channel(0);
    ph_rt::spawn(send(route, turn, out));
    let first = match blocks.next().await {
        Some(Ok(block)) => block,
        Some(Err(error)) => return refused(&error),
        None => return refused(&cut()),
    };
    let blocks = stream::unfold(Some((first, blocks)), async |state| {
        let (block, mut blocks) = state?;
        let Block::Data(block) = block else {
            return None;
        };
        // Without its end, the client has to see that the archive is not complete.
        let next = match blocks.next().await {
            Some(Ok(next)) => Some((next, blocks)),
            Some(Err(error)) => return Some((Err(error), None)),
            None => return Some((Err(cut()), None)),
        };
        Some((Ok(block), next))
    });
    (headers, files, Body::from_stream(blocks)).into_response()
}
fn cut() -> anyhow::Error {
    anyhow::anyhow!("the archive ended early")
}

enum Block {
    Data(Bytes),
    End,
}
type Blocks = mpsc::Sender<Result<Block>>;
/// This does not depend on the client, who can stop to read at any time.
async fn send(route: Route, turn: OwnedSemaphorePermit, mut out: Blocks) {
    let error = match pages(&route, &mut out).await {
        Ok(Some(head)) => {
            tracing::info!(target: crate::LOG, head, "the archive of the store is complete");
            return;
        }
        Ok(None) => {
            tracing::warn!(target: crate::LOG, "the archive of the store ended early, because the client stopped to read it");
            return;
        }
        Err(error) => error,
    };
    drop(turn);
    tracing::warn!(target: crate::LOG, "the archive of the store ended early: {error:#}");
    // The answer has begun, unless this was the first page.
    let _ = timeout(STALLED, out.send(Err(error))).await;
}
/// Returns the head, or nothing if the client is gone.
async fn pages(route: &Route, out: &mut Blocks) -> Result<Option<u64>> {
    let mut give = async |block: Block| {
        let sent = timeout(STALLED, out.send(Ok(block))).await;
        matches!(sent, Ok(Ok(())))
    };
    let store = route.host.reactor.store();
    let mut export = store.begin_export().await?;
    let mut archive = Writer::new(Vec::new(), &Header::new(Some(route.identity.clone())))?;
    loop {
        let page = export.next().await?;
        archive.add(&page.lines)?;
        if let Some(head) = page.head {
            drop(export);
            let (rest, _) = archive.finish(head)?;
            let sent = give(Block::Data(rest.into())).await && give(Block::End).await;
            return Ok(sent.then_some(head));
        }
        let block = std::mem::take(archive.get_mut());
        if !block.is_empty() && !give(Block::Data(block.into())).await {
            return Ok(None);
        }
    }
}

/// The move that a request is for.
#[derive(Deserialize)]
struct For {
    #[serde(rename = "move")]
    id: Option<String>,
}
type Named = Result<Query<For>, QueryRejection>;
fn named(ask: Named) -> Result<String> {
    let id = ask.ok().and_then(|Query(ask)| ask.id);
    let id = id.filter(|id| !id.is_empty() && id.len() <= 100);
    id.ok_or_else(|| Fault::BAD_USER_INPUT.because("name the `move`").into())
}
fn given_up() -> Response {
    let message = "This server does not wait for this move. Somebody gave the move up, or the server waits for another one. Run `ph-rs cloud move` again.";
    conflict(message, json!({"code": "MOVE_GIVEN_UP"}))
}
/// The new server has the store, so nobody may open the old one.
fn arrived() -> Response {
    let message = "This server has the store of the move already.";
    conflict(message, json!({"code": "MOVE_ARRIVED"}))
}

/// This server has a store. If it has nothing in it yet, the next start of the
/// server takes the archive.
async fn replace(State(route): State<Route>, ask: Named, headers: HeaderMap) -> Response {
    let caller = match operator(&route.host, &headers).await {
        Ok(caller) => caller,
        Err(error) => return refused(&error),
    };
    // A move reserves the server first.
    if named(ask).is_ok() {
        let head = route.host.reactor.store().head().await.ok();
        return not_accepted("This server does not wait for a move.", head);
    }
    restart(&route, &caller).await
}
async fn reserve(State(route): State<Route>, ask: Named, headers: HeaderMap) -> Response {
    let work = async {
        let caller = operator(&route.host, &headers).await?;
        let id = named(ask)?;
        let store = route.host.reactor.store();
        if Moved::arrived(store.as_ref())
            .await?
            .is_some_and(|own| own == id)
        {
            return Ok(arrived());
        }
        if Moved::is_refused(store.as_ref(), &id).await? {
            return Ok(given_up());
        }
        Ok(restart(&route, &caller).await)
    };
    work.await.unwrap_or_else(|error| refused(&error))
}
async fn cancel(State(route): State<Route>, ask: Named, headers: HeaderMap) -> Response {
    let work = async {
        operator(&route.host, &headers).await?;
        let id = named(ask)?;
        let store = route.host.reactor.store();
        if Moved::arrived(store.as_ref())
            .await?
            .is_some_and(|own| own == id)
        {
            return Ok(arrived());
        }
        // The request that reserves the server can still be on its way.
        ph_rt::sendable(store.commit(Commit::default().refuse_move(&id).clone())).await?;
        anyhow::Ok(Json(json!({"cancelled": id})).into_response())
    };
    work.await.unwrap_or_else(|error| refused(&error))
}
async fn restart(route: &Route, caller: &RequestContext) -> Response {
    let result = match &route.platform {
        Some(platform) => (platform.give_up)().await,
        None => {
            return not_accepted(
                "This server takes no archive over the network. Stop it, and run `ph-rs restore` on its computer with an empty data directory or database.",
                None,
            );
        }
    };
    let conflict = |error: &anyhow::Error| {
        let error = error.downcast_ref::<StoreError>();
        error.is_some_and(StoreError::is_conflict)
    };
    match result {
        Ok(()) => {
            tracing::info!(target: crate::LOG, account = name(caller), "an administrator begins to restore an archive, so the server starts again");
            let mut answer = ph_api::failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "SERVER_RESTARTED",
                "The server starts again, to take an archive. Send the request again.",
            );
            let soon = header::HeaderValue::from_static("1");
            answer.headers_mut().insert(header::RETRY_AFTER, soon);
            answer
        }
        Err(error) if conflict(&error) => {
            let head = route.host.reactor.store().head().await.ok();
            not_accepted(
                "This server has data already, and an archive never replaces it. Restore into a new server. In a Worker, another PH_SWITCHBOARD_NAME gives a new one.",
                head,
            )
        }
        Err(error) => refused(&error),
    }
}
/// The head tells a client whether its last part arrived.
fn not_accepted(message: &str, head: Option<u64>) -> Response {
    let mut extensions = json!({"code": "ARCHIVE_NOT_ACCEPTED"});
    if let Some(head) = head {
        extensions["head"] = json!(head);
    }
    conflict(message, extensions)
}
fn conflict(message: &str, extensions: serde_json::Value) -> Response {
    let errors = json!({"errors": [{"message": message, "extensions": extensions}]});
    (StatusCode::CONFLICT, Json(errors)).into_response()
}

/// How much of an archive a store has.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Filled {
    /// The number of its lines, with the first one.
    pub lines: u64,
    /// The digest of these lines, see [`ph_store::archive`].
    pub digest: String,
    /// Set after the last line. The next start opens the store.
    pub head: Option<u64>,
}
/// A store that waits for an archive, or has a part of one.
#[async_trait]
pub trait Fill: Send + Sync {
    /// See [`Platform::files`].
    fn files(&self) -> Option<&str>;
    async fn filled(&self) -> Result<Filled>;
    /// Add a part after so many lines with this digest. Without lines, it
    /// begins again. `None` if the store has other lines, if it does not wait for
    /// this move any more, or if another part is on its way.
    async fn add(
        &self,
        id: Option<&str>,
        lines: u64,
        digest: &str,
        part: Bytes,
    ) -> Result<Option<Filled>>;
    /// The move that this store waits for.
    async fn bound(&self) -> Result<Option<Bound>>;
    /// Change that, unless the store is complete or a part is on its way.
    async fn bind(&self, bound: Bound) -> Result<Binding>;
}
/// Which archives a new store takes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Bound {
    /// Only the one of this move.
    Waits(String),
    /// Any one except that of this move.
    GivenUp(String),
}
impl Bound {
    /// Whether the store takes an archive for this move, or for none.
    pub fn admits(own: Option<&Self>, id: Option<&str>) -> bool {
        match (own, id) {
            (Some(Self::Waits(own)), Some(id)) => own == id,
            (Some(Self::Waits(_)), None) | (_, Some(_)) => false,
            (_, None) => true,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Binding {
    Bound,
    /// It waits for a move that somebody gave up. Nothing changed.
    GivenUp,
    Complete,
    Busy,
}
#[derive(Clone)]
struct Filling {
    host: Host,
    fill: Arc<dyn Fill>,
    /// Only one part has a place in the memory.
    turn: Arc<Semaphore>,
}
/// The bytes of a part that this client sends.
enum Sent {
    Part(Bytes, OwnedSemaphorePermit),
    Nothing,
    /// Another part arrives.
    Busy,
    /// It ended early, or it is too large.
    Wrong,
}
impl Filling {
    async fn receive(&self, body: Body) -> Sent {
        let mut blocks = body.into_data_stream();
        let (mut part, mut turn) = (Vec::new(), None);
        loop {
            // A client that stops to send must not keep the others out.
            let block = match timeout(STALLED, blocks.next()).await {
                Ok(Some(Ok(block))) => block,
                Ok(None) => break,
                _ => return Sent::Wrong,
            };
            if block.is_empty() {
                continue;
            }
            if turn.is_none() {
                turn = self.turn.clone().try_acquire_owned().ok();
            }
            if turn.is_none() {
                return Sent::Busy;
            }
            if part.len() + block.len() > PART {
                return Sent::Wrong;
            }
            part.extend_from_slice(&block);
        }
        match turn {
            Some(turn) => Sent::Part(part.into(), turn),
            None => Sent::Nothing,
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct At {
    #[serde(default)]
    position: u64,
    #[serde(default)]
    digest: String,
    #[serde(rename = "move")]
    id: Option<String>,
}

/// The server around a store that is not complete. It only takes the archive,
/// and tells everybody else why. `host` has the accounts of the settings.
pub fn filling(host: Host, fill: Arc<dyn Fill>) -> Router {
    let (trust, prefix) = (host.trust.clone(), host.prefix.clone());
    let state = Filling {
        host,
        fill,
        turn: Arc::new(Semaphore::new(1)),
    };
    let router = Router::new()
        .route("/health", get(|| async { "OK" }))
        .route("/ready", get(waits))
        .route(PATH, get(waits).put(part).post(wait_for).delete(forget))
        .fallback(waits)
        .with_state(state);
    let router = trust.protect(router);
    match prefix.as_str() {
        "" => router,
        prefix => Router::new().nest(prefix, router),
    }
}
async fn waits(State(state): State<Filling>) -> Response {
    let lines = match ph_rt::sendable(state.fill.filled()).await {
        Ok(filled) => filled.lines,
        Err(error) => return refused(&error),
    };
    let message = format!(
        "This server restores an archive and has {lines} lines of it. It does nothing else until the archive is complete. `ph-rs restore --url` goes on with it, or begins again."
    );
    let mut answer = ph_api::failure(
        StatusCode::SERVICE_UNAVAILABLE,
        "RESTORE_NOT_COMPLETE",
        &message,
    );
    let later = header::HeaderValue::from_static("60");
    answer.headers_mut().insert(header::RETRY_AFTER, later);
    answer
}
async fn bind(state: Filling, ask: Named, headers: HeaderMap, wait: bool) -> Response {
    let work = async {
        operator(&state.host, &headers).await?;
        let id = named(ask)?;
        let bound = if wait {
            Bound::Waits(id)
        } else {
            Bound::GivenUp(id)
        };
        Ok(match ph_rt::sendable(state.fill.bind(bound)).await? {
            Binding::Bound => position(&state, ph_rt::sendable(state.fill.filled()).await?),
            Binding::GivenUp => given_up(),
            Binding::Complete => arrived(),
            Binding::Busy => not_next(),
        })
    };
    work.await
        .unwrap_or_else(|error: anyhow::Error| refused(&error))
}
async fn wait_for(State(state): State<Filling>, ask: Named, headers: HeaderMap) -> Response {
    bind(state, ask, headers, true).await
}
async fn forget(State(state): State<Filling>, ask: Named, headers: HeaderMap) -> Response {
    bind(state, ask, headers, false).await
}
fn position(state: &Filling, filled: Filled) -> Response {
    let Filled {
        lines,
        digest,
        head,
    } = filled;
    let files = state.fill.files();
    Json(json!({"position": lines, "digest": digest, "head": head, "attachments": files}))
        .into_response()
}
/// The parameters say which lines come before the part. A request without a
/// body only asks.
async fn part(
    State(state): State<Filling>,
    at: Result<Query<At>, QueryRejection>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let Ok(Query(at)) = at else {
        let reason = "a part of an archive has the parameters position and digest";
        return refused(&Fault::BAD_USER_INPUT.because(reason).into());
    };
    let caller = match operator(&state.host, &headers).await {
        Ok(caller) => caller,
        Err(error) => return refused(&error),
    };
    let body = match state.receive(body).await {
        Sent::Part(part, turn) => Some((part, turn)),
        Sent::Nothing => None,
        Sent::Busy => return not_next(),
        Sent::Wrong => {
            let reason = format!(
                "the part did not arrive completely, or it has more than {PART} bytes. Send fewer lines at once"
            );
            return refused(&Fault::BAD_USER_INPUT.because(reason).into());
        }
    };
    let work = async {
        let bound = ph_rt::sendable(state.fill.bound()).await?;
        if !Bound::admits(bound.as_ref(), at.id.as_deref()) {
            return Ok(None);
        }
        let Some((part, _turn)) = body else {
            return Ok(Some(Some(ph_rt::sendable(state.fill.filled()).await?)));
        };
        // The rights can end while the bytes come.
        ensure!(caller.is_operator()?, Fault::FORBIDDEN);
        if at.position == 0 {
            tracing::info!(target: crate::LOG, account = name(&caller), "an administrator restores an archive");
        }
        let added = ph_rt::sendable(state.fill.add(
            at.id.as_deref(),
            at.position,
            &at.digest,
            part,
        ))
        .await?;
        Ok(Some(added))
    };
    match work.await {
        Ok(None) => given_up(),
        Ok(Some(Some(filled))) => {
            if let Some(head) = filled.head {
                tracing::info!(target: crate::LOG, account = name(&caller), head, "the archive is complete, and the server starts with it");
            }
            position(&state, filled)
        }
        Ok(Some(None)) => not_next(),
        Err(error) => match error.downcast_ref::<StoreError>() {
            Some(StoreError::Invalid(reason)) => {
                refused(&Fault::BAD_USER_INPUT.because(reason.clone()).into())
            }
            Some(StoreError::Schema(_) | StoreError::Newer(_)) => refused(
                &Fault::BAD_USER_INPUT
                    .because("the archive comes from a later version of this server. Deploy that version first")
                    .into(),
            ),
            _ => refused(&error),
        },
    }
}
fn not_next() -> Response {
    let mut answer = conflict(
        "This is not the next part of the archive, or another part is on its way. Ask for the position without a body, and go on there.",
        json!({"code": "ARCHIVE_POSITION"}),
    );
    let soon = header::HeaderValue::from_static("1");
    answer.headers_mut().insert(header::RETRY_AFTER, soon);
    answer
}
