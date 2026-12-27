//! `/operator/move` is for the move of a store to another server, see
//! `ph-rs cloud move`. `GET` tells what the two servers have to agree about,
//! `POST` closes the store for changes, and `DELETE` opens it again. The
//! functions here do the same for a store that no server uses.
use crate::{Config, archive::operator, uploads::refused};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Query, State, rejection::QueryRejection},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use ph_api::Host;
use ph_runtime::Runtime;
use ph_sdk::Reactor;
use ph_store::{Commit, LAYOUT, Moved, Store, StoreError};
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    time::Duration,
};

pub const PATH: &str = "/operator/move";
/// How long a close waits for the writes that run. The others stay in the queue,
/// and the new server does them.
const WRITES: Duration = Duration::from_secs(10);
/// The namespace with one record for each document and branch.
pub const HEADS: &str = "reactor.head";
const VAULT: &str = "host.secrets.v1.check";
/// A page of heads has at most so many, or a little more than these bytes.
const PAGE: usize = 200;
/// How many operations one question reads for [`Side::used`].
const OPERATIONS: u32 = 10_000;
const BYTES: usize = 1024 * 1024;

/// What a server says about itself and its store before a move.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Side {
    /// The version of the program.
    pub version: String,
    /// The version of the data that it writes, and the last one that it reads.
    pub layout: u32,
    /// The DID of the key that signs.
    pub identity: String,
    pub head: u64,
    pub moved: Option<Moved>,
    /// The move that brought its store here.
    pub arrived: Option<String>,
    /// The bytes of the database. Not every database tells them.
    pub size: Option<u64>,
    /// The most that the database can have.
    pub limit: Option<u64>,
    /// A key of the server is being replaced.
    pub changes_key: bool,
    /// Tells whether two servers have the same master key for their secrets. It
    /// is the check in the store, and nobody can compute the key from it.
    pub secrets: Option<String>,
    /// Where the files of the attachments are in the bucket.
    pub files: Option<String>,
    /// The versions of each document type that the server can run.
    pub models: BTreeMap<String, BTreeSet<u32>>,
    /// Those that the history of the store needs. None if nobody has read all of
    /// it yet. Each question goes on with that.
    pub used: Option<BTreeMap<String, BTreeSet<u32>>>,
    /// The settings that decide what a document or a caller can do.
    pub settings: BTreeMap<String, Value>,
    /// The packages whose tables or files are not in the archive.
    pub packages: BTreeSet<String>,
}

/// What does not change while the server runs.
#[derive(Clone)]
struct Fixed {
    identity: String,
    settings: BTreeMap<String, Value>,
    packages: BTreeSet<String>,
    changes_key: bool,
    files: Option<String>,
    database: Option<PathBuf>,
}
impl Fixed {
    fn new(config: &Config, runtime: &Runtime, changes_key: bool, files: Option<String>) -> Self {
        let drives = config.node.drives.iter().map(|drive| &drive.slug);
        let settings = [
            ("authorization.policy", json!(config.authorization.policy)),
            (
                "authorization.protectedByDefault",
                json!(config.authorization.protected_by_default),
            ),
            (
                "node.reactor.protocol",
                json!(runtime.reactor().config().replay),
            ),
            ("node.drives", json!(drives.collect::<Vec<_>>())),
            ("attachments.enabled", json!(config.attachments.enabled)),
            ("workflowRuntime", json!(config.workflow_runtime)),
            ("workflowDocuments", json!(config.workflow_documents)),
            (
                "workflows",
                json!(config.workflows.iter().map(|w| &w.id).collect::<Vec<_>>()),
            ),
        ];
        let packages = runtime.packages.iter();
        Self {
            identity: runtime.key.did().into(),
            settings: settings.map(|(name, value)| (name.into(), value)).into(),
            packages: packages.map(|package| package.name.clone()).collect(),
            changes_key,
            files,
            #[cfg(not(target_arch = "wasm32"))]
            database: runtime.config.sqlite_file(),
            #[cfg(target_arch = "wasm32")]
            database: None,
        }
    }
}

/// The state of a store that no server uses.
pub async fn side(runtime: &Runtime, config: &Config) -> Result<Side> {
    describe(runtime.reactor(), &Fixed::new(config, runtime, false, None)).await
}
async fn describe(reactor: &Reactor, fixed: &Fixed) -> Result<Side> {
    let store = reactor.store();
    let mut models = BTreeMap::<String, BTreeSet<u32>>::new();
    for model in reactor.registry().iter() {
        let versions = models.entry(model.id().into()).or_default();
        versions.insert(model.version());
    }
    let used = ph_rt::sendable(ph_sdk::used_models(store.as_ref(), OPERATIONS)).await?;
    // The new key encrypts the vault only in part.
    let vault = store.get(VAULT, "previous").await?.value;
    let signing = store.get("runtime.signing-key", "change").await?.value;
    let changes_key = fixed.changes_key
        || vault.is_some()
        || signing.is_some_and(|change| change["revoked"] != true);
    let secrets = store.get(VAULT, "master").await?.value;
    let space = store.space();
    let file = fixed.database.as_ref();
    let file = file.map(|path| {
        // The newest rows are in another file until there are enough.
        let parts = ["", "-wal"].map(|end| {
            let mut name = path.clone().into_os_string();
            name.push(end);
            std::fs::metadata(name).map_or(0, |file| file.len())
        });
        parts.iter().sum()
    });
    Ok(Side {
        version: env!("CARGO_PKG_VERSION").into(),
        layout: LAYOUT,
        identity: fixed.identity.clone(),
        head: store.head().await?,
        moved: Moved::read(store.as_ref()).await?,
        arrived: Moved::arrived(store.as_ref()).await?,
        size: space.as_ref().map(|space| space.used).or(file),
        limit: space.map(|space| space.limit),
        changes_key,
        secrets: secrets.and_then(|check| check.as_str().map(str::to_owned)),
        files: fixed.files.clone(),
        models,
        used,
        settings: fixed.settings.clone(),
        packages: fixed.packages.clone(),
    })
}

/// A digest over the header and the state of each document, with its
/// permissions. It is a chain, so it can take any pages in their order.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Heads {
    pub count: u64,
    /// In hexadecimal, and empty before the first one.
    pub digest: String,
    /// The last one that this has.
    pub after: Option<String>,
}
impl Heads {
    /// Add the next record of [`HEADS`]. Returns the bytes that it needed.
    pub fn add(&mut self, key: &str, head: &Value) -> Result<usize> {
        // Each program can have the names of an object in another order.
        let document = serde_json_canonicalizer::to_vec(&head["document"])?;
        let digest = Sha256::new()
            .chain_update(&self.digest)
            .chain_update((key.len() as u64).to_be_bytes())
            .chain_update(key)
            .chain_update(&document);
        self.digest = hex::encode(digest.finalize());
        self.count += 1;
        self.after = Some(key.into());
        Ok(document.len())
    }
    /// Add the next page of the store. False if nothing was left.
    pub async fn page(&mut self, store: &dyn Store) -> Result<bool> {
        let (mut bytes, mut found) = (0, 0);
        while bytes < BYTES && found < PAGE {
            // One head can have megabytes.
            let page = store.scan(HEADS, "", self.after.as_deref(), 4).await?;
            if page.is_empty() {
                return Ok(found > 0);
            }
            for entry in page {
                bytes += self.add(&entry.key, &entry.value)?;
                found += 1;
            }
        }
        Ok(true)
    }
}

/// Close the store of this reactor for every change, in this process and in
/// each other one. A second call for the same move does nothing.
pub async fn close(reactor: &Reactor, to: &str, id: &str, target: Option<&str>) -> Result<()> {
    let store = reactor.store();
    reactor.settle_writes(WRITES).await;
    let mark = Moved {
        to: to.into(),
        id: id.into(),
        at: store.now_ms().await?,
        target: target.map(str::to_owned),
    };
    let mut batch = Commit::default();
    batch.close(&mark);
    match store.commit(batch).await {
        Ok(_) => {}
        Err(error) if error.is_conflict() => {
            let found = Moved::read(store.as_ref()).await?;
            let found = found.context(error)?;
            ensure!(
                found.id == id && found.to == to,
                Fault::BAD_USER_INPUT.because(format!(
                    "this store moves to {} already, with the move {}",
                    found.to, found.id
                ))
            );
        }
        Err(error) => return Err(error.into()),
    }
    tracing::warn!(target: crate::LOG, "the store moves to {to}. This server takes no changes from now on");
    Ok(())
}
/// Take the move with this ID back.
pub async fn reopen(reactor: &Reactor, id: &str) -> Result<()> {
    let store = reactor.store();
    let Some(found) = Moved::read(store.as_ref()).await? else {
        return Ok(());
    };
    ensure!(
        found.id == id,
        Fault::BAD_USER_INPUT.because(format!(
            "this store moves to {} with another move, {}",
            found.to, found.id
        ))
    );
    let mut batch = Commit::default();
    match store.commit(batch.reopen().clone()).await {
        // Somebody else was first.
        Err(StoreError::Conflict(_)) => {}
        done => drop(done?),
    }
    tracing::warn!(target: crate::LOG, "the move to {} is given up, so this server takes changes again", found.to);
    // The writes that waited in the queue, and the duties.
    reactor.recover_later().await;
    reactor.growth().tell();
    Ok(())
}

#[derive(Clone)]
struct Route {
    host: Host,
    fixed: Fixed,
}
pub(crate) fn router(
    host: Host,
    config: &Config,
    runtime: &Runtime,
    changes_key: bool,
    files: Option<String>,
) -> Router {
    let fixed = Fixed::new(config, runtime, changes_key, files);
    let methods = get(tell).post(begin).delete(give_up);
    Router::new()
        .route(PATH, methods)
        .with_state(Route { host, fixed })
}
fn private(value: impl Serialize) -> Response {
    ([(header::CACHE_CONTROL, "no-store")], Json(value)).into_response()
}
fn answer(result: Result<Response>) -> Response {
    result.unwrap_or_else(|error| {
        let taken = Fault::BAD_USER_INPUT.caused(&error);
        match error.downcast_ref::<StoreError>() {
            Some(error) if error.is_conflict() => ph_api::failure(
                StatusCode::CONFLICT,
                "MOVE_CONFLICT",
                "Somebody else changed the state of the move at this moment. Try again.",
            ),
            _ if taken => {
                let mut answer = refused(&error);
                *answer.status_mut() = StatusCode::CONFLICT;
                answer
            }
            _ => refused(&error),
        }
    })
}

/// With `heads`, the next page of [`Heads`] after the one of the caller.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ask {
    heads: Option<String>,
}
async fn tell(
    State(route): State<Route>,
    ask: Result<Query<Ask>, QueryRejection>,
    headers: HeaderMap,
) -> Response {
    let work = async {
        operator(&route.host, &headers).await?;
        let wrong = || Fault::BAD_USER_INPUT.because("`heads` has the page before in JSON");
        let Query(ask) = ask.map_err(|_| wrong())?;
        let Some(heads) = ask.heads else {
            return Ok(private(describe(&route.host.reactor, &route.fixed).await?));
        };
        let mut heads: Heads = serde_json::from_str(&heads).map_err(|_| wrong())?;
        let more = ph_rt::sendable(heads.page(route.host.reactor.store().as_ref())).await?;
        Ok(private(json!({"heads": heads, "more": more})))
    };
    answer(work.await)
}

/// The target of a move into a folder. The path would say nothing on another
/// computer, and the mark can be public.
pub const FOLDER: &str = "folder";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Order {
    /// The address of the new server.
    to: Option<String>,
    id: String,
    /// The one that it has during the move, or [`FOLDER`].
    target: Option<String>,
}
async fn begin(State(route): State<Route>, headers: HeaderMap, body: String) -> Response {
    let work = async {
        let caller = operator(&route.host, &headers).await?;
        let order = order(&body)?;
        let to = order.to.filter(|to| is_address(to)).context(
            Fault::BAD_USER_INPUT.because("`to` has the http or https address of the new server"),
        )?;
        let target = order.target.as_deref();
        ensure!(
            target.is_none_or(|target| target == FOLDER || is_address(target)),
            Fault::BAD_USER_INPUT.because(
                "`target` has the http or https address of the new server, or it is `folder`"
            )
        );
        ensure!(
            !describe(&route.host.reactor, &route.fixed)
                .await?
                .changes_key,
            Fault::BAD_USER_INPUT.because("a key of this server is being replaced. End that first")
        );
        tracing::info!(target: crate::LOG, account = crate::archive::name(&caller), "an administrator closes the store");
        ph_rt::sendable(close(&route.host.reactor, &to, &order.id, target)).await?;
        Ok(private(describe(&route.host.reactor, &route.fixed).await?))
    };
    answer(work.await)
}
async fn give_up(State(route): State<Route>, headers: HeaderMap, body: String) -> Response {
    let work = async {
        let caller = operator(&route.host, &headers).await?;
        let order = order(&body)?;
        tracing::info!(target: crate::LOG, account = crate::archive::name(&caller), "an administrator opens the store again");
        ph_rt::sendable(reopen(&route.host.reactor, &order.id)).await?;
        // A document that was not complete stayed hidden.
        ph_rt::sendable(route.host.recover_creations()).await?;
        Ok(private(describe(&route.host.reactor, &route.fixed).await?))
    };
    answer(work.await)
}
fn order(body: &str) -> Result<Order> {
    let order = serde_json::from_str::<Order>(body).ok();
    let order = order.filter(|order| !order.id.is_empty() && order.id.len() <= 100);
    let wrong = "send JSON with the `id` of the move, and `to` to begin one";
    order.context(Fault::BAD_USER_INPUT.because(wrong))
}
/// It goes to every client, so it has no account, no query and nothing long.
pub fn is_address(text: &str) -> bool {
    let rest = text
        .strip_prefix("https://")
        .or_else(|| text.strip_prefix("http://"));
    let plain = |c: char| c.is_ascii_graphic() && !"@?#\"<>\\`".contains(c);
    rest.is_some_and(|rest| !rest.is_empty() && !rest.starts_with('/'))
        && text.len() <= 300
        && text.chars().all(plain)
}
